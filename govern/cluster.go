package govern

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// snapshot 是某一时刻的可用实例列表，读路径无锁。
type snapshot struct {
	available []*Instance
	nextCheck int64 // 到这个单调时间点需要重建（隔离到期、TTL 到期、排空结束）
	panic     bool
}

// cluster 管理一个服务的全部实例及其可用快照。
// 状态变化（熔断、人工操作）只打 dirty 标记，下次选实例时惰性重建，无需后台协程。
type cluster struct {
	service   string
	instances []*Instance
	byAddr    map[string]*Instance
	protect   ProtectionConfig
	emit      func(Event)

	mu        sync.Mutex
	snap      atomic.Pointer[snapshot]
	dirty     atomic.Bool
	lastPanic bool
}

func newCluster(cfg ServiceConfig, emit func(Event)) *cluster {
	c := &cluster{
		service: cfg.Name,
		byAddr:  make(map[string]*Instance, len(cfg.Instances)),
		protect: cfg.Protection,
		emit:    emit,
	}
	for _, ic := range cfg.Instances {
		ins := newInstance(cfg.Scheme, ic, cfg.Protection, cfg.InstanceBreaker)
		c.instances = append(c.instances, ins)
		c.byAddr[ins.addr] = ins
	}
	c.dirty.Store(true)
	return c
}

func (c *cluster) markDirty() { c.dirty.Store(true) }

func (c *cluster) current(now int64) *snapshot {
	if s := c.snap.Load(); s != nil && !c.dirty.Load() && now < s.nextCheck {
		return s
	}
	return c.rebuild(now)
}

func (c *cluster) rebuild(now int64) *snapshot {
	c.mu.Lock()
	if s := c.snap.Load(); s != nil && !c.dirty.Load() && now < s.nextCheck {
		c.mu.Unlock()
		return s
	}
	c.dirty.Store(false)

	var events []Event
	eligible := make([]*Instance, 0, len(c.instances)) // 未被人工摘除、权重 > 0
	healthy := make([]*Instance, 0, len(c.instances))  // eligible 且未被熔断隔离
	next := int64(math.MaxInt64)

	for _, ins := range c.instances {
		if m := ins.manual.Load(); m != nil {
			if m.expired(now) {
				if ins.manual.CompareAndSwap(m, nil) {
					ins.recoveredAt.Store(now)
					events = append(events, c.event(EventInstanceEnabled, ins.addr, "disable ttl expired"))
				}
			} else {
				if m.expireMono > 0 {
					next = min(next, m.expireMono)
				}
				if m.Mode == ModeDrain && now < m.drainMono {
					next = min(next, m.drainMono)
				}
			}
		}
		if ins.breakerOn.Load() {
			if u := ins.breaker.isolatedUntil.Load(); u > now {
				next = min(next, u)
			}
		}

		st := ins.state(now)
		if st != ins.lastState {
			switch {
			case st == StateIsolated:
				events = append(events, c.event(EventInstanceIsolated, ins.addr,
					fmt.Sprintf("isolated for %s", ins.breaker.currentIsolation())))
			case ins.lastState == StateIsolated:
				ins.recoveredAt.Store(now)
				events = append(events, c.event(EventInstanceRecovered, ins.addr, "isolation expired, warming up"))
			}
			ins.lastState = st
		}

		switch st {
		case StateAvailable, StateDraining:
			eligible = append(eligible, ins)
			healthy = append(healthy, ins)
		case StateIsolated:
			if ins.weight.Load() > 0 {
				eligible = append(eligible, ins)
			}
		}
	}

	s := &snapshot{available: healthy, nextCheck: next}
	if pt := c.protect.PanicThreshold; pt > 0 && len(eligible) > 0 &&
		float64(len(healthy)) < pt*float64(len(eligible)) {
		s.available = eligible
		s.panic = true
	}
	if s.panic != c.lastPanic {
		typ := EventPanicModeOff
		if s.panic {
			typ = EventPanicModeOn
		}
		events = append(events, c.event(typ, "",
			fmt.Sprintf("healthy %d / eligible %d", len(healthy), len(eligible))))
		c.lastPanic = s.panic
	}
	c.snap.Store(s)
	c.mu.Unlock()

	for _, e := range events {
		c.emit(e)
	}
	return s
}

func (c *cluster) event(t EventType, addr, detail string) Event {
	return Event{Time: time.Now(), Service: c.service, Instance: addr, Type: t, Detail: detail}
}

func (c *cluster) lookup(addr string) (*Instance, error) {
	ins, ok := c.byAddr[addr]
	if !ok {
		return nil, fmt.Errorf("%w: %s/%s", ErrInstanceNotFound, c.service, addr)
	}
	return ins, nil
}

func (c *cluster) byTag(key, value string) []*Instance {
	var out []*Instance
	for _, ins := range c.instances {
		if ins.tags[key] == value {
			out = append(out, ins)
		}
	}
	return out
}

func (c *cluster) disable(targets []*Instance, opt DisableOptions) error {
	if len(targets) == 0 {
		return nil
	}
	now := monoNow()
	c.mu.Lock()

	if r := c.protect.MaxOffRatio; r > 0 && !opt.Force {
		target := make(map[*Instance]bool, len(targets))
		for _, t := range targets {
			target[t] = true
		}
		off := 0
		for _, ins := range c.instances {
			if target[ins] || ins.activeManual(now) != nil ||
				ins.isolated(now) {
				off++
			}
		}
		if float64(off) > r*float64(len(c.instances)) {
			c.mu.Unlock()
			return fmt.Errorf("%w: %d/%d instances would be off (max ratio %.2f), use Force to override",
				ErrOffRatioExceeded, off, len(c.instances), r)
		}
	}

	mode := opt.Mode
	if mode == "" {
		mode = ModeHard
	}
	ttl := opt.TTL
	if ttl == 0 {
		ttl = c.protect.DefaultDisableTTL
	}
	wall := time.Now()
	events := make([]Event, 0, len(targets))
	for _, ins := range targets {
		info := &ManualOffInfo{
			Mode: mode, Reason: opt.Reason, Operator: opt.Operator,
			Since: wall, sinceMono: now,
		}
		if ttl > 0 {
			info.expireMono = now + int64(ttl)
			exp := wall.Add(ttl)
			info.ExpireAt = &exp
		}
		if mode == ModeDrain {
			d := opt.DrainDuration
			if d <= 0 {
				d = 10 * time.Second
			}
			info.drainMono = now + int64(d)
			du := wall.Add(d)
			info.DrainUntil = &du
		}
		ins.manual.Store(info)
		events = append(events, c.event(EventInstanceDisabled, ins.addr,
			fmt.Sprintf("mode=%s ttl=%s operator=%q reason=%q", mode, ttlString(ttl), opt.Operator, opt.Reason)))
	}
	c.dirty.Store(true)
	c.mu.Unlock()
	for _, e := range events {
		c.emit(e)
	}
	return nil
}

func (c *cluster) enable(targets []*Instance) {
	now := monoNow()
	var events []Event
	c.mu.Lock()
	for _, ins := range targets {
		if ins.manual.Swap(nil) != nil {
			ins.recoveredAt.Store(now)
			events = append(events, c.event(EventInstanceEnabled, ins.addr, "manually enabled"))
		}
	}
	c.dirty.Store(true)
	c.mu.Unlock()
	for _, e := range events {
		c.emit(e)
	}
}

func (c *cluster) setWeight(ins *Instance, w int) {
	old := ins.weight.Swap(int64(w))
	c.markDirty()
	c.emit(c.event(EventWeightChanged, ins.addr, fmt.Sprintf("%d -> %d", old, w)))
}

func ttlString(ttl time.Duration) string {
	if ttl < 0 {
		return "never"
	}
	return ttl.String()
}

// setInstanceBreaker 运行时开关实例熔断。关闭时清除所有隔离状态（被隔离的实例立即恢复），
// 再次打开时从零开始统计。
func (c *cluster) setInstanceBreaker(on bool) {
	c.mu.Lock()
	for _, ins := range c.instances {
		if ins.breakerOn.Swap(on) != on && !on {
			ins.breaker.reset()
		}
	}
	c.dirty.Store(true)
	c.mu.Unlock()
}
