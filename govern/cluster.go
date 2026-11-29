package govern

import (
	"fmt"
	"math"
	"sort"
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

// members 当前的实例全集（不可变，更新时整体替换）。
type members struct {
	list   []*Instance
	byAddr map[string]*Instance
}

type tombstone struct {
	ins   *Instance
	until int64 // 单调时间
}

// retained 注册中心列表中已消失、但因列表可疑（骤降 / 空列表）暂时保留的实例。
type retained struct {
	cfg      InstanceConfig
	since    time.Time // 从注册中心列表中消失的时间
	removeAt time.Time // 到期自动删除；零值表示不会自动删除（列表为空，或人工保留）
	kept     bool      // 人工保留：不自动删除，直到下一次正常的列表更新
}

// cluster 管理一个服务的全部实例及其可用快照。
// 状态变化（熔断、人工操作、实例列表更新）只打 dirty 标记，下次选实例时惰性重建。
type cluster struct {
	service   string
	scheme    string
	protect   ProtectionConfig
	breakerCf InstanceBreakerConfig
	update    InstanceUpdateConfig
	emit      func(Event)

	mem       atomic.Pointer[members]
	mu        sync.Mutex // 保护以下字段及写路径
	snap      atomic.Pointer[snapshot]
	dirty     atomic.Bool
	lastPanic bool
	tombs     map[string]tombstone
	updatedAt time.Time

	// 动态实例列表：只保护「删除」，新增与更新立即生效。
	reported []InstanceConfig     // 最近一次推送的列表
	stable   int                  // 最近一次正常（非可疑）列表的实例数，作为判断骤降的基准
	retain   map[string]*retained // 暂时保留的实例
	retGen   uint64               // 定时器代数，防止过期回调生效
	retTimer *time.Timer
}

func newCluster(cfg ServiceConfig, emit func(Event)) *cluster {
	c := &cluster{
		service: cfg.Name, scheme: cfg.Scheme, protect: cfg.Protection, breakerCf: cfg.InstanceBreaker,
		update: cfg.InstanceUpdate, emit: emit, tombs: map[string]tombstone{},
		reported: cfg.Instances, stable: len(cfg.Instances), retain: map[string]*retained{},
	}
	m := &members{byAddr: make(map[string]*Instance, len(cfg.Instances))}
	for _, ic := range cfg.Instances {
		ins := newInstance(cfg.Scheme, ic, cfg.Protection, cfg.InstanceBreaker)
		m.list = append(m.list, ins)
		m.byAddr[ins.addr] = ins
	}
	c.mem.Store(m)
	c.dirty.Store(true)
	return c
}

// all 当前全部实例（只读快照）。
func (c *cluster) all() []*Instance { return c.mem.Load().list }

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

	list := c.all()
	var events []Event
	eligible := make([]*Instance, 0, len(list)) // 未被人工摘除、权重 > 0
	healthy := make([]*Instance, 0, len(list))  // eligible 且未被熔断隔离
	next := int64(math.MaxInt64)

	for _, ins := range list {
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
	ins, ok := c.mem.Load().byAddr[addr]
	if !ok {
		return nil, fmt.Errorf("%w: %s/%s", ErrInstanceNotFound, c.service, addr)
	}
	return ins, nil
}

func (c *cluster) byTag(key, value string) []*Instance {
	var out []*Instance
	for _, ins := range c.all() {
		if ins.Tag(key) == value {
			out = append(out, ins)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// 动态实例列表
// ---------------------------------------------------------------------------

// UpdateResult SetInstances 的结果。
type UpdateResult struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
	Updated []string `json:"updated,omitempty"` // 权重或标签变化
	// Retained 列表可疑（骤降 / 空列表）时，已从注册中心列表消失但暂时保留的实例（仍参与负载均衡）。
	Retained []string `json:"retained,omitempty"`
	Reason   string   `json:"reason,omitempty"` // 保留的原因
	// RemoveAt 最早一个保留实例的自动删除时间；nil 表示不会自动删除（空列表或人工保留，需人工确认）。
	RemoveAt *time.Time `json:"remove_at,omitempty"`
}

// Changed 实例集合或属性是否发生了变化。
func (r UpdateResult) Changed() bool { return len(r.Added)+len(r.Removed)+len(r.Updated) > 0 }

// RetainedInstance 一个暂时保留的实例。
type RetainedInstance struct {
	Addr     string     `json:"addr"`
	Since    time.Time  `json:"since"`               // 从注册中心列表中消失的时间
	RemoveAt *time.Time `json:"remove_at,omitempty"` // 自动删除时间；nil 表示不会自动删除
	Kept     bool       `json:"kept,omitempty"`      // 人工保留
}

// RetainedInstances 保留中的实例（Admin / Stats 展示）。
type RetainedInstances struct {
	Reason    string             `json:"reason"`
	Reported  int                `json:"reported"` // 注册中心最近一次推送的实例数
	Baseline  int                `json:"baseline"` // 判断骤降的基准（最近一次正常列表的实例数）
	Instances []RetainedInstance `json:"instances"`
}

// suspicious 判断推送的列表相对基准是否可疑（骤降、低于最小实例数、空列表）。
func (c *cluster) suspicious(base, next int) (string, bool) {
	u := c.update
	switch {
	case next == 0 && base > 0:
		return "empty instance list", true
	case base > 0 && u.MinInstances > 0 && next < base && next < u.MinInstances:
		return fmt.Sprintf("instances %d -> %d, below min_instances %d", base, next, u.MinInstances), true
	case base > 0 && u.MaxShrinkRatio > 0 && float64(next) < float64(base)*(1-u.MaxShrinkRatio):
		return fmt.Sprintf("instances %d -> %d, net shrink exceeds %.0f%%", base, next, u.MaxShrinkRatio*100), true
	}
	return "", false
}

// setInstances 用推送的全量列表更新实例：
//   - 新增实例、权重 / 标签变化立即生效（新增实例慢启动）；
//   - 列表正常时，消失的实例立即删除（之前保留的也一并删除），并以该列表的实例数作为新的基准；
//   - 列表可疑时，消失的实例暂时保留：每个实例从消失时开始计时，ShrinkConfirm 后删除，后续推送不会重新计时；
//     空列表不计时（AllowEmpty 除外），需人工确认。
func (c *cluster) setInstances(cfgs []InstanceConfig) (UpdateResult, error) {
	cfgs, err := normalizeInstances(c.service, cfgs)
	if err != nil {
		return UpdateResult{}, err
	}
	c.mu.Lock()
	c.reported = cfgs
	reason, sus := c.suspicious(c.stable, len(cfgs))
	var newly []string
	if !sus {
		c.retain = map[string]*retained{}
		c.stable = len(cfgs)
	} else {
		now := time.Now()
		clock := len(cfgs) > 0 || c.update.AllowEmpty
		in := make(map[string]bool, len(cfgs))
		for _, x := range cfgs {
			in[x.Addr] = true
			delete(c.retain, x.Addr) // 重新出现
		}
		for _, ins := range c.all() {
			if in[ins.addr] {
				continue
			}
			r, ok := c.retain[ins.addr]
			if !ok {
				r = &retained{cfg: ins.config(), since: now}
				c.retain[ins.addr] = r
				newly = append(newly, ins.addr)
			}
			if clock && r.removeAt.IsZero() && !r.kept {
				r.removeAt = now.Add(c.update.ShrinkConfirm) // 空列表期间不计时：从出现非空列表时开始
			}
		}
	}
	res, events := c.applyRetainLocked("", reason)
	c.mu.Unlock()
	if len(newly) > 0 {
		detail := fmt.Sprintf("%s; retain %d missing instances %v", reason, len(newly), newly)
		if res.RemoveAt == nil {
			detail += ", requires manual confirmation to remove"
		} else {
			detail += fmt.Sprintf(", remove after %s unless the list recovers", c.update.ShrinkConfirm)
		}
		c.emit(c.event(EventInstancesRetained, "", detail))
	}
	c.emitAll(events)
	return res, nil
}

// applyRetainLocked 删除到期的保留实例，按「推送列表 + 保留实例」合并生效，并重新安排定时器。调用方持有 c.mu。
func (c *cluster) applyRetainLocked(why, reason string) (UpdateResult, []Event) {
	now := time.Now()
	for addr, r := range c.retain {
		if !r.removeAt.IsZero() && !now.Before(r.removeAt) {
			delete(c.retain, addr)
			if why == "" {
				why = "retained instances expired after " + c.update.ShrinkConfirm.String()
			}
		}
	}
	if len(c.retain) == 0 {
		c.stable = len(c.reported) // 保留实例全部删除：接受当前规模作为新的基准
	}
	target := append([]InstanceConfig(nil), c.reported...)
	addrs := make([]string, 0, len(c.retain))
	for addr := range c.retain {
		addrs = append(addrs, addr)
	}
	sort.Strings(addrs)
	var next time.Time
	for _, addr := range addrs {
		r := c.retain[addr]
		target = append(target, r.cfg)
		if !r.removeAt.IsZero() && (next.IsZero() || r.removeAt.Before(next)) {
			next = r.removeAt
		}
	}
	res, events := c.applyLocked(target, why)
	if len(addrs) > 0 {
		res.Retained, res.Reason, res.RemoveAt = addrs, reason, timePtr(next)
		if reason == "" {
			res.Reason = "retained"
		}
	}
	c.retGen++
	if c.retTimer != nil {
		c.retTimer.Stop()
		c.retTimer = nil
	}
	if !next.IsZero() {
		gen := c.retGen
		c.retTimer = time.AfterFunc(time.Until(next), func() { c.expireRetained(gen) })
	}
	return res, events
}

func (c *cluster) expireRetained(gen uint64) {
	c.mu.Lock()
	if gen != c.retGen {
		c.mu.Unlock()
		return
	}
	reason, _ := c.suspicious(c.stable, len(c.reported))
	_, events := c.applyRetainLocked("", reason)
	c.mu.Unlock()
	c.emitAll(events)
}

// removeRetained 人工确认：立即删除全部保留实例，并以当前推送列表的规模作为新基准。没有保留实例时返回 false。
func (c *cluster) removeRetained() (UpdateResult, bool) {
	c.mu.Lock()
	if len(c.retain) == 0 {
		c.mu.Unlock()
		return UpdateResult{}, false
	}
	c.retain = map[string]*retained{}
	res, events := c.applyRetainLocked("retained instances removed manually", "")
	c.mu.Unlock()
	c.emitAll(events)
	return res, true
}

// keepRetained 人工保留：保留实例不再自动删除，直到下一次正常的列表更新。没有保留实例时返回 false。
func (c *cluster) keepRetained() bool {
	c.mu.Lock()
	if len(c.retain) == 0 {
		c.mu.Unlock()
		return false
	}
	for _, r := range c.retain {
		r.removeAt, r.kept = time.Time{}, true
	}
	reason, _ := c.suspicious(c.stable, len(c.reported))
	_, events := c.applyRetainLocked("", reason)
	c.mu.Unlock()
	c.emitAll(events)
	return true
}

func (c *cluster) retainedInfo() *RetainedInstances {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.retain) == 0 {
		return nil
	}
	reason, _ := c.suspicious(c.stable, len(c.reported))
	out := &RetainedInstances{Reason: reason, Reported: len(c.reported), Baseline: c.stable}
	for addr, r := range c.retain {
		out.Instances = append(out.Instances, RetainedInstance{Addr: addr, Since: r.since, RemoveAt: timePtr(r.removeAt), Kept: r.kept})
	}
	sort.Slice(out.Instances, func(i, j int) bool { return out.Instances[i].Addr < out.Instances[j].Addr })
	return out
}

// applyLocked 按地址增量合并：已存在的实例保留对象（熔断、摘除、统计不丢）；新增的实例创建或从墓碑恢复，
// 并按配置慢启动；消失的实例放入墓碑，在途请求自然结束。调用方持有 c.mu。
func (c *cluster) applyLocked(cfgs []InstanceConfig, why string) (UpdateResult, []Event) {
	now := monoNow()
	old := c.mem.Load()
	next := &members{list: make([]*Instance, 0, len(cfgs)), byAddr: make(map[string]*Instance, len(cfgs))}
	var res UpdateResult

	for k, t := range c.tombs {
		if now >= t.until {
			delete(c.tombs, k)
		}
	}
	for _, cfg := range cfgs {
		ins, ok := old.byAddr[cfg.Addr]
		if ok {
			changed := false
			if int64(cfg.Weight) != ins.cfgWeight.Load() { // 与上次配置相同则不覆盖人工调整过的权重
				ins.cfgWeight.Store(int64(cfg.Weight))
				ins.weight.Store(int64(cfg.Weight))
				changed = true
			}
			if !sameTags(cfg.Tags, ins.Tags()) {
				ins.setTags(cfg.Tags)
				changed = true
			}
			if changed {
				res.Updated = append(res.Updated, cfg.Addr)
			}
		} else {
			if t, ok := c.tombs[cfg.Addr]; ok {
				ins = t.ins // 墓碑期内重新出现：恢复原有状态（熔断、人工摘除、统计）
				delete(c.tombs, cfg.Addr)
				ins.cfgWeight.Store(int64(cfg.Weight))
				ins.weight.Store(int64(cfg.Weight))
				ins.setTags(cfg.Tags)
			} else {
				ins = newInstance(c.scheme, cfg, c.protect, c.breakerCf)
				ins.breakerOn.Store(c.breakerEnabled(old))
			}
			if !c.update.SkipWarmup && c.protect.Warmup > 0 {
				ins.recoveredAt.Store(now) // 新增实例慢启动
			}
			res.Added = append(res.Added, cfg.Addr)
		}
		next.list = append(next.list, ins)
		next.byAddr[cfg.Addr] = ins
	}
	for _, ins := range old.list {
		if _, ok := next.byAddr[ins.addr]; !ok {
			if c.update.Tombstone > 0 {
				c.tombs[ins.addr] = tombstone{ins: ins, until: now + int64(c.update.Tombstone)}
			}
			res.Removed = append(res.Removed, ins.addr)
		}
	}
	c.mem.Store(next)
	c.dirty.Store(true)
	c.updatedAt = time.Now()

	var events []Event
	if res.Changed() {
		detail := fmt.Sprintf("total %d -> %d, added=%v removed=%v updated=%v", len(old.list), len(next.list), res.Added, res.Removed, res.Updated)
		if why != "" {
			detail = why + "; " + detail
		}
		events = append(events, c.event(EventInstancesUpdated, "", detail))
	}
	return res, events
}

// breakerEnabled 新实例的实例熔断开关跟随现有实例（运行时开关可能已改变）。
func (c *cluster) breakerEnabled(m *members) bool {
	if len(m.list) > 0 {
		return m.list[0].breakerOn.Load()
	}
	return !c.breakerCf.Disabled
}

func (c *cluster) emitAll(events []Event) {
	for _, e := range events {
		c.emit(e)
	}
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// ---------------------------------------------------------------------------
// 人工操作
// ---------------------------------------------------------------------------

func (c *cluster) disable(targets []*Instance, opt DisableOptions) error {
	if len(targets) == 0 {
		return nil
	}
	now := monoNow()
	c.mu.Lock()
	list := c.all()

	if r := c.protect.MaxOffRatio; r > 0 && !opt.Force {
		target := make(map[*Instance]bool, len(targets))
		for _, t := range targets {
			target[t] = true
		}
		off := 0
		for _, ins := range list {
			if target[ins] || ins.activeManual(now) != nil ||
				ins.isolated(now) {
				off++
			}
		}
		if float64(off) > r*float64(len(list)) {
			c.mu.Unlock()
			return fmt.Errorf("%w: %d/%d instances would be off (max ratio %.2f), use Force to override",
				ErrOffRatioExceeded, off, len(list), r)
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
	c.emitAll(events)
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
	c.emitAll(events)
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
	for _, ins := range c.all() {
		if ins.breakerOn.Swap(on) != on && !on {
			ins.breaker.reset()
		}
	}
	c.dirty.Store(true)
	c.mu.Unlock()
}
