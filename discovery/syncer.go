package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/ai-12345678/servclient/govern"
)

// 事件类型（通过 SyncOptions.OnEvent 发出，与 govern 事件使用同一个 Event 结构）。
const (
	EventDiscoveryUpdate govern.EventType = "discovery_update"          // 收到列表并提交给 Governor（Detail：applied / held 与变化）
	EventDiscoveryError  govern.EventType = "discovery_error"           // Watch 失败 / 中断、SetInstances 或快照写入失败
	EventSnapshotLoaded  govern.EventType = "discovery_snapshot_loaded" // 启动时用本地快照初始化了实例列表
)

// SyncOptions Syncer 选项。
type SyncOptions struct {
	// Debounce 防抖：收到新列表后等待这么久没有新变化再提交（注册中心批量上下线时合并成一次更新）。
	// 默认 1s；负数关闭（每次推送立即提交）。每个服务收到的第一份列表总是立即提交。
	Debounce time.Duration
	// MaxDelay 防抖最多推迟多久（持续变化时也至少每 MaxDelay 提交一次），默认 5s。
	MaxDelay time.Duration
	// RetryInterval Watch 返回错误或通道被关闭后，隔多久重新 Watch，默认 5s。
	RetryInterval time.Duration
	// SnapshotDir 非空时：每次收到可信的列表（非空、没有触发保留）后写入 <dir>/<service>.json（临时文件 + rename）；
	// Add 时若服务当前没有实例且存在快照，先用快照初始化（注册中心不可用时也能启动）。
	SnapshotDir string
	// OnEvent 事件回调（可为 nil）。
	OnEvent func(govern.Event)
}

func (o SyncOptions) normalize() SyncOptions {
	if o.Debounce == 0 {
		o.Debounce = time.Second
	}
	if o.MaxDelay <= 0 {
		o.MaxDelay = 5 * time.Second
	}
	if o.RetryInterval <= 0 {
		o.RetryInterval = 5 * time.Second
	}
	return o
}

// Status 一个服务的同步状态。
type Status struct {
	Service      string     `json:"service"`
	Target       string     `json:"target"`
	Received     int        `json:"received"`                // 最近一次收到的列表中的实例数
	ReceivedAt   *time.Time `json:"received_at,omitempty"`   // 最近一次收到列表的时间
	AppliedAt    *time.Time `json:"applied_at,omitempty"`    // 最近一次提交给 Governor 的时间
	Retained     int        `json:"retained"`                // 列表骤降 / 为空而暂时保留的实例数（详见 Governor Stats.RetainedInstances）
	RetainReason string     `json:"retain_reason,omitempty"` // 保留原因
	LastError    string     `json:"last_error,omitempty"`    // 最近一次错误（成功提交后清空）
	LastErrorAt  *time.Time `json:"last_error_at,omitempty"` // 最近一次错误的时间
	FromSnapshot bool       `json:"from_snapshot"`           // 当前列表来自本地快照（尚未收到注册中心的数据）
}

// Syncer 把多个服务的 Discovery 同步到同一个 Governor。并发安全。
type Syncer struct {
	gov  *govern.Governor
	opts SyncOptions

	mu      sync.Mutex
	entries map[string]*entry
	runCtx  context.Context // Run 期间非 nil
	running bool
	wg      sync.WaitGroup
}

type entry struct {
	service string
	d       Discovery
	target  string
	cancel  context.CancelFunc
	saved   bool // 已写过快照

	mu      sync.Mutex
	st      Status
	applied bool // 已提交过注册中心的列表
}

// NewSyncer 创建 Syncer。
func NewSyncer(gov *govern.Governor, opts SyncOptions) *Syncer {
	return &Syncer{gov: gov, opts: opts.normalize(), entries: map[string]*entry{}}
}

// Governor 返回同步目标。
func (s *Syncer) Governor() *govern.Governor { return s.gov }

// Has 服务是否已 Add。
func (s *Syncer) Has(service string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.entries[service]
	return ok
}

// Add 为已在 Governor 注册的服务添加服务发现（建议注册时设置 DynamicInstances，允许初始列表为空）。
// Run 之前或之后都可以调用；Run 期间调用会立即开始同步。
func (s *Syncer) Add(service string, d Discovery, target string) error {
	if d == nil {
		return errors.New("discovery: nil Discovery")
	}
	st, err := s.gov.Stats(service)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.entries[service]; dup {
		return fmt.Errorf("%w: %q", ErrDuplicate, service)
	}
	e := &entry{service: service, d: d, target: target, st: Status{Service: service, Target: target}}
	if len(st.Instances) == 0 {
		s.loadSnapshot(e)
	}
	s.entries[service] = e
	if s.runCtx != nil {
		s.start(s.runCtx, e)
	}
	return nil
}

// Remove 停止同步某个服务（实例列表保持当前状态）。
func (s *Syncer) Remove(service string) bool {
	s.mu.Lock()
	e, ok := s.entries[service]
	delete(s.entries, service)
	s.mu.Unlock()
	if ok && e.cancel != nil {
		e.cancel()
	}
	return ok
}

// Run 开始同步全部服务，阻塞到 ctx 结束且所有同步协程退出。同一时间只能有一个 Run。
func (s *Syncer) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return errors.New("discovery: syncer is already running")
	}
	s.running, s.runCtx = true, ctx
	for _, e := range s.entries {
		s.start(ctx, e)
	}
	s.mu.Unlock()

	<-ctx.Done()
	s.mu.Lock()
	s.runCtx = nil
	s.mu.Unlock()
	s.wg.Wait()
	s.mu.Lock()
	s.running = false
	s.mu.Unlock()
	return nil
}

// Status 返回各服务的同步状态（按服务名排序）。
func (s *Syncer) Status() []Status {
	s.mu.Lock()
	es := make([]*entry, 0, len(s.entries))
	for _, e := range s.entries {
		es = append(es, e)
	}
	s.mu.Unlock()
	out := make([]Status, 0, len(es))
	for _, e := range es {
		e.mu.Lock()
		out = append(out, e.st)
		e.mu.Unlock()
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Service < out[j].Service })
	return out
}

// start 需持有 s.mu。
func (s *Syncer) start(parent context.Context, e *entry) {
	ctx, cancel := context.WithCancel(parent)
	e.cancel = cancel
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		s.loop(ctx, e)
	}()
}

func (s *Syncer) loop(ctx context.Context, e *entry) {
	for ctx.Err() == nil {
		ch, err := e.d.Watch(ctx, e.target)
		if err != nil {
			s.fail(e, fmt.Errorf("watch %s: %w", e.target, err))
		} else {
			s.consume(ctx, e, ch)
			if ctx.Err() != nil {
				return
			}
			s.fail(e, fmt.Errorf("watch %s: channel closed", e.target))
		}
		t := time.NewTimer(s.opts.RetryInterval)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return
		}
	}
}

// consume 读取一次 Watch 的推送并防抖提交，直到通道关闭或 ctx 结束。
func (s *Syncer) consume(ctx context.Context, e *entry, ch <-chan []govern.InstanceConfig) {
	var (
		latest  []govern.InstanceConfig
		has     bool
		timer   *time.Timer
		timerC  <-chan time.Time
		firstAt time.Time
	)
	stop := func() {
		if timer != nil {
			timer.Stop()
		}
		timerC, has = nil, false
	}
	defer stop()
	for {
		select {
		case list, ok := <-ch:
			if !ok {
				if has && ctx.Err() == nil {
					s.apply(e, latest)
				}
				return
			}
			list = Sorted(list)
			now := time.Now()
			e.mu.Lock()
			e.st.Received, e.st.ReceivedAt = len(list), &now
			first := !e.applied
			e.mu.Unlock()
			if first || s.opts.Debounce < 0 {
				stop()
				s.apply(e, list)
				continue
			}
			latest, has = list, true
			if timerC == nil {
				firstAt = now
			}
			wait := s.opts.Debounce
			if deadline := firstAt.Add(s.opts.MaxDelay); now.Add(wait).After(deadline) {
				wait = deadline.Sub(now)
			}
			if timer == nil {
				timer = time.NewTimer(wait)
			} else {
				timer.Stop()
				timer.Reset(wait)
			}
			timerC = timer.C
		case <-timerC:
			l := latest
			timerC, has = nil, false
			s.apply(e, l)
		case <-ctx.Done():
			return
		}
	}
}

func (s *Syncer) apply(e *entry, list []govern.InstanceConfig) {
	res, err := s.gov.SetInstances(e.service, list)
	if err != nil {
		s.fail(e, err)
		return
	}
	now := time.Now()
	e.mu.Lock()
	e.applied = true
	e.st.FromSnapshot = false
	e.st.LastError, e.st.LastErrorAt = "", nil
	e.st.Retained, e.st.RetainReason = len(res.Retained), res.Reason
	e.st.AppliedAt = &now
	// 只有可信的列表（没有触发保留）才写快照，避免把注册中心的异常数据带到下次启动
	save := s.opts.SnapshotDir != "" && len(list) > 0 && len(res.Retained) == 0 && (res.Changed() || !e.saved)
	e.mu.Unlock()

	if res.Changed() || len(res.Retained) > 0 {
		detail := fmt.Sprintf("received %d instances: +%d -%d ~%d", len(list), len(res.Added), len(res.Removed), len(res.Updated))
		if len(res.Retained) > 0 {
			detail += fmt.Sprintf(", retained %d (%s)", len(res.Retained), res.Reason)
		}
		s.emit(govern.Event{Service: e.service, Type: EventDiscoveryUpdate, Detail: detail})
	}
	if save {
		if err := s.saveSnapshot(e, list); err != nil {
			s.emit(govern.Event{Service: e.service, Type: EventDiscoveryError, Detail: "save snapshot: " + err.Error()})
		} else {
			e.mu.Lock()
			e.saved = true
			e.mu.Unlock()
		}
	}
}

func (s *Syncer) fail(e *entry, err error) {
	now := time.Now()
	e.mu.Lock()
	e.st.LastError, e.st.LastErrorAt = err.Error(), &now
	e.mu.Unlock()
	s.emit(govern.Event{Service: e.service, Type: EventDiscoveryError, Detail: err.Error()})
}

func (s *Syncer) emit(ev govern.Event) {
	if s.opts.OnEvent != nil {
		if ev.Time.IsZero() {
			ev.Time = time.Now()
		}
		s.opts.OnEvent(ev)
	}
}

// snapshot 本地快照文件内容。
type snapshot struct {
	Service   string         `json:"service"`
	Target    string         `json:"target"`
	UpdatedAt time.Time      `json:"updated_at"`
	Instances []InstanceJSON `json:"instances"`
}

func (s *Syncer) snapshotPath(service string) string {
	return filepath.Join(s.opts.SnapshotDir, url.PathEscape(service)+".json")
}

func (s *Syncer) saveSnapshot(e *entry, list []govern.InstanceConfig) error {
	if err := os.MkdirAll(s.opts.SnapshotDir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(snapshot{Service: e.service, Target: e.target, UpdatedAt: time.Now(), Instances: toJSON(list)}, "", "  ")
	if err != nil {
		return err
	}
	path := s.snapshotPath(e.service)
	tmp, err := os.CreateTemp(s.opts.SnapshotDir, ".snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// loadSnapshot 服务没有实例时用本地快照初始化。快照不存在时静默跳过。
func (s *Syncer) loadSnapshot(e *entry) {
	if s.opts.SnapshotDir == "" {
		return
	}
	b, err := os.ReadFile(s.snapshotPath(e.service))
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			s.fail(e, fmt.Errorf("load snapshot: %w", err))
		}
		return
	}
	var snap snapshot
	if err := json.Unmarshal(b, &snap); err != nil || len(snap.Instances) == 0 {
		if err == nil {
			err = errors.New("empty instance list")
		}
		s.fail(e, fmt.Errorf("load snapshot: %w", err))
		return
	}
	list := make([]govern.InstanceConfig, len(snap.Instances))
	for i, in := range snap.Instances {
		list[i] = govern.InstanceConfig{Addr: in.Addr, Weight: in.Weight, Tags: in.Tags}
	}
	res, err := s.gov.SetInstances(e.service, list)
	if err != nil {
		s.fail(e, fmt.Errorf("load snapshot: %w", err))
		return
	}
	if res.Changed() {
		e.st.FromSnapshot = true
		s.emit(govern.Event{Service: e.service, Type: EventSnapshotLoaded,
			Detail: fmt.Sprintf("%d instances from snapshot saved at %s", len(list), snap.UpdatedAt.Format(time.RFC3339))})
	}
}
