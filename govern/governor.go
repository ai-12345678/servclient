// Package govern 是与协议无关的服务治理核心：服务注册、实例与可用快照、负载均衡、实例 / 服务熔断、
// 限流（QPS、并发、自适应、自定义规则）、人工摘除、运行时开关、重试预算、事件、统计与运维 Admin 接口。
//
// 协议客户端（httpc、ws 或自定义协议）通过 Service.Acquire 获得 Lease，在 Lease 上选实例、
// 上报结果、归还许可，从而复用同一套治理。同一个服务可以同时被多个协议使用，
// 人工摘除、熔断状态、开关与统计对所有协议同时生效。
package govern

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Options Governor 选项。
type Options struct {
	// OnEvent 治理事件回调（实例隔离 / 恢复、人工摘除、熔断状态变化、开关变化等）。
	// 同步调用，实现必须快速返回、不能阻塞。
	OnEvent func(Event)
}

// Governor 服务注册表与治理入口，并发安全。一个进程创建一个，由各协议客户端共享。
type Governor struct {
	opts Options

	mu       sync.RWMutex
	services map[string]*Service
}

// New 创建 Governor。
func New(opts Options) *Governor {
	return &Governor{opts: opts, services: make(map[string]*Service)}
}

func (g *Governor) emit(e Event) {
	if g.opts.OnEvent != nil {
		if e.Time.IsZero() {
			e.Time = time.Now()
		}
		g.opts.OnEvent(e)
	}
}

// Register 注册服务并返回其句柄。
func (g *Governor) Register(cfg ServiceConfig) (*Service, error) {
	cfg, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.services[cfg.Name]; ok {
		return nil, fmt.Errorf("%w: %s", ErrServiceExists, cfg.Name)
	}
	s := newService(g, cfg)
	g.services[cfg.Name] = s
	return s, nil
}

// Unregister 注销服务。已获得的 Lease 仍可正常结束。
func (g *Governor) Unregister(name string) {
	g.mu.Lock()
	delete(g.services, name)
	g.mu.Unlock()
}

// Service 按名字取得服务句柄。
func (g *Governor) Service(name string) (*Service, error) {
	g.mu.RLock()
	s := g.services[name]
	g.mu.RUnlock()
	if s == nil {
		return nil, fmt.Errorf("%w: %s", ErrServiceNotFound, name)
	}
	return s, nil
}

// Acquire 等价于 Service(name).Acquire(ctx, opts)。
func (g *Governor) Acquire(ctx context.Context, service string, opts LeaseOptions) (*Lease, error) {
	s, err := g.Service(service)
	if err != nil {
		return nil, err
	}
	return s.Acquire(ctx, opts)
}

func (g *Governor) list() []*Service {
	g.mu.RLock()
	out := make([]*Service, 0, len(g.services))
	for _, s := range g.services {
		out = append(out, s)
	}
	g.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].cfg.Name < out[j].cfg.Name })
	return out
}

// ---------------------------------------------------------------------------
// Service
// ---------------------------------------------------------------------------

type counters struct {
	requests, successes, failures            atomic.Int64
	rateLimited, breakerRejected, noInstance atomic.Int64
}

// Service 一个受治理的下游服务（协议无关）的句柄。
type Service struct {
	g        *Governor
	cfg      ServiceConfig
	cluster  *cluster
	bucket   *tokenBucket       // nil 表示不限 QPS
	conc     concurrencyLimiter // nil 表示不限并发
	breaker  *serviceBreaker    // 始终存在；是否生效由 sw.serviceBreaker 控制
	budget   *retryBudget
	sw       switches
	manual   atomic.Bool // 手动降级
	counters counters

	extMu    sync.RWMutex
	extFeat  map[Feature]FeatureHandler
	extFeatO []Feature
	extStats map[string]func() any
}

func newService(g *Governor, cfg ServiceConfig) *Service {
	s := &Service{
		g:        g,
		cfg:      cfg,
		cluster:  newCluster(cfg, g.emit),
		budget:   newRetryBudget(cfg.RetryBudget.Ratio, cfg.RetryBudget.Burst),
		extFeat:  map[Feature]FeatureHandler{},
		extStats: map[string]func() any{},
	}
	rl := cfg.RateLimit
	if rl.QPS > 0 {
		s.bucket = newTokenBucket(rl.QPS, rl.Burst)
	}
	switch {
	case rl.Adaptive != nil:
		s.conc = newAdaptiveLimiter(*rl.Adaptive)
	case rl.MaxConcurrency > 0:
		s.conc = &fixedLimiter{max: int64(rl.MaxConcurrency)}
	}
	sbCfg := serviceBreakerDefaults(ServiceBreakerConfig{})
	if cfg.ServiceBreaker != nil {
		sbCfg = *cfg.ServiceBreaker
	}
	s.breaker = newServiceBreaker(sbCfg, func(from, to BreakerState) {
		g.emit(Event{Service: cfg.Name, Type: EventBreakerStateChange, Detail: from.String() + " -> " + to.String()})
	})

	// 初始开关：配置了即打开。
	s.sw.serviceBreaker.Store(cfg.ServiceBreaker != nil)
	s.sw.rateLimit.Store(s.bucket != nil)
	s.sw.concurrencyLimit.Store(s.conc != nil)
	s.sw.instanceConcurrency.Store(rl.InstanceMaxConcurrency > 0)
	s.sw.retry.Store(true)
	s.sw.degrade.Store(true)
	s.sw.customLimit.Store(len(rl.Custom) > 0)
	return s
}

// Name 服务名。
func (s *Service) Name() string { return s.cfg.Name }

// Scheme 服务配置的 Scheme（如 http / https）。
func (s *Service) Scheme() string { return s.cfg.Scheme }

// ManualDegraded 是否处于手动降级。
func (s *Service) ManualDegraded() bool { return s.manual.Load() }

// Enabled 某项能力当前是否打开（含协议客户端注册的扩展能力）。
func (s *Service) Enabled(f Feature) bool { return s.featureOn(f) }

// FeatureHandler 协议客户端注册的扩展能力（如 httpc 的 stale_cache），纳入统一的开关、查询与 Admin。
type FeatureHandler struct {
	Get        func() bool
	Set        func(on bool)
	Configured func() bool // 为 nil 表示总是可以打开
}

// RegisterFeature 注册扩展能力；重复注册覆盖。
func (s *Service) RegisterFeature(f Feature, h FeatureHandler) error {
	if s.builtinFeature(f) {
		return fmt.Errorf("govern: feature %q is built in", f)
	}
	if h.Get == nil || h.Set == nil {
		return errors.New("govern: FeatureHandler requires Get and Set")
	}
	s.extMu.Lock()
	if _, ok := s.extFeat[f]; !ok {
		s.extFeatO = append(s.extFeatO, f)
	}
	s.extFeat[f] = h
	s.extMu.Unlock()
	return nil
}

// RegisterStats 注册扩展统计，出现在 ServiceStats.Extensions[name] 中（Admin 接口可见）。
func (s *Service) RegisterStats(name string, fn func() any) {
	s.extMu.Lock()
	s.extStats[name] = fn
	s.extMu.Unlock()
}

// ---------------------------------------------------------------------------
// 人工操作（Governor 按服务名委托到 Service）
// ---------------------------------------------------------------------------

// DisableInstance 人工摘除单个实例。
func (g *Governor) DisableInstance(service, addr string, opt DisableOptions) error {
	s, err := g.Service(service)
	if err != nil {
		return err
	}
	ins, err := s.cluster.lookup(addr)
	if err != nil {
		return err
	}
	return s.cluster.disable([]*Instance{ins}, opt)
}

// DisableByTag 按标签批量摘除，返回命中的实例数。
func (g *Governor) DisableByTag(service, key, value string, opt DisableOptions) (int, error) {
	s, err := g.Service(service)
	if err != nil {
		return 0, err
	}
	targets := s.cluster.byTag(key, value)
	if err := s.cluster.disable(targets, opt); err != nil {
		return 0, err
	}
	return len(targets), nil
}

// EnableInstance 恢复被人工摘除的实例（恢复后进入慢启动）。
func (g *Governor) EnableInstance(service, addr string) error {
	s, err := g.Service(service)
	if err != nil {
		return err
	}
	ins, err := s.cluster.lookup(addr)
	if err != nil {
		return err
	}
	s.cluster.enable([]*Instance{ins})
	return nil
}

// EnableByTag 按标签批量恢复，返回命中的实例数。
func (g *Governor) EnableByTag(service, key, value string) (int, error) {
	s, err := g.Service(service)
	if err != nil {
		return 0, err
	}
	targets := s.cluster.byTag(key, value)
	s.cluster.enable(targets)
	return len(targets), nil
}

// SetInstanceWeight 调整实例权重；权重为 0 等价于摘除（不受 MaxOffRatio 保护）。
func (g *Governor) SetInstanceWeight(service, addr string, weight int) error {
	if weight < 0 {
		return errors.New("govern: weight must be >= 0")
	}
	s, err := g.Service(service)
	if err != nil {
		return err
	}
	ins, err := s.cluster.lookup(addr)
	if err != nil {
		return err
	}
	s.cluster.setWeight(ins, weight)
	return nil
}

// SetDegrade 手动降级开关。打开后 Acquire 返回 ErrManualDegrade，由协议客户端直接走降级兜底。
func (g *Governor) SetDegrade(service string, on bool) error {
	s, err := g.Service(service)
	if err != nil {
		return err
	}
	if s.manual.Swap(on) != on {
		g.emit(Event{Service: service, Type: EventDegradeSwitch, Detail: fmt.Sprintf("manual degrade=%v", on)})
	}
	return nil
}

// ---------------------------------------------------------------------------
// 动态实例列表（外部注入 / 服务发现）
// ---------------------------------------------------------------------------

// SetInstances 用新的全量实例列表更新服务（注册中心推送、外部注入）。
//
//   - 按地址增量合并：已存在的实例保留熔断、人工摘除、统计状态；新增实例按 Warmup 慢启动；
//     消失的实例不再分配新请求，在途请求自然结束，并在 Tombstone 时长内保留状态以便重新出现时恢复。
//   - 权重只在与上次配置值不同时才覆盖，人工调整（SetInstanceWeight）不会被相同的推送冲掉。
//   - 只保护「删除」：新增实例、权重 / 标签变化总是立即生效（滚动 / 蓝绿发布时新实例立即接流量）。
//   - 推送的列表相对基准（最近一次正常列表的实例数）可疑时（空列表、净减少超过 MaxShrinkRatio、低于 MinInstances），
//     消失的实例暂时保留并继续参与负载均衡：每个实例从消失起计时，ShrinkConfirm 后删除（后续推送不重新计时）；
//     列表恢复正常时立即删除；空列表不计时，需人工确认。可用 RemoveRetainedInstances / KeepRetainedInstances 人工处理。
func (g *Governor) SetInstances(service string, instances []InstanceConfig) (UpdateResult, error) {
	s, err := g.Service(service)
	if err != nil {
		return UpdateResult{}, err
	}
	return s.cluster.setInstances(instances)
}

// RemoveRetainedInstances 人工确认：立即删除全部保留中的实例（确认注册中心的缩容是真实的），
// 并以当前推送列表的规模作为新的基准。没有保留实例时返回 false。
func (g *Governor) RemoveRetainedInstances(service string) (UpdateResult, bool, error) {
	s, err := g.Service(service)
	if err != nil {
		return UpdateResult{}, false, err
	}
	res, ok := s.cluster.removeRetained()
	return res, ok, nil
}

// KeepRetainedInstances 人工保留：保留中的实例不再自动删除（判断注册中心数据有误），
// 直到下一次正常的列表更新。没有保留实例时返回 false。
func (g *Governor) KeepRetainedInstances(service string) (bool, error) {
	s, err := g.Service(service)
	if err != nil {
		return false, err
	}
	return s.cluster.keepRetained(), nil
}

// ---------------------------------------------------------------------------
// 健康与统计
// ---------------------------------------------------------------------------

// Health 服务健康概览，供上层路由（router）预先跳过不健康的服务。
type Health struct {
	Total         int  `json:"total"`          // 实例总数
	Available     int  `json:"available"`      // 当前可分配的实例数
	PanicMode     bool `json:"panic_mode"`     // 健康实例过少，已忽略熔断隔离
	BreakerOpen   bool `json:"breaker_open"`   // 服务熔断打开
	ManualDegrade bool `json:"manual_degrade"` // 手动降级中
}

// Healthy 有可用实例、未 panic、服务熔断未打开、未手动降级。
func (h Health) Healthy() bool {
	return h.Available > 0 && !h.PanicMode && !h.BreakerOpen && !h.ManualDegrade
}

// Health 返回服务健康概览。
func (g *Governor) Health(service string) (Health, error) {
	s, err := g.Service(service)
	if err != nil {
		return Health{}, err
	}
	return s.Health(), nil
}

// Health 返回服务健康概览。
func (s *Service) Health() Health {
	snap := s.cluster.current(monoNow())
	return Health{
		Total:         len(s.cluster.all()),
		Available:     len(snap.available),
		PanicMode:     snap.panic,
		BreakerOpen:   s.sw.serviceBreaker.Load() && s.breaker.currentState() == BreakerOpen,
		ManualDegrade: s.manual.Load(),
	}
}

// ServiceStats 服务级统计快照。
type ServiceStats struct {
	Name             string           `json:"name"`
	Requests         int64            `json:"requests"` // 逻辑调用数（HTTP 请求 / WS 会话 / Lease）
	Successes        int64            `json:"successes"`
	Failures         int64            `json:"failures"`
	RateLimited      int64            `json:"rate_limited"`
	BreakerRejected  int64            `json:"breaker_rejected"`
	NoInstance       int64            `json:"no_instance"`
	BreakerState     string           `json:"breaker_state"`
	ConcurrencyLimit int64            `json:"concurrency_limit"` // 0 表示不限制
	Inflight         int64            `json:"inflight"`
	ManualDegrade    bool             `json:"manual_degrade"`
	PanicMode        bool             `json:"panic_mode"`
	Features         map[Feature]bool `json:"features"` // 各治理能力的运行时开关
	Instances        []InstanceStats  `json:"instances"`
	Extensions       map[string]any   `json:"extensions,omitempty"` // 协议客户端的统计（如 http、ws）
	// InstancesUpdatedAt 最近一次动态更新实例列表的时间（SetInstances / discovery），静态配置为空。
	InstancesUpdatedAt *time.Time `json:"instances_updated_at,omitempty"`
	// RetainedInstances 注册中心列表骤降 / 为空时，已消失但暂时保留的实例。
	RetainedInstances *RetainedInstances `json:"retained_instances,omitempty"`
}

// InstanceStats 实例级统计快照。
type InstanceStats struct {
	Addr            string            `json:"addr"`
	State           InstanceState     `json:"state"`
	Tags            map[string]string `json:"tags,omitempty"`
	Weight          int64             `json:"weight"`
	EffectiveWeight float64           `json:"effective_weight"`
	Inflight        int64             `json:"inflight"` // 在途请求数；长连接即活跃会话数
	Requests        int64             `json:"requests"`
	Failures        int64             `json:"failures"`
	LatencyMs       float64           `json:"latency_ms"`
	Isolations      int64             `json:"isolations"`
	IsolatedUntil   *time.Time        `json:"isolated_until,omitempty"`
	Manual          *ManualOffInfo    `json:"manual,omitempty"`
}

// Stats 返回服务的统计快照。
func (g *Governor) Stats(service string) (ServiceStats, error) {
	s, err := g.Service(service)
	if err != nil {
		return ServiceStats{}, err
	}
	return s.Stats(), nil
}

// AllStats 返回所有服务的统计快照（按名字排序）。
func (g *Governor) AllStats() []ServiceStats {
	list := g.list()
	out := make([]ServiceStats, len(list))
	for i, s := range list {
		out[i] = s.Stats()
	}
	return out
}

// Stats 返回服务的统计快照。
func (s *Service) Stats() ServiceStats {
	now := monoNow()
	snap := s.cluster.current(now)
	st := ServiceStats{
		Name:            s.cfg.Name,
		Requests:        s.counters.requests.Load(),
		Successes:       s.counters.successes.Load(),
		Failures:        s.counters.failures.Load(),
		RateLimited:     s.counters.rateLimited.Load(),
		BreakerRejected: s.counters.breakerRejected.Load(),
		NoInstance:      s.counters.noInstance.Load(),
		BreakerState:    breakerDisabled.String(),
		ManualDegrade:   s.manual.Load(),
		PanicMode:       snap.panic,
		Features:        s.features(),
	}
	if s.sw.serviceBreaker.Load() {
		st.BreakerState = s.breaker.currentState().String()
	}
	if s.conc != nil {
		st.ConcurrencyLimit = s.conc.limit()
		st.Inflight = s.conc.inflight()
	}
	st.RetainedInstances = s.cluster.retainedInfo()
	s.cluster.mu.Lock()
	if !s.cluster.updatedAt.IsZero() {
		t := s.cluster.updatedAt
		st.InstancesUpdatedAt = &t
	}
	s.cluster.mu.Unlock()
	for _, ins := range s.cluster.all() {
		is := InstanceStats{
			Addr:            ins.addr,
			State:           ins.state(now),
			Tags:            ins.Tags(),
			Weight:          ins.weight.Load(),
			EffectiveWeight: ins.effectiveWeight(now),
			Inflight:        ins.inflight.Load(),
			Requests:        ins.requests.Load(),
			Failures:        ins.failures.Load(),
			LatencyMs:       float64(ins.Latency()) / 1e6,
			Isolations:      ins.breaker.stats(),
		}
		if ins.isolated(now) {
			is.IsolatedUntil = monoToTimePtr(ins.breaker.isolatedUntil.Load())
		}
		if m := ins.activeManual(now); m != nil {
			cp := *m
			is.Manual = &cp
		}
		st.Instances = append(st.Instances, is)
	}
	s.extMu.RLock()
	if len(s.extStats) > 0 {
		st.Extensions = make(map[string]any, len(s.extStats))
		for k, fn := range s.extStats {
			st.Extensions[k] = fn()
		}
	}
	s.extMu.RUnlock()
	return st
}
