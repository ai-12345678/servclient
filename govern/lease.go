package govern

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"time"
)

// CallInfo 协议无关的调用描述，供负载均衡（HashKey）与自定义限流（LimitKey、Path、Header）读取。
type CallInfo struct {
	Service  string
	Protocol string // "http" / "ws" / 自定义
	Method   string // HTTP 方法；其它协议可留空
	Path     string
	Header   http.Header
	LimitKey string // 自定义限流的 key（如租户 ID）
	HashKey  string // 一致性哈希等均衡器的 key
}

// ---------------------------------------------------------------------------
// 服务级准入（HTTP 请求与 Lease 共用）
// ---------------------------------------------------------------------------

// admission 一次逻辑调用获得的服务级许可。
type admission struct {
	useConc    bool
	useBreaker bool
	probe      bool
	customRel  []func()
}

// admit 依次执行 QPS 限流 → 自定义限流 → 并发限流 → 服务熔断，被拒绝时归还已获得的许可并计数。
// 开关在这里读取一次，保证同一调用的获取与归还一致。
func (s *Service) admit(ctx context.Context, call *CallInfo) (admission, error) {
	now := monoNow()
	a := admission{
		useConc:    s.conc != nil && s.sw.concurrencyLimit.Load(),
		useBreaker: s.sw.serviceBreaker.Load(),
	}
	if s.bucket != nil && s.sw.rateLimit.Load() && !s.bucket.allow(now) {
		s.counters.rateLimited.Add(1)
		return a, ErrRateLimited
	}
	if s.sw.customLimit.Load() && len(s.cfg.RateLimit.Custom) > 0 {
		rel, err := s.acquireCustom(ctx, call)
		if err != nil {
			s.counters.rateLimited.Add(1)
			return a, err
		}
		a.customRel = rel
	}
	if a.useConc && !s.conc.acquire() {
		runReleases(a.customRel)
		s.counters.rateLimited.Add(1)
		return a, ErrConcurrencyLimited
	}
	if a.useBreaker {
		ok, p := s.breaker.allow(now)
		if !ok {
			if a.useConc {
				s.conc.abort()
			}
			runReleases(a.customRel)
			s.counters.breakerRejected.Add(1)
			return a, ErrServiceBreakerOpen
		}
		a.probe = p
	}
	return a, nil
}

// ---------------------------------------------------------------------------
// Lease：让其它协议（WebSocket、gRPC、自定义 TCP……）复用同一套治理
// ---------------------------------------------------------------------------

// LeaseOptions Acquire 的参数。
type LeaseOptions struct {
	// Call 可选，供自定义限流与负载均衡读取。
	Call *CallInfo
}

// Lease 一个逻辑会话（如一次 WebSocket 会话）持有的服务级许可：
// 并发名额、服务熔断（含半开探测资格）、自定义限流许可。会话结束时必须调用 Done 或 Cancel。
//
// 典型流程：
//
//	lease, err := svc.Acquire(ctx, govern.LeaseOptions{})
//	for {
//	    ep, err := lease.Pick()               // 选实例 + 占用实例名额
//	    ... 建连 ...
//	    ep.Record(latency, failed)           // 反馈给实例熔断 / P2C
//	    if failed { ep.Release(); if lease.AllowRetry() { continue } }
//	    break
//	}
//	... 会话结束 ...
//	ep.Release(); lease.Done(sessionFailed)   // 短请求用 lease.Complete(latency, failed)
//
// 并发使用：Pick / AllowRetry 不应并发调用；Done / Complete / Cancel 幂等（只有第一次生效）。
type Lease struct {
	s     *Service
	call  *CallInfo
	adm   admission
	tried []*Instance
	start time.Time
	done  atomic.Bool
}

// Acquire 对一个逻辑调用（HTTP 请求、WebSocket 会话……）执行服务级治理：
// 手动降级 → QPS → 自定义限流 → 并发 → 服务熔断。
// 被拒绝时返回 ErrManualDegrade / ErrRateLimited（可能包装自定义错误）/ ErrConcurrencyLimited /
// ErrServiceBreakerOpen，不执行降级兜底（由调用方的协议层自行降级）。
// 并发名额在 Done / Complete / Cancel 时归还，因此对长连接 MaxConcurrency 即为最大并发会话数。
func (s *Service) Acquire(ctx context.Context, opts LeaseOptions) (*Lease, error) {
	call := opts.Call
	if call == nil {
		call = &CallInfo{}
	}
	if call.Service == "" {
		call.Service = s.cfg.Name
	}
	s.counters.requests.Add(1)
	if s.manual.Load() {
		return nil, ErrManualDegrade
	}
	adm, err := s.admit(ctx, call)
	if err != nil {
		return nil, err
	}
	s.budget.deposit()
	return &Lease{s: s, call: call, adm: adm, start: time.Now()}, nil
}

// Service 服务名。
func (l *Lease) Service() string { return l.s.cfg.Name }

// Scheme 服务配置的 Scheme（如 http / https），协议层可据此推导 ws / wss。
func (l *Lease) Scheme() string { return l.s.cfg.Scheme }

// Attempts 已经 Pick 过的次数。
func (l *Lease) Attempts() int { return len(l.tried) }

// Pick 按负载均衡选一个可用实例并占用实例并发名额（InstanceMaxConcurrency）。
// 会避开本 Lease 已经选过的实例（Balancer 实现 RetryAwareBalancer 时由其自行决定）。
// 返回 ErrNoAvailableInstance 或 ErrInstanceOverloaded（可再次 Pick 换实例）。
func (l *Lease) Pick() (*Endpoint, error) {
	ins, err := l.s.pick(l.call, l.tried)
	if err != nil {
		l.s.counters.noInstance.Add(1)
		return nil, err
	}
	l.tried = append(l.tried, ins)
	limit := 0
	if l.s.sw.instanceConcurrency.Load() {
		limit = l.s.cfg.RateLimit.InstanceMaxConcurrency
	}
	if !ins.acquire(int64(limit)) {
		return nil, fmt.Errorf("%w: %s", ErrInstanceOverloaded, ins.addr)
	}
	return &Endpoint{s: l.s, ins: ins}, nil
}

// AllowRetry 是否允许再尝试一次：受 retry 开关与重试预算约束，返回 true 时消耗一个预算令牌。
func (l *Lease) AllowRetry() bool {
	return l.s.sw.retry.Load() && l.s.budget.withdraw()
}

// Done 长会话结束（WebSocket、流式响应）：归还服务级许可，按 failed 反馈服务熔断，计入 Successes / Failures。
// 会话时长不作为自适应限流的延迟样本，也不参与慢调用判定。
func (l *Lease) Done(failed bool) {
	o := outcomeSuccess
	if failed {
		o = outcomeFailure
	}
	l.finish(o, 0, false)
}

// Complete 短请求结束：与 Done 相同，另外把 latency 作为自适应并发限流的样本，
// 并按 ServiceBreakerConfig.SlowCallThreshold 把慢调用计为服务熔断的失败。
func (l *Lease) Complete(latency time.Duration, failed bool) {
	o := outcomeSuccess
	if failed {
		o = outcomeFailure
	}
	l.finish(o, latency, true)
}

// Cancel 调用方主动放弃（如 ctx 取消）：归还许可，不计入成功 / 失败与熔断。
func (l *Lease) Cancel() { l.finish(outcomeIgnore, 0, false) }

func (l *Lease) finish(o outcome, latency time.Duration, sample bool) {
	if !l.done.CompareAndSwap(false, true) {
		return
	}
	if l.adm.useConc {
		if sample && o != outcomeIgnore {
			l.s.conc.release(latency, o == outcomeFailure)
		} else {
			l.s.conc.abort()
		}
	}
	if l.adm.useBreaker {
		bo := o
		if sample && bo == outcomeSuccess && l.s.breaker.cfg.SlowCallThreshold > 0 && latency > l.s.breaker.cfg.SlowCallThreshold {
			bo = outcomeFailure
		}
		l.s.breaker.done(monoNow(), bo, l.adm.probe)
	}
	runReleases(l.adm.customRel)
	switch o {
	case outcomeSuccess:
		l.s.counters.successes.Add(1)
	case outcomeFailure:
		l.s.counters.failures.Add(1)
	}
}

// Endpoint Lease.Pick 选中的实例，持有实例并发名额直到 Release。
type Endpoint struct {
	s        *Service
	ins      *Instance
	released atomic.Bool
}

// Addr 实例地址 host:port。
func (e *Endpoint) Addr() string { return e.ins.addr }

// Tag 实例标签。
func (e *Endpoint) Tag(key string) string { return e.ins.Tag(key) }

// Record 反馈一次结果给实例熔断与 P2C（延迟 EWMA、失败惩罚），可多次调用（如握手一次、会话异常结束一次）。
func (e *Endpoint) Record(latency time.Duration, failed bool) {
	if e.ins.record(monoNow(), latency, failed) {
		e.s.cluster.markDirty()
	}
}

// Release 归还实例并发名额。幂等。
func (e *Endpoint) Release() {
	if e.released.CompareAndSwap(false, true) {
		e.ins.release()
	}
}

// pick 从可用快照中选实例，尽量避开本次调用已经尝试过的实例。
func (s *Service) pick(call *CallInfo, tried []*Instance) (*Instance, error) {
	snap := s.cluster.current(monoNow())
	cands := snap.available
	if len(cands) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNoAvailableInstance, s.cfg.Name)
	}
	if rb, ok := s.cfg.Balancer.(RetryAwareBalancer); ok {
		// 感知重试的均衡器：拿到全部可用实例和已试实例，自行决定是否避开
		ins := rb.PickWithInfo(cands, PickInfo{Attempt: len(tried) + 1, Tried: tried, Call: call})
		if ins == nil {
			return nil, fmt.Errorf("%w: %s (balancer returned nil)", ErrNoAvailableInstance, s.cfg.Name)
		}
		return ins, nil
	}
	if len(tried) > 0 && len(cands) > 1 {
		filtered := make([]*Instance, 0, len(cands))
		for _, ins := range cands {
			if !slices.Contains(tried, ins) {
				filtered = append(filtered, ins)
			}
		}
		if len(filtered) > 0 {
			cands = filtered
		}
	}
	ins := s.cfg.Balancer.Pick(cands, call)
	if ins == nil {
		return nil, fmt.Errorf("%w: %s (balancer returned nil)", ErrNoAvailableInstance, s.cfg.Name)
	}
	return ins, nil
}
