package govern

import (
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// 实例级熔断（参考 brpc CircuitBreaker）
// ---------------------------------------------------------------------------

// emaRecorder 用指数移动平均统计错误率。从 0 开始累积，天然具备冷启动保护。
type emaRecorder struct {
	alpha     float64
	threshold float64
	rate      float64
}

func newEMA(window int, threshold float64) emaRecorder {
	if window <= 0 {
		return emaRecorder{}
	}
	return emaRecorder{alpha: 2 / float64(window+1), threshold: threshold}
}

func (e *emaRecorder) add(failed bool) bool {
	if e.alpha == 0 {
		return false
	}
	v := 0.0
	if failed {
		v = 1
	}
	e.rate += e.alpha * (v - e.rate)
	return e.rate >= e.threshold
}

type instanceBreaker struct {
	cfg           InstanceBreakerConfig
	isolatedUntil atomic.Int64 // 单调时间

	mu          sync.Mutex
	short, long emaRecorder
	consecutive int
	isolation   time.Duration // 最近一次的隔离时长
	lastEnd     int64         // 最近一次隔离结束时间
	isolations  int64
}

func newInstanceBreaker(cfg InstanceBreakerConfig) *instanceBreaker {
	b := &instanceBreaker{cfg: cfg}
	b.resetLocked()
	return b
}

func (b *instanceBreaker) resetLocked() {
	b.short = newEMA(b.cfg.ShortWindow, b.cfg.ShortErrRate)
	b.long = newEMA(b.cfg.LongWindow, b.cfg.LongErrRate)
	b.consecutive = 0
}

func (b *instanceBreaker) isolated(now int64) bool { return now < b.isolatedUntil.Load() }

// reset 清除隔离与统计（运行时关闭实例熔断时调用）。
func (b *instanceBreaker) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.isolatedUntil.Store(0)
	b.isolation, b.lastEnd = 0, 0
	b.resetLocked()
}

func (b *instanceBreaker) currentIsolation() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.isolation
}

func (b *instanceBreaker) stats() (isolations int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.isolations
}

// record 返回本次是否触发隔离。
func (b *instanceBreaker) record(now int64, failed bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	// 隔离期间（panic 模式下仍可能有流量）的结果不计入，避免反复延长隔离。
	if b.isolated(now) {
		return false
	}
	if failed {
		b.consecutive++
	} else {
		b.consecutive = 0
	}
	trip := b.cfg.ConsecutiveFailures > 0 && b.consecutive >= b.cfg.ConsecutiveFailures
	if b.short.add(failed) {
		trip = true
	}
	if b.long.add(failed) {
		trip = true
	}
	if !trip {
		return false
	}

	// 恢复后短时间内再次被隔离：隔离时长翻倍；否则回到最小值。
	d := b.cfg.MinIsolation
	if b.lastEnd > 0 && now-b.lastEnd < int64(b.cfg.MaxIsolation) {
		d = min(max(b.isolation*2, b.cfg.MinIsolation), b.cfg.MaxIsolation)
	}
	b.isolation = d
	b.lastEnd = now + int64(d)
	b.isolatedUntil.Store(b.lastEnd)
	b.isolations++
	b.resetLocked()
	return true
}

// ---------------------------------------------------------------------------
// 服务级熔断：滑动窗口 + 三态状态机
// ---------------------------------------------------------------------------

// BreakerState 服务级熔断状态。
type BreakerState int

const (
	BreakerClosed BreakerState = iota
	BreakerOpen
	BreakerHalfOpen
	breakerDisabled
)

func (s BreakerState) String() string {
	switch s {
	case BreakerClosed:
		return "closed"
	case BreakerOpen:
		return "open"
	case BreakerHalfOpen:
		return "half_open"
	default:
		return "disabled"
	}
}

type outcome int

const (
	outcomeSuccess outcome = iota
	outcomeFailure
	outcomeIgnore // 调用方主动取消等，不计入统计
)

type bucket struct {
	start         int64
	total, failed int64
}

type serviceBreaker struct {
	cfg      ServiceBreakerConfig
	bucketNs int64
	onChange func(from, to BreakerState)

	mu            sync.Mutex
	state         BreakerState
	openedAt      int64
	buckets       []bucket
	probeInflight int
	probeSuccess  int
}

func newServiceBreaker(cfg ServiceBreakerConfig, onChange func(from, to BreakerState)) *serviceBreaker {
	return &serviceBreaker{
		cfg:      cfg,
		bucketNs: max(int64(cfg.Window)/int64(cfg.Buckets), 1),
		buckets:  make([]bucket, cfg.Buckets),
		onChange: onChange,
	}
}

// reset 回到 Closed 并清空窗口（运行时开关服务熔断时调用）。
func (b *serviceBreaker) reset() {
	b.mu.Lock()
	b.state = BreakerClosed
	b.probeInflight, b.probeSuccess = 0, 0
	clear(b.buckets)
	b.mu.Unlock()
}

func (b *serviceBreaker) currentState() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// allow 返回是否放行，以及该请求是否为半开探测请求。
func (b *serviceBreaker) allow(now int64) (ok, probe bool) {
	b.mu.Lock()
	var from, to BreakerState
	changed := false
	defer func() {
		b.mu.Unlock()
		if changed && b.onChange != nil {
			b.onChange(from, to)
		}
	}()

	switch b.state {
	case BreakerClosed:
		return true, false
	case BreakerOpen:
		if now-b.openedAt < int64(b.cfg.OpenDuration) {
			return false, false
		}
		from, to, changed = BreakerOpen, BreakerHalfOpen, true
		b.state = BreakerHalfOpen
		b.probeInflight, b.probeSuccess = 0, 0
		fallthrough
	default: // HalfOpen
		if b.probeInflight+b.probeSuccess >= b.cfg.HalfOpenRequests {
			return false, false
		}
		b.probeInflight++
		return true, true
	}
}

func (b *serviceBreaker) done(now int64, o outcome, probe bool) {
	b.mu.Lock()
	var from, to BreakerState
	changed := false
	defer func() {
		b.mu.Unlock()
		if changed && b.onChange != nil {
			b.onChange(from, to)
		}
	}()

	if probe {
		if b.state != BreakerHalfOpen {
			return
		}
		b.probeInflight--
		switch o {
		case outcomeFailure:
			from, to, changed = BreakerHalfOpen, BreakerOpen, true
			b.trip(now)
		case outcomeSuccess:
			b.probeSuccess++
			if b.probeSuccess >= b.cfg.HalfOpenRequests {
				from, to, changed = BreakerHalfOpen, BreakerClosed, true
				b.state = BreakerClosed
				clear(b.buckets)
			}
		}
		return
	}
	// 熔断打开前就已放行的请求，结果到达时不再计入。
	if b.state != BreakerClosed || o == outcomeIgnore {
		return
	}

	slot := now / b.bucketNs
	bk := &b.buckets[slot%int64(len(b.buckets))]
	if bk.start != slot*b.bucketNs {
		*bk = bucket{start: slot * b.bucketNs}
	}
	bk.total++
	if o == outcomeFailure {
		bk.failed++
	}

	var total, failed int64
	windowStart := now - int64(b.cfg.Window)
	for _, x := range b.buckets {
		if x.start > windowStart {
			total += x.total
			failed += x.failed
		}
	}
	if total >= int64(b.cfg.MinRequests) && float64(failed) >= b.cfg.ErrRate*float64(total) {
		from, to, changed = BreakerClosed, BreakerOpen, true
		b.trip(now)
	}
}

func (b *serviceBreaker) trip(now int64) {
	b.state = BreakerOpen
	b.openedAt = now
	b.probeInflight, b.probeSuccess = 0, 0
}
