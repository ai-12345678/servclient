package govern

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// QPS 限流：令牌桶
// ---------------------------------------------------------------------------

type tokenBucket struct {
	mu     sync.Mutex
	rate   float64 // 每纳秒生成的令牌数
	burst  float64
	tokens float64
	last   int64
}

func newTokenBucket(qps float64, burst int) *tokenBucket {
	return &tokenBucket{rate: qps / 1e9, burst: float64(burst), tokens: float64(burst), last: monoNow()}
}

func (b *tokenBucket) allow(now int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if now > b.last {
		b.tokens = min(b.burst, b.tokens+float64(now-b.last)*b.rate)
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// full 补充令牌后桶是否已满（即一段时间没有请求），用于淘汰空闲桶。
func (b *tokenBucket) full(now int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if now > b.last {
		b.tokens = min(b.burst, b.tokens+float64(now-b.last)*b.rate)
		b.last = now
	}
	return b.tokens >= b.burst
}

// ---------------------------------------------------------------------------
// 并发限流
// ---------------------------------------------------------------------------

type concurrencyLimiter interface {
	acquire() bool
	release(latency time.Duration, failed bool) // 请求完成并反馈样本
	abort()                                     // 已获得许可但未发出请求
	limit() int64
	inflight() int64
}

func tryAcquire(cur *atomic.Int64, limit int64) bool {
	for {
		n := cur.Load()
		if n >= limit {
			return false
		}
		if cur.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

type fixedLimiter struct {
	max int64
	cur atomic.Int64
}

func (l *fixedLimiter) acquire() bool               { return tryAcquire(&l.cur, l.max) }
func (l *fixedLimiter) release(time.Duration, bool) { l.cur.Add(-1) }
func (l *fixedLimiter) abort()                      { l.cur.Add(-1) }
func (l *fixedLimiter) limit() int64                { return l.max }
func (l *fixedLimiter) inflight() int64             { return l.cur.Load() }

// adaptiveLimiter 自适应并发限流，参考 brpc auto concurrency limiter：
//
//	limit = maxQPS * ((2+alpha) * noLoadLatency - avgLatency)
//
// 当延迟接近空载延迟时 limit 约为当前并发的 (1+alpha) 倍，可以继续增长；
// 当延迟上涨（排队）时 limit 迅速收缩。周期性地主动压低 limit，重新测量空载延迟。
type adaptiveLimiter struct {
	cfg AdaptiveConfig
	cur atomic.Int64
	lim atomic.Int64

	mu            sync.Mutex
	windowStart   int64
	count         int64
	failed        int64
	latSum        int64
	minLatency    float64 // ns
	maxQPS        float64
	nextRemeasure int64
	remeasuring   bool
}

func newAdaptiveLimiter(cfg AdaptiveConfig) *adaptiveLimiter {
	l := &adaptiveLimiter{cfg: cfg}
	l.lim.Store(int64(cfg.InitialLimit))
	return l
}

func (l *adaptiveLimiter) acquire() bool   { return tryAcquire(&l.cur, l.lim.Load()) }
func (l *adaptiveLimiter) abort()          { l.cur.Add(-1) }
func (l *adaptiveLimiter) limit() int64    { return l.lim.Load() }
func (l *adaptiveLimiter) inflight() int64 { return l.cur.Load() }

func (l *adaptiveLimiter) release(latency time.Duration, failed bool) {
	l.cur.Add(-1)
	now := monoNow()

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.windowStart == 0 {
		l.windowStart = now
		l.nextRemeasure = now + int64(l.cfg.RemeasureInterval)
	}
	l.count++
	l.latSum += int64(latency)
	if failed {
		l.failed++
	}

	elapsed := now - l.windowStart
	if elapsed < int64(l.cfg.SampleWindow) {
		return
	}
	if l.count < int64(l.cfg.MinSamples) {
		// 流量太小，样本没有统计意义，放弃本窗口。
		if elapsed > 4*int64(l.cfg.SampleWindow) {
			l.resetWindow(now)
		}
		return
	}

	avg := float64(l.latSum) / float64(l.count)
	qps := float64(l.count) / (float64(elapsed) / 1e9)

	switch {
	case l.remeasuring:
		l.minLatency = avg
		l.remeasuring = false
	case l.minLatency == 0 || avg < l.minLatency:
		l.minLatency = avg
	}
	if qps >= l.maxQPS {
		l.maxQPS = qps
	} else {
		l.maxQPS = l.maxQPS*0.9 + qps*0.1
	}

	next := l.maxQPS * ((2+l.cfg.Alpha)*l.minLatency - avg) / 1e9
	// 失败率高时额外收缩（失败请求通常延迟失真）。
	if fr := float64(l.failed) / float64(l.count); fr > 0.1 {
		next *= 1 - fr/2
	}
	if now >= l.nextRemeasure {
		next = float64(l.lim.Load()) * 0.5
		l.remeasuring = true
		jitter := 0.9 + rand.Float64()*0.2
		l.nextRemeasure = now + int64(float64(l.cfg.RemeasureInterval)*jitter)
	}
	l.lim.Store(int64(min(max(next, float64(l.cfg.MinLimit)), float64(l.cfg.MaxLimit))))
	l.resetWindow(now)
}

func (l *adaptiveLimiter) resetWindow(now int64) {
	l.windowStart = now
	l.count, l.failed, l.latSum = 0, 0, 0
}

// ---------------------------------------------------------------------------
// 重试预算：每个正常请求存入 ratio 个令牌，每次重试 / backup 消耗 1 个
// ---------------------------------------------------------------------------

type retryBudget struct {
	mu     sync.Mutex
	ratio  float64
	burst  float64
	tokens float64
}

func newRetryBudget(ratio, burst float64) *retryBudget {
	return &retryBudget{ratio: ratio, burst: burst, tokens: burst}
}

func (b *retryBudget) deposit() {
	if b.ratio < 0 {
		return
	}
	b.mu.Lock()
	b.tokens = min(b.burst, b.tokens+b.ratio)
	b.mu.Unlock()
}

func (b *retryBudget) withdraw() bool {
	if b.ratio < 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
