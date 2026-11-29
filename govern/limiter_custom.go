package govern

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Limiter 自定义限流规则（按用户 / 租户 / 接口限流、接入 Redis 等分布式限流……）。
//
// 在内置 QPS 限流之后、内置并发限流和服务熔断之前调用，按逻辑请求计数（重试不会重复调用）。
//
//   - 放行：返回 (release, nil)。release 可为 nil；非 nil 时在请求结束时调用一次
//     （流式请求在流结束时调用；请求被后续的限流或熔断拒绝时也会调用），适合实现并发类规则。
//   - 拒绝：返回非 nil 错误。SDK 会把它包装成 ErrRateLimited（IsLimited 为 true，
//     可用 errors.Is / As 取回原始错误），计入 RateLimited 统计，并按 TriggerRateLimited 触发降级。
//   - 限流器自身故障（如 Redis 不可用）时，返回 (nil, nil) 即为放行（fail-open），返回错误即为拒绝（fail-close）。
type Limiter interface {
	Acquire(ctx context.Context, req *CallInfo) (release func(), err error)
}

// LimiterFunc 把普通函数适配为 Limiter。
type LimiterFunc func(ctx context.Context, req *CallInfo) (release func(), err error)

func (f LimiterFunc) Acquire(ctx context.Context, req *CallInfo) (func(), error) { return f(ctx, req) }

// acquireCustom 依次执行自定义限流器；任一拒绝时归还已获得的许可。
func (s *Service) acquireCustom(ctx context.Context, call *CallInfo) (releases []func(), err error) {
	for _, l := range s.cfg.RateLimit.Custom {
		rel, err := l.Acquire(ctx, call)
		if err != nil {
			runReleases(releases)
			if !errors.Is(err, ErrRateLimited) {
				err = fmt.Errorf("%w: %w", ErrRateLimited, err)
			}
			return nil, err
		}
		if rel != nil {
			releases = append(releases, rel)
		}
	}
	return releases, nil
}

func runReleases(rs []func()) {
	for i := len(rs) - 1; i >= 0; i-- {
		rs[i]()
	}
}

// ---------------------------------------------------------------------------
// 内置实现：按 key 分桶的 QPS 限流
// ---------------------------------------------------------------------------

// KeyedLimiterOption 配置 NewKeyedLimiter。
type KeyedLimiterOption func(*keyedLimiter)

// WithMaxKeys 最多同时跟踪的 key 数（默认 10000）；超过时优先淘汰已空闲的桶。
func WithMaxKeys(n int) KeyedLimiterOption {
	return func(l *keyedLimiter) {
		if n > 0 {
			l.maxKeys = n
		}
	}
}

// WithKeyRate 为特定 key 单独指定速率（如 VIP 租户、重要接口），其它 key 使用默认速率。
func WithKeyRate(key string, qps float64, burst int) KeyedLimiterOption {
	return func(l *keyedLimiter) {
		l.overrides[key] = keyRate{qps: qps, burst: max(burst, 1)}
	}
}

// NewKeyedLimiter 按 key 分桶的令牌桶限流：每个 key 独立限速 qps、突发 burst。
// keyFn 从调用描述中取 key（如租户 ID、用户 ID、接口路径）；为 nil 时使用 CallInfo.LimitKey。
// key 为空字符串的请求不限流。
//
//	// 每个租户 100 QPS，租户 ID 在 Encode 中写入 r.LimitKey
//	govern.NewKeyedLimiter(100, 20, nil)
//	// 每个接口路径 50 QPS，/search 单独 10 QPS
//	govern.NewKeyedLimiter(50, 10, func(r *govern.Request) string { return r.Path }, govern.WithKeyRate("/search", 10, 2))
func NewKeyedLimiter(qps float64, burst int, keyFn func(*CallInfo) string, opts ...KeyedLimiterOption) Limiter {
	l := &keyedLimiter{
		def:       keyRate{qps: qps, burst: max(burst, 1)},
		keyFn:     keyFn,
		maxKeys:   10000,
		overrides: map[string]keyRate{},
		buckets:   map[string]*tokenBucket{},
	}
	if l.keyFn == nil {
		l.keyFn = func(c *CallInfo) string { return c.LimitKey }
	}
	for _, o := range opts {
		o(l)
	}
	return l
}

type keyRate struct {
	qps   float64
	burst int
}

type keyedLimiter struct {
	def       keyRate
	keyFn     func(*CallInfo) string
	maxKeys   int
	overrides map[string]keyRate

	mu      sync.Mutex
	buckets map[string]*tokenBucket
}

func (l *keyedLimiter) Acquire(_ context.Context, call *CallInfo) (func(), error) {
	key := l.keyFn(call)
	if key == "" {
		return nil, nil
	}
	now := monoNow()
	l.mu.Lock()
	b, ok := l.buckets[key]
	if !ok {
		if len(l.buckets) >= l.maxKeys {
			l.evictLocked(now)
		}
		r, ok := l.overrides[key]
		if !ok {
			r = l.def
		}
		b = newTokenBucket(r.qps, r.burst)
		l.buckets[key] = b
	}
	l.mu.Unlock()
	if !b.allow(now) {
		return nil, fmt.Errorf("%w: key %q", ErrRateLimited, key)
	}
	return nil, nil
}

// evictLocked 先淘汰已回满（空闲）的桶，仍超限时随机淘汰一个。
func (l *keyedLimiter) evictLocked(now int64) {
	for k, b := range l.buckets {
		if b.full(now) {
			delete(l.buckets, k)
		}
	}
	for k := range l.buckets {
		if len(l.buckets) < l.maxKeys {
			break
		}
		delete(l.buckets, k)
	}
}
