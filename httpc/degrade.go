package httpc

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// DegradeDecision 自定义降级判定的结果。
type DegradeDecision int

const (
	DegradeDefault DegradeDecision = iota // 按 Triggers 判定
	DegradeYes                            // 降级
	DegradeNo                             // 不降级
)

// DegradeFunc 自定义降级判定，只在请求失败时调用。
// cause 为失败原因：ErrRateLimited / ErrServiceBreakerOpen / ErrNoAvailableInstance / 超时 / 网络错误，
// 或 *StatusError、*FailureError（此时 resp 为失败的响应，否则 resp 为 nil）。手动降级不经过此判定。
type DegradeFunc func(req *Request, resp *Response, cause error) DegradeDecision

// Degradable 可选：由 Execute / ExecuteStream 的响应类型实现，降级时直接给自身填充兜底数据，
// 不经过 Decode / OnFrame。返回 nil 表示兜底成功（Execute 返回 resp.Degraded=true、err=nil）；
// 返回错误则 Execute 返回该错误。等价于为本次请求设置了 Request.Fallback，优先于服务级兜底。
type Degradable interface {
	Degrade(cause error) error
}

type degrader struct {
	cfg   *DegradeConfig // 非 nil（未配置时为默认配置）
	cache *staleCache    // nil 表示未配置 StaleCacheTTL
	// cacheOn stale cache 运行时开关：关闭时既不写入也不读取。
	cacheOn atomic.Bool
}

func newDegrader(cfg *DegradeConfig) *degrader {
	if cfg == nil {
		cfg = &DegradeConfig{Triggers: TriggerDefault}
	}
	d := &degrader{cfg: cfg}
	if cfg != nil && cfg.StaleCacheTTL > 0 {
		d.cache = &staleCache{ttl: int64(cfg.StaleCacheTTL), size: cfg.StaleCacheSize, m: make(map[string]cacheEntry)}
		d.cacheOn.Store(true)
	}
	return d
}

// triggeredBy 判断失败是否需要自动降级：请求级 DegradeIf > 服务级 DegradeIf > Triggers。
func (d *degrader) triggeredBy(req *Request, resp *Response, cause error) bool {
	if cause == nil {
		return false
	}
	fn := req.DegradeIf
	if fn == nil {
		fn = d.cfg.DegradeIf
	}
	if fn != nil {
		switch fn(req, resp, cause) {
		case DegradeYes:
			return true
		case DegradeNo:
			return false
		}
	}
	t := d.cfg.Triggers
	var se *StatusError
	var fe *FailureError
	switch {
	case IsLimited(cause):
		return t&TriggerRateLimited != 0
	case errors.Is(cause, ErrServiceBreakerOpen):
		return t&TriggerBreakerOpen != 0
	case errors.Is(cause, ErrNoAvailableInstance):
		return t&TriggerNoInstance != 0
	case errors.As(cause, &se), errors.As(cause, &fe):
		return t&TriggerFailureStatus != 0
	case IsTimeout(cause):
		return t&TriggerTimeout != 0
	default:
		return t&TriggerError != 0
	}
}

// fallback 依次尝试请求级 Fallback、服务级 Fallback、stale cache、静态响应。handled=false 表示没有可用兜底。
func (d *degrader) fallback(ctx context.Context, req *Request, cause error) (resp *Response, err error, handled bool) {
	fb := req.Fallback
	if fb == nil {
		fb = d.cfg.Fallback
	}
	if fb != nil {
		resp, err = fb(ctx, req, cause)
		if resp != nil {
			resp.Degraded, resp.DegradeCause = true, cause
		}
		return resp, err, true
	}
	if d.cache != nil && d.cacheOn.Load() {
		if r := d.cache.get(req.cacheKey()); r != nil {
			r.Degraded, r.DegradeCause = true, cause
			return r, nil, true
		}
	}
	if d.cfg.Static != nil {
		r := d.cfg.Static.clone()
		r.Degraded, r.DegradeCause = true, cause
		return r, nil, true
	}
	return nil, nil, false
}

func (d *degrader) remember(req *Request, resp *Response) {
	if d.cache == nil || !d.cacheOn.Load() {
		return
	}
	if m := req.method(); m != http.MethodGet && m != http.MethodHead {
		return
	}
	d.cache.put(req.cacheKey(), resp)
}

type cacheEntry struct {
	resp *Response
	at   int64
}

type staleCache struct {
	ttl  int64
	size int
	mu   sync.Mutex
	m    map[string]cacheEntry
}

func (c *staleCache) put(key string, resp *Response) {
	r := resp.clone()
	r.Instance, r.Attempts, r.Latency = "", 0, 0
	now := monoNow()
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[key]; !ok && len(c.m) >= c.size {
		// 先清理过期条目，仍然满则随机淘汰一个。
		for k, e := range c.m {
			if now-e.at > c.ttl {
				delete(c.m, k)
			}
		}
		if len(c.m) >= c.size {
			for k := range c.m {
				delete(c.m, k)
				break
			}
		}
	}
	c.m[key] = cacheEntry{resp: r, at: now}
}

func (c *staleCache) get(key string) *Response {
	c.mu.Lock()
	e, ok := c.m[key]
	c.mu.Unlock()
	if !ok || monoNow()-e.at > c.ttl {
		return nil
	}
	return e.resp.clone()
}

// setCache 运行时开关 stale cache；关闭时清空已缓存的响应，再次打开从空缓存开始。
func (d *degrader) setCache(on bool) bool {
	prev := d.cacheOn.Swap(on)
	if prev && !on {
		d.cache.clear()
	}
	return prev
}

func (c *staleCache) clear() {
	c.mu.Lock()
	clear(c.m)
	c.mu.Unlock()
}

func (c *staleCache) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.m)
}

var monoBase = time.Now()

// monoNow 单调时钟（纳秒），不受系统时间跳变影响。
func monoNow() int64 { return int64(time.Since(monoBase)) }
