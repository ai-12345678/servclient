package httpc

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

var errAdminBlocked = errors.New("admin api blocked")

func TestCustomLimiterFuncByPath(t *testing.T) {
	a := newBackend(t, "A")
	block := LimiterFunc(func(_ context.Context, r *CallInfo) (func(), error) {
		if strings.HasPrefix(r.Path, "/admin") {
			return nil, errAdminBlocked
		}
		return nil, nil
	})
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{Custom: []Limiter{block}}})

	if _, err := c.Get(context.Background(), "svc", "/api"); err != nil {
		t.Fatalf("other paths pass: %v", err)
	}
	_, err := c.Get(context.Background(), "svc", "/admin/x")
	if !errors.Is(err, ErrRateLimited) || !IsLimited(err) || !errors.Is(err, errAdminBlocked) {
		t.Fatalf("want wrapped ErrRateLimited + original error, got %v", err)
	}
	if a.hits.Load() != 1 {
		t.Fatal("rejected request must not reach upstream")
	}
	if st, _ := c.Stats("svc"); st.RateLimited != 1 {
		t.Fatalf("rate_limited=%d", st.RateLimited)
	}
}

func TestKeyedLimiterPerTenant(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{
		Custom: []Limiter{NewKeyedLimiter(1, 1, nil, WithKeyRate("vip", 100, 3))},
	}})
	do := func(key string) error {
		_, err := c.Do(context.Background(), "svc", &Request{Path: "/", LimitKey: key})
		return err
	}
	if do("t1") != nil || !errors.Is(do("t1"), ErrRateLimited) {
		t.Fatal("tenant t1: burst 1 then limited")
	}
	if do("t2") != nil {
		t.Fatal("tenant t2 has its own bucket")
	}
	for i := 0; i < 3; i++ {
		if err := do("vip"); err != nil {
			t.Fatalf("vip burst 3: %v", err)
		}
	}
	for i := 0; i < 5; i++ {
		if do("") != nil {
			t.Fatal("empty key is not limited")
		}
	}
}

func TestKeyedLimiterByHeaderAndEviction(t *testing.T) {
	a := newBackend(t, "A")
	byUser := NewKeyedLimiter(1, 1, func(r *CallInfo) string { return r.Header.Get("X-User") }, WithMaxKeys(2))
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{Custom: []Limiter{byUser}}})
	call := func(u string) error {
		_, err := c.Do(context.Background(), "svc", &Request{Path: "/", Header: http.Header{"X-User": {u}}})
		return err
	}
	if call("u1") != nil || call("u1") == nil {
		t.Fatal("per-header key")
	}
	call("u2")
	if call("u3") != nil { // 超过 maxKeys：触发淘汰，新 key 仍可正常限流（淘汰上限的单测见 govern 包）
		t.Fatal("new key after eviction")
	}
}

// 并发类自定义规则：release 在请求结束时调用；被后续环节拒绝时也调用。
type countingLimiter struct {
	max      int64
	cur      atomic.Int64
	released atomic.Int64
}

func (l *countingLimiter) Acquire(context.Context, *CallInfo) (func(), error) {
	if l.cur.Add(1) > l.max {
		l.cur.Add(-1)
		return nil, errors.New("too many")
	}
	return func() { l.cur.Add(-1); l.released.Add(1) }, nil
}

func TestCustomLimiterReleaseLifecycle(t *testing.T) {
	a := newBackend(t, "A")
	a.delay.Store(int64(100 * time.Millisecond))
	cl := &countingLimiter{max: 1}
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{Custom: []Limiter{cl}}})

	done := make(chan struct{})
	go func() { get(t, c); close(done) }()
	time.Sleep(30 * time.Millisecond)
	if _, err := get(t, c); !IsLimited(err) {
		t.Fatalf("second concurrent request should be limited by custom rule: %v", err)
	}
	<-done
	if cl.cur.Load() != 0 || cl.released.Load() != 1 {
		t.Fatalf("release must be called once at request end: cur=%d released=%d", cl.cur.Load(), cl.released.Load())
	}

	// 被后续的内置并发限流拒绝时，已获得的自定义许可要归还
	b := newBackend(t, "B")
	b.delay.Store(int64(100 * time.Millisecond))
	cl2 := &countingLimiter{max: 10}
	c2, _ := newTestClient(t, ServiceConfig{Instances: instances(b), RateLimit: RateLimitConfig{
		MaxConcurrency: 1, Custom: []Limiter{cl2},
	}})
	go get(t, c2)
	time.Sleep(30 * time.Millisecond)
	if _, err := get(t, c2); !errors.Is(err, ErrConcurrencyLimited) {
		t.Fatalf("want ErrConcurrencyLimited, got %v", err)
	}
	time.Sleep(120 * time.Millisecond)
	if cl2.cur.Load() != 0 || cl2.released.Load() != 2 {
		t.Fatalf("custom permits leaked: cur=%d released=%d", cl2.cur.Load(), cl2.released.Load())
	}
}

func TestCustomLimiterChainOrderAndStreamRelease(t *testing.T) {
	srv, _ := sseServer(t, 200, 3, 10*time.Millisecond)
	first := &countingLimiter{max: 10}
	deny := LimiterFunc(func(_ context.Context, r *CallInfo) (func(), error) {
		if r.LimitKey == "deny" {
			return nil, errors.New("denied by second rule")
		}
		return nil, nil
	})
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(srv)}},
		RateLimit: RateLimitConfig{Custom: []Limiter{first, deny}},
	})
	_, err := c.Do(context.Background(), "svc", &Request{Path: "/", LimitKey: "deny"})
	if !IsLimited(err) || first.cur.Load() != 0 || first.released.Load() != 1 {
		t.Fatalf("earlier permits must be released when a later rule rejects: err=%v cur=%d", err, first.cur.Load())
	}

	resp, err := c.Do(context.Background(), "svc", &Request{Path: "/", Stream: true, Timeout: -1})
	if err != nil {
		t.Fatal(err)
	}
	if first.cur.Load() != 1 {
		t.Fatal("open stream should hold the custom permit")
	}
	readAllEvents(t, resp.Stream)
	if first.cur.Load() != 0 {
		t.Fatal("custom permit must be released at stream end")
	}
}

func TestCustomLimitDegradeAndSwitch(t *testing.T) {
	a := newBackend(t, "A")
	denyAll := LimiterFunc(func(context.Context, *CallInfo) (func(), error) { return nil, errors.New("deny") })
	c, events := newTestClient(t, ServiceConfig{
		Instances: instances(a),
		RateLimit: RateLimitConfig{Custom: []Limiter{denyAll}},
		Degrade:   &DegradeConfig{Static: &Response{StatusCode: 200, Body: []byte("fallback")}},
	})
	resp, err := get(t, c)
	if err != nil || !resp.Degraded || !IsLimited(resp.DegradeCause) {
		t.Fatalf("custom limit should trigger degrade: %v %+v", err, resp)
	}
	c.SetFeature("svc", FeatureCustomLimit, false)
	if resp := mustGet(t, c); resp.Degraded {
		t.Fatal("custom_limit off: requests should pass")
	}
	c.SetFeature("svc", FeatureCustomLimit, true)
	if resp := mustGet(t, c); !resp.Degraded {
		t.Fatal("custom_limit on again")
	}
	if fs, _ := c.Features("svc"); !fs[FeatureCustomLimit] {
		t.Fatal("feature state")
	}
	found := false
	for _, e := range *events {
		found = found || (e.Type == EventFeatureSwitch && strings.Contains(e.Detail, "custom_limit"))
	}
	if !found {
		t.Fatal("missing feature_switch event")
	}

	c2, _ := newTestClient(t, ServiceConfig{Instances: instances(a)})
	if err := c2.SetFeature("svc", FeatureCustomLimit, true); !errors.Is(err, ErrFeatureNotConfigured) {
		t.Fatalf("want ErrFeatureNotConfigured, got %v", err)
	}
}

func TestCustomLimiterFailOpen(t *testing.T) {
	a := newBackend(t, "A")
	redisDown := LimiterFunc(func(context.Context, *CallInfo) (func(), error) {
		// 模拟分布式限流后端不可用：选择放行（fail-open）
		return nil, nil
	})
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{Custom: []Limiter{redisDown}}})
	mustGet(t, c)
}
