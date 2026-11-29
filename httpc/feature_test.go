package httpc

import (
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestToggleInstanceBreaker(t *testing.T) {
	good, bad := newBackend(t, "G"), newBackend(t, "BAD")
	bad.status.Store(500)
	c, events := newTestClient(t, ServiceConfig{
		Instances:       instances(good, bad),
		Balancer:        NewRoundRobin(),
		InstanceBreaker: InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: time.Minute},
		Protection:      ProtectionConfig{PanicThreshold: -1},
	})
	for i := 0; i < 10; i++ {
		get(t, c)
	}
	if instanceState(t, c, bad.addr()) != StateIsolated {
		t.Fatal("bad instance should be isolated")
	}

	// 关闭：隔离立即解除，坏实例重新接流量
	if err := c.SetFeature("svc", FeatureInstanceBreaker, false); err != nil {
		t.Fatal(err)
	}
	if instanceState(t, c, bad.addr()) != StateAvailable {
		t.Fatal("disabling breaker should release isolation")
	}
	before := bad.hits.Load()
	for i := 0; i < 10; i++ {
		get(t, c)
	}
	if bad.hits.Load()-before != 5 {
		t.Fatalf("with breaker off, RR should send half the traffic to bad: %d", bad.hits.Load()-before)
	}

	// 再打开：重新统计，2 次失败后再次隔离
	c.SetFeature("svc", FeatureInstanceBreaker, true)
	for i := 0; i < 10; i++ {
		get(t, c)
	}
	if instanceState(t, c, bad.addr()) != StateIsolated {
		t.Fatal("re-enabled breaker should isolate again")
	}
	n := 0
	for _, e := range *events {
		if e.Type == EventFeatureSwitch {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("want 2 feature_switch events, got %d", n)
	}
}

func TestInstanceBreakerDisabledInConfigCanBeEnabled(t *testing.T) {
	bad := newBackend(t, "BAD")
	good := newBackend(t, "G")
	bad.status.Store(500)
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(good, bad),
		Balancer:        NewRoundRobin(),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true, ConsecutiveFailures: 2, MinIsolation: time.Minute},
		Protection:      ProtectionConfig{PanicThreshold: -1},
	})
	if fs, _ := c.Features("svc"); fs[FeatureInstanceBreaker] {
		t.Fatal("should start disabled")
	}
	for i := 0; i < 10; i++ {
		get(t, c)
	}
	if instanceState(t, c, bad.addr()) != StateAvailable {
		t.Fatal("disabled breaker must not isolate")
	}
	c.SetFeature("svc", FeatureInstanceBreaker, true)
	for i := 0; i < 10; i++ {
		get(t, c)
	}
	if instanceState(t, c, bad.addr()) != StateIsolated {
		t.Fatal("enabled at runtime, should isolate")
	}
}

func TestToggleServiceBreaker(t *testing.T) {
	a := newBackend(t, "A")
	a.status.Store(500)
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(a),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		ServiceBreaker:  &ServiceBreakerConfig{MinRequests: 3, OpenDuration: time.Minute},
	})
	for i := 0; i < 3; i++ {
		get(t, c)
	}
	if _, err := get(t, c); !errors.Is(err, ErrServiceBreakerOpen) {
		t.Fatalf("want open breaker, got %v", err)
	}
	c.SetFeature("svc", FeatureServiceBreaker, false)
	if resp, err := get(t, c); err != nil || resp.StatusCode != 500 {
		t.Fatalf("breaker off should pass traffic: %v", err)
	}
	if st, _ := c.Stats("svc"); st.BreakerState != "disabled" {
		t.Fatalf("state = %s", st.BreakerState)
	}
	c.SetFeature("svc", FeatureServiceBreaker, true)
	if st, _ := c.Stats("svc"); st.BreakerState != "closed" {
		t.Fatalf("re-enabled breaker should start closed, got %s", st.BreakerState)
	}

	// 未配置服务熔断的服务也能用默认参数打开
	c2, _ := newTestClient(t, ServiceConfig{Instances: instances(a)})
	if err := c2.SetFeature("svc", FeatureServiceBreaker, true); err != nil {
		t.Fatal(err)
	}
	if st, _ := c2.Stats("svc"); st.BreakerState != "closed" {
		t.Fatal("default service breaker should be closed")
	}
}

func TestToggleRateLimit(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{QPS: 1, Burst: 1}})
	get(t, c)
	if _, err := get(t, c); !errors.Is(err, ErrRateLimited) {
		t.Fatal("should be limited")
	}
	c.SetFeature("svc", FeatureRateLimit, false)
	for i := 0; i < 10; i++ {
		mustGet(t, c)
	}
	c.SetFeature("svc", FeatureRateLimit, true)
	if _, err := get(t, c); !errors.Is(err, ErrRateLimited) {
		t.Fatal("re-enabled limit should apply")
	}

	c2, _ := newTestClient(t, ServiceConfig{Instances: instances(a)})
	for _, f := range []Feature{FeatureRateLimit, FeatureConcurrencyLimit, FeatureInstanceConcurrency, FeatureStaleCache, FeatureCustomLimit} {
		if err := c2.SetFeature("svc", f, true); !errors.Is(err, ErrFeatureNotConfigured) {
			t.Errorf("%s: want ErrFeatureNotConfigured, got %v", f, err)
		}
		if err := c2.SetFeature("svc", f, false); err != nil {
			t.Errorf("%s: disabling should always succeed: %v", f, err)
		}
	}
	if err := c2.SetFeature("svc", "bogus", true); !errors.Is(err, ErrUnknownFeature) {
		t.Fatalf("want ErrUnknownFeature, got %v", err)
	}
}

func TestToggleConcurrencyWithInflight(t *testing.T) {
	a := newBackend(t, "A")
	a.delay.Store(int64(150 * time.Millisecond))
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{MaxConcurrency: 1}})
	done := make(chan struct{})
	go func() { get(t, c); close(done) }()
	time.Sleep(30 * time.Millisecond)
	if _, err := get(t, c); !errors.Is(err, ErrConcurrencyLimited) {
		t.Fatal("should be limited")
	}
	c.SetFeature("svc", FeatureConcurrencyLimit, false)
	mustGet(t, c) // 关闭后不受限
	c.SetFeature("svc", FeatureConcurrencyLimit, true)
	<-done
	if st, _ := c.Stats("svc"); st.Inflight != 0 {
		t.Fatalf("permit accounting broken across toggles: inflight=%d", st.Inflight)
	}
	mustGet(t, c)
}

func TestToggleRetryAndDegrade(t *testing.T) {
	good := newBackend(t, "G")
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       []InstanceConfig{{Addr: deadAddr(t)}, {Addr: good.addr()}},
		Balancer:        NewRoundRobin(),
		Retry:           RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		Degrade:         &DegradeConfig{Static: &Response{StatusCode: 200, Body: []byte("fallback")}},
	})
	c.SetFeature("svc", FeatureDegrade, false)
	c.SetFeature("svc", FeatureRetry, false)
	fails := 0
	for i := 0; i < 10; i++ {
		if _, err := get(t, c); err != nil {
			fails++
		}
	}
	if fails != 5 {
		t.Fatalf("retry+degrade off: want 5 failures, got %d", fails)
	}

	c.SetFeature("svc", FeatureDegrade, true)
	degraded := 0
	for i := 0; i < 10; i++ {
		if resp := mustGet(t, c); resp.Degraded {
			degraded++
		}
	}
	if degraded != 5 {
		t.Fatalf("degrade on: want 5 degraded, got %d", degraded)
	}

	c.SetFeature("svc", FeatureRetry, true)
	for i := 0; i < 10; i++ {
		if resp := mustGet(t, c); resp.Degraded {
			t.Fatal("with retry on, requests should succeed on the good instance")
		}
	}

	// 自动降级关闭不影响手动降级
	c.SetFeature("svc", FeatureDegrade, false)
	c.SetDegrade("svc", true)
	if resp := mustGet(t, c); !resp.Degraded {
		t.Fatal("manual degrade must still work")
	}
}

func TestToggleInstanceConcurrency(t *testing.T) {
	a := newBackend(t, "A")
	a.delay.Store(int64(150 * time.Millisecond))
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(a),
		RateLimit: RateLimitConfig{InstanceMaxConcurrency: 1},
		Retry:     RetryConfig{MaxAttempts: 1},
	})
	go get(t, c)
	time.Sleep(30 * time.Millisecond)
	if _, err := get(t, c); !errors.Is(err, ErrInstanceOverloaded) {
		t.Fatalf("want ErrInstanceOverloaded, got %v", err)
	}
	c.SetFeature("svc", FeatureInstanceConcurrency, false)
	mustGet(t, c)
}

func TestAdminFeatures(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{QPS: 100}})
	h := c.AdminHandler()

	code, out := adminCall(t, h, http.MethodGet, "/services/svc/features", "")
	if code != 200 || out["rate_limit"] != true || out["service_breaker"] != false || out["retry"] != true {
		t.Fatalf("features: %d %v", code, out)
	}
	code, out = adminCall(t, h, http.MethodPost, "/services/svc/features", `{"rate_limit":false,"service_breaker":true}`)
	fs := out["features"].(map[string]any)
	if code != 200 || fs["rate_limit"] != false || fs["service_breaker"] != true {
		t.Fatalf("toggle: %d %v", code, out)
	}
	// 包含未配置的能力：整体拒绝，其它项也不生效
	code, _ = adminCall(t, h, http.MethodPost, "/services/svc/features", `{"retry":false,"concurrency_limit":true}`)
	if code != http.StatusConflict {
		t.Fatalf("want 409, got %d", code)
	}
	if f, _ := c.Features("svc"); !f[FeatureRetry] {
		t.Fatal("rejected request must not partially apply")
	}
	for body, want := range map[string]int{`{"bogus":true}`: 400, `{}`: 400, `{bad`: 400} {
		if code, _ := adminCall(t, h, http.MethodPost, "/services/svc/features", body); code != want {
			t.Errorf("%s: code %d want %d", body, code, want)
		}
	}
	if code, _ := adminCall(t, h, http.MethodGet, "/services/nope/features", ""); code != 404 {
		t.Fatal("unknown service")
	}
}

func TestToggleStaleCache(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(a),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		Degrade:         &DegradeConfig{Triggers: TriggerAll, StaleCacheTTL: time.Minute},
	})
	s, _ := c.service("svc")
	if fs, _ := c.Features("svc"); !fs[FeatureStaleCache] {
		t.Fatal("configured cache should start enabled")
	}
	mustGet(t, c) // 写入缓存
	a.status.Store(500)
	if resp := mustGet(t, c); !resp.Degraded || string(resp.Body) != "A" {
		t.Fatal("cache on: should serve stale response")
	}

	// 关闭：清空缓存，不再兜底，也不写入
	c.SetFeature("svc", FeatureStaleCache, false)
	if n := s.degrader.cache.count(); n != 0 {
		t.Fatalf("disabling should clear cache, size=%d", n)
	}
	if resp := mustGet(t, c); resp.Degraded || resp.StatusCode != 500 {
		t.Fatal("cache off: should return raw 500")
	}
	a.status.Store(200)
	mustGet(t, c)
	if n := s.degrader.cache.count(); n != 0 {
		t.Fatal("cache off: must not write")
	}

	// 再打开：重新写入后可兜底
	c.SetFeature("svc", FeatureStaleCache, true)
	mustGet(t, c)
	a.status.Store(500)
	if resp := mustGet(t, c); !resp.Degraded {
		t.Fatal("cache re-enabled: should serve stale response")
	}

	// 未配置 StaleCacheTTL 不能打开
	c2, _ := newTestClient(t, ServiceConfig{Instances: instances(a), Degrade: &DegradeConfig{}})
	if err := c2.SetFeature("svc", FeatureStaleCache, true); !errors.Is(err, ErrFeatureNotConfigured) {
		t.Fatalf("want ErrFeatureNotConfigured, got %v", err)
	}
}
