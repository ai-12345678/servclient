package httpc

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func floatBits(f float64) uint64 { return math.Float64bits(f) }

// backend 是一个可控的测试下游。
type backend struct {
	srv    *httptest.Server
	hits   atomic.Int64
	status atomic.Int64
	delay  atomic.Int64 // ns
}

func newBackend(t *testing.T, name string) *backend {
	b := &backend{}
	b.status.Store(200)
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.hits.Add(1)
		if d := time.Duration(b.delay.Load()); d > 0 {
			select {
			case <-time.After(d):
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(int(b.status.Load()))
		fmt.Fprint(w, name)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *backend) addr() string { return strings.TrimPrefix(b.srv.URL, "http://") }

// deadAddr 返回一个没有监听的地址（连接会被拒绝）。
func deadAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

func instances(bs ...*backend) []InstanceConfig {
	out := make([]InstanceConfig, len(bs))
	for i, b := range bs {
		out[i] = InstanceConfig{Addr: b.addr()}
	}
	return out
}

func newTestClient(t *testing.T, cfg ServiceConfig) (*Client, *[]Event) {
	t.Helper()
	var mu sync.Mutex
	events := &[]Event{}
	c := New(Options{OnEvent: func(e Event) {
		mu.Lock()
		*events = append(*events, e)
		mu.Unlock()
	}})
	t.Cleanup(c.Close)
	if cfg.Name == "" {
		cfg.Name = "svc"
	}
	if cfg.Protection.Warmup == 0 {
		cfg.Protection.Warmup = -1 // 测试中关闭慢启动，便于断言
	}
	if err := c.Register(cfg); err != nil {
		t.Fatal(err)
	}
	return c, events
}

func get(t *testing.T, c *Client) (*Response, error) {
	t.Helper()
	return c.Get(context.Background(), "svc", "/x")
}

func mustGet(t *testing.T, c *Client) *Response {
	t.Helper()
	resp, err := get(t, c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return resp
}

func instanceState(t *testing.T, c *Client, addr string) InstanceState {
	t.Helper()
	st, err := c.Stats("svc")
	if err != nil {
		t.Fatal(err)
	}
	for _, is := range st.Instances {
		if is.Addr == addr {
			return is.State
		}
	}
	t.Fatalf("instance %s not found", addr)
	return ""
}

func TestBasicRoundTrip(t *testing.T) {
	a, b := newBackend(t, "A"), newBackend(t, "B")
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a, b), Balancer: NewRoundRobin()})
	seen := map[string]bool{}
	for i := 0; i < 4; i++ {
		resp := mustGet(t, c)
		if resp.StatusCode != 200 || resp.Attempts != 1 {
			t.Fatalf("bad response %+v", resp)
		}
		seen[string(resp.Body)] = true
	}
	if !seen["A"] || !seen["B"] {
		t.Fatalf("round robin should hit both: %v", seen)
	}
	if _, err := c.Get(context.Background(), "nope", "/"); !errors.Is(err, ErrServiceNotFound) {
		t.Fatalf("want ErrServiceNotFound, got %v", err)
	}
}

func TestManualDisableAndEnable(t *testing.T) {
	a, b, d := newBackend(t, "A"), newBackend(t, "B"), newBackend(t, "C")
	c, events := newTestClient(t, ServiceConfig{Instances: instances(a, b, d), Balancer: NewRoundRobin()})

	if err := c.DisableInstance("svc", a.addr(), DisableOptions{Reason: "disk failure", Operator: "ops"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		if body := string(mustGet(t, c).Body); body == "A" {
			t.Fatal("disabled instance received traffic")
		}
	}
	if s := instanceState(t, c, a.addr()); s != StateDisabled {
		t.Fatalf("state = %s", s)
	}

	if err := c.EnableInstance("svc", a.addr()); err != nil {
		t.Fatal(err)
	}
	before := a.hits.Load()
	for i := 0; i < 30; i++ {
		mustGet(t, c)
	}
	if a.hits.Load() == before {
		t.Fatal("re-enabled instance should receive traffic")
	}
	if len(*events) < 2 || (*events)[0].Type != EventInstanceDisabled {
		t.Fatalf("events = %+v", *events)
	}
	if err := c.DisableInstance("svc", "1.2.3.4:5", DisableOptions{}); !errors.Is(err, ErrInstanceNotFound) {
		t.Fatalf("want ErrInstanceNotFound, got %v", err)
	}
}

func TestDisableMaxOffRatioProtection(t *testing.T) {
	a, b, d := newBackend(t, "A"), newBackend(t, "B"), newBackend(t, "C")
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a, b, d)})

	if err := c.DisableInstance("svc", a.addr(), DisableOptions{}); err != nil {
		t.Fatal(err)
	}
	err := c.DisableInstance("svc", b.addr(), DisableOptions{})
	if !errors.Is(err, ErrOffRatioExceeded) {
		t.Fatalf("2/3 > 0.5 should be rejected, got %v", err)
	}
	if err := c.DisableInstance("svc", b.addr(), DisableOptions{Force: true}); err != nil {
		t.Fatalf("force should override: %v", err)
	}
	for i := 0; i < 10; i++ {
		if string(mustGet(t, c).Body) != "C" {
			t.Fatal("only C should be serving")
		}
	}
}

func TestDisableTTLAutoRecover(t *testing.T) {
	a, b := newBackend(t, "A"), newBackend(t, "B")
	c, events := newTestClient(t, ServiceConfig{Instances: instances(a, b), Balancer: NewRoundRobin()})
	if err := c.DisableInstance("svc", a.addr(), DisableOptions{TTL: 50 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		mustGet(t, c)
	}
	if a.hits.Load() != 0 {
		t.Fatal("disabled instance received traffic")
	}
	time.Sleep(80 * time.Millisecond)
	for i := 0; i < 5; i++ {
		mustGet(t, c)
	}
	if a.hits.Load() == 0 {
		t.Fatal("instance should auto-recover after TTL")
	}
	last := (*events)[len(*events)-1]
	if last.Type != EventInstanceEnabled || !strings.Contains(last.Detail, "ttl") {
		t.Fatalf("expected ttl-expired enable event, got %+v", last)
	}
}

func TestDisableByTag(t *testing.T) {
	a, b, d, e := newBackend(t, "A"), newBackend(t, "B"), newBackend(t, "C"), newBackend(t, "D")
	cfg := ServiceConfig{Instances: []InstanceConfig{
		{Addr: a.addr(), Tags: map[string]string{"idc": "bj"}},
		{Addr: b.addr(), Tags: map[string]string{"idc": "bj"}},
		{Addr: d.addr(), Tags: map[string]string{"idc": "gz"}},
		{Addr: e.addr(), Tags: map[string]string{"idc": "gz"}},
	}}
	c, _ := newTestClient(t, cfg)
	n, err := c.DisableByTag("svc", "idc", "bj", DisableOptions{Reason: "idc maintenance"})
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	for i := 0; i < 20; i++ {
		mustGet(t, c)
	}
	if a.hits.Load()+b.hits.Load() != 0 {
		t.Fatal("bj instances should be drained")
	}
	if n, _ := c.EnableByTag("svc", "idc", "bj"); n != 2 {
		t.Fatal("enable by tag")
	}
}

func TestDrainMode(t *testing.T) {
	a, b := newBackend(t, "A"), newBackend(t, "B")
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a, b), Balancer: NewWeightedRoundRobin()})
	err := c.DisableInstance("svc", a.addr(), DisableOptions{Mode: ModeDrain, DrainDuration: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if s := instanceState(t, c, a.addr()); s != StateDraining {
		t.Fatalf("state = %s, want draining", s)
	}
	time.Sleep(120 * time.Millisecond)
	before := a.hits.Load()
	for i := 0; i < 20; i++ {
		mustGet(t, c)
	}
	if a.hits.Load() != before {
		t.Fatal("drained instance should get no traffic after drain duration")
	}
	if s := instanceState(t, c, a.addr()); s != StateDisabled {
		t.Fatalf("state = %s, want disabled", s)
	}
}

func TestInstanceBreakerIsolatesBadInstance(t *testing.T) {
	good1, good2, bad := newBackend(t, "G1"), newBackend(t, "G2"), newBackend(t, "BAD")
	bad.status.Store(500)
	c, events := newTestClient(t, ServiceConfig{
		Instances: instances(good1, good2, bad),
		Balancer:  NewRoundRobin(),
		InstanceBreaker: InstanceBreakerConfig{
			ConsecutiveFailures: 3, MinIsolation: 10 * time.Second,
		},
	})
	for i := 0; i < 60; i++ {
		get(t, c)
	}
	if h := bad.hits.Load(); h != 3 {
		t.Fatalf("bad instance hits = %d, want exactly 3 before isolation", h)
	}
	if s := instanceState(t, c, bad.addr()); s != StateIsolated {
		t.Fatalf("state = %s", s)
	}
	found := false
	for _, e := range *events {
		if e.Type == EventInstanceIsolated && e.Instance == bad.addr() {
			found = true
		}
	}
	if !found {
		t.Fatal("missing isolation event")
	}
}

func TestIsolationRecoveryWithRetries(t *testing.T) {
	good, bad := newBackend(t, "G"), newBackend(t, "BAD")
	bad.status.Store(503) // 可重试状态码
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(good, bad),
		Balancer:        NewRoundRobin(),
		Retry:           RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: 50 * time.Millisecond},
		Protection:      ProtectionConfig{PanicThreshold: -1},
	})
	for i := 0; i < 20; i++ {
		if resp := mustGet(t, c); string(resp.Body) != "G" {
			t.Fatalf("retry should land on good instance, got %s", resp.Body)
		}
	}
	bad.status.Store(200)
	time.Sleep(70 * time.Millisecond)
	for i := 0; i < 10; i++ {
		mustGet(t, c)
	}
	if s := instanceState(t, c, bad.addr()); s != StateAvailable {
		t.Fatalf("instance should recover after isolation, state=%s", s)
	}
}

func TestPanicModeWhenAllInstancesBad(t *testing.T) {
	a, b := newBackend(t, "A"), newBackend(t, "B")
	a.status.Store(500)
	b.status.Store(500)
	c, events := newTestClient(t, ServiceConfig{
		Instances:       instances(a, b),
		InstanceBreaker: InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: 10 * time.Second},
	})
	for i := 0; i < 20; i++ {
		resp, err := get(t, c)
		if err != nil {
			t.Fatalf("panic mode should keep sending traffic, got %v", err)
		}
		if resp.StatusCode != 500 {
			t.Fatal("expected upstream 500")
		}
	}
	st, _ := c.Stats("svc")
	if !st.PanicMode {
		t.Fatal("expected panic mode")
	}
	found := false
	for _, e := range *events {
		found = found || e.Type == EventPanicModeOn
	}
	if !found {
		t.Fatal("missing panic event")
	}
}

func TestNoAvailableInstanceWithoutPanic(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), Protection: ProtectionConfig{MaxOffRatio: -1}})
	c.DisableInstance("svc", a.addr(), DisableOptions{})
	if _, err := get(t, c); !errors.Is(err, ErrNoAvailableInstance) {
		t.Fatalf("want ErrNoAvailableInstance, got %v", err)
	}
}

func TestRetryOnConnectionError(t *testing.T) {
	good := newBackend(t, "G")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: deadAddr(t)}, {Addr: good.addr()}},
		Balancer:  NewRoundRobin(),
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
	})
	for i := 0; i < 10; i++ {
		mustGet(t, c)
	}
	st, _ := c.Stats("svc")
	if st.Retries == 0 {
		t.Fatal("expected retries")
	}
}

func TestNoRetryForNonIdempotent(t *testing.T) {
	good := newBackend(t, "G")
	dead := deadAddr(t)
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       []InstanceConfig{{Addr: dead}, {Addr: good.addr()}},
		Balancer:        NewRoundRobin(),
		Retry:           RetryConfig{MaxAttempts: 3, BudgetRatio: -1},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
	})
	failures := 0
	for i := 0; i < 10; i++ {
		if _, err := c.Post(context.Background(), "svc", "/x", "text/plain", []byte("hi")); err != nil {
			failures++
		}
	}
	if failures != 5 {
		t.Fatalf("POST must not be retried: failures=%d, want 5", failures)
	}
	// 显式声明幂等后允许重试。
	for i := 0; i < 10; i++ {
		req := &Request{Method: http.MethodPost, Path: "/x", Body: []byte("hi"), Idempotent: true}
		if _, err := c.Do(context.Background(), "svc", req); err != nil {
			t.Fatalf("idempotent POST should be retried: %v", err)
		}
	}
}

func TestRetryBudgetLimitsRetryStorm(t *testing.T) {
	a, b := newBackend(t, "A"), newBackend(t, "B")
	a.status.Store(503)
	b.status.Store(503)
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(a, b),
		Retry:           RetryConfig{MaxAttempts: 3, BudgetRatio: 0.1, BudgetBurst: 2},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
	})
	for i := 0; i < 50; i++ {
		get(t, c)
	}
	st, _ := c.Stats("svc")
	// 初始 2 个令牌 + 50 * 0.1 = 7 次以内的重试
	if st.Retries > 7 || st.Retries < 5 {
		t.Fatalf("retries = %d, want 5..7 due to budget", st.Retries)
	}
	if total := a.hits.Load() + b.hits.Load(); total != 50+st.Retries {
		t.Fatalf("total upstream hits %d != requests + retries", total)
	}
}

func TestBackupRequest(t *testing.T) {
	slow, fast := newBackend(t, "SLOW"), newBackend(t, "FAST")
	slow.delay.Store(int64(500 * time.Millisecond))
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(slow, fast),
		Balancer:  NewRoundRobin(),
		Retry:     RetryConfig{MaxAttempts: 2, BackupDelay: 30 * time.Millisecond, BudgetRatio: -1},
	})
	for i := 0; i < 4; i++ {
		start := time.Now()
		resp := mustGet(t, c)
		if el := time.Since(start); el > 300*time.Millisecond {
			t.Fatalf("backup request should cut latency, took %v", el)
		}
		if string(resp.Body) != "FAST" {
			t.Fatalf("got %s", resp.Body)
		}
	}
	st, _ := c.Stats("svc")
	if st.Backups == 0 {
		t.Fatal("expected backup requests")
	}
}

func TestTotalTimeout(t *testing.T) {
	a := newBackend(t, "A")
	a.delay.Store(int64(time.Second))
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(a),
		Timeout:   TimeoutConfig{Total: 100 * time.Millisecond},
	})
	start := time.Now()
	_, err := get(t, c)
	if !IsTimeout(err) {
		t.Fatalf("want timeout, got %v", err)
	}
	if el := time.Since(start); el > 400*time.Millisecond {
		t.Fatalf("timeout not enforced: %v", el)
	}
}

func TestRateLimitAndFallback(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{
		Name:      "limited",
		Instances: instances(a),
		RateLimit: RateLimitConfig{QPS: 1, Burst: 1},
	})
	ctx := context.Background()
	if _, err := c.Get(ctx, "limited", "/"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(ctx, "limited", "/"); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("want ErrRateLimited, got %v", err)
	}

	err := c.Register(ServiceConfig{
		Name:      "limited-fb",
		Instances: instances(a),
		RateLimit: RateLimitConfig{QPS: 1, Burst: 1},
		Degrade: &DegradeConfig{Fallback: func(ctx context.Context, req *Request, cause error) (*Response, error) {
			return &Response{StatusCode: 200, Body: []byte("fallback")}, nil
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	c.Get(ctx, "limited-fb", "/")
	resp, err := c.Get(ctx, "limited-fb", "/")
	if err != nil || !resp.Degraded || string(resp.Body) != "fallback" || !errors.Is(resp.DegradeCause, ErrRateLimited) {
		t.Fatalf("expected degraded fallback, got %+v %v", resp, err)
	}
}

func TestConcurrencyLimit(t *testing.T) {
	a := newBackend(t, "A")
	a.delay.Store(int64(200 * time.Millisecond))
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), RateLimit: RateLimitConfig{MaxConcurrency: 1}})
	done := make(chan struct{})
	go func() { get(t, c); close(done) }()
	time.Sleep(50 * time.Millisecond)
	if _, err := get(t, c); !errors.Is(err, ErrConcurrencyLimited) {
		t.Fatalf("want ErrConcurrencyLimited, got %v", err)
	}
	<-done
	if _, err := get(t, c); err != nil {
		t.Fatalf("slot should be released: %v", err)
	}
}

func TestInstanceConcurrencyLimitFailsOver(t *testing.T) {
	a, b := newBackend(t, "A"), newBackend(t, "B")
	a.delay.Store(int64(200 * time.Millisecond))
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(a, b),
		Balancer:  NewRoundRobin(),
		RateLimit: RateLimitConfig{InstanceMaxConcurrency: 1},
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
	})
	go get(t, c) // 占住 A
	time.Sleep(30 * time.Millisecond)
	for i := 0; i < 4; i++ {
		if resp := mustGet(t, c); string(resp.Body) != "B" {
			t.Fatalf("overloaded A should fail over to B, got %s", resp.Body)
		}
	}
}

func TestServiceBreaker(t *testing.T) {
	a := newBackend(t, "A")
	a.status.Store(500)
	c, events := newTestClient(t, ServiceConfig{
		Instances:       instances(a),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		ServiceBreaker: &ServiceBreakerConfig{
			MinRequests: 5, ErrRate: 0.5, OpenDuration: 100 * time.Millisecond, HalfOpenRequests: 1,
		},
	})
	for i := 0; i < 5; i++ {
		get(t, c)
	}
	if _, err := get(t, c); !errors.Is(err, ErrServiceBreakerOpen) {
		t.Fatalf("want ErrServiceBreakerOpen, got %v", err)
	}
	hits := a.hits.Load()
	for i := 0; i < 10; i++ {
		get(t, c)
	}
	if a.hits.Load() != hits {
		t.Fatal("open breaker must not send traffic")
	}

	a.status.Store(200)
	time.Sleep(120 * time.Millisecond)
	mustGet(t, c) // 探测请求
	st, _ := c.Stats("svc")
	if st.BreakerState != "closed" {
		t.Fatalf("breaker should close after successful probe, got %s", st.BreakerState)
	}
	var seq []string
	for _, e := range *events {
		if e.Type == EventBreakerStateChange {
			seq = append(seq, e.Detail)
		}
	}
	if strings.Join(seq, ",") != "closed -> open,open -> half_open,half_open -> closed" {
		t.Fatalf("breaker events = %v", seq)
	}
}

func TestManualDegrade(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(a),
		Degrade:   &DegradeConfig{Static: &Response{StatusCode: 200, Body: []byte("static")}},
	})
	c.SetDegrade("svc", true)
	resp := mustGet(t, c)
	if !resp.Degraded || string(resp.Body) != "static" || a.hits.Load() != 0 {
		t.Fatalf("manual degrade should not hit upstream: %+v hits=%d", resp, a.hits.Load())
	}
	c.SetDegrade("svc", false)
	if resp := mustGet(t, c); resp.Degraded || string(resp.Body) != "A" {
		t.Fatal("degrade off should hit upstream")
	}

	// 没有配置兜底时返回 ErrManualDegrade。
	c2, _ := newTestClient(t, ServiceConfig{Instances: instances(a)})
	c2.SetDegrade("svc", true)
	if _, err := get(t, c2); !errors.Is(err, ErrManualDegrade) {
		t.Fatalf("want ErrManualDegrade, got %v", err)
	}
}

func TestStaleCacheDegradeOnFailureStatus(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(a),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		Degrade:         &DegradeConfig{Triggers: TriggerAll, StaleCacheTTL: time.Minute},
	})
	mustGet(t, c) // 写入缓存
	a.status.Store(500)
	resp := mustGet(t, c)
	var se *StatusError
	if !resp.Degraded || string(resp.Body) != "A" || resp.StatusCode != 200 || !errors.As(resp.DegradeCause, &se) {
		t.Fatalf("expected stale cache response, got %+v", resp)
	}
	// 未缓存过的路径：没有兜底，原样返回 500。
	r2, err := c.Get(context.Background(), "svc", "/other")
	if err != nil || r2.Degraded || r2.StatusCode != 500 {
		t.Fatalf("uncached path should return raw 500: %+v %v", r2, err)
	}
}

func TestCallerCancelNotCountedAsFailure(t *testing.T) {
	a := newBackend(t, "A")
	a.delay.Store(int64(time.Second))
	c, _ := newTestClient(t, ServiceConfig{Instances: instances(a), InstanceBreaker: InstanceBreakerConfig{ConsecutiveFailures: 1}})
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		go func() { time.Sleep(20 * time.Millisecond); cancel() }()
		if _, err := c.Get(ctx, "svc", "/"); !errors.Is(err, context.Canceled) {
			t.Fatalf("want canceled, got %v", err)
		}
	}
	if s := instanceState(t, c, a.addr()); s != StateAvailable {
		t.Fatalf("caller cancellation must not isolate instance, state=%s", s)
	}
}

func TestConcurrentLoad(t *testing.T) {
	a, b, bad := newBackend(t, "A"), newBackend(t, "B"), newBackend(t, "BAD")
	bad.status.Store(503)
	c, _ := newTestClient(t, ServiceConfig{
		Instances:      instances(a, b, bad),
		RateLimit:      RateLimitConfig{Adaptive: &AdaptiveConfig{}},
		ServiceBreaker: &ServiceBreakerConfig{},
		Retry:          RetryConfig{BackupDelay: 50 * time.Millisecond},
	})
	var wg sync.WaitGroup
	var ok atomic.Int64
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if resp, err := get(t, c); err == nil && resp.StatusCode == 200 {
					ok.Add(1)
				}
			}
		}()
	}
	// 并发运维操作
	c.DisableInstance("svc", a.addr(), DisableOptions{TTL: 10 * time.Millisecond})
	c.SetInstanceWeight("svc", b.addr(), 50)
	wg.Wait()
	if ok.Load() < 950 {
		t.Fatalf("success = %d / 1000", ok.Load())
	}
}

func TestPerRequestMaxAttempts(t *testing.T) {
	a, b, d := newBackend(t, "A"), newBackend(t, "B"), newBackend(t, "C")
	for _, x := range []*backend{a, b, d} {
		x.status.Store(503)
	}
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(a, b, d),
		Retry:           RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
	})
	ctx := context.Background()
	for _, tc := range []struct{ reqMax, want int }{{0, 2}, {1, 1}, {3, 3}} {
		resp, err := c.Do(ctx, "svc", &Request{Path: "/", MaxAttempts: tc.reqMax})
		if err != nil || resp.Attempts != tc.want {
			t.Errorf("MaxAttempts=%d: attempts=%v err=%v, want %d", tc.reqMax, resp.Attempts, err, tc.want)
		}
	}
}
