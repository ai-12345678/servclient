package httpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ===================== P0-1 FailureIf =====================

func bizErrIf(_ *Request, resp *Response, err error) FailureDecision {
	if err == nil && bytes.Contains(resp.Body, []byte(`"status":"error"`)) {
		return FailureYes
	}
	return FailureDefault
}

func TestFailureIfBodyCountsTowardBreakers(t *testing.T) {
	bad, _ := bizServer(t, "error") // HTTP 200 + status=error
	good, _ := bizServer(t, "ok")
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       []InstanceConfig{{Addr: addrOf(bad)}, {Addr: addrOf(good)}},
		Balancer:        NewRoundRobin(),
		FailureIf:       bizErrIf,
		InstanceBreaker: InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: time.Minute},
		Protection:      ProtectionConfig{PanicThreshold: -1},
	})
	for i := 0; i < 10; i++ {
		resp, err := get(t, c)
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("Do semantics unchanged: still (resp, nil): %v", err)
		}
	}
	if instanceState(t, c, addrOf(bad)) != StateIsolated {
		t.Fatal("200 + status=error judged failure → instance should be isolated")
	}
	st, _ := c.Stats("svc")
	if st.Failures != 2 || st.Instances[0].Failures != 2 {
		t.Fatalf("failures counted: svc=%d inst=%d", st.Failures, st.Instances[0].Failures)
	}
}

func TestFailureIfServiceBreakerAndDegradeCause(t *testing.T) {
	bad, _ := bizServer(t, "error")
	var gotCause error
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       []InstanceConfig{{Addr: addrOf(bad)}},
		FailureIf:       bizErrIf,
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		ServiceBreaker:  &ServiceBreakerConfig{MinRequests: 3, OpenDuration: time.Minute},
		Degrade: &DegradeConfig{Triggers: TriggerAll, Fallback: func(_ context.Context, _ *Request, cause error) (*Response, error) {
			gotCause = cause
			return &Response{StatusCode: 200, Body: []byte("fb")}, nil
		}},
	})
	resp := mustGet(t, c)
	var fe *FailureError
	if !resp.Degraded || !errors.As(gotCause, &fe) || fe.StatusCode != 200 {
		t.Fatalf("judged-failure response should degrade with *FailureError cause, got %v", gotCause)
	}
	get(t, c)
	get(t, c)
	if resp := mustGet(t, c); !errors.Is(resp.DegradeCause, ErrServiceBreakerOpen) {
		t.Fatalf("service breaker should open on judged failures: %v", resp.DegradeCause)
	}
}

func TestFailureNoSuppressesBuiltin(t *testing.T) {
	a := newBackend(t, "A")
	a.status.Store(503)
	good := newBackend(t, "G")
	dead := deadAddr(t)
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: a.addr()}, {Addr: dead}, {Addr: good.addr()}},
		Balancer:  NewRoundRobin(),
		Retry:     RetryConfig{MaxAttempts: 1},
		FailureIf: func(_ *Request, resp *Response, err error) FailureDecision {
			return FailureNo // 维护期间：任何结果都不计入熔断
		},
		InstanceBreaker: InstanceBreakerConfig{ConsecutiveFailures: 1, MinIsolation: time.Minute},
	})
	var errs int
	for i := 0; i < 6; i++ {
		if _, err := get(t, c); err != nil {
			errs++
		}
	}
	if errs != 2 {
		t.Fatalf("Do still returns errors for the dead instance: %d", errs)
	}
	if instanceState(t, c, a.addr()) != StateAvailable || instanceState(t, c, dead) != StateAvailable {
		t.Fatal("FailureNo: neither 503 nor connection errors should isolate")
	}
}

func TestRequestFailureIfOverrides(t *testing.T) {
	bad, _ := bizServer(t, "error")
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       []InstanceConfig{{Addr: addrOf(bad)}},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
	})
	c.Do(context.Background(), "svc", &Request{Path: "/"})
	c.Do(context.Background(), "svc", &Request{Path: "/", FailureIf: bizErrIf})
	if st, _ := c.Stats("svc"); st.Failures != 1 || st.Successes != 1 {
		t.Fatalf("request-level FailureIf: successes=%d failures=%d", st.Successes, st.Failures)
	}
}

// ===================== P0-2 Interceptors =====================

func echoHeaderServer(t *testing.T, status func(n int64) int) (*httptest.Server, *atomic.Int64) {
	hits := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		w.Header().Set("X-Got-Token", r.Header.Get("X-Token"))
		w.Header().Set("X-Got-Sign", strings.Join(r.Header.Values("X-Sign"), ","))
		w.Header().Set("X-Got-Attempt", r.Header.Get("X-Attempt"))
		w.WriteHeader(status(n))
	}))
	t.Cleanup(srv.Close)
	return srv, hits
}

func TestInterceptorsOrderAndLevels(t *testing.T) {
	// 第 1 次请求返回 503，之后 200，用来触发一次重试
	srv, hits := echoHeaderServer(t, func(n int64) int {
		if n == 1 {
			return 503
		}
		return 200
	})
	var mu sync.Mutex
	var order []string
	rec := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
	mk := func(name string) Interceptor {
		return func(ctx context.Context, req *Request, next Invoker) (*Response, error) {
			rec(name + ">")
			resp, err := next(ctx, req)
			rec("<" + name)
			return resp, err
		}
	}
	var attempts []AttemptInfo
	c := New(Options{Interceptors: []Interceptor{mk("client")}})
	t.Cleanup(c.Close)
	err := c.Register(ServiceConfig{
		Name: "svc", Instances: []InstanceConfig{{Addr: addrOf(srv)}},
		Retry: RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		Interceptors: []Interceptor{mk("svc"), func(ctx context.Context, req *Request, next Invoker) (*Response, error) {
			req.Header.Set("X-Token", "tk-123") // 调用级：注入 token
			return next(ctx, req)
		}},
		AttemptInterceptors: []Interceptor{func(ctx context.Context, req *Request, next Invoker) (*Response, error) {
			ai, _ := AttemptFromContext(ctx)
			mu.Lock()
			attempts = append(attempts, ai)
			mu.Unlock()
			req.Header.Add("X-Sign", fmt.Sprintf("sig-%d", ai.Attempt)) // 每次尝试重新签名
			req.Header.Set("X-Attempt", fmt.Sprint(ai.Attempt))
			return next(ctx, req)
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(context.Background(), "svc", &Request{Path: "/", Header: http.Header{}})
	if err != nil || resp.StatusCode != 200 || hits.Load() != 2 {
		t.Fatalf("resp=%v err=%v hits=%d", resp, err, hits.Load())
	}
	if strings.Join(order, " ") != "client> svc> <svc <client" {
		t.Fatalf("call-level should run once, client outermost: %v", order)
	}
	if len(attempts) != 2 || attempts[0].Attempt != 1 || attempts[1].Attempt != 2 || attempts[1].Instance != addrOf(srv) {
		t.Fatalf("attempt interceptor per attempt: %+v", attempts)
	}
	if resp.Header.Get("X-Got-Token") != "tk-123" || resp.Header.Get("X-Got-Sign") != "sig-2" || resp.Header.Get("X-Got-Attempt") != "2" {
		t.Fatalf("headers: token=%q sign=%q (must not accumulate) attempt=%q",
			resp.Header.Get("X-Got-Token"), resp.Header.Get("X-Got-Sign"), resp.Header.Get("X-Got-Attempt"))
	}
}

func TestInterceptorShortCircuit(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(a),
		RateLimit: RateLimitConfig{InstanceMaxConcurrency: 1},
		Interceptors: []Interceptor{func(ctx context.Context, req *Request, next Invoker) (*Response, error) {
			if req.Path == "/cached" {
				return &Response{StatusCode: 200, Body: []byte("from-interceptor")}, nil
			}
			return next(ctx, req)
		}},
		AttemptInterceptors: []Interceptor{func(ctx context.Context, req *Request, next Invoker) (*Response, error) {
			if req.Path == "/mock" {
				return &Response{StatusCode: 200, Body: []byte("mocked")}, nil
			}
			return next(ctx, req)
		}},
	})
	ctx := context.Background()
	r1, _ := c.Get(ctx, "svc", "/cached")
	r2, _ := c.Get(ctx, "svc", "/mock")
	r3, err := c.Get(ctx, "svc", "/real") // 若短路没归还实例名额（上限 1），这里会被限
	if string(r1.Body) != "from-interceptor" || string(r2.Body) != "mocked" || err != nil || a.hits.Load() != 1 {
		t.Fatalf("short-circuit: %q %q err=%v hits=%d", r1.Body, r2.Body, err, a.hits.Load())
	}
	_ = r3
	if st, _ := c.Stats("svc"); st.Instances[0].Inflight != 0 {
		t.Fatal("instance slot leaked")
	}
}

func TestAttemptInterceptorErrorTriggersRetryAndStreamCleanup(t *testing.T) {
	srv, _ := sseServer(t, 200, 3, time.Millisecond)
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(srv)}},
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		AttemptInterceptors: []Interceptor{func(ctx context.Context, req *Request, next Invoker) (*Response, error) {
			resp, err := next(ctx, req)
			if ai, _ := AttemptFromContext(ctx); ai.Attempt == 1 {
				return nil, errors.New("reject first attempt") // 丢弃第一次的流式响应，触发重试
			}
			return resp, err
		}},
	})
	resp, err := c.Do(context.Background(), "svc", &Request{Path: "/", Stream: true, Timeout: -1})
	if err != nil || resp.Attempts != 2 {
		t.Fatalf("err=%v", err)
	}
	evs, _ := readAllEvents(t, resp.Stream)
	if len(evs) != 3 {
		t.Fatal("second attempt stream should be intact")
	}
	if st, _ := c.Stats("svc"); st.Instances[0].Inflight != 0 {
		t.Fatal("discarded stream from first attempt must be closed")
	}
}

// ===================== P0-3 DegradeIf / Request.Fallback / Degradable =====================

func TestDegradeIfOverridesTriggers(t *testing.T) {
	a := newBackend(t, "A")
	a.status.Store(500)
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(a),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		RateLimit:       RateLimitConfig{QPS: 1000, Burst: 1},
		Degrade: &DegradeConfig{
			Triggers: TriggerDefault, // 默认不含 5xx
			DegradeIf: func(req *Request, resp *Response, cause error) DegradeDecision {
				if resp != nil && resp.StatusCode == 500 && req.Path == "/list" {
					return DegradeYes // 只对 /list 的 500 降级
				}
				if IsLimited(cause) {
					return DegradeNo // 限流不降级，直接报错
				}
				return DegradeDefault
			},
			Static: &Response{StatusCode: 200, Body: []byte("[]")},
		},
	})
	ctx := context.Background()
	r1, _ := c.Get(ctx, "svc", "/list")
	time.Sleep(5 * time.Millisecond)
	r2, _ := c.Get(ctx, "svc", "/detail")
	if !r1.Degraded || r2.Degraded || r2.StatusCode != 500 {
		t.Fatalf("/list degraded=%v /detail degraded=%v", r1.Degraded, r2.Degraded)
	}
	c.Get(ctx, "svc", "/x")
	_, err := c.Get(ctx, "svc", "/x")
	if !IsLimited(err) {
		t.Fatalf("DegradeNo on limited should return error, got %v", err)
	}
}

func TestRequestFallbackAndDegradeIf(t *testing.T) {
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: deadAddr(t)}},
		Degrade:   &DegradeConfig{Static: &Response{StatusCode: 200, Body: []byte("service-static")}},
	})
	ctx := context.Background()
	resp, _ := c.Do(ctx, "svc", &Request{Path: "/", Fallback: func(context.Context, *Request, error) (*Response, error) {
		return &Response{StatusCode: 200, Body: []byte("request-fallback")}, nil
	}})
	if string(resp.Body) != "request-fallback" || !resp.Degraded {
		t.Fatalf("request Fallback should take precedence: %q", resp.Body)
	}
	_, err := c.Do(ctx, "svc", &Request{Path: "/", DegradeIf: func(*Request, *Response, error) DegradeDecision { return DegradeNo }})
	if err == nil {
		t.Fatal("request-level DegradeNo should return the original error")
	}
	// 未配置 Degrade 的服务：请求级兜底仍然生效
	c2, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: deadAddr(t)}}})
	resp, err = c2.Do(ctx, "svc", &Request{Path: "/", Fallback: func(context.Context, *Request, error) (*Response, error) {
		return &Response{StatusCode: 200, Body: []byte("ok")}, nil
	}})
	if err != nil || !resp.Degraded {
		t.Fatalf("request fallback without service Degrade config: %v", err)
	}
}

type listReq struct{}

func (listReq) Encode(r *Request) error { r.Path = "/list"; return nil }

type listResp struct {
	Items    []string
	decoded  bool
	degraded error
}

func (l *listResp) Decode(resp *Response) error {
	l.decoded = true
	return json.Unmarshal(resp.Body, &l.Items)
}

func (l *listResp) Degrade(cause error) error {
	l.Items, l.degraded = []string{"default"}, cause
	return nil
}

func TestDegradableResponseType(t *testing.T) {
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: deadAddr(t)}}}) // 无服务级 Degrade 配置
	var out listResp
	resp, err := c.Execute(context.Background(), "svc", listReq{}, &out)
	if err != nil || !resp.Degraded || out.decoded || len(out.Items) != 1 || out.degraded == nil {
		t.Fatalf("Degradable: err=%v degraded=%v decoded=%v items=%v", err, resp != nil && resp.Degraded, out.decoded, out.Items)
	}
	if st, _ := c.Stats("svc"); st.Degraded != 1 {
		t.Fatal("degraded counter")
	}

	// 手动降级同样走响应类型的 Degrade
	a := newBackend(t, "A")
	c2, _ := newTestClient(t, ServiceConfig{Instances: instances(a)})
	c2.SetDegrade("svc", true)
	out = listResp{}
	if _, err := c2.Execute(context.Background(), "svc", listReq{}, &out); err != nil || !errors.Is(out.degraded, ErrManualDegrade) || a.hits.Load() != 0 {
		t.Fatalf("manual degrade via Degradable: err=%v cause=%v", err, out.degraded)
	}

	// 关闭 degrade 开关：自动降级不再使用 Degradable
	c.SetFeature("svc", FeatureDegrade, false)
	out = listResp{}
	if _, err := c.Execute(context.Background(), "svc", listReq{}, &out); err == nil || out.degraded != nil {
		t.Fatalf("degrade off: want original error, got %v", err)
	}
}

type failingDegrade struct{ listResp }

func (f *failingDegrade) Degrade(error) error { return errors.New("no default available") }

func TestDegradableErrorAndStream(t *testing.T) {
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: deadAddr(t)}}})
	var fd failingDegrade
	if _, err := c.Execute(context.Background(), "svc", listReq{}, &fd); err == nil || !strings.Contains(err.Error(), "no default") {
		t.Fatalf("Degrade error should be returned, got %v", err)
	}

	var sd streamDegrade
	resp, err := c.ExecuteStream(context.Background(), "svc", &chatReq{}, &sd)
	if err != nil || !resp.Degraded || sd.frames != 0 || !sd.degraded {
		t.Fatalf("stream Degradable: err=%v frames=%d degraded=%v", err, sd.frames, sd.degraded)
	}
}

type streamDegrade struct {
	frames   int
	degraded bool
}

func (s *streamDegrade) OnFrame(*Frame) error { s.frames++; return nil }
func (s *streamDegrade) Degrade(error) error  { s.degraded = true; return nil }

// ===================== P1-4 BackoffFunc / RespectRetryAfter =====================

func TestBackoffFuncAndRetryAfter(t *testing.T) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.Header().Set("Retry-After", "1") // 1 秒，会被 maxWait 截断
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	}))
	t.Cleanup(srv.Close)
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(srv)}},
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1, BackoffFunc: RespectRetryAfter(150 * time.Millisecond)},
	})
	start := time.Now()
	resp := mustGet(t, c)
	el := time.Since(start)
	if resp.StatusCode != 200 || el < 140*time.Millisecond || el > 600*time.Millisecond {
		t.Fatalf("should wait min(Retry-After, maxWait)=150ms, took %v", el)
	}

	// 自定义：记录参数并立即重试
	var calls []string
	a := newBackend(t, "A")
	a.status.Store(503)
	c2, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(a),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		Retry: RetryConfig{MaxAttempts: 3, BudgetRatio: -1, BackoffFunc: func(attempt int, resp *Response, err error) time.Duration {
			calls = append(calls, fmt.Sprintf("%d:%d", attempt, resp.StatusCode))
			return 0
		}},
	})
	start = time.Now()
	get(t, c2)
	if strings.Join(calls, ",") != "1:503,2:503" || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("calls=%v took=%v", calls, time.Since(start))
	}
}

func TestRespectRetryAfterParsing(t *testing.T) {
	fn := RespectRetryAfter(time.Minute)
	mk := func(v string) *Response { return &Response{Header: http.Header{"Retry-After": {v}}} }
	if d := fn(1, mk("3"), nil); d != 3*time.Second {
		t.Fatalf("seconds: %v", d)
	}
	future := time.Now().Add(10 * time.Second).UTC().Format(http.TimeFormat)
	if d := fn(1, mk(future), nil); d < 8*time.Second || d > 11*time.Second {
		t.Fatalf("http date: %v", d)
	}
	if fn(1, mk("garbage"), nil) >= 0 || fn(1, &Response{Header: http.Header{}}, nil) >= 0 || fn(1, nil, errors.New("x")) >= 0 {
		t.Fatal("absent / invalid header should fall back to built-in (negative)")
	}
}

// ===================== P2-7 RetryAwareBalancer / PreferOtherTag =====================

func TestPreferOtherTagRetriesInAnotherIDC(t *testing.T) {
	bj1, bj2, gz1, gz2 := newBackend(t, "bj1"), newBackend(t, "bj2"), newBackend(t, "gz1"), newBackend(t, "gz2")
	bj1.status.Store(503)
	bj2.status.Store(503) // 整个 bj 机房故障
	tag := func(b *backend, idc string) InstanceConfig {
		return InstanceConfig{Addr: b.addr(), Tags: map[string]string{"idc": idc}}
	}
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       []InstanceConfig{tag(bj1, "bj"), tag(bj2, "bj"), tag(gz1, "gz"), tag(gz2, "gz")},
		Balancer:        PreferOtherTag("idc", NewRoundRobin()),
		Retry:           RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
	})
	for i := 0; i < 20; i++ {
		resp := mustGet(t, c)
		if resp.StatusCode != 200 {
			t.Fatalf("req %d: retry should switch to gz, got %d from %s", i, resp.StatusCode, resp.Instance)
		}
	}
	// 对照：默认策略只避开已试实例，bj1 失败后可能重试到同机房的 bj2
	c2, _ := newTestClient(t, ServiceConfig{
		Name:            "plain",
		Instances:       []InstanceConfig{tag(bj1, "bj"), tag(bj2, "bj"), tag(gz1, "gz"), tag(gz2, "gz")},
		Balancer:        NewRoundRobin(),
		Retry:           RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
	})
	fails := 0
	for i := 0; i < 20; i++ {
		if resp, _ := c2.Get(context.Background(), "plain", "/"); resp.StatusCode != 200 {
			fails++
		}
	}
	if fails == 0 {
		t.Log("note: default strategy happened to avoid same-IDC retries")
	}
}

// 自定义：允许重试同一实例
type sameInstanceRetry struct{ Balancer }

func (b sameInstanceRetry) PickWithInfo(c []*Instance, info PickInfo) *Instance {
	if len(info.Tried) > 0 {
		return info.Tried[0]
	}
	return c[0]
}

func TestCustomRetryAwareBalancer(t *testing.T) {
	var n atomic.Int64
	flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1)%2 == 1 {
			w.WriteHeader(503)
		}
	}))
	t.Cleanup(flaky.Close)
	other := newBackend(t, "other")
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       []InstanceConfig{{Addr: addrOf(flaky)}, {Addr: other.addr()}},
		Balancer:        sameInstanceRetry{NewRoundRobin()},
		Retry:           RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
	})
	resp := mustGet(t, c)
	if resp.Instance != addrOf(flaky) || resp.Attempts != 2 || other.hits.Load() != 0 {
		t.Fatalf("retry should stay on the same instance: %s attempts=%d", resp.Instance, resp.Attempts)
	}
}
