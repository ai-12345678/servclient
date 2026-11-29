package httpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// bizServer 返回 HTTP 200，响应体 {"status": <status>}。
func bizServer(t *testing.T, status string) (*httptest.Server, *atomic.Int64) {
	hits := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		fmt.Fprintf(w, `{"status":%q}`, status)
	}))
	t.Cleanup(srv.Close)
	return srv, hits
}

// retryOnBusy 根据响应体判定：status=busy 时重试。
func retryOnBusy(req *Request, resp *Response, err error) RetryDecision {
	if resp != nil && bytes.Contains(resp.Body, []byte(`"status":"busy"`)) {
		return RetryYes
	}
	return RetryDefault
}

func TestRetryIfBodyBased(t *testing.T) {
	busy, busyHits := bizServer(t, "busy")
	ok, _ := bizServer(t, "ok")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(busy)}, {Addr: addrOf(ok)}},
		Balancer:  NewRoundRobin(),
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1, RetryIf: retryOnBusy},
	})
	for i := 0; i < 6; i++ {
		resp, err := get(t, c)
		if err != nil || !bytes.Contains(resp.Body, []byte(`"ok"`)) {
			t.Fatalf("busy response should be retried to the ok instance: %v %s", err, resp.Body)
		}
	}
	if busyHits.Load() == 0 {
		t.Fatal("busy instance should have been tried")
	}
	st, _ := c.Stats("svc")
	if st.Retries != busyHits.Load() {
		t.Fatalf("each busy hit should cause one retry: retries=%d busyHits=%d", st.Retries, busyHits.Load())
	}
	// 业务判定不影响熔断统计：busy 实例仍可用
	if instanceState(t, c, addrOf(busy)) != StateAvailable {
		t.Fatal("RetryIf must not affect breaker accounting")
	}
}

func TestRetryIfExhaustedReturnsLastResponse(t *testing.T) {
	busy, _ := bizServer(t, "busy")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(busy)}},
		Retry:     RetryConfig{MaxAttempts: 3, BudgetRatio: -1, RetryIf: retryOnBusy},
	})
	resp, err := get(t, c)
	if err != nil || resp.Attempts != 3 || resp.StatusCode != 200 {
		t.Fatalf("attempts exhausted: want last 200 response after 3 attempts, got %v attempts=%d", err, resp.Attempts)
	}
}

func TestRetryNoSuppressesBuiltin(t *testing.T) {
	a := newBackend(t, "A")
	a.status.Store(503)
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       instances(a, newBackend(t, "B")),
		Balancer:        NewRoundRobin(),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		Retry: RetryConfig{MaxAttempts: 2, BudgetRatio: -1, RetryIf: func(_ *Request, resp *Response, _ error) RetryDecision {
			if resp != nil && resp.StatusCode == 503 {
				return RetryNo
			}
			return RetryDefault
		}},
	})
	resp, _ := get(t, c) // RR 首次落到 A(503)
	if resp.StatusCode != 503 || resp.Attempts != 1 {
		t.Fatalf("RetryNo should suppress built-in 503 retry: status=%d attempts=%d", resp.StatusCode, resp.Attempts)
	}
}

func TestRetryIfDefaultKeepsBuiltinForErrors(t *testing.T) {
	good := newBackend(t, "G")
	var sawErr atomic.Bool
	c, _ := newTestClient(t, ServiceConfig{
		Instances:       []InstanceConfig{{Addr: deadAddr(t)}, {Addr: good.addr()}},
		Balancer:        NewRoundRobin(),
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		Retry: RetryConfig{MaxAttempts: 2, BudgetRatio: -1, RetryIf: func(_ *Request, resp *Response, err error) RetryDecision {
			if err != nil {
				sawErr.Store(resp == nil)
			}
			return RetryDefault
		}},
	})
	for i := 0; i < 4; i++ {
		mustGet(t, c)
	}
	if !sawErr.Load() {
		t.Fatal("RetryIf should receive connection errors with nil resp")
	}
}

func TestRequestRetryIfOverridesAndIdempotency(t *testing.T) {
	busy, _ := bizServer(t, "busy")
	ok, _ := bizServer(t, "ok")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(busy)}, {Addr: addrOf(ok)}},
		Balancer:  NewRoundRobin(),
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1}, // 服务级没有 RetryIf
	})
	ctx := context.Background()

	resp, _ := c.Do(ctx, "svc", &Request{Path: "/"}) // 不设 RetryIf：200 直接返回
	if resp.Attempts != 1 || !bytes.Contains(resp.Body, []byte("busy")) {
		t.Fatalf("without RetryIf a 200 is final: %s", resp.Body)
	}
	resp, _ = c.Do(ctx, "svc", &Request{Path: "/", RetryIf: retryOnBusy})
	resp2, _ := c.Do(ctx, "svc", &Request{Path: "/", RetryIf: retryOnBusy})
	if !bytes.Contains(resp.Body, []byte(`"ok"`)) || !bytes.Contains(resp2.Body, []byte(`"ok"`)) {
		t.Fatal("request-level RetryIf should retry busy responses")
	}
	// POST 未声明幂等：RetryIf 也不能让它重试
	n := 0
	for i := 0; i < 4; i++ {
		r, _ := c.Do(ctx, "svc", &Request{Method: "POST", Path: "/", RetryIf: retryOnBusy})
		if r.Attempts == 1 {
			n++
		}
	}
	if n != 4 {
		t.Fatal("non-idempotent requests must not be retried even if RetryIf says yes")
	}
}

// Execute 场景：在 Encode 中设置 RetryIf，按解析后的业务状态判定
type bizReq struct{}

func (bizReq) Encode(r *Request) error {
	r.Path = "/"
	r.RetryIf = func(_ *Request, resp *Response, err error) RetryDecision {
		if err != nil || resp.StatusCode != 200 {
			return RetryDefault
		}
		var v struct{ Status string }
		if json.Unmarshal(resp.Body, &v) == nil && v.Status == "busy" {
			return RetryYes
		}
		return RetryDefault
	}
	return nil
}

type bizResp struct{ Status string }

func (b *bizResp) Decode(resp *Response) error { return json.Unmarshal(resp.Body, b) }

func TestRetryIfViaEncode(t *testing.T) {
	busy, _ := bizServer(t, "busy")
	ok, _ := bizServer(t, "ok")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(busy)}, {Addr: addrOf(ok)}},
		Balancer:  NewRoundRobin(),
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
	})
	for i := 0; i < 4; i++ {
		var out bizResp
		if _, err := c.Execute(context.Background(), "svc", bizReq{}, &out); err != nil || out.Status != "ok" {
			t.Fatalf("status=%s err=%v", out.Status, err)
		}
	}
}
