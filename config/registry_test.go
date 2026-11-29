package config

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/ws"
)

func TestRegistryReferences(t *testing.T) {
	var calls []string
	reg := NewRegistry().
		FailureIf("f", func(*httpc.Request, *httpc.Response, error) httpc.FailureDecision {
			calls = append(calls, "f")
			return httpc.FailureDefault
		}).
		RetryIf("r", func(*httpc.Request, *httpc.Response, error) httpc.RetryDecision { return httpc.RetryDefault }).
		DegradeIf("d", func(*httpc.Request, *httpc.Response, error) httpc.DegradeDecision { return httpc.DegradeYes }).
		Fallback("fb", func(context.Context, *httpc.Request, error) (*httpc.Response, error) { return nil, nil }).
		Interceptor("i1", func(ctx context.Context, r *httpc.Request, next httpc.Invoker) (*httpc.Response, error) {
			return next(ctx, r)
		}).
		Interceptor("i2", func(ctx context.Context, r *httpc.Request, next httpc.Invoker) (*httpc.Response, error) {
			return next(ctx, r)
		}).
		Backoff("b", func(int, *httpc.Response, error) time.Duration { return 0 }).
		Codec("proto", httpc.RawCodec).
		Limiter("l", func() govern.Limiter { return govern.NewKeyedLimiter(1, 1, nil) }).
		Balancer("mine", govern.NewRoundRobin).
		BeforeDial("s1", func(context.Context, ws.DialAttempt, http.Header) error { calls = append(calls, "s1"); return nil }).
		BeforeDial("s2", func(context.Context, ws.DialAttempt, http.Header) error { calls = append(calls, "s2"); return nil }).
		WSFallback("wfb", func(context.Context, *ws.DialRequest, error) (*ws.Conn, error) { return nil, nil })
	s, err := Parse(`
protocols = ["http", "ws"]
[[instances]]
addr = "a:1"
[balancer]
type = "mine"
[rate_limit]
limiters = ["l"]
[http]
codec = "proto"
failure_if = "f"
interceptors = ["i1", "i2"]
attempt_interceptors = ["i2"]
[http.retry]
retry_if = "r"
backoff_func = "b"
[http.degrade]
degrade_if = "d"
fallback = "fb"
[ws]
before_dial = ["s1", "s2"]
fallback = "wfb"
`, "svc", Options{Registry: reg})
	if err != nil {
		t.Fatal(err)
	}
	h, w := s.HTTP, s.WS
	if h.Codec != httpc.RawCodec || h.FailureIf == nil || len(h.Interceptors) != 2 || len(h.AttemptInterceptors) != 1 ||
		h.Retry.RetryIf == nil || h.Retry.BackoffFunc == nil || h.Degrade.DegradeIf == nil || h.Degrade.Fallback == nil ||
		len(s.Core.RateLimit.Custom) != 1 || s.Core.Balancer == nil || w.BeforeDial == nil || w.Fallback == nil {
		t.Fatalf("registry references not resolved: %+v %+v", h, w)
	}
	h.FailureIf(nil, &httpc.Response{}, nil)
	w.BeforeDial(context.Background(), ws.DialAttempt{}, http.Header{})
	if strings.Join(calls, ",") != "f,s1,s2" {
		t.Fatalf("calls: %v", calls)
	}

	_, err = Parse("[[instances]]\naddr = \"a:1\"\n[http]\nfailure_if = \"missing\"\n", "x", Options{Registry: reg})
	if err == nil || !strings.Contains(err.Error(), `"missing"`) || !strings.Contains(err.Error(), "available: f") {
		t.Fatalf("unknown name should list available ones: %v", err)
	}
	for name, text := range map[string]string{
		"both fallbacks":    "[[instances]]\naddr = \"a:1\"\n[http.degrade]\nfallback = \"fb\"\nfallback_service = \"x\"\n",
		"both backoffs":     "[[instances]]\naddr = \"a:1\"\n[http.retry]\nbackoff_func = \"b\"\nrespect_retry_after = \"1s\"\n",
		"self fallback":     "name = \"me\"\n[[instances]]\naddr = \"a:1\"\n[http.degrade]\nfallback_service = \"me\"\n",
		"ws both fallbacks": "[[instances]]\naddr = \"a:1\"\n[ws]\nfallback = \"wfb\"\nfallback_service = \"x\"\n",
		"bad rule":          "[[instances]]\naddr = \"a:1\"\n[[http.failure_rules]]\nequals = [\"x\"]\n",
		"empty rule":        "[[instances]]\naddr = \"a:1\"\n[[http.failure_rules]]\ndecision = \"yes\"\n",
		"bad decision":      "[[instances]]\naddr = \"a:1\"\n[[http.retry.rules]]\nstatus = [200]\ndecision = \"maybe\"\n",
		"unknown limiter":   "[[instances]]\naddr = \"a:1\"\n[rate_limit]\nlimiters = [\"nope\"]\n",
		"unknown balancer":  "[[instances]]\naddr = \"a:1\"\n[balancer]\ntype = \"nope\"\n",
		"unknown dial hook": "[[instances]]\naddr = \"a:1\"\n[ws]\nbefore_dial = [\"nope\"]\n",
	} {
		if _, err := Parse(text, "x", Options{Registry: reg}); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestJSONFieldAndRules(t *testing.T) {
	body := []byte(`{"status":"error","data":{"code":1001,"ok":false,"items":[{"id":"a"}]},"n":null}`)
	for path, want := range map[string]string{
		"status": "error", "data.code": "1001", "data.ok": "false", "data.items.0.id": "a", "n": "null",
	} {
		if got, ok := jsonField(body, strings.Split(path, ".")); !ok || got != want {
			t.Errorf("%s: got %q,%v want %q", path, got, ok, want)
		}
	}
	for _, p := range []string{"missing", "data.code.x", "data.items.5", "data.items.x"} {
		if _, ok := jsonField(body, strings.Split(p, ".")); ok {
			t.Errorf("%s should not match", p)
		}
	}
	if _, ok := jsonField([]byte("not json"), []string{"a"}); ok {
		t.Fatal("invalid json")
	}

	rules, err := compileRules([]ruleSpec{
		{Status: []int{200}, JSONField: "status", Equals: []string{"error"}},
		{BodyContains: "maintenance", Decision: "no"},
		{Header: "X-Err", HeaderEquals: []string{"1"}},
	}, "r")
	if err != nil {
		t.Fatal(err)
	}
	resp := func(code int, body string, h http.Header) *httpc.Response {
		return &httpc.Response{StatusCode: code, Body: []byte(body), Header: h}
	}
	f := failureFunc(rules, nil)
	if f(nil, resp(200, `{"status":"error"}`, nil), nil) != httpc.FailureYes ||
		f(nil, resp(500, `{"status":"error"}`, nil), nil) != httpc.FailureDefault || // status 限定 200
		f(nil, resp(503, "under maintenance", nil), nil) != httpc.FailureNo ||
		f(nil, resp(200, "", http.Header{"X-Err": {"1"}}), nil) != httpc.FailureYes ||
		f(nil, resp(200, "", http.Header{"X-Err": {"0"}}), nil) != httpc.FailureDefault ||
		f(nil, nil, errors.New("net")) != httpc.FailureDefault {
		t.Fatal("failure rules")
	}
	named := func(*httpc.Request, *httpc.Response, error) httpc.RetryDecision { return httpc.RetryNo }
	r := retryFunc(rules, named)
	if r(nil, resp(200, `{"status":"error"}`, nil), nil) != httpc.RetryYes || r(nil, resp(200, "ok", nil), nil) != httpc.RetryNo {
		t.Fatal("retry rules then named fallback")
	}
	d := degradeFunc([]string{"/pay"}, []string{"/list", "/pay"}, nil)
	req := func(p string) *httpc.Request { return &httpc.Request{Path: p} }
	if d(req("/pay/1"), nil, nil) != httpc.DegradeNo || d(req("/list?x=1"), nil, nil) != httpc.DegradeDefault || d(req("/detail"), nil, nil) != httpc.DegradeNo {
		t.Fatal("degrade path filters")
	}
}

// 端到端：failure_rules 计入熔断、retry.rules 换实例、fallback_service 降级到备用服务、ws before_dial 与 fallback_service
func TestDeclarativeEndToEnd(t *testing.T) {
	var busyHits atomic.Int64
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		busyHits.Add(1)
		fmt.Fprint(w, `{"code":1001,"status":"error"}`)
	}))
	defer busy.Close()
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"code":0,"from":"ok"}`) }))
	defer ok.Close()
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	defer down.Close()
	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "backup:"+r.URL.Path) }))
	defer backup.Close()

	var gotSign atomic.Value
	wsBackup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSign.Store(r.Header.Get("X-Sign"))
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		c.Write(r.Context(), websocket.MessageText, []byte("ws-backup"))
		c.Read(r.Context())
	}))
	defer wsBackup.Close()
	wsDown := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "x", 503) }))
	defer wsDown.Close()
	a := func(s *httptest.Server) string { return strings.TrimPrefix(s.URL, "http://") }

	dir := writeFiles(t, map[string]string{
		"biz.toml": `
[[instances]]
addr = "` + a(busy) + `"
[[instances]]
addr = "` + a(ok) + `"
[balancer]
type = "round_robin"
[instance_breaker]
consecutive_failures = 2
min_isolation = "1m"
[protection]
panic_threshold = -1
[[http.failure_rules]]
json_field = "status"
equals = ["error"]
[http.retry]
max_attempts = 2
[[http.retry.rules]]
json_field = "code"
equals = ["1001"]
`,
		"primary.toml": `
[[instances]]
addr = "` + a(down) + `"
[instance_breaker]
disabled = true
[http.degrade]
triggers = ["all"]
skip_paths = ["/pay"]
fallback_service = "backup"
`,
		"backup.toml": "[[instances]]\naddr = \"" + a(backup) + "\"\n",
		"stream.toml": `
[[instances]]
addr = "` + a(wsDown) + `"
[ws]
before_dial = ["sign"]
fallback_service = "stream-backup"
[ws.dial]
max_attempts = 1
`,
		"stream-backup.toml": `
[[instances]]
addr = "` + a(wsBackup) + `"
[ws]
before_dial = ["sign"]
[ws.keepalive]
interval = "-1s"
`,
	})
	reg := NewRegistry().BeforeDial("sign", func(_ context.Context, at ws.DialAttempt, h http.Header) error {
		h.Set("X-Sign", "sig-"+at.Service)
		return nil
	})
	hc := httpc.New(httpc.Options{})
	defer hc.Close()
	wc := ws.New(hc.Governor(), ws.Options{})
	if _, err := LoadAndRegister(dir, Targets{HTTP: hc, WS: wc}, Options{Registry: reg}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	for i := 0; i < 6; i++ { // retry.rules：code=1001 换实例重试 → 全部拿到 ok
		resp, err := hc.Get(ctx, "biz", "/q")
		if err != nil || !strings.Contains(string(resp.Body), `"from":"ok"`) {
			t.Fatalf("retry rule: %v %s", err, resp.Body)
		}
	}
	st, _ := hc.Stats("biz")
	if st.Instances[0].State != govern.StateIsolated || busyHits.Load() != 2 {
		t.Fatalf("failure_rules should isolate the busy instance after 2 hits: state=%s hits=%d", st.Instances[0].State, busyHits.Load())
	}

	resp, err := hc.Get(ctx, "primary", "/list")
	if err != nil || !resp.Degraded || string(resp.Body) != "backup:/list" {
		t.Fatalf("fallback_service: %v %+v", err, resp)
	}
	resp, _ = hc.Get(ctx, "primary", "/pay/1")
	if resp.Degraded || resp.StatusCode != 500 {
		t.Fatal("skip_paths: /pay must not degrade")
	}

	conn, err := wc.Dial(ctx, "stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	_, m, err := conn.Read(ctx)
	if err != nil || string(m) != "ws-backup" || !conn.Degraded() || gotSign.Load() != "sig-stream-backup" {
		t.Fatalf("ws fallback_service + before_dial: %q %v degraded=%v sign=%v", m, err, conn.Degraded(), gotSign.Load())
	}
}

func TestFallbackServiceValidation(t *testing.T) {
	hc := httpc.New(httpc.Options{})
	defer hc.Close()
	missing := writeFiles(t, map[string]string{"a.toml": "[[instances]]\naddr = \"a:1\"\n[http.degrade]\nfallback_service = \"ghost\"\n"})
	if _, err := LoadAndRegister(missing, Targets{HTTP: hc}, Options{}); err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("missing target: %v", err)
	}
	cycle := writeFiles(t, map[string]string{
		"a.toml": "[[instances]]\naddr = \"a:1\"\n[http.degrade]\nfallback_service = \"b\"\n",
		"b.toml": "[[instances]]\naddr = \"b:1\"\n[http.degrade]\nfallback_service = \"a\"\n",
	})
	if _, err := LoadAndRegister(cycle, Targets{HTTP: hc}, Options{}); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("cycle: %v", err)
	}
	// 目标是已注册（不在本批文件中）的服务：允许
	hc.Register(httpc.ServiceConfig{Name: "existing", Instances: []httpc.InstanceConfig{{Addr: "e:1"}}})
	ok := writeFiles(t, map[string]string{"c.toml": "[[instances]]\naddr = \"c:1\"\n[http.degrade]\nfallback_service = \"existing\"\n"})
	if _, err := LoadAndRegister(ok, Targets{HTTP: hc}, Options{}); err != nil {
		t.Fatal(err)
	}
	// 目标只有 ws 没有 http：协议不匹配
	wsOnly := writeFiles(t, map[string]string{
		"d.toml": "[[instances]]\naddr = \"d:1\"\n[http.degrade]\nfallback_service = \"w\"\n",
		"w.toml": "[[instances]]\naddr = \"w:1\"\n[ws]\npath = \"/x\"\n",
	})
	if _, err := LoadAndRegister(wsOnly, Targets{HTTP: httpc.New(httpc.Options{}), WS: ws.New(govern.New(govern.Options{}), ws.Options{})}, Options{}); err == nil {
		t.Fatal("protocol mismatch / governor mismatch must fail")
	}
}
