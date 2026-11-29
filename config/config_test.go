package config

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/ws"
)

func writeFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const fullHTTP = `
name   = "user-svc"
scheme = "https"

[[instances]]
addr   = "10.0.0.1:8080"
weight = 200
tags   = { idc = "bj" }

[[instances]]
addr = "10.0.0.2:8080"

[balancer]
type             = "round_robin"
prefer_other_tag = "idc"

[rate_limit]
qps                      = 100
burst                    = 10
max_concurrency          = 50
instance_max_concurrency = 20

[rate_limit.adaptive]
min_limit     = 5
sample_window = "2s"

[[rate_limit.keyed]]
key = "header:X-User"
qps = 5
overrides = { vip = { qps = 50, burst = 5 } }

[instance_breaker]
consecutive_failures = 3
min_isolation        = "1s"
max_isolation        = "1m"

[service_breaker]
min_requests        = 30
err_rate            = 0.6
slow_call_threshold = "800ms"

[protection]
max_off_ratio = 0.4
warmup        = "-1s"

[retry_budget]
ratio = -1

[http]
timeout              = "2s"
attempt_timeout      = "500ms"
codec                = "xml"
failure_status_codes = [429]
header               = { X-App = "demo" }

[http.retry]
max_attempts        = 3
retry_on_status     = []
backup_delay        = "100ms"
respect_retry_after = "2s"

[http.degrade]
triggers        = ["rate_limited", "failure_status"]
stale_cache_ttl = "1m"

[http.degrade.static]
body   = '{"ok":true}'
header = { Content-Type = "application/json" }
`

func TestParseFullHTTP(t *testing.T) {
	s, err := Parse(fullHTTP, "ignored", Options{})
	if err != nil {
		t.Fatal(err)
	}
	c := s.Core
	if s.Name != "user-svc" || c.Scheme != "https" || len(c.Instances) != 2 || c.Instances[0].Weight != 200 || c.Instances[0].Tags["idc"] != "bj" {
		t.Fatalf("core basics: %+v", c)
	}
	if _, ok := c.Balancer.(govern.RetryAwareBalancer); !ok {
		t.Fatal("prefer_other_tag should wrap the balancer")
	}
	rl := c.RateLimit
	if rl.QPS != 100 || rl.Burst != 10 || rl.MaxConcurrency != 50 || rl.InstanceMaxConcurrency != 20 ||
		rl.Adaptive == nil || rl.Adaptive.MinLimit != 5 || rl.Adaptive.SampleWindow != 2*time.Second || len(rl.Custom) != 1 {
		t.Fatalf("rate limit: %+v", rl)
	}
	if c.InstanceBreaker.ConsecutiveFailures != 3 || c.InstanceBreaker.MinIsolation != time.Second || c.InstanceBreaker.MaxIsolation != time.Minute {
		t.Fatalf("instance breaker: %+v", c.InstanceBreaker)
	}
	if c.ServiceBreaker == nil || c.ServiceBreaker.MinRequests != 30 || c.ServiceBreaker.SlowCallThreshold != 800*time.Millisecond {
		t.Fatalf("service breaker: %+v", c.ServiceBreaker)
	}
	if c.Protection.MaxOffRatio != 0.4 || c.Protection.Warmup != -time.Second || c.RetryBudget.Ratio != -1 {
		t.Fatalf("protection / budget: %+v %+v", c.Protection, c.RetryBudget)
	}
	h := s.HTTP
	if h == nil || s.WS != nil {
		t.Fatal("http only")
	}
	if h.Timeout.Total != 2*time.Second || h.Timeout.Attempt != 500*time.Millisecond || h.Codec != httpc.XMLCodec ||
		h.DefaultHeader.Get("X-App") != "demo" || !h.IsFailureStatus(429) || !h.IsFailureStatus(503) || h.IsFailureStatus(404) {
		t.Fatalf("http: %+v", h)
	}
	if h.Retry.MaxAttempts != 3 || h.Retry.RetryOnStatus == nil || len(h.Retry.RetryOnStatus) != 0 ||
		h.Retry.BackupDelay != 100*time.Millisecond || h.Retry.BackoffFunc == nil {
		t.Fatalf("retry: %+v", h.Retry)
	}
	d := h.Degrade
	if d.Triggers != httpc.TriggerRateLimited|httpc.TriggerFailureStatus || d.StaleCacheTTL != time.Minute ||
		d.Static.StatusCode != 200 || string(d.Static.Body) != `{"ok":true}` || d.Static.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("degrade: %+v", d)
	}
}

func TestParseWSAndProtocols(t *testing.T) {
	s, err := Parse(`
[[instances]]
addr = "a:1"
[ws]
scheme = "wss"
path = "/v1/asr"
header = { X-Key = "k" }
failure_close_codes = [1011]
[ws.dial]
handshake_timeout = "2s"
retry_on_status = [503]
[ws.read]
idle_timeout = "30s"
first_message_timeout = "5s"
max_message_size = 2048
[ws.write]
timeout = "1s"
[ws.keepalive]
interval = "-1s"
[ws.session]
max_duration = "10m"
max_reconnects = 2
`, "asr", Options{})
	if err != nil {
		t.Fatal(err)
	}
	w := s.WS
	if s.Name != "asr" || s.HTTP != nil || w == nil || w.Service != "asr" || w.Scheme != "wss" || w.Path != "/v1/asr" ||
		w.Header.Get("X-Key") != "k" || !w.IsFailureClose(1011) || w.IsFailureClose(1013) {
		t.Fatalf("ws: %+v http=%v", w, s.HTTP)
	}
	if w.Dial.HandshakeTimeout != 2*time.Second || len(w.Dial.RetryOnStatus) != 1 || w.Read.IdleTimeout != 30*time.Second ||
		w.Read.MaxMessageSize != 2048 || w.Write.Timeout != time.Second || w.KeepAlive.Interval != -time.Second ||
		w.Session.MaxDuration != 10*time.Minute || w.Session.MaxReconnects != 2 {
		t.Fatalf("ws details: %+v", w)
	}

	both, err := Parse("protocols = [\"http\", \"ws\"]\n[[instances]]\naddr = \"a:1\"\n", "x", Options{})
	if err != nil || both.HTTP == nil || both.WS == nil {
		t.Fatalf("protocols both: %v", err)
	}
	min, _ := Parse("[[instances]]\naddr = \"a:1\"\n", "minimal", Options{})
	if min.Name != "minimal" || min.HTTP == nil || min.WS != nil {
		t.Fatal("default: http only, name from file")
	}
}

func TestParseErrors(t *testing.T) {
	for name, text := range map[string]string{
		"unknown key":       "[[instances]]\naddr = \"a:1\"\n[http]\ntimout = \"1s\"\n",
		"bad duration":      "[[instances]]\naddr = \"a:1\"\n[http]\ntimeout = \"1 second\"\n",
		"no instances":      "name = \"x\"\n",
		"empty addr":        "[[instances]]\nweight = 1\n",
		"bad balancer":      "[[instances]]\naddr = \"a:1\"\n[balancer]\ntype = \"magic\"\n",
		"bad trigger":       "[[instances]]\naddr = \"a:1\"\n[http.degrade]\ntriggers = [\"sometimes\"]\n",
		"bad codec":         "[[instances]]\naddr = \"a:1\"\n[http]\ncodec = \"yaml\"\n",
		"bad protocol":      "protocols = [\"grpc\"]\n[[instances]]\naddr = \"a:1\"\n",
		"bad keyed key":     "[[instances]]\naddr = \"a:1\"\n[[rate_limit.keyed]]\nkey = \"cookie\"\nqps = 1\n",
		"keyed without qps": "[[instances]]\naddr = \"a:1\"\n[[rate_limit.keyed]]\nkey = \"path\"\n",
		"syntax":            "[[instances]\n",
	} {
		if _, err := Parse(text, "x", Options{}); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
	_, err := Parse("[[instances]]\naddr = \"a:1\"\n[http]\ntimout = \"1s\"\n", "x", Options{})
	if !strings.Contains(err.Error(), "http.timout") {
		t.Fatalf("unknown key error should name the key: %v", err)
	}
}

func TestLoadDirEnvCustomizeAndDuplicates(t *testing.T) {
	dir := writeFiles(t, map[string]string{
		"b.toml":     "[[instances]]\naddr = \"${SVC_B_HOST}:80\"\n",
		"a.toml":     "[[instances]]\naddr = \"a:1\"\n",
		"notes.txt":  "ignored",
		"c.toml.bak": "ignored",
	})
	t.Setenv("SVC_B_HOST", "10.9.9.9")
	called := 0
	svcs, err := LoadDir(dir, Options{ExpandEnv: true, Customize: func(s *Service) error {
		called++
		s.HTTP.Retry.MaxAttempts = 5
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(svcs) != 2 || svcs[0].Name != "a" || svcs[1].Name != "b" || svcs[1].Core.Instances[0].Addr != "10.9.9.9:80" ||
		called != 2 || svcs[0].HTTP.Retry.MaxAttempts != 5 || !strings.HasSuffix(svcs[0].File, "a.toml") {
		t.Fatalf("load dir: %+v", svcs)
	}

	if _, err := LoadDir(writeFiles(t, map[string]string{"x.toml": "[[instances]]\naddr = \"${NOPE_NOT_SET}\"\n"}), Options{ExpandEnv: true}); err == nil ||
		!strings.Contains(err.Error(), "NOPE_NOT_SET") {
		t.Fatalf("missing env: %v", err)
	}
	dup := writeFiles(t, map[string]string{
		"one.toml": "name = \"same\"\n[[instances]]\naddr = \"a:1\"\n",
		"two.toml": "name = \"same\"\n[[instances]]\naddr = \"a:1\"\n",
	})
	if _, err := LoadDir(dup, Options{}); err == nil || !strings.Contains(err.Error(), "defined in both") {
		t.Fatalf("duplicate names: %v", err)
	}
	if _, err := LoadDir(dir, Options{Customize: func(*Service) error { return errors.New("nope") }}); err == nil {
		t.Fatal("customize error")
	}
}

func TestLoadAndRegisterEndToEnd(t *testing.T) {
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("app=" + r.Header.Get("X-App")))
	}))
	defer httpSrv.Close()
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		typ, msg, err := c.Read(r.Context())
		if err == nil {
			c.Write(r.Context(), typ, append([]byte("echo:"), msg...))
		}
		c.Read(r.Context())
	}))
	defer wsSrv.Close()
	addr := func(s *httptest.Server) string { return strings.TrimPrefix(s.URL, "http://") }

	dir := writeFiles(t, map[string]string{
		"api.toml": `
[[instances]]
addr = "` + addr(httpSrv) + `"
[[rate_limit.keyed]]
key = "header:X-User"
qps = 1
burst = 1
[http]
header = { X-App = "from-toml" }
`,
		"stream.toml": `
[[instances]]
addr = "` + addr(wsSrv) + `"
[ws]
path = "/v1/stream"
[ws.keepalive]
interval = "-1s"
`,
	})
	hc := httpc.New(httpc.Options{})
	defer hc.Close()
	wc := ws.New(hc.Governor(), ws.Options{})

	if _, err := LoadAndRegister(dir, Targets{HTTP: hc}, Options{}); err == nil || !strings.Contains(err.Error(), "Targets.WS is nil") {
		t.Fatalf("missing ws target must fail before registering anything: %v", err)
	}
	if _, err := hc.Governor().Service("api"); err == nil {
		t.Fatal("validation must happen before any registration")
	}
	if _, err := LoadAndRegister(dir, Targets{HTTP: hc, WS: wc}, Options{}); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	resp, err := hc.Get(ctx, "api", "/")
	if err != nil || string(resp.Body) != "app=from-toml" {
		t.Fatalf("http via toml: %v %s", err, resp.Body)
	}
	user := func(u string) error {
		_, err := hc.Do(ctx, "api", &httpc.Request{Path: "/", Header: http.Header{"X-User": {u}}})
		return err
	}
	if user("u1") != nil || !govern.IsLimited(user("u1")) || user("u2") != nil {
		t.Fatal("keyed limiter by header from toml")
	}

	conn, err := wc.Dial(ctx, "stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	conn.Write(ctx, ws.MessageText, []byte("hi"))
	if _, m, err := conn.Read(ctx); err != nil || string(m) != "echo:hi" {
		t.Fatalf("ws via toml: %q %v", m, err)
	}
	conn.Close(websocket.StatusNormalClosure, "")

	if err := Register(nil, Targets{}); err == nil {
		t.Fatal("no targets")
	}
}

func TestExampleFilesAreValid(t *testing.T) {
	t.Setenv("USER_SVC_HOST", "127.0.0.1")
	svcs, err := LoadDir("../examples/config/services", Options{ExpandEnv: true})
	if err != nil || len(svcs) != 4 {
		t.Fatalf("example services: %v", err)
	}
	if _, err := LoadFile("../examples/config/template.toml.example", Options{}); err != nil {
		t.Fatalf("template must stay valid: %v", err)
	}
}

// TestTemplateFullyCommentedAndValid 保证模板中每个配置项（含注释掉的示例）都有注释，
// 且把注释掉的示例全部取消注释后仍是合法配置（键名、格式都正确）。
func TestTemplateFullyCommentedAndValid(t *testing.T) {
	b, err := os.ReadFile("../examples/config/template.toml.example")
	if err != nil {
		t.Fatal(err)
	}
	keyLine := regexp.MustCompile(`^([a-z_]+)\s*=`)
	commented := regexp.MustCompile(`^# ((\[|[a-z_]+\s*=).*)$`)
	// 引用 Registry 名字的配置项需要代码注册，且部分两两互斥，取消注释校验时跳过
	nameRefs := map[string]bool{"fallback": true, "fallback_service": true, "backoff_func": true, "retry_if": true,
		"failure_if": true, "interceptors": true, "attempt_interceptors": true, "degrade_if": true, "before_dial": true, "limiters": true}
	var out []string
	for i, line := range strings.Split(string(b), "\n") {
		body := strings.TrimSpace(line)
		if m := commented.FindStringSubmatch(line); m != nil {
			body = m[1]
		}
		if k := keyLine.FindStringSubmatch(body); k != nil {
			if !strings.Contains(body, "#") {
				t.Errorf("line %d: %q has no comment", i+1, strings.TrimSpace(line))
			}
			if nameRefs[k[1]] {
				continue
			}
			out = append(out, body)
			continue
		}
		if m := commented.FindStringSubmatch(line); m != nil {
			out = append(out, m[1])
			continue
		}
		out = append(out, line)
	}
	s, err := Parse(strings.Join(out, "\n"), "template", Options{})
	if err != nil {
		t.Fatalf("template with all examples uncommented must be valid: %v", err)
	}
	if s.WS == nil || s.Core.RateLimit.Adaptive == nil || s.HTTP.FailureIf == nil || s.Core.ServiceBreaker.SlowCallThreshold == 0 {
		t.Fatal("uncommented sections should be in effect")
	}
}
