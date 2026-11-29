package govern

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func adminCall(t *testing.T, h http.Handler, method, path, body string) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestAdminHandlerCore(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: "a:1", Tags: map[string]string{"idc": "bj"}}, {Addr: "b:1"}, {Addr: "c:1"}},
		RateLimit: RateLimitConfig{QPS: 100},
	})
	s.RegisterStats("proto", func() any { return map[string]int{"n": 1} })
	h := g.AdminHandler()

	if code, _ := adminCall(t, h, "POST", "/services/svc/instances/a:1/disable", `{"mode":"drain","drain":"1s","ttl":"30m","operator":"alice"}`); code != 200 {
		t.Fatalf("disable: %d", code)
	}
	code, st := adminCall(t, h, "GET", "/services/svc", "")
	inst := st["instances"].([]any)[0].(map[string]any)
	if code != 200 || inst["state"] != "draining" || inst["manual"].(map[string]any)["operator"] != "alice" ||
		st["extensions"].(map[string]any)["proto"] == nil {
		t.Fatalf("stats: %d %v", code, st)
	}
	if code, _ := adminCall(t, h, "POST", "/services/svc/instances/b:1/disable", ``); code != http.StatusConflict {
		t.Fatalf("ratio protection: %d", code)
	}
	adminCall(t, h, "POST", "/services/svc/instances/a:1/enable", "")
	if code, out := adminCall(t, h, "POST", "/services/svc/disable?tag=idc:bj", `{"ttl":"never"}`); code != 200 || out["affected"] != float64(1) {
		t.Fatalf("by tag: %d %v", code, out)
	}
	adminCall(t, h, "POST", "/services/svc/enable?tag=idc:bj", "")
	if code, _ := adminCall(t, h, "POST", "/services/svc/instances/b:1/weight", `{"weight":10}`); code != 200 {
		t.Fatal("weight")
	}
	if code, out := adminCall(t, h, "POST", "/services/svc/degrade", `{"on":true}`); code != 200 || out["manual_degrade"] != true || !s.ManualDegraded() {
		t.Fatal("degrade")
	}
	if code, out := adminCall(t, h, "POST", "/services/svc/features", `{"rate_limit":false,"service_breaker":true}`); code != 200 ||
		out["features"].(map[string]any)["rate_limit"] != false {
		t.Fatalf("features: %d %v", code, out)
	}
	if code, _ := adminCall(t, h, "POST", "/services/svc/features", `{"retry":false,"concurrency_limit":true}`); code != http.StatusConflict || !s.Enabled(FeatureRetry) {
		t.Fatal("batch must be all-or-nothing")
	}
	if code, _ := adminCall(t, h, "GET", "/services/svc/features", ""); code != 200 {
		t.Fatal("get features")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/services", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"svc"`) {
		t.Fatal("list services")
	}
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/services/nope", "", 404},
		{"POST", "/services/svc/instances/z:1/disable", "", 404},
		{"POST", "/services/svc/instances/a:1/disable", `{"mode":"bogus"}`, 400},
		{"POST", "/services/svc/instances/a:1/disable", `{"ttl":"abc"}`, 400},
		{"POST", "/services/svc/instances/a:1/disable", `{"drain":"-1s"}`, 400},
		{"POST", "/services/svc/instances/a:1/weight", `{"weight":-1}`, 400},
		{"POST", "/services/svc/disable", ``, 400},
		{"POST", "/services/svc/enable", ``, 400},
		{"POST", "/services/svc/degrade", `{}`, 400},
		{"POST", "/services/svc/features", `{}`, 400},
		{"POST", "/services/svc/features", `{"bogus":true}`, 400},
		{"POST", "/services/svc/features", `{bad`, 400},
		{"GET", "/services/nope/features", "", 404},
	} {
		if code, out := adminCall(t, h, tc.method, tc.path, tc.body); code != tc.want {
			t.Errorf("%s %s %s: %d want %d (%v)", tc.method, tc.path, tc.body, code, tc.want, out)
		}
	}
}
