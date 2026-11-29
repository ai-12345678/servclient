package httpc

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func adminCall(t *testing.T, h http.Handler, method, path, body string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestAdminHandler(t *testing.T) {
	a, b, d := newBackend(t, "A"), newBackend(t, "B"), newBackend(t, "C")
	cfg := ServiceConfig{Instances: instances(a, b, d)}
	cfg.Instances[0].Tags = map[string]string{"idc": "bj"}
	c, _ := newTestClient(t, cfg)
	h := c.AdminHandler()

	code, _ := adminCall(t, h, "POST", "/services/svc/instances/"+a.addr()+"/disable",
		`{"mode":"hard","ttl":"30m","reason":"bad disk","operator":"alice"}`)
	if code != 200 {
		t.Fatalf("disable code = %d", code)
	}
	code, st := adminCall(t, h, "GET", "/services/svc", "")
	if code != 200 {
		t.Fatalf("stats code = %d", code)
	}
	inst := st["instances"].([]any)[0].(map[string]any)
	if inst["state"] != "disabled" || inst["manual"].(map[string]any)["operator"] != "alice" {
		t.Fatalf("unexpected instance stats: %v", inst)
	}

	// 超过最大摘除比例 -> 409
	if code, _ := adminCall(t, h, "POST", "/services/svc/instances/"+b.addr()+"/disable", ``); code != http.StatusConflict {
		t.Fatalf("want 409, got %d", code)
	}
	if code, _ := adminCall(t, h, "POST", "/services/svc/instances/"+a.addr()+"/enable", ""); code != 200 {
		t.Fatal("enable failed")
	}
	if code, out := adminCall(t, h, "POST", "/services/svc/disable?tag=idc:bj", `{"ttl":"never"}`); code != 200 || out["affected"].(float64) != 1 {
		t.Fatalf("disable by tag: %d %v", code, out)
	}
	if code, _ := adminCall(t, h, "POST", "/services/svc/enable?tag=idc:bj", ""); code != 200 {
		t.Fatal("enable by tag failed")
	}
	if code, _ := adminCall(t, h, "POST", "/services/svc/instances/"+b.addr()+"/weight", `{"weight":10}`); code != 200 {
		t.Fatal("weight failed")
	}
	if code, out := adminCall(t, h, "POST", "/services/svc/degrade", `{"on":true}`); code != 200 || out["manual_degrade"] != true {
		t.Fatal("degrade failed")
	}

	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/services/nope", "", 404},
		{"POST", "/services/svc/instances/1.1.1.1:1/disable", "", 404},
		{"POST", "/services/svc/instances/" + a.addr() + "/disable", `{"mode":"bogus"}`, 400},
		{"POST", "/services/svc/instances/" + a.addr() + "/disable", `{"ttl":"abc"}`, 400},
		{"POST", "/services/svc/instances/" + a.addr() + "/weight", `{"weight":-1}`, 400},
		{"POST", "/services/svc/disable", ``, 400},
		{"POST", "/services/svc/degrade", `{}`, 400},
		{"POST", "/services/svc/degrade", `{bad`, 400},
	} {
		if code, out := adminCall(t, h, tc.method, tc.path, tc.body); code != tc.want {
			t.Errorf("%s %s %s: code %d want %d (%v)", tc.method, tc.path, tc.body, code, tc.want, out)
		}
	}
	if code, _ := adminCall(t, h, "GET", "/services", ""); code != 200 {
		t.Fatal("list services failed")
	}
}
