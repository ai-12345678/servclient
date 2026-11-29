package httpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// —— 业务侧定义：请求实现 Encode，响应实现 Decode ——

type queryReq struct {
	A     int    `json:"a"`
	B     string `json:"b"`
	Token string `json:"-"`
}

func (q *queryReq) Encode(r *Request) (err error) {
	r.Method, r.Path = http.MethodPost, "/api/query"
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+q.Token)
	r.Timeout = 2 * time.Second
	r.Body, err = json.Marshal(q)
	return err
}

type echoData struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Auth   string `json:"auth"`
	Body   string `json:"body"`
}

type queryResp struct {
	Status string   `json:"status"`
	Data   echoData `json:"data"`
}

var errBiz = errors.New("biz failed")

func (p *queryResp) Decode(resp *Response) error {
	if resp.StatusCode != http.StatusOK {
		return &StatusError{StatusCode: resp.StatusCode, Body: resp.Body}
	}
	if err := json.Unmarshal(resp.Body, p); err != nil {
		return err
	}
	if p.Status != "ok" {
		return fmt.Errorf("%w: status=%q", errBiz, p.Status)
	}
	return nil
}

type badReq struct{}

func (badReq) Encode(*Request) error { return errors.New("missing field") }

func echoEnvelopeServer(t *testing.T, code int, status string) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(queryResp{Status: status, Data: echoData{
			Method: r.Method, Path: r.URL.RequestURI(), Auth: r.Header.Get("Authorization"), Body: string(b),
		}})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestExecuteEncodeDecode(t *testing.T) {
	srv := echoEnvelopeServer(t, 200, "ok")
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: addrOf(srv)}}})

	in := &queryReq{A: 123, B: "123", Token: "t1"}
	var out queryResp
	resp, err := c.Execute(context.Background(), "svc", in, &out)
	if err != nil {
		t.Fatal(err)
	}
	d := out.Data
	if d.Method != "POST" || d.Path != "/api/query" || d.Auth != "Bearer t1" || d.Body != `{"a":123,"b":"123"}` {
		t.Fatalf("unexpected echo: %+v", d)
	}
	if resp.StatusCode != 200 || resp.Instance == "" {
		t.Fatalf("resp = %+v", resp)
	}
	// out 为 nil：只发请求不解析
	if _, err := c.Execute(context.Background(), "svc", in, nil); err != nil {
		t.Fatal(err)
	}
}

func TestExecuteErrors(t *testing.T) {
	okSrv := echoEnvelopeServer(t, 200, "fail")
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: addrOf(okSrv)}}})
	ctx := context.Background()

	// 业务失败：Decode 返回的错误可用 errors.Is 取回
	var out queryResp
	if _, err := c.Execute(ctx, "svc", &queryReq{}, &out); !errors.Is(err, errBiz) || out.Status != "fail" {
		t.Fatalf("want biz error, got %v", err)
	}
	// Encode 失败：不发请求
	before, _ := c.Stats("svc")
	if _, err := c.Execute(ctx, "svc", badReq{}, &out); err == nil || !strings.Contains(err.Error(), "encode request") {
		t.Fatalf("encode error expected, got %v", err)
	}
	if after, _ := c.Stats("svc"); after.Requests != before.Requests {
		t.Fatal("encode failure must not send a request")
	}
	// 非 2xx 由 Decode 自行处理
	badSrv := echoEnvelopeServer(t, 400, "")
	if err := c.Register(ServiceConfig{Name: "bad", Instances: []InstanceConfig{{Addr: addrOf(badSrv)}}}); err != nil {
		t.Fatal(err)
	}
	var se *StatusError
	if _, err := c.Execute(ctx, "bad", &queryReq{}, &out); !errors.As(err, &se) || se.StatusCode != 400 {
		t.Fatalf("want StatusError from Decode, got %v", err)
	}
	// 治理失败：不调用 Decode
	c.SetDegrade("svc", true)
	if _, err := c.Execute(ctx, "svc", &queryReq{}, &out); !errors.Is(err, ErrManualDegrade) {
		t.Fatalf("want ErrManualDegrade, got %v", err)
	}
	if _, err := c.Execute(ctx, "nope", &queryReq{}, &out); !errors.Is(err, ErrServiceNotFound) {
		t.Fatal("unknown service")
	}
}
