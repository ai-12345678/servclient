package httpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// echoServer 原样返回请求体，并在响应头回显收到的 Content-Type / Accept。
func echoServer(t *testing.T, status int) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Got-Content-Type", r.Header.Get("Content-Type"))
		w.Header().Set("X-Got-Accept", r.Header.Get("Accept"))
		w.Header().Set("X-Got-Method", r.Method)
		w.WriteHeader(status)
		w.Write(b)
	}))
	t.Cleanup(srv.Close)
	return srv
}

type user struct {
	ID   int    `json:"id" xml:"id"`
	Name string `json:"name" xml:"name"`
}

func TestInvokeJSONDefault(t *testing.T) {
	srv := echoServer(t, 200)
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: addrOf(srv)}}})
	req := &Request{Path: "/users"}
	var out user
	resp, err := c.Invoke(context.Background(), "svc", req, user{ID: 1, Name: "alice"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if out != (user{1, "alice"}) {
		t.Fatalf("out = %+v", out)
	}
	if resp.Header.Get("X-Got-Content-Type") != "application/json" ||
		resp.Header.Get("X-Got-Accept") != "application/json" ||
		resp.Header.Get("X-Got-Method") != "POST" {
		t.Fatalf("headers: %v", resp.Header)
	}
	if req.Header != nil || req.Body != nil || req.Method != "" {
		t.Fatal("Invoke must not mutate caller's request")
	}

	// 泛型版本
	u, _, err := Call[user](context.Background(), c, "svc", &Request{Path: "/"}, user{ID: 2, Name: "bob"})
	if err != nil || u.Name != "bob" {
		t.Fatalf("Call: %+v %v", u, err)
	}
}

// kvCodec 一个自定义编解码："k=v;k=v"
type kvCodec struct{}

func (kvCodec) ContentType() string { return "application/x-kv" }
func (kvCodec) Marshal(v any) ([]byte, error) {
	m, ok := v.(map[string]string)
	if !ok {
		return nil, fmt.Errorf("kv: want map[string]string, got %T", v)
	}
	var parts []string
	for _, k := range []string{"a", "b"} {
		if val, ok := m[k]; ok {
			parts = append(parts, k+"="+val)
		}
	}
	return []byte(strings.Join(parts, ";")), nil
}
func (kvCodec) Unmarshal(b []byte, v any) error {
	m, ok := v.(*map[string]string)
	if !ok {
		return fmt.Errorf("kv: want *map[string]string, got %T", v)
	}
	*m = map[string]string{}
	for _, p := range strings.Split(string(b), ";") {
		k, val, _ := strings.Cut(p, "=")
		(*m)[k] = val
	}
	return nil
}

func TestCustomCodecServiceAndRequestLevel(t *testing.T) {
	srv := echoServer(t, 200)
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: addrOf(srv)}}, Codec: kvCodec{}})

	var out map[string]string
	resp, err := c.Invoke(context.Background(), "svc", &Request{Path: "/"}, map[string]string{"a": "1", "b": "2"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if string(resp.Body) != "a=1;b=2" || out["b"] != "2" || resp.Header.Get("X-Got-Content-Type") != "application/x-kv" {
		t.Fatalf("service-level codec: body=%q out=%v", resp.Body, out)
	}

	// 单个请求覆盖为 XML
	var u user
	resp, err = c.Invoke(context.Background(), "svc", &Request{Path: "/", Codec: XMLCodec}, user{ID: 3, Name: "x"}, &u)
	if err != nil || u.ID != 3 || resp.Header.Get("X-Got-Content-Type") != "application/xml" {
		t.Fatalf("request-level codec: %+v %v", u, err)
	}

	// 调用方显式设置的头不被覆盖
	resp, _ = c.Invoke(context.Background(), "svc",
		&Request{Path: "/", Header: http.Header{"Content-Type": {"application/x-kv; v=2"}}}, map[string]string{"a": "1"}, nil)
	if resp.Header.Get("X-Got-Content-Type") != "application/x-kv; v=2" {
		t.Fatal("explicit Content-Type must be kept")
	}
}

func TestInvokeErrors(t *testing.T) {
	ok, bad := echoServer(t, 200), echoServer(t, 400)
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: addrOf(ok)}}})
	if err := c.Register(ServiceConfig{Name: "bad", Instances: []InstanceConfig{{Addr: addrOf(bad)}}}); err != nil {
		t.Fatal(err)
	}

	var ce *CodecError
	if _, err := c.Invoke(context.Background(), "svc", &Request{Path: "/"}, make(chan int), nil); !errors.As(err, &ce) || ce.Op != "marshal" {
		t.Fatalf("want marshal CodecError, got %v", err)
	}
	var n int
	if _, err := c.Invoke(context.Background(), "svc", &Request{Path: "/"}, "not-a-number", &n); !errors.As(err, &ce) || ce.Op != "unmarshal" {
		t.Fatalf("want unmarshal CodecError, got %v", err)
	}
	var se *StatusError
	resp, err := c.Invoke(context.Background(), "bad", &Request{Path: "/"}, map[string]string{"err": "x"}, &n)
	if !errors.As(err, &se) || se.StatusCode != 400 || !bytes.Contains(se.Body, []byte("err")) || resp == nil {
		t.Fatalf("want StatusError with body, got %v", err)
	}
	if _, err := c.Invoke(context.Background(), "nope", &Request{}, nil, nil); !errors.Is(err, ErrServiceNotFound) {
		t.Fatal("unknown service")
	}
}

func TestBuiltinCodecs(t *testing.T) {
	b, _ := FormCodec.Marshal(map[string]string{"q": "a b", "n": "1"})
	var vals url.Values
	if err := FormCodec.Unmarshal(b, &vals); err != nil || vals.Get("q") != "a b" || vals.Get("n") != "1" {
		t.Fatalf("form: %v %v", vals, err)
	}
	var m map[string]string
	FormCodec.Unmarshal([]byte("x=1&y=2"), &m)
	if m["y"] != "2" {
		t.Fatal("form into map")
	}
	if _, err := FormCodec.Marshal(42); err == nil {
		t.Fatal("form should reject unsupported types")
	}

	raw, _ := RawCodec.Marshal("pcm-bytes")
	var s string
	var bs []byte
	RawCodec.Unmarshal(raw, &s)
	RawCodec.Unmarshal(raw, &bs)
	if s != "pcm-bytes" || string(bs) != "pcm-bytes" {
		t.Fatal("raw codec")
	}
	if err := RawCodec.Unmarshal(raw, &m); err == nil {
		t.Fatal("raw should reject unsupported types")
	}

	resp := &Response{Body: []byte(`<user><id>9</id><name>z</name></user>`)}
	var u user
	if err := resp.Decode(XMLCodec, &u); err != nil || u.ID != 9 {
		t.Fatalf("Decode xml: %+v %v", u, err)
	}
}

func TestInvokeStreamNon2xxReturnsStatusError(t *testing.T) {
	srv, _ := sseServer(t, 429, 1, 0)
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: addrOf(srv)}}})
	_, err := c.Invoke(context.Background(), "svc", &Request{Path: "/", Stream: true}, nil, nil)
	var se *StatusError
	if !errors.As(err, &se) || se.StatusCode != 429 || !bytes.Contains(se.Body, []byte("part-0")) {
		t.Fatalf("want 429 StatusError with body, got %v", err)
	}
	if st, _ := c.Stats("svc"); st.Instances[0].Inflight != 0 {
		t.Fatal("stream must be closed")
	}
}
