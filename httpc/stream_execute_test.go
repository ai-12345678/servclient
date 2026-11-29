package httpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// —— 业务侧：请求复用 Encoder，响应实现 OnFrame ——

type chatReq struct {
	Prompt string `json:"prompt"`
}

func (q *chatReq) Encode(r *Request) (err error) {
	r.Method, r.Path = http.MethodPost, "/chat"
	r.Header.Set("Content-Type", "application/json")
	r.Timeout, r.IdleTimeout = -1, time.Second
	r.Body, err = json.Marshal(q)
	return err
}

type delta struct {
	Seq  int    `json:"seq"`
	Text string `json:"text"`
}

// chatResp 收集所有增量；同时实现 OnOpen 校验状态码。
type chatResp struct {
	opened bool
	parts  []delta
}

func (c *chatResp) OnOpen(resp *Response) error {
	c.opened = true
	if resp.StatusCode != http.StatusOK {
		return &StatusError{StatusCode: resp.StatusCode}
	}
	return nil
}

func (c *chatResp) OnFrame(f *Frame) error {
	var d delta
	if err := json.Unmarshal(f.Data, &d); err != nil {
		return err
	}
	c.parts = append(c.parts, d)
	return nil
}

// streamServer 按 format 输出 n 帧：sse / ndjson / raw。
func streamServer(t *testing.T, format string, n int, status int) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fl := w.(http.Flusher)
		switch format {
		case "sse":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		case "ndjson":
			w.Header().Set("Content-Type", "application/x-ndjson")
		default:
			w.Header().Set("Content-Type", "audio/pcm")
		}
		w.WriteHeader(status)
		for i := 0; i < n; i++ {
			switch format {
			case "sse":
				fmt.Fprintf(w, "event: delta\nid: %d\ndata: {\"seq\":%d,\"text\":\"t%d\"}\n\n", i, i, i)
			case "ndjson":
				fmt.Fprintf(w, "{\"seq\":%d,\"text\":\"t%d\"}\n\n", i, i) // 含空行，应被跳过
			default:
				w.Write(bytes.Repeat([]byte{byte(i)}, 100))
			}
			fl.Flush()
			time.Sleep(5 * time.Millisecond)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func streamClient(t *testing.T, srv *httptest.Server) *Client {
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(srv)}},
		Timeout:   TimeoutConfig{Total: 20 * time.Millisecond}, // 远短于流时长，验证 Encode 中的 Timeout=-1 生效
		RateLimit: RateLimitConfig{MaxConcurrency: 5},
	})
	return c
}

func TestExecuteStreamSSE(t *testing.T) {
	c := streamClient(t, streamServer(t, "sse", 5, 200))
	var out chatResp
	resp, err := c.ExecuteStream(context.Background(), "svc", &chatReq{Prompt: "hi"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if !out.opened || len(out.parts) != 5 || out.parts[4].Text != "t4" || resp.StatusCode != 200 {
		t.Fatalf("opened=%v parts=%+v", out.opened, out.parts)
	}
	if st, _ := c.Stats("svc"); st.Inflight != 0 || st.Instances[0].Inflight != 0 {
		t.Fatal("stream must be closed and slots released")
	}
}

func TestExecuteStreamSSEFrameFields(t *testing.T) {
	c := streamClient(t, streamServer(t, "sse", 2, 200))
	var frames []*Frame
	_, err := c.ExecuteStream(context.Background(), "svc", &chatReq{}, FrameFunc(func(f *Frame) error {
		frames = append(frames, f)
		return nil
	}))
	if err != nil || len(frames) != 2 {
		t.Fatalf("frames=%d err=%v", len(frames), err)
	}
	f := frames[1]
	if f.Format != FormatSSE || f.Seq != 1 || f.Event != "delta" || f.ID != "1" {
		t.Fatalf("frame = %+v", f)
	}
}

func TestExecuteStreamNDJSONWithJSONFrames(t *testing.T) {
	c := streamClient(t, streamServer(t, "ndjson", 4, 200))
	var got []delta
	_, err := c.ExecuteStream(context.Background(), "svc", &chatReq{}, JSONFrames(func(d delta) error {
		got = append(got, d)
		return nil
	}))
	if err != nil || len(got) != 4 || got[3].Seq != 3 {
		t.Fatalf("got=%+v err=%v", got, err)
	}
}

func TestExecuteStreamRawWriteFrames(t *testing.T) {
	c := streamClient(t, streamServer(t, "raw", 5, 200))
	var buf bytes.Buffer
	_, err := c.ExecuteStream(context.Background(), "svc", &chatReq{}, WriteFrames(&buf))
	if err != nil || buf.Len() != 500 || buf.Bytes()[499] != 4 {
		t.Fatalf("len=%d err=%v", buf.Len(), err)
	}
}

// 指定格式覆盖自动识别
type forceLines struct{ n int }

func (f *forceLines) StreamFormat() StreamFormat { return FormatLines }
func (f *forceLines) OnFrame(fr *Frame) error {
	if fr.Format != FormatLines {
		return fmt.Errorf("format=%s", fr.Format)
	}
	f.n++
	return nil
}

func TestExecuteStreamFormatOverride(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprint(w, "a\r\nb\nc")
	}))
	t.Cleanup(srv.Close)
	c := streamClient(t, srv)
	out := &forceLines{}
	if _, err := c.ExecuteStream(context.Background(), "svc", &chatReq{}, out); err != nil || out.n != 3 {
		t.Fatalf("n=%d err=%v", out.n, err)
	}
}

func TestExecuteStreamEarlyStopAndHandlerError(t *testing.T) {
	c := streamClient(t, streamServer(t, "sse", 100, 200))
	n := 0
	start := time.Now()
	_, err := c.ExecuteStream(context.Background(), "svc", &chatReq{}, FrameFunc(func(f *Frame) error {
		if n++; n == 3 {
			return ErrStopStream
		}
		return nil
	}))
	if err != nil || n != 3 || time.Since(start) > 300*time.Millisecond {
		t.Fatalf("early stop: n=%d err=%v", n, err)
	}
	if st, _ := c.Stats("svc"); st.Inflight != 0 {
		t.Fatal("early stop must release slots")
	}

	boom := errors.New("boom")
	_, err = c.ExecuteStream(context.Background(), "svc", &chatReq{}, FrameFunc(func(f *Frame) error { return boom }))
	if !errors.Is(err, boom) {
		t.Fatalf("handler error should propagate, got %v", err)
	}
}

func TestExecuteStreamStatusHandling(t *testing.T) {
	c := streamClient(t, streamServer(t, "sse", 1, 429))
	// 未实现 OnOpen：默认返回 StatusError，带响应体
	_, err := c.ExecuteStream(context.Background(), "svc", &chatReq{}, FrameFunc(func(*Frame) error { return nil }))
	var se *StatusError
	if !errors.As(err, &se) || se.StatusCode != 429 || len(se.Body) == 0 {
		t.Fatalf("want StatusError 429 with body, got %v", err)
	}
	// 实现了 OnOpen：由业务决定
	var out chatResp
	_, err = c.ExecuteStream(context.Background(), "svc", &chatReq{}, &out)
	if !errors.As(err, &se) || !out.opened || len(out.parts) != 0 {
		t.Fatalf("OnOpen should reject: %v", err)
	}
}

func TestExecuteStreamIdleTimeoutAndGovernanceError(t *testing.T) {
	srv, _ := sseServer(t, 200, -1, 0) // 推 1 帧后卡住
	c := streamClient(t, srv)
	n := 0
	_, err := c.ExecuteStream(context.Background(), "svc", encodeFunc(func(r *Request) error {
		r.Path, r.Timeout, r.IdleTimeout = "/", -1, 80*time.Millisecond
		return nil
	}), FrameFunc(func(*Frame) error { n++; return nil }))
	if n != 1 || !errors.Is(err, ErrStreamIdleTimeout) {
		t.Fatalf("n=%d err=%v", n, err)
	}

	c.SetDegrade("svc", true) // 无兜底的手动降级 → 治理错误，不回调
	called := false
	_, err = c.ExecuteStream(context.Background(), "svc", &chatReq{}, FrameFunc(func(*Frame) error { called = true; return nil }))
	if !errors.Is(err, ErrManualDegrade) || called {
		t.Fatalf("governance error must not call decoder: %v", err)
	}
}

func TestExecuteStreamDegradedBody(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(a),
		Degrade: &DegradeConfig{Static: &Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": {"application/x-ndjson"}},
			Body:       []byte("{\"seq\":0,\"text\":\"fallback\"}\n"),
		}},
	})
	c.SetDegrade("svc", true)
	var got []delta
	resp, err := c.ExecuteStream(context.Background(), "svc", &chatReq{}, JSONFrames(func(d delta) error {
		got = append(got, d)
		return nil
	}))
	if err != nil || !resp.Degraded || len(got) != 1 || got[0].Text != "fallback" {
		t.Fatalf("got=%+v err=%v", got, err)
	}
}

type encodeFunc func(r *Request) error

func (f encodeFunc) Encode(r *Request) error { return f(r) }
