package httpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// sseServer 每隔 interval 推送一个事件，共 n 个；n<0 表示推送 1 个后挂起（模拟卡住）。
func sseServer(t *testing.T, status int, n int, interval time.Duration) (*httptest.Server, *atomic.Int64) {
	hits := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(status)
		f := w.(http.Flusher)
		count := n
		if n < 0 {
			count = 1
		}
		for i := 0; i < count; i++ {
			fmt.Fprintf(w, "id: %d\nevent: chunk\ndata: part-%d\n\n", i, i)
			f.Flush()
			select {
			case <-time.After(interval):
			case <-r.Context().Done():
				return
			}
		}
		if n < 0 {
			<-r.Context().Done()
		}
	}))
	t.Cleanup(srv.Close)
	return srv, hits
}

func addrOf(srv *httptest.Server) string { return strings.TrimPrefix(srv.URL, "http://") }

func readAllEvents(t *testing.T, r io.Reader) ([]*SSEEvent, error) {
	t.Helper()
	sr := NewSSEReader(r)
	var evs []*SSEEvent
	for {
		ev, err := sr.Next()
		if err == io.EOF {
			return evs, nil
		}
		if err != nil {
			return evs, err
		}
		evs = append(evs, ev)
	}
}

func TestPerRequestTimeoutOverride(t *testing.T) {
	a := newBackend(t, "A")
	a.delay.Store(int64(200 * time.Millisecond))
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(a),
		Timeout:   TimeoutConfig{Total: 50 * time.Millisecond},
		Retry:     RetryConfig{MaxAttempts: 1},
	})
	ctx := context.Background()
	if _, err := c.Get(ctx, "svc", "/"); !IsTimeout(err) {
		t.Fatalf("service default should time out, got %v", err)
	}
	// 单次请求放宽总超时（如 TTS），单次超时自动跟随。
	if _, err := c.Do(ctx, "svc", &Request{Path: "/", Timeout: time.Second}); err != nil {
		t.Fatalf("per-request timeout should succeed: %v", err)
	}
	// 不限制总超时。
	if _, err := c.Do(ctx, "svc", &Request{Path: "/", Timeout: -1}); err != nil {
		t.Fatalf("unlimited timeout should succeed: %v", err)
	}
	// 单独指定单次超时。
	_, err := c.Do(ctx, "svc", &Request{Path: "/", Timeout: time.Second, AttemptTimeout: 50 * time.Millisecond})
	if !IsTimeout(err) {
		t.Fatalf("attempt timeout should apply, got %v", err)
	}
}

func TestTimeoutResolution(t *testing.T) {
	s := &service{cfg: ServiceConfig{Timeout: TimeoutConfig{Total: 3 * time.Second, Attempt: 300 * time.Millisecond}}}
	for _, tc := range []struct {
		name          string
		req           Request
		total, attemp time.Duration
	}{
		{"default", Request{}, 3 * time.Second, 300 * time.Millisecond},
		{"override total", Request{Timeout: time.Minute}, time.Minute, time.Minute},
		{"override both", Request{Timeout: time.Minute, AttemptTimeout: 10 * time.Second}, time.Minute, 10 * time.Second},
		{"unlimited", Request{Timeout: -1}, 0, 0},
		{"unlimited total, attempt set", Request{Timeout: -1, AttemptTimeout: time.Second}, 0, time.Second},
		{"attempt clamped", Request{AttemptTimeout: time.Hour}, 3 * time.Second, 3 * time.Second},
		{"stream keeps header timeout", Request{Stream: true, Timeout: -1}, 0, 300 * time.Millisecond},
	} {
		got := s.timeouts(&tc.req)
		if got.total != tc.total || got.attempt != tc.attemp {
			t.Errorf("%s: got %+v, want total=%v attempt=%v", tc.name, got, tc.total, tc.attemp)
		}
	}
}

func TestStreamSSE(t *testing.T) {
	srv, _ := sseServer(t, 200, 5, 30*time.Millisecond)
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(srv)}},
		Timeout:   TimeoutConfig{Total: 50 * time.Millisecond}, // 远小于整个流的时长
		RateLimit: RateLimitConfig{MaxConcurrency: 10, InstanceMaxConcurrency: 10},
	})
	resp, err := c.Do(context.Background(), "svc", &Request{
		Path: "/sse", Stream: true, Timeout: -1, IdleTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Close()
	if resp.Body != nil || resp.Stream == nil {
		t.Fatal("stream response should expose Stream, not Body")
	}
	st, _ := c.Stats("svc")
	if st.Inflight != 1 || st.Instances[0].Inflight != 1 {
		t.Fatalf("open stream should hold concurrency slots: %d/%d", st.Inflight, st.Instances[0].Inflight)
	}
	evs, err := readAllEvents(t, resp.Stream)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 5 || string(evs[4].Data) != "part-4" || evs[4].ID != "4" || evs[4].Event != "chunk" {
		t.Fatalf("events = %d, last=%+v", len(evs), evs[len(evs)-1])
	}
	st, _ = c.Stats("svc")
	if st.Inflight != 0 || st.Instances[0].Inflight != 0 {
		t.Fatal("slots must be released at EOF")
	}
}

func TestStreamCloseEarlyReleasesSlots(t *testing.T) {
	srv, _ := sseServer(t, 200, 100, 20*time.Millisecond)
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(srv)}},
		RateLimit: RateLimitConfig{MaxConcurrency: 1},
	})
	resp, err := c.Do(context.Background(), "svc", &Request{Path: "/", Stream: true, Timeout: -1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Do(context.Background(), "svc", &Request{Path: "/", Stream: true}); !errors.Is(err, ErrConcurrencyLimited) {
		t.Fatalf("open stream should occupy the only slot, got %v", err)
	}
	resp.Close()
	resp.Close() // 幂等
	resp2, err := c.Do(context.Background(), "svc", &Request{Path: "/", Stream: true, Timeout: -1})
	if err != nil {
		t.Fatalf("slot should be free after Close: %v", err)
	}
	resp2.Close()
}

func TestStreamIdleTimeout(t *testing.T) {
	srv, _ := sseServer(t, 200, -1, 0) // 推 1 个事件后卡住
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: addrOf(srv)}}})
	resp, err := c.Do(context.Background(), "svc", &Request{
		Path: "/", Stream: true, Timeout: -1, IdleTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	evs, err := readAllEvents(t, resp.Stream)
	if len(evs) != 1 || !errors.Is(err, ErrStreamIdleTimeout) || !IsTimeout(err) {
		t.Fatalf("want 1 event then idle timeout, got %d events, err=%v", len(evs), err)
	}
	if el := time.Since(start); el > 500*time.Millisecond {
		t.Fatalf("idle timeout too slow: %v", el)
	}
	if st, _ := c.Stats("svc"); st.Instances[0].Inflight != 0 {
		t.Fatal("idle timeout must release slots")
	}
}

func TestStreamTotalTimeoutCoversWholeStream(t *testing.T) {
	srv, _ := sseServer(t, 200, 100, 20*time.Millisecond)
	c, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: addrOf(srv)}}})
	resp, err := c.Do(context.Background(), "svc", &Request{Path: "/", Stream: true, Timeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(resp.Stream)
	if !IsTimeout(err) {
		t.Fatalf("total timeout should cut the stream, got %v", err)
	}
}

func TestStreamHeaderTimeoutAndRetry(t *testing.T) {
	slow := newBackend(t, "SLOW")
	slow.delay.Store(int64(time.Second)) // 1s 后才返回响应头
	fast, _ := sseServer(t, 200, 2, time.Millisecond)
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: slow.addr()}, {Addr: addrOf(fast)}},
		Balancer:  NewRoundRobin(),
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
	})
	start := time.Now()
	resp, err := c.Do(context.Background(), "svc", &Request{
		Path: "/", Stream: true, Timeout: -1, AttemptTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("header timeout on slow instance should retry to fast one: %v", err)
	}
	defer resp.Close()
	if resp.Instance != addrOf(fast) || resp.Attempts != 2 || time.Since(start) > 500*time.Millisecond {
		t.Fatalf("unexpected: instance=%s attempts=%d", resp.Instance, resp.Attempts)
	}
	st, _ := c.Stats("svc")
	if st.Instances[0].Failures != 1 || st.Instances[0].Inflight != 0 {
		t.Fatalf("header timeout should count as failure and release slot: %+v", st.Instances[0])
	}

	// 不重试时直接返回 ErrHeaderTimeout。
	c2, _ := newTestClient(t, ServiceConfig{Instances: []InstanceConfig{{Addr: slow.addr()}}, Retry: RetryConfig{MaxAttempts: 1}})
	_, err = c2.Do(context.Background(), "svc", &Request{Path: "/", Stream: true, AttemptTimeout: 50 * time.Millisecond})
	if !errors.Is(err, ErrHeaderTimeout) || !IsTimeout(err) {
		t.Fatalf("want ErrHeaderTimeout, got %v", err)
	}
}

func TestStreamRetryOnRetryableStatus(t *testing.T) {
	bad, badHits := sseServer(t, 503, 1, time.Millisecond)
	good, _ := sseServer(t, 200, 3, time.Millisecond)
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(bad)}, {Addr: addrOf(good)}},
		Balancer:  NewRoundRobin(),
		Retry:     RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
	})
	resp, err := c.Do(context.Background(), "svc", &Request{Path: "/", Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	evs, _ := readAllEvents(t, resp.Stream)
	if resp.StatusCode != 200 || len(evs) != 3 || badHits.Load() != 1 {
		t.Fatalf("status=%d events=%d badHits=%d", resp.StatusCode, len(evs), badHits.Load())
	}
	if st, _ := c.Stats("svc"); st.Instances[0].Inflight != 0 {
		t.Fatal("abandoned 503 stream must be released")
	}
}

func TestStreamingUploadBodyReader(t *testing.T) {
	var gotBytes, hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		n, _ := io.Copy(io.Discard, r.Body)
		gotBytes.Store(n)
		fmt.Fprintf(w, `{"text":"recognized %d bytes"}`, n)
	}))
	t.Cleanup(srv.Close)
	c, _ := newTestClient(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: addrOf(srv)}},
		Retry:     RetryConfig{MaxAttempts: 3},
	})

	pr, pw := io.Pipe()
	go func() { // 模拟边录边传：分 10 帧写入
		for i := 0; i < 10; i++ {
			pw.Write(make([]byte, 320))
			time.Sleep(5 * time.Millisecond)
		}
		pw.Close()
	}()
	var out struct{ Text string }
	_, err := c.Invoke(context.Background(), "svc", &Request{
		Method: http.MethodPost, Path: "/asr", BodyReader: pr, Timeout: 5 * time.Second,
		Header: http.Header{"Content-Type": {"audio/pcm"}},
	}, nil, &out)
	if err != nil {
		t.Fatal(err)
	}
	if gotBytes.Load() != 3200 || out.Text != "recognized 3200 bytes" {
		t.Fatalf("got %d bytes, out=%+v", gotBytes.Load(), out)
	}
	if (&Request{BodyReader: pr, Method: http.MethodPut}).retryable(true) {
		t.Fatal("BodyReader requests must never be retried")
	}
}

func TestStreamDegradedFallsBackToBody(t *testing.T) {
	a := newBackend(t, "A")
	c, _ := newTestClient(t, ServiceConfig{
		Instances: instances(a),
		Degrade:   &DegradeConfig{Static: &Response{StatusCode: 200, Body: []byte("silence")}},
	})
	c.SetDegrade("svc", true)
	resp, err := c.Do(context.Background(), "svc", &Request{Path: "/tts", Stream: true})
	if err != nil || !resp.Degraded {
		t.Fatalf("resp=%+v err=%v", resp, err)
	}
	b, _ := io.ReadAll(resp.Reader()) // 统一用 Reader() 读取
	if string(b) != "silence" {
		t.Fatalf("got %q", b)
	}
	resp.Close()
}

func TestSSEReaderParsing(t *testing.T) {
	in := ": heartbeat\r\n" +
		"retry: 1500\r\n" +
		"id: 7\r\n" +
		"event: delta\r\n" +
		"data: line1\r\n" +
		"data:line2\r\n" +
		"\r\n" +
		"data: {\"a\":1}\n\n" +
		"event: ignored-no-data\n\n" +
		"data: cr-only\r\r" +
		"data: unterminated"
	r := NewSSEReader(strings.NewReader(in))
	ev, err := r.Next()
	if err != nil || ev.ID != "7" || ev.Event != "delta" || string(ev.Data) != "line1\nline2" || ev.Retry != 1500*time.Millisecond {
		t.Fatalf("ev1 = %+v, %v", ev, err)
	}
	ev, _ = r.Next()
	if string(ev.Data) != `{"a":1}` || ev.ID != "7" || ev.Event != "" {
		t.Fatalf("ev2 = %+v (id should persist, event should reset)", ev)
	}
	ev, _ = r.Next()
	if string(ev.Data) != "cr-only" {
		t.Fatalf("ev3 = %+v", ev)
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("unterminated trailing event must be dropped, got %v", err)
	}
}
