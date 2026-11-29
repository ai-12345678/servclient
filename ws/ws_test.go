package ws

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ai-12345678/servclient/govern"
)

// ---------------------------------------------------------------------------
// 可控的 WebSocket 测试下游
// ---------------------------------------------------------------------------

type behavior func(ctx context.Context, c *websocket.Conn, r *http.Request, s *wsServer)

type wsServer struct {
	name         string
	srv          *httptest.Server
	handshakes   atomic.Int64
	sessions     atomic.Int64
	rejectStatus atomic.Int64 // 非 0：握手直接返回该 HTTP 状态码
	acceptDelay  atomic.Int64 // 握手前的延迟（ns）
	mu           sync.Mutex
	beh          behavior
}

func newWSServer(t *testing.T, name string, b behavior) *wsServer {
	s := &wsServer{name: name, beh: b}
	if s.beh == nil {
		s.beh = echo(0)
	}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.handshakes.Add(1)
		if d := time.Duration(s.acceptDelay.Load()); d > 0 {
			time.Sleep(d)
		}
		if code := s.rejectStatus.Load(); code != 0 {
			http.Error(w, "rejected", int(code))
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		s.sessions.Add(1)
		s.mu.Lock()
		b := s.beh
		s.mu.Unlock()
		b(r.Context(), c, r, s)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *wsServer) addr() string { return strings.TrimPrefix(s.srv.URL, "http://") }
func (s *wsServer) set(b behavior) {
	s.mu.Lock()
	s.beh = b
	s.mu.Unlock()
}

// echo 回显 "name:msg"；dropAfter>0 时收到第 dropAfter 条消息后直接断开（异常关闭）。
func echo(dropAfter int) behavior {
	return func(ctx context.Context, c *websocket.Conn, r *http.Request, s *wsServer) {
		defer c.CloseNow()
		for n := 1; ; n++ {
			typ, msg, err := c.Read(ctx)
			if err != nil {
				return
			}
			if dropAfter > 0 && n >= dropAfter {
				return // CloseNow：客户端看到网络错误（无关闭帧）
			}
			if err := c.Write(ctx, typ, []byte(s.name+":"+string(msg))); err != nil {
				return
			}
		}
	}
}

// closeAfterFirst 收到第一条消息后以指定关闭码关闭。
func closeAfterFirst(code websocket.StatusCode) behavior {
	return func(ctx context.Context, c *websocket.Conn, r *http.Request, s *wsServer) {
		if _, _, err := c.Read(ctx); err != nil {
			return
		}
		c.Close(code, "bye")
	}
}

// silent 一直读但从不回复（会回应 ping）。
func silent(ctx context.Context, c *websocket.Conn, r *http.Request, s *wsServer) {
	defer c.CloseNow()
	for {
		if _, _, err := c.Read(ctx); err != nil {
			return
		}
	}
}

// deaf 既不读也不写（不会回应 ping），用于心跳超时。
func deaf(ctx context.Context, c *websocket.Conn, r *http.Request, s *wsServer) {
	<-ctx.Done()
	c.CloseNow()
}

// ---------------------------------------------------------------------------

type fixture struct {
	gc     *govern.Governor
	wc     *Client
	events *eventLog
}

type eventLog struct {
	mu sync.Mutex
	ev []Event
}

func (l *eventLog) add(e Event) { l.mu.Lock(); l.ev = append(l.ev, e); l.mu.Unlock() }
func (l *eventLog) has(t EventType) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.ev {
		if e.Type == t {
			return true
		}
	}
	return false
}

func setup(t *testing.T, svc govern.ServiceConfig, cfg Config) *fixture {
	t.Helper()
	f := &fixture{gc: govern.New(govern.Options{}), events: &eventLog{}}
	if svc.Name == "" {
		svc.Name = "asr"
	}
	if svc.Balancer == nil {
		svc.Balancer = govern.NewRoundRobin()
	}
	if svc.Protection.Warmup == 0 {
		svc.Protection.Warmup = -1
	}
	if _, err := f.gc.Register(svc); err != nil {
		t.Fatal(err)
	}
	f.wc = New(f.gc, Options{OnEvent: f.events.add})
	if cfg.Service == "" {
		cfg.Service = svc.Name
	}
	if cfg.Path == "" {
		cfg.Path = "/v1/stream"
	}
	if err := f.wc.Register(cfg); err != nil {
		t.Fatal(err)
	}
	return f
}

func insts(ss ...*wsServer) []govern.InstanceConfig {
	out := make([]govern.InstanceConfig, len(ss))
	for i, s := range ss {
		out[i] = govern.InstanceConfig{Addr: s.addr()}
	}
	return out
}

func deadAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := l.Addr().String()
	l.Close()
	return a
}

func (f *fixture) inst(t *testing.T, svc, addr string) govern.InstanceStats {
	t.Helper()
	st, err := f.gc.Stats(svc)
	if err != nil {
		t.Fatal(err)
	}
	for _, is := range st.Instances {
		if is.Addr == addr {
			return is
		}
	}
	t.Fatalf("instance %s not found", addr)
	return govern.InstanceStats{}
}

func roundTrip(t *testing.T, c *Conn, msg string) string {
	t.Helper()
	ctx := context.Background()
	if err := c.Write(ctx, MessageText, []byte(msg)); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, b, err := c.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(b)
}

var ctx = context.Background()

// ---------------------------------------------------------------------------
// 基础：读写、统计、资源归还
// ---------------------------------------------------------------------------

func TestDialEchoCloseAndStats(t *testing.T) {
	a := newWSServer(t, "A", nil)
	f := setup(t, govern.ServiceConfig{Instances: insts(a)}, Config{})
	c, err := f.wc.Dial(ctx, "asr", nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if got := roundTrip(t, c, fmt.Sprint("m", i)); got != fmt.Sprint("A:m", i) {
			t.Fatalf("got %q", got)
		}
	}
	if f.inst(t, "asr", a.addr()).Inflight != 1 {
		t.Fatal("open session should hold the instance slot")
	}
	if err := c.Close(websocket.StatusNormalClosure, "done"); err != nil {
		t.Fatal(err)
	}
	c.Close(websocket.StatusNormalClosure, "again") // 幂等
	if _, _, err := c.Read(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("read after close: %v", err)
	}
	st, _ := f.wc.Stats("asr")
	if st.Sessions != 1 || st.Active != 0 || st.MessagesOut != 3 || st.MessagesIn != 3 || st.CloseCodes[1000] != 1 || st.AvgDialMs <= 0 {
		t.Fatalf("stats: %+v", st)
	}
	gs, _ := f.gc.Stats("asr")
	if gs.Successes != 1 || gs.Instances[0].Inflight != 0 {
		t.Fatalf("lease accounting: successes=%d inflight=%d", gs.Successes, gs.Instances[0].Inflight)
	}
}

func TestReadJSONWriteJSONAndBeforeDial(t *testing.T) {
	a := newWSServer(t, "A", func(ctx context.Context, c *websocket.Conn, r *http.Request, s *wsServer) {
		defer c.CloseNow()
		c.Write(ctx, websocket.MessageText, []byte(fmt.Sprintf(`{"sign":%q,"tenant":%q,"path":%q}`,
			r.Header.Get("X-Sign"), r.Header.Get("X-Tenant"), r.URL.RequestURI())))
		silent(ctx, c, r, s)
	})
	var attempts []DialAttempt
	f := setup(t, govern.ServiceConfig{Instances: insts(a)}, Config{
		Header: http.Header{"X-Tenant": {"t1"}},
		BeforeDial: func(_ context.Context, at DialAttempt, h http.Header) error {
			attempts = append(attempts, at)
			h.Set("X-Sign", fmt.Sprintf("sig-%d", at.Attempt))
			return nil
		},
	})
	c, err := f.wc.Dial(ctx, "asr", &DialRequest{Path: "/v1/asr?lang=zh"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(websocket.StatusNormalClosure, "")
	var got struct{ Sign, Tenant, Path string }
	if err := c.ReadJSON(ctx, &got); err != nil {
		t.Fatal(err)
	}
	if got.Sign != "sig-1" || got.Tenant != "t1" || got.Path != "/v1/asr?lang=zh" || len(attempts) != 1 || attempts[0].Instance != a.addr() {
		t.Fatalf("got=%+v attempts=%+v", got, attempts)
	}
	if err := c.WriteJSON(ctx, map[string]string{"type": "start"}); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// 建连：重试、超时、负载均衡
// ---------------------------------------------------------------------------

func TestDialRetryOnHandshakeStatus(t *testing.T) {
	bad, good := newWSServer(t, "BAD", nil), newWSServer(t, "GOOD", nil)
	bad.rejectStatus.Store(503)
	f := setup(t, govern.ServiceConfig{Instances: insts(bad, good), RetryBudget: govern.RetryBudgetConfig{Ratio: -1}}, Config{})
	c, err := f.wc.Dial(ctx, "asr", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(websocket.StatusNormalClosure, "")
	if c.Instance() != good.addr() || roundTrip(t, c, "x") != "GOOD:x" {
		t.Fatal("should retry to the good instance")
	}
	st, _ := f.wc.Stats("asr")
	if st.DialRetries != 1 || st.DialAttempts != 2 || !f.events.has(EventDialRetry) {
		t.Fatalf("stats: %+v", st)
	}
}

func TestDialNoRetryOn4xx(t *testing.T) {
	a, b := newWSServer(t, "A", nil), newWSServer(t, "B", nil)
	a.rejectStatus.Store(401)
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b)}, Config{})
	_, err := f.wc.Dial(ctx, "asr", nil)
	var de *DialError
	if !errors.As(err, &de) || de.StatusCode != 401 || b.handshakes.Load() != 0 {
		t.Fatalf("401 must not be retried: %v", err)
	}
	if f.inst(t, "asr", a.addr()).Failures != 0 {
		t.Fatal("4xx handshake must not count as instance failure")
	}
	if !f.events.has(EventDialFailed) {
		t.Fatal("missing dial_failed event")
	}
}

func TestDialRetryOnConnectionRefusedAndTimeout(t *testing.T) {
	slow, good := newWSServer(t, "SLOW", nil), newWSServer(t, "GOOD", nil)
	slow.acceptDelay.Store(int64(500 * time.Millisecond))
	f := setup(t, govern.ServiceConfig{
		Instances:   append([]govern.InstanceConfig{{Addr: deadAddr(t)}}, insts(slow, good)...),
		RetryBudget: govern.RetryBudgetConfig{Ratio: -1},
	}, Config{Dial: DialConfig{HandshakeTimeout: 80 * time.Millisecond, MaxAttempts: 3, Backoff: time.Millisecond}})
	start := time.Now()
	c, err := f.wc.Dial(ctx, "asr", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(websocket.StatusNormalClosure, "")
	if c.Instance() != good.addr() || time.Since(start) > 400*time.Millisecond {
		t.Fatalf("dead → slow(timeout) → good, took %v", time.Since(start))
	}

	// 单次尝试的握手超时
	f2 := setup(t, govern.ServiceConfig{Name: "slow", Instances: insts(slow)}, Config{Service: "slow", Dial: DialConfig{MaxAttempts: 1}})
	_, err = f2.wc.Dial(ctx, "slow", &DialRequest{HandshakeTimeout: 50 * time.Millisecond})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want handshake timeout, got %v", err)
	}
}

func TestLoadBalancingAcrossInstances(t *testing.T) {
	a, b := newWSServer(t, "A", nil), newWSServer(t, "B", nil)
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b)}, Config{})
	var conns []*Conn
	for i := 0; i < 4; i++ {
		c, err := f.wc.Dial(ctx, "asr", nil)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	// 按客户端实际连接的实例统计（服务端计数在 Accept 之后才递增，与 Dial 返回存在竞态）
	perInst := map[string]int{}
	for _, c := range conns {
		perInst[c.Instance()]++
	}
	if perInst[a.addr()] != 2 || perInst[b.addr()] != 2 {
		t.Fatalf("round robin: %v", perInst)
	}
	for _, c := range conns {
		c.Close(websocket.StatusNormalClosure, "")
	}
}

// ---------------------------------------------------------------------------
// 限流：并发会话数、建连速率、实例上限、自定义规则
// ---------------------------------------------------------------------------

func TestSessionConcurrencyLimit(t *testing.T) {
	a := newWSServer(t, "A", silent)
	f := setup(t, govern.ServiceConfig{Instances: insts(a), RateLimit: govern.RateLimitConfig{MaxConcurrency: 1}}, Config{})
	c1, err := f.wc.Dial(ctx, "asr", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.wc.Dial(ctx, "asr", nil); !errors.Is(err, govern.ErrConcurrencyLimited) {
		t.Fatalf("second concurrent session should be limited: %v", err)
	}
	c1.Close(websocket.StatusNormalClosure, "")
	c3, err := f.wc.Dial(ctx, "asr", nil)
	if err != nil {
		t.Fatalf("slot should be released after Close: %v", err)
	}
	c3.Close(websocket.StatusNormalClosure, "")
	if st, _ := f.wc.Stats("asr"); st.Rejected != 1 {
		t.Fatalf("rejected=%d", st.Rejected)
	}
}

func TestDialRateAndInstanceLimitAndCustom(t *testing.T) {
	a, b := newWSServer(t, "A", silent), newWSServer(t, "B", silent)
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b), RateLimit: govern.RateLimitConfig{QPS: 1, Burst: 1}}, Config{})
	c, _ := f.wc.Dial(ctx, "asr", nil)
	defer c.CloseNow()
	if _, err := f.wc.Dial(ctx, "asr", nil); !errors.Is(err, govern.ErrRateLimited) {
		t.Fatalf("QPS limits dial rate: %v", err)
	}

	f2 := setup(t, govern.ServiceConfig{Name: "inst", Instances: insts(a, b),
		RateLimit: govern.RateLimitConfig{InstanceMaxConcurrency: 1}}, Config{Service: "inst"})
	c1, err1 := f2.wc.Dial(ctx, "inst", nil)
	c2, err2 := f2.wc.Dial(ctx, "inst", nil)
	_, err3 := f2.wc.Dial(ctx, "inst", nil)
	if err1 != nil || err2 != nil || c1.Instance() == c2.Instance() || !errors.Is(err3, govern.ErrInstanceOverloaded) {
		t.Fatalf("instance limit: %v %v %v", err1, err2, err3)
	}
	c1.CloseNow()
	c2.CloseNow()

	f3 := setup(t, govern.ServiceConfig{Name: "tenant", Instances: insts(a),
		RateLimit: govern.RateLimitConfig{Custom: []govern.Limiter{govern.NewKeyedLimiter(1, 1, nil)}}}, Config{Service: "tenant"})
	t1, err := f3.wc.Dial(ctx, "tenant", &DialRequest{LimitKey: "t1"})
	if err != nil {
		t.Fatal(err)
	}
	defer t1.CloseNow()
	if _, err := f3.wc.Dial(ctx, "tenant", &DialRequest{LimitKey: "t1"}); !govern.IsLimited(err) {
		t.Fatalf("per-tenant limit: %v", err)
	}
	t2, err := f3.wc.Dial(ctx, "tenant", &DialRequest{LimitKey: "t2"})
	if err != nil {
		t.Fatalf("other tenant: %v", err)
	}
	t2.CloseNow()
}

// ---------------------------------------------------------------------------
// 熔断 / 人工摘除
// ---------------------------------------------------------------------------

func TestBreakerFromHandshakeAndAbnormalClose(t *testing.T) {
	bad, good := newWSServer(t, "BAD", nil), newWSServer(t, "GOOD", nil)
	bad.rejectStatus.Store(502)
	f := setup(t, govern.ServiceConfig{
		Instances:       insts(bad, good),
		RetryBudget:     govern.RetryBudgetConfig{Ratio: -1},
		InstanceBreaker: govern.InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: time.Minute},
		Protection:      govern.ProtectionConfig{PanicThreshold: -1},
	}, Config{})
	for i := 0; i < 6; i++ {
		c, err := f.wc.Dial(ctx, "asr", nil)
		if err != nil {
			t.Fatal(err)
		}
		c.CloseNow()
	}
	if f.inst(t, "asr", bad.addr()).State != govern.StateIsolated || bad.handshakes.Load() != 2 {
		t.Fatalf("handshake 502 ×2 should isolate: state=%s handshakes=%d", f.inst(t, "asr", bad.addr()).State, bad.handshakes.Load())
	}

	// 会话异常断开（对端无关闭帧直接断开）也计入熔断
	flaky, ok := newWSServer(t, "FLAKY", echo(1)), newWSServer(t, "OK", nil)
	f2 := setup(t, govern.ServiceConfig{
		Name: "abn", Instances: insts(flaky, ok),
		InstanceBreaker: govern.InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: time.Minute},
		Protection:      govern.ProtectionConfig{PanicThreshold: -1},
	}, Config{Service: "abn"})
	for i := 0; i < 6; i++ {
		c, err := f2.wc.Dial(ctx, "abn", nil)
		if err != nil {
			t.Fatal(err)
		}
		c.Write(ctx, MessageText, []byte("hi"))
		c.Read(ctx)
		c.CloseNow()
	}
	st, _ := f2.wc.Stats("abn")
	if f2.inst(t, "abn", flaky.addr()).State != govern.StateIsolated || st.AbnormalCloses != 2 || !f2.events.has(EventAbnormalClose) {
		t.Fatalf("abnormal closes should isolate: state=%s abnormal=%d", f2.inst(t, "abn", flaky.addr()).State, st.AbnormalCloses)
	}
	if gs, _ := f2.gc.Stats("abn"); gs.Failures != 2 {
		t.Fatalf("abnormal sessions count as service failures: %d", gs.Failures)
	}
}

func TestServiceBreakerRejectsDial(t *testing.T) {
	a := newWSServer(t, "A", nil)
	a.rejectStatus.Store(503)
	f := setup(t, govern.ServiceConfig{
		Instances:       insts(a),
		InstanceBreaker: govern.InstanceBreakerConfig{Disabled: true},
		ServiceBreaker:  &govern.ServiceBreakerConfig{MinRequests: 3, OpenDuration: time.Minute},
	}, Config{Dial: DialConfig{MaxAttempts: 1}})
	for i := 0; i < 3; i++ {
		f.wc.Dial(ctx, "asr", nil)
	}
	h := a.handshakes.Load()
	if _, err := f.wc.Dial(ctx, "asr", nil); !errors.Is(err, govern.ErrServiceBreakerOpen) || a.handshakes.Load() != h {
		t.Fatalf("open service breaker should fail fast without handshake: %v", err)
	}
}

func TestManualDisableAffectsNewSessionsOnly(t *testing.T) {
	a, b := newWSServer(t, "A", nil), newWSServer(t, "B", nil)
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b)}, Config{})
	existing, _ := f.wc.Dial(ctx, "asr", nil) // RR → A
	if err := f.gc.DisableInstance("asr", a.addr(), govern.DisableOptions{Reason: "upgrade"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		c, err := f.wc.Dial(ctx, "asr", nil)
		if err != nil || c.Instance() != b.addr() {
			t.Fatalf("new sessions should avoid disabled instance: %v", err)
		}
		c.CloseNow()
	}
	if roundTrip(t, existing, "still") != "A:still" {
		t.Fatal("existing session on disabled instance keeps working")
	}
	existing.Close(websocket.StatusNormalClosure, "")
}

// ---------------------------------------------------------------------------
// 降级
// ---------------------------------------------------------------------------

func TestFallbackToBackupService(t *testing.T) {
	primary, backup := newWSServer(t, "PRIMARY", nil), newWSServer(t, "BACKUP", nil)
	primary.rejectStatus.Store(503)
	gc := govern.New(govern.Options{})
	gc.Register(govern.ServiceConfig{Name: "asr", Instances: insts(primary)})
	gc.Register(govern.ServiceConfig{Name: "asr-backup", Instances: insts(backup)})
	events := &eventLog{}
	wc := New(gc, Options{OnEvent: events.add})
	wc.Register(Config{Service: "asr-backup"})
	wc.Register(Config{Service: "asr", Dial: DialConfig{MaxAttempts: 1},
		Fallback: func(ctx context.Context, req *DialRequest, cause error) (*Conn, error) {
			return wc.Dial(ctx, "asr-backup", req)
		}})

	c, err := wc.Dial(ctx, "asr", nil)
	if err != nil {
		t.Fatal(err)
	}
	var de *DialError
	if !c.Degraded() || !errors.As(c.DegradeCause(), &de) || c.Service() != "asr-backup" || roundTrip(t, c, "x") != "BACKUP:x" {
		t.Fatalf("degraded=%v cause=%v service=%s", c.Degraded(), c.DegradeCause(), c.Service())
	}
	c.CloseNow()
	if st, _ := wc.Stats("asr"); st.Degraded != 1 || !events.has(EventDegraded) {
		t.Fatal("degrade stats / event")
	}

	// degrade 开关关闭：不降级；手动降级始终降级
	gc.SetFeature("asr", govern.FeatureDegrade, false)
	if _, err := wc.Dial(ctx, "asr", nil); err == nil {
		t.Fatal("degrade off: want original error")
	}
	primary.rejectStatus.Store(0)
	gc.SetDegrade("asr", true)
	c, err = wc.Dial(ctx, "asr", nil)
	if err != nil || !c.Degraded() || !errors.Is(c.DegradeCause(), govern.ErrManualDegrade) || primary.sessions.Load() != 0 {
		t.Fatalf("manual degrade should bypass primary: %v", err)
	}
	c.CloseNow()
}

// ---------------------------------------------------------------------------
// 会话：超时、心跳、最长时长、消息大小
// ---------------------------------------------------------------------------

func TestFirstMessageAndIdleTimeout(t *testing.T) {
	a := newWSServer(t, "A", silent)
	f := setup(t, govern.ServiceConfig{Instances: insts(a)}, Config{})
	c, _ := f.wc.Dial(ctx, "asr", &DialRequest{FirstMessageTimeout: 80 * time.Millisecond})
	start := time.Now()
	_, _, err := c.Read(ctx)
	if !errors.Is(err, ErrFirstMessageTimeout) || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 400*time.Millisecond {
		t.Fatalf("want first message timeout, got %v after %v", err, time.Since(start))
	}
	if f.inst(t, "asr", a.addr()).Inflight != 0 {
		t.Fatal("timed-out session must release resources")
	}

	b := newWSServer(t, "B", func(ctx context.Context, c *websocket.Conn, r *http.Request, s *wsServer) {
		c.Write(ctx, websocket.MessageText, []byte("hello"))
		silent(ctx, c, r, s)
	})
	f2 := setup(t, govern.ServiceConfig{Name: "idle", Instances: insts(b)}, Config{Service: "idle", Read: ReadConfig{IdleTimeout: 80 * time.Millisecond}})
	c2, _ := f2.wc.Dial(ctx, "idle", nil)
	if _, m, err := c2.Read(ctx); err != nil || string(m) != "hello" {
		t.Fatal(err)
	}
	if _, _, err := c2.Read(ctx); !errors.Is(err, ErrIdleTimeout) {
		t.Fatalf("want idle timeout, got %v", err)
	}
	if st, _ := f2.wc.Stats("idle"); st.AbnormalCloses != 1 || st.AvgFirstMsgMs <= 0 {
		t.Fatalf("idle timeout counts as abnormal: %+v", st)
	}
}

func TestKeepAlivePingTimeout(t *testing.T) {
	a := newWSServer(t, "A", deaf)
	f := setup(t, govern.ServiceConfig{Instances: insts(a)},
		Config{KeepAlive: KeepAliveConfig{Interval: 50 * time.Millisecond, Timeout: 50 * time.Millisecond}})
	c, _ := f.wc.Dial(ctx, "asr", nil)
	_, _, err := c.Read(ctx) // Read 持续进行，pong 迟迟不来
	if !errors.Is(err, ErrPingTimeout) {
		t.Fatalf("want ping timeout, got %v", err)
	}
	if st, _ := f.wc.Stats("asr"); st.PingTimeouts != 1 || st.AbnormalCloses != 1 {
		t.Fatalf("stats: %+v", st)
	}

	// 正常对端会回应 ping，会话保持
	b := newWSServer(t, "B", silent)
	f2 := setup(t, govern.ServiceConfig{Name: "ok", Instances: insts(b)},
		Config{Service: "ok", KeepAlive: KeepAliveConfig{Interval: 20 * time.Millisecond, Timeout: 100 * time.Millisecond}})
	c2, _ := f2.wc.Dial(ctx, "ok", &DialRequest{IdleTimeout: 200 * time.Millisecond})
	_, _, err = c2.Read(ctx)
	if !errors.Is(err, ErrIdleTimeout) {
		t.Fatalf("healthy peer: only idle timeout should end it, got %v", err)
	}
	if st, _ := f2.wc.Stats("ok"); st.PingTimeouts != 0 {
		t.Fatal("pings should be answered")
	}
}

func TestMaxDurationAndNormalClose(t *testing.T) {
	a := newWSServer(t, "A", silent)
	f := setup(t, govern.ServiceConfig{Instances: insts(a)}, Config{Session: SessionConfig{MaxDuration: 100 * time.Millisecond}})
	c, _ := f.wc.Dial(ctx, "asr", nil)
	_, _, err := c.Read(ctx)
	if !errors.Is(err, ErrMaxDuration) || !f.events.has(EventSessionExpired) {
		t.Fatalf("want ErrMaxDuration, got %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if gs, _ := f.gc.Stats("asr"); gs.Instances[0].Inflight != 0 || gs.Successes != 1 {
		t.Fatalf("expired session is a normal end: inflight=%d successes=%d", gs.Instances[0].Inflight, gs.Successes)
	}

	b := newWSServer(t, "B", closeAfterFirst(websocket.StatusNormalClosure))
	f2 := setup(t, govern.ServiceConfig{Name: "n", Instances: insts(b)}, Config{Service: "n"})
	reconnected := false
	c2, _ := f2.wc.Dial(ctx, "n", &DialRequest{OnReconnect: func(context.Context, *Conn, error) error { reconnected = true; return nil }})
	c2.Write(ctx, MessageText, []byte("bye"))
	_, _, err = c2.Read(ctx)
	if !IsNormalClose(err) || reconnected {
		t.Fatalf("1000 from peer: normal end, no reconnect: %v", err)
	}
}

func TestMaxMessageSize(t *testing.T) {
	a := newWSServer(t, "A", func(ctx context.Context, c *websocket.Conn, r *http.Request, s *wsServer) {
		c.Write(ctx, websocket.MessageBinary, make([]byte, 4096))
		silent(ctx, c, r, s)
	})
	f := setup(t, govern.ServiceConfig{Instances: insts(a)}, Config{Read: ReadConfig{MaxMessageSize: 1024}})
	c, _ := f.wc.Dial(ctx, "asr", nil)
	if _, _, err := c.Read(ctx); err == nil {
		t.Fatal("oversized message should fail")
	}
}

// ---------------------------------------------------------------------------
// 重连
// ---------------------------------------------------------------------------

func TestReconnectOnAbnormalDrop(t *testing.T) {
	a, b := newWSServer(t, "A", echo(2)), newWSServer(t, "B", nil) // A 收到第 2 条消息后断开
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b), RetryBudget: govern.RetryBudgetConfig{Ratio: -1}}, Config{})
	var causes []error
	c, err := f.wc.Dial(ctx, "asr", &DialRequest{
		OnReconnect: func(ctx context.Context, conn *Conn, cause error) error {
			causes = append(causes, cause)
			return conn.Write(ctx, MessageText, []byte("init")) // 重发会话初始化消息
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(websocket.StatusNormalClosure, "")
	if roundTrip(t, c, "init") != "A:init" {
		t.Fatal("first message on A")
	}
	c.Write(ctx, MessageText, []byte("audio-1")) // A 收到后断开
	_, m, err := c.Read(ctx)                     // 触发重连 → B，回调重发 init
	if err != nil || string(m) != "B:init" {
		t.Fatalf("after reconnect expect B:init, got %q %v", m, err)
	}
	if roundTrip(t, c, "audio-1") != "B:audio-1" {
		t.Fatal("session continues on B")
	}
	st, _ := f.wc.Stats("asr")
	if c.Instance() != b.addr() || c.Reconnects() != 1 || st.Reconnects != 1 || st.AbnormalCloses != 1 || len(causes) != 1 || !f.events.has(EventReconnect) {
		t.Fatalf("instance=%s reconnects=%d stats=%+v", c.Instance(), c.Reconnects(), st)
	}
	if f.inst(t, "asr", a.addr()).Inflight != 0 || f.inst(t, "asr", b.addr()).Inflight != 1 {
		t.Fatal("old instance slot released, new one held")
	}
}

func TestReconnectOnGoingAwayIsNotFailure(t *testing.T) {
	a, b := newWSServer(t, "A", closeAfterFirst(websocket.StatusGoingAway)), newWSServer(t, "B", nil)
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b), RetryBudget: govern.RetryBudgetConfig{Ratio: -1}}, Config{})
	c, _ := f.wc.Dial(ctx, "asr", &DialRequest{OnReconnect: func(ctx context.Context, conn *Conn, _ error) error {
		return conn.Write(ctx, MessageText, []byte("resume"))
	}})
	defer c.CloseNow()
	c.Write(ctx, MessageText, []byte("x")) // A 以 1001 关闭（如服务端重启）
	_, m, err := c.Read(ctx)
	if err != nil || string(m) != "B:resume" {
		t.Fatalf("1001 should reconnect: %q %v", m, err)
	}
	if st, _ := f.wc.Stats("asr"); st.AbnormalCloses != 0 || st.CloseCodes[1001] != 1 {
		t.Fatalf("1001 is not an instance failure: %+v", st)
	}
	if f.inst(t, "asr", a.addr()).Failures != 0 {
		t.Fatal("instance failures must stay 0")
	}
}

func TestReconnectLimitsAndHookFailure(t *testing.T) {
	a, b := newWSServer(t, "A", echo(1)), newWSServer(t, "B", echo(1)) // 都在收到第 1 条消息后断开
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b), RetryBudget: govern.RetryBudgetConfig{Ratio: -1},
		InstanceBreaker: govern.InstanceBreakerConfig{Disabled: true}}, Config{})
	hooks := 0
	c, _ := f.wc.Dial(ctx, "asr", &DialRequest{
		MaxReconnects: 2,
		OnReconnect: func(ctx context.Context, conn *Conn, _ error) error {
			hooks++
			return conn.Write(ctx, MessageText, []byte("again")) // 新实例收到后又断开
		},
	})
	c.Write(ctx, MessageText, []byte("x"))
	_, _, err := c.Read(ctx)
	if err == nil || hooks > 2 || c.Reconnects() > 2 {
		t.Fatalf("reconnects must be bounded: hooks=%d reconnects=%d err=%v", hooks, c.Reconnects(), err)
	}
	if st, _ := f.wc.Stats("asr"); st.Active != 0 {
		t.Fatal("session must end")
	}

	// 回调返回错误：视为重连失败
	g := newWSServer(t, "G", nil)
	f2 := setup(t, govern.ServiceConfig{Name: "h", Instances: insts(newWSServer(t, "D", echo(1)), g),
		RetryBudget: govern.RetryBudgetConfig{Ratio: -1}}, Config{Service: "h"})
	c2, _ := f2.wc.Dial(ctx, "h", &DialRequest{MaxReconnects: 1,
		OnReconnect: func(context.Context, *Conn, error) error { return errors.New("cannot resume") }})
	c2.Write(ctx, MessageText, []byte("x"))
	_, _, err = c2.Read(ctx)
	if err == nil || !strings.Contains(err.Error(), "cannot resume") || !f2.events.has(EventReconnectFailed) {
		t.Fatalf("hook failure should end session: %v", err)
	}
	if st, _ := f2.wc.Stats("h"); st.ReconnectFailures != 1 {
		t.Fatalf("reconnect_failures=%d", st.ReconnectFailures)
	}
}

func TestNoReconnectWithoutHook(t *testing.T) {
	a, b := newWSServer(t, "A", echo(1)), newWSServer(t, "B", nil)
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b)}, Config{})
	c, _ := f.wc.Dial(ctx, "asr", nil)
	c.Write(ctx, MessageText, []byte("x"))
	if _, _, err := c.Read(ctx); err == nil || CloseStatus(err) != -1 {
		t.Fatalf("abnormal drop without hook ends session: %v", err)
	}
	if b.sessions.Load() != 0 {
		t.Fatal("must not reconnect")
	}
}

func TestCallerCancelEndsSessionWithoutFailure(t *testing.T) {
	a := newWSServer(t, "A", silent)
	f := setup(t, govern.ServiceConfig{Instances: insts(a), InstanceBreaker: govern.InstanceBreakerConfig{ConsecutiveFailures: 1}}, Config{})
	c, _ := f.wc.Dial(ctx, "asr", nil)
	cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, _, err := c.Read(cctx); err == nil {
		t.Fatal("want error")
	}
	if f.inst(t, "asr", a.addr()).State != govern.StateAvailable {
		t.Fatal("caller cancellation must not isolate the instance")
	}
	if st, _ := f.wc.Stats("asr"); st.Active != 0 || st.AbnormalCloses != 0 {
		t.Fatalf("stats: %+v", st)
	}
}

func TestConcurrentReadWriteDuringReconnect(t *testing.T) {
	a, b := newWSServer(t, "A", echo(3)), newWSServer(t, "B", nil)
	f := setup(t, govern.ServiceConfig{Instances: insts(a, b), RetryBudget: govern.RetryBudgetConfig{Ratio: -1}}, Config{})
	c, err := f.wc.Dial(ctx, "asr", &DialRequest{OnReconnect: func(context.Context, *Conn, error) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	done := make(chan []string)
	go func() {
		var got []string
		for len(got) < 6 {
			_, m, err := c.Read(ctx)
			if err != nil {
				break
			}
			got = append(got, string(m))
		}
		done <- got
	}()
	for i := 0; i < 8; i++ {
		c.Write(ctx, MessageText, []byte(fmt.Sprint(i)))
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case got := <-done:
		fromB := 0
		for _, m := range got {
			if strings.HasPrefix(m, "B:") {
				fromB++
			}
		}
		if fromB == 0 || c.Reconnects() != 1 {
			t.Fatalf("reader should continue on B after writer-side drop: %v reconnects=%d", got, c.Reconnects())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reader stuck")
	}
}
