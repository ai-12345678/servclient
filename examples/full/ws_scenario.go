package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/ws"
)

// wsBackend 可控的 WebSocket 下游（模拟 ASR / TTS 引擎）。
type wsBackend struct {
	name     string
	addr     string
	sessions atomic.Int64
	reject   atomic.Int64 // 非 0：握手返回该 HTTP 状态码
	dropAt   atomic.Int64 // >0：收到第 N 条消息后直接断开（异常）
	silent   atomic.Bool  // 只读不回
}

func newWSBackend(name string) *wsBackend {
	b := &wsBackend{name: name}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	b.addr = l.Addr().String()
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := b.reject.Load(); code != 0 {
			http.Error(w, "busy", int(code))
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		b.sessions.Add(1)
		defer c.CloseNow()
		for n := int64(1); ; n++ {
			typ, msg, err := c.Read(r.Context())
			if err != nil {
				return
			}
			if d := b.dropAt.Load(); d > 0 && n >= d {
				return
			}
			if b.silent.Load() {
				continue
			}
			if c.Write(r.Context(), typ, []byte(b.name+":"+string(msg))) != nil {
				return
			}
		}
	}))
	return b
}

func wsInsts(bs ...*wsBackend) []httpc.InstanceConfig {
	out := make([]httpc.InstanceConfig, len(bs))
	for i, b := range bs {
		out[i] = httpc.InstanceConfig{Addr: b.addr}
	}
	return out
}

func wsRoundTrip(c *ws.Conn, msg string) string {
	if err := c.Write(ctx, ws.MessageText, []byte(msg)); err != nil {
		return "write error: " + err.Error()
	}
	_, b, err := c.Read(ctx)
	if err != nil {
		return "read error: " + err.Error()
	}
	return string(b)
}

func scenarioWebSocket() {
	// 同一个 httpc.Client 注册实例与治理参数，ws.Client 复用（HTTP 与 WS 共用实例、摘除、熔断、Admin）
	var wsEvents atomic.Int64
	wc := ws.New(client.Governor(), ws.Options{OnEvent: func(ws.Event) { wsEvents.Add(1) }})
	mustWS := func(cfg ws.Config) {
		if err := wc.Register(cfg); err != nil {
			log.Fatal(err)
		}
	}
	rr := httpc.NewRoundRobin()

	// 1) 负载均衡 + 会话读写
	a, b := newWSBackend("asr-a"), newWSBackend("asr-b")
	register(httpc.ServiceConfig{Name: "ws-lb", Instances: wsInsts(a, b), Balancer: rr})
	mustWS(ws.Config{Service: "ws-lb", Path: "/v1/asr"})
	var conns []*ws.Conn
	okRT := true
	for i := 0; i < 4; i++ {
		c, err := wc.Dial(ctx, "ws-lb", nil)
		if err != nil {
			okRT = false
			continue
		}
		okRT = okRT && strings.HasSuffix(wsRoundTrip(c, "hello"), ":hello")
		conns = append(conns, c)
	}
	check("WS 负载均衡：4 个会话按轮询分到 2 个实例，读写正常", okRT && a.sessions.Load() == 2 && b.sessions.Load() == 2,
		"asr-a=%d asr-b=%d", a.sessions.Load(), b.sessions.Load())
	check("会话期间占用实例名额（活跃会话数 = 实例 Inflight）", inst("ws-lb", a.addr).Inflight == 2, "asr-a inflight=%d", inst("ws-lb", a.addr).Inflight)
	for _, c := range conns {
		c.Close(websocket.StatusNormalClosure, "done")
	}
	check("Close 后归还名额，govern 统计记为成功", inst("ws-lb", a.addr).Inflight == 0 && stats("ws-lb").Successes == 4,
		"inflight=%d successes=%d", inst("ws-lb", a.addr).Inflight, stats("ws-lb").Successes)

	// 2) 建连重试：握手 503 换实例
	bad, good := newWSBackend("asr-503"), newWSBackend("asr-ok")
	bad.reject.Store(503)
	register(httpc.ServiceConfig{Name: "ws-retry", Instances: wsInsts(bad, good), Balancer: httpc.NewRoundRobin(),
		Retry: httpc.RetryConfig{BudgetRatio: -1}})
	mustWS(ws.Config{Service: "ws-retry"})
	c, err := wc.Dial(ctx, "ws-retry", nil)
	wst, _ := wc.Stats("ws-retry")
	check("建连重试：握手返回 503 → 换实例重试成功", err == nil && c.Instance() == good.addr && wst.DialRetries == 1,
		"err=%v dial_retries=%d", err, wst.DialRetries)
	if c != nil {
		c.CloseNow()
	}

	// 3) 并发会话限流
	s1 := newWSBackend("asr-cap")
	s1.silent.Store(true)
	register(httpc.ServiceConfig{Name: "ws-cap", Instances: wsInsts(s1), RateLimit: httpc.RateLimitConfig{MaxConcurrency: 1}})
	mustWS(ws.Config{Service: "ws-cap"})
	c1, _ := wc.Dial(ctx, "ws-cap", nil)
	_, err2 := wc.Dial(ctx, "ws-cap", nil)
	c1.Close(websocket.StatusNormalClosure, "")
	c3, err3 := wc.Dial(ctx, "ws-cap", nil)
	check("并发会话限流 MaxConcurrency=1：第二个会话被拒，关闭后可再建", errors.Is(err2, httpc.ErrConcurrencyLimited) && err3 == nil,
		"第二个=%v 关闭后=%v", err2, err3)
	if c3 != nil {
		c3.CloseNow()
	}

	// 4) 熔断：会话异常断开计入实例熔断
	flaky, ok2 := newWSBackend("asr-flaky"), newWSBackend("asr-stable")
	flaky.dropAt.Store(1)
	register(httpc.ServiceConfig{Name: "ws-breaker", Instances: wsInsts(flaky, ok2), Balancer: httpc.NewRoundRobin(),
		InstanceBreaker: httpc.InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: time.Minute},
		Protection:      httpc.ProtectionConfig{PanicThreshold: -1}})
	mustWS(ws.Config{Service: "ws-breaker"})
	for i := 0; i < 6; i++ {
		if c, err := wc.Dial(ctx, "ws-breaker", nil); err == nil {
			wsRoundTrip(c, "audio")
			c.CloseNow()
		}
	}
	wst, _ = wc.Stats("ws-breaker")
	check("实例熔断：会话异常断开 2 次后实例被隔离，新会话不再分配过去",
		inst("ws-breaker", flaky.addr).State == httpc.StateIsolated && wst.AbnormalCloses == 2,
		"state=%s abnormal_closes=%d", inst("ws-breaker", flaky.addr).State, wst.AbnormalCloses)

	// 5) 人工摘除：只影响新会话
	m1, m2 := newWSBackend("asr-m1"), newWSBackend("asr-m2")
	register(httpc.ServiceConfig{Name: "ws-manual", Instances: wsInsts(m1, m2), Balancer: httpc.NewRoundRobin()})
	mustWS(ws.Config{Service: "ws-manual"})
	existing, _ := wc.Dial(ctx, "ws-manual", nil) // → m1
	client.DisableInstance("ws-manual", m1.addr, httpc.DisableOptions{Reason: "引擎升级"})
	allM2 := true
	for i := 0; i < 3; i++ {
		if c, err := wc.Dial(ctx, "ws-manual", nil); err == nil {
			allM2 = allM2 && c.Instance() == m2.addr
			c.CloseNow()
		}
	}
	check("人工摘除：新会话全部避开被摘实例，已有会话不受影响",
		allM2 && wsRoundTrip(existing, "still") == "asr-m1:still", "")
	existing.CloseNow()
	client.EnableInstance("ws-manual", m1.addr)

	// 6) 降级：主服务不可用 → 备用服务
	pri, bk := newWSBackend("vendor-a"), newWSBackend("vendor-b")
	pri.reject.Store(503)
	register(httpc.ServiceConfig{Name: "ws-backup", Instances: wsInsts(bk)})
	mustWS(ws.Config{Service: "ws-backup"})
	register(httpc.ServiceConfig{Name: "ws-primary", Instances: wsInsts(pri)})
	mustWS(ws.Config{Service: "ws-primary", Dial: ws.DialConfig{MaxAttempts: 1},
		Fallback: func(ctx context.Context, req *ws.DialRequest, cause error) (*ws.Conn, error) {
			return wc.Dial(ctx, "ws-backup", req)
		}})
	c, err = wc.Dial(ctx, "ws-primary", nil)
	check("降级：主服务握手失败 → Fallback 切到备用厂商", err == nil && c.Degraded() && wsRoundTrip(c, "hi") == "vendor-b:hi",
		"err=%v", err)
	if c != nil {
		c.CloseNow()
	}

	// 7) 首包超时
	sl := newWSBackend("asr-silent")
	sl.silent.Store(true)
	register(httpc.ServiceConfig{Name: "ws-first", Instances: wsInsts(sl)})
	mustWS(ws.Config{Service: "ws-first"})
	c, _ = wc.Dial(ctx, "ws-first", &ws.DialRequest{FirstMessageTimeout: 80 * time.Millisecond})
	c.Write(ctx, ws.MessageText, []byte("audio"))
	_, _, err = c.Read(ctx)
	check("首包超时：80ms 内没收到第一条结果 → ErrFirstMessageTimeout，会话结束并归还名额",
		errors.Is(err, ws.ErrFirstMessageTimeout) && inst("ws-first", sl.addr).Inflight == 0, "err=%v", err)

	// 8) 重连：会话中途异常断开 → 换实例重连，OnReconnect 重发初始化消息
	ra, rb := newWSBackend("asr-r1"), newWSBackend("asr-r2")
	ra.dropAt.Store(2)
	register(httpc.ServiceConfig{Name: "ws-reconnect", Instances: wsInsts(ra, rb), Balancer: httpc.NewRoundRobin(),
		Retry: httpc.RetryConfig{BudgetRatio: -1}})
	mustWS(ws.Config{Service: "ws-reconnect"})
	c, _ = wc.Dial(ctx, "ws-reconnect", &ws.DialRequest{
		OnReconnect: func(ctx context.Context, conn *ws.Conn, cause error) error {
			return conn.Write(ctx, ws.MessageText, []byte("init")) // 业务决定重发什么
		},
	})
	first := wsRoundTrip(c, "init")
	c.Write(ctx, ws.MessageText, []byte("audio-1")) // r1 收到后断开
	_, m, err := c.Read(ctx)
	wst, _ = wc.Stats("ws-reconnect")
	check("重连：r1 异常断开 → 自动换到 r2，OnReconnect 重发 init，会话继续",
		first == "asr-r1:init" && err == nil && string(m) == "asr-r2:init" && c.Reconnects() == 1 && wst.Reconnects == 1,
		"first=%s after=%s reconnects=%d", first, m, c.Reconnects())
	c.Close(websocket.StatusNormalClosure, "")

	check("WS 治理事件（重试 / 异常关闭 / 降级 / 重连）都已发出", wsEvents.Load() >= 4, "events=%d", wsEvents.Load())
}
