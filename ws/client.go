// Package ws 是带服务治理能力的 WebSocket 客户端，面向 ASR / TTS 等长连接场景。
//
// 实例列表与治理状态（负载均衡、限流、熔断、人工摘除、运行时开关、Admin、统计）
// 来自共享的 govern.Governor 中同名注册的服务，同一服务可同时用于 HTTP（httpc）与 WebSocket。
//
// 治理粒度是「会话」：
//   - 建连阶段：服务级准入（并发会话数、QPS 即建连速率、自定义限流、服务熔断）→ 负载均衡选实例 →
//     实例并发上限 → 握手（超时、换实例重试、退避、重试预算）→ 失败时降级（Fallback）。
//   - 会话阶段：读空闲 / 首包 / 写超时、心跳、最长时长；异常断开计入实例熔断，
//     设置 OnReconnect 时自动换实例重连并由业务决定重发内容。会话中途不做透明重放。
package ws

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/ai-12345678/servclient/govern"
)

// Options 客户端选项。
type Options struct {
	// HTTPClient 握手使用的 HTTP 客户端（代理、TLS 等），默认使用不走代理、建连超时 1s 的客户端。
	// 不能设置 Timeout（握手超时由 DialConfig.HandshakeTimeout 控制）。
	HTTPClient *http.Client
	// OnEvent WebSocket 治理事件回调，同步调用，须快速返回。实例级事件（隔离、摘除等）由 Governor 的 OnEvent 发出。
	OnEvent func(Event)
}

// Client WebSocket 治理客户端，并发安全。一个进程创建一个，与 Governor 一起全局共享。
type Client struct {
	gov  *govern.Governor
	opts Options
	hc   *http.Client

	mu       sync.RWMutex
	services map[string]*service
}

// New 基于共享的 Governor 创建 WebSocket 客户端（使用 httpc 时可传 httpClient.Governor()）。
func New(gov *govern.Governor, opts Options) *Client {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
		}}
	}
	return &Client{gov: gov, opts: opts, hc: hc, services: make(map[string]*service)}
}

// Governor 返回该客户端使用的治理核心。
func (c *Client) Governor() *govern.Governor { return c.gov }

// Register 注册 WebSocket 服务配置。cfg.Service 必须已在 Governor 中注册
// （通过 govern.Governor.Register，或 httpc.Client.Register）。
func (c *Client) Register(cfg Config) error {
	gs, err := c.gov.Service(cfg.Service)
	if err != nil {
		return fmt.Errorf("ws: register %q: %w", cfg.Service, err)
	}
	cfg = cfg.normalize()
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.services[cfg.Service]; ok {
		return fmt.Errorf("ws: service %q already registered", cfg.Service)
	}
	s := &service{c: c, cfg: cfg, gs: gs, st: newStats(cfg.Service)}
	gs.RegisterStats("ws", func() any { return s.st.snapshot() }) // 出现在 Governor 统计 / Admin 中
	c.services[cfg.Service] = s
	return nil
}

func (c *Client) service(name string) (*service, error) {
	c.mu.RLock()
	s := c.services[name]
	c.mu.RUnlock()
	if s == nil {
		return nil, fmt.Errorf("%w: %s", ErrServiceNotRegistered, name)
	}
	return s, nil
}

func (c *Client) emit(e Event) {
	if c.opts.OnEvent != nil {
		e.Time = time.Now()
		c.opts.OnEvent(e)
	}
}

// Dial 建立一个受治理的会话。req 可为 nil。
//
// 失败时（且配置了 Fallback、degrade 开关打开或处于手动降级）调用 Fallback 降级；
// 否则返回错误：govern.ErrRateLimited / ErrConcurrencyLimited / ErrServiceBreakerOpen /
// ErrNoAvailableInstance / ErrManualDegrade，或握手失败的 *DialError。
func (c *Client) Dial(ctx context.Context, service string, req *DialRequest) (*Conn, error) {
	s, err := c.service(service)
	if err != nil {
		return nil, err
	}
	if req == nil {
		req = &DialRequest{}
	}
	conn, err := s.dial(ctx, req)
	if err == nil {
		return conn, nil
	}
	if ctx.Err() != nil {
		return nil, err
	}
	fb := req.Fallback
	if fb == nil {
		fb = s.cfg.Fallback
	}
	if fb == nil || !(errors.Is(err, govern.ErrManualDegrade) || s.degradeEnabled()) {
		return nil, err
	}
	fc, ferr := fb(ctx, req, err)
	if ferr != nil {
		return nil, ferr
	}
	if fc == nil {
		return nil, err
	}
	fc.degraded, fc.degradeCause = true, err
	s.st.degraded.Add(1)
	c.emit(Event{Service: service, Type: EventDegraded, Detail: err.Error()})
	return fc, nil
}

// Stats 返回 WebSocket 会话统计；实例状态（活跃会话数即 Inflight、熔断、摘除）见 Governor.Stats。
func (c *Client) Stats(service string) (Stats, error) {
	s, err := c.service(service)
	if err != nil {
		return Stats{}, err
	}
	return s.st.snapshot(), nil
}

// AllStats 返回所有 WebSocket 服务的统计。
func (c *Client) AllStats() []Stats {
	c.mu.RLock()
	out := make([]Stats, 0, len(c.services))
	for _, s := range c.services {
		out = append(out, s.st.snapshot())
	}
	c.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Service < out[j].Service })
	return out
}

// ---------------------------------------------------------------------------

type service struct {
	c   *Client
	cfg Config
	gs  *govern.Service
	st  *stats
}

func (s *service) degradeEnabled() bool { return s.gs.Enabled(govern.FeatureDegrade) }

func (s *service) scheme(lease *govern.Lease) string {
	if s.cfg.Scheme != "" {
		return s.cfg.Scheme
	}
	if lease.Scheme() == "https" {
		return "wss"
	}
	return "ws"
}

func (s *service) dial(ctx context.Context, req *DialRequest) (*Conn, error) {
	st := s.cfg.settings(req)
	lease, err := s.gs.Acquire(ctx, govern.LeaseOptions{Call: &govern.CallInfo{
		Service: s.cfg.Service, Protocol: "ws", Path: st.path, Header: req.Header,
		LimitKey: req.LimitKey, HashKey: req.HashKey,
	}})
	if err != nil {
		s.st.rejected.Add(1)
		return nil, err
	}
	conn := &Conn{s: s, lease: lease, req: req, st: st}
	if req.OnReconnect != nil {
		conn.onReconnect = req.OnReconnect
	}
	wsc, ep, lat, err := s.connect(ctx, conn, false)
	if err != nil {
		if ctx.Err() != nil {
			lease.Cancel()
		} else {
			lease.Done(true)
		}
		return nil, err
	}
	s.st.sessions.Add(1)
	s.st.active.Add(1)
	conn.opened(wsc, ep, lat)
	return conn, nil
}

// connect 选实例并握手，失败时按 MaxAttempts / 退避 / 重试预算换实例重试。返回握手耗时。
func (s *service) connect(ctx context.Context, conn *Conn, reconnect bool) (*websocket.Conn, *govern.Endpoint, time.Duration, error) {
	var lastErr error
	for i := 1; i <= conn.st.maxAttempts; i++ {
		if i > 1 {
			if !conn.lease.AllowRetry() {
				break
			}
			if !sleepCtx(ctx, backoff(s.cfg.Dial, i-1)) {
				break
			}
			s.st.dialRetries.Add(1)
			s.c.emit(Event{Service: s.cfg.Service, Type: EventDialRetry, Detail: fmt.Sprintf("attempt %d: %v", i, lastErr)})
		}
		ep, err := conn.lease.Pick()
		if err != nil {
			lastErr = err
			if errors.Is(err, govern.ErrNoAvailableInstance) {
				break
			}
			continue // 实例并发已满：换实例
		}
		wsc, lat, err := s.handshake(ctx, conn, ep, reconnect)
		if err == nil {
			return wsc, ep, lat, nil
		}
		ep.Release()
		lastErr = err
		if !s.retryableDial(ctx, err) {
			break
		}
	}
	s.st.dialFailures.Add(1)
	s.c.emit(Event{Service: s.cfg.Service, Type: EventDialFailed, Detail: fmt.Sprint(lastErr)})
	return nil, nil, 0, lastErr
}

// handshake 执行一次握手。失败时立即向实例熔断上报；成功时不上报，
// 由连接结束时按结束方式统一上报一次（避免握手成功把「连续失败」清零，掩盖会话异常）。
func (s *service) handshake(ctx context.Context, conn *Conn, ep *govern.Endpoint, reconnect bool) (*websocket.Conn, time.Duration, error) {
	conn.handshakes++
	header := s.cfg.Header.Clone()
	if header == nil {
		header = make(http.Header)
	}
	for k, v := range conn.req.Header {
		header[k] = append([]string(nil), v...)
	}
	if s.cfg.BeforeDial != nil {
		at := DialAttempt{Service: s.cfg.Service, Instance: ep.Addr(), Attempt: conn.handshakes, Reconnect: reconnect}
		if err := s.cfg.BeforeDial(ctx, at, header); err != nil {
			return nil, 0, &DialError{Instance: ep.Addr(), Err: err}
		}
	}
	subs := conn.req.Subprotocols
	if subs == nil {
		subs = s.cfg.Subprotocols
	}
	path := conn.st.path
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	url := s.scheme(conn.lease) + "://" + ep.Addr() + path

	hctx, cancel := context.WithTimeout(ctx, conn.st.handshakeTimeout)
	defer cancel()
	start := time.Now()
	wsc, resp, err := websocket.Dial(hctx, url, &websocket.DialOptions{
		HTTPClient: s.c.hc, HTTPHeader: header, Subprotocols: subs,
	})
	lat := time.Since(start)
	s.st.dialAttempts.Add(1)
	if err != nil {
		code := 0
		if resp != nil {
			code = resp.StatusCode
			if resp.Body != nil {
				resp.Body.Close()
			}
		}
		if ctx.Err() == nil {
			// 4xx（鉴权、参数错误）不代表实例故障；429 / 5xx / 网络错误 / 超时计为失败
			ep.Record(lat, code == 0 || code == http.StatusTooManyRequests || code >= 500)
		}
		return nil, 0, &DialError{Instance: ep.Addr(), StatusCode: code, Err: err}
	}
	s.st.observeDial(lat)
	wsc.SetReadLimit(s.cfg.Read.MaxMessageSize)
	return wsc, lat, nil
}

func (s *service) retryableDial(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var de *DialError
	if !errors.As(err, &de) {
		return true
	}
	if de.StatusCode == 0 {
		return true
	}
	for _, c := range s.cfg.Dial.RetryOnStatus {
		if c == de.StatusCode {
			return true
		}
	}
	return false
}

func backoff(d DialConfig, n int) time.Duration {
	b := d.Backoff << min(n-1, 16)
	if b <= 0 || b > d.MaxBackoff {
		b = d.MaxBackoff
	}
	return b/2 + rand.N(b/2+1)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// ---------------------------------------------------------------------------
// 统计与事件
// ---------------------------------------------------------------------------

// Stats WebSocket 会话统计。
type Stats struct {
	Service           string          `json:"service"`
	Sessions          int64           `json:"sessions"`           // 成功建立的会话数（不含降级）
	Active            int64           `json:"active"`             // 当前活跃会话
	Rejected          int64           `json:"rejected"`           // 服务级准入拒绝（限流 / 熔断 / 手动降级）
	Degraded          int64           `json:"degraded"`           // 降级次数
	DialAttempts      int64           `json:"dial_attempts"`      // 握手次数（含重试与重连）
	DialRetries       int64           `json:"dial_retries"`       // 建连重试次数
	DialFailures      int64           `json:"dial_failures"`      // 建连最终失败次数
	Reconnects        int64           `json:"reconnects"`         // 会话中途重连成功次数
	ReconnectFailures int64           `json:"reconnect_failures"` // 重连失败次数
	AbnormalCloses    int64           `json:"abnormal_closes"`    // 异常结束（计入熔断）
	PingTimeouts      int64           `json:"ping_timeouts"`
	MessagesIn        int64           `json:"messages_in"`
	MessagesOut       int64           `json:"messages_out"`
	BytesIn           int64           `json:"bytes_in"`
	BytesOut          int64           `json:"bytes_out"`
	CloseCodes        map[int64]int64 `json:"close_codes"` // 会话结束原因：关闭码；-1 表示非关闭帧（网络错误、超时等）
	AvgDialMs         float64         `json:"avg_dial_ms"` // 握手耗时 EWMA
	AvgFirstMsgMs     float64         `json:"avg_first_message_ms"`
}

type stats struct {
	name                                       string
	sessions, active, rejected, degraded       atomic.Int64
	dialAttempts, dialRetries, dialFailures    atomic.Int64
	reconnects, reconnectFailures              atomic.Int64
	abnormalCloses, pingTimeouts               atomic.Int64
	messagesIn, messagesOut, bytesIn, bytesOut atomic.Int64

	mu         sync.Mutex
	closeCodes map[int64]int64
	dialEWMA   float64
	firstEWMA  float64
}

func newStats(name string) *stats { return &stats{name: name, closeCodes: map[int64]int64{}} }

func ewma(old, v float64) float64 {
	if old == 0 {
		return v
	}
	return old*0.8 + v*0.2
}

func (s *stats) observeDial(d time.Duration) {
	s.mu.Lock()
	s.dialEWMA = ewma(s.dialEWMA, float64(d)/1e6)
	s.mu.Unlock()
}

func (s *stats) observeFirst(d time.Duration) {
	s.mu.Lock()
	s.firstEWMA = ewma(s.firstEWMA, float64(d)/1e6)
	s.mu.Unlock()
}

func (s *stats) closed(code StatusCode) {
	s.mu.Lock()
	s.closeCodes[int64(code)]++
	s.mu.Unlock()
}

func (s *stats) snapshot() Stats {
	s.mu.Lock()
	codes := make(map[int64]int64, len(s.closeCodes))
	for k, v := range s.closeCodes {
		codes[k] = v
	}
	dial, first := s.dialEWMA, s.firstEWMA
	s.mu.Unlock()
	return Stats{
		Service: s.name, Sessions: s.sessions.Load(), Active: s.active.Load(), Rejected: s.rejected.Load(),
		Degraded: s.degraded.Load(), DialAttempts: s.dialAttempts.Load(), DialRetries: s.dialRetries.Load(),
		DialFailures: s.dialFailures.Load(), Reconnects: s.reconnects.Load(), ReconnectFailures: s.reconnectFailures.Load(),
		AbnormalCloses: s.abnormalCloses.Load(), PingTimeouts: s.pingTimeouts.Load(),
		MessagesIn: s.messagesIn.Load(), MessagesOut: s.messagesOut.Load(), BytesIn: s.bytesIn.Load(), BytesOut: s.bytesOut.Load(),
		CloseCodes: codes, AvgDialMs: dial, AvgFirstMsgMs: first,
	}
}

// EventType WebSocket 治理事件类型。
type EventType string

const (
	EventDialRetry       EventType = "ws_dial_retry"       // 握手失败，换实例重试
	EventDialFailed      EventType = "ws_dial_failed"      // 建连最终失败
	EventAbnormalClose   EventType = "ws_abnormal_close"   // 会话异常结束（计入熔断）
	EventReconnect       EventType = "ws_reconnect"        // 会话中途重连成功
	EventReconnectFailed EventType = "ws_reconnect_failed" // 重连失败，会话结束
	EventDegraded        EventType = "ws_degraded"         // 建连失败后走了 Fallback
	EventSessionExpired  EventType = "ws_session_expired"  // 达到 MaxDuration
)

// Event WebSocket 治理事件。
type Event struct {
	Time     time.Time `json:"time"`
	Service  string    `json:"service"`
	Instance string    `json:"instance,omitempty"`
	Type     EventType `json:"type"`
	Detail   string    `json:"detail,omitempty"`
}
