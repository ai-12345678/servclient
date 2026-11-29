package ws

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/coder/websocket"
)

// MessageType 消息类型。
type MessageType = websocket.MessageType

// StatusCode WebSocket 关闭码。
type StatusCode = websocket.StatusCode

const (
	MessageText   = websocket.MessageText
	MessageBinary = websocket.MessageBinary
)

// Config 一个 WebSocket 服务的配置。实例列表与治理参数（负载均衡、限流、熔断、人工摘除、运行时开关）
// 来自 Governor 中同名注册的服务；这里只配置 WebSocket 特有的部分。
type Config struct {
	// Service 已在 Governor 中注册的服务名（同一服务可同时用于 HTTP 与 WebSocket）。
	Service string
	// Scheme ws 或 wss；默认按 Governor 中该服务的 Scheme 推导（https → wss，其它 → ws）。
	Scheme string
	// Path 默认路径（可含查询串），单个会话可用 DialRequest.Path 覆盖。
	Path string
	// Header 每次握手都会带上的请求头。
	Header http.Header
	// Subprotocols 协商的子协议。
	Subprotocols []string

	Dial      DialConfig
	Read      ReadConfig
	Write     WriteConfig
	KeepAlive KeepAliveConfig
	Session   SessionConfig

	// BeforeDial 每次握手前调用（含重试与重连），可修改 header（如签名、鉴权）。返回错误则放弃本次握手。
	BeforeDial func(ctx context.Context, attempt DialAttempt, header http.Header) error
	// IsFailureClose 对端关闭码是否计为实例失败（计入熔断），默认 1011 / 1013 / 1014。
	// 网络错误、握手失败、心跳 / 空闲 / 首包超时始终计为失败。
	IsFailureClose func(code StatusCode) bool
	// Fallback 建连失败（限流、熔断、无可用实例、手动降级、握手重试耗尽）时的降级：
	// 返回另一个连接（如备用服务），或返回错误。受 Governor 的 degrade 开关控制（手动降级始终生效）。
	Fallback FallbackFunc
}

// DialConfig 建连参数。
type DialConfig struct {
	HandshakeTimeout time.Duration // 单次握手超时，默认 3s
	MaxAttempts      int           // 建连总尝试次数（含首次），默认 2；1 表示不重试
	Backoff          time.Duration // 重试退避初始值，默认 50ms，指数增长并带抖动
	MaxBackoff       time.Duration // 退避上限，默认 1s
	// RetryOnStatus 握手返回这些 HTTP 状态码时换实例重试，默认 429 / 502 / 503 / 504；
	// 网络错误与握手超时始终可重试。
	RetryOnStatus []int
}

// ReadConfig 读取参数。
type ReadConfig struct {
	IdleTimeout         time.Duration // 两条消息之间的最大间隔，0 不限制
	FirstMessageTimeout time.Duration // 建连后多久必须收到第一条消息，0 不限制
	MaxMessageSize      int64         // 单条消息上限，默认 1MB
}

// WriteConfig 发送参数。
type WriteConfig struct {
	// Timeout 单条消息写超时，默认 5s。Write 是同步的，写不出去即阻塞，超时后报错（天然背压）。
	Timeout time.Duration
}

// KeepAliveConfig 心跳参数。心跳依赖调用方持续调用 Read（pong 由 Read 处理）。
type KeepAliveConfig struct {
	Interval time.Duration // ping 间隔，默认 15s，负数关闭
	Timeout  time.Duration // 等待 pong 的超时，默认 5s
}

// SessionConfig 会话参数。
type SessionConfig struct {
	MaxDuration   time.Duration // 会话最长时长，0 不限制；到期后正常关闭，Read / Write 返回 ErrMaxDuration
	CloseTimeout  time.Duration // 关闭握手等待对端的超时，默认 3s，超时后直接断开
	MaxReconnects int           // 设置了 OnReconnect 时最多重连次数，默认 3
}

// DialAttempt BeforeDial 中可取得的本次握手信息。
type DialAttempt struct {
	Service   string
	Instance  string // host:port
	Attempt   int    // 本会话第几次握手，从 1 开始（含重连）
	Reconnect bool   // 是否为会话中途的重连
}

// DialRequest 单个会话的参数，零值字段使用 Config 中的配置。
type DialRequest struct {
	Path         string      // 覆盖 Config.Path
	Header       http.Header // 追加 / 覆盖握手请求头
	Subprotocols []string

	HandshakeTimeout    time.Duration
	MaxAttempts         int
	IdleTimeout         time.Duration // <0 不限制
	FirstMessageTimeout time.Duration // <0 不限制
	WriteTimeout        time.Duration
	MaxDuration         time.Duration // <0 不限制

	// LimitKey / HashKey 供自定义限流与负载均衡使用（如租户 ID）。
	LimitKey string
	HashKey  string

	// OnReconnect 设置后，会话中途异常断开（网络错误、心跳 / 空闲超时、对端 1001 / 1011 / 1012 / 1013 / 1014 等）
	// 时自动换实例重连，并在新连接上调用它，由业务决定重发什么（如会话初始化消息、未确认的音频）。
	// 返回错误视为本次重连失败。回调中请使用传入的 ctx 调用 conn.Write（回调内的写失败不会再次触发重连）。
	// 触发重连的那次 Read / Write 会在回调成功后于新连接上继续（Write 会重新发送）。
	OnReconnect   ReconnectFunc
	MaxReconnects int

	// Fallback 覆盖 Config.Fallback。
	Fallback FallbackFunc
}

// ReconnectFunc 重连回调。
type ReconnectFunc func(ctx context.Context, conn *Conn, cause error) error

// FallbackFunc 建连失败时的降级。
type FallbackFunc func(ctx context.Context, req *DialRequest, cause error) (*Conn, error)

var (
	ErrServiceNotRegistered = errors.New("ws: service not registered")
	ErrClosed               = errors.New("ws: connection closed")
	ErrMaxDuration          = errors.New("ws: max session duration reached")
	// 以下超时错误都满足 errors.Is(err, context.DeadlineExceeded)，且实现 Timeout() bool。
	ErrIdleTimeout         error = &timeoutError{"ws: read idle timeout"}
	ErrFirstMessageTimeout error = &timeoutError{"ws: first message timeout"}
	ErrPingTimeout         error = &timeoutError{"ws: ping timeout"}
	ErrWriteTimeout        error = &timeoutError{"ws: write timeout"}
)

type timeoutError struct{ msg string }

func (e *timeoutError) Error() string { return e.msg }
func (e *timeoutError) Unwrap() error { return context.DeadlineExceeded }
func (e *timeoutError) Timeout() bool { return true }

// DialError 握手失败。
type DialError struct {
	Instance   string
	StatusCode int // 握手 HTTP 响应码；网络错误 / 超时为 0
	Err        error
}

func (e *DialError) Error() string {
	if e.StatusCode != 0 {
		return "ws: dial " + e.Instance + ": handshake status " + http.StatusText(e.StatusCode) + ": " + e.Err.Error()
	}
	return "ws: dial " + e.Instance + ": " + e.Err.Error()
}

func (e *DialError) Unwrap() error { return e.Err }

// IsNormalClose 是否为正常结束（对端或本端以 1000 关闭）。
func IsNormalClose(err error) bool {
	return websocket.CloseStatus(err) == websocket.StatusNormalClosure
}

// CloseStatus 返回错误中的关闭码，不是关闭错误时返回 -1。
func CloseStatus(err error) StatusCode { return websocket.CloseStatus(err) }

func (c Config) normalize() Config {
	d := &c.Dial
	if d.HandshakeTimeout <= 0 {
		d.HandshakeTimeout = 3 * time.Second
	}
	if d.MaxAttempts <= 0 {
		d.MaxAttempts = 2
	}
	if d.Backoff <= 0 {
		d.Backoff = 50 * time.Millisecond
	}
	if d.MaxBackoff < d.Backoff {
		d.MaxBackoff = max(time.Second, d.Backoff)
	}
	if d.RetryOnStatus == nil {
		d.RetryOnStatus = []int{http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout}
	}
	if c.Read.MaxMessageSize <= 0 {
		c.Read.MaxMessageSize = 1 << 20
	}
	if c.Write.Timeout <= 0 {
		c.Write.Timeout = 5 * time.Second
	}
	if c.KeepAlive.Interval == 0 {
		c.KeepAlive.Interval = 15 * time.Second
	}
	if c.KeepAlive.Timeout <= 0 {
		c.KeepAlive.Timeout = 5 * time.Second
	}
	if c.Session.CloseTimeout <= 0 {
		c.Session.CloseTimeout = 3 * time.Second
	}
	if c.Session.MaxReconnects <= 0 {
		c.Session.MaxReconnects = 3
	}
	if c.IsFailureClose == nil {
		c.IsFailureClose = func(code StatusCode) bool {
			switch code {
			case websocket.StatusInternalError, websocket.StatusTryAgainLater, websocket.StatusBadGateway:
				return true
			}
			return false
		}
	}
	c.Header = c.Header.Clone()
	return c
}

// sessionSettings 合并 Config 与 DialRequest 后的会话参数（0 表示不限制）。
type sessionSettings struct {
	path             string
	handshakeTimeout time.Duration
	maxAttempts      int
	idle             time.Duration
	firstMsg         time.Duration
	write            time.Duration
	maxDuration      time.Duration
	maxReconnects    int
}

func pick(req, cfg time.Duration) time.Duration {
	switch {
	case req > 0:
		return req
	case req < 0:
		return 0
	}
	return cfg
}

func (c *Config) settings(req *DialRequest) sessionSettings {
	st := sessionSettings{
		path:             c.Path,
		handshakeTimeout: pick(req.HandshakeTimeout, c.Dial.HandshakeTimeout),
		maxAttempts:      c.Dial.MaxAttempts,
		idle:             pick(req.IdleTimeout, c.Read.IdleTimeout),
		firstMsg:         pick(req.FirstMessageTimeout, c.Read.FirstMessageTimeout),
		write:            pick(req.WriteTimeout, c.Write.Timeout),
		maxDuration:      pick(req.MaxDuration, c.Session.MaxDuration),
		maxReconnects:    c.Session.MaxReconnects,
	}
	if req.Path != "" {
		st.path = req.Path
	}
	if req.MaxAttempts > 0 {
		st.maxAttempts = req.MaxAttempts
	}
	if req.MaxReconnects > 0 {
		st.maxReconnects = req.MaxReconnects
	}
	if st.handshakeTimeout == 0 {
		st.handshakeTimeout = 3 * time.Second
	}
	return st
}
