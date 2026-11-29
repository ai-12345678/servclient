package httpc

import (
	"bytes"
	"io"
	"net/http"
	"time"
)

// Request 是一次逻辑调用。Body 用 []byte 保存，便于重试和 backup request 重复发送。
type Request struct {
	Method string      // 默认 GET（Invoke 携带请求对象时默认 POST）
	Path   string      // 路径 + 查询串，例如 "/users?id=1"
	Header http.Header // 请求头，会覆盖 ServiceConfig.DefaultHeader 中的同名头
	Body   []byte
	Host   string // 可选，覆盖 Host 头

	// BodyReader 流式请求体（如 ASR 边录边传的音频）。设置后忽略 Body，
	// 且本次请求不重试、不发 backup（流只能读一次）。
	BodyReader io.Reader
	// ContentLength 配合 BodyReader 使用；<=0 时使用 chunked 传输。
	ContentLength int64

	// —— 单次请求超时，覆盖 ServiceConfig.Timeout ——

	// Timeout 本次调用总超时（含重试；流式请求含整个读流过程）。
	// 0 使用服务配置；>0 覆盖；<0 不限制（例如长连接 SSE）。
	Timeout time.Duration
	// AttemptTimeout 单次尝试超时。0 时：设置了 Timeout 则等于 Timeout，否则用服务配置；<0 不限制。
	// 流式请求中它只约束「等待响应头」的时间（即首包超时），不限制读流。
	AttemptTimeout time.Duration

	// —— 流式响应（SSE / TTS 音频流 / 大文件）——

	// Stream 为 true 时不读取响应体，通过 Response.Stream 边收边读，调用方必须 Close。
	// 收到响应头之前的失败可以重试；收到响应头之后不再重试。流式请求不发 backup。
	Stream bool
	// IdleTimeout 仅流式请求：两次读到数据之间的最大间隔，超过则中断并返回 ErrStreamIdleTimeout。
	IdleTimeout time.Duration

	// Codec 覆盖 ServiceConfig.Codec，仅 Invoke / Call 使用。
	Codec Codec

	// MaxAttempts 覆盖 ServiceConfig.Retry.MaxAttempts（总尝试次数，含首次）。
	// 0 使用服务配置；1 表示本次不重试；>1 覆盖。仍受幂等规则、重试预算与 retry 开关约束。
	MaxAttempts int
	// RetryIf 覆盖 ServiceConfig.Retry.RetryIf，自定义本次请求的重试判定。
	RetryIf RetryFunc
	// FailureIf 覆盖 ServiceConfig.FailureIf，自定义本次请求的失败判定（影响熔断统计）。
	FailureIf FailureFunc
	// DegradeIf 覆盖 DegradeConfig.DegradeIf，自定义本次请求是否降级。
	DegradeIf DegradeFunc
	// Fallback 本次请求专用的降级兜底，优先于服务级的 Fallback / 缓存 / Static。
	Fallback FallbackFunc

	// LimitKey 供自定义限流使用的 key（如租户 ID、用户 ID），NewKeyedLimiter 默认按它分桶。
	LimitKey string

	// Idempotent 为 true 时，即便方法不是幂等方法（如 POST）也允许重试。
	Idempotent bool
	// NoRetry 为 true 时本次请求不做重试和 backup request。
	NoRetry bool
	// HashKey 供自定义 Balancer（如一致性哈希）使用。
	HashKey string
	// CacheKey 覆盖 stale cache 的默认 key（Method + " " + Path）。
	CacheKey string
}

// NewRequest 创建请求。
func NewRequest(method, path string, body []byte) *Request {
	return &Request{Method: method, Path: path, Body: body}
}

func (r *Request) method() string {
	if r.Method == "" {
		return http.MethodGet
	}
	return r.Method
}

func (r *Request) retryable(allowNonIdempotent bool) bool {
	if r.NoRetry || r.BodyReader != nil {
		return false
	}
	if r.Idempotent || allowNonIdempotent {
		return true
	}
	switch r.method() {
	case http.MethodGet, http.MethodHead, http.MethodOptions,
		http.MethodPut, http.MethodDelete, http.MethodTrace:
		return true
	}
	return false
}

func (r *Request) cacheKey() string {
	if r.CacheKey != "" {
		return r.CacheKey
	}
	return r.method() + " " + r.Path
}

// Response 是一次调用的结果。
type Response struct {
	StatusCode int
	Header     http.Header
	Body       []byte // 非流式请求：完整响应体

	// Stream 仅流式请求（Request.Stream）：响应体流。读到 EOF 或出错会自动释放资源，
	// 但提前放弃读取时必须调用 Close（或 Response.Close），否则会占用并发名额和连接。
	Stream io.ReadCloser

	Instance string        // 最终提供响应的实例地址；降级响应为空
	Attempts int           // 实际发出的请求次数（含重试和 backup）
	Latency  time.Duration // 调用耗时；流式请求为收到响应头的耗时

	Degraded     bool  // 是否为降级响应
	DegradeCause error // 触发降级的原因

	stream *streamBody
}

// JSON 把响应体解析到 v（非流式）。
func (r *Response) JSON(v any) error { return JSONCodec.Unmarshal(r.Body, v) }

// Decode 用指定 Codec 把响应体解析到 v（非流式）。
func (r *Response) Decode(c Codec, v any) error {
	if err := c.Unmarshal(r.Body, v); err != nil {
		return &CodecError{Op: "unmarshal", ContentType: c.ContentType(), Err: err}
	}
	return nil
}

// Reader 统一返回响应体读取器：流式请求返回 Stream，否则包装 Body。
// 适合流式请求被降级成普通响应（降级响应只有 Body）时统一处理。
func (r *Response) Reader() io.ReadCloser {
	if r.Stream != nil {
		return r.Stream
	}
	return io.NopCloser(bytes.NewReader(r.Body))
}

// Close 关闭响应流；对非流式响应是空操作。可重复调用。
func (r *Response) Close() error {
	if r == nil || r.Stream == nil {
		return nil
	}
	return r.Stream.Close()
}

func (r *Response) clone() *Response {
	cp := *r
	cp.Header = r.Header.Clone()
	cp.Body = append([]byte(nil), r.Body...)
	cp.Stream, cp.stream = nil, nil
	return &cp
}
