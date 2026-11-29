package httpc

import (
	"context"
	"errors"
	"fmt"
)

var (
	ErrResponseTooLarge = errors.New("httpc: response body too large")

	// ErrStreamIdleTimeout 流式响应在 IdleTimeout 内没有收到新数据。IsTimeout 对它返回 true。
	ErrStreamIdleTimeout = fmt.Errorf("httpc: stream idle timeout: %w", context.DeadlineExceeded)
	// ErrHeaderTimeout 流式请求在 AttemptTimeout 内没有收到响应头。IsTimeout 对它返回 true。
	ErrHeaderTimeout = fmt.Errorf("httpc: timeout awaiting response headers: %w", context.DeadlineExceeded)
)

// StatusError 表示下游返回了非预期的 HTTP 状态码。
//   - Do 对任何 HTTP 响应都返回 (resp, nil)，StatusError 只作为降级回调的 cause 出现；
//   - Invoke / Call 对非 2xx 响应返回 StatusError，Body 为响应体（流式响应最多读取 64KB）。
type StatusError struct {
	StatusCode int
	Body       []byte
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("httpc: upstream returned status %d", e.StatusCode)
}

// FailureError 表示 HTTP 响应被 FailureIf 判定为失败（状态码本身不算失败，如 200 + 业务错误）。
// 只作为降级回调 / DegradeIf 的 cause 出现。
type FailureError struct {
	StatusCode int
	Body       []byte
}

func (e *FailureError) Error() string {
	return fmt.Sprintf("httpc: response judged as failure (status %d)", e.StatusCode)
}

// CodecError 序列化 / 反序列化失败。
type CodecError struct {
	Op          string // "marshal" 或 "unmarshal"
	ContentType string
	Err         error
}

func (e *CodecError) Error() string {
	return fmt.Sprintf("httpc: %s %s: %v", e.Op, e.ContentType, e.Err)
}

func (e *CodecError) Unwrap() error { return e.Err }
