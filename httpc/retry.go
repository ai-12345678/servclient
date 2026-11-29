package httpc

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// RetryDecision 自定义重试判定的结果。
type RetryDecision int

const (
	// RetryDefault 交给内置规则：连接错误、单次超时、实例并发已满、RetryOnStatus 中的状态码会重试。
	RetryDefault RetryDecision = iota
	// RetryYes 重试（换实例），即便内置规则认为成功，例如 HTTP 200 但响应体 status=busy。
	RetryYes
	// RetryNo 不重试，即便内置规则认为应重试，例如某种 503 明确不可重试。
	RetryNo
)

// RetryFunc 自定义重试判定，每次尝试结束后调用。
//
//   - resp 非 nil 时是完整读取后的响应（可检查 StatusCode / Header / Body）；
//     流式请求的 resp 只有响应头，不要读取 resp.Stream，否则会消费掉流。
//   - err 非 nil 时 resp 为 nil（连接错误、单次超时等）。
//
// 仍受以下约束：幂等规则（非幂等请求需 Request.Idempotent）、MaxAttempts、重试预算、retry 开关、
// 总超时。判定结果只影响是否重试，不影响熔断统计（熔断仍按 IsFailureStatus / 网络错误判定）。
type RetryFunc func(req *Request, resp *Response, err error) RetryDecision

// wantRetry 判断一次尝试的结果是否需要重试。请求级 RetryIf 优先于服务级。
func (s *service) wantRetry(req *Request, r attemptResult) bool {
	fn := req.RetryIf
	if fn == nil {
		fn = s.cfg.Retry.RetryIf
	}
	if fn != nil {
		switch fn(req, r.resp, r.err) {
		case RetryYes:
			return true
		case RetryNo:
			return false
		}
	}
	if r.err != nil {
		return !errors.Is(r.err, ErrResponseTooLarge)
	}
	return s.retryOn[r.resp.StatusCode]
}

// RespectRetryAfter 返回一个遵守下游 Retry-After 响应头的退避函数（秒数或 HTTP 日期），
// 等待时间不超过 maxWait；没有该响应头（或上次是网络错误）时使用内置指数退避。
// 等待仍受总超时约束。
//
//	Retry: httpc.RetryConfig{BackoffFunc: httpc.RespectRetryAfter(2 * time.Second)}
func RespectRetryAfter(maxWait time.Duration) func(int, *Response, error) time.Duration {
	return func(_ int, resp *Response, _ error) time.Duration {
		if resp == nil {
			return -1
		}
		v := strings.TrimSpace(resp.Header.Get("Retry-After"))
		if v == "" {
			return -1
		}
		var d time.Duration
		if secs, err := strconv.Atoi(v); err == nil {
			d = time.Duration(secs) * time.Second
		} else if t, err := http.ParseTime(v); err == nil {
			d = time.Until(t)
		} else {
			return -1
		}
		return min(max(d, 0), maxWait)
	}
}
