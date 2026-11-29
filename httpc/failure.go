package httpc

// FailureDecision 自定义失败判定的结果。
type FailureDecision int

const (
	// FailureDefault 交给内置规则：网络错误、超时、IsFailureStatus(code)（默认 >= 500）算失败。
	FailureDefault FailureDecision = iota
	// FailureYes 算失败，例如 HTTP 200 但响应体 status=error。
	FailureYes
	// FailureNo 不算失败，例如 503 + 维护标记、或某些不代表实例故障的错误。
	FailureNo
)

// FailureFunc 自定义失败判定。服务级 ServiceConfig.FailureIf，请求级 Request.FailureIf 优先（可在 Encode 中设置）。
//
// 判定结果作用于：
//   - 实例熔断与 P2C 的延迟惩罚（每次尝试判定一次）；
//   - 服务熔断、自适应限流样本、Successes / Failures 统计（每个逻辑请求判定一次）；
//   - 降级：HTTP 响应被判为失败时，按 TriggerFailureStatus / DegradeIf 决定是否降级，
//     cause 为 *StatusError（状态码命中 IsFailureStatus）或 *FailureError（由 FailureIf 判定）。
//
// resp 非 nil 时为完整读取的响应（流式请求只有响应头，不要读取 Stream）；err 非 nil 时 resp 为 nil。
// 不影响重试（重试由 RetryIf 决定），也不改变 Do 的返回值。
type FailureFunc func(req *Request, resp *Response, err error) FailureDecision

func (s *service) isFailure(req *Request, resp *Response, err error) bool {
	fn := req.FailureIf
	if fn == nil {
		fn = s.cfg.FailureIf
	}
	if fn != nil {
		switch fn(req, resp, err) {
		case FailureYes:
			return true
		case FailureNo:
			return false
		}
	}
	return err != nil || s.cfg.IsFailureStatus(resp.StatusCode)
}
