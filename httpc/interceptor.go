package httpc

import "context"

// Invoker 执行一次调用。
type Invoker func(ctx context.Context, req *Request) (*Response, error)

// Interceptor 请求拦截器（中间件），在 next 前后插入逻辑；不调用 next 即短路。
//
// 两个层级：
//   - 调用级（Options.Interceptors 对所有服务生效、ServiceConfig.Interceptors 对单个服务生效，
//     前者在外层）：包住整个逻辑调用，含手动降级、限流、熔断、重试、降级兜底；每个逻辑请求执行一次。
//     适合日志、指标、链路追踪、注入 token。req 为调用方传入的对象（Do 时修改会影响调用方）。
//   - 尝试级（ServiceConfig.AttemptInterceptors）：每次实际发送前执行（含重试与 backup），
//     req 是本次尝试的副本（Header 已克隆，可放心修改），适合按次签名、加重试序号头。
//     可用 AttemptFromContext(ctx) 取得实例地址与尝试序号。返回的结果交给重试判定；
//     实例熔断统计以实际发送的原始结果为准。
//
// 尝试级拦截器若拿到流式响应却不原样返回，SDK 会关闭该流；不调用 next 时会归还实例名额。
type Interceptor func(ctx context.Context, req *Request, next Invoker) (*Response, error)

func chainInterceptors(ics []Interceptor, final Invoker) Invoker {
	for i := len(ics) - 1; i >= 0; i-- {
		ic, next := ics[i], final
		final = func(ctx context.Context, req *Request) (*Response, error) { return ic(ctx, req, next) }
	}
	return final
}

// AttemptInfo 尝试级拦截器中可取得的本次尝试信息。
type AttemptInfo struct {
	Service  string
	Instance string // 实例地址 host:port
	Attempt  int    // 第几次尝试，从 1 开始（含 backup）
}

type attemptInfoKey struct{}

// AttemptFromContext 在尝试级拦截器中取得本次尝试信息。
func AttemptFromContext(ctx context.Context) (AttemptInfo, bool) {
	ai, ok := ctx.Value(attemptInfoKey{}).(AttemptInfo)
	return ai, ok
}
