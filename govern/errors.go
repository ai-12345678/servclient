package govern

import (
	"context"
	"errors"
	"net"
)

var (
	ErrServiceNotFound     = errors.New("govern: service not found")
	ErrServiceExists       = errors.New("govern: service already registered")
	ErrInstanceNotFound    = errors.New("govern: instance not found")
	ErrNoAvailableInstance = errors.New("govern: no available instance")
	ErrRateLimited         = errors.New("govern: rate limited")
	ErrConcurrencyLimited  = errors.New("govern: concurrency limited")
	ErrInstanceOverloaded  = errors.New("govern: instance concurrency limit reached")
	ErrServiceBreakerOpen  = errors.New("govern: service circuit breaker open")
	ErrManualDegrade       = errors.New("govern: service manually degraded")
	ErrOffRatioExceeded    = errors.New("govern: operation would exceed max off ratio")
)

// IsTimeout 判断错误是否为超时（context.DeadlineExceeded 或 net.Error 超时）。
func IsTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// IsLimited 判断错误是否由限流引起（QPS、并发、自定义规则）。
func IsLimited(err error) bool {
	return errors.Is(err, ErrRateLimited) || errors.Is(err, ErrConcurrencyLimited)
}

// IsFastFail 判断错误是否为「未实际请求下游就被治理拒绝」：限流、熔断打开、无可用实例、
// 实例并发已满、手动降级。这类错误几乎没有耗时，上层路由可以立即切换到其它服务。
func IsFastFail(err error) bool {
	return IsLimited(err) || errors.Is(err, ErrServiceBreakerOpen) || errors.Is(err, ErrNoAvailableInstance) ||
		errors.Is(err, ErrInstanceOverloaded) || errors.Is(err, ErrManualDegrade)
}
