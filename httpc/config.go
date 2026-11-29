package httpc

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/ai-12345678/servclient/govern"
)

// ServiceConfig 一个 HTTP 服务的完整配置：治理部分（实例、负载均衡、限流、熔断、保护、重试预算）
// 会注册到共享的 govern.Governor；HTTP 部分（超时、重试、降级、编解码、拦截器）由 httpc 使用。
//
// 若该服务已在 Governor 中注册（例如先通过 govern 或其它协议注册），Instances 必须留空，
// 此时只附加 HTTP 配置，治理部分沿用已注册的配置。
type ServiceConfig struct {
	Name      string
	Scheme    string // 默认 "http"
	Instances []InstanceConfig
	// DynamicInstances 为 true 时实例由 Governor.SetInstances / discovery 动态提供，允许 Instances 初始为空。
	DynamicInstances bool
	// InstanceUpdate 动态更新实例列表时的保护参数（骤降 / 推空保护、墓碑、新实例慢启动）。
	InstanceUpdate InstanceUpdateConfig

	// Balancer 负载均衡器，默认 NewP2C()。
	Balancer Balancer

	Timeout         TimeoutConfig
	Retry           RetryConfig
	RateLimit       RateLimitConfig
	InstanceBreaker InstanceBreakerConfig
	ServiceBreaker  *ServiceBreakerConfig // nil 表示初始不启用服务级熔断
	Protection      ProtectionConfig
	Degrade         *DegradeConfig // nil 等价于 &DegradeConfig{}（默认触发条件，无服务级兜底）

	// IsFailureStatus 判断状态码是否算失败（计入熔断），默认 >= 500。
	IsFailureStatus func(statusCode int) bool
	// FailureIf 自定义失败判定（可基于响应体 / 错误类型），返回 FailureDefault 时用内置规则。
	// 单个请求可用 Request.FailureIf 覆盖。
	FailureIf FailureFunc
	// Interceptors 调用级拦截器（每个逻辑请求一次），在 Options.Interceptors 之内执行。
	Interceptors []Interceptor
	// AttemptInterceptors 尝试级拦截器（每次实际发送都执行，含重试与 backup）。
	AttemptInterceptors []Interceptor
	// MaxResponseBytes 响应体大小上限，默认 32MB。
	MaxResponseBytes int64
	// DefaultHeader 每个请求都会带上的头。
	DefaultHeader http.Header
	// Codec Invoke / Call 使用的默认编解码，默认 JSONCodec；单个请求可用 Request.Codec 覆盖。
	Codec Codec
}

// TimeoutConfig 超时配置。单个请求可用 Request.Timeout / AttemptTimeout 覆盖（如 TTS、ASR、SSE 等长请求）。
type TimeoutConfig struct {
	Total   time.Duration // 整个调用（含重试）的超时，默认 3s
	Attempt time.Duration // 单次尝试的超时，默认等于 Total；流式请求中表示等待响应头的超时
}

// RetryConfig 重试与 backup request 配置。
type RetryConfig struct {
	MaxAttempts        int           // 总尝试次数（含首次），默认 2；设为 1 关闭重试
	RetryOnStatus      []int         // 可重试的状态码，默认 502/503/504；传空切片表示状态码都不重试
	RetryNonIdempotent bool          // 允许对非幂等方法重试
	Backoff            time.Duration // 首次退避，默认 10ms，指数增长并带抖动
	MaxBackoff         time.Duration // 退避上限，默认 200ms
	// BudgetRatio / BudgetBurst 重试预算（注册到 Governor，服务内所有协议共享），
	// 默认 0.1 / 20；BudgetRatio 为负数表示不限制。
	BudgetRatio float64
	BudgetBurst float64
	BackupDelay time.Duration // >0 时启用 backup request：首个请求超过该时间未返回则向另一实例再发一次
	// RetryIf 自定义重试判定（如根据响应体中的业务状态），返回 RetryDefault 时使用内置规则。
	// 单个请求可用 Request.RetryIf 覆盖。
	RetryIf RetryFunc
	// BackoffFunc 自定义退避：attempt 为已完成的尝试次数（从 1 开始），resp / err 为上一次结果。
	// 返回负数时使用内置指数退避；返回 0 表示立即重试。内置 RespectRetryAfter 遵守 Retry-After 头。
	BackoffFunc func(attempt int, resp *Response, err error) time.Duration
}

// DegradeTrigger 自动降级触发条件（位掩码）。
type DegradeTrigger uint16

const (
	TriggerRateLimited   DegradeTrigger = 1 << iota // 被限流（QPS 或并发）
	TriggerBreakerOpen                              // 服务级熔断打开
	TriggerNoInstance                               // 没有可用实例
	TriggerTimeout                                  // 超时
	TriggerError                                    // 其它错误（连接失败等）
	TriggerFailureStatus                            // 下游返回失败响应（IsFailureStatus 或 FailureIf）

	TriggerDefault = TriggerRateLimited | TriggerBreakerOpen | TriggerNoInstance | TriggerTimeout | TriggerError
	TriggerAll     = TriggerDefault | TriggerFailureStatus
)

// FallbackFunc 降级回调，cause 是触发降级的原因。
type FallbackFunc func(ctx context.Context, req *Request, cause error) (*Response, error)

// DegradeConfig 降级配置。触发后按 Request.Fallback（含响应类型的 Degrade 方法）-> Fallback ->
// StaleCache -> Static 的顺序兜底，全部未命中时返回原始错误。
type DegradeConfig struct {
	Triggers DegradeTrigger // 默认 TriggerDefault
	// DegradeIf 自定义是否降级（只在请求失败时调用），返回 DegradeDefault 时按 Triggers 判定。
	// 单个请求可用 Request.DegradeIf 覆盖。
	DegradeIf      DegradeFunc
	Fallback       FallbackFunc
	StaleCacheTTL  time.Duration // >0 时缓存 GET/HEAD 成功响应，降级时返回不超过 TTL 的旧响应
	StaleCacheSize int           // 缓存条目上限，默认 1024
	Static         *Response     // 固定兜底响应
}

// core 提取治理部分，注册到 Governor。
func (c ServiceConfig) core() govern.ServiceConfig {
	return govern.ServiceConfig{
		Name:             c.Name,
		Scheme:           c.Scheme,
		Instances:        c.Instances,
		DynamicInstances: c.DynamicInstances,
		InstanceUpdate:   c.InstanceUpdate,
		Balancer:         c.Balancer,
		RateLimit:        c.RateLimit,
		InstanceBreaker:  c.InstanceBreaker,
		ServiceBreaker:   c.ServiceBreaker,
		Protection:       c.Protection,
		RetryBudget:      govern.RetryBudgetConfig{Ratio: c.Retry.BudgetRatio, Burst: c.Retry.BudgetBurst},
	}
}

// normalize 填充 HTTP 部分的默认值（治理部分的默认值由 Governor 填充）。
func (c ServiceConfig) normalize() (ServiceConfig, error) {
	if c.Name == "" {
		return c, errors.New("httpc: service name is required")
	}
	if c.IsFailureStatus == nil {
		c.IsFailureStatus = func(code int) bool { return code >= 500 }
	}
	if c.MaxResponseBytes <= 0 {
		c.MaxResponseBytes = 32 << 20
	}
	if c.Codec == nil {
		c.Codec = JSONCodec
	}

	t := &c.Timeout
	if t.Total <= 0 {
		t.Total = 3 * time.Second
	}
	if t.Attempt <= 0 || t.Attempt > t.Total {
		t.Attempt = t.Total
	}

	r := &c.Retry
	if r.MaxAttempts <= 0 {
		r.MaxAttempts = 2
	}
	if r.RetryOnStatus == nil {
		r.RetryOnStatus = []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout}
	}
	if r.Backoff <= 0 {
		r.Backoff = 10 * time.Millisecond
	}
	if r.MaxBackoff < r.Backoff {
		r.MaxBackoff = max(200*time.Millisecond, r.Backoff)
	}

	if c.Degrade != nil {
		d := *c.Degrade
		if d.Triggers == 0 {
			d.Triggers = TriggerDefault
		}
		if d.StaleCacheSize <= 0 {
			d.StaleCacheSize = 1024
		}
		c.Degrade = &d
	}
	c.Interceptors = append([]Interceptor(nil), c.Interceptors...)
	c.AttemptInterceptors = append([]Interceptor(nil), c.AttemptInterceptors...)
	c.DefaultHeader = c.DefaultHeader.Clone()
	return c, nil
}
