package govern

import (
	"errors"
	"fmt"
	"time"
)

// DefaultWeight 是实例未配置权重时的默认权重。
const DefaultWeight = 100

// ServiceConfig 一个下游服务的治理配置（与协议无关）。零值字段会被填充为默认值；
// 需要关闭某项能力时按各字段注释设置负数或 Disabled。协议相关配置（超时、重试次数、降级兜底等）
// 由 httpc / ws 等协议客户端各自配置。
type ServiceConfig struct {
	Name      string
	Scheme    string // 默认 "http"；ws 包据此推导 ws / wss
	Instances []InstanceConfig

	// Balancer 负载均衡器，默认 NewP2C()。
	Balancer Balancer

	RateLimit       RateLimitConfig
	InstanceBreaker InstanceBreakerConfig
	ServiceBreaker  *ServiceBreakerConfig // nil 表示初始不启用服务级熔断（可运行时打开）
	Protection      ProtectionConfig
	RetryBudget     RetryBudgetConfig
}

// InstanceConfig 描述一个静态实例。
type InstanceConfig struct {
	Addr   string            // host:port
	Weight int               // 默认 DefaultWeight
	Tags   map[string]string // 例如 {"idc": "bj", "version": "v2"}，用于按标签摘除 / 负载均衡
}

// RateLimitConfig 限流配置。对长连接（WebSocket）而言，并发即「并发会话数」，QPS 即「建连速率」。
type RateLimitConfig struct {
	QPS                    float64         // 服务级 QPS 上限（令牌桶），0 表示不限制
	Burst                  int             // 令牌桶容量，默认 max(1, QPS/10)
	MaxConcurrency         int             // 服务级最大并发，0 表示不限制
	Adaptive               *AdaptiveConfig // 非 nil 时使用自适应并发限流，并忽略 MaxConcurrency
	InstanceMaxConcurrency int             // 单实例最大并发，0 表示不限制
	// Custom 自定义限流规则，按顺序执行、全部放行才继续（见 Limiter）。
	// 内置实现：NewKeyedLimiter（按用户 / 租户 / 路径分桶限流）。
	Custom []Limiter
}

// AdaptiveConfig 自适应并发限流配置（参考 brpc auto concurrency limiter）：
// limit = maxQPS * ((2+Alpha) * noLoadLatency - avgLatency)
type AdaptiveConfig struct {
	InitialLimit      int           // 默认 40
	MinLimit          int           // 默认 10
	MaxLimit          int           // 默认 2000
	Alpha             float64       // 可接受的延迟上涨比例，默认 0.3
	SampleWindow      time.Duration // 采样窗口，默认 1s
	MinSamples        int           // 窗口内最少样本数，默认 50
	RemeasureInterval time.Duration // 重新测量空载延迟的周期，默认 30s
}

// InstanceBreakerConfig 实例级熔断（参考 brpc CircuitBreaker）。
// 实例被隔离后从负载均衡中剔除；隔离到期后以慢启动方式恢复，
// 若短期内再次被隔离，隔离时长翻倍，直到 MaxIsolation。
type InstanceBreakerConfig struct {
	Disabled            bool          // 初始关闭（可运行时打开）
	ConsecutiveFailures int           // 连续失败 N 次立即隔离，默认 5；负数关闭
	ShortWindow         int           // 短窗口 EMA 样本数，默认 50；负数关闭
	ShortErrRate        float64       // 短窗口错误率阈值，默认 0.5
	LongWindow          int           // 长窗口 EMA 样本数，默认 500；负数关闭
	LongErrRate         float64       // 长窗口错误率阈值，默认 0.2
	MinIsolation        time.Duration // 最短隔离时间，默认 500ms
	MaxIsolation        time.Duration // 最长隔离时间，默认 30s
}

// ServiceBreakerConfig 服务级熔断，三态：Closed -> Open -> HalfOpen。
type ServiceBreakerConfig struct {
	Window            time.Duration // 统计窗口，默认 10s
	Buckets           int           // 窗口分桶数，默认 10
	MinRequests       int           // 窗口内最少请求数，默认 20
	ErrRate           float64       // 错误率阈值，默认 0.5
	SlowCallThreshold time.Duration // >0 时把耗时超过该值的调用也算作失败（仅 Lease.Complete 上报的调用）
	OpenDuration      time.Duration // Open 持续时间，默认 5s
	HalfOpenRequests  int           // HalfOpen 状态放行的探测请求数，默认 3，全部成功才关闭
}

// ProtectionConfig 治理保护，防止治理本身导致整体不可用。
type ProtectionConfig struct {
	// MaxOffRatio 人工摘除 + 熔断隔离的实例占比上限，超过时拒绝人工摘除（Force 可绕过）。默认 0.5，负数不限制。
	MaxOffRatio float64
	// PanicThreshold 健康实例占比低于该值时进入 panic 模式：忽略熔断隔离，在所有未人工摘除的实例间分发。
	// 默认 0.3，负数关闭。
	PanicThreshold float64
	// Warmup 实例恢复（熔断恢复、人工恢复）后的慢启动时长（有效权重从 10% 线性升到 100%），默认 60s，负数关闭。
	Warmup time.Duration
	// DefaultDisableTTL 人工摘除未指定 TTL 时的默认过期时间，默认 24h，负数表示永不过期。
	DefaultDisableTTL time.Duration
}

// RetryBudgetConfig 重试预算（服务级，所有协议共享）：每个逻辑调用存入 Ratio 个令牌，
// 每次重试 / backup / 重连消耗 1 个，防止下游故障时重试放大流量。
type RetryBudgetConfig struct {
	Ratio float64 // 默认 0.1；负数表示不限制
	Burst float64 // 令牌上限（也是初始值），默认 20
}

// normalize 填充默认值并校验。
func (c ServiceConfig) normalize() (ServiceConfig, error) {
	if c.Name == "" {
		return c, errors.New("govern: service name is required")
	}
	if len(c.Instances) == 0 {
		return c, fmt.Errorf("govern: service %q has no instances", c.Name)
	}
	seen := make(map[string]bool, len(c.Instances))
	insts := make([]InstanceConfig, len(c.Instances))
	for i, in := range c.Instances {
		if in.Addr == "" {
			return c, fmt.Errorf("govern: service %q: instance %d has empty addr", c.Name, i)
		}
		if seen[in.Addr] {
			return c, fmt.Errorf("govern: service %q: duplicate instance %s", c.Name, in.Addr)
		}
		seen[in.Addr] = true
		if in.Weight < 0 {
			return c, fmt.Errorf("govern: service %q: instance %s has negative weight", c.Name, in.Addr)
		}
		if in.Weight == 0 {
			in.Weight = DefaultWeight
		}
		insts[i] = in
	}
	c.Instances = insts

	if c.Scheme == "" {
		c.Scheme = "http"
	}
	if c.Balancer == nil {
		c.Balancer = NewP2C()
	}

	rl := &c.RateLimit
	if rl.QPS > 0 && rl.Burst <= 0 {
		rl.Burst = max(1, int(rl.QPS/10))
	}
	if rl.Adaptive != nil {
		a := *rl.Adaptive
		if a.InitialLimit <= 0 {
			a.InitialLimit = 40
		}
		if a.MinLimit <= 0 {
			a.MinLimit = 10
		}
		if a.MaxLimit <= 0 {
			a.MaxLimit = 2000
		}
		if a.MaxLimit < a.MinLimit {
			a.MaxLimit = a.MinLimit
		}
		a.InitialLimit = min(max(a.InitialLimit, a.MinLimit), a.MaxLimit)
		if a.Alpha <= 0 {
			a.Alpha = 0.3
		}
		if a.SampleWindow <= 0 {
			a.SampleWindow = time.Second
		}
		if a.MinSamples <= 0 {
			a.MinSamples = 50
		}
		if a.RemeasureInterval <= 0 {
			a.RemeasureInterval = 30 * time.Second
		}
		rl.Adaptive = &a
	}
	rl.Custom = append([]Limiter(nil), rl.Custom...)

	b := &c.InstanceBreaker
	if b.ConsecutiveFailures == 0 {
		b.ConsecutiveFailures = 5
	}
	if b.ShortWindow == 0 {
		b.ShortWindow = 50
	}
	if b.ShortErrRate <= 0 {
		b.ShortErrRate = 0.5
	}
	if b.LongWindow == 0 {
		b.LongWindow = 500
	}
	if b.LongErrRate <= 0 {
		b.LongErrRate = 0.2
	}
	if b.MinIsolation <= 0 {
		b.MinIsolation = 500 * time.Millisecond
	}
	if b.MaxIsolation < b.MinIsolation {
		b.MaxIsolation = max(30*time.Second, b.MinIsolation)
	}

	if c.ServiceBreaker != nil {
		sb := serviceBreakerDefaults(*c.ServiceBreaker)
		c.ServiceBreaker = &sb
	}

	p := &c.Protection
	if p.MaxOffRatio == 0 {
		p.MaxOffRatio = 0.5
	}
	if p.PanicThreshold == 0 {
		p.PanicThreshold = 0.3
	}
	if p.Warmup == 0 {
		p.Warmup = 60 * time.Second
	}
	if p.DefaultDisableTTL == 0 {
		p.DefaultDisableTTL = 24 * time.Hour
	}

	rb := &c.RetryBudget
	if rb.Ratio == 0 {
		rb.Ratio = 0.1
	}
	if rb.Burst <= 0 {
		rb.Burst = 20
	}
	return c, nil
}

func serviceBreakerDefaults(sb ServiceBreakerConfig) ServiceBreakerConfig {
	if sb.Window <= 0 {
		sb.Window = 10 * time.Second
	}
	if sb.Buckets <= 0 {
		sb.Buckets = 10
	}
	if sb.MinRequests <= 0 {
		sb.MinRequests = 20
	}
	if sb.ErrRate <= 0 {
		sb.ErrRate = 0.5
	}
	if sb.OpenDuration <= 0 {
		sb.OpenDuration = 5 * time.Second
	}
	if sb.HalfOpenRequests <= 0 {
		sb.HalfOpenRequests = 3
	}
	return sb
}
