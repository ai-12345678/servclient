package config

import (
	"fmt"
	"time"
)

// Duration TOML 中的时长，写成字符串：如 "500ms"、"3s"、"1m30s"；负数用于「关闭」语义（如 warmup = "-1s"）。
type Duration time.Duration

// UnmarshalText 实现 encoding.TextUnmarshaler。
func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(string(b))
	if err != nil {
		return fmt.Errorf("invalid duration %q (use e.g. \"500ms\", \"3s\", \"1m\")", string(b))
	}
	*d = Duration(v)
	return nil
}

func (d *Duration) value() time.Duration {
	if d == nil {
		return 0
	}
	return time.Duration(*d)
}

// fileSpec 一个 TOML 文件（一个服务）的结构。字段说明见 README / CLAUDE.md 与 examples/config/services。
type fileSpec struct {
	Name      string   `toml:"name"`      // 服务名，默认取文件名（不含 .toml）
	Scheme    string   `toml:"scheme"`    // http / https，默认 http
	Protocols []string `toml:"protocols"` // http / ws；不写时：有 [ws] 段则启用 ws，没有 [ws] 段或有 [http] 段则启用 http

	Instances []instanceSpec `toml:"instances"`
	// Discovery 服务发现地址 "名字://target"（如 "dns://asr.internal:443"、"file:///etc/app/asr.json"），
	// 名字在 Registry 中查找（内置 dns / file）。设置后 [[instances]] 可省略（作为初始列表），需要 Targets.Syncer。
	Discovery string `toml:"discovery"`
	// DynamicInstances 允许 [[instances]] 为空（实例由代码 SetInstances / 服务发现注入）；设置 discovery 时自动为 true。
	DynamicInstances bool                `toml:"dynamic_instances"`
	InstanceUpdate   *instanceUpdateSpec `toml:"instance_update"`

	Balancer        *balancerSpec        `toml:"balancer"`
	RateLimit       *rateLimitSpec       `toml:"rate_limit"`
	InstanceBreaker *instanceBreakerSpec `toml:"instance_breaker"`
	ServiceBreaker  *serviceBreakerSpec  `toml:"service_breaker"` // 出现即启用服务熔断
	Protection      *protectionSpec      `toml:"protection"`
	RetryBudget     *retryBudgetSpec     `toml:"retry_budget"`

	HTTP *httpSpec `toml:"http"`
	WS   *wsSpec   `toml:"ws"`
}

type instanceSpec struct {
	Addr   string            `toml:"addr"`
	Weight int               `toml:"weight"`
	Tags   map[string]string `toml:"tags"`
}

type balancerSpec struct {
	Type           string `toml:"type"`             // p2c（默认）/ round_robin / weighted_round_robin / weighted_random / Registry 中注册的名字
	PreferOtherTag string `toml:"prefer_other_tag"` // 重试时优先换该标签（如 "idc"）
}

type rateLimitSpec struct {
	QPS                    float64       `toml:"qps"`
	Burst                  int           `toml:"burst"`
	MaxConcurrency         int           `toml:"max_concurrency"`
	InstanceMaxConcurrency int           `toml:"instance_max_concurrency"`
	Adaptive               *adaptiveSpec `toml:"adaptive"` // 出现即启用自适应并发（忽略 max_concurrency）
	Keyed                  []keyedSpec   `toml:"keyed"`    // 按 key 分桶的自定义限流（可多条）
	Limiters               []string      `toml:"limiters"` // Registry 中注册的自定义限流（按顺序，在 keyed 之后）
}

type adaptiveSpec struct {
	InitialLimit      int       `toml:"initial_limit"`
	MinLimit          int       `toml:"min_limit"`
	MaxLimit          int       `toml:"max_limit"`
	Alpha             float64   `toml:"alpha"`
	SampleWindow      *Duration `toml:"sample_window"`
	MinSamples        int       `toml:"min_samples"`
	RemeasureInterval *Duration `toml:"remeasure_interval"`
}

type keyedSpec struct {
	// Key 分桶依据：limit_key（默认，Request.LimitKey / DialRequest.LimitKey）、path、method、header:<名称>
	Key       string                   `toml:"key"`
	QPS       float64                  `toml:"qps"`
	Burst     int                      `toml:"burst"`
	MaxKeys   int                      `toml:"max_keys"`
	Overrides map[string]keyedRateSpec `toml:"overrides"` // 特定 key 的速率，如 vip = { qps = 1000, burst = 100 }
}

type keyedRateSpec struct {
	QPS   float64 `toml:"qps"`
	Burst int     `toml:"burst"`
}

type instanceBreakerSpec struct {
	Disabled            bool      `toml:"disabled"`
	ConsecutiveFailures int       `toml:"consecutive_failures"`
	ShortWindow         int       `toml:"short_window"`
	ShortErrRate        float64   `toml:"short_err_rate"`
	LongWindow          int       `toml:"long_window"`
	LongErrRate         float64   `toml:"long_err_rate"`
	MinIsolation        *Duration `toml:"min_isolation"`
	MaxIsolation        *Duration `toml:"max_isolation"`
}

type serviceBreakerSpec struct {
	Window            *Duration `toml:"window"`
	Buckets           int       `toml:"buckets"`
	MinRequests       int       `toml:"min_requests"`
	ErrRate           float64   `toml:"err_rate"`
	SlowCallThreshold *Duration `toml:"slow_call_threshold"`
	OpenDuration      *Duration `toml:"open_duration"`
	HalfOpenRequests  int       `toml:"half_open_requests"`
}

type protectionSpec struct {
	MaxOffRatio       float64   `toml:"max_off_ratio"`
	PanicThreshold    float64   `toml:"panic_threshold"`
	Warmup            *Duration `toml:"warmup"`
	DefaultDisableTTL *Duration `toml:"default_disable_ttl"`
}

type instanceUpdateSpec struct {
	MaxShrinkRatio float64   `toml:"max_shrink_ratio"`
	ShrinkConfirm  *Duration `toml:"shrink_confirm"`
	MinInstances   int       `toml:"min_instances"`
	AllowEmpty     bool      `toml:"allow_empty"`
	Tombstone      *Duration `toml:"tombstone"`
	SkipWarmup     bool      `toml:"skip_warmup"`
}

type retryBudgetSpec struct {
	Ratio float64 `toml:"ratio"`
	Burst float64 `toml:"burst"`
}

// ---------------------------------------------------------------------------

type httpSpec struct {
	Timeout             *Duration         `toml:"timeout"`
	AttemptTimeout      *Duration         `toml:"attempt_timeout"`
	MaxResponseBytes    int64             `toml:"max_response_bytes"`
	Codec               string            `toml:"codec"` // json（默认）/ xml / form / raw
	Header              map[string]string `toml:"header"`
	FailureStatusMin    int               `toml:"failure_status_min"`   // >= 该值算失败，默认 500
	FailureStatusCodes  []int             `toml:"failure_status_codes"` // 额外算失败的状态码，如 [429]
	FailureIf           string            `toml:"failure_if"`           // Registry 中注册的 FailureIf
	FailureRules        []ruleSpec        `toml:"failure_rules"`        // 声明式失败判定（优先于 failure_if）
	Interceptors        []string          `toml:"interceptors"`         // Registry 中注册的调用级拦截器（按顺序）
	AttemptInterceptors []string          `toml:"attempt_interceptors"` // Registry 中注册的尝试级拦截器（按顺序）
	Retry               *httpRetrySpec    `toml:"retry"`
	Degrade             *httpDegradeSpec  `toml:"degrade"`
}

type httpRetrySpec struct {
	MaxAttempts        int        `toml:"max_attempts"`
	RetryOnStatus      *[]int     `toml:"retry_on_status"` // 写 [] 表示状态码都不重试
	RetryNonIdempotent bool       `toml:"retry_non_idempotent"`
	Backoff            *Duration  `toml:"backoff"`
	MaxBackoff         *Duration  `toml:"max_backoff"`
	BackupDelay        *Duration  `toml:"backup_delay"`
	RespectRetryAfter  *Duration  `toml:"respect_retry_after"` // 遵守 Retry-After，值为最长等待
	BackoffFunc        string     `toml:"backoff_func"`        // Registry 中注册的退避函数（与 respect_retry_after 二选一）
	RetryIf            string     `toml:"retry_if"`            // Registry 中注册的 RetryIf
	Rules              []ruleSpec `toml:"rules"`               // 声明式重试判定（优先于 retry_if）
}

type httpDegradeSpec struct {
	// Triggers 触发条件：default（默认）/ all，或任意组合
	// rate_limited / breaker_open / no_instance / timeout / error / failure_status
	Triggers        []string    `toml:"triggers"`
	StaleCacheTTL   *Duration   `toml:"stale_cache_ttl"`
	StaleCacheSize  int         `toml:"stale_cache_size"`
	Static          *staticSpec `toml:"static"`
	DegradeIf       string      `toml:"degrade_if"`       // Registry 中注册的 DegradeIf
	SkipPaths       []string    `toml:"skip_paths"`       // 这些路径前缀不降级（如支付接口）
	OnlyPaths       []string    `toml:"only_paths"`       // 只有这些路径前缀才降级
	Fallback        string      `toml:"fallback"`         // Registry 中注册的降级回调
	FallbackService string      `toml:"fallback_service"` // 降级到另一个 HTTP 服务（同路径、同请求转发），与 fallback 二选一
}

type staticSpec struct {
	Status int               `toml:"status"` // 默认 200
	Body   string            `toml:"body"`
	Header map[string]string `toml:"header"`
}

// ---------------------------------------------------------------------------

type wsSpec struct {
	Scheme            string            `toml:"scheme"` // ws / wss，默认按服务 scheme 推导
	Path              string            `toml:"path"`
	Header            map[string]string `toml:"header"`
	Subprotocols      []string          `toml:"subprotocols"`
	FailureCloseCodes []int             `toml:"failure_close_codes"` // 计入熔断的关闭码，默认 [1011, 1013, 1014]
	Dial              *wsDialSpec       `toml:"dial"`
	Read              *wsReadSpec       `toml:"read"`
	Write             *wsWriteSpec      `toml:"write"`
	KeepAlive         *wsKeepAliveSpec  `toml:"keepalive"`
	Session           *wsSessionSpec    `toml:"session"`
	BeforeDial        []string          `toml:"before_dial"`      // Registry 中注册的握手前回调（按顺序）
	Fallback          string            `toml:"fallback"`         // Registry 中注册的 ws 降级回调
	FallbackService   string            `toml:"fallback_service"` // 降级到另一个 ws 服务（同参数建连），与 fallback 二选一
}

type wsDialSpec struct {
	HandshakeTimeout *Duration `toml:"handshake_timeout"`
	MaxAttempts      int       `toml:"max_attempts"`
	Backoff          *Duration `toml:"backoff"`
	MaxBackoff       *Duration `toml:"max_backoff"`
	RetryOnStatus    *[]int    `toml:"retry_on_status"`
}

type wsReadSpec struct {
	IdleTimeout         *Duration `toml:"idle_timeout"`
	FirstMessageTimeout *Duration `toml:"first_message_timeout"`
	MaxMessageSize      int64     `toml:"max_message_size"`
}

type wsWriteSpec struct {
	Timeout *Duration `toml:"timeout"`
}

type wsKeepAliveSpec struct {
	Interval *Duration `toml:"interval"` // 负数关闭心跳
	Timeout  *Duration `toml:"timeout"`
}

type wsSessionSpec struct {
	MaxDuration   *Duration `toml:"max_duration"`
	CloseTimeout  *Duration `toml:"close_timeout"`
	MaxReconnects int       `toml:"max_reconnects"`
}
