package httpc

import "github.com/ai-12345678/servclient/govern"

// 以下为治理核心（govern）类型、函数与错误的别名，便于只使用 HTTP 的调用方只导入 httpc 一个包。
// 它们与 govern 中的同名标识完全相同（errors.Is / 类型断言均可互通）。

type (
	Governor              = govern.Governor
	InstanceConfig        = govern.InstanceConfig
	RateLimitConfig       = govern.RateLimitConfig
	AdaptiveConfig        = govern.AdaptiveConfig
	InstanceBreakerConfig = govern.InstanceBreakerConfig
	ServiceBreakerConfig  = govern.ServiceBreakerConfig
	ProtectionConfig      = govern.ProtectionConfig
	InstanceUpdateConfig  = govern.InstanceUpdateConfig
	UpdateResult          = govern.UpdateResult
	RetainedInstances     = govern.RetainedInstances
	RetainedInstance      = govern.RetainedInstance

	Balancer           = govern.Balancer
	RetryAwareBalancer = govern.RetryAwareBalancer
	PickInfo           = govern.PickInfo
	Instance           = govern.Instance
	CallInfo           = govern.CallInfo

	Limiter            = govern.Limiter
	LimiterFunc        = govern.LimiterFunc
	KeyedLimiterOption = govern.KeyedLimiterOption

	Feature        = govern.Feature
	Event          = govern.Event
	EventType      = govern.EventType
	DisableOptions = govern.DisableOptions
	ManualMode     = govern.ManualMode
	ManualOffInfo  = govern.ManualOffInfo
	InstanceState  = govern.InstanceState
	InstanceStats  = govern.InstanceStats
	Health         = govern.Health
)

var (
	NewP2C                = govern.NewP2C
	NewRoundRobin         = govern.NewRoundRobin
	NewWeightedRandom     = govern.NewWeightedRandom
	NewWeightedRoundRobin = govern.NewWeightedRoundRobin
	PreferOtherTag        = govern.PreferOtherTag
	NewKeyedLimiter       = govern.NewKeyedLimiter
	WithKeyRate           = govern.WithKeyRate
	WithMaxKeys           = govern.WithMaxKeys

	IsTimeout  = govern.IsTimeout
	IsLimited  = govern.IsLimited
	IsFastFail = govern.IsFastFail

	ErrServiceNotFound      = govern.ErrServiceNotFound
	ErrServiceExists        = govern.ErrServiceExists
	ErrInstanceNotFound     = govern.ErrInstanceNotFound
	ErrNoAvailableInstance  = govern.ErrNoAvailableInstance
	ErrRateLimited          = govern.ErrRateLimited
	ErrConcurrencyLimited   = govern.ErrConcurrencyLimited
	ErrInstanceOverloaded   = govern.ErrInstanceOverloaded
	ErrServiceBreakerOpen   = govern.ErrServiceBreakerOpen
	ErrManualDegrade        = govern.ErrManualDegrade
	ErrOffRatioExceeded     = govern.ErrOffRatioExceeded
	ErrUnknownFeature       = govern.ErrUnknownFeature
	ErrFeatureNotConfigured = govern.ErrFeatureNotConfigured
)

const (
	DefaultWeight = govern.DefaultWeight

	FeatureInstanceBreaker     = govern.FeatureInstanceBreaker
	FeatureServiceBreaker      = govern.FeatureServiceBreaker
	FeatureRateLimit           = govern.FeatureRateLimit
	FeatureConcurrencyLimit    = govern.FeatureConcurrencyLimit
	FeatureInstanceConcurrency = govern.FeatureInstanceConcurrency
	FeatureRetry               = govern.FeatureRetry
	FeatureDegrade             = govern.FeatureDegrade
	FeatureCustomLimit         = govern.FeatureCustomLimit
	// FeatureStaleCache 是 httpc 注册到 Governor 的扩展能力：降级兜底用的过期缓存。
	FeatureStaleCache govern.Feature = "stale_cache"

	ModeHard  = govern.ModeHard
	ModeDrain = govern.ModeDrain

	StateAvailable  = govern.StateAvailable
	StateDraining   = govern.StateDraining
	StateDisabled   = govern.StateDisabled
	StateIsolated   = govern.StateIsolated
	StateZeroWeight = govern.StateZeroWeight

	EventInstanceIsolated   = govern.EventInstanceIsolated
	EventInstanceRecovered  = govern.EventInstanceRecovered
	EventInstanceDisabled   = govern.EventInstanceDisabled
	EventInstanceEnabled    = govern.EventInstanceEnabled
	EventWeightChanged      = govern.EventWeightChanged
	EventPanicModeOn        = govern.EventPanicModeOn
	EventPanicModeOff       = govern.EventPanicModeOff
	EventBreakerStateChange = govern.EventBreakerStateChange
	EventDegradeSwitch      = govern.EventDegradeSwitch
	EventFeatureSwitch      = govern.EventFeatureSwitch
	EventInstancesUpdated   = govern.EventInstancesUpdated
	EventInstancesRetained  = govern.EventInstancesRetained
)

// AllFeatures httpc 服务可开关的全部能力：govern 内置能力 + httpc 的 stale_cache。
var AllFeatures = append(append([]Feature(nil), govern.BuiltinFeatures...), FeatureStaleCache)
