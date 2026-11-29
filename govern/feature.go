package govern

import (
	"errors"
	"fmt"
	"sync/atomic"
)

// Feature 可在运行时开关的治理能力。
type Feature string

// 内置能力。协议客户端可通过 Service.RegisterFeature 注册扩展能力（如 httpc 的 stale_cache）。
const (
	FeatureInstanceBreaker     Feature = "instance_breaker"     // 实例级熔断
	FeatureServiceBreaker      Feature = "service_breaker"      // 服务级熔断
	FeatureRateLimit           Feature = "rate_limit"           // 服务级 QPS 限流
	FeatureConcurrencyLimit    Feature = "concurrency_limit"    // 服务级并发限流（固定或自适应）
	FeatureInstanceConcurrency Feature = "instance_concurrency" // 单实例并发上限
	FeatureRetry               Feature = "retry"                // 重试、backup request、重连（Lease.AllowRetry）
	FeatureDegrade             Feature = "degrade"              // 自动降级（手动降级用 SetDegrade，不受此开关影响）
	FeatureCustomLimit         Feature = "custom_limit"         // 自定义限流规则（RateLimit.Custom）
)

// BuiltinFeatures 所有内置能力。
var BuiltinFeatures = []Feature{
	FeatureInstanceBreaker, FeatureServiceBreaker, FeatureRateLimit, FeatureConcurrencyLimit,
	FeatureInstanceConcurrency, FeatureRetry, FeatureDegrade, FeatureCustomLimit,
}

var (
	ErrUnknownFeature = errors.New("govern: unknown feature")
	// ErrFeatureNotConfigured 打开一个缺少必要参数的能力（如未配置 QPS 的限流）。
	ErrFeatureNotConfigured = errors.New("govern: feature not configured")
)

// switches 各能力的运行时开关。实例熔断的开关在每个 Instance 上（Instance.breakerOn）。
type switches struct {
	serviceBreaker      atomic.Bool
	rateLimit           atomic.Bool
	concurrencyLimit    atomic.Bool
	instanceConcurrency atomic.Bool
	retry               atomic.Bool
	degrade             atomic.Bool
	customLimit         atomic.Bool
}

// SetFeature 运行时打开 / 关闭某项治理能力，立即生效，无需重新注册服务。
//
//   - 参数（阈值、QPS 等）来自 ServiceConfig；开关只决定是否生效。
//   - 打开 rate_limit / concurrency_limit / instance_concurrency / custom_limit 需要已配置对应参数，
//     否则返回 ErrFeatureNotConfigured；instance_breaker / service_breaker / retry / degrade 未配置时使用默认参数。
//   - 关闭熔断会清除熔断状态（隔离的实例立即恢复、服务熔断回到 closed），再次打开时重新统计。
//   - 关闭限流时，已获得许可的在途调用仍正常归还名额。
func (g *Governor) SetFeature(service string, f Feature, on bool) error {
	s, err := g.Service(service)
	if err != nil {
		return err
	}
	if on {
		if err := s.featureConfigured(f); err != nil {
			return err
		}
	}
	var prev bool
	switch f {
	case FeatureInstanceBreaker:
		prev = s.featureOn(f)
		s.cluster.setInstanceBreaker(on)
	case FeatureServiceBreaker:
		prev = s.sw.serviceBreaker.Swap(on)
		if prev != on {
			s.breaker.reset()
		}
	case FeatureRateLimit:
		prev = s.sw.rateLimit.Swap(on)
	case FeatureConcurrencyLimit:
		prev = s.sw.concurrencyLimit.Swap(on)
	case FeatureInstanceConcurrency:
		prev = s.sw.instanceConcurrency.Swap(on)
	case FeatureRetry:
		prev = s.sw.retry.Swap(on)
	case FeatureDegrade:
		prev = s.sw.degrade.Swap(on)
	case FeatureCustomLimit:
		prev = s.sw.customLimit.Swap(on)
	default:
		h, ok := s.extFeature(f)
		if !ok {
			return fmt.Errorf("%w: %q", ErrUnknownFeature, f)
		}
		prev = h.Get()
		h.Set(on)
	}
	if prev != on {
		g.emit(Event{Service: service, Type: EventFeatureSwitch, Detail: fmt.Sprintf("%s=%v", f, on)})
	}
	return nil
}

// Features 返回服务各能力（含扩展能力）当前的开关状态。
func (g *Governor) Features(service string) (map[Feature]bool, error) {
	s, err := g.Service(service)
	if err != nil {
		return nil, err
	}
	return s.features(), nil
}

// CheckFeatures 校验一组开关操作是否都合法（未知能力、打开未配置的能力），不做任何修改。
// Admin 批量切换用它实现全有或全无。
func (g *Governor) CheckFeatures(service string, changes map[Feature]bool) error {
	s, err := g.Service(service)
	if err != nil {
		return err
	}
	for f, on := range changes {
		if !s.knownFeature(f) {
			return fmt.Errorf("%w: %q", ErrUnknownFeature, f)
		}
		if on {
			if err := s.featureConfigured(f); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) features() map[Feature]bool {
	m := make(map[Feature]bool, len(BuiltinFeatures)+len(s.extFeatO))
	for _, f := range BuiltinFeatures {
		m[f] = s.featureOn(f)
	}
	s.extMu.RLock()
	for f, h := range s.extFeat {
		m[f] = h.Get()
	}
	s.extMu.RUnlock()
	return m
}

func (s *Service) builtinFeature(f Feature) bool {
	for _, b := range BuiltinFeatures {
		if b == f {
			return true
		}
	}
	return false
}

func (s *Service) extFeature(f Feature) (FeatureHandler, bool) {
	s.extMu.RLock()
	defer s.extMu.RUnlock()
	h, ok := s.extFeat[f]
	return h, ok
}

func (s *Service) knownFeature(f Feature) bool {
	if s.builtinFeature(f) {
		return true
	}
	_, ok := s.extFeature(f)
	return ok
}

func (s *Service) featureOn(f Feature) bool {
	switch f {
	case FeatureInstanceBreaker:
		for _, ins := range s.cluster.instances {
			if ins.breakerOn.Load() {
				return true
			}
		}
		return false
	case FeatureServiceBreaker:
		return s.sw.serviceBreaker.Load()
	case FeatureRateLimit:
		return s.sw.rateLimit.Load()
	case FeatureConcurrencyLimit:
		return s.sw.concurrencyLimit.Load()
	case FeatureInstanceConcurrency:
		return s.sw.instanceConcurrency.Load()
	case FeatureRetry:
		return s.sw.retry.Load()
	case FeatureDegrade:
		return s.sw.degrade.Load()
	case FeatureCustomLimit:
		return s.sw.customLimit.Load()
	}
	if h, ok := s.extFeature(f); ok {
		return h.Get()
	}
	return false
}

func (s *Service) featureConfigured(f Feature) error {
	missing := ""
	switch f {
	case FeatureInstanceBreaker, FeatureServiceBreaker, FeatureRetry, FeatureDegrade:
	case FeatureRateLimit:
		if s.bucket == nil {
			missing = "RateLimit.QPS"
		}
	case FeatureConcurrencyLimit:
		if s.conc == nil {
			missing = "RateLimit.MaxConcurrency or RateLimit.Adaptive"
		}
	case FeatureInstanceConcurrency:
		if s.cfg.RateLimit.InstanceMaxConcurrency <= 0 {
			missing = "RateLimit.InstanceMaxConcurrency"
		}
	case FeatureCustomLimit:
		if len(s.cfg.RateLimit.Custom) == 0 {
			missing = "RateLimit.Custom"
		}
	default:
		h, ok := s.extFeature(f)
		if !ok {
			return fmt.Errorf("%w: %q", ErrUnknownFeature, f)
		}
		if h.Configured != nil && !h.Configured() {
			missing = "protocol-specific configuration"
		}
	}
	if missing != "" {
		return fmt.Errorf("%w: %s requires %s", ErrFeatureNotConfigured, f, missing)
	}
	return nil
}
