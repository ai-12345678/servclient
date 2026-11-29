package govern

import (
	"math"
	"sync/atomic"
	"time"
)

// 单调时钟：所有治理判断使用单调时间，避免系统时间跳变影响隔离、TTL 等计算。
var monoBase = time.Now()

func monoNow() int64               { return int64(time.Since(monoBase)) }
func monoToTime(m int64) time.Time { return monoBase.Add(time.Duration(m)) }
func monoToTimePtr(m int64) *time.Time {
	if m <= 0 {
		return nil
	}
	t := monoToTime(m)
	return &t
}

// ManualMode 人工摘除模式。
type ManualMode string

const (
	// ModeHard 立即摘除，新请求不再路由到该实例。
	ModeHard ManualMode = "hard"
	// ModeDrain 在 DrainDuration 内把有效权重线性降到 0，然后摘除。
	// 依赖权重的均衡器（P2C、WeightedRandom、WeightedRoundRobin）才会体现渐进效果。
	ModeDrain ManualMode = "drain"
)

// DisableOptions 人工摘除参数。
type DisableOptions struct {
	Mode          ManualMode    // 默认 ModeHard
	TTL           time.Duration // 到期自动恢复；0 使用 Protection.DefaultDisableTTL，负数永不过期
	DrainDuration time.Duration // ModeDrain 的排空时长，默认 10s
	Reason        string
	Operator      string
	Force         bool // 忽略 Protection.MaxOffRatio 保护
}

// ManualOffInfo 人工摘除记录。
type ManualOffInfo struct {
	Mode       ManualMode `json:"mode"`
	Reason     string     `json:"reason,omitempty"`
	Operator   string     `json:"operator,omitempty"`
	Since      time.Time  `json:"since"`
	ExpireAt   *time.Time `json:"expire_at,omitempty"`
	DrainUntil *time.Time `json:"drain_until,omitempty"`

	sinceMono  int64
	expireMono int64 // 0 表示永不过期
	drainMono  int64 // 0 表示非 drain
}

func (m *ManualOffInfo) expired(now int64) bool { return m.expireMono > 0 && now >= m.expireMono }

// InstanceState 实例对外呈现的状态。
type InstanceState string

const (
	StateAvailable  InstanceState = "available"
	StateDraining   InstanceState = "draining"
	StateDisabled   InstanceState = "disabled" // 人工摘除
	StateIsolated   InstanceState = "isolated" // 熔断隔离
	StateZeroWeight InstanceState = "zero_weight"
)

// Instance 是一个下游实例。自定义 Balancer 通过其只读方法做决策。
type Instance struct {
	addr    string
	baseURL string
	tags    atomic.Pointer[map[string]string] // 动态更新时整体替换
	warmup  time.Duration
	breaker *instanceBreaker // 始终存在；是否生效由 breakerOn 控制

	breakerOn   atomic.Bool // 实例熔断运行时开关
	weight      atomic.Int64
	cfgWeight   atomic.Int64 // 最近一次配置 / 注册中心给出的权重；与之相同的更新不覆盖人工调整的权重
	manual      atomic.Pointer[ManualOffInfo]
	recoveredAt atomic.Int64 // 最近一次恢复的单调时间，用于慢启动
	inflight    atomic.Int64
	ewma        atomic.Uint64 // float64 bits，单位 ns
	requests    atomic.Int64
	failures    atomic.Int64

	lastState InstanceState // 受 cluster.mu 保护
}

func newInstance(scheme string, cfg InstanceConfig, p ProtectionConfig, bc InstanceBreakerConfig) *Instance {
	ins := &Instance{
		addr:    cfg.Addr,
		baseURL: scheme + "://" + cfg.Addr,

		warmup: max(p.Warmup, 0),
	}
	ins.setTags(cfg.Tags)
	ins.weight.Store(int64(cfg.Weight))
	ins.cfgWeight.Store(int64(cfg.Weight))
	ins.breaker = newInstanceBreaker(bc)
	ins.breakerOn.Store(!bc.Disabled)
	return ins
}

// Addr 实例地址 host:port。
func (i *Instance) Addr() string { return i.addr }

// Tag 返回标签值。
func (i *Instance) Tag(key string) string { return (*i.tags.Load())[key] }

// Tags 返回标签（只读，不要修改）。
func (i *Instance) Tags() map[string]string { return *i.tags.Load() }

// config 实例当前的配置（地址、最近一次配置的权重、标签），用于保留实例时重新提交。
func (i *Instance) config() InstanceConfig {
	return InstanceConfig{Addr: i.addr, Weight: int(i.cfgWeight.Load()), Tags: i.Tags()}
}

func (i *Instance) setTags(tags map[string]string) {
	m := make(map[string]string, len(tags))
	for k, v := range tags {
		m[k] = v
	}
	i.tags.Store(&m)
}

func sameTags(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// Inflight 当前在途请求数。
func (i *Instance) Inflight() int64 { return i.inflight.Load() }

// Latency 指数加权平均延迟（失败请求会被惩罚放大）。
func (i *Instance) Latency() time.Duration {
	return time.Duration(math.Float64frombits(i.ewma.Load()))
}

// EffectiveWeight 有效权重 = 配置权重 × 慢启动系数 × 排空系数。
func (i *Instance) EffectiveWeight() float64 { return i.effectiveWeight(monoNow()) }

func (i *Instance) activeManual(now int64) *ManualOffInfo {
	m := i.manual.Load()
	if m == nil || m.expired(now) {
		return nil
	}
	return m
}

func (i *Instance) state(now int64) InstanceState {
	if m := i.activeManual(now); m != nil {
		if m.Mode == ModeDrain && now < m.drainMono {
			return StateDraining
		}
		return StateDisabled
	}
	if i.isolated(now) {
		return StateIsolated
	}
	if i.weight.Load() <= 0 {
		return StateZeroWeight
	}
	return StateAvailable
}

func (i *Instance) effectiveWeight(now int64) float64 {
	w := float64(i.weight.Load())
	if w <= 0 {
		return 0
	}
	if i.warmup > 0 {
		if r := i.recoveredAt.Load(); r > 0 && now-r < int64(i.warmup) {
			w *= max(float64(now-r)/float64(i.warmup), 0.1)
		}
	}
	if m := i.activeManual(now); m != nil && m.Mode == ModeDrain {
		if now >= m.drainMono {
			return 0
		}
		if total := float64(m.drainMono - m.sinceMono); total > 0 {
			w *= max(float64(m.drainMono-now)/total, 0.01)
		}
	}
	return w
}

// record 记录一次尝试的结果，返回本次是否触发了熔断隔离。
func (i *Instance) record(now int64, latency time.Duration, failed bool) bool {
	i.requests.Add(1)
	if failed {
		i.failures.Add(1)
	}
	for {
		old := i.ewma.Load()
		o := math.Float64frombits(old)
		sample := float64(latency)
		if failed {
			// 失败往往很快（如连接拒绝），不惩罚的话 P2C 会更偏向坏实例。
			sample = max(sample, 2*o, float64(100*time.Millisecond))
		}
		n := sample
		if o > 0 {
			n = o*0.8 + sample*0.2
		}
		if i.ewma.CompareAndSwap(old, math.Float64bits(n)) {
			break
		}
	}
	if !i.breakerOn.Load() {
		return false
	}
	return i.breaker.record(now, failed)
}

// isolated 实例熔断开启且处于隔离期。
func (i *Instance) isolated(now int64) bool {
	return i.breakerOn.Load() && i.breaker.isolated(now)
}

func (i *Instance) acquire(limit int64) bool {
	if limit <= 0 {
		i.inflight.Add(1)
		return true
	}
	for {
		cur := i.inflight.Load()
		if cur >= limit {
			return false
		}
		if i.inflight.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (i *Instance) release() { i.inflight.Add(-1) }
