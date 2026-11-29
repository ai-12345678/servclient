package govern

import (
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
)

// Balancer 负载均衡器。candidates 已过滤掉人工摘除、熔断隔离的实例（重试时还会排除已试实例），且不为空。
// call 为调用描述（可能为 nil 字段的零值），可用于一致性哈希（call.HashKey）。实现必须并发安全。
type Balancer interface {
	Pick(candidates []*Instance, call *CallInfo) *Instance
}

// NewRoundRobin 轮询，忽略权重。
func NewRoundRobin() Balancer { return &roundRobin{} }

type roundRobin struct{ n atomic.Uint64 }

func (b *roundRobin) Pick(c []*Instance, _ *CallInfo) *Instance {
	return c[(b.n.Add(1)-1)%uint64(len(c))]
}

// NewWeightedRandom 按有效权重随机。
func NewWeightedRandom() Balancer { return weightedRandom{} }

type weightedRandom struct{}

func (weightedRandom) Pick(c []*Instance, _ *CallInfo) *Instance {
	now := monoNow()
	total := 0.0
	for _, ins := range c {
		total += ins.effectiveWeight(now)
	}
	if total <= 0 {
		return c[rand.IntN(len(c))]
	}
	r := rand.Float64() * total
	for _, ins := range c {
		r -= ins.effectiveWeight(now)
		if r < 0 {
			return ins
		}
	}
	return c[len(c)-1]
}

// NewWeightedRoundRobin 平滑加权轮询（nginx 算法），按有效权重分配。
func NewWeightedRoundRobin() Balancer {
	return &smoothWRR{current: make(map[*Instance]float64)}
}

type smoothWRR struct {
	mu      sync.Mutex
	current map[*Instance]float64
}

func (b *smoothWRR) Pick(c []*Instance, _ *CallInfo) *Instance {
	now := monoNow()
	b.mu.Lock()
	defer b.mu.Unlock()
	var best *Instance
	total := 0.0
	for _, ins := range c {
		w := ins.effectiveWeight(now)
		total += w
		b.current[ins] += w
		if best == nil || b.current[ins] > b.current[best] {
			best = ins
		}
	}
	b.current[best] -= total
	return best
}

// NewP2C Power of Two Choices：随机挑两个实例，选 延迟×(在途+1)/权重 更小的。
// 能自动避开慢实例和过载实例，效果接近 brpc 的 locality-aware 均衡。默认均衡器。
func NewP2C() Balancer { return p2c{} }

type p2c struct{}

func (p2c) Pick(c []*Instance, _ *CallInfo) *Instance {
	n := len(c)
	if n == 1 {
		return c[0]
	}
	i := rand.IntN(n)
	j := rand.IntN(n - 1)
	if j >= i {
		j++
	}
	now := monoNow()
	a, b := c[i], c[j]
	if p2cScore(b, now) < p2cScore(a, now) {
		return b
	}
	return a
}

func p2cScore(ins *Instance, now int64) float64 {
	const baseNs = 1e6 // 1ms，避免无样本的新实例得分为 0
	w := max(ins.effectiveWeight(now), 1e-3)
	return (float64(ins.Latency()) + baseNs) * float64(ins.Inflight()+1) / w
}

// ---------------------------------------------------------------------------
// 感知重试的负载均衡
// ---------------------------------------------------------------------------

// PickInfo 选实例时的上下文。
type PickInfo struct {
	Attempt int         // 第几次尝试，从 1 开始（含 backup）
	Tried   []*Instance // 本次调用已经试过的实例
	Call    *CallInfo
}

// RetryAwareBalancer 可选：实现后 SDK 把全部可用实例（不再预先排除已试实例）和 PickInfo 交给它，
// 由它决定重试时选谁（例如优先换机房、或允许重试同一实例）。返回 nil 视为无可用实例。
type RetryAwareBalancer interface {
	Balancer
	PickWithInfo(candidates []*Instance, info PickInfo) *Instance
}

// PreferOtherTag 重试时优先选择标签值与已试实例都不同的实例（如 tagKey="idc"：首次失败后换机房重试），
// 没有时退化为「未试过的实例」，再没有时用全部可用实例；最终由 inner 在候选中挑选。
// 首次尝试直接交给 inner。
//
//	Balancer: govern.PreferOtherTag("idc", govern.NewP2C())
func PreferOtherTag(tagKey string, inner Balancer) Balancer {
	if inner == nil {
		inner = NewP2C()
	}
	return &preferOtherTag{key: tagKey, inner: inner}
}

type preferOtherTag struct {
	key   string
	inner Balancer
}

func (b *preferOtherTag) Pick(c []*Instance, call *CallInfo) *Instance { return b.inner.Pick(c, call) }

func (b *preferOtherTag) PickWithInfo(c []*Instance, info PickInfo) *Instance {
	if len(info.Tried) == 0 {
		return b.inner.Pick(c, info.Call)
	}
	triedTags := make(map[string]bool, len(info.Tried))
	for _, t := range info.Tried {
		triedTags[t.Tag(b.key)] = true
	}
	var otherTag, untried []*Instance
	for _, ins := range c {
		if slices.Contains(info.Tried, ins) {
			continue
		}
		untried = append(untried, ins)
		if !triedTags[ins.Tag(b.key)] {
			otherTag = append(otherTag, ins)
		}
	}
	switch {
	case len(otherTag) > 0:
		return b.inner.Pick(otherTag, info.Call)
	case len(untried) > 0:
		return b.inner.Pick(untried, info.Call)
	}
	return b.inner.Pick(c, info.Call)
}
