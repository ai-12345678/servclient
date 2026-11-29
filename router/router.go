// Package router 是最上层的供应商路由：在多个供应商（provider）之间选择与切换。
//
//   - 选择：按标签过滤（Selector）→ 健康的优先 → 优先级（Priority 小者优先）→ 同优先级按权重随机；
//   - 切换：供应商失败且错误可切换（provider.ClassFailover）时，换下一个供应商，最多 MaxAttempts 个；
//     参数错误等 ClassFatal、调用方取消不切换；
//   - 提交点：流式场景在开始向调用方输出结果后调用 Attempt.Commit()，之后的失败不再切换，
//     避免结果重复或错乱；
//   - 整体截止时间：Options.Timeout 覆盖所有尝试，每个供应商只能使用剩余时间；
//   - 运维：SetEnabled 人工摘除 / 恢复某个供应商；Stats 查看各供应商的尝试、成功、失败、切换次数。
//
// 单个供应商内部的实例选择、换实例重试、限流、熔断由 SDK（httpc / ws）负责。
// 为避免重试放大，建议 SDK 的 MaxAttempts 设为 2（只用于换实例），router 的 MaxAttempts 设为 2~3。
package router

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ai-12345678/servclient/provider"
)

// Route 一个候选供应商。
type Route[P provider.Provider] struct {
	Provider P
	Priority int               // 越小越优先，默认 0
	Weight   int               // 同优先级内按权重随机，默认 1
	Labels   map[string]string // 如 {"lang": "zh,en", "tier": "premium"}，供 Selector 过滤
}

// Options 路由选项。
type Options struct {
	MaxAttempts  int                        // 最多尝试几个供应商，默认 2
	Timeout      time.Duration              // 整体截止时间（含所有切换），0 表示只受 ctx 约束
	Classify     func(error) provider.Class // 错误分类，默认 provider.Classify
	IgnoreHealth bool                       // true 时不按健康状态排序
	OnEvent      func(Event)                // 路由事件回调，同步调用，须快速返回
}

// Selector 按标签过滤候选供应商。
type Selector func(labels map[string]string) bool

// Label 匹配标签值（标签可用逗号分隔多个值，如 "zh,en"）。
func Label(key, value string) Selector {
	return func(labels map[string]string) bool {
		for _, v := range strings.Split(labels[key], ",") {
			if strings.TrimSpace(v) == value {
				return true
			}
		}
		return false
	}
}

// All 组合多个 Selector（全部满足）。
func All(sels ...Selector) Selector {
	return func(labels map[string]string) bool {
		for _, s := range sels {
			if s != nil && !s(labels) {
				return false
			}
		}
		return true
	}
}

// Attempt 一次供应商尝试。
type Attempt struct {
	N         int    // 第几个供应商，从 1 开始
	Provider  string // 供应商名
	committed atomic.Bool
}

// Commit 标记已开始向调用方输出结果，之后的失败不再切换供应商。可重复调用。
func (a *Attempt) Commit() { a.committed.Store(true) }

// Committed 是否已提交。
func (a *Attempt) Committed() bool { return a.committed.Load() }

var (
	// ErrNoProvider 没有满足 Selector 且已启用的供应商。
	ErrNoProvider = errors.New("router: no provider available")
	// ErrProviderNotFound SetEnabled 的供应商不存在。
	ErrProviderNotFound = errors.New("router: provider not found")
)

// AttemptError 一次失败的尝试。
type AttemptError struct {
	Provider string
	Class    provider.Class
	Err      error
}

// ExhaustedError 所有尝试过的供应商都失败（且错误都可切换）。Unwrap 返回每次尝试的错误，可用 errors.Is / As 匹配。
type ExhaustedError struct {
	Attempts []AttemptError
}

func (e *ExhaustedError) Error() string {
	parts := make([]string, len(e.Attempts))
	for i, a := range e.Attempts {
		parts[i] = fmt.Sprintf("%s: %v", a.Provider, a.Err)
	}
	return "router: all providers failed: " + strings.Join(parts, "; ")
}

func (e *ExhaustedError) Unwrap() []error {
	out := make([]error, len(e.Attempts))
	for i, a := range e.Attempts {
		out[i] = a.Err
	}
	return out
}

// EventType 路由事件类型。
type EventType string

const (
	EventFailover  EventType = "router_failover"  // 切换到下一个供应商
	EventExhausted EventType = "router_exhausted" // 所有候选都失败
	EventDisabled  EventType = "router_disabled"  // 人工摘除供应商
	EventEnabled   EventType = "router_enabled"   // 人工恢复供应商
)

// Event 路由事件。
type Event struct {
	Time    time.Time `json:"time"`
	Type    EventType `json:"type"`
	From    string    `json:"from,omitempty"`
	To      string    `json:"to,omitempty"`
	Attempt int       `json:"attempt,omitempty"`
	Err     string    `json:"err,omitempty"`
}

// ProviderStats 供应商统计。
type ProviderStats struct {
	Name      string `json:"name"`
	Enabled   bool   `json:"enabled"`
	Healthy   bool   `json:"healthy"`
	Priority  int    `json:"priority"`
	Weight    int    `json:"weight"`
	Attempts  int64  `json:"attempts"`
	Successes int64  `json:"successes"`
	Failures  int64  `json:"failures"`
	Failovers int64  `json:"failovers"` // 由本供应商失败而切走的次数
	LastError string `json:"last_error,omitempty"`
}

type route[P provider.Provider] struct {
	Route[P]
	name                                   string
	enabled                                atomic.Bool
	attempts, successes, failures, failovs atomic.Int64
	lastErr                                atomic.Value // string
}

// Router 在一组实现能力 P 的供应商之间路由，并发安全。
type Router[P provider.Provider] struct {
	opts   Options
	routes []*route[P]
	byName map[string]*route[P]
}

// New 创建路由。供应商名必须唯一。
func New[P provider.Provider](opts Options, routes ...Route[P]) (*Router[P], error) {
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 2
	}
	if opts.Classify == nil {
		opts.Classify = provider.Classify
	}
	r := &Router[P]{opts: opts, byName: map[string]*route[P]{}}
	for _, rt := range routes {
		if any(rt.Provider) == nil {
			return nil, errors.New("router: nil provider")
		}
		name := rt.Provider.Name()
		if _, dup := r.byName[name]; dup {
			return nil, fmt.Errorf("router: duplicate provider %q", name)
		}
		if rt.Weight <= 0 {
			rt.Weight = 1
		}
		x := &route[P]{Route: rt, name: name}
		x.enabled.Store(true)
		r.routes = append(r.routes, x)
		r.byName[name] = x
	}
	return r, nil
}

// SetEnabled 人工摘除 / 恢复一个供应商（只影响新调用）。
func (r *Router[P]) SetEnabled(name string, on bool) error {
	x, ok := r.byName[name]
	if !ok {
		return fmt.Errorf("%w: %s", ErrProviderNotFound, name)
	}
	if x.enabled.Swap(on) != on {
		t := EventEnabled
		if !on {
			t = EventDisabled
		}
		r.emit(Event{Type: t, From: name})
	}
	return nil
}

// Stats 返回各供应商的统计（按配置顺序）。
func (r *Router[P]) Stats() []ProviderStats {
	out := make([]ProviderStats, len(r.routes))
	for i, x := range r.routes {
		last, _ := x.lastErr.Load().(string)
		out[i] = ProviderStats{
			Name: x.name, Enabled: x.enabled.Load(), Healthy: provider.Healthy(x.Provider),
			Priority: x.Priority, Weight: x.Weight,
			Attempts: x.attempts.Load(), Successes: x.successes.Load(), Failures: x.failures.Load(),
			Failovers: x.failovs.Load(), LastError: last,
		}
	}
	return out
}

// Order 返回本次调用的候选顺序（不执行调用），便于调试与观测。
func (r *Router[P]) Order(sel Selector) []string {
	order := r.order(sel)
	names := make([]string, len(order))
	for i, x := range order {
		names[i] = x.name
	}
	return names
}

// Do 按路由顺序调用 fn，失败且可切换时换下一个供应商。
//
// fn 中开始向调用方输出结果后应调用 a.Commit()；提交后 fn 返回的错误直接返回，不再切换。
// 全部失败时返回 *ExhaustedError；遇到不可切换的错误（ClassFatal / ClassCanceled）直接返回该错误。
func (r *Router[P]) Do(ctx context.Context, sel Selector, fn func(ctx context.Context, p P, a *Attempt) error) error {
	order := r.order(sel)
	if len(order) == 0 {
		return ErrNoProvider
	}
	if r.opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.opts.Timeout)
		defer cancel()
	}
	n := min(len(order), r.opts.MaxAttempts)
	var failed []AttemptError
	for i := 0; i < n; i++ {
		if ctx.Err() != nil && i > 0 {
			break
		}
		x := order[i]
		a := &Attempt{N: i + 1, Provider: x.name}
		x.attempts.Add(1)
		err := fn(ctx, x.Provider, a)
		if err == nil {
			x.successes.Add(1)
			return nil
		}
		x.failures.Add(1)
		x.lastErr.Store(err.Error())
		if a.Committed() {
			return err
		}
		class := r.opts.Classify(err)
		failed = append(failed, AttemptError{Provider: x.name, Class: class, Err: err})
		if class != provider.ClassFailover {
			return err
		}
		if i+1 < n && ctx.Err() == nil {
			x.failovs.Add(1)
			r.emit(Event{Type: EventFailover, From: x.name, To: order[i+1].name, Attempt: i + 1, Err: err.Error()})
		}
	}
	r.emit(Event{Type: EventExhausted, Attempt: len(failed), Err: fmt.Sprint(failed[len(failed)-1].Err)})
	return &ExhaustedError{Attempts: failed}
}

// order 过滤并排序：已启用且满足 Selector → 健康优先 → Priority 升序 → 同优先级按权重随机。
func (r *Router[P]) order(sel Selector) []*route[P] {
	type cand struct {
		x       *route[P]
		healthy bool
		key     float64
	}
	cands := make([]cand, 0, len(r.routes))
	for _, x := range r.routes {
		if !x.enabled.Load() || (sel != nil && !sel(x.Labels)) {
			continue
		}
		h := r.opts.IgnoreHealth || provider.Healthy(x.Provider)
		// 加权随机排列（Efraimidis-Spirakis）：key = U^(1/w)，越大越靠前
		cands = append(cands, cand{x: x, healthy: h, key: math.Pow(rand.Float64(), 1/float64(x.Weight))})
	}
	sort.SliceStable(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		if a.healthy != b.healthy {
			return a.healthy
		}
		if a.x.Priority != b.x.Priority {
			return a.x.Priority < b.x.Priority
		}
		return a.key > b.key
	})
	out := make([]*route[P], len(cands))
	for i, c := range cands {
		out[i] = c.x
	}
	return out
}

func (r *Router[P]) emit(e Event) {
	if r.opts.OnEvent != nil {
		e.Time = time.Now()
		r.opts.OnEvent(e)
	}
}
