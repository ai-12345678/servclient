// full 是覆盖 servclient 全部治理策略的自校验演示。
//
// 每个场景启动本地可控的下游（可动态设置状态码 / 延迟 / 业务状态），按「期望」断言「实际」，
// 输出 ✔ / ✘，最后汇总；有失败时进程以退出码 1 结束。
//
//	go run ./examples/full        # 运行
//	go run ./examples/full -v     # 同时打印治理事件
//
// 说明：整个进程只用一个 Client（符合推荐用法），每个场景注册独立的服务名以隔离状态；
// 只有「代理」场景因为需要自定义 Transport 额外创建了一个 Client。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"github.com/ai-12345678/servclient/httpc"
)

var (
	verbose = flag.Bool("v", false, "打印治理事件")
	ctx     = context.Background()
	client  *httpc.Client

	evMu   sync.Mutex
	events []httpc.Event

	passN, failN int
)

func main() {
	flag.Parse()
	client = httpc.New(httpc.Options{OnEvent: func(e httpc.Event) {
		evMu.Lock()
		events = append(events, e)
		evMu.Unlock()
		if *verbose {
			fmt.Printf("      [event] %-14s %-20s %-16s %s\n", e.Service, e.Type, e.Instance, e.Detail)
		}
	}})
	defer client.Close()

	start := time.Now()
	scenarios := []struct {
		name string
		fn   func()
	}{
		{"负载均衡：P2C 自动避开慢实例", scenarioP2C},
		{"超时：服务级默认 + 请求级覆盖（Timeout / AttemptTimeout / -1 不限）", scenarioTimeout},
		{"重试：换实例重试、幂等规则、请求级 MaxAttempts、自定义 RetryIf、重试预算", scenarioRetry},
		{"Backup request：慢请求对冲", scenarioBackup},
		{"实例熔断：隔离、到期恢复、慢启动、指数退避", scenarioInstanceBreaker},
		{"Panic 保护：实例全坏时不全量隔离", scenarioPanic},
		{"服务熔断：Open → HalfOpen → Closed、慢调用熔断", scenarioServiceBreaker},
		{"限流：QPS、固定并发、自适应并发、自定义规则、单实例并发", scenarioRateLimit},
		{"人工摘除：单实例/TTL/按标签/比例保护/Force/权重/排空", scenarioManual},
		{"降级：备用服务、过期缓存、固定回复、限流触发、手动降级", scenarioDegrade},
		{"运行时开关：限流/熔断/重试/缓存的打开与关闭", scenarioSwitches},
		{"流式：SSE、空闲超时、TTS 音频流、首包超时重试、ASR 流式上传", scenarioStream},
		{"流式接口式调用：ExecuteStream、JSONFrames、WriteFrames、提前结束", scenarioStreamExecute},
		{"编解码：Invoke / Call、Form、自定义 Codec、非 2xx", scenarioCodec},
		{"接口式调用：Encode / Decode、业务错误", scenarioExecute},
		{"自定义规则：FailureIf、拦截器、DegradeIf / Degradable、退避、换机房重试", scenarioCustomRules},
		{"WebSocket（ASR / TTS）：负载均衡、重试、会话限流、熔断、摘除、降级、首包超时、重连", scenarioWebSocket},
		{"Header 与代理", scenarioHeaderProxy},
		{"Admin 运维接口", scenarioAdmin},
		{"治理事件与统计", scenarioEventsAndStats},
	}
	for i, s := range scenarios {
		fmt.Printf("\n━━ %02d. %s\n", i+1, s.name)
		s.fn()
	}

	fmt.Printf("\n══ 结果：%d 通过，%d 失败，耗时 %s\n", passN, failN, time.Since(start).Round(time.Millisecond))
	if failN > 0 {
		os.Exit(1)
	}
}

// ---------------------------------------------------------------------------
// 01 负载均衡
// ---------------------------------------------------------------------------

func scenarioP2C() {
	f1, f2, slow := newBackend("fast-1"), newBackend("fast-2"), newBackend("slow")
	slow.delay.Store(int64(40 * time.Millisecond))
	register(httpc.ServiceConfig{Name: "p2c", Instances: insts(f1, f2, slow)}) // Balancer 默认 P2C

	runConcurrent(8, 25, func() { client.Get(ctx, "p2c", "/echo") })
	total := f1.hits.Load() + f2.hits.Load() + slow.hits.Load()
	share := float64(slow.hits.Load()) / float64(total)
	check("P2C 让慢实例(40ms)只分到少量流量", share < 0.15,
		"slow 占比 %.1f%%（fast-1=%d fast-2=%d slow=%d）", share*100, f1.hits.Load(), f2.hits.Load(), slow.hits.Load())
	s := stats("p2c")
	check("统计中记录了每个实例的 EWMA 延迟", s.Instances[2].LatencyMs > s.Instances[0].LatencyMs,
		"slow=%.1fms fast-1=%.1fms", s.Instances[2].LatencyMs, s.Instances[0].LatencyMs)
}

// ---------------------------------------------------------------------------
// 02 超时
// ---------------------------------------------------------------------------

func scenarioTimeout() {
	b := newBackend("slow-200ms")
	b.delay.Store(int64(200 * time.Millisecond))
	register(httpc.ServiceConfig{
		Name: "timeout", Instances: insts(b),
		Timeout: httpc.TimeoutConfig{Total: 100 * time.Millisecond},
		Retry:   httpc.RetryConfig{MaxAttempts: 1},
	})

	_, err := client.Get(ctx, "timeout", "/echo")
	check("服务级 Total=100ms，下游 200ms → 超时", httpc.IsTimeout(err), "err=%v", err)

	resp, err := client.Do(ctx, "timeout", &httpc.Request{Path: "/echo", Timeout: time.Second})
	check("请求级 Timeout=1s 覆盖服务配置 → 成功", err == nil && resp.Latency >= 200*time.Millisecond,
		"err=%v latency=%v", err, latencyOf(resp))

	_, err = client.Do(ctx, "timeout", &httpc.Request{Path: "/echo", Timeout: -1})
	check("请求级 Timeout=-1 不限制 → 成功", err == nil, "err=%v", err)

	_, err = client.Do(ctx, "timeout", &httpc.Request{Path: "/echo", Timeout: time.Second, AttemptTimeout: 50 * time.Millisecond})
	check("请求级 AttemptTimeout=50ms → 单次超时", httpc.IsTimeout(err), "err=%v", err)
}

// ---------------------------------------------------------------------------
// 03 重试
// ---------------------------------------------------------------------------

func scenarioRetry() {
	good := newBackend("good")
	dead := deadAddr()
	register(httpc.ServiceConfig{
		Name:            "retry",
		Instances:       []httpc.InstanceConfig{{Addr: dead}, {Addr: good.addr}},
		Balancer:        httpc.NewRoundRobin(), // 用 RR 让结果可精确预期
		Retry:           httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: httpc.InstanceBreakerConfig{Disabled: true}, // 关闭熔断，让死实例一直被选中以观察重试
	})

	ok, allTwo := 0, true
	for i := 0; i < 10; i++ {
		resp, err := client.Get(ctx, "retry", "/echo")
		if err == nil && from(resp) == "good" {
			ok++
			allTwo = allTwo && resp.Attempts == 2
		}
	}
	check("GET：首次落到死实例，重试换到好实例 → 10/10 成功", ok == 10, "成功 %d/10", ok)
	check("每次都是 2 次尝试（死实例 → 好实例），重试避开已试实例", allTwo && stats("retry").Retries == 10,
		"retries=%d", stats("retry").Retries)

	fails := 0
	for i := 0; i < 10; i++ {
		if _, err := client.Post(ctx, "retry", "/echo", "application/json", []byte(`{}`)); err != nil {
			fails++
		}
	}
	check("POST 默认不重试（非幂等）→ 落到死实例的失败", fails == 5, "失败 %d/10", fails)

	ok = 0
	for i := 0; i < 10; i++ {
		req := &httpc.Request{Method: "POST", Path: "/echo", Body: []byte(`{}`), Idempotent: true}
		if _, err := client.Do(ctx, "retry", req); err == nil {
			ok++
		}
	}
	check("POST + Idempotent=true → 允许重试，10/10 成功", ok == 10, "成功 %d/10", ok)

	// 请求级 MaxAttempts
	a, b, c := newBackend("503-a"), newBackend("503-b"), newBackend("503-c")
	for _, x := range []*backend{a, b, c} {
		x.status.Store(503)
	}
	register(httpc.ServiceConfig{
		Name: "attempts", Instances: insts(a, b, c),
		Retry:           httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: httpc.InstanceBreakerConfig{Disabled: true},
	})
	for _, tc := range []struct{ req, want int }{{0, 2}, {1, 1}, {3, 3}} {
		resp, _ := client.Do(ctx, "attempts", &httpc.Request{Path: "/echo", MaxAttempts: tc.req})
		check(fmt.Sprintf("请求级 MaxAttempts=%d（服务级 2）→ 实际 %d 次", tc.req, tc.want),
			resp != nil && resp.Attempts == tc.want, "attempts=%d status=%d", resp.Attempts, resp.StatusCode)
	}

	// 自定义重试：HTTP 200 但响应体 status=fail（如"系统繁忙"）时换实例重试
	busy, okb := newBackend("biz-busy"), newBackend("biz-ok")
	busy.bizFail.Store(true)
	register(httpc.ServiceConfig{
		Name: "retry-if", Instances: insts(busy, okb), Balancer: httpc.NewRoundRobin(),
		Retry: httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1,
			RetryIf: func(_ *httpc.Request, resp *httpc.Response, err error) httpc.RetryDecision {
				var e envelope[echo]
				if err == nil && json.Unmarshal(resp.Body, &e) == nil && e.Status == "fail" {
					return httpc.RetryYes // 按响应体内容判定重试
				}
				return httpc.RetryDefault // 其它情况交给内置规则
			}},
	})
	ok = 0
	for i := 0; i < 6; i++ {
		if resp, err := client.Get(ctx, "retry-if", "/echo"); err == nil && from(resp) == "biz-ok" {
			ok++
		}
	}
	check("RetryIf：响应体 status=fail 时换实例重试 → 6/6 拿到正常结果", ok == 6 && stats("retry-if").Retries == busy.hits.Load(),
		"成功 %d/6 retries=%d busy_hits=%d", ok, stats("retry-if").Retries, busy.hits.Load())

	resp503, _ := client.Do(ctx, "attempts", &httpc.Request{Path: "/echo",
		RetryIf: func(*httpc.Request, *httpc.Response, error) httpc.RetryDecision { return httpc.RetryNo }})
	check("请求级 RetryIf 返回 RetryNo → 压制内置的 503 重试", resp503 != nil && resp503.Attempts == 1,
		"attempts=%d", attemptsOf(resp503))

	// 重试预算
	x, y := newBackend("budget-a"), newBackend("budget-b")
	x.status.Store(503)
	y.status.Store(503)
	register(httpc.ServiceConfig{
		Name: "budget", Instances: insts(x, y),
		Retry:           httpc.RetryConfig{MaxAttempts: 3, BudgetRatio: 0.1, BudgetBurst: 2},
		InstanceBreaker: httpc.InstanceBreakerConfig{Disabled: true},
	})
	for i := 0; i < 50; i++ {
		client.Get(ctx, "budget", "/echo")
	}
	r := stats("budget").Retries
	check("重试预算：初始 2 + 50×10% = 最多 7 次重试（无预算会是 100 次）", r >= 5 && r <= 7,
		"retries=%d upstream_hits=%d", r, x.hits.Load()+y.hits.Load())
}

// ---------------------------------------------------------------------------
// 04 Backup request
// ---------------------------------------------------------------------------

func scenarioBackup() {
	slow, fast := newBackend("slow-300ms"), newBackend("fast")
	slow.delay.Store(int64(300 * time.Millisecond))
	register(httpc.ServiceConfig{
		Name: "backup", Instances: insts(slow, fast), Balancer: httpc.NewRoundRobin(),
		Retry: httpc.RetryConfig{MaxAttempts: 2, BackupDelay: 30 * time.Millisecond, BudgetRatio: -1},
	})
	var maxLat time.Duration
	allFast := true
	for i := 0; i < 4; i++ {
		t0 := time.Now()
		resp, err := client.Get(ctx, "backup", "/echo")
		maxLat = max(maxLat, time.Since(t0))
		allFast = allFast && err == nil && from(resp) == "fast"
	}
	check("首发落到慢实例时 30ms 后对冲到快实例，最大耗时远小于 300ms", allFast && maxLat < 150*time.Millisecond,
		"max latency=%v backups=%d", maxLat.Round(time.Millisecond), stats("backup").Backups)
}

// ---------------------------------------------------------------------------
// 05 实例熔断
// ---------------------------------------------------------------------------

func scenarioInstanceBreaker() {
	g1, g2, bad := newBackend("ib-good-1"), newBackend("ib-good-2"), newBackend("ib-bad")
	bad.status.Store(500)
	register(httpc.ServiceConfig{
		Name: "ibreaker", Instances: insts(g1, g2, bad), Balancer: httpc.NewRoundRobin(),
		InstanceBreaker: httpc.InstanceBreakerConfig{ConsecutiveFailures: 3, MinIsolation: 300 * time.Millisecond},
		Protection:      httpc.ProtectionConfig{Warmup: time.Second},
	})
	for i := 0; i < 30; i++ {
		client.Get(ctx, "ibreaker", "/echo")
	}
	check("坏实例连续失败 3 次后被隔离，之后不再收到流量", bad.hits.Load() == 3, "bad hits=%d / 30", bad.hits.Load())
	check("实例状态为 isolated，并发出 instance_isolated 事件（300ms）",
		inst("ibreaker", bad.addr).State == httpc.StateIsolated && hasEvent("ibreaker", httpc.EventInstanceIsolated, "300ms"),
		"state=%s", inst("ibreaker", bad.addr).State)

	bad.status.Store(200)
	time.Sleep(350 * time.Millisecond)
	is := inst("ibreaker", bad.addr)
	check("隔离到期自动恢复，并进入慢启动（有效权重 < 100）",
		is.State == httpc.StateAvailable && is.EffectiveWeight < 100 && hasEvent("ibreaker", httpc.EventInstanceRecovered, ""),
		"state=%s effective_weight=%.0f", is.State, is.EffectiveWeight)

	bad.status.Store(500)
	for i := 0; i < 30; i++ {
		client.Get(ctx, "ibreaker", "/echo")
	}
	check("恢复后很快再次被隔离 → 隔离时长翻倍到 600ms", hasEvent("ibreaker", httpc.EventInstanceIsolated, "600ms"),
		"isolations=%d", inst("ibreaker", bad.addr).Isolations)
	bad.status.Store(200)
}

// ---------------------------------------------------------------------------
// 06 Panic
// ---------------------------------------------------------------------------

func scenarioPanic() {
	a, b := newBackend("panic-a"), newBackend("panic-b")
	a.status.Store(500)
	b.status.Store(500)
	register(httpc.ServiceConfig{
		Name: "panic", Instances: insts(a, b),
		InstanceBreaker: httpc.InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: 10 * time.Second},
	})
	errs := 0
	for i := 0; i < 20; i++ {
		if _, err := client.Get(ctx, "panic", "/echo"); err != nil {
			errs++
		}
	}
	check("两个实例都被隔离后进入 panic 模式，流量继续发出（返回下游的 500 而不是无可用实例）",
		errs == 0 && stats("panic").PanicMode && hasEvent("panic", httpc.EventPanicModeOn, ""),
		"errors=%d panic=%v", errs, stats("panic").PanicMode)
}

// ---------------------------------------------------------------------------
// 07 服务熔断
// ---------------------------------------------------------------------------

func scenarioServiceBreaker() {
	b := newBackend("sb")
	b.status.Store(500)
	register(httpc.ServiceConfig{
		Name: "sbreaker", Instances: insts(b),
		InstanceBreaker: httpc.InstanceBreakerConfig{Disabled: true},
		ServiceBreaker: &httpc.ServiceBreakerConfig{
			MinRequests: 5, ErrRate: 0.5, OpenDuration: 300 * time.Millisecond, HalfOpenRequests: 2,
		},
	})
	for i := 0; i < 5; i++ {
		client.Get(ctx, "sbreaker", "/echo")
	}
	hits := b.hits.Load()
	opened := 0
	for i := 0; i < 5; i++ {
		if _, err := client.Get(ctx, "sbreaker", "/echo"); errors.Is(err, httpc.ErrServiceBreakerOpen) {
			opened++
		}
	}
	check("5 次失败(100%) → 熔断打开，后续请求快速失败且不发往下游", opened == 5 && b.hits.Load() == hits,
		"ErrServiceBreakerOpen=%d/5 下游新增请求=%d", opened, b.hits.Load()-hits)

	b.status.Store(200)
	time.Sleep(350 * time.Millisecond)
	client.Get(ctx, "sbreaker", "/echo")
	client.Get(ctx, "sbreaker", "/echo")
	check("OpenDuration 后半开，2 个探测成功 → 关闭", stats("sbreaker").BreakerState == "closed" &&
		hasEvent("sbreaker", httpc.EventBreakerStateChange, "half_open -> closed"),
		"state=%s", stats("sbreaker").BreakerState)

	s := newBackend("slowcall")
	s.delay.Store(int64(60 * time.Millisecond))
	register(httpc.ServiceConfig{
		Name: "slowcall", Instances: insts(s),
		ServiceBreaker: &httpc.ServiceBreakerConfig{MinRequests: 3, SlowCallThreshold: 30 * time.Millisecond, OpenDuration: time.Minute},
	})
	for i := 0; i < 3; i++ {
		client.Get(ctx, "slowcall", "/echo")
	}
	_, err := client.Get(ctx, "slowcall", "/echo")
	check("慢调用(60ms > 阈值 30ms)虽然返回 200，也计为失败并触发熔断", errors.Is(err, httpc.ErrServiceBreakerOpen), "err=%v", err)
}

// ---------------------------------------------------------------------------
// 08 限流
// ---------------------------------------------------------------------------

func scenarioRateLimit() {
	q := newBackend("qps")
	register(httpc.ServiceConfig{Name: "qps", Instances: insts(q), RateLimit: httpc.RateLimitConfig{QPS: 5, Burst: 2}})
	ok, limited := 0, 0
	for i := 0; i < 10; i++ {
		_, err := client.Get(ctx, "qps", "/echo")
		switch {
		case err == nil:
			ok++
		case errors.Is(err, httpc.ErrRateLimited):
			limited++
		}
	}
	check("QPS=5 Burst=2：瞬间 10 个请求 → 2 成功 8 限流", ok == 2 && limited == 8, "ok=%d limited=%d", ok, limited)
	check("被限流的请求直接返回、不重试、不发往下游", q.hits.Load() == 2, "下游收到 %d 个", q.hits.Load())
	time.Sleep(450 * time.Millisecond)
	_, err := client.Get(ctx, "qps", "/echo")
	check("令牌按速率补充后恢复", err == nil, "err=%v", err)

	c := newBackend("conc")
	c.delay.Store(int64(200 * time.Millisecond))
	register(httpc.ServiceConfig{Name: "conc", Instances: insts(c), RateLimit: httpc.RateLimitConfig{MaxConcurrency: 2}})
	var cOK, cLim atomic.Int64
	runConcurrent(5, 1, func() {
		_, err := client.Get(ctx, "conc", "/echo")
		if err == nil {
			cOK.Add(1)
		} else if errors.Is(err, httpc.ErrConcurrencyLimited) {
			cLim.Add(1)
		}
	})
	check("MaxConcurrency=2：5 个并发 → 2 成功 3 被限", cOK.Load() == 2 && cLim.Load() == 3, "ok=%d limited=%d", cOK.Load(), cLim.Load())

	ad := newBackend("adaptive")
	ad.delay.Store(int64(2 * time.Millisecond))
	register(httpc.ServiceConfig{Name: "adaptive", Instances: insts(ad), RateLimit: httpc.RateLimitConfig{
		Adaptive: &httpc.AdaptiveConfig{InitialLimit: 50, MinLimit: 3, MaxLimit: 200,
			SampleWindow: 100 * time.Millisecond, MinSamples: 10, RemeasureInterval: time.Hour},
	}})
	loadFor("adaptive", 8, 500*time.Millisecond)
	l1 := stats("adaptive").ConcurrencyLimit
	ad.delay.Store(int64(30 * time.Millisecond)) // 下游变慢（排队）
	lim := loadFor("adaptive", 8, 600*time.Millisecond)
	l2 := stats("adaptive").ConcurrencyLimit
	check("自适应并发：下游延迟从 2ms 升到 30ms → 并发上限收缩到 MinLimit，超出部分被限流",
		l2 == 3 && lim > 0, "低延迟阶段 limit=%d → 高延迟阶段 limit=%d，限流 %d 次", l1, l2, lim)

	// 自定义限流：按租户分桶（LimitKey）+ 按路径的自定义规则
	cu := newBackend("custom-limit")
	blockExport := httpc.LimiterFunc(func(_ context.Context, r *httpc.CallInfo) (func(), error) {
		if strings.HasPrefix(r.Path, "/export") {
			return nil, errors.New("export api closed")
		}
		return nil, nil
	})
	register(httpc.ServiceConfig{Name: "custom-limit", Instances: insts(cu), RateLimit: httpc.RateLimitConfig{
		Custom: []httpc.Limiter{
			httpc.NewKeyedLimiter(1, 2, nil, httpc.WithKeyRate("vip", 100, 5)), // 每租户 burst 2，vip 5
			blockExport,
		},
	}})
	tenantCall := func(tenant, path string) error {
		_, err := client.Do(ctx, "custom-limit", &httpc.Request{Path: path, LimitKey: tenant})
		return err
	}
	okA, okB, okVIP := 0, 0, 0
	for i := 0; i < 5; i++ {
		if tenantCall("tenant-a", "/echo") == nil {
			okA++
		}
		if tenantCall("tenant-b", "/echo") == nil {
			okB++
		}
		if tenantCall("vip", "/echo") == nil {
			okVIP++
		}
	}
	check("自定义限流 NewKeyedLimiter：每个租户独立的桶（各 burst 2），vip 单独配置 burst 5",
		okA == 2 && okB == 2 && okVIP == 5, "tenant-a=%d tenant-b=%d vip=%d（各发 5 个）", okA, okB, okVIP)
	err = tenantCall("", "/export/all")
	check("自定义规则 LimiterFunc：/export 被拒绝 → ErrRateLimited 且保留原始错误",
		httpc.IsLimited(err) && strings.Contains(err.Error(), "export api closed"), "err=%v", err)
	client.SetFeature("custom-limit", httpc.FeatureCustomLimit, false)
	err = tenantCall("tenant-a", "/export/all")
	client.SetFeature("custom-limit", httpc.FeatureCustomLimit, true)
	check("custom_limit 开关关闭后自定义规则不生效", err == nil, "err=%v", err)

	busy, free := newBackend("inst-busy"), newBackend("inst-free")
	busy.delay.Store(int64(200 * time.Millisecond))
	register(httpc.ServiceConfig{
		Name: "instconc", Instances: insts(busy, free), Balancer: httpc.NewRoundRobin(),
		RateLimit: httpc.RateLimitConfig{InstanceMaxConcurrency: 1},
		Retry:     httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
	})
	go client.Get(ctx, "instconc", "/echo") // 占住 busy 的唯一名额
	time.Sleep(30 * time.Millisecond)
	allFree := true
	for i := 0; i < 4; i++ {
		resp, err := client.Get(ctx, "instconc", "/echo")
		allFree = allFree && err == nil && from(resp) == "inst-free"
	}
	check("单实例并发上限：busy 已满 → 换实例重试到 free（实例级限流会重试）", allFree, "")
}

// ---------------------------------------------------------------------------
// 09 人工摘除
// ---------------------------------------------------------------------------

func scenarioManual() {
	a, b, c, d := newBackend("bj-a"), newBackend("bj-b"), newBackend("gz-c"), newBackend("gz-d")
	register(httpc.ServiceConfig{
		Name: "manual",
		Instances: []httpc.InstanceConfig{
			{Addr: a.addr, Tags: map[string]string{"idc": "bj"}},
			{Addr: b.addr, Tags: map[string]string{"idc": "bj"}},
			{Addr: c.addr, Tags: map[string]string{"idc": "gz"}},
			{Addr: d.addr, Tags: map[string]string{"idc": "gz"}},
		},
		Balancer:   httpc.NewWeightedRoundRobin(),
		Protection: httpc.ProtectionConfig{Warmup: -1}, // 关闭慢启动，便于精确断言权重分配
	})
	burst := func(n int) {
		for i := 0; i < n; i++ {
			client.Get(ctx, "manual", "/echo")
		}
	}

	err := client.DisableInstance("manual", a.addr, httpc.DisableOptions{TTL: 300 * time.Millisecond, Reason: "磁盘告警", Operator: "ops"})
	h := a.hits.Load()
	burst(20)
	is := inst("manual", a.addr)
	check("摘除单实例：不再收到流量，记录操作人", err == nil && a.hits.Load() == h && is.State == httpc.StateDisabled &&
		is.Manual != nil && is.Manual.Operator == "ops", "state=%s", is.State)

	time.Sleep(350 * time.Millisecond)
	burst(20)
	check("TTL 到期自动恢复", a.hits.Load() > h && hasEvent("manual", httpc.EventInstanceEnabled, "ttl expired"),
		"恢复后 bj-a 收到 %d 个", a.hits.Load()-h)

	n, err := client.DisableByTag("manual", "idc", "bj", httpc.DisableOptions{Reason: "bj 机房割接"})
	hab := a.hits.Load() + b.hits.Load()
	burst(20)
	check("按标签摘除 idc=bj（2 个实例）", err == nil && n == 2 && a.hits.Load()+b.hits.Load() == hab, "affected=%d", n)

	_, err = client.DisableByTag("manual", "idc", "gz", httpc.DisableOptions{})
	check("再摘 idc=gz 会让 4/4 下线 → 超过 50% 比例保护被拒绝", errors.Is(err, httpc.ErrOffRatioExceeded), "err=%v", err)

	_, err = client.DisableByTag("manual", "idc", "gz", httpc.DisableOptions{Force: true})
	_, reqErr := client.Get(ctx, "manual", "/echo")
	check("Force 强制摘除全部 → 无可用实例（panic 模式不会恢复人工摘除的实例）",
		err == nil && errors.Is(reqErr, httpc.ErrNoAvailableInstance), "err=%v", reqErr)
	client.EnableByTag("manual", "idc", "bj")
	client.EnableByTag("manual", "idc", "gz")

	client.SetInstanceWeight("manual", c.addr, 300)
	hc := c.hits.Load()
	burst(60)
	got := c.hits.Load() - hc
	check("调权重：gz-c 权重 300、其余 100 → 60 个请求中约 30 个", got >= 28 && got <= 32, "gz-c 收到 %d/60", got)
	client.SetInstanceWeight("manual", c.addr, 100)

	client.DisableInstance("manual", d.addr, httpc.DisableOptions{Mode: httpc.ModeDrain, DrainDuration: 300 * time.Millisecond})
	st1 := inst("manual", d.addr).State
	time.Sleep(350 * time.Millisecond)
	hd := d.hits.Load()
	burst(20)
	check("排空模式：先 draining，结束后 disabled 且不再收流量",
		st1 == httpc.StateDraining && inst("manual", d.addr).State == httpc.StateDisabled && d.hits.Load() == hd,
		"%s → %s", st1, inst("manual", d.addr).State)
	client.EnableInstance("manual", d.addr)
}

// ---------------------------------------------------------------------------
// 10 降级
// ---------------------------------------------------------------------------

func scenarioDegrade() {
	bk := newBackend("backup-1")
	register(httpc.ServiceConfig{Name: "backup-svc", Instances: insts(bk)})
	pri := newBackend("primary-1")
	pri.status.Store(500)
	register(httpc.ServiceConfig{
		Name: "primary", Instances: insts(pri),
		InstanceBreaker: httpc.InstanceBreakerConfig{Disabled: true},
		Degrade: &httpc.DegradeConfig{
			Triggers: httpc.TriggerAll, // 含 5xx
			Fallback: func(ctx context.Context, req *httpc.Request, cause error) (*httpc.Response, error) {
				r := *req // 复制后再用，避免修改调用方的请求
				return client.Do(ctx, "backup-svc", &r)
			},
		},
	})
	resp, err := client.Get(ctx, "primary", "/echo")
	var se *httpc.StatusError
	check("主服务 500 → Fallback 降级到备用服务", err == nil && resp.Degraded && from(resp) == "backup-1" &&
		errors.As(resp.DegradeCause, &se) && se.StatusCode == 500, "from=%s cause=%v", from(resp), causeOf(resp))

	cb := newBackend("cached-1")
	register(httpc.ServiceConfig{
		Name: "cached", Instances: insts(cb),
		InstanceBreaker: httpc.InstanceBreakerConfig{Disabled: true},
		Degrade:         &httpc.DegradeConfig{Triggers: httpc.TriggerAll, StaleCacheTTL: time.Minute},
	})
	client.Get(ctx, "cached", "/echo?id=1") // 成功响应写入缓存
	cb.status.Store(500)
	resp, _ = client.Get(ctx, "cached", "/echo?id=1")
	check("过期缓存：下游 500 时返回之前成功的响应", resp.Degraded && resp.StatusCode == 200 && from(resp) == "cached-1",
		"degraded=%v status=%d", resp.Degraded, resp.StatusCode)
	resp, _ = client.Get(ctx, "cached", "/echo?id=2")
	check("没缓存过的 key 无兜底 → 原样返回 500", !resp.Degraded && resp.StatusCode == 500, "status=%d", resp.StatusCode)
	resp, _ = client.Post(ctx, "cached", "/echo?id=1", "application/json", []byte(`{}`))
	check("POST 不使用缓存兜底 → 原样返回 500", !resp.Degraded && resp.StatusCode == 500, "status=%d", resp.StatusCode)

	register(httpc.ServiceConfig{
		Name: "static", Instances: []httpc.InstanceConfig{{Addr: deadAddr()}},
		Degrade: &httpc.DegradeConfig{Static: &httpc.Response{StatusCode: 200,
			Body: []byte(`{"status":"ok","data":{"instance":"static-fallback"}}`)}},
	})
	resp, err = client.Get(ctx, "static", "/echo")
	check("固定回复：连接失败 → 返回 Static", err == nil && resp.Degraded && from(resp) == "static-fallback",
		"cause=%v", causeOf(resp))

	lb := newBackend("limited-degrade")
	register(httpc.ServiceConfig{
		Name: "limited-degrade", Instances: insts(lb), RateLimit: httpc.RateLimitConfig{QPS: 1, Burst: 1},
		Degrade: &httpc.DegradeConfig{Static: &httpc.Response{StatusCode: 200, Body: []byte(`{"status":"ok","data":{"instance":"static-fallback"}}`)}},
	})
	client.Get(ctx, "limited-degrade", "/echo")
	resp, err = client.Get(ctx, "limited-degrade", "/echo")
	check("限流触发降级（默认触发条件包含限流）", err == nil && resp.Degraded && httpc.IsLimited(resp.DegradeCause),
		"cause=%v", causeOf(resp))

	cb.status.Store(200)
	client.SetDegrade("cached", true)
	h := cb.hits.Load()
	resp, err = client.Get(ctx, "cached", "/echo?id=1")
	check("手动降级：不请求下游，直接兜底", err == nil && resp.Degraded && cb.hits.Load() == h &&
		errors.Is(resp.DegradeCause, httpc.ErrManualDegrade), "下游新增=%d", cb.hits.Load()-h)
	client.SetDegrade("cached", false)

	client.SetDegrade("p2c", true)
	_, err = client.Get(ctx, "p2c", "/echo")
	check("手动降级但没配置兜底 → ErrManualDegrade", errors.Is(err, httpc.ErrManualDegrade), "err=%v", err)
	client.SetDegrade("p2c", false)
}

// ---------------------------------------------------------------------------
// 11 运行时开关
// ---------------------------------------------------------------------------

func scenarioSwitches() {
	good := newBackend("sw-good")
	dead := deadAddr()
	register(httpc.ServiceConfig{
		Name: "switches", Instances: []httpc.InstanceConfig{{Addr: dead}, {Addr: good.addr}},
		Balancer:        httpc.NewRoundRobin(),
		RateLimit:       httpc.RateLimitConfig{QPS: 1, Burst: 1},
		Retry:           httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: httpc.InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: time.Minute},
		Protection:      httpc.ProtectionConfig{PanicThreshold: -1},
	})
	fs, _ := client.Features("switches")
	fmt.Printf("  · 初始开关：%v\n", sortedFeatures(fs))

	client.Get(ctx, "switches", "/echo")
	_, err := client.Get(ctx, "switches", "/echo")
	limitedBefore := errors.Is(err, httpc.ErrRateLimited)
	client.SetFeature("switches", httpc.FeatureRateLimit, false)
	lim := 0
	for i := 0; i < 5; i++ {
		if _, err := client.Get(ctx, "switches", "/echo"); errors.Is(err, httpc.ErrRateLimited) {
			lim++
		}
	}
	check("关闭 rate_limit → 不再限流", limitedBefore && lim == 0, "关闭前被限流=%v 关闭后限流=%d", limitedBefore, lim)

	iso := inst("switches", dead).State
	client.SetFeature("switches", httpc.FeatureInstanceBreaker, false)
	check("关闭 instance_breaker → 被隔离的死实例立即恢复为 available",
		iso == httpc.StateIsolated && inst("switches", dead).State == httpc.StateAvailable,
		"%s → %s", iso, inst("switches", dead).State)

	client.SetFeature("switches", httpc.FeatureRetry, false)
	fails := 0
	for i := 0; i < 10; i++ {
		if _, err := client.Get(ctx, "switches", "/echo"); err != nil {
			fails++
		}
	}
	client.SetFeature("switches", httpc.FeatureRetry, true)
	fails2 := 0
	for i := 0; i < 10; i++ {
		if _, err := client.Get(ctx, "switches", "/echo"); err != nil {
			fails2++
		}
	}
	check("关闭 retry → 落到死实例即失败；重新打开 → 全部成功", fails == 5 && fails2 == 0, "关闭时失败=%d 打开后失败=%d", fails, fails2)

	err = client.SetFeature("switches", httpc.FeatureConcurrencyLimit, true)
	check("打开未配置参数的 concurrency_limit → ErrFeatureNotConfigured", errors.Is(err, httpc.ErrFeatureNotConfigured), "err=%v", err)

	err = client.SetFeature("switches", httpc.FeatureServiceBreaker, true)
	check("未配置的 service_breaker 可用默认参数打开", err == nil && stats("switches").BreakerState == "closed",
		"state=%s", stats("switches").BreakerState)

	client.SetFeature("cached", httpc.FeatureStaleCache, false)
	cb := backendByName("cached-1")
	cb.status.Store(500)
	resp, _ := client.Get(ctx, "cached", "/echo?id=1")
	check("关闭 stale_cache → 不再用缓存兜底（返回原始 500）", !resp.Degraded && resp.StatusCode == 500, "status=%d", resp.StatusCode)
	cb.status.Store(200)
	client.SetFeature("cached", httpc.FeatureStaleCache, true)

	check("每次切换都发出 feature_switch 事件", countEvents("switches", httpc.EventFeatureSwitch) >= 5,
		"switches 服务的 feature_switch 事件=%d", countEvents("switches", httpc.EventFeatureSwitch))
}

// ---------------------------------------------------------------------------
// 12 流式
// ---------------------------------------------------------------------------

func scenarioStream() {
	s := newBackend("stream-1")
	register(httpc.ServiceConfig{
		Name: "stream", Instances: insts(s),
		Timeout:   httpc.TimeoutConfig{Total: 100 * time.Millisecond}, // 远小于流的时长，验证请求级覆盖
		RateLimit: httpc.RateLimitConfig{MaxConcurrency: 1},
	})

	resp, err := client.Do(ctx, "stream", &httpc.Request{Path: "/sse?n=5&ms=40", Stream: true, Timeout: -1, IdleTimeout: time.Second})
	var evs []*httpc.SSEEvent
	if err == nil {
		evs, err = readSSE(resp)
	}
	check("SSE：服务 Total=100ms，请求级 Timeout=-1 → 完整收到 5 个事件（约 200ms）",
		err == nil && len(evs) == 5 && evs[4].ID == "4" && evs[4].Event == "delta",
		"events=%d err=%v", len(evs), err)
	check("流读完后自动归还并发名额", stats("stream").Inflight == 0, "inflight=%d", stats("stream").Inflight)

	open, err := client.Do(ctx, "stream", &httpc.Request{Path: "/sse?n=50&ms=20", Stream: true, Timeout: -1})
	_, err2 := client.Do(ctx, "stream", &httpc.Request{Path: "/sse", Stream: true})
	open.Close()
	r3, err3 := client.Do(ctx, "stream", &httpc.Request{Path: "/sse?n=1", Stream: true})
	r3.Close()
	check("打开的流占用并发名额（MaxConcurrency=1），Close 后释放",
		err == nil && errors.Is(err2, httpc.ErrConcurrencyLimited) && err3 == nil, "第二个=%v 关闭后=%v", err2, err3)

	resp, err = client.Do(ctx, "stream", &httpc.Request{Path: "/sse?hang=1", Stream: true, Timeout: -1, IdleTimeout: 100 * time.Millisecond})
	if err == nil {
		evs, err = readSSE(resp)
	}
	check("空闲超时：收到 1 个事件后卡住 → 100ms 后 ErrStreamIdleTimeout",
		len(evs) == 1 && errors.Is(err, httpc.ErrStreamIdleTimeout), "events=%d err=%v", len(evs), err)

	resp, err = client.Do(ctx, "stream", &httpc.Request{Method: "POST", Path: "/tts", Body: []byte(`{"text":"你好"}`), Stream: true, Timeout: 2 * time.Second})
	var n int64
	if err == nil {
		n, err = io.Copy(io.Discard, resp.Stream)
		resp.Close()
	}
	check("TTS 音频流：边收边读，共 5×1KB", err == nil && n == 5*1024, "bytes=%d err=%v", n, err)

	slowH, fastH := newBackend("stream-slow-header"), newBackend("stream-fast")
	slowH.delay.Store(int64(time.Second))
	register(httpc.ServiceConfig{
		Name: "stream-retry", Instances: insts(slowH, fastH), Balancer: httpc.NewRoundRobin(),
		Retry: httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
	})
	t0 := time.Now()
	resp, err = client.Do(ctx, "stream-retry", &httpc.Request{Path: "/sse?n=2", Stream: true, Timeout: -1, AttemptTimeout: 50 * time.Millisecond})
	if err == nil {
		evs, _ = readSSE(resp)
	}
	check("首包超时 50ms → 换实例重试成功（流式只在收到响应头前重试）",
		err == nil && resp.Attempts == 2 && resp.Instance == fastH.addr && len(evs) == 2 && time.Since(t0) < 500*time.Millisecond,
		"attempts=%d instance=%s", attemptsOf(resp), instanceOf(resp))

	pr, pw := io.Pipe()
	go func() {
		for i := 0; i < 10; i++ { // 模拟麦克风 10 帧
			pw.Write(make([]byte, 320))
			time.Sleep(5 * time.Millisecond)
		}
		pw.Close()
	}()
	var asr envelope[struct {
		Bytes int `json:"bytes"`
	}]
	_, err = client.Invoke(ctx, "stream", &httpc.Request{
		Method: "POST", Path: "/asr", BodyReader: pr, Timeout: 5 * time.Second,
		Header: http.Header{"Content-Type": {"audio/pcm"}},
	}, nil, &asr)
	check("ASR 流式上传（BodyReader，chunked）→ 下游收到 3200 字节", err == nil && asr.Data.Bytes == 3200,
		"bytes=%d err=%v", asr.Data.Bytes, err)
}

// —— 流式接口式调用：请求复用 Encoder，响应实现 OnFrame ——

type sseReq struct{ path string }

func (q sseReq) Encode(r *httpc.Request) error {
	r.Method, r.Path = http.MethodPost, q.path
	r.Timeout, r.IdleTimeout = -1, time.Second
	return nil
}

type seqMsg struct {
	Seq  int    `json:"seq"`
	From string `json:"from"`
}

type chatStream struct {
	opened bool
	msgs   []seqMsg
}

func (c *chatStream) OnOpen(resp *httpc.Response) error {
	c.opened = true
	if resp.StatusCode != http.StatusOK {
		return &httpc.StatusError{StatusCode: resp.StatusCode}
	}
	return nil
}

func (c *chatStream) OnFrame(f *httpc.Frame) error {
	var m seqMsg
	if err := json.Unmarshal(f.Data, &m); err != nil {
		return err
	}
	c.msgs = append(c.msgs, m)
	return nil
}

func scenarioStreamExecute() {
	var cs chatStream
	_, err := client.ExecuteStream(ctx, "stream", sseReq{"/sse?n=4&ms=10"}, &cs)
	check("ExecuteStream + 自定义类型（OnOpen 校验状态、OnFrame 逐帧解析 SSE）",
		err == nil && cs.opened && len(cs.msgs) == 4 && cs.msgs[3].Seq == 3, "frames=%d err=%v", len(cs.msgs), err)

	var seqs []int
	_, err = client.ExecuteStream(ctx, "stream", sseReq{"/sse?n=3"}, httpc.JSONFrames(func(m seqMsg) error {
		seqs = append(seqs, m.Seq)
		return nil
	}))
	check("复用 JSONFrames[T]：只需定义消息类型", err == nil && len(seqs) == 3, "seqs=%v err=%v", seqs, err)

	var audio strings.Builder
	_, err = client.ExecuteStream(ctx, "stream", sseReq{"/tts"}, httpc.WriteFrames(&audio))
	check("复用 WriteFrames：TTS 音频按 Content-Type 自动按原始块写入", err == nil && audio.Len() == 5*1024,
		"bytes=%d err=%v", audio.Len(), err)

	n := 0
	_, err = client.ExecuteStream(ctx, "stream", sseReq{"/sse?n=100&ms=10"}, httpc.FrameFunc(func(f *httpc.Frame) error {
		if n++; n == 2 {
			return httpc.ErrStopStream
		}
		return nil
	}))
	check("FrameFunc 返回 ErrStopStream 主动提前结束，名额立即释放", err == nil && n == 2 && stats("stream").Inflight == 0,
		"frames=%d err=%v", n, err)
}

// ---------------------------------------------------------------------------
// 13 编解码
// ---------------------------------------------------------------------------

type kvCodec struct{}

func (kvCodec) ContentType() string { return "application/x-kv" }
func (kvCodec) Marshal(v any) ([]byte, error) {
	m := v.(map[string]string)
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + m[k]
	}
	return []byte(strings.Join(parts, ";")), nil
}
func (kvCodec) Unmarshal([]byte, any) error { return errors.New("not used") }

func scenarioCodec() {
	cb := newBackend("codec")
	register(httpc.ServiceConfig{Name: "codec", Instances: insts(cb)})

	var out envelope[echo]
	_, err := client.Invoke(ctx, "codec", &httpc.Request{Path: "/echo"}, map[string]any{"a": 123, "b": "123"}, &out)
	check("Invoke：默认 JSON 编码请求、自动 POST、自动 Content-Type，解码响应",
		err == nil && out.Data.Method == "POST" && out.Data.CT == "application/json" && out.Data.Body == `{"a":123,"b":"123"}`,
		"method=%s ct=%s body=%s", out.Data.Method, out.Data.CT, out.Data.Body)

	type queryBody struct {
		A int    `json:"a"`
		B string `json:"b"`
	}
	got, _, err := httpc.Call[envelope[echo]](ctx, client, "codec", &httpc.Request{Path: "/echo"}, queryBody{A: 123, B: "123"})
	check("Call[T] 泛型调用", err == nil && got.Status == "ok" && got.Data.Body == `{"a":123,"b":"123"}`, "body=%s", got.Data.Body)

	resp, err := client.Invoke(ctx, "codec", &httpc.Request{Path: "/echo", Codec: httpc.FormCodec},
		url.Values{"a": {"123"}, "b": {"123"}}, nil)
	out = envelope[echo]{}
	if err == nil {
		err = resp.Decode(httpc.JSONCodec, &out) // 请求用 Form、响应按 JSON 手动解码
	}
	check("请求级切换 FormCodec", err == nil && out.Data.CT == "application/x-www-form-urlencoded" && out.Data.Body == "a=123&b=123",
		"ct=%s body=%s", out.Data.CT, out.Data.Body)

	resp, err = client.Invoke(ctx, "codec", &httpc.Request{Path: "/echo", Codec: kvCodec{}}, map[string]string{"a": "123", "b": "123"}, nil)
	out = envelope[echo]{}
	if err == nil {
		err = resp.JSON(&out)
	}
	check("自定义 Codec（k=v;k=v）", err == nil && out.Data.CT == "application/x-kv" && out.Data.Body == "a=123;b=123",
		"ct=%s body=%s", out.Data.CT, out.Data.Body)

	bad := newBackend("codec-bad")
	bad.status.Store(400)
	register(httpc.ServiceConfig{Name: "codec-bad", Instances: insts(bad)})
	_, err = client.Invoke(ctx, "codec-bad", &httpc.Request{Path: "/echo"}, map[string]int{"a": 1}, &out)
	var se *httpc.StatusError
	check("非 2xx → *StatusError（含响应体）", errors.As(err, &se) && se.StatusCode == 400 && len(se.Body) > 0, "err=%v", err)
}

// ---------------------------------------------------------------------------
// 14 接口式调用
// ---------------------------------------------------------------------------

var errBiz = errors.New("biz failed")

// QueryReq 请求 {"a":123,"b":"123"}
type QueryReq struct {
	A     int    `json:"a"`
	B     string `json:"b"`
	Token string `json:"-"`
}

func (q *QueryReq) Encode(r *httpc.Request) (err error) {
	if q.Token == "" {
		return errors.New("token required")
	}
	r.Method, r.Path = http.MethodPost, "/echo"
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+q.Token)
	r.Timeout, r.MaxAttempts, r.Idempotent = 2*time.Second, 2, true
	r.Body, err = json.Marshal(q)
	return err
}

// QueryResp 响应 {"status":"","data":{}}
type QueryResp struct {
	Status string `json:"status"`
	Data   echo   `json:"data"`
}

func (p *QueryResp) Decode(resp *httpc.Response) error {
	if resp.StatusCode != http.StatusOK {
		return &httpc.StatusError{StatusCode: resp.StatusCode, Body: resp.Body}
	}
	if err := json.Unmarshal(resp.Body, p); err != nil {
		return err
	}
	if p.Status != "ok" {
		return fmt.Errorf("%w: status=%q", errBiz, p.Status)
	}
	return nil
}

func scenarioExecute() {
	var out QueryResp
	_, err := client.Execute(ctx, "codec", &QueryReq{A: 123, B: "123", Token: "tk"}, &out)
	check("Execute：Encode 设置方法/路径/Header/超时，Decode 解析并校验业务状态",
		err == nil && out.Data.Method == "POST" && out.Data.Auth == "Bearer tk" && out.Data.Body == `{"a":123,"b":"123"}`,
		"auth=%s body=%s err=%v", out.Data.Auth, out.Data.Body, err)

	biz := newBackend("exec-biz")
	biz.bizFail.Store(true)
	register(httpc.ServiceConfig{Name: "exec-biz", Instances: insts(biz)})
	_, err = client.Execute(ctx, "exec-biz", &QueryReq{A: 1, Token: "tk"}, &out)
	check("业务失败（HTTP 200 + status=fail）→ Decode 的错误可用 errors.Is 取回", errors.Is(err, errBiz), "err=%v", err)

	_, err = client.Execute(ctx, "codec-bad", &QueryReq{A: 1, Token: "tk"}, &out)
	var se *httpc.StatusError
	check("HTTP 400 交给 Decode 处理 → StatusError", errors.As(err, &se) && se.StatusCode == 400, "err=%v", err)

	before := stats("codec").Requests
	_, err = client.Execute(ctx, "codec", &QueryReq{A: 1}, &out)
	check("Encode 失败 → 不发请求、不计入统计", err != nil && stats("codec").Requests == before, "err=%v", err)
}

// ---------------------------------------------------------------------------
// 自定义规则
// ---------------------------------------------------------------------------

// ListReq / ListResp：响应类型实现 Degradable，降级时自己填默认值
type ListReq struct{}

func (ListReq) Encode(r *httpc.Request) error { r.Path = "/echo"; return nil }

type ListResp struct {
	Items    []string
	Degraded bool
}

func (l *ListResp) Decode(resp *httpc.Response) error { l.Items = []string{"real"}; return nil }
func (l *ListResp) Degrade(cause error) error {
	l.Items, l.Degraded = []string{"default-item"}, true
	return nil
}

func scenarioCustomRules() {
	// FailureIf：HTTP 200 + status=fail 计入熔断
	bizBad, bizGood := newBackend("fi-bad"), newBackend("fi-good")
	bizBad.bizFail.Store(true)
	register(httpc.ServiceConfig{
		Name: "failure-if", Instances: insts(bizBad, bizGood), Balancer: httpc.NewRoundRobin(),
		FailureIf: func(_ *httpc.Request, resp *httpc.Response, err error) httpc.FailureDecision {
			var e envelope[echo]
			if err == nil && json.Unmarshal(resp.Body, &e) == nil && e.Status == "fail" {
				return httpc.FailureYes
			}
			return httpc.FailureDefault
		},
		InstanceBreaker: httpc.InstanceBreakerConfig{ConsecutiveFailures: 2, MinIsolation: time.Minute},
		Protection:      httpc.ProtectionConfig{PanicThreshold: -1},
	})
	for i := 0; i < 10; i++ {
		client.Get(ctx, "failure-if", "/echo")
	}
	check("FailureIf：HTTP 200 但 status=fail 判为失败 → 实例被熔断隔离", inst("failure-if", bizBad.addr).State == httpc.StateIsolated,
		"state=%s bad_hits=%d", inst("failure-if", bizBad.addr).State, bizBad.hits.Load())

	// 拦截器：调用级注入 token（一次），尝试级按次签名（每次重试都执行）
	ib := newBackend("ic-503")
	ib.status.Store(503)
	ig := newBackend("ic-ok")
	var callN, attemptN atomic.Int64
	register(httpc.ServiceConfig{
		Name: "interceptor", Instances: insts(ib, ig), Balancer: httpc.NewRoundRobin(),
		Retry: httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		Interceptors: []httpc.Interceptor{func(c context.Context, r *httpc.Request, next httpc.Invoker) (*httpc.Response, error) {
			callN.Add(1)
			r.Header.Set("Authorization", "Bearer injected")
			return next(c, r)
		}},
		AttemptInterceptors: []httpc.Interceptor{func(c context.Context, r *httpc.Request, next httpc.Invoker) (*httpc.Response, error) {
			attemptN.Add(1)
			ai, _ := httpc.AttemptFromContext(c)
			r.Header.Set("X-App", fmt.Sprintf("signed-attempt-%d", ai.Attempt))
			return next(c, r)
		}},
	})
	resp, err := client.Do(ctx, "interceptor", &httpc.Request{Path: "/echo", Header: http.Header{}})
	var e envelope[echo]
	if err == nil {
		json.Unmarshal(resp.Body, &e)
	}
	check("拦截器：调用级执行 1 次（注入 token），尝试级每次尝试都执行（第 2 次重新签名）",
		callN.Load() == 1 && attemptN.Load() == 2 && e.Data.Auth == "Bearer injected" && e.Data.App == "signed-attempt-2",
		"call=%d attempt=%d auth=%s sign=%s", callN.Load(), attemptN.Load(), e.Data.Auth, e.Data.App)

	// DegradeIf：只对 /list 的 500 降级
	db := newBackend("degrade-if")
	db.status.Store(500)
	register(httpc.ServiceConfig{
		Name: "degrade-if", Instances: insts(db), InstanceBreaker: httpc.InstanceBreakerConfig{Disabled: true},
		Degrade: &httpc.DegradeConfig{
			DegradeIf: func(r *httpc.Request, resp *httpc.Response, _ error) httpc.DegradeDecision {
				if resp != nil && strings.HasPrefix(r.Path, "/list") {
					return httpc.DegradeYes
				}
				return httpc.DegradeDefault
			},
			Static: &httpc.Response{StatusCode: 200, Body: []byte(`{"status":"ok","data":{"instance":"static"}}`)},
		},
	})
	r1, _ := client.Get(ctx, "degrade-if", "/list")
	r2, _ := client.Get(ctx, "degrade-if", "/detail")
	check("DegradeIf：同一服务内按接口决定是否降级（/list 降级，/detail 返回原始 500）",
		r1.Degraded && !r2.Degraded && r2.StatusCode == 500, "/list=%v /detail=%d", r1.Degraded, r2.StatusCode)

	// Degradable：响应类型自己填默认值（服务未配置 Degrade）
	register(httpc.ServiceConfig{Name: "degradable", Instances: []httpc.InstanceConfig{{Addr: deadAddr()}}})
	var lr ListResp
	resp, err = client.Execute(ctx, "degradable", ListReq{}, &lr)
	check("Degradable：下游不可用时由响应类型的 Degrade 填充默认值，不调用 Decode",
		err == nil && resp.Degraded && lr.Degraded && lr.Items[0] == "default-item", "items=%v err=%v", lr.Items, err)

	// 退避：遵守 Retry-After（截断到 120ms）
	ra := newBackend("retry-after")
	ra.status.Store(503)
	rb := newBackend("retry-after-ok")
	register(httpc.ServiceConfig{
		Name: "retry-after", Instances: insts(ra, rb), Balancer: httpc.NewRoundRobin(),
		Retry: httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1, BackoffFunc: httpc.RespectRetryAfter(120 * time.Millisecond)},
		AttemptInterceptors: []httpc.Interceptor{func(c context.Context, r *httpc.Request, next httpc.Invoker) (*httpc.Response, error) {
			resp, err := next(c, r)
			if resp != nil && resp.StatusCode == 503 {
				resp.Header.Set("Retry-After", "5") // 模拟下游要求 5 秒后重试
			}
			return resp, err
		}},
	})
	t0 := time.Now()
	resp, err = client.Get(ctx, "retry-after", "/echo")
	el := time.Since(t0)
	check("BackoffFunc = RespectRetryAfter：按 Retry-After 等待，并截断到上限 120ms",
		err == nil && resp.StatusCode == 200 && el >= 110*time.Millisecond && el < 500*time.Millisecond, "耗时 %v", el.Round(time.Millisecond))

	// 换机房重试：bj 整体故障，重试优先换到 gz
	b1, b2, g1, g2 := newBackend("idc-bj-1"), newBackend("idc-bj-2"), newBackend("idc-gz-1"), newBackend("idc-gz-2")
	b1.status.Store(503)
	b2.status.Store(503)
	tagged := func(b *backend, idc string) httpc.InstanceConfig {
		return httpc.InstanceConfig{Addr: b.addr, Tags: map[string]string{"idc": idc}}
	}
	register(httpc.ServiceConfig{
		Name:            "prefer-idc",
		Instances:       []httpc.InstanceConfig{tagged(b1, "bj"), tagged(b2, "bj"), tagged(g1, "gz"), tagged(g2, "gz")},
		Balancer:        httpc.PreferOtherTag("idc", httpc.NewRoundRobin()),
		Retry:           httpc.RetryConfig{MaxAttempts: 2, BudgetRatio: -1},
		InstanceBreaker: httpc.InstanceBreakerConfig{Disabled: true},
	})
	ok := 0
	for i := 0; i < 20; i++ {
		if resp, err := client.Get(ctx, "prefer-idc", "/echo"); err == nil && resp.StatusCode == 200 {
			ok++
		}
	}
	check("PreferOtherTag：bj 机房整体故障，重试优先换到 gz → 20/20 成功（默认策略可能重试到同机房的 bj-2）",
		ok == 20, "成功 %d/20", ok)
}

// ---------------------------------------------------------------------------
// 15 Header 与代理
// ---------------------------------------------------------------------------

func scenarioHeaderProxy() {
	hb := newBackend("headers")
	register(httpc.ServiceConfig{
		Name: "headers", Instances: insts(hb),
		DefaultHeader: http.Header{"X-App": {"demo"}, "Authorization": {"Bearer default"}},
	})
	resp, err := client.Do(ctx, "headers", &httpc.Request{Path: "/echo", Header: http.Header{"Authorization": {"Bearer per-request"}}})
	var out envelope[echo]
	if err == nil {
		err = resp.JSON(&out)
	}
	check("服务级 DefaultHeader + 请求级 Header（同名覆盖）", err == nil && out.Data.App == "demo" && out.Data.Auth == "Bearer per-request",
		"X-App=%s Authorization=%s", out.Data.App, out.Data.Auth)

	proxyURL, proxyHits := startProxy()
	pu, _ := url.Parse(proxyURL)
	pc := httpc.New(httpc.Options{Transport: &http.Transport{
		Proxy:       http.ProxyURL(pu),
		DialContext: (&net.Dialer{Timeout: time.Second}).DialContext,
	}})
	defer pc.Close()
	tgt := newBackend("behind-proxy")
	if err := pc.Register(httpc.ServiceConfig{Name: "via-proxy", Instances: insts(tgt)}); err != nil {
		log.Fatal(err)
	}
	resp, err = pc.Get(ctx, "via-proxy", "/echo")
	check("通过 Options.Transport 设置代理，请求经代理转发到实例", err == nil && from(resp) == "behind-proxy" && proxyHits.Load() == 1,
		"proxy hits=%d err=%v", proxyHits.Load(), err)
}

// ---------------------------------------------------------------------------
// 16 Admin
// ---------------------------------------------------------------------------

func scenarioAdmin() {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	go http.Serve(l, client.AdminHandler())
	base := "http://" + l.Addr().String()
	a := backendByName("bj-a")

	code, _ := adminDo(base, "GET", "/services/manual", "")
	check("GET /services/{svc} 查看状态", code == 200, "code=%d", code)

	code, _ = adminDo(base, "POST", "/services/manual/instances/"+a.addr+"/disable", `{"ttl":"1m","operator":"admin","reason":"via http"}`)
	st := inst("manual", a.addr).State
	code2, _ := adminDo(base, "POST", "/services/manual/instances/"+a.addr+"/enable", "")
	check("HTTP 摘除 / 恢复实例", code == 200 && st == httpc.StateDisabled && code2 == 200 &&
		inst("manual", a.addr).State == httpc.StateAvailable, "disable=%d state=%s enable=%d", code, st, code2)

	code, body := adminDo(base, "POST", "/services/manual/disable?tag=idc:bj", `{"mode":"hard"}`)
	code2, _ = adminDo(base, "POST", "/services/manual/disable?tag=idc:gz", ``)
	adminDo(base, "POST", "/services/manual/enable?tag=idc:bj", "")
	check("HTTP 按标签摘除；超过比例 → 409", code == 200 && body["affected"] == float64(2) && code2 == http.StatusConflict,
		"bj=%d gz=%d", code, code2)

	code, _ = adminDo(base, "POST", "/services/switches/features", `{"retry":false}`)
	retryOff := !features("switches")[httpc.FeatureRetry]
	code2, _ = adminDo(base, "POST", "/services/switches/features", `{"retry":true,"concurrency_limit":true}`)
	check("HTTP 切换开关；含未配置能力的批量切换整体拒绝(409)且不部分生效",
		code == 200 && retryOff && code2 == http.StatusConflict && !features("switches")[httpc.FeatureRetry],
		"关闭 retry=%d 批量=%d", code, code2)
	adminDo(base, "POST", "/services/switches/features", `{"retry":true}`)

	code, _ = adminDo(base, "POST", "/services/cached/degrade", `{"on":true}`)
	deg := stats("cached").ManualDegrade
	adminDo(base, "POST", "/services/cached/degrade", `{"on":false}`)
	check("HTTP 手动降级开关", code == 200 && deg && !stats("cached").ManualDegrade, "code=%d", code)
}

// ---------------------------------------------------------------------------
// 17 事件与统计
// ---------------------------------------------------------------------------

func scenarioEventsAndStats() {
	evMu.Lock()
	counts := map[httpc.EventType]int{}
	for _, e := range events {
		counts[e.Type]++
	}
	evMu.Unlock()
	want := []httpc.EventType{
		httpc.EventInstanceIsolated, httpc.EventInstanceRecovered, httpc.EventInstanceDisabled,
		httpc.EventInstanceEnabled, httpc.EventWeightChanged, httpc.EventPanicModeOn,
		httpc.EventBreakerStateChange, httpc.EventDegradeSwitch, httpc.EventFeatureSwitch,
	}
	missing := []string{}
	for _, t := range want {
		if counts[t] == 0 {
			missing = append(missing, string(t))
		}
	}
	check("所有类型的治理事件都被触发过", len(missing) == 0, "缺少=%v", missing)
	keys := make([]string, 0, len(counts))
	for t := range counts {
		keys = append(keys, string(t))
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("    %-22s %d\n", k, counts[httpc.EventType(k)])
	}

	fmt.Println("\n  服务统计：")
	w := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(w, "    service\treq\tok\tfail\tlimited\tbreaker_rej\tdegraded\tretries\tbackups\tbreaker")
	for _, s := range client.AllStats() {
		fmt.Fprintf(w, "    %s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", s.Name, s.Requests, s.Successes, s.Failures,
			s.RateLimited, s.BreakerRejected, s.Degraded, s.Retries, s.Backups, s.BreakerState)
	}
	w.Flush()
}

// ===========================================================================
// 工具
// ===========================================================================

type envelope[T any] struct {
	Status string `json:"status"`
	Data   T      `json:"data"`
}

type echo struct {
	Instance string `json:"instance"`
	Method   string `json:"method"`
	Path     string `json:"path"`
	CT       string `json:"ct"`
	Auth     string `json:"auth"`
	App      string `json:"app"`
	Body     string `json:"body"`
}

// backend 可控的本地下游。
type backend struct {
	name    string
	addr    string
	hits    atomic.Int64
	status  atomic.Int64
	delay   atomic.Int64 // 返回响应头前的延迟（ns）
	bizFail atomic.Bool  // 业务 status 返回 "fail"
}

var (
	backendsMu sync.Mutex
	backends   = map[string]*backend{}
)

func newBackend(name string) *backend {
	b := &backend{name: name}
	b.status.Store(200)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	b.addr = l.Addr().String()
	go http.Serve(l, http.HandlerFunc(b.serve))
	backendsMu.Lock()
	backends[name] = b
	backendsMu.Unlock()
	return b
}

func backendByName(name string) *backend {
	backendsMu.Lock()
	defer backendsMu.Unlock()
	return backends[name]
}

func (b *backend) serve(w http.ResponseWriter, r *http.Request) {
	b.hits.Add(1)
	if d := time.Duration(b.delay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-r.Context().Done():
			return
		}
	}
	status := int(b.status.Load())
	q := r.URL.Query()
	switch r.URL.Path {
	case "/sse":
		n, _ := strconv.Atoi(q.Get("n"))
		if n == 0 {
			n = 3
		}
		gap, _ := strconv.Atoi(q.Get("ms"))
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(status)
		f := w.(http.Flusher)
		for i := 0; i < n; i++ {
			fmt.Fprintf(w, "id: %d\nevent: delta\ndata: {\"seq\":%d,\"from\":%q}\n\n", i, i, b.name)
			f.Flush()
			if q.Get("hang") == "1" {
				<-r.Context().Done()
				return
			}
			select {
			case <-time.After(time.Duration(gap) * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
	case "/tts":
		w.Header().Set("Content-Type", "audio/pcm")
		w.WriteHeader(status)
		f := w.(http.Flusher)
		chunk := make([]byte, 1024)
		for i := 0; i < 5; i++ {
			w.Write(chunk)
			f.Flush()
			time.Sleep(10 * time.Millisecond)
		}
	case "/asr":
		n, _ := io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprintf(w, `{"status":"ok","data":{"bytes":%d}}`, n)
	default:
		body, _ := io.ReadAll(r.Body)
		biz := "ok"
		if b.bizFail.Load() {
			biz = "fail"
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(envelope[echo]{Status: biz, Data: echo{
			Instance: b.name, Method: r.Method, Path: r.URL.RequestURI(), CT: r.Header.Get("Content-Type"),
			Auth: r.Header.Get("Authorization"), App: r.Header.Get("X-App"), Body: string(body),
		}})
	}
}

// startProxy 一个最简单的 HTTP 正向代理。
func startProxy() (string, *atomic.Int64) {
	hits := &atomic.Int64{}
	tr := &http.Transport{}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		out := r.Clone(r.Context())
		out.RequestURI = ""
		resp, err := tr.RoundTrip(out)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}))
	return "http://" + l.Addr().String(), hits
}

func deadAddr() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

func insts(bs ...*backend) []httpc.InstanceConfig {
	out := make([]httpc.InstanceConfig, len(bs))
	for i, b := range bs {
		out[i] = httpc.InstanceConfig{Addr: b.addr}
	}
	return out
}

func register(cfg httpc.ServiceConfig) {
	if err := client.Register(cfg); err != nil {
		log.Fatalf("register %s: %v", cfg.Name, err)
	}
}

func check(desc string, ok bool, format string, args ...any) {
	mark := "✔"
	if ok {
		passN++
	} else {
		mark = "✘"
		failN++
	}
	detail := fmt.Sprintf(format, args...)
	if detail != "" {
		detail = "  —  " + detail
	}
	fmt.Printf("  %s %s%s\n", mark, desc, detail)
}

func stats(svc string) httpc.ServiceStats {
	s, err := client.Stats(svc)
	if err != nil {
		log.Fatal(err)
	}
	return s
}

func inst(svc, addr string) httpc.InstanceStats {
	for _, is := range stats(svc).Instances {
		if is.Addr == addr {
			return is
		}
	}
	log.Fatalf("instance %s not found in %s", addr, svc)
	return httpc.InstanceStats{}
}

func features(svc string) map[httpc.Feature]bool {
	fs, _ := client.Features(svc)
	return fs
}

func sortedFeatures(fs map[httpc.Feature]bool) string {
	keys := make([]string, 0, len(fs))
	for k, v := range fs {
		keys = append(keys, fmt.Sprintf("%s=%v", k, v))
	}
	sort.Strings(keys)
	return strings.Join(keys, " ")
}

func hasEvent(svc string, typ httpc.EventType, contains string) bool {
	evMu.Lock()
	defer evMu.Unlock()
	for _, e := range events {
		if e.Service == svc && e.Type == typ && strings.Contains(e.Detail, contains) {
			return true
		}
	}
	return false
}

func countEvents(svc string, typ httpc.EventType) int {
	evMu.Lock()
	defer evMu.Unlock()
	n := 0
	for _, e := range events {
		if e.Service == svc && e.Type == typ {
			n++
		}
	}
	return n
}

// from 从 echo 响应中取出提供服务的实例名。
func from(resp *httpc.Response) string {
	if resp == nil {
		return ""
	}
	var e envelope[echo]
	if json.Unmarshal(resp.Body, &e) != nil {
		return ""
	}
	return e.Data.Instance
}

func causeOf(resp *httpc.Response) error {
	if resp == nil {
		return nil
	}
	return resp.DegradeCause
}

func latencyOf(resp *httpc.Response) time.Duration {
	if resp == nil {
		return 0
	}
	return resp.Latency.Round(time.Millisecond)
}

func attemptsOf(resp *httpc.Response) int {
	if resp == nil {
		return 0
	}
	return resp.Attempts
}

func instanceOf(resp *httpc.Response) string {
	if resp == nil {
		return ""
	}
	return resp.Instance
}

func readSSE(resp *httpc.Response) ([]*httpc.SSEEvent, error) {
	defer resp.Close()
	r := httpc.NewSSEReader(resp.Stream)
	var evs []*httpc.SSEEvent
	for {
		ev, err := r.Next()
		if err == io.EOF {
			return evs, nil
		}
		if err != nil {
			return evs, err
		}
		evs = append(evs, ev)
	}
}

func runConcurrent(workers, perWorker int, fn func()) {
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				fn()
			}
		}()
	}
	wg.Wait()
}

// loadFor 并发压测一段时间，返回被并发限流的次数。
func loadFor(svc string, workers int, d time.Duration) int64 {
	var limited atomic.Int64
	deadline := time.Now().Add(d)
	runConcurrent(workers, 1, func() {
		for time.Now().Before(deadline) {
			if _, err := client.Get(ctx, svc, "/echo"); errors.Is(err, httpc.ErrConcurrencyLimited) {
				limited.Add(1)
				time.Sleep(time.Millisecond)
			}
		}
	})
	return limited.Load()
}

func adminDo(base, method, path, body string) (int, map[string]any) {
	req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}
