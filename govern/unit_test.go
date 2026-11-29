package govern

import (
	"testing"
	"time"
)

func TestInstanceBreakerConsecutiveAndExponentialIsolation(t *testing.T) {
	b := newInstanceBreaker(InstanceBreakerConfig{
		ConsecutiveFailures: 3, ShortWindow: -1, LongWindow: -1,
		MinIsolation: 100 * time.Millisecond, MaxIsolation: time.Second,
	})
	now := int64(time.Hour)
	trip := func() {
		t.Helper()
		for i := 0; i < 2; i++ {
			if b.record(now, true) {
				t.Fatalf("tripped too early at failure %d", i+1)
			}
		}
		if !b.record(now, true) {
			t.Fatal("expected trip on 3rd consecutive failure")
		}
	}

	trip()
	if got := b.currentIsolation(); got != 100*time.Millisecond {
		t.Fatalf("first isolation = %v, want 100ms", got)
	}
	if !b.isolated(now) {
		t.Fatal("should be isolated")
	}
	if b.record(now, true) {
		t.Fatal("results during isolation must be ignored")
	}

	// 恢复后很快再次被隔离：时长翻倍。
	now += int64(150 * time.Millisecond)
	trip()
	if got := b.currentIsolation(); got != 200*time.Millisecond {
		t.Fatalf("second isolation = %v, want 200ms", got)
	}
	// 上限 MaxIsolation。
	for i := 0; i < 5; i++ {
		now += int64(b.currentIsolation()) + 1
		trip()
	}
	if got := b.currentIsolation(); got != time.Second {
		t.Fatalf("isolation should cap at 1s, got %v", got)
	}
	// 长时间健康后再隔离：回到最小值。
	now += int64(10 * time.Second)
	trip()
	if got := b.currentIsolation(); got != 100*time.Millisecond {
		t.Fatalf("isolation should reset to min, got %v", got)
	}
}

func TestInstanceBreakerSuccessResetsConsecutive(t *testing.T) {
	b := newInstanceBreaker(InstanceBreakerConfig{
		ConsecutiveFailures: 3, ShortWindow: -1, LongWindow: -1,
		MinIsolation: time.Second, MaxIsolation: time.Second,
	})
	for i := 0; i < 100; i++ {
		if b.record(1, i%3 != 2) { // 失败、失败、成功 循环
			t.Fatal("should not trip when failures are not consecutive")
		}
	}
}

func TestInstanceBreakerEMAWindow(t *testing.T) {
	b := newInstanceBreaker(InstanceBreakerConfig{
		ConsecutiveFailures: -1, ShortWindow: 20, ShortErrRate: 0.5, LongWindow: -1,
		MinIsolation: time.Second, MaxIsolation: time.Second,
	})
	// 20% 错误率不应触发。
	for i := 0; i < 500; i++ {
		if b.record(1, i%5 == 0) {
			t.Fatalf("tripped at 20%% error rate (i=%d)", i)
		}
	}
	// 全部失败，应在若干个样本内触发。
	for i := 0; i < 50; i++ {
		if b.record(1, true) {
			return
		}
	}
	t.Fatal("EMA breaker did not trip on sustained failures")
}

func TestServiceBreakerStateMachine(t *testing.T) {
	var changes []string
	b := newServiceBreaker(ServiceBreakerConfig{
		Window: time.Second, Buckets: 10, MinRequests: 4, ErrRate: 0.5,
		OpenDuration: 100 * time.Millisecond, HalfOpenRequests: 2,
	}, func(from, to BreakerState) { changes = append(changes, from.String()+">"+to.String()) })

	now := int64(time.Hour)
	for i := 0; i < 3; i++ {
		ok, _ := b.allow(now)
		if !ok {
			t.Fatal("closed breaker should allow")
		}
		b.done(now, outcomeFailure, false)
	}
	if b.currentState() != BreakerClosed {
		t.Fatal("should stay closed below MinRequests")
	}
	b.done(now, outcomeFailure, false)
	if b.currentState() != BreakerOpen {
		t.Fatal("should open after MinRequests failures")
	}
	if ok, _ := b.allow(now + int64(50*time.Millisecond)); ok {
		t.Fatal("open breaker should reject")
	}

	// 进入半开：只放行 2 个探测请求。
	now += int64(150 * time.Millisecond)
	ok1, p1 := b.allow(now)
	ok2, p2 := b.allow(now)
	ok3, _ := b.allow(now)
	if !ok1 || !p1 || !ok2 || !p2 || ok3 {
		t.Fatalf("half-open should allow exactly 2 probes: %v %v %v", ok1, ok2, ok3)
	}
	b.done(now, outcomeFailure, true)
	if b.currentState() != BreakerOpen {
		t.Fatal("failed probe should reopen")
	}

	now += int64(150 * time.Millisecond)
	for i := 0; i < 2; i++ {
		ok, probe := b.allow(now)
		if !ok || !probe {
			t.Fatal("expected probe")
		}
		b.done(now, outcomeSuccess, true)
	}
	if b.currentState() != BreakerClosed {
		t.Fatal("successful probes should close")
	}
	want := []string{"closed>open", "open>half_open", "half_open>open", "open>half_open", "half_open>closed"}
	if len(changes) != len(want) {
		t.Fatalf("changes = %v, want %v", changes, want)
	}
	for i := range want {
		if changes[i] != want[i] {
			t.Fatalf("changes = %v, want %v", changes, want)
		}
	}
}

func TestServiceBreakerWindowExpires(t *testing.T) {
	b := newServiceBreaker(ServiceBreakerConfig{
		Window: time.Second, Buckets: 10, MinRequests: 4, ErrRate: 0.5,
		OpenDuration: time.Second, HalfOpenRequests: 1,
	}, nil)
	now := int64(time.Hour)
	for i := 0; i < 3; i++ {
		b.done(now, outcomeFailure, false)
	}
	now += int64(2 * time.Second) // 旧失败滑出窗口
	b.done(now, outcomeFailure, false)
	if b.currentState() != BreakerClosed {
		t.Fatal("old failures outside the window must not count")
	}
}

func TestTokenBucket(t *testing.T) {
	b := newTokenBucket(10, 2) // 10 QPS, burst 2
	now := b.last
	if !b.allow(now) || !b.allow(now) {
		t.Fatal("burst should allow 2")
	}
	if b.allow(now) {
		t.Fatal("3rd should be limited")
	}
	if !b.allow(now + int64(100*time.Millisecond)) {
		t.Fatal("one token should refill after 100ms")
	}
	if b.allow(now + int64(100*time.Millisecond)) {
		t.Fatal("only one token refilled")
	}
}

func TestFixedLimiter(t *testing.T) {
	l := &fixedLimiter{max: 2}
	if !l.acquire() || !l.acquire() || l.acquire() {
		t.Fatal("limit 2 not enforced")
	}
	l.release(0, false)
	if !l.acquire() {
		t.Fatal("release should free a slot")
	}
}

func TestAdaptiveLimiterShrinksUnderLatencyGrowth(t *testing.T) {
	l := newAdaptiveLimiter(AdaptiveConfig{
		InitialLimit: 100, MinLimit: 5, MaxLimit: 1000, Alpha: 0.3,
		SampleWindow: 20 * time.Millisecond, MinSamples: 10, RemeasureInterval: time.Hour,
	})
	feed := func(lat time.Duration, d time.Duration) {
		end := time.Now().Add(d)
		for time.Now().Before(end) {
			if l.acquire() {
				l.release(lat, false)
			}
			time.Sleep(200 * time.Microsecond)
		}
	}
	feed(time.Millisecond, 100*time.Millisecond) // 建立空载延迟基线
	feed(10*time.Millisecond, 100*time.Millisecond)
	if got := l.limit(); got != 5 {
		t.Fatalf("limit should shrink to MinLimit when latency >> no-load latency, got %d", got)
	}
}

func TestRetryBudget(t *testing.T) {
	b := newRetryBudget(0.5, 2)
	if !b.withdraw() || !b.withdraw() || b.withdraw() {
		t.Fatal("initial burst of 2")
	}
	b.deposit()
	b.deposit()
	if !b.withdraw() || b.withdraw() {
		t.Fatal("2 deposits at ratio 0.5 = 1 retry")
	}
	if !newRetryBudget(-1, 0).withdraw() {
		t.Fatal("negative ratio means unlimited")
	}
}

func newTestInstances(weights ...int) []*Instance {
	out := make([]*Instance, len(weights))
	for i, w := range weights {
		out[i] = newInstance("http", InstanceConfig{Addr: string(rune('a' + i)), Weight: w},
			ProtectionConfig{}, InstanceBreakerConfig{Disabled: true})
	}
	return out
}

func TestSmoothWRR(t *testing.T) {
	ins := newTestInstances(5, 1, 1)
	b := NewWeightedRoundRobin()
	var seq string
	for i := 0; i < 7; i++ {
		seq += b.Pick(ins, nil).Addr()
	}
	if seq != "aabacaa" { // nginx 平滑加权轮询的经典序列
		t.Fatalf("sequence = %s", seq)
	}
}

func TestP2CPrefersFastInstance(t *testing.T) {
	ins := newTestInstances(100, 100)
	ins[0].ewma.Store(floatBits(float64(50 * time.Millisecond)))
	ins[1].ewma.Store(floatBits(float64(time.Millisecond)))
	b := NewP2C()
	for i := 0; i < 100; i++ {
		if b.Pick(ins, nil) != ins[1] {
			t.Fatal("p2c with 2 instances should always choose the faster one")
		}
	}
}

func TestWarmupAndDrainWeight(t *testing.T) {
	ins := newInstance("http", InstanceConfig{Addr: "x", Weight: 100},
		ProtectionConfig{Warmup: time.Second}, InstanceBreakerConfig{Disabled: true})
	now := int64(time.Hour)
	ins.recoveredAt.Store(now)
	if w := ins.effectiveWeight(now); w != 10 {
		t.Fatalf("warmup start weight = %v, want 10 (10%% floor)", w)
	}
	if w := ins.effectiveWeight(now + int64(500*time.Millisecond)); w != 50 {
		t.Fatalf("warmup mid weight = %v, want 50", w)
	}
	later := now + int64(2*time.Second)
	if w := ins.effectiveWeight(later); w != 100 {
		t.Fatalf("after warmup weight = %v", w)
	}
	ins.manual.Store(&ManualOffInfo{Mode: ModeDrain, sinceMono: later, drainMono: later + int64(time.Second)})
	if w := ins.effectiveWeight(later + int64(250*time.Millisecond)); w != 75 {
		t.Fatalf("drain weight = %v, want 75", w)
	}
	if ins.state(later+int64(500*time.Millisecond)) != StateDraining ||
		ins.state(later+int64(time.Second)) != StateDisabled {
		t.Fatal("drain state transitions wrong")
	}
}

func TestDefaultWarmupIs60s(t *testing.T) {
	cfg, err := ServiceConfig{Name: "s", Instances: []InstanceConfig{{Addr: "a:1"}}}.normalize()
	if err != nil || cfg.Protection.Warmup != 60*time.Second {
		t.Fatalf("default warmup = %v, want 60s", cfg.Protection.Warmup)
	}
	ins := newInstance("http", cfg.Instances[0], cfg.Protection, InstanceBreakerConfig{Disabled: true})
	now := int64(time.Hour)
	ins.recoveredAt.Store(now)
	if w := ins.effectiveWeight(now); w != 10 {
		t.Fatalf("start of warmup: %v, want 10 (10%%)", w)
	}
	if w := ins.effectiveWeight(now + int64(30*time.Second)); w != 50 {
		t.Fatalf("30s into warmup: %v, want 50", w)
	}
	if w := ins.effectiveWeight(now + int64(60*time.Second)); w != 100 {
		t.Fatalf("after 60s: %v, want 100", w)
	}
}
