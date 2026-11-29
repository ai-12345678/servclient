package govern

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"testing"
	"time"
)

func floatBits(f float64) uint64 { return math.Float64bits(f) }

var bg = context.Background()

func newTestService(t *testing.T, cfg ServiceConfig) (*Governor, *Service, func() []Event) {
	t.Helper()
	var eventsMu sync.Mutex
	var events []Event
	g := New(Options{OnEvent: func(e Event) {
		eventsMu.Lock()
		events = append(events, e)
		eventsMu.Unlock()
	}})
	if cfg.Name == "" {
		cfg.Name = "svc"
	}
	if len(cfg.Instances) == 0 {
		cfg.Instances = []InstanceConfig{{Addr: "10.0.0.1:80"}, {Addr: "10.0.0.2:80"}}
	}
	if cfg.Balancer == nil {
		cfg.Balancer = NewRoundRobin()
	}
	if cfg.Protection.Warmup == 0 {
		cfg.Protection.Warmup = -1
	}
	s, err := g.Register(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g, s, func() []Event {
		eventsMu.Lock()
		defer eventsMu.Unlock()
		return slices.Clone(events)
	}
}

func TestLeaseLifecycleAndAccounting(t *testing.T) {
	_, s, _ := newTestService(t, ServiceConfig{RateLimit: RateLimitConfig{MaxConcurrency: 1}})
	l, err := s.Acquire(bg, LeaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Acquire(bg, LeaseOptions{}); !errors.Is(err, ErrConcurrencyLimited) {
		t.Fatalf("lease holds the concurrency slot until Done: %v", err)
	}
	e1, _ := l.Pick()
	e2, _ := l.Pick()
	if e1.Addr() == e2.Addr() || l.Attempts() != 2 {
		t.Fatal("Pick avoids already-picked instances")
	}
	e1.Record(10*time.Millisecond, true)
	e1.Release()
	e1.Release() // 幂等
	st := s.Stats()
	if st.Instances[0].Failures != 1 || st.Instances[0].Inflight != 0 || st.Instances[1].Inflight != 1 {
		t.Fatalf("endpoint accounting: %+v", st.Instances)
	}
	e2.Record(5*time.Millisecond, false)
	e2.Release()
	l.Done(false)
	l.Done(true) // 幂等
	st = s.Stats()
	if st.Successes != 1 || st.Failures != 0 || st.Inflight != 0 {
		t.Fatalf("lease accounting: %+v", st)
	}
	l2, err := s.Acquire(bg, LeaseOptions{})
	if err != nil {
		t.Fatal("slot released after Done")
	}
	l2.Cancel()
	if st := s.Stats(); st.Successes != 1 || st.Failures != 0 {
		t.Fatal("Cancel must not count")
	}
}

func TestLeaseCompleteFeedsSlowCallBreaker(t *testing.T) {
	_, s, _ := newTestService(t, ServiceConfig{ServiceBreaker: &ServiceBreakerConfig{
		MinRequests: 2, SlowCallThreshold: 10 * time.Millisecond, OpenDuration: time.Minute}})
	for i := 0; i < 2; i++ {
		l, _ := s.Acquire(bg, LeaseOptions{})
		l.Complete(50*time.Millisecond, false) // 成功但慢
	}
	if _, err := s.Acquire(bg, LeaseOptions{}); !errors.Is(err, ErrServiceBreakerOpen) {
		t.Fatalf("slow calls via Complete should open the breaker: %v", err)
	}
	// Done（长会话）不参与慢调用判定
	_, s2, _ := newTestService(t, ServiceConfig{ServiceBreaker: &ServiceBreakerConfig{
		MinRequests: 2, SlowCallThreshold: time.Nanosecond, OpenDuration: time.Minute}})
	for i := 0; i < 3; i++ {
		l, err := s2.Acquire(bg, LeaseOptions{})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
		l.Done(false)
	}
}

func TestLeaseGovernanceRejections(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{
		Instances:       []InstanceConfig{{Addr: "10.0.0.1:80"}},
		RateLimit:       RateLimitConfig{InstanceMaxConcurrency: 1},
		InstanceBreaker: InstanceBreakerConfig{Disabled: true},
		ServiceBreaker:  &ServiceBreakerConfig{MinRequests: 2, OpenDuration: time.Minute},
		RetryBudget:     RetryBudgetConfig{Ratio: 0.0001, Burst: 1},
	})
	l, _ := s.Acquire(bg, LeaseOptions{})
	e, _ := l.Pick()
	if _, err := l.Pick(); !errors.Is(err, ErrInstanceOverloaded) {
		t.Fatalf("instance slot held: %v", err)
	}
	if !l.AllowRetry() || l.AllowRetry() {
		t.Fatal("retry budget: burst 1")
	}
	e.Release()
	l.Done(true)
	l, _ = s.Acquire(bg, LeaseOptions{})
	l.Done(true)
	if _, err := s.Acquire(bg, LeaseOptions{}); !errors.Is(err, ErrServiceBreakerOpen) || !IsFastFail(err) {
		t.Fatalf("failed leases feed the service breaker: %v", err)
	}
	g.SetDegrade("svc", true)
	if _, err := g.Acquire(bg, "svc", LeaseOptions{}); !errors.Is(err, ErrManualDegrade) {
		t.Fatalf("manual degrade: %v", err)
	}
	if _, err := g.Acquire(bg, "nope", LeaseOptions{}); !errors.Is(err, ErrServiceNotFound) {
		t.Fatal("unknown service")
	}
}

func TestLeaseCustomLimiterAndRetrySwitch(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{RetryBudget: RetryBudgetConfig{Ratio: -1},
		RateLimit: RateLimitConfig{Custom: []Limiter{NewKeyedLimiter(1, 1, nil)}}})
	l, err := s.Acquire(bg, LeaseOptions{Call: &CallInfo{LimitKey: "t1"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Acquire(bg, LeaseOptions{Call: &CallInfo{LimitKey: "t1"}}); !IsLimited(err) {
		t.Fatalf("custom limiter applies to leases: %v", err)
	}
	if !l.AllowRetry() {
		t.Fatal("unlimited budget")
	}
	g.SetFeature("svc", FeatureRetry, false)
	if l.AllowRetry() {
		t.Fatal("retry switch off")
	}
	l.Done(false)
}

func TestKeyedLimiterEvictionBounded(t *testing.T) {
	l := NewKeyedLimiter(1, 1, func(c *CallInfo) string { return c.Header.Get("X-User") }, WithMaxKeys(2)).(*keyedLimiter)
	for _, u := range []string{"u1", "u2", "u3", "u4"} {
		c := &CallInfo{Header: map[string][]string{"X-User": {u}}}
		if _, err := l.Acquire(bg, c); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(l.buckets); n > 2 {
		t.Fatalf("buckets should be bounded by maxKeys, got %d", n)
	}
}

func TestGovernorManualOpsHealthAndEvents(t *testing.T) {
	g, s, events := newTestService(t, ServiceConfig{Instances: []InstanceConfig{
		{Addr: "a:1", Tags: map[string]string{"idc": "bj"}}, {Addr: "b:1", Tags: map[string]string{"idc": "gz"}},
		{Addr: "c:1", Tags: map[string]string{"idc": "gz"}},
	}})
	if h := s.Health(); !h.Healthy() || h.Available != 3 || h.Total != 3 {
		t.Fatalf("health: %+v", h)
	}
	if err := g.DisableInstance("svc", "a:1", DisableOptions{Operator: "ops"}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.DisableByTag("svc", "idc", "gz", DisableOptions{}); !errors.Is(err, ErrOffRatioExceeded) {
		t.Fatalf("ratio protection: %v", err)
	}
	if h, _ := g.Health("svc"); h.Available != 2 {
		t.Fatalf("disabled instance not available: %+v", h)
	}
	g.EnableInstance("svc", "a:1")
	g.SetInstanceWeight("svc", "b:1", 300)
	if g.SetInstanceWeight("svc", "b:1", -1) == nil {
		t.Fatal("negative weight")
	}
	g.SetDegrade("svc", true)
	if h := s.Health(); h.Healthy() || !h.ManualDegrade {
		t.Fatal("manual degrade makes the service unhealthy")
	}
	g.SetDegrade("svc", false)
	types := map[EventType]bool{}
	for _, e := range events() {
		types[e.Type] = true
	}
	for _, want := range []EventType{EventInstanceDisabled, EventInstanceEnabled, EventWeightChanged, EventDegradeSwitch} {
		if !types[want] {
			t.Errorf("missing event %s", want)
		}
	}
	if _, err := g.Register(ServiceConfig{Name: "svc", Instances: []InstanceConfig{{Addr: "x:1"}}}); !errors.Is(err, ErrServiceExists) {
		t.Fatal("duplicate register")
	}
	if len(g.AllStats()) != 1 {
		t.Fatal("AllStats")
	}
	g.Unregister("svc")
	if _, err := g.Service("svc"); !errors.Is(err, ErrServiceNotFound) {
		t.Fatal("unregister")
	}
}

func TestExtensionFeaturesAndStats(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{})
	on, configured := false, false
	if err := s.RegisterFeature("my_cache", FeatureHandler{
		Get: func() bool { return on }, Set: func(v bool) { on = v }, Configured: func() bool { return configured },
	}); err != nil {
		t.Fatal(err)
	}
	if s.RegisterFeature(FeatureRetry, FeatureHandler{Get: func() bool { return true }, Set: func(bool) {}}) == nil {
		t.Fatal("cannot override built-in feature")
	}
	if err := g.SetFeature("svc", "my_cache", true); !errors.Is(err, ErrFeatureNotConfigured) {
		t.Fatalf("not configured: %v", err)
	}
	configured = true
	if err := g.SetFeature("svc", "my_cache", true); err != nil || !on || !s.Enabled("my_cache") {
		t.Fatalf("extension feature toggle: %v", err)
	}
	fs, _ := g.Features("svc")
	if !fs["my_cache"] || !fs[FeatureRetry] {
		t.Fatalf("features: %v", fs)
	}
	if err := g.CheckFeatures("svc", map[Feature]bool{"bogus": true}); !errors.Is(err, ErrUnknownFeature) {
		t.Fatal("unknown feature")
	}
	if err := g.CheckFeatures("svc", map[Feature]bool{FeatureRateLimit: true}); !errors.Is(err, ErrFeatureNotConfigured) {
		t.Fatal("rate_limit not configured")
	}
	s.RegisterStats("proto", func() any { return map[string]int{"sessions": 3} })
	if st := s.Stats(); st.Extensions["proto"].(map[string]int)["sessions"] != 3 {
		t.Fatalf("extension stats: %+v", st.Extensions)
	}
}

func TestPreferOtherTagWithCallInfo(t *testing.T) {
	_, s, _ := newTestService(t, ServiceConfig{
		Instances: []InstanceConfig{{Addr: "bj1:1", Tags: map[string]string{"idc": "bj"}},
			{Addr: "bj2:1", Tags: map[string]string{"idc": "bj"}}, {Addr: "gz1:1", Tags: map[string]string{"idc": "gz"}}},
		Balancer: PreferOtherTag("idc", NewRoundRobin()),
	})
	l, _ := s.Acquire(bg, LeaseOptions{})
	e1, _ := l.Pick() // RR → bj1
	e2, _ := l.Pick() // 重试：优先换机房
	if e1.Tag("idc") != "bj" || e2.Tag("idc") != "gz" {
		t.Fatalf("retry should switch idc: %s → %s", e1.Addr(), e2.Addr())
	}
	e1.Release()
	e2.Release()
	l.Done(false)
}
