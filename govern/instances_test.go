package govern

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func addrs(n int, prefix string) []InstanceConfig {
	out := make([]InstanceConfig, n)
	for i := range out {
		out[i] = InstanceConfig{Addr: fmt.Sprintf("%s%d:80", prefix, i)}
	}
	return out
}

func instAddrs(s *Service) string {
	var a []string
	for _, ins := range s.cluster.all() {
		a = append(a, ins.addr)
	}
	return strings.Join(a, ",")
}

func TestSetInstancesIncrementalMergeKeepsState(t *testing.T) {
	g, s, events := newTestService(t, ServiceConfig{
		Instances:  addrs(3, "a"),
		Protection: ProtectionConfig{Warmup: time.Minute, MaxOffRatio: -1},
	})
	// a0 人工摘除、a1 熔断隔离
	g.DisableInstance("svc", "a0:80", DisableOptions{Reason: "disk"})
	a1, _ := s.cluster.lookup("a1:80")
	for i := 0; i < 5; i++ {
		a1.record(monoNow(), time.Millisecond, true)
	}
	l, _ := s.Acquire(bg, LeaseOptions{})
	ep, err := l.Pick() // 在途请求持有 a2
	if err != nil || ep.Addr() != "a2:80" {
		t.Fatalf("pick: %v %v", ep, err)
	}

	res, err := g.SetInstances("svc", []InstanceConfig{{Addr: "a0:80"}, {Addr: "a1:80"}, {Addr: "b0:80", Tags: map[string]string{"idc": "gz"}}})
	if err != nil || strings.Join(res.Added, ",") != "b0:80" || strings.Join(res.Removed, ",") != "a2:80" {
		t.Fatalf("result: %+v %v", res, err)
	}
	st := s.Stats()
	if st.Instances[0].State != StateDisabled || st.Instances[0].Manual.Reason != "disk" || st.Instances[1].State != StateIsolated {
		t.Fatalf("existing instances must keep manual / breaker state: %+v", st.Instances[:2])
	}
	if st.Instances[2].EffectiveWeight >= 100 || st.Instances[2].Tags["idc"] != "gz" {
		t.Fatalf("new instance should warm up and carry tags: %+v", st.Instances[2])
	}
	if st.InstancesUpdatedAt == nil || len(st.Instances) != 3 {
		t.Fatal("stats")
	}
	ep.Record(time.Millisecond, false) // 被移除的实例上的在途请求正常结束
	ep.Release()
	l.Done(false)
	if len(g.DisableByTagMust(t, "idc", "gz")) != 1 {
		t.Fatal("tags from update are searchable")
	}
	found := false
	for _, e := range events() {
		found = found || e.Type == EventInstancesUpdated
	}
	if !found {
		t.Fatal("missing instances_updated event")
	}
}

// DisableByTagMust 测试辅助：按标签查找实例（不实际摘除）。
func (g *Governor) DisableByTagMust(t *testing.T, k, v string) []*Instance {
	s, err := g.Service("svc")
	if err != nil {
		t.Fatal(err)
	}
	return s.cluster.byTag(k, v)
}

func TestSetInstancesTombstoneAndWeight(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{
		Instances:      addrs(4, "a"),
		InstanceUpdate: InstanceUpdateConfig{Tombstone: time.Minute},
		Protection:     ProtectionConfig{MaxOffRatio: -1},
	})
	g.DisableInstance("svc", "a3:80", DisableOptions{Reason: "keep me"})
	g.SetInstanceWeight("svc", "a0:80", 30) // 人工调权

	g.SetInstances("svc", addrs(3, "a")) // a3 消失 → 进入墓碑
	if _, err := s.cluster.lookup("a3:80"); !errors.Is(err, ErrInstanceNotFound) {
		t.Fatal("removed instance must not be addressable")
	}
	g.SetInstances("svc", addrs(4, "a")) // a3 在墓碑期内回来
	a3, _ := s.cluster.lookup("a3:80")
	if a3.activeManual(monoNow()) == nil || a3.activeManual(monoNow()).Reason != "keep me" {
		t.Fatal("tombstoned instance should restore its manual disable state")
	}
	a0, _ := s.cluster.lookup("a0:80")
	if a0.weight.Load() != 30 {
		t.Fatal("same configured weight must not override manual weight adjustment")
	}
	list := addrs(4, "a")
	list[0].Weight = 200
	g.SetInstances("svc", list)
	if a0.weight.Load() != 200 {
		t.Fatal("changed configured weight should apply")
	}
	if res, _ := g.SetInstances("svc", list); len(res.Added)+len(res.Removed)+len(res.Updated) != 0 {
		t.Fatalf("identical update is a no-op: %+v", res)
	}
}

func TestShrinkRetainsMissingInstancesThenRemoves(t *testing.T) {
	g, s, events := newTestService(t, ServiceConfig{
		Instances:      addrs(10, "a"),
		InstanceUpdate: InstanceUpdateConfig{ShrinkConfirm: 80 * time.Millisecond},
	})
	res, _ := g.SetInstances("svc", addrs(3, "a")) // 10 → 3：骤降 70% > 50%
	if len(res.Retained) != 7 || len(res.Removed) != 0 || res.RemoveAt == nil || len(s.cluster.all()) != 10 {
		t.Fatalf("missing instances should be retained: %+v", res)
	}
	r := s.Stats().RetainedInstances
	if r == nil || len(r.Instances) != 7 || r.Reported != 3 || r.Baseline != 10 || !strings.Contains(r.Reason, "net shrink") {
		t.Fatalf("retained visible in stats: %+v", r)
	}
	time.Sleep(40 * time.Millisecond)
	if res2, _ := g.SetInstances("svc", addrs(3, "a")); !res2.RemoveAt.Equal(*res.RemoveAt) {
		t.Fatal("repeated pushes must not restart the per-instance countdown")
	}
	time.Sleep(80 * time.Millisecond)
	if len(s.cluster.all()) != 3 || s.Stats().RetainedInstances != nil {
		t.Fatalf("retained instances should be removed after shrink_confirm: %s", instAddrs(s))
	}
	if res3, _ := g.SetInstances("svc", addrs(2, "a")); len(res3.Retained) != 0 || len(s.cluster.all()) != 2 {
		t.Fatal("after removal, baseline becomes the new size (3 → 2 is normal)")
	}
	retained, expired := 0, 0
	for _, e := range events() {
		switch {
		case e.Type == EventInstancesRetained:
			retained++
		case e.Type == EventInstancesUpdated && strings.Contains(e.Detail, "expired"):
			expired++
		}
	}
	if retained != 1 || expired != 1 {
		t.Fatalf("events retained=%d expired=%d", retained, expired)
	}
}

func TestShrinkRecoveredBeforeConfirm(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{Instances: addrs(10, "a"), InstanceUpdate: InstanceUpdateConfig{ShrinkConfirm: 60 * time.Millisecond}})
	g.SetInstances("svc", addrs(2, "a"))  // 注册中心抖动：骤降
	g.SetInstances("svc", addrs(10, "a")) // 几毫秒后恢复
	time.Sleep(100 * time.Millisecond)
	if len(s.cluster.all()) != 10 || s.Stats().RetainedInstances != nil {
		t.Fatal("flap should be absorbed")
	}
}

// 滚动发布：老实例陆续下线、新实例陆续上线，列表一直在变。
// 新实例必须立即接流量；老实例在列表恢复正常规模时立即删除，不需要等待。
func TestRollingDeployAddsImmediately(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{Instances: addrs(10, "old"), InstanceUpdate: InstanceUpdateConfig{ShrinkConfirm: time.Hour}})
	list := func(old, new int) []InstanceConfig {
		out := addrs(old, "old")
		for i := 0; i < new; i++ {
			out = append(out, InstanceConfig{Addr: fmt.Sprintf("new%d:80", i)})
		}
		return out
	}
	// 老实例下线比新实例就绪快：10 → 4 老 + 0 新（骤降，保留消失的 6 个）
	res, _ := g.SetInstances("svc", list(4, 0))
	if len(res.Retained) != 6 || len(s.cluster.all()) != 10 {
		t.Fatalf("step1: %+v", res)
	}
	// 4 老 + 2 新 = 6 ≥ 5：恢复正常，新实例生效，保留的老实例立即删除
	res, _ = g.SetInstances("svc", list(4, 2))
	if len(res.Added) != 2 || len(res.Removed) != 6 || len(res.Retained) != 0 || len(s.cluster.all()) != 6 {
		t.Fatalf("step2: %+v (%s)", res, instAddrs(s))
	}
	// 0 老 + 2 新 = 2 < 6×0.5：骤降，保留消失的 4 个老实例
	res, _ = g.SetInstances("svc", list(0, 2))
	if len(res.Retained) != 4 || len(s.cluster.all()) != 6 {
		t.Fatalf("step3: %+v", res)
	}
	// 仍处于骤降状态时又上线了 new2：新增实例立即生效，不等保留期
	res, _ = g.SetInstances("svc", []InstanceConfig{{Addr: "new0:80"}, {Addr: "new2:80"}})
	if strings.Join(res.Added, ",") != "new2:80" || len(res.Retained) != 5 {
		t.Fatalf("step4: %+v", res)
	}
	if _, err := s.cluster.lookup("new2:80"); err != nil {
		t.Fatal("new instance must be routable immediately")
	}
	res, _ = g.SetInstances("svc", list(0, 6))
	if len(res.Retained) != 0 || instAddrs(s) != "new0:80,new1:80,new2:80,new3:80,new4:80,new5:80" {
		t.Fatalf("final: %+v %s", res, instAddrs(s))
	}
}

func TestBlueGreenAndGrowNotHeld(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{Instances: addrs(4, "blue")})
	if res, _ := g.SetInstances("svc", addrs(4, "green")); len(res.Retained) != 0 || len(res.Added) != 4 || len(res.Removed) != 4 {
		t.Fatalf("blue/green swap (same size) must apply: %+v", res)
	}
	if res, _ := g.SetInstances("svc", addrs(8, "green")); len(res.Retained) != 0 {
		t.Fatal("growth must apply")
	}
	if res, _ := g.SetInstances("svc", addrs(5, "green")); len(res.Retained) != 0 || len(s.cluster.all()) != 5 { // 8 → 5，减少 37.5%
		t.Fatal("moderate scale-down must apply")
	}
}

func TestEmptyListAndMinInstances(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{Instances: addrs(3, "a"), InstanceUpdate: InstanceUpdateConfig{ShrinkConfirm: 30 * time.Millisecond}})
	res, _ := g.SetInstances("svc", nil)
	if len(res.Retained) != 3 || res.RemoveAt != nil {
		t.Fatalf("empty list: retain all, no countdown: %+v", res)
	}
	time.Sleep(60 * time.Millisecond)
	if len(s.cluster.all()) != 3 {
		t.Fatal("empty list must never remove instances automatically")
	}
	// 空列表之后出现部分列表：从此刻开始计时，而不是从变空时开始
	res, _ = g.SetInstances("svc", addrs(1, "a"))
	if len(res.Retained) != 2 || res.RemoveAt == nil || time.Until(*res.RemoveAt) < 20*time.Millisecond {
		t.Fatalf("countdown starts when the list becomes non-empty: %+v", res)
	}
	if ok, _ := g.KeepRetainedInstances("svc"); !ok || s.Stats().RetainedInstances.Instances[0].Kept != true {
		t.Fatal("keep")
	}
	time.Sleep(60 * time.Millisecond)
	if len(s.cluster.all()) != 3 {
		t.Fatal("kept instances are not removed automatically")
	}
	if res, ok, _ := g.RemoveRetainedInstances("svc"); !ok || len(res.Removed) != 2 || len(s.cluster.all()) != 1 {
		t.Fatalf("manual remove: %+v", res)
	}
	if _, ok, _ := g.RemoveRetainedInstances("svc"); ok {
		t.Fatal("nothing retained")
	}
	if ok, _ := g.KeepRetainedInstances("svc"); ok {
		t.Fatal("nothing retained")
	}

	g2, s2, _ := newTestService(t, ServiceConfig{Name: "m", Instances: addrs(3, "a"),
		InstanceUpdate: InstanceUpdateConfig{MinInstances: 3, MaxShrinkRatio: -1, AllowEmpty: true, ShrinkConfirm: 30 * time.Millisecond}})
	if res, _ := g2.SetInstances("m", addrs(2, "a")); len(res.Retained) != 1 || !strings.Contains(res.Reason, "min_instances") {
		t.Fatalf("below min_instances: %+v", res)
	}
	g2.SetInstances("m", nil)
	time.Sleep(60 * time.Millisecond)
	if len(s2.cluster.all()) != 0 {
		t.Fatal("AllowEmpty: retained instances expire even for an empty list")
	}
}

func TestDynamicInstancesAndValidation(t *testing.T) {
	g := New(Options{})
	if _, err := g.Register(ServiceConfig{Name: "x"}); err == nil {
		t.Fatal("static service without instances must fail")
	}
	s, err := g.Register(ServiceConfig{Name: "dyn", DynamicInstances: true, Protection: ProtectionConfig{Warmup: -1}})
	if err != nil {
		t.Fatal(err)
	}
	l, _ := s.Acquire(bg, LeaseOptions{})
	if _, err := l.Pick(); !errors.Is(err, ErrNoAvailableInstance) {
		t.Fatalf("no instances yet: %v", err)
	}
	l.Cancel()
	if h := s.Health(); h.Healthy() || h.Total != 0 {
		t.Fatal("empty dynamic service is unhealthy")
	}
	if res, _ := g.SetInstances("dyn", addrs(2, "a")); len(res.Added) != 2 { // 初始注入不受骤降保护影响
		t.Fatal("initial injection")
	}
	l, _ = s.Acquire(bg, LeaseOptions{})
	if ep, err := l.Pick(); err != nil {
		t.Fatal(err)
	} else {
		ep.Release()
	}
	l.Done(false)
	if _, err := g.SetInstances("dyn", []InstanceConfig{{Addr: "a:1"}, {Addr: "a:1"}}); err == nil {
		t.Fatal("duplicate addr")
	}
	if _, err := g.SetInstances("dyn", []InstanceConfig{{Addr: ""}}); err == nil {
		t.Fatal("empty addr")
	}
	if _, err := g.SetInstances("nope", nil); !errors.Is(err, ErrServiceNotFound) {
		t.Fatal("unknown service")
	}
}

func TestConcurrentPickDuringUpdates(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{Instances: addrs(5, "a"), Balancer: NewP2C()})
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				l, err := s.Acquire(bg, LeaseOptions{})
				if err != nil {
					continue
				}
				if ep, err := l.Pick(); err == nil {
					ep.Record(time.Microsecond, false)
					ep.Release()
				}
				l.Done(false)
				_ = s.Stats()
			}
		}()
	}
	for i := 0; i < 200; i++ {
		g.SetInstances("svc", addrs(4+i%3, fmt.Sprintf("v%d-", i%5)))
	}
	close(stop)
	wg.Wait()
}

func TestAdminInstancesEndpoints(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{Instances: addrs(4, "a")})
	h := g.AdminHandler()
	code, out := adminCall(t, h, http.MethodPost, "/services/svc/instances", `[{"addr":"b0:80","weight":50,"tags":{"idc":"bj"}},{"addr":"b1:80"},{"addr":"b2:80"}]`)
	if code != 200 || len(out["result"].(map[string]any)["added"].([]any)) != 3 || len(s.cluster.all()) != 3 {
		t.Fatalf("inject: %d %v", code, out)
	}
	adminCall(t, h, http.MethodPost, "/services/svc/instances", `[]`)
	code, st := adminCall(t, h, http.MethodGet, "/services/svc", "")
	if code != 200 || st["retained_instances"] == nil {
		t.Fatalf("retained in admin stats: %v", st)
	}
	if code, out := adminCall(t, h, http.MethodPost, "/services/svc/instances/retained/keep", ""); code != 200 || out["ok"] != true {
		t.Fatal("keep")
	}
	if code, out := adminCall(t, h, http.MethodPost, "/services/svc/instances/retained/remove", ""); code != 200 || out["ok"] != true || len(s.cluster.all()) != 0 {
		t.Fatalf("remove: %v", out)
	}
	for body, want := range map[string]int{`[{"addr":""}]`: 400, `{bad`: 400} {
		if code, _ := adminCall(t, h, http.MethodPost, "/services/svc/instances", body); code != want {
			t.Errorf("%s: %d", body, code)
		}
	}
	if code, _ := adminCall(t, h, http.MethodPost, "/services/nope/instances", `[]`); code != 404 {
		t.Fatal("unknown service")
	}
}

func TestSingleInstanceChangesApplyImmediately(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{Instances: addrs(1, "a")})
	if res, _ := g.SetInstances("svc", addrs(1, "b")); len(res.Retained) != 0 || instAddrs(s) != "b0:80" {
		t.Fatalf("1 → 1 with a different address (replacement) must apply: %+v", res)
	}
	g.SetInstances("svc", addrs(2, "b"))
	if res, _ := g.SetInstances("svc", addrs(1, "b")); len(res.Retained) != 0 || len(s.cluster.all()) != 1 {
		t.Fatalf("2 → 1 (net shrink exactly 50%%) must apply: %+v", res)
	}
	if res, _ := g.SetInstances("svc", nil); len(res.Retained) != 1 || len(s.cluster.all()) != 1 {
		t.Fatalf("1 → 0 must retain the instance: %+v", res)
	}
}

// 注册中心一直不稳定：每个消失的实例按自己消失的时间计时，后续不同的推送不会让它无限期保留。
func TestRetainCountdownIsPerInstance(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{
		Instances:      addrs(10, "a"),
		InstanceUpdate: InstanceUpdateConfig{ShrinkConfirm: 100 * time.Millisecond},
	})
	start := time.Now()
	for i := 0; time.Since(start) < 300*time.Millisecond; i++ {
		g.SetInstances("svc", addrs(2+i%3, fmt.Sprintf("x%d-", i))) // 每 20ms 一份不同的骤降列表
		if len(s.cluster.mem.Load().byAddr) > 0 {
			if _, err := s.cluster.lookup("a0:80"); err != nil {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	el := time.Since(start)
	if _, err := s.cluster.lookup("a0:80"); err == nil || el < 90*time.Millisecond || el > 220*time.Millisecond {
		t.Fatalf("original instances should be removed ~100ms after they disappeared, got %v", el)
	}
}

// 滚动发布每步下线 2 个老实例、上线 1 个新实例：每步与上一次正常列表比较，净减少都远小于 50%，全部立即生效。
func TestGradualRollingShrinkAppliesEachStep(t *testing.T) {
	g, s, _ := newTestService(t, ServiceConfig{Instances: addrs(10, "old")})
	for step := 1; step <= 5; step++ {
		list := addrs(10-2*step, "old")
		for i := 0; i < step; i++ {
			list = append(list, InstanceConfig{Addr: fmt.Sprintf("new%d:80", i)})
		}
		res, _ := g.SetInstances("svc", list)
		if len(res.Retained) != 0 || len(s.cluster.all()) != 10-step || len(res.Added) != 1 || len(res.Removed) != 2 {
			t.Fatalf("step %d: %+v", step, res)
		}
	}
	if st := s.Stats(); st.RetainedInstances != nil || len(st.Instances) != 5 {
		t.Fatal("ends with 5 new instances, nothing retained")
	}
}
