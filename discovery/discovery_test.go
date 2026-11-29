package discovery

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-12345678/servclient/govern"
)

// chanD 测试用 Discovery：每次 Watch 返回一个新通道，测试通过 push 推送列表、close 中断。
type chanD struct {
	mu    sync.Mutex
	ch    chan []govern.InstanceConfig
	ready atomic.Int32 // 成功的 Watch 次数（通道已就绪）
	fail  atomic.Bool
}

func (d *chanD) Watch(ctx context.Context, _ string) (<-chan []govern.InstanceConfig, error) {
	if d.fail.Load() {
		return nil, errors.New("registry down")
	}
	ch := make(chan []govern.InstanceConfig, 16)
	d.mu.Lock()
	d.ch = ch
	d.mu.Unlock()
	d.ready.Add(1)
	return ch, nil
}

func (d *chanD) push(list ...string) {
	d.pushConfigs(cfgs(list...))
}

func (d *chanD) pushConfigs(list []govern.InstanceConfig) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ch <- list
}

func (d *chanD) close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	close(d.ch)
}

func cfgs(addrs ...string) []govern.InstanceConfig {
	out := make([]govern.InstanceConfig, len(addrs))
	for i, a := range addrs {
		out[i] = govern.InstanceConfig{Addr: a}
	}
	return out
}

type recorder struct {
	mu sync.Mutex
	ev []govern.Event
}

func (r *recorder) add(e govern.Event) { r.mu.Lock(); r.ev = append(r.ev, e); r.mu.Unlock() }
func (r *recorder) count(t govern.EventType) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.ev {
		if e.Type == t {
			n++
		}
	}
	return n
}

func newGov(t *testing.T, names ...string) *govern.Governor {
	t.Helper()
	g := govern.New(govern.Options{})
	for _, n := range names {
		if _, err := g.Register(govern.ServiceConfig{Name: n, DynamicInstances: true,
			Protection: govern.ProtectionConfig{Warmup: -1}}); err != nil {
			t.Fatal(err)
		}
	}
	return g
}

func addrsOf(t *testing.T, g *govern.Governor, svc string) string {
	t.Helper()
	st, err := g.Stats(svc)
	if err != nil {
		t.Fatal(err)
	}
	var a []string
	for _, in := range st.Instances {
		a = append(a, in.Addr)
	}
	return strings.Join(a, ",")
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for " + what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func run(t *testing.T, s *Syncer) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	return func() { cancel(); <-done }
}

func TestSyncerFirstImmediateThenDebounced(t *testing.T) {
	g := newGov(t, "svc")
	rec := &recorder{}
	s := NewSyncer(g, SyncOptions{Debounce: 60 * time.Millisecond, MaxDelay: 150 * time.Millisecond, OnEvent: rec.add})
	d := &chanD{}
	if err := s.Add("svc", d, "t"); err != nil {
		t.Fatal(err)
	}
	if err := s.Add("svc", d, "t"); !errors.Is(err, ErrDuplicate) {
		t.Fatal("duplicate add")
	}
	if err := s.Add("missing", d, "t"); err == nil {
		t.Fatal("service must be registered first")
	}
	stop := run(t, s)
	defer stop()
	eventually(t, "watch", func() bool { return d.ready.Load() == 1 })
	d.push("b:1", "a:1")
	eventually(t, "first list applied immediately", func() bool { return addrsOf(t, g, "svc") == "a:1,b:1" })

	// 批量上线：3 次推送合并为一次提交
	d.push("a:1", "b:1", "c:1")
	time.Sleep(20 * time.Millisecond)
	d.push("a:1", "b:1", "c:1", "d:1")
	time.Sleep(20 * time.Millisecond)
	d.push("a:1", "b:1", "c:1", "d:1", "e:1")
	time.Sleep(30 * time.Millisecond)
	if addrsOf(t, g, "svc") != "a:1,b:1" {
		t.Fatal("debounce: must not apply yet")
	}
	eventually(t, "debounced apply", func() bool { return addrsOf(t, g, "svc") == "a:1,b:1,c:1,d:1,e:1" })
	eventually(t, "update event", func() bool { return rec.count(EventDiscoveryUpdate) >= 2 })
	if n := rec.count(EventDiscoveryUpdate); n != 2 {
		t.Fatalf("updates should be merged: %d", n)
	}

	// 持续变化：MaxDelay 保证至少定期提交
	start := time.Now()
	for i := 0; i < 12; i++ {
		d.push(append([]string{"a:1", "b:1", "c:1", "d:1", "e:1"}, strings.Repeat("x", i+1)+":1")...)
		time.Sleep(25 * time.Millisecond)
		if strings.Contains(addrsOf(t, g, "svc"), "x") {
			break
		}
	}
	if el := time.Since(start); !strings.Contains(addrsOf(t, g, "svc"), "x") || el > 260*time.Millisecond {
		t.Fatalf("max delay should force a commit, elapsed %v", el)
	}
	st := s.Status()
	if len(st) != 1 || st[0].AppliedAt == nil || st[0].Received != 6 {
		t.Fatalf("status: %+v", st)
	}
}

func TestSyncerShrinkRetainedByGovernAndWatchRetry(t *testing.T) {
	g := newGov(t, "svc")
	rec := &recorder{}
	s := NewSyncer(g, SyncOptions{Debounce: -1, RetryInterval: 30 * time.Millisecond, OnEvent: rec.add})
	d := &chanD{}
	s.Add("svc", d, "t")
	stop := run(t, s)
	defer stop()
	eventually(t, "watch", func() bool { return d.ready.Load() == 1 })
	d.push("a:1", "b:1", "c:1", "d:1")
	eventually(t, "applied", func() bool { return addrsOf(t, g, "svc") == "a:1,b:1,c:1,d:1" })
	d.push("x:1") // 注册中心异常：4 → 1 且换了地址：x 立即加入，消失的 a / b / c / d 保留
	eventually(t, "retained", func() bool { st := s.Status(); return st[0].Retained == 4 })
	if addrsOf(t, g, "svc") != "x:1,a:1,b:1,c:1,d:1" {
		t.Fatalf("additions apply, removals retained: %s", addrsOf(t, g, "svc"))
	}
	if gs, _ := g.Stats("svc"); gs.RetainedInstances == nil {
		t.Fatal("retained visible in governor stats")
	}

	// Watch 中断 → 记录错误并重新 Watch
	d.fail.Store(true)
	d.close()
	eventually(t, "error recorded", func() bool { return rec.count(EventDiscoveryError) >= 2 })
	if s.Status()[0].LastError == "" {
		t.Fatal("last error in status")
	}
	before := d.ready.Load()
	d.fail.Store(false)
	eventually(t, "rewatch", func() bool { return d.ready.Load() > before })
	d.push("a:1", "b:1", "c:1", "d:1", "e:1")
	eventually(t, "recovered", func() bool {
		st := s.Status()[0]
		return st.LastError == "" && st.Retained == 0
	})
	if got := addrsOf(t, g, "svc"); got != "a:1,b:1,c:1,d:1,e:1" {
		t.Fatalf("instances after recovery: %s", got)
	}
}

func TestSyncerSnapshot(t *testing.T) {
	dir := t.TempDir()
	g := newGov(t, "svc/a")
	s := NewSyncer(g, SyncOptions{Debounce: -1, SnapshotDir: dir})
	d := &chanD{}
	s.Add("svc/a", d, "t")
	stop := run(t, s)
	eventually(t, "watch", func() bool { return d.ready.Load() == 1 })
	d.pushConfigs([]govern.InstanceConfig{{Addr: "a:1", Weight: 50, Tags: map[string]string{"idc": "gz"}}, {Addr: "b:1"}})
	path := filepath.Join(dir, "svc%2Fa.json")
	eventually(t, "snapshot written", func() bool { _, err := os.Stat(path); return err == nil })
	stop()

	// 进程重启、注册中心不可用：用快照启动
	g2 := newGov(t, "svc/a")
	rec := &recorder{}
	s2 := NewSyncer(g2, SyncOptions{SnapshotDir: dir, OnEvent: rec.add})
	down := &chanD{}
	down.fail.Store(true)
	if err := s2.Add("svc/a", down, "t"); err != nil {
		t.Fatal(err)
	}
	st, _ := g2.Stats("svc/a")
	if len(st.Instances) != 2 || st.Instances[0].Weight != 50 || st.Instances[0].Tags["idc"] != "gz" {
		t.Fatalf("snapshot should initialize instances: %+v", st.Instances)
	}
	if rec.count(EventSnapshotLoaded) != 1 || !s2.Status()[0].FromSnapshot {
		t.Fatal("snapshot event / status")
	}

	// 已有实例（如 TOML 中写了初始列表）时不用快照
	g3 := govern.New(govern.Options{})
	g3.Register(govern.ServiceConfig{Name: "svc/a", Instances: cfgs("static:1")})
	NewSyncer(g3, SyncOptions{SnapshotDir: dir}).Add("svc/a", down, "t")
	if addrsOf(t, g3, "svc/a") != "static:1" {
		t.Fatal("snapshot must not override configured instances")
	}
}

func TestSyncerAddWhileRunningAndRemove(t *testing.T) {
	g := newGov(t, "a", "b")
	s := NewSyncer(g, SyncOptions{Debounce: -1})
	stop := run(t, s)
	defer stop()
	eventually(t, "running", func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.runCtx != nil })
	if err := s.Run(context.Background()); err == nil {
		t.Fatal("second Run must fail")
	}
	s.Add("a", Static(govern.InstanceConfig{Addr: "s:1"}), "")
	eventually(t, "static applied", func() bool { return addrsOf(t, g, "a") == "s:1" })
	d := &chanD{}
	s.Add("b", d, "t")
	eventually(t, "watch b", func() bool { return d.ready.Load() == 1 })
	if !s.Remove("b") || s.Has("b") || s.Remove("b") {
		t.Fatal("remove")
	}
}

func TestPollFileAndDNS(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "x.json")
	os.WriteFile(path, []byte(`["10.0.0.2:80", {"addr": "10.0.0.1:80", "weight": 30, "tags": {"idc": "bj"}}]`), 0o644)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, _ := File(20*time.Millisecond).Watch(ctx, path)
	first := <-ch
	if len(first) != 2 || first[0].Addr != "10.0.0.1:80" || first[0].Weight != 30 || first[0].Tags["idc"] != "bj" {
		t.Fatalf("file: %+v", first)
	}
	os.WriteFile(path, []byte(`{not json`), 0o644) // 格式错误：保持上次结果，不推送
	time.Sleep(60 * time.Millisecond)
	os.WriteFile(path, []byte(`{"instances": ["10.0.0.3:80"]}`), 0o644)
	select {
	case l := <-ch:
		if len(l) != 1 || l[0].Addr != "10.0.0.3:80" {
			t.Fatalf("changed: %+v", l)
		}
	case <-time.After(time.Second):
		t.Fatal("file change not pushed")
	}
	select {
	case l := <-ch:
		t.Fatalf("unchanged content must not be pushed: %+v", l)
	case <-time.After(60 * time.Millisecond):
	}
	cancel()
	for range ch {
	}

	if _, err := ParseInstances([]byte(`[{"weight": 1}]`)); err == nil {
		t.Fatal("addr required")
	}

	dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer dcancel()
	dch, _ := DNS(time.Hour).Watch(dctx, "localhost:8080")
	select {
	case l := <-dch:
		if len(l) == 0 || !strings.HasSuffix(l[0].Addr, ":8080") {
			t.Fatalf("dns: %+v", l)
		}
	case <-dctx.Done():
		t.Skip("localhost does not resolve in this environment")
	}

	var errs atomic.Int32
	pctx, pcancel := context.WithCancel(context.Background())
	pch, _ := Poll(10*time.Millisecond, func(context.Context, string) ([]govern.InstanceConfig, error) {
		return nil, errors.New("boom")
	}, func(string, error) { errs.Add(1) }).Watch(pctx, "x")
	time.Sleep(50 * time.Millisecond)
	pcancel()
	if _, ok := <-pch; ok || errs.Load() < 2 {
		t.Fatal("poll errors must not push and must be reported")
	}
}

func TestEqual(t *testing.T) {
	a := []govern.InstanceConfig{{Addr: "a", Tags: map[string]string{}}}
	b := []govern.InstanceConfig{{Addr: "a"}}
	if !Equal(a, b) || Equal(a, nil) || Equal(a, []govern.InstanceConfig{{Addr: "a", Weight: 2}}) {
		t.Fatal("equal")
	}
}
