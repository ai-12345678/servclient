package config

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ai-12345678/servclient/discovery"
	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/httpc"
)

func TestParseDiscoveryAndInstanceUpdate(t *testing.T) {
	s, err := Parse(`
discovery = "dns://asr.internal:443"
[instance_update]
max_shrink_ratio = 0.3
shrink_confirm = "30s"
min_instances = 2
allow_empty = true
tombstone = "10m"
skip_warmup = true
`, "asr", Options{})
	if err != nil {
		t.Fatal(err)
	}
	u := s.Core.InstanceUpdate
	if s.Discovery == nil || s.DiscoveryTarget != "asr.internal:443" || s.DiscoveryURL != "dns://asr.internal:443" || !s.Core.DynamicInstances ||
		u.MaxShrinkRatio != 0.3 || u.ShrinkConfirm != 30*time.Second || u.MinInstances != 2 ||
		!u.AllowEmpty || u.Tombstone != 10*time.Minute || !u.SkipWarmup {
		t.Fatalf("mapping: %+v %+v", s, u)
	}
	if s, err := Parse("dynamic_instances = true\n", "x", Options{}); err != nil || !s.Core.DynamicInstances || s.Discovery != nil {
		t.Fatalf("dynamic_instances without discovery: %v", err)
	}
	for name, text := range map[string]string{
		"no scheme":     "discovery = \"asr.internal:443\"\n",
		"empty target":  "discovery = \"dns://\"\n",
		"unknown":       "discovery = \"nacos://asr\"\n",
		"bad duration":  "dynamic_instances = true\n[instance_update]\nshrink_confirm = \"soon\"\n",
		"unknown field": "dynamic_instances = true\n[instance_update]\nmax_remove_ratio = 0.5\n",
	} {
		if _, err := Parse(text, "x", Options{}); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
	_, err = Parse("discovery = \"nacos://asr\"\n", "x", Options{})
	if !strings.Contains(err.Error(), "available: dns, file") {
		t.Fatalf("unknown discovery should list available names: %v", err)
	}
	reg := NewRegistry().Discovery("nacos", discovery.Static())
	if s, err := Parse("discovery = \"nacos://public/asr\"\n", "x", Options{Registry: reg}); err != nil || s.DiscoveryTarget != "public/asr" {
		t.Fatalf("custom discovery: %v", err)
	}
}

func TestDiscoveryEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") }))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	dir := t.TempDir()
	list := filepath.Join(dir, "instances.json")
	os.WriteFile(list, []byte(`["`+addr+`"]`), 0o644)
	conf := writeFiles(t, map[string]string{
		"svc.toml": "discovery = \"fast://" + list + "\"\n[http]\ntimeout = \"1s\"\n",
	})
	reg := NewRegistry().Discovery("fast", discovery.File(10*time.Millisecond))

	hc := httpc.New(httpc.Options{})
	defer hc.Close()
	if _, err := LoadAndRegister(conf, Targets{HTTP: hc}, Options{Registry: reg}); err == nil || !strings.Contains(err.Error(), "Targets.Syncer is nil") {
		t.Fatalf("missing syncer must fail before registering: %v", err)
	}
	if _, err := hc.Governor().Stats("svc"); err == nil {
		t.Fatal("nothing should be registered on validation failure")
	}
	if _, err := LoadAndRegister(conf, Targets{HTTP: hc, Syncer: discovery.NewSyncer(govern.New(govern.Options{}), discovery.SyncOptions{})},
		Options{Registry: reg}); err == nil || !strings.Contains(err.Error(), "same Governor") {
		t.Fatalf("syncer governor mismatch: %v", err)
	}

	syncer := discovery.NewSyncer(hc.Governor(), discovery.SyncOptions{Debounce: -1})
	if _, err := LoadAndRegister(conf, Targets{HTTP: hc, Syncer: syncer}, Options{Registry: reg}); err != nil {
		t.Fatal(err)
	}
	if !syncer.Has("svc") {
		t.Fatal("service should be added to syncer")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go syncer.Run(ctx)
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, err := hc.Get(context.Background(), "svc", "/")
		if err == nil && string(resp.Body) == "ok" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("instances from discovery never arrived: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
