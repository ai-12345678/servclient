// demo 启动 4 个本地下游（正常、慢、故障、正常），演示熔断隔离、人工摘除、限流与降级。
//
//	go run ./examples/demo
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"github.com/ai-12345678/servclient/httpc"
)

func startBackend(name string, handler func(w http.ResponseWriter)) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler(w)
		fmt.Fprintf(w, "hello from %s", name)
	}))
	return l.Addr().String()
}

func main() {
	var brokenFailing atomic.Bool
	brokenFailing.Store(true)

	normal1 := startBackend("normal-1", func(http.ResponseWriter) {})
	normal2 := startBackend("normal-2", func(http.ResponseWriter) {})
	slow := startBackend("slow", func(http.ResponseWriter) { time.Sleep(80 * time.Millisecond) })
	broken := startBackend("broken", func(w http.ResponseWriter) {
		if brokenFailing.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})

	client := httpc.New(httpc.Options{
		OnEvent: func(e httpc.Event) {
			fmt.Printf("  [event] %-20s %-16s %s\n", e.Type, e.Instance, e.Detail)
		},
	})
	defer client.Close()

	err := client.Register(httpc.ServiceConfig{
		Name: "user-svc",
		Instances: []httpc.InstanceConfig{
			{Addr: normal1, Tags: map[string]string{"idc": "bj"}},
			{Addr: normal2, Tags: map[string]string{"idc": "gz"}},
			{Addr: slow, Tags: map[string]string{"idc": "gz"}},
			{Addr: broken, Tags: map[string]string{"idc": "bj"}},
		},
		Timeout:   httpc.TimeoutConfig{Total: 500 * time.Millisecond, Attempt: 200 * time.Millisecond},
		Retry:     httpc.RetryConfig{MaxAttempts: 2, BackupDelay: 50 * time.Millisecond},
		RateLimit: httpc.RateLimitConfig{QPS: 2000, InstanceMaxConcurrency: 50},
		InstanceBreaker: httpc.InstanceBreakerConfig{
			MinIsolation: time.Second, MaxIsolation: 10 * time.Second,
		},
		ServiceBreaker: &httpc.ServiceBreakerConfig{Window: 5 * time.Second, MinRequests: 50, ErrRate: 0.5},
		Protection:     httpc.ProtectionConfig{Warmup: 2 * time.Second},
		Degrade: &httpc.DegradeConfig{
			StaleCacheTTL: time.Minute,
			Static:        &httpc.Response{StatusCode: 200, Body: []byte(`{"users":[]}`)},
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	// 运维接口（仅本机）：curl 127.0.0.1:9090/services/user-svc
	go http.ListenAndServe("127.0.0.1:9090", client.AdminHandler())

	step("1. 正常流量：broken 实例返回 503，会被重试兜住并很快被熔断隔离；slow 实例被 P2C 自动降权")
	load(client, 2*time.Second)
	printStats(client)

	step("2. broken 修复，隔离到期后自动恢复并慢启动")
	brokenFailing.Store(false)
	time.Sleep(1200 * time.Millisecond)
	load(client, 2*time.Second)
	printStats(client)

	step("3. 人工摘除：按标签摘除 bj 机房（排空 1s），再尝试摘除 gz（超过 50% 比例被拒绝）")
	n, err := client.DisableByTag("user-svc", "idc", "bj", httpc.DisableOptions{
		Mode: httpc.ModeDrain, DrainDuration: time.Second, TTL: time.Hour,
		Reason: "bj 机房网络割接", Operator: "ops",
	})
	fmt.Printf("  disable idc=bj: affected=%d err=%v\n", n, err)
	_, err = client.DisableByTag("user-svc", "idc", "gz", httpc.DisableOptions{})
	fmt.Printf("  disable idc=gz: err=%v\n", err)
	load(client, 2*time.Second)
	printStats(client)

	step("4. 手动降级：不再请求下游，返回缓存/静态兜底")
	client.SetDegrade("user-svc", true)
	resp, err := client.Get(context.Background(), "user-svc", "/users")
	fmt.Printf("  degraded=%v cause=%v body=%q err=%v\n", resp.Degraded, resp.DegradeCause, resp.Body, err)
	client.SetDegrade("user-svc", false)
	client.EnableByTag("user-svc", "idc", "bj")
}

func step(s string) { fmt.Printf("\n==== %s\n", s) }

func load(c *httpc.Client, d time.Duration) {
	var wg sync.WaitGroup
	var ok, fail atomic.Int64
	deadline := time.Now().Add(d)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				resp, err := c.Get(context.Background(), "user-svc", "/users")
				if err == nil && resp.StatusCode == 200 {
					ok.Add(1)
				} else {
					fail.Add(1)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	fmt.Printf("  load: ok=%d fail=%d\n", ok.Load(), fail.Load())
}

func printStats(c *httpc.Client) {
	st, _ := c.Stats("user-svc")
	fmt.Printf("  service: req=%d ok=%d fail=%d retries=%d backups=%d limited=%d degraded=%d breaker=%s panic=%v\n",
		st.Requests, st.Successes, st.Failures, st.Retries, st.Backups, st.RateLimited, st.Degraded, st.BreakerState, st.PanicMode)
	w := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(w, "  addr\tidc\tstate\teff_weight\treq\tfail\tlatency_ms\tisolations")
	for _, is := range st.Instances {
		fmt.Fprintf(w, "  %s\t%s\t%s\t%.0f\t%d\t%d\t%.1f\t%d\n", is.Addr, is.Tags["idc"], is.State,
			is.EffectiveWeight, is.Requests, is.Failures, is.LatencyMs, is.Isolations)
	}
	w.Flush()
}
