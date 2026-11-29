// router 演示 router → provider → sdk 三层架构：同一个 ASR 能力接入三家协议不同的供应商
// （WebSocket、HTTP 上传 + SSE、HTTP 同步），由 router 选择与切换。每个场景自校验，输出 ✔ / ✘。
//
//	go run ./examples/router
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/provider"
	"github.com/ai-12345678/servclient/router"
	"github.com/ai-12345678/servclient/ws"
)

var passN, failN int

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

func main() {
	ctx := context.Background()

	// ---------------- 下游：三家模拟供应商 ----------------
	wsV, sseV, httpV := newWSVendor(), newSSEVendor(), newHTTPVendor()

	// ---------------- SDK 层：一个 Governor，HTTP 与 WS 共用 ----------------
	var routerEvents []router.Event
	hc := httpc.New(httpc.Options{})
	defer hc.Close()
	gov := hc.Governor()
	wc := ws.New(gov, ws.Options{})

	must(gov.Register(govern.ServiceConfig{Name: "asr-vendor-ws", Instances: []govern.InstanceConfig{{Addr: wsV.addr}},
		RateLimit: govern.RateLimitConfig{MaxConcurrency: 100}}))
	mustErr(wc.Register(ws.Config{Service: "asr-vendor-ws", Dial: ws.DialConfig{MaxAttempts: 1}}))
	mustErr(hc.Register(httpc.ServiceConfig{Name: "asr-vendor-sse", Instances: []httpc.InstanceConfig{{Addr: sseV.addr}}}))
	mustErr(hc.Register(httpc.ServiceConfig{Name: "asr-vendor-http", Instances: []httpc.InstanceConfig{{Addr: httpV.addr}},
		Retry: httpc.RetryConfig{MaxAttempts: 1}}))

	// ---------------- provider 层：三个适配器 ----------------
	vWS := &WSVendor{Base: provider.Base{ProviderName: "vendor-ws", Health: provider.ServiceHealth(gov, "asr-vendor-ws")}, WS: wc, Service: "asr-vendor-ws"}
	vSSE := &SSEVendor{Base: provider.Base{ProviderName: "vendor-sse", Health: provider.ServiceHealth(gov, "asr-vendor-sse")}, HTTP: hc, Service: "asr-vendor-sse"}
	vHTTP := &HTTPVendor{Base: provider.Base{ProviderName: "vendor-http", Health: provider.ServiceHealth(gov, "asr-vendor-http")}, HTTP: hc, Service: "asr-vendor-http"}

	// ---------------- router 层 ----------------
	r, err := router.New[provider.ASR](router.Options{MaxAttempts: 3, Timeout: 5 * time.Second,
		OnEvent: func(e router.Event) { routerEvents = append(routerEvents, e) }},
		router.Route[provider.ASR]{Provider: vWS, Priority: 0, Labels: map[string]string{"lang": "zh"}},
		router.Route[provider.ASR]{Provider: vSSE, Priority: 1, Labels: map[string]string{"lang": "zh"}},
		router.Route[provider.ASR]{Provider: vHTTP, Priority: 2, Labels: map[string]string{"lang": "zh,en"}},
	)
	mustErr(err)

	audio := []string{"chunk-1|", "chunk-2|", "chunk-3|"}
	recognize := func(lang string) (texts []string, err error) {
		cfg := provider.ASRConfig{Language: lang, SampleRate: 16000, Format: "pcm", Tenant: "t1"}
		err = router.ForwardASR(ctx, r, router.Label("lang", lang), cfg, feed(audio), router.ASROptions{},
			func(res *provider.ASRResult) error { texts = append(texts, res.Text); return nil })
		return texts, err
	}
	last := func(xs []string) string {
		if len(xs) == 0 {
			return ""
		}
		return xs[len(xs)-1]
	}
	reset := func() {
		wsV.reject.Store(0)
		wsV.failBeforeResult.Store(false)
		wsV.dropAfter.Store(0)
		sseV.status.Store(200)
		httpV.code.Store(0)
		routerEvents = nil
	}

	fmt.Println("━━ router → provider → sdk：ASR 多供应商（WebSocket / SSE / HTTP 同步）")

	texts, err := recognize("zh")
	check("1. 正常：按优先级走 WebSocket 供应商，收到中间结果与最终结果",
		err == nil && last(texts) == "ws-final" && len(texts) == 4, "results=%v err=%v", texts, err)

	reset()
	wsV.reject.Store(503)
	texts, err = recognize("zh")
	check("2. WS 供应商握手 503 → 切换到 SSE 供应商（协议不同，对上层透明）",
		err == nil && last(texts) == "sse-final" && hasFailover(routerEvents, "vendor-ws", "vendor-sse"), "results=%v err=%v", texts, err)

	reset()
	wsV.failBeforeResult.Store(true)
	before := sseV.bytes.Load()
	texts, err = recognize("zh")
	got := sseV.bytes.Load() - before
	check("3. WS 供应商在出结果前异常关闭(1011) → 切换到 SSE，并重放已收到的全部音频",
		err == nil && last(texts) == "sse-final" && got == int64(len(strings.Join(audio, ""))), "sse 收到 %d 字节 results=%v err=%v", got, texts, err)

	reset()
	wsV.dropAfter.Store(2)
	startsSSE := sseV.requests.Load()
	texts, err = recognize("zh")
	check("4. WS 供应商已输出结果后断开 → 不再切换（避免结果重复），返回错误",
		err != nil && len(texts) >= 1 && sseV.requests.Load() == startsSSE, "已输出=%v err=%v", texts, err)

	reset()
	wsV.reject.Store(503)
	sseV.status.Store(400)
	texts, err = recognize("zh")
	check("5. SSE 供应商返回 400（参数错误，不可切换）→ 不再尝试 HTTP 供应商",
		err != nil && provider.Classify(err) == provider.ClassFatal && httpV.requests.Load() == 0, "err=%v", err)

	reset()
	httpV.code.Store(1001)
	_, errBusy := recognize("en") // en 只有 HTTP 供应商支持
	httpV.code.Store(2001)
	_, errBad := recognize("en")
	check("6. HTTP 供应商业务码映射：1001（繁忙）→ 可切换，2001（参数错误）→ 不可切换",
		provider.Classify(errBusy) == provider.ClassFailover && provider.Classify(errBad) == provider.ClassFatal,
		"1001=%s 2001=%s", provider.Classify(errBusy), provider.Classify(errBad))

	reset()
	texts, err = recognize("en")
	check("7. 按语种路由：lang=en 只匹配 HTTP 供应商", err == nil && last(texts) == "http-final", "results=%v", texts)

	reset()
	r.SetEnabled("vendor-ws", false)
	wsBefore := wsV.sessions.Load()
	texts, err = recognize("zh")
	r.SetEnabled("vendor-ws", true)
	check("8. 人工摘除供应商（router.SetEnabled）：流量直接走 SSE，不再尝试 WS",
		err == nil && last(texts) == "sse-final" && wsV.sessions.Load() == wsBefore, "results=%v", texts)

	reset()
	gov.SetDegrade("asr-vendor-ws", true) // SDK 层手动降级 → provider 健康检查不通过
	wsBefore = wsV.sessions.Load()
	order := r.Order(router.Label("lang", "zh"))
	texts, err = recognize("zh")
	gov.SetDegrade("asr-vendor-ws", false)
	check("9. 健康感知：WS 服务不健康（SDK 手动降级）→ router 把它排到最后，直接走 SSE",
		order[0] == "vendor-sse" && order[len(order)-1] == "vendor-ws" && err == nil && wsV.sessions.Load() == wsBefore,
		"order=%v", order)

	fmt.Println("\n  路由统计：")
	for _, st := range r.Stats() {
		fmt.Printf("    %-12s enabled=%-5v healthy=%-5v attempts=%-3d successes=%-3d failures=%-3d failovers=%d\n",
			st.Name, st.Enabled, st.Healthy, st.Attempts, st.Successes, st.Failures, st.Failovers)
	}
	fmt.Printf("\n══ 结果：%d 通过，%d 失败\n", passN, failN)
	if failN > 0 {
		os.Exit(1)
	}
}

func hasFailover(evs []router.Event, from, to string) bool {
	for _, e := range evs {
		if e.Type == router.EventFailover && e.From == from && e.To == to {
			return true
		}
	}
	return false
}

func feed(chunks []string) <-chan []byte {
	ch := make(chan []byte, len(chunks))
	for _, c := range chunks {
		ch <- []byte(c)
	}
	close(ch)
	return ch
}

func must(_ any, err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func mustErr(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func listen(h http.Handler) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	go http.Serve(l, h)
	return l.Addr().String()
}

// ---------------------------------------------------------------------------
// 模拟供应商
// ---------------------------------------------------------------------------

type wsVendor struct {
	addr             string
	sessions         atomic.Int64
	reject           atomic.Int64 // 非 0：握手返回该状态码
	failBeforeResult atomic.Bool  // 收到第 2 块音频时以 1011 关闭，且之前不出结果
	dropAfter        atomic.Int64 // >0：收到第 N 块音频后直接断开（已输出过中间结果）
}

func newWSVendor() *wsVendor {
	v := &wsVendor{}
	v.addr = listen(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := v.reject.Load(); code != 0 {
			http.Error(w, "busy", int(code))
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		v.sessions.Add(1)
		defer c.CloseNow()
		ctx := r.Context()
		if _, _, err := c.Read(ctx); err != nil { // start
			return
		}
		for n := 1; ; n++ {
			typ, msg, err := c.Read(ctx)
			if err != nil {
				return
			}
			if typ == websocket.MessageText { // end
				c.Write(ctx, websocket.MessageText, []byte(`{"text":"ws-final","final":true}`))
				c.Close(websocket.StatusNormalClosure, "done")
				return
			}
			_ = msg
			if v.failBeforeResult.Load() {
				if n == 2 {
					c.Close(websocket.StatusInternalError, "engine error")
					return
				}
				continue
			}
			if d := v.dropAfter.Load(); d > 0 && int64(n) >= d {
				return
			}
			c.Write(ctx, websocket.MessageText, []byte(fmt.Sprintf(`{"text":"ws-partial-%d","final":false}`, n)))
		}
	}))
	return v
}

type sseVendor struct {
	addr     string
	requests atomic.Int64
	bytes    atomic.Int64
	status   atomic.Int64
}

func newSSEVendor() *sseVendor {
	v := &sseVendor{}
	v.status.Store(200)
	v.addr = listen(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v.requests.Add(1)
		n, _ := io.Copy(io.Discard, r.Body) // 流式接收音频直到上传结束
		v.bytes.Add(n)
		if code := v.status.Load(); code != 200 {
			http.Error(w, `{"error":"unsupported language"}`, int(code))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		f := w.(http.Flusher)
		fmt.Fprintf(w, "data: {\"text\":\"sse-partial (%d bytes)\",\"final\":false}\n\n", n)
		f.Flush()
		fmt.Fprint(w, "data: {\"text\":\"sse-final\",\"final\":true}\n\n")
		f.Flush()
	}))
	return v
}

type httpVendor struct {
	addr     string
	requests atomic.Int64
	code     atomic.Int64
}

func newHTTPVendor() *httpVendor {
	v := &httpVendor{}
	v.addr = listen(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v.requests.Add(1)
		io.Copy(io.Discard, r.Body)
		json.NewEncoder(w).Encode(map[string]any{"code": v.code.Load(), "text": "http-final"})
	}))
	return v
}
