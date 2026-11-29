// config 演示从目录加载 TOML 服务配置（一个文件一个服务）并注册到 httpc / ws 客户端。
//
//	go run ./examples/config                 # 加载 examples/config/services
//	go run ./examples/config -dir ./conf     # 加载其它目录
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/ai-12345678/servclient/config"
	"github.com/ai-12345678/servclient/discovery"
	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/ws"
)

func main() {
	dir := flag.String("dir", "examples/config/services", "服务配置目录")
	flag.Parse()
	if os.Getenv("USER_SVC_HOST") == "" {
		os.Setenv("USER_SVC_HOST", "127.0.0.1") // user-svc.toml 中引用了 ${USER_SVC_HOST}
	}

	hc := httpc.New(httpc.Options{})
	defer hc.Close()
	wc := ws.New(hc.Governor(), ws.Options{})
	// 配置了 discovery 的服务（geo-svc.toml）由 Syncer 同步实例列表
	syncer := discovery.NewSyncer(hc.Governor(), discovery.SyncOptions{
		SnapshotDir: os.TempDir() + "/servclient-discovery", // 注册中心不可用时用上次的列表启动
		OnEvent:     func(e httpc.Event) { log.Println("discovery:", e.Service, e.Type, e.Detail) },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	svcs, err := config.LoadAndRegister(*dir, config.Targets{HTTP: hc, WS: wc, Syncer: syncer}, config.Options{
		ExpandEnv: true,
		// TOML 无法表达的能力用代码补充，例如给 user-svc 加一个降级回调
		Customize: func(s *config.Service) error {
			if s.Name == "user-svc" && s.HTTP != nil {
				s.HTTP.Degrade = &httpc.DegradeConfig{Fallback: func(ctx context.Context, req *httpc.Request, cause error) (*httpc.Response, error) {
					return &httpc.Response{StatusCode: 200, Body: []byte(`{"users":[]}`)}, nil
				}}
			}
			return nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	go syncer.Run(ctx)
	time.Sleep(200 * time.Millisecond) // 演示：等待首次服务发现结果

	gov := hc.Governor()
	for _, s := range svcs {
		var protos []string
		if s.HTTP != nil {
			protos = append(protos, "http")
		}
		if s.WS != nil {
			protos = append(protos, "ws")
		}
		st, _ := gov.Stats(s.Name)
		addrs := make([]string, len(st.Instances))
		for i, is := range st.Instances {
			addrs[i] = is.Addr
		}
		fs, _ := gov.Features(s.Name)
		var on []string
		for f, v := range fs {
			if v {
				on = append(on, string(f))
			}
		}
		fmt.Printf("%-14s %-8s 协议=%-8s 实例=%v\n               已启用：%s\n",
			s.Name, "("+s.File[strings.LastIndex(s.File, "/")+1:]+")", strings.Join(protos, "+"), addrs, strings.Join(sorted(on), ", "))
	}
}

func sorted(xs []string) []string {
	sort.Strings(xs)
	return xs
}
