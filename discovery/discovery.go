// Package discovery 把外部注册中心 / 服务发现的实例列表同步到 govern.Governor。
//
// 分工：
//
//   - Discovery（适配器）只负责「拿到某个 target 的完整实例列表」，每次变化推送一次全量列表；
//     内置 DNS、File，以及把任意「查询函数」包装成轮询式 Discovery 的 Poll。接入 Nacos / Consul / etcd /
//     公司内部注册中心时实现 Discovery（或写一个查询函数交给 Poll）即可。
//
//   - Syncer 负责防抖、调用 Governor.SetInstances（增量合并、骤降保护、慢启动都在 govern 中）、
//     Watch 失败重试、本地快照（注册中心不可用时用上次的列表启动）、事件与状态。
//
//     syncer := discovery.NewSyncer(gov, discovery.SyncOptions{SnapshotDir: "/var/lib/app/discovery"})
//     syncer.Add("asr-vendor-a", discovery.DNS(30*time.Second), "asr-a.internal:443")
//     go syncer.Run(ctx)
//
// 该包只依赖标准库与 govern。
package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"sort"
	"time"

	"github.com/ai-12345678/servclient/govern"
)

// Discovery 服务发现适配器。
type Discovery interface {
	// Watch 开始监听 target：首次及每次实例列表变化时，向通道推送一份「完整」的实例列表。
	// ctx 取消时实现方应关闭通道；通道被关闭（ctx 未取消）视为监听中断，Syncer 会按 RetryInterval 重新 Watch。
	// 实现方在暂时取不到数据时应保持静默（不要推送空列表来表示「出错」）。
	Watch(ctx context.Context, target string) (<-chan []govern.InstanceConfig, error)
}

// QueryFunc 查询一次 target 的完整实例列表。
type QueryFunc func(ctx context.Context, target string) ([]govern.InstanceConfig, error)

// Poll 把查询函数包装成轮询式 Discovery：立即查询一次，之后每 interval 查询一次（默认 10s），
// 只有列表变化（顺序无关）时才推送；查询出错时保持上次结果、不推送（错误交给 OnError，可为 nil）。
// 适合只提供「查询」接口的注册中心。
func Poll(interval time.Duration, fn QueryFunc, onError func(target string, err error)) Discovery {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return &poller{interval: interval, fn: fn, onError: onError}
}

type poller struct {
	interval time.Duration
	fn       QueryFunc
	onError  func(string, error)
}

func (p *poller) Watch(ctx context.Context, target string) (<-chan []govern.InstanceConfig, error) {
	ch := make(chan []govern.InstanceConfig, 1)
	go func() {
		defer close(ch)
		var last []govern.InstanceConfig
		first := true
		t := time.NewTicker(p.interval)
		defer t.Stop()
		for {
			list, err := p.fn(ctx, target)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				if p.onError != nil {
					p.onError(target, err)
				}
			} else if list = Sorted(list); first || !Equal(list, last) {
				first, last = false, list
				select {
				case ch <- list:
				case <-ctx.Done():
					return
				}
			}
			select {
			case <-t.C:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch, nil
}

// DNS 基于 DNS A / AAAA 记录的服务发现：target 为 "host:port"，每 interval（默认 30s）解析一次，
// 每个 IP 生成一个实例（权重默认）。解析失败时保持上次结果。
func DNS(interval time.Duration) Discovery {
	return DNSWith(net.DefaultResolver, interval)
}

// DNSWith 同 DNS，可指定解析器（如自定义 DNS 服务器）。
func DNSWith(r *net.Resolver, interval time.Duration) Discovery {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	return Poll(interval, func(ctx context.Context, target string) ([]govern.InstanceConfig, error) {
		host, port, err := net.SplitHostPort(target)
		if err != nil {
			return nil, fmt.Errorf("discovery dns: target must be host:port: %w", err)
		}
		ips, err := r.LookupHost(ctx, host)
		if err != nil {
			return nil, err
		}
		out := make([]govern.InstanceConfig, 0, len(ips))
		for _, ip := range ips {
			out = append(out, govern.InstanceConfig{Addr: net.JoinHostPort(ip, port)})
		}
		return out, nil
	}, nil)
}

// File 基于本地 JSON 文件的服务发现：target 为文件路径，每 interval（默认 5s）检查一次，内容变化时推送。
// 适合由 sidecar / 配置下发 / 运维脚本写文件的场景（写入请用「临时文件 + rename」保证原子性）。
// 文件格式见 ParseInstances：
//
//	["10.0.0.1:8080", {"addr": "10.0.0.2:8080", "weight": 50, "tags": {"idc": "gz"}}]
//
// 文件不存在或格式错误时保持上次结果。
func File(interval time.Duration) Discovery {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	return Poll(interval, func(_ context.Context, path string) ([]govern.InstanceConfig, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		return ParseInstances(b)
	}, nil)
}

// Static 固定列表（测试或过渡用）：Watch 时推送一次。
func Static(list ...govern.InstanceConfig) Discovery {
	return staticD(list)
}

type staticD []govern.InstanceConfig

func (s staticD) Watch(ctx context.Context, _ string) (<-chan []govern.InstanceConfig, error) {
	ch := make(chan []govern.InstanceConfig, 1)
	ch <- Sorted(s)
	go func() { <-ctx.Done(); close(ch) }()
	return ch, nil
}

// InstanceJSON 实例的 JSON 表示（文件发现与快照使用）。
type InstanceJSON struct {
	Addr   string            `json:"addr"`
	Weight int               `json:"weight,omitempty"`
	Tags   map[string]string `json:"tags,omitempty"`
}

// ParseInstances 解析 JSON 实例列表：数组元素可以是 "host:port" 字符串或 {"addr","weight","tags"} 对象；
// 也接受 {"instances": [...]} 形式。
func ParseInstances(b []byte) ([]govern.InstanceConfig, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		var wrapped struct {
			Instances []json.RawMessage `json:"instances"`
		}
		if err2 := json.Unmarshal(b, &wrapped); err2 != nil || wrapped.Instances == nil {
			return nil, fmt.Errorf("discovery: invalid instance list: %w", err)
		}
		raw = wrapped.Instances
	}
	out := make([]govern.InstanceConfig, 0, len(raw))
	for i, r := range raw {
		var s string
		if json.Unmarshal(r, &s) == nil {
			out = append(out, govern.InstanceConfig{Addr: s})
			continue
		}
		var o InstanceJSON
		if err := json.Unmarshal(r, &o); err != nil {
			return nil, fmt.Errorf("discovery: instance[%d]: %w", i, err)
		}
		if o.Addr == "" {
			return nil, fmt.Errorf("discovery: instance[%d]: addr is required", i)
		}
		out = append(out, govern.InstanceConfig{Addr: o.Addr, Weight: o.Weight, Tags: o.Tags})
	}
	return out, nil
}

func toJSON(list []govern.InstanceConfig) []InstanceJSON {
	out := make([]InstanceJSON, len(list))
	for i, c := range list {
		out[i] = InstanceJSON{Addr: c.Addr, Weight: c.Weight, Tags: c.Tags}
	}
	return out
}

// Sorted 返回按 Addr 排序的副本。
func Sorted(list []govern.InstanceConfig) []govern.InstanceConfig {
	out := append([]govern.InstanceConfig(nil), list...)
	sort.Slice(out, func(i, j int) bool { return out[i].Addr < out[j].Addr })
	return out
}

// Equal 判断两个（已排序的）列表是否相同（地址、权重、标签）。
func Equal(a, b []govern.InstanceConfig) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Addr != b[i].Addr || a[i].Weight != b[i].Weight || !reflect.DeepEqual(nonNil(a[i].Tags), nonNil(b[i].Tags)) {
			return false
		}
	}
	return true
}

func nonNil(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

// ErrDuplicate 同一服务重复 Add。
var ErrDuplicate = errors.New("discovery: service already added")
