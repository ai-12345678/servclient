package config

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ai-12345678/servclient/discovery"
	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/ws"
)

// Registry 命名注册表：在代码里按名字注册 TOML 无法直接表达的实现（函数、接口），
// 在 TOML 里按名字引用。未找到的名字在加载时报错并列出可用名字。
//
//	reg := config.NewRegistry().
//	    FailureIf("biz-status", bizFailure).
//	    Interceptor("auth", authInterceptor).
//	    BeforeDial("sign", signHandshake)
//	config.LoadAndRegister(dir, targets, config.Options{Registry: reg})
//
// Options.Registry 为 nil 时使用 config.Default。注册方法并发安全，可链式调用；同名重复注册会覆盖。
type Registry struct {
	mu           sync.RWMutex
	fallbacks    map[string]httpc.FallbackFunc
	failureIfs   map[string]httpc.FailureFunc
	retryIfs     map[string]httpc.RetryFunc
	degradeIfs   map[string]httpc.DegradeFunc
	interceptors map[string]httpc.Interceptor
	backoffs     map[string]func(int, *httpc.Response, error) time.Duration
	codecs       map[string]httpc.Codec
	limiters     map[string]func() govern.Limiter
	balancers    map[string]func() govern.Balancer
	beforeDials  map[string]BeforeDialFunc
	wsFallbacks  map[string]ws.FallbackFunc
	discoveries  map[string]discovery.Discovery
}

// BeforeDialFunc ws 握手前回调（与 ws.Config.BeforeDial 相同）。
type BeforeDialFunc = func(ctx context.Context, attempt ws.DialAttempt, header http.Header) error

// Default 默认注册表（Options.Registry 为 nil 时使用）。
var Default = NewRegistry()

// NewRegistry 创建空的注册表。
func NewRegistry() *Registry {
	return &Registry{
		fallbacks: map[string]httpc.FallbackFunc{}, failureIfs: map[string]httpc.FailureFunc{},
		retryIfs: map[string]httpc.RetryFunc{}, degradeIfs: map[string]httpc.DegradeFunc{},
		interceptors: map[string]httpc.Interceptor{}, backoffs: map[string]func(int, *httpc.Response, error) time.Duration{},
		codecs: map[string]httpc.Codec{}, limiters: map[string]func() govern.Limiter{}, balancers: map[string]func() govern.Balancer{},
		beforeDials: map[string]BeforeDialFunc{}, wsFallbacks: map[string]ws.FallbackFunc{},
		discoveries: map[string]discovery.Discovery{
			"dns":  discovery.DNS(30 * time.Second),
			"file": discovery.File(5 * time.Second),
		},
	}
}

func put[T any](r *Registry, m map[string]T, name string, v T) *Registry {
	r.mu.Lock()
	m[name] = v
	r.mu.Unlock()
	return r
}

// Fallback HTTP 降级回调，TOML：[http.degrade] fallback = "name"。
func (r *Registry) Fallback(name string, fn httpc.FallbackFunc) *Registry {
	return put(r, r.fallbacks, name, fn)
}

// FailureIf HTTP 失败判定，TOML：[http] failure_if = "name"。
func (r *Registry) FailureIf(name string, fn httpc.FailureFunc) *Registry {
	return put(r, r.failureIfs, name, fn)
}

// RetryIf HTTP 重试判定，TOML：[http.retry] retry_if = "name"。
func (r *Registry) RetryIf(name string, fn httpc.RetryFunc) *Registry {
	return put(r, r.retryIfs, name, fn)
}

// DegradeIf HTTP 降级判定，TOML：[http.degrade] degrade_if = "name"。
func (r *Registry) DegradeIf(name string, fn httpc.DegradeFunc) *Registry {
	return put(r, r.degradeIfs, name, fn)
}

// Interceptor HTTP 拦截器，TOML：[http] interceptors = ["a", "b"] / attempt_interceptors = [...]。
func (r *Registry) Interceptor(name string, ic httpc.Interceptor) *Registry {
	return put(r, r.interceptors, name, ic)
}

// Backoff HTTP 重试退避，TOML：[http.retry] backoff_func = "name"。
func (r *Registry) Backoff(name string, fn func(attempt int, resp *httpc.Response, err error) time.Duration) *Registry {
	return put(r, r.backoffs, name, fn)
}

// Codec 自定义编解码（如 protobuf），TOML：[http] codec = "name"。
func (r *Registry) Codec(name string, c httpc.Codec) *Registry { return put(r, r.codecs, name, c) }

// Limiter 自定义限流规则（工厂：每个引用它的服务调用一次；返回同一实例即可多服务共享额度），
// TOML：[rate_limit] limiters = ["name"]。
func (r *Registry) Limiter(name string, factory func() govern.Limiter) *Registry {
	return put(r, r.limiters, name, factory)
}

// Balancer 自定义负载均衡（工厂：每个服务一个实例），TOML：[balancer] type = "name"。
func (r *Registry) Balancer(name string, factory func() govern.Balancer) *Registry {
	return put(r, r.balancers, name, factory)
}

// BeforeDial ws 握手前回调（签名、鉴权），TOML：[ws] before_dial = ["name", ...]（按顺序执行）。
func (r *Registry) BeforeDial(name string, fn BeforeDialFunc) *Registry {
	return put(r, r.beforeDials, name, fn)
}

// WSFallback ws 降级回调，TOML：[ws] fallback = "name"。
func (r *Registry) WSFallback(name string, fn ws.FallbackFunc) *Registry {
	return put(r, r.wsFallbacks, name, fn)
}

// Discovery 服务发现适配器，TOML：discovery = "name://target"。
// 内置 dns（30s 解析一次）与 file（5s 检查一次）；同名注册会覆盖（如需要不同的轮询间隔）。
func (r *Registry) Discovery(name string, d discovery.Discovery) *Registry {
	return put(r, r.discoveries, name, d)
}

// lookup 按名字查找；找不到时列出该类可用名字。
func lookup[T any](r *Registry, m map[string]T, kind, name string) (T, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := m[name]
	if ok {
		return v, nil
	}
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	sort.Strings(names)
	avail := "none registered"
	if len(names) > 0 {
		avail = "available: " + strings.Join(names, ", ")
	}
	var zero T
	return zero, fmt.Errorf("%s %q is not registered in config.Registry (%s)", kind, name, avail)
}
