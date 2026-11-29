// Package config 从 TOML 文件加载服务配置并注册到 httpc / ws 客户端。
//
// 约定：一个 .toml 文件对应一个服务；LoadDir 加载目录下全部 *.toml（不递归，按文件名排序）。
// 文件中的治理参数（实例、负载均衡、限流、熔断、保护、重试预算）注册到共享的 govern.Governor；
// [http] 段生成 httpc.ServiceConfig，[ws] 段生成 ws.Config。
//
// 无法用 TOML 表达的能力（Fallback、FailureIf、RetryIf、拦截器、BeforeDial、自定义 Limiter 等）
// 通过 Options.Customize 在注册前用代码补充。
//
//	svcs, err := config.LoadAndRegister("./conf/services", config.Targets{HTTP: hc, WS: wc}, config.Options{})
//
// 该包依赖 github.com/BurntSushi/toml；不使用配置文件时无需导入。
package config

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"

	"github.com/ai-12345678/servclient/discovery"
	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/ws"
)

// Service 一个 TOML 文件解析后的服务配置。
type Service struct {
	File string // 来源文件
	Name string

	// Core 治理配置（唯一来源：注册 HTTP 时也以它为准，覆盖 HTTP 中的同名治理字段）。
	Core govern.ServiceConfig
	// HTTP 非 nil 表示启用 HTTP（含 SSE / 流式）；只需修改其中的 HTTP 字段（超时、重试、降级……）。
	HTTP *httpc.ServiceConfig
	// WS 非 nil 表示启用 WebSocket。
	WS *ws.Config

	// HTTPFallbackService / WSFallbackService 来自 fallback_service，注册时解析为转发到目标服务的降级回调。
	HTTPFallbackService string
	WSFallbackService   string

	// Discovery 来自 discovery = "name://target"：注册后加入 Targets.Syncer 同步实例列表。
	Discovery       discovery.Discovery
	DiscoveryURL    string // 原始配置，如 "dns://asr.internal:443"
	DiscoveryTarget string // "://" 之后的部分
}

// Options 加载选项。
type Options struct {
	// ExpandEnv 为 true 时，在解析前把文件中的 ${VAR} 替换为环境变量值（未设置的变量报错），
	// 便于不同环境使用同一份配置（如 addr = "${ASR_HOST}:8080"）。
	ExpandEnv bool
	// Registry TOML 中按名字引用的实现（FailureIf、拦截器、BeforeDial、自定义限流……），为 nil 时使用 config.Default。
	Registry *Registry
	// Customize 在每个服务加载完成后调用，用代码补充 / 覆盖配置。返回错误则加载失败。
	Customize func(s *Service) error
}

// Targets 注册目标。Governor 未设置时取 HTTP.Governor() 或 WS.Governor()。
type Targets struct {
	Governor *govern.Governor
	HTTP     *httpc.Client
	WS       *ws.Client
	// Syncer 配置了 discovery 的服务注册后加入该 Syncer（需与客户端共用同一个 Governor，并由调用方 Run）。
	Syncer *discovery.Syncer
}

// LoadDir 加载目录下全部 *.toml（不递归，按文件名排序），一个文件一个服务；服务名不能重复。
func LoadDir(dir string, opts Options) ([]*Service, error) {
	matches, err := filepath.Glob(filepath.Join(dir, "*.toml"))
	if err != nil {
		return nil, err
	}
	sort.Strings(matches)
	out := make([]*Service, 0, len(matches))
	seen := map[string]string{}
	for _, f := range matches {
		s, err := LoadFile(f, opts)
		if err != nil {
			return nil, err
		}
		if prev, dup := seen[s.Name]; dup {
			return nil, fmt.Errorf("config: service %q defined in both %s and %s", s.Name, prev, f)
		}
		seen[s.Name] = f
		out = append(out, s)
	}
	return out, nil
}

// LoadFile 加载单个 TOML 文件。未知的配置项（如拼写错误）会报错。
func LoadFile(path string, opts Options) (*Service, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s, err := Parse(string(b), strings.TrimSuffix(filepath.Base(path), filepath.Ext(path)), opts)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	s.File = path
	if opts.Customize != nil {
		if err := opts.Customize(s); err != nil {
			return nil, fmt.Errorf("config %s: customize: %w", path, err)
		}
	}
	return s, nil
}

// Parse 解析 TOML 文本；defaultName 在文件未写 name 时作为服务名。不调用 Customize。
func Parse(text, defaultName string, opts Options) (*Service, error) {
	if opts.ExpandEnv {
		var err error
		if text, err = expandEnv(text); err != nil {
			return nil, err
		}
	}
	var spec fileSpec
	md, err := toml.Decode(text, &spec)
	if err != nil {
		return nil, err
	}
	if und := md.Undecoded(); len(und) > 0 {
		keys := make([]string, len(und))
		for i, k := range und {
			keys[i] = k.String()
		}
		return nil, fmt.Errorf("unknown keys: %s", strings.Join(keys, ", "))
	}
	reg := opts.Registry
	if reg == nil {
		reg = Default
	}
	return spec.build(defaultName, reg)
}

// Register 把服务注册到目标客户端。注册前先整体校验目标是否齐全，避免部分注册。
func Register(svcs []*Service, t Targets) error {
	gov := t.Governor
	if gov == nil && t.HTTP != nil {
		gov = t.HTTP.Governor()
	}
	if gov == nil && t.WS != nil {
		gov = t.WS.Governor()
	}
	if gov == nil {
		return errors.New("config: no target (set Targets.HTTP, Targets.WS or Targets.Governor)")
	}
	if err := checkFallbackRefs(svcs, t); err != nil {
		return err
	}
	for _, s := range svcs {
		if s.HTTP != nil && t.HTTP == nil {
			return fmt.Errorf("config %s: service %q enables http but Targets.HTTP is nil", s.File, s.Name)
		}
		if s.WS != nil && t.WS == nil {
			return fmt.Errorf("config %s: service %q enables ws but Targets.WS is nil", s.File, s.Name)
		}
		if t.HTTP != nil && t.HTTP.Governor() != gov || t.WS != nil && t.WS.Governor() != gov {
			return errors.New("config: Targets.HTTP / WS must share the same Governor")
		}
		if s.Discovery != nil {
			switch {
			case t.Syncer == nil:
				return fmt.Errorf("config %s: service %q sets discovery but Targets.Syncer is nil", s.File, s.Name)
			case t.Syncer.Governor() != gov:
				return errors.New("config: Targets.Syncer must use the same Governor as the clients")
			case t.Syncer.Has(s.Name):
				return fmt.Errorf("config %s: service %q is already added to the syncer", s.File, s.Name)
			}
		}
	}
	for _, s := range svcs {
		if s.HTTP != nil {
			h := *s.HTTP
			mergeCore(&h, s.Core)
			if target := s.HTTPFallbackService; target != "" {
				hc := t.HTTP
				d := httpc.DegradeConfig{}
				if h.Degrade != nil {
					d = *h.Degrade
				}
				d.Fallback = func(ctx context.Context, req *httpc.Request, cause error) (*httpc.Response, error) {
					r := *req
					return hc.Do(ctx, target, &r)
				}
				h.Degrade = &d
			}
			if err := t.HTTP.Register(h); err != nil {
				return fmt.Errorf("config %s: %w", s.File, err)
			}
		} else if _, err := gov.Register(s.Core); err != nil {
			return fmt.Errorf("config %s: %w", s.File, err)
		}
		if s.WS != nil {
			w := *s.WS
			if target := s.WSFallbackService; target != "" {
				wc := t.WS
				w.Fallback = func(ctx context.Context, req *ws.DialRequest, cause error) (*ws.Conn, error) {
					return wc.Dial(ctx, target, req)
				}
			}
			if err := t.WS.Register(w); err != nil {
				return fmt.Errorf("config %s: %w", s.File, err)
			}
		}
	}
	for _, s := range svcs {
		if s.Discovery != nil {
			if err := t.Syncer.Add(s.Name, s.Discovery, s.DiscoveryTarget); err != nil {
				return fmt.Errorf("config %s: %w", s.File, err)
			}
		}
	}
	return nil
}

// LoadAndRegister = LoadDir + Register。
func LoadAndRegister(dir string, t Targets, opts Options) ([]*Service, error) {
	svcs, err := LoadDir(dir, opts)
	if err != nil {
		return nil, err
	}
	return svcs, Register(svcs, t)
}

// checkFallbackRefs 校验 fallback_service：目标存在（本批加载或已注册）、协议匹配、没有循环。
func checkFallbackRefs(svcs []*Service, t Targets) error {
	httpNext, wsNext := map[string]string{}, map[string]string{}
	httpHas, wsHas := map[string]bool{}, map[string]bool{}
	for _, s := range svcs {
		if s.HTTP != nil {
			httpHas[s.Name] = true
		}
		if s.WS != nil {
			wsHas[s.Name] = true
		}
		if s.HTTPFallbackService != "" {
			httpNext[s.Name] = s.HTTPFallbackService
		}
		if s.WSFallbackService != "" {
			wsNext[s.Name] = s.WSFallbackService
		}
	}
	for _, s := range svcs {
		if target := s.HTTPFallbackService; target != "" && !httpHas[target] && !registeredHTTP(t.HTTP, target) {
			return fmt.Errorf("config %s: http fallback_service %q is not an HTTP service", s.File, target)
		}
		if target := s.WSFallbackService; target != "" && !wsHas[target] && !registeredWS(t.WS, target) {
			return fmt.Errorf("config %s: ws fallback_service %q is not a WebSocket service", s.File, target)
		}
	}
	for _, chain := range []map[string]string{httpNext, wsNext} {
		for start := range chain {
			seen := map[string]bool{start: true}
			for cur := chain[start]; cur != ""; cur = chain[cur] {
				if seen[cur] {
					return fmt.Errorf("config: fallback_service cycle involving %q", start)
				}
				seen[cur] = true
			}
		}
	}
	return nil
}

func registeredHTTP(c *httpc.Client, name string) bool {
	if c == nil {
		return false
	}
	_, err := c.Stats(name)
	return err == nil
}

func registeredWS(c *ws.Client, name string) bool {
	if c == nil {
		return false
	}
	_, err := c.Stats(name)
	return err == nil
}

// mergeCore 用 Core 覆盖 HTTP 配置中的治理字段（治理配置只有一个来源）。
func mergeCore(h *httpc.ServiceConfig, c govern.ServiceConfig) {
	h.Name, h.Scheme, h.Instances, h.Balancer = c.Name, c.Scheme, c.Instances, c.Balancer
	h.DynamicInstances, h.InstanceUpdate = c.DynamicInstances, c.InstanceUpdate
	h.RateLimit, h.InstanceBreaker, h.ServiceBreaker, h.Protection = c.RateLimit, c.InstanceBreaker, c.ServiceBreaker, c.Protection
	h.Retry.BudgetRatio, h.Retry.BudgetBurst = c.RetryBudget.Ratio, c.RetryBudget.Burst
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func expandEnv(text string) (string, error) {
	var missing []string
	out := envRef.ReplaceAllStringFunc(text, func(m string) string {
		name := envRef.FindStringSubmatch(m)[1]
		v, ok := os.LookupEnv(name)
		if !ok {
			missing = append(missing, name)
		}
		return v
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("environment variables not set: %s", strings.Join(missing, ", "))
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// TOML → 配置
// ---------------------------------------------------------------------------

func (f *fileSpec) build(defaultName string, reg *Registry) (*Service, error) {
	name := f.Name
	if name == "" {
		name = defaultName
	}
	if name == "" {
		return nil, errors.New("service name is required")
	}
	core := govern.ServiceConfig{Name: name, Scheme: f.Scheme, DynamicInstances: f.DynamicInstances || f.Discovery != ""}
	if len(f.Instances) == 0 && !core.DynamicInstances {
		return nil, errors.New("at least one [[instances]] is required (or set discovery / dynamic_instances = true)")
	}
	var disc discovery.Discovery
	var discTarget string
	if f.Discovery != "" {
		scheme, target, ok := strings.Cut(f.Discovery, "://")
		if !ok || scheme == "" || target == "" {
			return nil, fmt.Errorf("discovery %q: expected \"name://target\" (e.g. \"dns://host:443\")", f.Discovery)
		}
		d, err := lookup(reg, reg.discoveries, "discovery", scheme)
		if err != nil {
			return nil, err
		}
		disc, discTarget = d, target
	}
	if u := f.InstanceUpdate; u != nil {
		core.InstanceUpdate = govern.InstanceUpdateConfig{
			MaxShrinkRatio: u.MaxShrinkRatio, ShrinkConfirm: u.ShrinkConfirm.value(),
			MinInstances: u.MinInstances, AllowEmpty: u.AllowEmpty, Tombstone: u.Tombstone.value(), SkipWarmup: u.SkipWarmup,
		}
	}
	for i, in := range f.Instances {
		if in.Addr == "" {
			return nil, fmt.Errorf("instances[%d]: addr is required", i)
		}
		core.Instances = append(core.Instances, govern.InstanceConfig{Addr: in.Addr, Weight: in.Weight, Tags: in.Tags})
	}
	var err error
	if core.Balancer, err = f.Balancer.build(reg); err != nil {
		return nil, err
	}
	if core.RateLimit, err = f.RateLimit.build(reg); err != nil {
		return nil, err
	}
	if b := f.InstanceBreaker; b != nil {
		core.InstanceBreaker = govern.InstanceBreakerConfig{
			Disabled: b.Disabled, ConsecutiveFailures: b.ConsecutiveFailures,
			ShortWindow: b.ShortWindow, ShortErrRate: b.ShortErrRate, LongWindow: b.LongWindow, LongErrRate: b.LongErrRate,
			MinIsolation: b.MinIsolation.value(), MaxIsolation: b.MaxIsolation.value(),
		}
	}
	if b := f.ServiceBreaker; b != nil {
		core.ServiceBreaker = &govern.ServiceBreakerConfig{
			Window: b.Window.value(), Buckets: b.Buckets, MinRequests: b.MinRequests, ErrRate: b.ErrRate,
			SlowCallThreshold: b.SlowCallThreshold.value(), OpenDuration: b.OpenDuration.value(), HalfOpenRequests: b.HalfOpenRequests,
		}
	}
	if p := f.Protection; p != nil {
		core.Protection = govern.ProtectionConfig{
			MaxOffRatio: p.MaxOffRatio, PanicThreshold: p.PanicThreshold,
			Warmup: p.Warmup.value(), DefaultDisableTTL: p.DefaultDisableTTL.value(),
		}
	}
	if rb := f.RetryBudget; rb != nil {
		core.RetryBudget = govern.RetryBudgetConfig{Ratio: rb.Ratio, Burst: rb.Burst}
	}

	useHTTP, useWS, err := f.protocols()
	if err != nil {
		return nil, err
	}
	s := &Service{Name: name, Core: core, Discovery: disc, DiscoveryURL: f.Discovery, DiscoveryTarget: discTarget}
	if useHTTP {
		if s.HTTP, err = f.HTTP.build(name, reg); err != nil {
			return nil, fmt.Errorf("[http]: %w", err)
		}
		if f.HTTP != nil && f.HTTP.Degrade != nil {
			s.HTTPFallbackService = f.HTTP.Degrade.FallbackService
		}
	}
	if useWS {
		if s.WS, err = f.WS.build(name, reg); err != nil {
			return nil, fmt.Errorf("[ws]: %w", err)
		}
		if f.WS != nil {
			s.WSFallbackService = f.WS.FallbackService
		}
	}
	for _, target := range []string{s.HTTPFallbackService, s.WSFallbackService} {
		if target == name {
			return nil, fmt.Errorf("fallback_service cannot point to itself (%q)", name)
		}
	}
	return s, nil
}

func (f *fileSpec) protocols() (useHTTP, useWS bool, err error) {
	if len(f.Protocols) == 0 {
		return f.HTTP != nil || f.WS == nil, f.WS != nil, nil
	}
	for _, p := range f.Protocols {
		switch strings.ToLower(p) {
		case "http", "https", "sse":
			useHTTP = true
		case "ws", "wss", "websocket":
			useWS = true
		default:
			return false, false, fmt.Errorf("protocols: unknown %q (use http / ws)", p)
		}
	}
	return useHTTP, useWS, nil
}

func (b *balancerSpec) build(reg *Registry) (govern.Balancer, error) {
	if b == nil {
		return nil, nil
	}
	var bal govern.Balancer
	switch strings.ToLower(b.Type) {
	case "", "p2c":
		bal = govern.NewP2C()
	case "round_robin", "rr":
		bal = govern.NewRoundRobin()
	case "weighted_round_robin", "wrr":
		bal = govern.NewWeightedRoundRobin()
	case "weighted_random", "random":
		bal = govern.NewWeightedRandom()
	default:
		factory, err := lookup(reg, reg.balancers, "balancer", b.Type)
		if err != nil {
			return nil, fmt.Errorf("balancer.type: %w (built-in: p2c / round_robin / weighted_round_robin / weighted_random)", err)
		}
		bal = factory()
	}
	if b.PreferOtherTag != "" {
		bal = govern.PreferOtherTag(b.PreferOtherTag, bal)
	}
	return bal, nil
}

func (r *rateLimitSpec) build(reg *Registry) (govern.RateLimitConfig, error) {
	if r == nil {
		return govern.RateLimitConfig{}, nil
	}
	rl := govern.RateLimitConfig{QPS: r.QPS, Burst: r.Burst, MaxConcurrency: r.MaxConcurrency, InstanceMaxConcurrency: r.InstanceMaxConcurrency}
	if a := r.Adaptive; a != nil {
		rl.Adaptive = &govern.AdaptiveConfig{
			InitialLimit: a.InitialLimit, MinLimit: a.MinLimit, MaxLimit: a.MaxLimit, Alpha: a.Alpha,
			SampleWindow: a.SampleWindow.value(), MinSamples: a.MinSamples, RemeasureInterval: a.RemeasureInterval.value(),
		}
	}
	for i, k := range r.Keyed {
		if k.QPS <= 0 {
			return rl, fmt.Errorf("rate_limit.keyed[%d]: qps must be > 0", i)
		}
		keyFn, err := keyFunc(k.Key)
		if err != nil {
			return rl, fmt.Errorf("rate_limit.keyed[%d]: %w", i, err)
		}
		var opts []govern.KeyedLimiterOption
		if k.MaxKeys > 0 {
			opts = append(opts, govern.WithMaxKeys(k.MaxKeys))
		}
		for key, o := range k.Overrides {
			opts = append(opts, govern.WithKeyRate(key, o.QPS, o.Burst))
		}
		burst := k.Burst
		if burst <= 0 {
			burst = max(1, int(k.QPS/10))
		}
		rl.Custom = append(rl.Custom, govern.NewKeyedLimiter(k.QPS, burst, keyFn, opts...))
	}
	for _, name := range r.Limiters {
		factory, err := lookup(reg, reg.limiters, "limiter", name)
		if err != nil {
			return rl, fmt.Errorf("rate_limit.limiters: %w", err)
		}
		rl.Custom = append(rl.Custom, factory())
	}
	return rl, nil
}

func keyFunc(key string) (func(*govern.CallInfo) string, error) {
	switch {
	case key == "" || key == "limit_key":
		return nil, nil // 默认 CallInfo.LimitKey
	case key == "path":
		return func(c *govern.CallInfo) string { return c.Path }, nil
	case key == "method":
		return func(c *govern.CallInfo) string { return c.Method }, nil
	case strings.HasPrefix(key, "header:") && len(key) > len("header:"):
		name := http.CanonicalHeaderKey(strings.TrimPrefix(key, "header:"))
		return func(c *govern.CallInfo) string { return c.Header.Get(name) }, nil
	}
	return nil, fmt.Errorf("key: unknown %q (limit_key / path / method / header:<Name>)", key)
}

func (h *httpSpec) build(name string, reg *Registry) (*httpc.ServiceConfig, error) {
	cfg := &httpc.ServiceConfig{Name: name}
	if h == nil {
		return cfg, nil
	}
	cfg.Timeout = httpc.TimeoutConfig{Total: h.Timeout.value(), Attempt: h.AttemptTimeout.value()}
	cfg.MaxResponseBytes = h.MaxResponseBytes
	if len(h.Header) > 0 {
		cfg.DefaultHeader = http.Header{}
		for k, v := range h.Header {
			cfg.DefaultHeader.Set(k, v)
		}
	}
	switch strings.ToLower(h.Codec) {
	case "", "json":
	case "xml":
		cfg.Codec = httpc.XMLCodec
	case "form":
		cfg.Codec = httpc.FormCodec
	case "raw":
		cfg.Codec = httpc.RawCodec
	default:
		c, err := lookup(reg, reg.codecs, "codec", h.Codec)
		if err != nil {
			return nil, fmt.Errorf("codec: %w (built-in: json / xml / form / raw)", err)
		}
		cfg.Codec = c
	}
	var named httpc.FailureFunc
	if h.FailureIf != "" {
		fn, err := lookup(reg, reg.failureIfs, "failure_if", h.FailureIf)
		if err != nil {
			return nil, err
		}
		named = fn
	}
	failRules, err := compileRules(h.FailureRules, "failure_rules")
	if err != nil {
		return nil, err
	}
	cfg.FailureIf = failureFunc(failRules, named)
	for _, n := range h.Interceptors {
		ic, err := lookup(reg, reg.interceptors, "interceptor", n)
		if err != nil {
			return nil, fmt.Errorf("interceptors: %w", err)
		}
		cfg.Interceptors = append(cfg.Interceptors, ic)
	}
	for _, n := range h.AttemptInterceptors {
		ic, err := lookup(reg, reg.interceptors, "interceptor", n)
		if err != nil {
			return nil, fmt.Errorf("attempt_interceptors: %w", err)
		}
		cfg.AttemptInterceptors = append(cfg.AttemptInterceptors, ic)
	}
	if h.FailureStatusMin > 0 || len(h.FailureStatusCodes) > 0 {
		minCode := h.FailureStatusMin
		if minCode <= 0 {
			minCode = 500
		}
		extra := map[int]bool{}
		for _, c := range h.FailureStatusCodes {
			extra[c] = true
		}
		cfg.IsFailureStatus = func(code int) bool { return code >= minCode || extra[code] }
	}
	if r := h.Retry; r != nil {
		cfg.Retry = httpc.RetryConfig{
			MaxAttempts: r.MaxAttempts, RetryNonIdempotent: r.RetryNonIdempotent,
			Backoff: r.Backoff.value(), MaxBackoff: r.MaxBackoff.value(), BackupDelay: r.BackupDelay.value(),
		}
		if r.RetryOnStatus != nil {
			cfg.Retry.RetryOnStatus = append([]int{}, *r.RetryOnStatus...)
		}
		if r.RespectRetryAfter != nil && r.BackoffFunc != "" {
			return nil, fmt.Errorf("retry: respect_retry_after and backoff_func are mutually exclusive")
		}
		if r.RespectRetryAfter != nil {
			cfg.Retry.BackoffFunc = httpc.RespectRetryAfter(r.RespectRetryAfter.value())
		}
		if r.BackoffFunc != "" {
			fn, err := lookup(reg, reg.backoffs, "backoff_func", r.BackoffFunc)
			if err != nil {
				return nil, fmt.Errorf("retry: %w", err)
			}
			cfg.Retry.BackoffFunc = fn
		}
		var namedRetry httpc.RetryFunc
		if r.RetryIf != "" {
			fn, err := lookup(reg, reg.retryIfs, "retry_if", r.RetryIf)
			if err != nil {
				return nil, fmt.Errorf("retry: %w", err)
			}
			namedRetry = fn
		}
		retryRules, err := compileRules(r.Rules, "retry.rules")
		if err != nil {
			return nil, err
		}
		cfg.Retry.RetryIf = retryFunc(retryRules, namedRetry)
	}
	if d := h.Degrade; d != nil {
		dc := &httpc.DegradeConfig{StaleCacheTTL: d.StaleCacheTTL.value(), StaleCacheSize: d.StaleCacheSize}
		for _, t := range d.Triggers {
			tr, err := trigger(t)
			if err != nil {
				return nil, err
			}
			dc.Triggers |= tr
		}
		if st := d.Static; st != nil {
			resp := &httpc.Response{StatusCode: st.Status, Body: []byte(st.Body), Header: http.Header{}}
			if resp.StatusCode == 0 {
				resp.StatusCode = http.StatusOK
			}
			for k, v := range st.Header {
				resp.Header.Set(k, v)
			}
			dc.Static = resp
		}
		if d.Fallback != "" && d.FallbackService != "" {
			return nil, fmt.Errorf("degrade: fallback and fallback_service are mutually exclusive")
		}
		if d.Fallback != "" {
			fn, err := lookup(reg, reg.fallbacks, "fallback", d.Fallback)
			if err != nil {
				return nil, fmt.Errorf("degrade: %w", err)
			}
			dc.Fallback = fn
		}
		var namedDegrade httpc.DegradeFunc
		if d.DegradeIf != "" {
			fn, err := lookup(reg, reg.degradeIfs, "degrade_if", d.DegradeIf)
			if err != nil {
				return nil, fmt.Errorf("degrade: %w", err)
			}
			namedDegrade = fn
		}
		dc.DegradeIf = degradeFunc(d.SkipPaths, d.OnlyPaths, namedDegrade)
		cfg.Degrade = dc
	}
	return cfg, nil
}

func trigger(name string) (httpc.DegradeTrigger, error) {
	switch strings.ToLower(name) {
	case "default":
		return httpc.TriggerDefault, nil
	case "all":
		return httpc.TriggerAll, nil
	case "rate_limited":
		return httpc.TriggerRateLimited, nil
	case "breaker_open":
		return httpc.TriggerBreakerOpen, nil
	case "no_instance":
		return httpc.TriggerNoInstance, nil
	case "timeout":
		return httpc.TriggerTimeout, nil
	case "error":
		return httpc.TriggerError, nil
	case "failure_status":
		return httpc.TriggerFailureStatus, nil
	}
	return 0, fmt.Errorf("degrade.triggers: unknown %q (default / all / rate_limited / breaker_open / no_instance / timeout / error / failure_status)", name)
}

func (w *wsSpec) build(name string, reg *Registry) (*ws.Config, error) {
	cfg := &ws.Config{Service: name}
	if w == nil {
		return cfg, nil
	}
	if len(w.BeforeDial) > 0 {
		hooks := make([]BeforeDialFunc, 0, len(w.BeforeDial))
		for _, n := range w.BeforeDial {
			fn, err := lookup(reg, reg.beforeDials, "before_dial", n)
			if err != nil {
				return nil, err
			}
			hooks = append(hooks, fn)
		}
		cfg.BeforeDial = func(ctx context.Context, at ws.DialAttempt, h http.Header) error {
			for _, fn := range hooks {
				if err := fn(ctx, at, h); err != nil {
					return err
				}
			}
			return nil
		}
	}
	if w.Fallback != "" && w.FallbackService != "" {
		return nil, fmt.Errorf("fallback and fallback_service are mutually exclusive")
	}
	if w.Fallback != "" {
		fn, err := lookup(reg, reg.wsFallbacks, "ws fallback", w.Fallback)
		if err != nil {
			return nil, err
		}
		cfg.Fallback = fn
	}
	cfg.Scheme, cfg.Path, cfg.Subprotocols = w.Scheme, w.Path, w.Subprotocols
	if len(w.Header) > 0 {
		cfg.Header = http.Header{}
		for k, v := range w.Header {
			cfg.Header.Set(k, v)
		}
	}
	if len(w.FailureCloseCodes) > 0 {
		codes := map[ws.StatusCode]bool{}
		for _, c := range w.FailureCloseCodes {
			codes[ws.StatusCode(c)] = true
		}
		cfg.IsFailureClose = func(code ws.StatusCode) bool { return codes[code] }
	}
	if d := w.Dial; d != nil {
		cfg.Dial = ws.DialConfig{
			HandshakeTimeout: d.HandshakeTimeout.value(), MaxAttempts: d.MaxAttempts,
			Backoff: d.Backoff.value(), MaxBackoff: d.MaxBackoff.value(),
		}
		if d.RetryOnStatus != nil {
			cfg.Dial.RetryOnStatus = append([]int{}, *d.RetryOnStatus...)
		}
	}
	if r := w.Read; r != nil {
		cfg.Read = ws.ReadConfig{IdleTimeout: r.IdleTimeout.value(), FirstMessageTimeout: r.FirstMessageTimeout.value(), MaxMessageSize: r.MaxMessageSize}
	}
	if wr := w.Write; wr != nil {
		cfg.Write = ws.WriteConfig{Timeout: wr.Timeout.value()}
	}
	if k := w.KeepAlive; k != nil {
		cfg.KeepAlive = ws.KeepAliveConfig{Interval: k.Interval.value(), Timeout: k.Timeout.value()}
	}
	if s := w.Session; s != nil {
		cfg.Session = ws.SessionConfig{MaxDuration: s.MaxDuration.value(), CloseTimeout: s.CloseTimeout.value(), MaxReconnects: s.MaxReconnects}
	}
	return cfg, nil
}
