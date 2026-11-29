// Package httpc 是带服务治理能力的 HTTP 客户端（含 SSE / 流式响应、流式上传、编解码、接口式调用）。
//
// 治理能力（负载均衡、限流、熔断、人工摘除、运行时开关、重试预算、Admin、统计）来自共享的
// govern.Governor：每个请求先通过 Lease 获得服务级许可，再在 Lease 上选实例、上报结果。
// 同一个 Governor 可以同时被 ws 等其它协议客户端使用。
package httpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ai-12345678/servclient/govern"
)

// Options 客户端级配置（连接池等，所有服务共享）。
type Options struct {
	// Governor 共享的治理核心（与 ws 等协议客户端共用）。为 nil 时内部创建一个（使用 OnEvent）。
	Governor *govern.Governor
	// OnEvent 治理事件回调，仅在内部创建 Governor 时使用。同步调用，必须快速返回。
	OnEvent func(Event)

	DialTimeout         time.Duration     // 建连超时，默认 1s
	MaxIdleConnsPerHost int               // 每个实例最大空闲连接，默认 64
	IdleConnTimeout     time.Duration     // 空闲连接超时，默认 90s
	Transport           http.RoundTripper // 自定义 Transport（代理、TLS 等），设置后忽略上面三项
	// Interceptors 对所有服务生效的调用级拦截器，在 ServiceConfig.Interceptors 外层执行。
	Interceptors []Interceptor
}

// Client 带服务治理能力的 HTTP 客户端，并发安全。一个进程创建一个并全局共享。
type Client struct {
	opts       Options
	gov        *govern.Governor
	httpClient *http.Client
	ownTrans   *http.Transport

	mu       sync.RWMutex
	services map[string]*service
}

// New 创建客户端。
func New(opts Options) *Client {
	c := &Client{opts: opts, services: make(map[string]*service)}
	c.gov = opts.Governor
	if c.gov == nil {
		c.gov = govern.New(govern.Options{OnEvent: opts.OnEvent})
	}
	rt := opts.Transport
	if rt == nil {
		if opts.DialTimeout <= 0 {
			opts.DialTimeout = time.Second
		}
		if opts.MaxIdleConnsPerHost <= 0 {
			opts.MaxIdleConnsPerHost = 64
		}
		if opts.IdleConnTimeout <= 0 {
			opts.IdleConnTimeout = 90 * time.Second
		}
		t := &http.Transport{
			DialContext:         (&net.Dialer{Timeout: opts.DialTimeout, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConnsPerHost: opts.MaxIdleConnsPerHost,
			IdleConnTimeout:     opts.IdleConnTimeout,
			ForceAttemptHTTP2:   true,
		}
		c.ownTrans = t
		rt = t
	}
	c.httpClient = &http.Client{Transport: rt}
	return c
}

// Governor 返回共享的治理核心（用于 ws.New、Admin、直接的人工操作等）。
func (c *Client) Governor() *govern.Governor { return c.gov }

// Close 关闭空闲连接。
func (c *Client) Close() {
	if c.ownTrans != nil {
		c.ownTrans.CloseIdleConnections()
	}
}

// Register 注册一个 HTTP 服务：治理部分注册到 Governor（若尚未注册），HTTP 部分由本客户端使用。
// 若服务已在 Governor 中注册且 cfg.Instances 非空，返回 ErrServiceExists。
func (c *Client) Register(cfg ServiceConfig) error {
	cfg, err := cfg.normalize()
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.services[cfg.Name]; ok {
		return fmt.Errorf("%w: %s", ErrServiceExists, cfg.Name)
	}
	gs, err := c.gov.Service(cfg.Name)
	switch {
	case err == nil && len(cfg.Instances) > 0:
		return fmt.Errorf("%w: %s is already registered in the governor; leave Instances empty to attach HTTP config", ErrServiceExists, cfg.Name)
	case err != nil:
		if gs, err = c.gov.Register(cfg.core()); err != nil {
			return err
		}
	}
	c.services[cfg.Name] = newService(c, cfg, gs)
	return nil
}

// Unregister 注销 HTTP 服务，并从 Governor 中注销（会影响共用该服务的其它协议客户端）。
func (c *Client) Unregister(name string) {
	c.mu.Lock()
	delete(c.services, name)
	c.mu.Unlock()
	c.gov.Unregister(name)
}

func (c *Client) service(name string) (*service, error) {
	c.mu.RLock()
	s := c.services[name]
	c.mu.RUnlock()
	if s == nil {
		return nil, fmt.Errorf("%w: %s", ErrServiceNotFound, name)
	}
	return s, nil
}

// Do 发起一次带治理的调用。
//
// 返回值约定：
//   - 下游返回任意 HTTP 响应（包括 5xx）时返回 (resp, nil)，5xx 仍会计入熔断统计；
//   - 被限流、熔断、无可用实例、超时、连接失败等返回 (nil, err)，可用 errors.Is 判断；
//   - 触发降级且兜底成功时返回降级响应，resp.Degraded == true。
func (c *Client) Do(ctx context.Context, service string, req *Request) (*Response, error) {
	s, err := c.service(service)
	if err != nil {
		return nil, err
	}
	return s.call(ctx, req)
}

// Get 便捷方法。
func (c *Client) Get(ctx context.Context, service, path string) (*Response, error) {
	return c.Do(ctx, service, &Request{Method: http.MethodGet, Path: path})
}

// Post 便捷方法。
func (c *Client) Post(ctx context.Context, service, path, contentType string, body []byte) (*Response, error) {
	return c.Do(ctx, service, &Request{
		Method: http.MethodPost, Path: path, Body: body,
		Header: http.Header{"Content-Type": {contentType}},
	})
}

// ---------------------------------------------------------------------------
// 治理操作：委托给 Governor（便于只使用 HTTP 的调用方）
// ---------------------------------------------------------------------------

// DisableInstance 人工摘除单个实例。
func (c *Client) DisableInstance(service, addr string, opt DisableOptions) error {
	return c.gov.DisableInstance(service, addr, opt)
}

// DisableByTag 按标签批量摘除，返回命中的实例数。
func (c *Client) DisableByTag(service, key, value string, opt DisableOptions) (int, error) {
	return c.gov.DisableByTag(service, key, value, opt)
}

// EnableInstance 恢复被人工摘除的实例（恢复后进入慢启动）。
func (c *Client) EnableInstance(service, addr string) error {
	return c.gov.EnableInstance(service, addr)
}

// EnableByTag 按标签批量恢复，返回命中的实例数。
func (c *Client) EnableByTag(service, key, value string) (int, error) {
	return c.gov.EnableByTag(service, key, value)
}

// SetInstanceWeight 调整实例权重；权重为 0 等价于摘除（不受 MaxOffRatio 保护）。
func (c *Client) SetInstanceWeight(service, addr string, weight int) error {
	return c.gov.SetInstanceWeight(service, addr, weight)
}

// SetInstances 用新的全量实例列表更新服务（外部注入 / 注册中心推送），见 govern.Governor.SetInstances。
func (c *Client) SetInstances(service string, instances []InstanceConfig) (UpdateResult, error) {
	return c.gov.SetInstances(service, instances)
}

// SetDegrade 手动降级开关。打开后请求不再发往下游，直接走降级兜底。
func (c *Client) SetDegrade(service string, on bool) error { return c.gov.SetDegrade(service, on) }

// SetFeature 运行时打开 / 关闭某项治理能力（含 httpc 的 stale_cache）。
func (c *Client) SetFeature(service string, f Feature, on bool) error {
	return c.gov.SetFeature(service, f, on)
}

// Features 返回服务各能力当前的开关状态。
func (c *Client) Features(service string) (map[Feature]bool, error) { return c.gov.Features(service) }

// AdminHandler 返回 Governor 的运维管理接口（见 govern.Governor.AdminHandler）。
func (c *Client) AdminHandler() http.Handler { return c.gov.AdminHandler() }

// ---------------------------------------------------------------------------
// service：单个下游服务的 HTTP 调用链路
// ---------------------------------------------------------------------------

type httpCounters struct {
	degraded, retries, backups atomic.Int64
}

type service struct {
	client   *Client
	cfg      ServiceConfig
	gs       *govern.Service
	degrader *degrader
	retryOn  map[int]bool
	counters httpCounters
	call     Invoker // 调用级拦截器 + do
}

func newService(c *Client, cfg ServiceConfig, gs *govern.Service) *service {
	s := &service{
		client:   c,
		cfg:      cfg,
		gs:       gs,
		degrader: newDegrader(cfg.Degrade),
		retryOn:  make(map[int]bool, len(cfg.Retry.RetryOnStatus)),
	}
	for _, code := range cfg.Retry.RetryOnStatus {
		s.retryOn[code] = true
	}
	// 扩展能力与扩展统计：纳入 Governor 的开关、查询与 Admin
	gs.RegisterFeature(FeatureStaleCache, govern.FeatureHandler{
		Get:        s.degrader.cacheOn.Load,
		Set:        func(on bool) { s.degrader.setCache(on) },
		Configured: func() bool { return s.degrader.cache != nil },
	})
	gs.RegisterStats("http", func() any { return s.httpStats() })

	ics := append(append([]Interceptor(nil), c.opts.Interceptors...), cfg.Interceptors...)
	s.call = chainInterceptors(ics, func(ctx context.Context, req *Request) (*Response, error) {
		if req == nil {
			return nil, errors.New("httpc: nil request")
		}
		return s.do(ctx, req)
	})
	return s
}

func (s *service) callInfo(req *Request) *govern.CallInfo {
	return &govern.CallInfo{
		Service: s.cfg.Name, Protocol: "http", Method: req.method(), Path: req.Path,
		Header: req.Header, LimitKey: req.LimitKey, HashKey: req.HashKey,
	}
}

func (s *service) do(ctx context.Context, req *Request) (*Response, error) {
	// ② 手动降级 ③ 服务级限流（QPS → 自定义 → 并发）④ 服务熔断
	lease, err := s.gs.Acquire(ctx, govern.LeaseOptions{Call: s.callInfo(req)})
	if err != nil {
		if errors.Is(err, ErrManualDegrade) {
			if r, e, ok := s.tryDegrade(ctx, req, nil, err, true); ok {
				return r, e
			}
			return nil, err
		}
		return s.failWith(ctx, req, err)
	}

	// ⑤~⑧ 重试 / backup / 选实例 / 发送
	to := s.timeouts(req)
	var callCtx context.Context
	var cancel context.CancelFunc
	if to.total > 0 {
		callCtx, cancel = context.WithTimeout(ctx, to.total)
	} else {
		callCtx, cancel = context.WithCancel(ctx)
	}
	start := time.Now()
	resp, err := s.invoke(callCtx, req, to, lease)
	latency := time.Since(start)
	streaming := resp != nil && resp.stream != nil
	if resp != nil {
		resp.Latency = latency
	}

	ignore := err != nil && ctx.Err() != nil && errors.Is(err, context.Canceled) // 调用方主动取消
	failed := !ignore && s.isFailure(req, resp, err)
	switch {
	case streaming:
		// 流式响应：总超时 ctx 与服务级许可保持到流结束（读完或 Close）；流时长不作为延迟样本。
		resp.stream.onClose(cancel)
		resp.stream.onClose(func() { lease.Done(failed) })
	case ignore:
		cancel()
		lease.Cancel()
	default:
		cancel()
		lease.Complete(latency, failed)
	}

	if err == nil && !failed {
		if !streaming {
			s.degrader.remember(req, resp)
		}
		return resp, nil
	}
	if err != nil {
		return s.failWith(ctx, req, err)
	}
	// 失败的 HTTP 响应：命中 TriggerFailureStatus / DegradeIf 时降级，否则原样返回响应。
	var cause error = &StatusError{StatusCode: resp.StatusCode, Body: resp.Body}
	if !s.cfg.IsFailureStatus(resp.StatusCode) {
		cause = &FailureError{StatusCode: resp.StatusCode, Body: resp.Body}
	}
	if r, e, ok := s.tryDegrade(ctx, req, resp, cause, false); ok {
		resp.Close()
		return r, e
	}
	return resp, nil
}

// callTimeouts 是合并了服务配置与单次请求覆盖后的超时，0 表示不限制。
type callTimeouts struct {
	total   time.Duration
	attempt time.Duration // 流式请求中为等待响应头的超时
}

func (s *service) timeouts(req *Request) callTimeouts {
	t := callTimeouts{total: s.cfg.Timeout.Total, attempt: s.cfg.Timeout.Attempt}
	switch {
	case req.Timeout > 0:
		t.total = req.Timeout
	case req.Timeout < 0:
		t.total = 0
	}
	switch {
	case req.AttemptTimeout > 0:
		t.attempt = req.AttemptTimeout
	case req.AttemptTimeout < 0:
		t.attempt = 0
	case req.Stream:
		// 流式请求未指定时沿用服务的单次超时作为首包（响应头）超时。
	case req.Timeout != 0:
		// 单独放宽了总超时（如 TTS 长请求）而没指定单次超时：单次可用满总超时。
		t.attempt = t.total
	}
	if t.total > 0 && (t.attempt <= 0 || t.attempt > t.total) {
		t.attempt = t.total
	}
	return t
}

func (s *service) failWith(ctx context.Context, req *Request, cause error) (*Response, error) {
	if r, e, ok := s.tryDegrade(ctx, req, nil, cause, false); ok {
		return r, e
	}
	return nil, cause
}

func (s *service) tryDegrade(ctx context.Context, req *Request, resp *Response, cause error, force bool) (*Response, error, bool) {
	if !force && (!s.gs.Enabled(FeatureDegrade) || !s.degrader.triggeredBy(req, resp, cause)) {
		return nil, nil, false
	}
	r, e, ok := s.degrader.fallback(ctx, req, cause)
	if !ok {
		return nil, nil, false
	}
	s.counters.degraded.Add(1)
	return r, e, true
}

type attemptResult struct {
	resp *Response
	err  error
}

// invoke 负责重试与 backup request；实例选择与重试预算由 Lease 提供。
func (s *service) invoke(ctx context.Context, req *Request, to callTimeouts, lease *govern.Lease) (resp *Response, err error) {
	maxAttempts := s.cfg.Retry.MaxAttempts
	if req.MaxAttempts > 0 {
		maxAttempts = req.MaxAttempts
	}
	if !s.gs.Enabled(FeatureRetry) || !req.retryable(s.cfg.Retry.RetryNonIdempotent) {
		maxAttempts = 1
	}

	actx, cancel := context.WithCancel(ctx)
	defer func() {
		if resp != nil && resp.stream != nil {
			resp.stream.onClose(cancel) // 流式响应：保持 ctx 直到流结束
		} else {
			cancel() // 返回时取消仍在途的 backup 请求
		}
	}()
	results := make(chan attemptResult, maxAttempts)
	attempts, inflight := 0, 0

	launch := func() error {
		ep, err := lease.Pick()
		if err != nil {
			if errors.Is(err, ErrInstanceOverloaded) {
				// 实例并发已满：记为一次失败的尝试（可重试换实例）
				attempts++
				inflight++
				results <- attemptResult{err: err}
				return nil
			}
			return err
		}
		attempts++
		inflight++
		n := attempts
		go func() { results <- s.attempt(actx, ep, req, to, n) }()
		return nil
	}

	if err := launch(); err != nil {
		return nil, err
	}

	var backupC <-chan time.Time
	if d := s.cfg.Retry.BackupDelay; d > 0 && maxAttempts > 1 && !req.Stream {
		t := time.NewTimer(d)
		defer t.Stop()
		backupC = t.C
	}

	var last attemptResult
	for inflight > 0 {
		select {
		case r := <-results:
			inflight--
			retry := s.wantRetry(req, r)
			if !retry && r.err == nil {
				return s.finalize(r, attempts)
			}
			last = r
			if inflight > 0 {
				continue // 还有 backup 请求在途，等它
			}
			// ctx.Err()：总超时或调用方取消后不再重试
			if !retry || attempts >= maxAttempts || ctx.Err() != nil || !lease.AllowRetry() {
				return s.finalize(last, attempts)
			}
			if !sleepCtx(ctx, s.backoffFor(attempts, last)) {
				return s.finalize(last, attempts)
			}
			if launch() != nil {
				return s.finalize(last, attempts)
			}
			last.resp.Close() // 已发起重试：放弃上一次的流式响应（可重试状态码），释放连接与名额
			s.counters.retries.Add(1)
			backupC = nil
		case <-backupC:
			backupC = nil
			if attempts < maxAttempts && lease.AllowRetry() && launch() == nil {
				s.counters.backups.Add(1)
			}
		}
	}
	return s.finalize(last, attempts)
}

func (s *service) finalize(r attemptResult, attempts int) (*Response, error) {
	if r.err != nil {
		return nil, r.err
	}
	r.resp.Attempts = attempts
	return r.resp, nil
}

// backoffFor 计算重试前的等待：优先 BackoffFunc，返回负数时用内置指数退避。
func (s *service) backoffFor(attempt int, last attemptResult) time.Duration {
	if fn := s.cfg.Retry.BackoffFunc; fn != nil {
		if d := fn(attempt, last.resp, last.err); d >= 0 {
			return d
		}
	}
	return s.backoff(attempt)
}

func (s *service) backoff(attempt int) time.Duration {
	d := s.cfg.Retry.Backoff << min(attempt-1, 16)
	if d <= 0 || d > s.cfg.Retry.MaxBackoff {
		d = s.cfg.Retry.MaxBackoff
	}
	return d/2 + rand.N(d/2+1)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// attempt ⑦⑧ 尝试级拦截器 → 发送一次请求，并把结果反馈给实例熔断器。实例名额已由 Lease.Pick 获得。
func (s *service) attempt(ctx context.Context, ep *govern.Endpoint, req *Request, to callTimeouts, n int) attemptResult {
	if len(s.cfg.AttemptInterceptors) == 0 {
		return s.send(ctx, ep, req, to)
	}

	ctx = context.WithValue(ctx, attemptInfoKey{}, AttemptInfo{Service: s.cfg.Name, Instance: ep.Addr(), Attempt: n})
	var sent attemptResult
	called := false
	final := func(ctx context.Context, r *Request) (*Response, error) {
		called = true
		sent = s.send(ctx, ep, r, to)
		return sent.resp, sent.err
	}
	r := *req // 每次尝试一个副本，拦截器的修改（如签名）不会累积到下一次尝试
	r.Header = req.Header.Clone()
	if r.Header == nil {
		r.Header = make(http.Header)
	}
	resp, err := chainInterceptors(s.cfg.AttemptInterceptors, final)(ctx, &r)
	if !called {
		ep.Release() // 拦截器短路，没有实际发送
	} else if sent.resp != nil && sent.resp != resp {
		sent.resp.Close() // 拦截器替换了流式响应，关闭原流以释放资源
	}
	if err == nil && resp == nil {
		err = fmt.Errorf("httpc: attempt interceptor returned nil response and nil error")
	}
	return attemptResult{resp: resp, err: err}
}

// send 发送一次请求（由 send 负责归还实例名额）。
func (s *service) send(ctx context.Context, ep *govern.Endpoint, req *Request, to callTimeouts) attemptResult {
	if req.Stream {
		return s.attemptStream(ctx, ep, req, to)
	}
	defer ep.Release()

	if to.attempt > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, to.attempt)
		defer cancel()
	}
	hreq, err := s.newHTTPRequest(ctx, ep, req)
	if err != nil {
		return attemptResult{err: err}
	}

	start := time.Now()
	var resp *Response
	hresp, err := s.client.httpClient.Do(hreq)
	if err == nil {
		var body []byte
		body, err = readBody(hresp.Body, s.cfg.MaxResponseBytes)
		hresp.Body.Close()
		if err == nil {
			resp = &Response{StatusCode: hresp.StatusCode, Header: hresp.Header, Body: body, Instance: ep.Addr()}
		}
	}
	return s.attemptDone(ep, req, time.Since(start), resp, err)
}

// attemptStream 流式请求：单次超时只约束等待响应头；拿到响应头后把实例并发名额和
// 请求 ctx 交给 streamBody，在流结束（EOF / 出错 / Close）时释放。
func (s *service) attemptStream(ctx context.Context, ep *govern.Endpoint, req *Request, to callTimeouts) attemptResult {
	ctx, cancel := context.WithCancel(ctx)
	var headerTimer *time.Timer
	var headerTimedOut atomic.Bool
	if to.attempt > 0 {
		headerTimer = time.AfterFunc(to.attempt, func() {
			headerTimedOut.Store(true)
			cancel()
		})
	}
	abort := func() {
		cancel()
		ep.Release()
	}

	hreq, err := s.newHTTPRequest(ctx, ep, req)
	if err != nil {
		if headerTimer != nil {
			headerTimer.Stop()
		}
		abort()
		return attemptResult{err: err}
	}
	start := time.Now()
	hresp, err := s.client.httpClient.Do(hreq)
	if headerTimer != nil && !headerTimer.Stop() && headerTimedOut.Load() {
		if err == nil {
			hresp.Body.Close()
		}
		err = ErrHeaderTimeout
	}
	latency := time.Since(start)
	if err != nil {
		abort()
		return s.attemptDone(ep, req, latency, nil, err)
	}

	body := newStreamBody(hresp.Body, req.IdleTimeout, cancel)
	body.onClose(ep.Release)
	resp := &Response{StatusCode: hresp.StatusCode, Header: hresp.Header, Instance: ep.Addr(), Stream: body, stream: body}
	// 流式请求以「响应头耗时 + 状态码」评估实例健康度。
	return s.attemptDone(ep, req, latency, resp, nil)
}

func (s *service) attemptDone(ep *govern.Endpoint, req *Request, latency time.Duration, resp *Response, err error) attemptResult {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, ErrResponseTooLarge):
		// 被 backup 胜出者取消、调用方取消、或响应超限：不是实例的问题，不计入。
	default:
		ep.Record(latency, s.isFailure(req, resp, err))
	}
	if err != nil {
		return attemptResult{err: fmt.Errorf("httpc: %s %s via %s: %w", req.method(), req.Path, ep.Addr(), err)}
	}
	return attemptResult{resp: resp}
}

func (s *service) newHTTPRequest(ctx context.Context, ep *govern.Endpoint, req *Request) (*http.Request, error) {
	path := req.Path
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	var body io.Reader
	switch {
	case req.BodyReader != nil:
		body = req.BodyReader
	case len(req.Body) > 0:
		body = bytes.NewReader(req.Body)
	}
	hreq, err := http.NewRequestWithContext(ctx, req.method(), s.gs.Scheme()+"://"+ep.Addr()+path, body)
	if err != nil {
		return nil, err
	}
	if req.BodyReader != nil {
		hreq.ContentLength = max(req.ContentLength, 0)
		if hreq.ContentLength == 0 {
			hreq.ContentLength = -1 // 未知长度：chunked
		}
	}
	for k, v := range s.cfg.DefaultHeader {
		hreq.Header[k] = slices.Clone(v)
	}
	for k, v := range req.Header {
		hreq.Header[k] = slices.Clone(v)
	}
	if req.Host != "" {
		hreq.Host = req.Host
	}
	return hreq, nil
}

func readBody(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, ErrResponseTooLarge
	}
	return b, nil
}

// ---------------------------------------------------------------------------
// 统计
// ---------------------------------------------------------------------------

// HTTPStats httpc 特有的统计（也会出现在 Governor 统计的 Extensions["http"] 中）。
type HTTPStats struct {
	Degraded int64 `json:"degraded"`
	Retries  int64 `json:"retries"`
	Backups  int64 `json:"backups"`
}

// ServiceStats 服务统计：治理核心的统计（govern.ServiceStats）+ HTTP 特有的计数。
type ServiceStats struct {
	govern.ServiceStats
	Degraded int64 `json:"degraded"`
	Retries  int64 `json:"retries"`
	Backups  int64 `json:"backups"`
}

func (s *service) httpStats() HTTPStats {
	return HTTPStats{Degraded: s.counters.degraded.Load(), Retries: s.counters.retries.Load(), Backups: s.counters.backups.Load()}
}

func (s *service) stats() ServiceStats {
	h := s.httpStats()
	return ServiceStats{ServiceStats: s.gs.Stats(), Degraded: h.Degraded, Retries: h.Retries, Backups: h.Backups}
}

// Stats 返回服务的统计快照。
func (c *Client) Stats(service string) (ServiceStats, error) {
	s, err := c.service(service)
	if err != nil {
		return ServiceStats{}, err
	}
	return s.stats(), nil
}

// AllStats 返回本客户端注册的所有 HTTP 服务的统计（按名字排序）。
func (c *Client) AllStats() []ServiceStats {
	c.mu.RLock()
	list := make([]*service, 0, len(c.services))
	for _, s := range c.services {
		list = append(list, s)
	}
	c.mu.RUnlock()
	slices.SortFunc(list, func(a, b *service) int { return strings.Compare(a.cfg.Name, b.cfg.Name) })
	out := make([]ServiceStats, len(list))
	for i, s := range list {
		out[i] = s.stats()
	}
	return out
}
