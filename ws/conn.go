package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/ai-12345678/servclient/govern"
)

// Conn 一个受治理的 WebSocket 会话。
//
// 并发：允许一个 goroutine 读、多个 goroutine 写（写入会被串行化）。心跳依赖持续的 Read。
// 会话结束（本端 Close、对端关闭、出错且不重连、达到 MaxDuration）时自动归还并发名额并上报熔断。
type Conn struct {
	s           *service
	lease       *govern.Lease
	req         *DialRequest
	st          sessionSettings
	onReconnect ReconnectFunc
	handshakes  int // 仅在建连 / 重连时访问（已串行化）

	mu       sync.Mutex
	wsc      *websocket.Conn
	ep       *govern.Endpoint
	hsLat    time.Duration // 当前连接的握手耗时，连接结束时作为延迟样本上报
	gen      int           // 底层连接代数，每次重连 +1
	stopKA   context.CancelFunc
	pingGen  int   // 心跳超时的连接代数
	closed   bool  // 本端调用了 Close
	termErr  error // 会话结束原因
	openedAt time.Time

	rmu        sync.Mutex // 串行化错误处理与重连
	reconnects atomic.Int64
	gotFirst   atomic.Bool
	expired    atomic.Bool
	maxTimer   *time.Timer
	finishOnce sync.Once

	degraded     bool
	degradeCause error
}

type hookKey struct{}

// Service 服务名。
func (c *Conn) Service() string { return c.s.cfg.Service }

// Instance 当前连接的实例地址（重连后会变化）。
func (c *Conn) Instance() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ep.Addr()
}

// Subprotocol 协商得到的子协议。
func (c *Conn) Subprotocol() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.wsc.Subprotocol()
}

// Reconnects 本会话已成功重连的次数。
func (c *Conn) Reconnects() int { return int(c.reconnects.Load()) }

// Degraded 该连接是否由 Fallback 降级得到；DegradeCause 为原始失败原因。
func (c *Conn) Degraded() bool      { return c.degraded }
func (c *Conn) DegradeCause() error { return c.degradeCause }

// Read 读取一条消息。超时（空闲 / 首包）、心跳超时、对端异常关闭时：设置了 OnReconnect 则重连后继续读，
// 否则返回错误并结束会话。对端正常关闭返回的错误满足 IsNormalClose。
func (c *Conn) Read(ctx context.Context) (MessageType, []byte, error) {
	for {
		wsc, gen, err := c.current()
		if err != nil {
			return 0, nil, err
		}
		rctx, cancel, kind := c.readContext(ctx)
		typ, data, err := wsc.Read(rctx)
		timedOut := kind != nil && errors.Is(rctx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
		cancel()
		if err == nil {
			if !c.gotFirst.Swap(true) {
				c.s.st.observeFirst(time.Since(c.openedAt))
			}
			c.s.st.messagesIn.Add(1)
			c.s.st.bytesIn.Add(int64(len(data)))
			return typ, data, nil
		}
		if timedOut {
			err = kind
		}
		if c.handleError(ctx, gen, err) {
			continue
		}
		return 0, nil, c.resultErr(err)
	}
}

// Write 发送一条消息（同步，受 WriteTimeout 约束）。断开时若设置了 OnReconnect，重连成功后在新连接上重发本条消息。
func (c *Conn) Write(ctx context.Context, typ MessageType, data []byte) error {
	for {
		wsc, gen, err := c.current()
		if err != nil {
			return err
		}
		wctx, cancel := ctx, context.CancelFunc(func() {})
		if c.st.write > 0 {
			wctx, cancel = context.WithTimeout(ctx, c.st.write)
		}
		err = wsc.Write(wctx, typ, data)
		timedOut := c.st.write > 0 && errors.Is(wctx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
		cancel()
		if err == nil {
			c.s.st.messagesOut.Add(1)
			c.s.st.bytesOut.Add(int64(len(data)))
			return nil
		}
		if timedOut {
			err = ErrWriteTimeout
		}
		if c.handleError(ctx, gen, err) {
			continue
		}
		return c.resultErr(err)
	}
}

// WriteJSON 以文本消息发送 v 的 JSON。
func (c *Conn) WriteJSON(ctx context.Context, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.Write(ctx, MessageText, b)
}

// ReadJSON 读取一条消息并按 JSON 解码到 v。
func (c *Conn) ReadJSON(ctx context.Context, v any) error {
	_, b, err := c.Read(ctx)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// Close 正常结束会话：发送关闭帧并等待对端确认（最多 CloseTimeout），归还治理资源。幂等。
func (c *Conn) Close(code StatusCode, reason string) error {
	c.mu.Lock()
	if c.closed || c.termErr != nil {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	wsc := c.wsc
	c.mu.Unlock()
	err := closeWithTimeout(wsc, code, reason, c.s.cfg.Session.CloseTimeout)
	c.finish(ErrClosed, code, outcomeOK)
	return err
}

// CloseNow 立即断开（不做关闭握手），归还治理资源。幂等。
func (c *Conn) CloseNow() error {
	c.mu.Lock()
	if c.closed || c.termErr != nil {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()
	c.finish(ErrClosed, -1, outcomeOK)
	return nil
}

// ---------------------------------------------------------------------------

type outcome int

const (
	outcomeOK outcome = iota
	outcomeFailed
	outcomeCanceled
)

func (c *Conn) opened(wsc *websocket.Conn, ep *govern.Endpoint, lat time.Duration) {
	c.mu.Lock()
	c.openedAt = time.Now()
	c.attachLocked(wsc, ep, lat)
	c.mu.Unlock()
	if d := c.st.maxDuration; d > 0 {
		c.maxTimer = time.AfterFunc(d, c.expire)
	}
}

func (c *Conn) attachLocked(wsc *websocket.Conn, ep *govern.Endpoint, lat time.Duration) {
	c.wsc, c.ep, c.hsLat = wsc, ep, lat
	c.gen++
	c.stopKA = c.startKeepAlive(wsc, c.gen)
}

func (c *Conn) current() (*websocket.Conn, int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.termErr != nil {
		return nil, 0, c.termErr
	}
	if c.closed {
		return nil, 0, ErrClosed
	}
	return c.wsc, c.gen, nil
}

// readContext 按空闲超时与首包超时（取较早者）给本次 Read 设置截止时间。
func (c *Conn) readContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	var d time.Duration
	var kind error
	if c.st.idle > 0 {
		d, kind = c.st.idle, ErrIdleTimeout
	}
	if c.st.firstMsg > 0 && !c.gotFirst.Load() {
		rem := max(time.Until(c.openedAt.Add(c.st.firstMsg)), time.Nanosecond)
		if d == 0 || rem < d {
			d, kind = rem, ErrFirstMessageTimeout
		}
	}
	if d == 0 {
		return ctx, func() {}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, d)
	return rctx, cancel, kind
}

func (c *Conn) startKeepAlive(wsc *websocket.Conn, gen int) context.CancelFunc {
	ka := c.s.cfg.KeepAlive
	if ka.Interval <= 0 {
		return func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		t := time.NewTicker(ka.Interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			pctx, pcancel := context.WithTimeout(ctx, ka.Timeout)
			err := wsc.Ping(pctx)
			timedOut := errors.Is(pctx.Err(), context.DeadlineExceeded)
			pcancel()
			if err == nil {
				continue
			}
			if timedOut && ctx.Err() == nil {
				c.mu.Lock()
				if c.gen == gen {
					c.pingGen = gen
				}
				c.mu.Unlock()
				c.s.st.pingTimeouts.Add(1)
				wsc.CloseNow() // 让阻塞中的 Read / Write 返回，由 handleError 处理
			}
			return
		}
	}()
	return cancel
}

// handleError 处理一次读写错误。返回 true 表示已切换到新连接，调用方应重试本次操作。
func (c *Conn) handleError(ctx context.Context, gen int, err error) bool {
	if ctx.Value(hookKey{}) != nil {
		return false // OnReconnect 回调内的读写错误不再触发重连
	}
	c.rmu.Lock()
	defer c.rmu.Unlock()

	c.mu.Lock()
	if c.termErr != nil || c.closed {
		c.mu.Unlock()
		return false
	}
	if c.gen != gen {
		c.mu.Unlock()
		return true // 其它 goroutine 已完成重连
	}
	if c.pingGen == gen {
		err = ErrPingTimeout
	}
	ep, hsLat := c.ep, c.hsLat
	c.mu.Unlock()

	if c.expired.Load() {
		c.finish(ErrMaxDuration, websocket.StatusNormalClosure, outcomeOK)
		return false
	}
	code := websocket.CloseStatus(err)
	if ctx.Err() != nil {
		// 调用方的 ctx 取消或到期（coder/websocket 此时会关闭连接）：会话结束，不计入熔断。
		// SDK 自己的空闲 / 首包 / 写超时只在调用方 ctx 正常时才映射为 ErrXxxTimeout，不会走到这里。
		c.finish(err, code, outcomeCanceled)
		return false
	}
	failed := c.s.isFailure(err, code)
	if failed {
		ep.Record(hsLat, true)
		c.s.st.abnormalCloses.Add(1)
		c.s.c.emit(Event{Service: c.s.cfg.Service, Instance: ep.Addr(), Type: EventAbnormalClose,
			Detail: fmt.Sprintf("code=%d err=%v", code, err)})
	}
	if c.onReconnect == nil || !shouldReconnect(err, code) || int(c.reconnects.Load()) >= c.st.maxReconnects {
		o := outcomeOK
		if failed {
			o = outcomeFailed
		}
		c.finish(err, code, o)
		return false
	}
	if !failed {
		ep.Record(hsLat, false) // 如 1001：连接正常结束，不算实例故障
	}
	c.s.st.closed(code)
	return c.reconnect(ctx, err)
}

// reconnect 换实例重连并调用 OnReconnect；调用方持有 rmu。
func (c *Conn) reconnect(ctx context.Context, cause error) bool {
	lastErr := cause
	for int(c.reconnects.Load()) < c.st.maxReconnects {
		c.mu.Lock()
		old, oldEp, stop := c.wsc, c.ep, c.stopKA
		c.mu.Unlock()
		stop()
		old.CloseNow()
		oldEp.Release()

		if !c.lease.AllowRetry() {
			lastErr = fmt.Errorf("ws: reconnect: retry budget exhausted: %w", cause)
			break
		}
		wsc, ep, lat, err := c.s.connect(ctx, c, true)
		if err != nil {
			lastErr = err
			break
		}
		c.mu.Lock()
		c.attachLocked(wsc, ep, lat)
		c.mu.Unlock()
		c.reconnects.Add(1)

		if herr := c.onReconnect(context.WithValue(ctx, hookKey{}, true), c, cause); herr != nil {
			lastErr = fmt.Errorf("ws: OnReconnect: %w", herr)
			continue
		}
		c.s.st.reconnects.Add(1)
		c.s.c.emit(Event{Service: c.s.cfg.Service, Instance: ep.Addr(), Type: EventReconnect,
			Detail: fmt.Sprintf("reconnect #%d after: %v", c.reconnects.Load(), cause)})
		return true
	}
	c.s.st.reconnectFailures.Add(1)
	c.s.c.emit(Event{Service: c.s.cfg.Service, Type: EventReconnectFailed, Detail: fmt.Sprint(lastErr)})
	c.finish(lastErr, -1, outcomeFailed)
	return false
}

// expire 达到 MaxDuration：正常关闭并结束会话。
func (c *Conn) expire() {
	c.expired.Store(true)
	c.mu.Lock()
	if c.closed || c.termErr != nil {
		c.mu.Unlock()
		return
	}
	wsc, addr := c.wsc, c.ep.Addr()
	c.mu.Unlock()
	c.s.c.emit(Event{Service: c.s.cfg.Service, Instance: addr, Type: EventSessionExpired})
	closeWithTimeout(wsc, websocket.StatusNormalClosure, "max session duration", c.s.cfg.Session.CloseTimeout)
	c.finish(ErrMaxDuration, websocket.StatusNormalClosure, outcomeOK)
}

// finish 结束会话并归还治理资源（只执行一次）。
func (c *Conn) finish(termErr error, code StatusCode, o outcome) {
	c.finishOnce.Do(func() {
		c.mu.Lock()
		if c.termErr == nil {
			c.termErr = termErr
		}
		wsc, ep, stop, hsLat := c.wsc, c.ep, c.stopKA, c.hsLat
		c.mu.Unlock()
		if o == outcomeOK {
			ep.Record(hsLat, false) // 正常结束：上报一次成功（失败已在 handleError 中上报）
		}
		if c.maxTimer != nil {
			c.maxTimer.Stop()
		}
		stop()
		wsc.CloseNow()
		ep.Release()
		c.s.st.active.Add(-1)
		c.s.st.closed(code)
		switch o {
		case outcomeCanceled:
			c.lease.Cancel()
		default:
			c.lease.Done(o == outcomeFailed)
		}
	})
}

func (c *Conn) resultErr(err error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.termErr != nil && !errors.Is(c.termErr, ErrClosed) {
		return c.termErr
	}
	return err
}

func closeWithTimeout(wsc *websocket.Conn, code StatusCode, reason string, d time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- wsc.Close(code, reason) }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		wsc.CloseNow()
		return nil
	}
}

func (s *service) isFailure(err error, code StatusCode) bool {
	switch {
	case errors.Is(err, ErrPingTimeout), errors.Is(err, ErrIdleTimeout),
		errors.Is(err, ErrFirstMessageTimeout), errors.Is(err, ErrWriteTimeout):
		return true
	case code == -1:
		return true // 网络错误 / 未收到关闭帧
	}
	return s.cfg.IsFailureClose(code)
}

// shouldReconnect 哪些断开值得换实例重连：网络错误、超时、对端 1001 / 1011 / 1012 / 1013 / 1014。
// 1000 正常结束、1002 / 1003 / 1007 / 1008 / 1009 / 1010 等请求本身的问题不重连。
func shouldReconnect(err error, code StatusCode) bool {
	if errors.Is(err, ErrMaxDuration) {
		return false
	}
	switch code {
	case -1, websocket.StatusGoingAway, websocket.StatusInternalError, websocket.StatusServiceRestart,
		websocket.StatusTryAgainLater, websocket.StatusBadGateway:
		return true
	}
	return false
}
