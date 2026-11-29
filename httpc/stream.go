package httpc

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// streamBody 包装流式响应体：
//   - 读到 EOF / 出错 / Close 时，按后进先出顺序执行清理（取消 ctx、归还实例与服务并发名额）；
//   - 可选空闲超时：两次读到数据的间隔超过 idle 则取消请求，读取返回 ErrStreamIdleTimeout。
type streamBody struct {
	rc        io.ReadCloser
	idle      time.Duration
	idleTimer *time.Timer
	idleFired atomic.Bool

	mu       sync.Mutex
	cleanups []func()
	finished bool
}

func newStreamBody(rc io.ReadCloser, idle time.Duration, cancel func()) *streamBody {
	b := &streamBody{rc: rc, idle: idle, cleanups: []func(){cancel}}
	if idle > 0 {
		b.idleTimer = time.AfterFunc(idle, func() {
			b.idleFired.Store(true)
			cancel()
		})
	}
	return b
}

func (b *streamBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if err == nil && n > 0 && b.idleTimer != nil && !b.idleFired.Load() {
		b.idleTimer.Reset(b.idle)
	}
	if err != nil {
		if !errors.Is(err, io.EOF) && b.idleFired.Load() {
			err = ErrStreamIdleTimeout
		}
		b.finish()
	}
	return n, err
}

func (b *streamBody) Close() error {
	b.finish()
	return nil
}

// onClose 注册清理函数；若流已结束则立即执行。
func (b *streamBody) onClose(f func()) {
	b.mu.Lock()
	if b.finished {
		b.mu.Unlock()
		f()
		return
	}
	b.cleanups = append(b.cleanups, f)
	b.mu.Unlock()
}

func (b *streamBody) finish() {
	b.mu.Lock()
	if b.finished {
		b.mu.Unlock()
		return
	}
	b.finished = true
	cleanups := b.cleanups
	b.cleanups = nil
	b.mu.Unlock()

	if b.idleTimer != nil {
		b.idleTimer.Stop()
	}
	b.rc.Close()
	for i := len(cleanups) - 1; i >= 0; i-- {
		cleanups[i]()
	}
}

// ---------------------------------------------------------------------------
// SSE（text/event-stream）解析
// ---------------------------------------------------------------------------

// SSEEvent 一个 Server-Sent Event。
type SSEEvent struct {
	ID    string
	Event string // 事件类型，未指定时为空（语义上等同 "message"）
	Data  []byte // 多行 data 以 "\n" 连接
	Retry time.Duration
}

// SSEReader 按 WHATWG 规范解析 SSE 流。
//
//	resp, err := client.Do(ctx, "llm", &httpc.Request{Path: "/chat", Stream: true, Timeout: -1, IdleTimeout: 30 * time.Second})
//	defer resp.Close()
//	r := httpc.NewSSEReader(resp.Stream)
//	for {
//	    ev, err := r.Next()
//	    if err == io.EOF { break }
//	    ...
//	}
type SSEReader struct {
	sc     *bufio.Scanner
	lastID string // 规范要求 last event ID 跨事件保持
}

// NewSSEReader 创建解析器，单行最大 1MB。
func NewSSEReader(r io.Reader) *SSEReader { return NewSSEReaderSize(r, 1<<20) }

// NewSSEReaderSize 创建解析器并指定单行最大字节数。
func NewSSEReaderSize(r io.Reader, maxLine int) *SSEReader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, min(4096, maxLine)), maxLine)
	sc.Split(scanSSELines)
	return &SSEReader{sc: sc}
}

// Next 返回下一个事件；流正常结束返回 io.EOF。
func (r *SSEReader) Next() (*SSEEvent, error) {
	ev := &SSEEvent{ID: r.lastID}
	var data bytes.Buffer
	hasData := false
	for r.sc.Scan() {
		line := r.sc.Bytes()
		if len(line) == 0 { // 空行：分发事件
			if hasData {
				ev.Data = bytes.TrimSuffix(data.Bytes(), []byte("\n"))
				return ev, nil
			}
			ev, hasData = &SSEEvent{ID: r.lastID}, false
			data.Reset()
			continue
		}
		if line[0] == ':' { // 注释 / 心跳
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(field) {
		case "data":
			data.Write(value)
			data.WriteByte('\n')
			hasData = true
		case "event":
			ev.Event = string(value)
		case "id":
			if !bytes.ContainsRune(value, 0) {
				r.lastID = string(value)
				ev.ID = r.lastID
			}
		case "retry":
			if ms, err := strconv.Atoi(string(value)); err == nil && ms >= 0 {
				ev.Retry = time.Duration(ms) * time.Millisecond
			}
		}
	}
	if err := r.sc.Err(); err != nil {
		return nil, err
	}
	// 流结束时未以空行收尾的事件，按规范丢弃。
	return nil, io.EOF
}

// scanSSELines 按 \r\n、\n、\r 切分行。
func scanSSELines(data []byte, atEOF bool) (advance int, token []byte, err error) {
	for i, c := range data {
		switch c {
		case '\n':
			return i + 1, data[:i], nil
		case '\r':
			if i+1 < len(data) {
				if data[i+1] == '\n' {
					return i + 2, data[:i], nil
				}
				return i + 1, data[:i], nil
			}
			if atEOF {
				return i + 1, data[:i], nil
			}
			return 0, nil, nil // 等待下一个字节判断是否为 \r\n
		}
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}
