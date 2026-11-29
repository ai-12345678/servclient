package httpc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
)

// StreamFormat 流式响应的拆帧方式。
type StreamFormat int

const (
	// FormatAuto 按响应 Content-Type 自动选择：text/event-stream → SSE；
	// application/x-ndjson、application/ndjson、application/jsonl、application/x-jsonlines、
	// application/stream+json → Lines；其它 → Raw。
	FormatAuto  StreamFormat = iota
	FormatSSE                // 每个 SSE 事件一帧（Data 为事件数据，Event / ID 为事件字段）
	FormatLines              // 每个非空行一帧（NDJSON / JSON Lines）
	FormatRaw                // 每次读到的数据块一帧（TTS 音频、文件下载）
)

func (f StreamFormat) String() string {
	switch f {
	case FormatSSE:
		return "sse"
	case FormatLines:
		return "lines"
	case FormatRaw:
		return "raw"
	}
	return "auto"
}

// Frame 流式响应中的一帧。Data 为独立分配的副本，回调结束后仍可安全持有。
type Frame struct {
	Format StreamFormat
	Seq    int    // 帧序号，从 0 开始
	Data   []byte // SSE：事件数据；Lines：一行内容（不含换行）；Raw：一块原始数据
	Event  string // 仅 SSE：事件类型
	ID     string // 仅 SSE：事件 ID
}

// StreamDecoder 由业务响应类型实现，逐帧处理流式响应（对应非流式的 Decoder）。
// 返回 ErrStopStream 表示主动提前结束（不视为错误）；返回其它错误则中断并把错误返回给调用方。
type StreamDecoder interface {
	OnFrame(f *Frame) error
}

// StreamOpener 可选：收到响应头后、读取第一帧前调用一次，用于校验状态码 / 读取响应头。
// 未实现时，非 2xx 响应会读取最多 64KB 响应体并返回 *StatusError。
type StreamOpener interface {
	OnOpen(resp *Response) error
}

// StreamFormatter 可选：指定拆帧方式，覆盖按 Content-Type 自动识别。
type StreamFormatter interface {
	StreamFormat() StreamFormat
}

// ErrStopStream 由 OnFrame 返回，表示主动停止读取，ExecuteStream 返回 nil 错误并关闭流。
var ErrStopStream = errors.New("httpc: stop stream")

// ExecuteStream 流式版 Execute：in.Encode 生成请求（自动设置 Stream=true）→ 走完整治理链路 →
// 按帧回调 out.OnFrame，直到流结束、OnFrame 返回错误或读取出错。返回前总会关闭流。
//
//   - 超时、首包超时、空闲超时、流式上传等都在 Encode 中通过 Request 字段设置；
//   - 治理层失败（限流、熔断、首包超时重试耗尽等）直接返回，不调用 OnOpen / OnFrame；
//   - 读流出错（如 ErrStreamIdleTimeout、总超时）原样返回，可用 IsTimeout 判断；
//   - 降级响应只有 Body，同样按帧回调（拆帧方式按降级响应的 Content-Type 或 StreamFormatter）。
func (c *Client) ExecuteStream(ctx context.Context, service string, in Encoder, out StreamDecoder) (*Response, error) {
	if out == nil {
		return nil, errors.New("httpc: nil stream decoder")
	}
	s, err := c.service(service)
	if err != nil {
		return nil, err
	}
	req := &Request{Header: make(http.Header)}
	if in != nil {
		if err := in.Encode(req); err != nil {
			return nil, fmt.Errorf("httpc: encode request: %w", err)
		}
	}
	req.Stream = true

	typeDegraded := useDegradable(req, out)
	resp, err := s.call(ctx, req)
	if err != nil {
		return resp, err
	}
	if *typeDegraded {
		return resp, nil // 响应类型的 Degrade 已填充兜底数据，不再回调 OnFrame
	}
	body := resp.Reader()
	defer body.Close()

	if op, ok := out.(StreamOpener); ok {
		if err := op.OnOpen(resp); err != nil {
			return resp, fmt.Errorf("httpc: open stream: %w", err)
		}
	} else if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(body, 64<<10))
		return resp, &StatusError{StatusCode: resp.StatusCode, Body: b}
	}

	format := FormatAuto
	if sf, ok := out.(StreamFormatter); ok {
		format = sf.StreamFormat()
	}
	if format == FormatAuto {
		format = detectFormat(resp.Header.Get("Content-Type"))
	}

	next := newFramer(format, body)
	for seq := 0; ; seq++ {
		f, err := next()
		if err == io.EOF {
			return resp, nil
		}
		if err != nil {
			return resp, err
		}
		f.Format, f.Seq = format, seq
		if err := out.OnFrame(f); err != nil {
			if errors.Is(err, ErrStopStream) {
				return resp, nil
			}
			return resp, fmt.Errorf("httpc: handle frame %d: %w", seq, err)
		}
	}
}

func detectFormat(contentType string) StreamFormat {
	mt, _, _ := mime.ParseMediaType(contentType)
	switch mt {
	case "text/event-stream":
		return FormatSSE
	case "application/x-ndjson", "application/ndjson", "application/jsonl",
		"application/x-jsonlines", "application/stream+json":
		return FormatLines
	}
	return FormatRaw
}

// newFramer 返回逐帧读取函数，流结束返回 io.EOF。
func newFramer(format StreamFormat, r io.Reader) func() (*Frame, error) {
	switch format {
	case FormatSSE:
		sr := NewSSEReader(r)
		return func() (*Frame, error) {
			ev, err := sr.Next()
			if err != nil {
				return nil, err
			}
			return &Frame{Data: ev.Data, Event: ev.Event, ID: ev.ID}, nil
		}
	case FormatLines:
		sc := bufio.NewScanner(r)
		sc.Buffer(make([]byte, 0, 4096), 1<<20)
		return func() (*Frame, error) {
			for sc.Scan() {
				line := sc.Bytes()
				if n := len(line); n > 0 && line[n-1] == '\r' {
					line = line[:n-1]
				}
				if len(line) == 0 {
					continue
				}
				return &Frame{Data: append([]byte(nil), line...)}, nil
			}
			if err := sc.Err(); err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
	default:
		buf := make([]byte, 32<<10)
		return func() (*Frame, error) {
			for {
				n, err := r.Read(buf)
				if n > 0 {
					return &Frame{Data: append([]byte(nil), buf[:n]...)}, nil
				}
				if err != nil {
					return nil, err
				}
			}
		}
	}
}

// ---------------------------------------------------------------------------
// 可复用的 StreamDecoder 实现
// ---------------------------------------------------------------------------

// FrameFunc 把普通函数适配为 StreamDecoder（类似 http.HandlerFunc）。
type FrameFunc func(f *Frame) error

func (fn FrameFunc) OnFrame(f *Frame) error { return fn(f) }

// JSONFrames 把每帧 Data 按 JSON 解码为 T 后回调，适合 SSE / NDJSON 推送的结构化消息：
//
//	httpc.JSONFrames(func(d Delta) error { fmt.Print(d.Text); return nil })
func JSONFrames[T any](fn func(v T) error) StreamDecoder {
	return FrameFunc(func(f *Frame) error {
		var v T
		if err := json.Unmarshal(f.Data, &v); err != nil {
			return &CodecError{Op: "unmarshal", ContentType: "application/json", Err: err}
		}
		return fn(v)
	})
}

// WriteFrames 把每帧原样写入 w（如音频播放器、文件），适合 TTS / 下载。
func WriteFrames(w io.Writer) StreamDecoder {
	return FrameFunc(func(f *Frame) error {
		_, err := w.Write(f.Data)
		return err
	})
}
