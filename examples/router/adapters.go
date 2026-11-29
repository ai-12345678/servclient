package main

// 三个供应商适配器：把各家不同的协议 / 格式适配成统一的 provider.ASR。
// 接入真实供应商时，参照这里为每家写一个适配器即可（协议细节、鉴权、错误码映射都放在适配器里）。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/provider"
	"github.com/ai-12345678/servclient/ws"
)

// ---------------------------------------------------------------------------
// 1) WebSocket 类供应商：start(JSON) → 音频(binary) → end(JSON)；结果为 JSON 文本消息
// ---------------------------------------------------------------------------

type WSVendor struct {
	provider.Base
	WS      *ws.Client
	Service string
}

func (v *WSVendor) StartASR(ctx context.Context, cfg provider.ASRConfig) (provider.ASRSession, error) {
	conn, err := v.WS.Dial(ctx, v.Service, &ws.DialRequest{
		Path:                "/v1/asr?lang=" + cfg.Language,
		LimitKey:            cfg.Tenant,
		FirstMessageTimeout: -1, // 首个结果何时到达取决于音频，不在这里限制
		IdleTimeout:         10 * time.Second,
	})
	if err != nil {
		return nil, err // 握手失败 / 限流 / 熔断：router 可切换
	}
	start := map[string]any{"type": "start", "lang": cfg.Language, "rate": cfg.SampleRate}
	if err := conn.WriteJSON(ctx, start); err != nil {
		conn.CloseNow()
		return nil, err
	}
	return &wsSession{name: v.Name(), conn: conn}, nil
}

type wsSession struct {
	name string
	conn *ws.Conn
}

func (s *wsSession) SendAudio(ctx context.Context, chunk []byte) error {
	return s.conn.Write(ctx, ws.MessageBinary, chunk)
}

func (s *wsSession) CloseSend(ctx context.Context) error {
	return s.conn.WriteJSON(ctx, map[string]string{"type": "end"})
}

func (s *wsSession) Recv(ctx context.Context) (*provider.ASRResult, error) {
	var m struct {
		Text  string `json:"text"`
		Final bool   `json:"final"`
		Code  int    `json:"code"`
	}
	if err := s.conn.ReadJSON(ctx, &m); err != nil {
		if ws.IsNormalClose(err) {
			return nil, io.EOF
		}
		return nil, err
	}
	if m.Code != 0 { // 厂商业务错误码映射
		return nil, mapCode(s.name, m.Code)
	}
	return &provider.ASRResult{Text: m.Text, Final: m.Final}, nil
}

func (s *wsSession) Close() error { return s.conn.Close(ws.StatusCode(1000), "bye") }

// ---------------------------------------------------------------------------
// 2) SSE 类供应商：HTTP POST 流式上传音频（chunked），响应为 text/event-stream
// ---------------------------------------------------------------------------

type SSEVendor struct {
	provider.Base
	HTTP    *httpc.Client
	Service string
}

func (v *SSEVendor) StartASR(ctx context.Context, cfg provider.ASRConfig) (provider.ASRSession, error) {
	pr, pw := io.Pipe()
	s := &sseSession{name: v.Name(), pw: pw, ready: make(chan struct{})}
	go func() {
		resp, err := v.HTTP.Do(ctx, v.Service, &httpc.Request{
			Method: http.MethodPost, Path: "/asr/stream?lang=" + cfg.Language,
			Header:     http.Header{"Content-Type": {"audio/pcm"}},
			BodyReader: pr, Stream: true, Timeout: -1, IdleTimeout: 10 * time.Second,
			LimitKey: cfg.Tenant,
		})
		if err != nil {
			pr.CloseWithError(err) // 请求失败：让 SendAudio 立即返回错误，避免阻塞
		}
		s.resp, s.err = resp, err
		close(s.ready)
	}()
	return s, nil
}

type sseSession struct {
	name  string
	pw    *io.PipeWriter
	ready chan struct{}
	resp  *httpc.Response
	err   error
	once  sync.Once
	sr    *httpc.SSEReader
}

func (s *sseSession) SendAudio(ctx context.Context, chunk []byte) error {
	_, err := s.pw.Write(chunk)
	return err
}

func (s *sseSession) CloseSend(ctx context.Context) error { return s.pw.Close() }

func (s *sseSession) Recv(ctx context.Context) (*provider.ASRResult, error) {
	select {
	case <-s.ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if s.err != nil {
		return nil, s.err
	}
	if s.resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(s.resp.Reader(), 4096))
		s.resp.Close()
		return nil, &httpc.StatusError{StatusCode: s.resp.StatusCode, Body: body} // 4xx → fatal，5xx → failover
	}
	s.once.Do(func() { s.sr = httpc.NewSSEReader(s.resp.Reader()) })
	ev, err := s.sr.Next()
	if err != nil {
		return nil, err // io.EOF 表示结束
	}
	var m struct {
		Text  string `json:"text"`
		Final bool   `json:"final"`
	}
	if err := json.Unmarshal(ev.Data, &m); err != nil {
		return nil, provider.Failover(s.name, "bad_event", err)
	}
	return &provider.ASRResult{Text: m.Text, Final: m.Final}, nil
}

func (s *sseSession) Close() error {
	s.pw.CloseWithError(errors.New("session closed"))
	if s.resp != nil {
		s.resp.Close()
	}
	return nil
}

// ---------------------------------------------------------------------------
// 3) HTTP 同步类供应商：音频收齐后一次性 POST，响应 {"code":0,"text":"..."}
//    用 httpc 的接口式调用（Encode / Decode）实现
// ---------------------------------------------------------------------------

type HTTPVendor struct {
	provider.Base
	HTTP    *httpc.Client
	Service string
}

func (v *HTTPVendor) StartASR(ctx context.Context, cfg provider.ASRConfig) (provider.ASRSession, error) {
	return &httpSession{v: v, cfg: cfg, results: make(chan *provider.ASRResult, 1)}, nil
}

type httpSession struct {
	v       *HTTPVendor
	cfg     provider.ASRConfig
	audio   []byte
	results chan *provider.ASRResult
	err     error
}

type syncReq struct {
	lang   string
	tenant string
	audio  []byte
}

func (q *syncReq) Encode(r *httpc.Request) error {
	r.Method, r.Path = http.MethodPost, "/asr?lang="+q.lang
	r.Header.Set("Content-Type", "audio/pcm")
	r.Body, r.LimitKey, r.Timeout = q.audio, q.tenant, 10*time.Second
	r.Idempotent = true // 整段音频可重放，允许 SDK 换实例重试
	return nil
}

type syncResp struct {
	name string
	Code int    `json:"code"`
	Text string `json:"text"`
}

func (p *syncResp) Decode(resp *httpc.Response) error {
	if resp.StatusCode != http.StatusOK {
		return &httpc.StatusError{StatusCode: resp.StatusCode, Body: resp.Body}
	}
	if err := json.Unmarshal(resp.Body, p); err != nil {
		return err
	}
	if p.Code != 0 {
		return mapCode(p.name, p.Code)
	}
	return nil
}

func (s *httpSession) SendAudio(ctx context.Context, chunk []byte) error {
	s.audio = append(s.audio, chunk...)
	return nil
}

func (s *httpSession) CloseSend(ctx context.Context) error {
	out := &syncResp{name: s.v.Name()}
	_, err := s.v.HTTP.Execute(ctx, s.v.Service, &syncReq{lang: s.cfg.Language, tenant: s.cfg.Tenant, audio: s.audio}, out)
	if err != nil {
		s.err = err
	} else {
		s.results <- &provider.ASRResult{Text: out.Text, Final: true}
	}
	close(s.results)
	return nil
}

func (s *httpSession) Recv(ctx context.Context) (*provider.ASRResult, error) {
	select {
	case r, ok := <-s.results:
		if !ok {
			if s.err != nil {
				return nil, s.err
			}
			return nil, io.EOF
		}
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *httpSession) Close() error { return nil }

// mapCode 把厂商业务错误码映射为统一的错误类别（真实接入时按各家文档维护）。
func mapCode(vendor string, code int) error {
	switch {
	case code >= 1000 && code < 2000: // 1xxx：引擎繁忙 / 内部错误 → 可切换
		return provider.Failover(vendor, strconv.Itoa(code), fmt.Errorf("engine busy"))
	default: // 2xxx：参数错误 / 鉴权失败 → 不可切换
		return provider.Fatal(vendor, strconv.Itoa(code), fmt.Errorf("bad request"))
	}
}
