package httpc

import (
	"context"
	"fmt"
	"net/http"
)

// Encoder 由业务请求类型实现：把自身编码进 r（Method、Path、Header、Body，以及需要时的
// Timeout / Host / Idempotent 等任意 Request 字段）。r.Header 已初始化，可直接 Set。
//
//	type QueryReq struct {
//	    A int    `json:"a"`
//	    B string `json:"b"`
//	}
//
//	func (q *QueryReq) Encode(r *httpc.Request) (err error) {
//	    r.Method, r.Path = http.MethodPost, "/api/query"
//	    r.Header.Set("Content-Type", "application/json")
//	    r.Body, err = json.Marshal(q)
//	    return err
//	}
type Encoder interface {
	Encode(r *Request) error
}

// Decoder 由业务响应类型实现：从 resp 解析自身并做业务校验。
// 任何 HTTP 响应（包括非 2xx、降级响应）都会交给 Decode，由实现决定如何处理状态码。
//
//	type QueryResp struct {
//	    Status string `json:"status"`
//	    Data   MyData `json:"data"`
//	}
//
//	func (p *QueryResp) Decode(resp *httpc.Response) error {
//	    if resp.StatusCode != http.StatusOK {
//	        return &httpc.StatusError{StatusCode: resp.StatusCode, Body: resp.Body}
//	    }
//	    if err := json.Unmarshal(resp.Body, p); err != nil {
//	        return err
//	    }
//	    if p.Status != "ok" {
//	        return fmt.Errorf("biz status %q", p.Status)
//	    }
//	    return nil
//	}
type Decoder interface {
	Decode(resp *Response) error
}

// Execute 以接口方式发起同步调用：in.Encode 生成请求 → 走完整治理链路 → out.Decode 解析响应。
// out 若实现了 Degradable，降级时调用其 Degrade 填充兜底数据，不再调用 Decode。
//
//   - 治理层面的失败（限流、熔断、无可用实例、超时、连接失败且未被降级兜住）直接返回，不调用 Decode；
//   - Encode / Decode 返回的错误会以 %w 包装后返回，可用 errors.As / errors.Is 取回原始错误；
//   - out 为 nil 时不解析响应（流式响应会被关闭）。
func (c *Client) Execute(ctx context.Context, service string, in Encoder, out Decoder) (*Response, error) {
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
	typeDegraded := useDegradable(req, out)
	resp, err := s.call(ctx, req)
	if err != nil {
		return resp, err
	}
	if *typeDegraded {
		return resp, nil // 响应类型的 Degrade 已填充兜底数据
	}
	if out == nil {
		resp.Close()
		return resp, nil
	}
	if err := out.Decode(resp); err != nil {
		return resp, fmt.Errorf("httpc: decode response: %w", err)
	}
	return resp, nil
}

// useDegradable 若 out 实现了 Degradable 且请求未指定 Fallback，则把它挂为本次请求的兜底。
// 返回的指针在兜底生效后为 true。
func useDegradable(req *Request, out any) *bool {
	used := new(bool)
	dg, ok := out.(Degradable)
	if !ok || req.Fallback != nil {
		return used
	}
	req.Fallback = func(_ context.Context, _ *Request, cause error) (*Response, error) {
		if err := dg.Degrade(cause); err != nil {
			return nil, err
		}
		*used = true
		return &Response{Header: make(http.Header)}, nil
	}
	return used
}
