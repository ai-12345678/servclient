package httpc

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// Codec 请求 / 响应体的序列化方式。实现必须并发安全。
//
// 自定义示例（protobuf，需自行引入 google.golang.org/protobuf/proto）：
//
//	type ProtoCodec struct{}
//	func (ProtoCodec) ContentType() string             { return "application/x-protobuf" }
//	func (ProtoCodec) Marshal(v any) ([]byte, error)   { return proto.Marshal(v.(proto.Message)) }
//	func (ProtoCodec) Unmarshal(b []byte, v any) error { return proto.Unmarshal(b, v.(proto.Message)) }
type Codec interface {
	// ContentType 作为请求的 Content-Type 和 Accept 头（调用方已设置时不覆盖）。
	ContentType() string
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

// 内置 Codec。
var (
	// JSONCodec application/json（ServiceConfig.Codec 的默认值）。
	JSONCodec Codec = jsonCodec{}
	// XMLCodec application/xml。
	XMLCodec Codec = xmlCodec{}
	// FormCodec application/x-www-form-urlencoded。
	// Marshal 支持 url.Values / map[string]string / map[string][]string；
	// Unmarshal 支持 *url.Values / *map[string]string。
	FormCodec Codec = formCodec{}
	// RawCodec application/octet-stream，原样透传（音频等二进制）。
	// Marshal 支持 []byte / string；Unmarshal 支持 *[]byte / *string。
	RawCodec Codec = rawCodec{}
)

type jsonCodec struct{}

func (jsonCodec) ContentType() string             { return "application/json" }
func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }

type xmlCodec struct{}

func (xmlCodec) ContentType() string             { return "application/xml" }
func (xmlCodec) Marshal(v any) ([]byte, error)   { return xml.Marshal(v) }
func (xmlCodec) Unmarshal(b []byte, v any) error { return xml.Unmarshal(b, v) }

type formCodec struct{}

func (formCodec) ContentType() string { return "application/x-www-form-urlencoded" }

func (formCodec) Marshal(v any) ([]byte, error) {
	switch x := v.(type) {
	case url.Values:
		return []byte(x.Encode()), nil
	case map[string][]string:
		return []byte(url.Values(x).Encode()), nil
	case map[string]string:
		vals := make(url.Values, len(x))
		for k, s := range x {
			vals.Set(k, s)
		}
		return []byte(vals.Encode()), nil
	}
	return nil, fmt.Errorf("form codec: unsupported type %T", v)
}

func (formCodec) Unmarshal(b []byte, v any) error {
	vals, err := url.ParseQuery(string(b))
	if err != nil {
		return err
	}
	switch x := v.(type) {
	case *url.Values:
		*x = vals
	case *map[string]string:
		m := make(map[string]string, len(vals))
		for k := range vals {
			m[k] = vals.Get(k)
		}
		*x = m
	default:
		return fmt.Errorf("form codec: unsupported type %T", v)
	}
	return nil
}

type rawCodec struct{}

func (rawCodec) ContentType() string { return "application/octet-stream" }

func (rawCodec) Marshal(v any) ([]byte, error) {
	switch x := v.(type) {
	case []byte:
		return x, nil
	case string:
		return []byte(x), nil
	}
	return nil, fmt.Errorf("raw codec: unsupported type %T", v)
}

func (rawCodec) Unmarshal(b []byte, v any) error {
	switch x := v.(type) {
	case *[]byte:
		*x = append((*x)[:0], b...)
	case *string:
		*x = string(b)
	default:
		return fmt.Errorf("raw codec: unsupported type %T", v)
	}
	return nil
}

// Invoke 是带编解码的调用：用 Codec 把 in 序列化为请求体，发起带治理的调用，
// 并把 2xx 响应体反序列化到 out。
//
//   - Codec 取 req.Codec，否则 ServiceConfig.Codec（默认 JSON）；
//   - in 为 nil 时不发送请求体；in 非 nil 且未指定 Method 时默认 POST；
//   - 自动设置 Content-Type / Accept（调用方已设置的不覆盖）；不会修改传入的 req；
//   - 非 2xx 返回 (resp, *StatusError)；反序列化失败返回 (resp, *CodecError)；
//   - 流式请求（req.Stream）不解码 out，由调用方读取 resp.Stream。
func (c *Client) Invoke(ctx context.Context, service string, req *Request, in, out any) (*Response, error) {
	s, err := c.service(service)
	if err != nil {
		return nil, err
	}
	r := Request{}
	if req != nil {
		r = *req
	}
	r.Header = r.Header.Clone()
	if r.Header == nil {
		r.Header = make(http.Header)
	}
	codec := r.Codec
	if codec == nil {
		codec = s.cfg.Codec
	}
	if in != nil {
		b, err := codec.Marshal(in)
		if err != nil {
			return nil, &CodecError{Op: "marshal", ContentType: codec.ContentType(), Err: err}
		}
		r.Body, r.BodyReader = b, nil
		if r.Method == "" {
			r.Method = http.MethodPost
		}
		if r.Header.Get("Content-Type") == "" {
			r.Header.Set("Content-Type", codec.ContentType())
		}
	}
	if out != nil && r.Header.Get("Accept") == "" {
		r.Header.Set("Accept", codec.ContentType())
	}

	resp, err := s.call(ctx, &r)
	if err != nil {
		return resp, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body := resp.Body
		if resp.Stream != nil {
			body, _ = io.ReadAll(io.LimitReader(resp.Stream, 64<<10))
			resp.Close()
		}
		return resp, &StatusError{StatusCode: resp.StatusCode, Body: body}
	}
	if out != nil && resp.Stream == nil && len(resp.Body) > 0 {
		if err := codec.Unmarshal(resp.Body, out); err != nil {
			return resp, &CodecError{Op: "unmarshal", ContentType: codec.ContentType(), Err: err}
		}
	}
	return resp, nil
}

// Call 是 Invoke 的泛型版本：
//
//	user, _, err := httpc.Call[User](ctx, client, "user-svc", &httpc.Request{Path: "/users/1"}, nil)
func Call[T any](ctx context.Context, c *Client, service string, req *Request, in any) (T, *Response, error) {
	var out T
	resp, err := c.Invoke(ctx, service, req, in, &out)
	return out, resp, err
}
