package provider

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/ws"
)

// Class 错误类别，router 据此决定是否切换供应商。
type Class int

const (
	// ClassFailover 换一个供应商可能成功：限流、熔断、无可用实例、超时、网络错误、5xx、429、
	// 供应商返回无法解析的数据等。
	ClassFailover Class = iota + 1
	// ClassFatal 换了也不会成功：请求参数错误、鉴权失败、内容违规等（多为 4xx）。
	ClassFatal
	// ClassCanceled 调用方取消。
	ClassCanceled
)

func (c Class) String() string {
	switch c {
	case ClassFailover:
		return "failover"
	case ClassFatal:
		return "fatal"
	case ClassCanceled:
		return "canceled"
	}
	return "unknown"
}

// Error 适配器显式归类的错误（优先于自动分类）。Code 可放供应商的错误码，便于日志与统计。
type Error struct {
	Provider string
	Class    Class
	Code     string
	Err      error
}

func (e *Error) Error() string {
	msg := fmt.Sprintf("provider %s: %s", e.Provider, e.Class)
	if e.Code != "" {
		msg += " [" + e.Code + "]"
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *Error) Unwrap() error { return e.Err }

// Failover / Fatal 便于适配器把供应商的业务错误码归类。
func Failover(provider, code string, err error) error {
	return &Error{Provider: provider, Class: ClassFailover, Code: code, Err: err}
}

func Fatal(provider, code string, err error) error {
	return &Error{Provider: provider, Class: ClassFatal, Code: code, Err: err}
}

// Classify 自动分类：
//   - *Error：使用其 Class；
//   - context.Canceled：ClassCanceled；
//   - SDK 治理快速失败（限流、熔断、无可用实例、实例满载、手动降级）、超时：ClassFailover；
//   - httpc.StatusError：5xx / 429 → ClassFailover，其它 → ClassFatal；httpc.FailureError → ClassFailover；
//   - httpc.CodecError：marshal（我方请求有问题）→ ClassFatal，unmarshal（供应商返回异常）→ ClassFailover；
//   - ws.DialError：网络错误 / 429 / 5xx → ClassFailover，其它 4xx → ClassFatal；
//   - WebSocket 关闭码 1003 / 1007 / 1008 / 1009（请求本身的问题）→ ClassFatal；
//   - 其它：ClassFailover（多为网络错误）。
func Classify(err error) Class {
	if err == nil {
		return 0
	}
	var pe *Error
	if errors.As(err, &pe) {
		return pe.Class
	}
	if errors.Is(err, context.Canceled) {
		return ClassCanceled
	}
	if govern.IsFastFail(err) || govern.IsTimeout(err) {
		return ClassFailover
	}
	var se *httpc.StatusError
	if errors.As(err, &se) {
		return statusClass(se.StatusCode)
	}
	var fe *httpc.FailureError
	if errors.As(err, &fe) {
		return ClassFailover
	}
	var ce *httpc.CodecError
	if errors.As(err, &ce) {
		if ce.Op == "marshal" {
			return ClassFatal
		}
		return ClassFailover
	}
	var de *ws.DialError
	if errors.As(err, &de) {
		if de.StatusCode == 0 {
			return ClassFailover
		}
		return statusClass(de.StatusCode)
	}
	switch ws.CloseStatus(err) {
	case 1003, 1007, 1008, 1009:
		return ClassFatal
	}
	return ClassFailover
}

func statusClass(code int) Class {
	if code >= 500 || code == http.StatusTooManyRequests || code == http.StatusRequestTimeout {
		return ClassFailover
	}
	return ClassFatal
}
