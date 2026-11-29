// Package provider 是 router 与 SDK（httpc / ws）之间的适配层：
//
//   - 定义与协议无关的能力接口（ASR、TTS），每个下游供应商写一个适配器实现它，
//     在适配器内部用 httpc / ws 完成协议转换（WebSocket、SSE、HTTP 同步……）与格式转换；
//   - 定义统一的错误分类（Class），router 据此决定是否切换供应商；
//   - 提供基于 Governor 的健康检查，router 据此优先跳过不健康的供应商。
//
// 分层：router（选供应商、跨供应商切换）→ provider（统一接口、协议适配、错误归类）→
// SDK（单个供应商内部的实例选择、换实例重试、限流、熔断、摘除、超时）。
package provider

import (
	"context"

	"github.com/ai-12345678/servclient/govern"
)

// Provider 一个下游供应商。具体能力见 ASR、TTS 等接口；一个供应商可以同时实现多种能力。
type Provider interface {
	Name() string
}

// HealthReporter 可选：报告当前是否健康。router 会把不健康的供应商排到最后（仅在其它都失败时尝试）。
type HealthReporter interface {
	Healthy() bool
}

// Healthy 判断供应商是否健康；未实现 HealthReporter 时视为健康。
func Healthy(p Provider) bool {
	if h, ok := p.(HealthReporter); ok {
		return h.Healthy()
	}
	return true
}

// Base 便于适配器嵌入，提供 Name 与 Healthy。
//
//	type VendorA struct {
//	    provider.Base
//	    ws *ws.Client
//	}
//	a := &VendorA{Base: provider.Base{ProviderName: "vendor-a", Health: provider.ServiceHealth(gov, "asr-vendor-a")}}
type Base struct {
	ProviderName string
	Health       func() bool // 为 nil 视为健康
}

func (b Base) Name() string { return b.ProviderName }

func (b Base) Healthy() bool { return b.Health == nil || b.Health() }

// ServiceHealth 基于 Governor 的服务健康（有可用实例、未 panic、服务熔断未打开、未手动降级）。
// 适配器依赖多个服务（如鉴权服务 + 识别服务）时，全部健康才算健康；未注册的服务视为不健康。
func ServiceHealth(gov *govern.Governor, services ...string) func() bool {
	return func() bool {
		for _, s := range services {
			h, err := gov.Health(s)
			if err != nil || !h.Healthy() {
				return false
			}
		}
		return true
	}
}

// ---------------------------------------------------------------------------
// ASR（流式语音识别）
// ---------------------------------------------------------------------------

// ASRConfig 识别会话参数（与供应商无关，适配器负责映射到各家的参数）。
type ASRConfig struct {
	Language   string            // 如 zh-CN
	SampleRate int               // 如 16000
	Format     string            // pcm / opus / wav ...
	Tenant     string            // 租户，适配器可映射为 LimitKey 做按租户限流
	Extra      map[string]string // 厂商扩展参数
}

// ASRResult 识别结果。
type ASRResult struct {
	Text  string
	Final bool   // 是否为最终结果（否则为中间结果）
	Seq   int    // 结果序号
	Raw   []byte // 厂商原始消息（可选），便于透传
}

// ASR 语音识别能力。
type ASR interface {
	Provider
	// StartASR 建立一个识别会话。只做建连 / 鉴权等准备工作，失败时 router 可切换供应商。
	StartASR(ctx context.Context, cfg ASRConfig) (ASRSession, error)
}

// ASRSession 一个识别会话。SendAudio / CloseSend 与 Recv 会在不同 goroutine 中并发调用。
type ASRSession interface {
	SendAudio(ctx context.Context, chunk []byte) error
	// CloseSend 音频发送完毕（HTTP 同步类供应商通常在这里才真正发起请求）。
	CloseSend(ctx context.Context) error
	// Recv 返回下一个结果；全部结果返回完毕时返回 io.EOF。
	Recv(ctx context.Context) (*ASRResult, error)
	Close() error
}

// ---------------------------------------------------------------------------
// TTS（语音合成）
// ---------------------------------------------------------------------------

// TTSRequest 合成参数。
type TTSRequest struct {
	Text       string
	Voice      string
	Format     string // pcm / mp3 / opus ...
	SampleRate int
	Tenant     string
	Extra      map[string]string
}

// TTS 语音合成能力。
type TTS interface {
	Provider
	// Synthesize 发起合成，返回音频流。
	Synthesize(ctx context.Context, req TTSRequest) (AudioStream, error)
}

// AudioStream 音频流。
type AudioStream interface {
	// Recv 返回下一段音频；结束时返回 io.EOF。
	Recv(ctx context.Context) ([]byte, error)
	Close() error
}
