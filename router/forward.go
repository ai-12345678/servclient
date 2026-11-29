package router

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/ai-12345678/servclient/provider"
)

// ASROptions ForwardASR 参数。
type ASROptions struct {
	// MaxReplayBytes 切换供应商时可重放的音频上限，默认 1MB（16kHz/16bit PCM 约 32 秒）。
	// 尚未拿到结果但已收音频超过该值时自动提交（不再切换）。
	MaxReplayBytes int
}

// ErrReplayUnavailable 需要切换供应商但早期音频已被丢弃，无法完整重放。
var ErrReplayUnavailable = errors.New("router: audio replay unavailable")

// ForwardASR 把音频流转发给路由选中的 ASR 供应商，识别结果逐条交给 emit：
//
//   - 第一个结果交给 emit 之前，供应商失败（且错误可切换）会自动切换到下一个供应商，并重放已收到的全部音频；
//   - 第一个结果交给 emit 后即提交，之后的失败直接返回（避免结果重复）；
//   - 已收音频超过 MaxReplayBytes 仍未拿到结果时也会提交（无法再完整重放）。
//
// audio 由调用方写入、关闭表示音频结束。ForwardASR 返回后不再读取 audio，调用方写入时应同时监听 ctx。
func ForwardASR(ctx context.Context, r *Router[provider.ASR], sel Selector, cfg provider.ASRConfig,
	audio <-chan []byte, opts ASROptions, emit func(*provider.ASRResult) error) error {
	if opts.MaxReplayBytes <= 0 {
		opts.MaxReplayBytes = 1 << 20
	}
	log := newAudioLog(opts.MaxReplayBytes)
	pumpCtx, stopPump := context.WithCancel(ctx)
	defer stopPump()
	go log.pump(pumpCtx, audio)

	return r.Do(ctx, sel, func(ctx context.Context, p provider.ASR, a *Attempt) error {
		if log.trimmed() {
			return provider.Fatal(p.Name(), "replay_unavailable", ErrReplayUnavailable)
		}
		sess, err := p.StartASR(ctx, cfg)
		if err != nil {
			return err
		}
		defer sess.Close()
		actx, cancel := context.WithCancel(ctx)
		defer cancel()

		sendErr := make(chan error, 1)
		go func() {
			for idx := 0; ; idx++ {
				chunk, ok, err := log.get(actx, idx)
				if err != nil {
					sendErr <- err
					return
				}
				if !ok {
					sendErr <- sess.CloseSend(actx)
					return
				}
				if err := sess.SendAudio(actx, chunk); err != nil {
					sendErr <- err
					cancel() // 让 Recv 尽快返回
					return
				}
				if log.overflowed() {
					a.Commit() // 超过可重放上限：放弃切换能力
				}
				if a.Committed() {
					log.trim(idx + 1) // 已提交：已发送的音频不再需要
				}
			}
		}()

		for {
			res, err := sess.Recv(actx)
			if err == io.EOF {
				return nil
			}
			if err != nil {
				select {
				case se := <-sendErr:
					if se != nil && !errors.Is(se, context.Canceled) {
						return se // 发送侧的错误更能说明原因
					}
				default:
				}
				return err
			}
			a.Commit()
			if err := emit(res); err != nil {
				return err
			}
		}
	})
}

// audioLog 可重放的音频日志：pump 写入，各次尝试按下标读取；提交后裁剪已发送部分以控制内存。
type audioLog struct {
	mu      sync.Mutex
	chunks  [][]byte
	base    int // chunks[0] 的下标
	bytes   int // 当前保留的字节数（含已裁剪前累计判断溢出）
	total   int // 累计收到的字节数
	max     int
	done    bool
	err     error
	notify  chan struct{}
	wasTrim bool
}

func newAudioLog(max int) *audioLog { return &audioLog{max: max, notify: make(chan struct{})} }

func (l *audioLog) pump(ctx context.Context, audio <-chan []byte) {
	for {
		select {
		case <-ctx.Done():
			l.finish(ctx.Err())
			return
		case c, ok := <-audio:
			if !ok {
				l.finish(nil)
				return
			}
			l.mu.Lock()
			l.chunks = append(l.chunks, c)
			l.bytes += len(c)
			l.total += len(c)
			l.broadcastLocked()
			l.mu.Unlock()
		}
	}
}

func (l *audioLog) finish(err error) {
	l.mu.Lock()
	l.done, l.err = true, err
	l.broadcastLocked()
	l.mu.Unlock()
}

func (l *audioLog) broadcastLocked() {
	close(l.notify)
	l.notify = make(chan struct{})
}

// get 返回下标 idx 的音频块；ok=false 表示音频已结束。
func (l *audioLog) get(ctx context.Context, idx int) ([]byte, bool, error) {
	for {
		l.mu.Lock()
		if idx < l.base {
			l.mu.Unlock()
			return nil, false, ErrReplayUnavailable
		}
		if i := idx - l.base; i < len(l.chunks) {
			c := l.chunks[i]
			l.mu.Unlock()
			return c, true, nil
		}
		if l.done {
			err := l.err
			l.mu.Unlock()
			if err != nil {
				return nil, false, err
			}
			return nil, false, nil
		}
		ch := l.notify
		l.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
}

func (l *audioLog) overflowed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total > l.max
}

// trim 丢弃下标小于 upTo 的音频块（提交后调用）。
func (l *audioLog) trim(upTo int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := upTo - l.base
	if n <= 0 {
		return
	}
	n = min(n, len(l.chunks))
	for _, c := range l.chunks[:n] {
		l.bytes -= len(c)
	}
	l.chunks = append([][]byte(nil), l.chunks[n:]...)
	l.base += n
	l.wasTrim = true
}

func (l *audioLog) trimmed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.wasTrim
}

// ForwardTTS 把合成请求交给路由选中的 TTS 供应商，音频逐段交给 emit。
// 第一段音频交给 emit 之前失败会切换供应商；之后的失败直接返回。
func ForwardTTS(ctx context.Context, r *Router[provider.TTS], sel Selector, req provider.TTSRequest,
	emit func(chunk []byte) error) error {
	return r.Do(ctx, sel, func(ctx context.Context, p provider.TTS, a *Attempt) error {
		st, err := p.Synthesize(ctx, req)
		if err != nil {
			return err
		}
		defer st.Close()
		for {
			chunk, err := st.Recv(ctx)
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			a.Commit()
			if err := emit(chunk); err != nil {
				return err
			}
		}
	})
}
