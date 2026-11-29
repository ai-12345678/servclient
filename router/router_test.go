package router

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/provider"
)

// ---------------------------------------------------------------------------
// 测试用供应商
// ---------------------------------------------------------------------------

type fakeASR struct {
	provider.Base
	startErr     error         // StartASR 直接失败
	failAfter    int           // 收到 N 个音频块后识别失败（0 表示不失败）
	failErr      error         // 失败时返回的错误
	resultsAfter int           // 发出第一个结果前需收到的音频块数
	delay        time.Duration // StartASR 的延迟

	mu       sync.Mutex
	received [][]byte
	starts   int
}

func (f *fakeASR) StartASR(ctx context.Context, cfg provider.ASRConfig) (provider.ASRSession, error) {
	f.mu.Lock()
	f.starts++
	f.mu.Unlock()
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.startErr != nil {
		return nil, f.startErr
	}
	return &fakeSession{f: f, results: make(chan *provider.ASRResult, 64), done: make(chan struct{})}, nil
}

func (f *fakeASR) got() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var b strings.Builder
	for _, c := range f.received {
		b.Write(c)
	}
	return b.String()
}

type fakeSession struct {
	f       *fakeASR
	n       int
	results chan *provider.ASRResult
	done    chan struct{}
	once    sync.Once
	err     error
	mu      sync.Mutex
}

func (s *fakeSession) SendAudio(ctx context.Context, chunk []byte) error {
	s.f.mu.Lock()
	s.f.received = append(s.f.received, chunk)
	s.f.mu.Unlock()
	s.n++
	if s.f.failAfter > 0 && s.n >= s.f.failAfter {
		s.mu.Lock()
		s.err = s.f.failErr
		s.mu.Unlock()
		s.once.Do(func() { close(s.done) })
		return s.f.failErr
	}
	if s.n > s.f.resultsAfter {
		s.results <- &provider.ASRResult{Text: s.f.Name() + ":" + string(chunk), Seq: s.n}
	}
	return nil
}

func (s *fakeSession) CloseSend(ctx context.Context) error {
	s.results <- &provider.ASRResult{Text: s.f.Name() + ":final", Final: true}
	close(s.results)
	return nil
}

func (s *fakeSession) Recv(ctx context.Context) (*provider.ASRResult, error) {
	select {
	case r, ok := <-s.results:
		if !ok {
			return nil, io.EOF
		}
		return r, nil
	case <-s.done:
		s.mu.Lock()
		defer s.mu.Unlock()
		return nil, s.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *fakeSession) Close() error { return nil }

func asr(name string) *fakeASR { return &fakeASR{Base: provider.Base{ProviderName: name}} }

func feed(chunks ...string) <-chan []byte {
	ch := make(chan []byte, len(chunks))
	for _, c := range chunks {
		ch <- []byte(c)
	}
	close(ch)
	return ch
}

var errBusy = provider.Failover("x", "BUSY", errors.New("busy"))

// ---------------------------------------------------------------------------

func TestOrderPriorityWeightHealthAndLabels(t *testing.T) {
	a, b, c := asr("a"), asr("b"), asr("c")
	r, _ := New[provider.ASR](Options{},
		Route[provider.ASR]{Provider: a, Priority: 1, Labels: map[string]string{"lang": "zh"}},
		Route[provider.ASR]{Provider: b, Priority: 0, Labels: map[string]string{"lang": "zh,en"}},
		Route[provider.ASR]{Provider: c, Priority: 2, Labels: map[string]string{"lang": "en"}},
	)
	if got := strings.Join(r.Order(nil), ","); got != "b,a,c" {
		t.Fatalf("priority order: %s", got)
	}
	if got := strings.Join(r.Order(Label("lang", "en")), ","); got != "b,c" {
		t.Fatalf("label filter: %s", got)
	}
	b.Health = func() bool { return false }
	if got := strings.Join(r.Order(nil), ","); got != "a,c,b" {
		t.Fatalf("unhealthy goes last: %s", got)
	}
	r.SetEnabled("a", false)
	if got := strings.Join(r.Order(nil), ","); got != "c,b" {
		t.Fatalf("disabled excluded: %s", got)
	}
	if r.SetEnabled("nope", true) == nil {
		t.Fatal("unknown provider")
	}

	// 同优先级按权重随机
	x, y := asr("x"), asr("y")
	wr, _ := New[provider.ASR](Options{}, Route[provider.ASR]{Provider: x, Weight: 9}, Route[provider.ASR]{Provider: y, Weight: 1})
	first := map[string]int{}
	for i := 0; i < 2000; i++ {
		first[wr.Order(nil)[0]]++
	}
	if first["x"] < 1600 || first["x"] > 1950 {
		t.Fatalf("weight 9:1 → x first ~90%%, got %v", first)
	}
	if _, err := New[provider.ASR](Options{}, Route[provider.ASR]{Provider: x}, Route[provider.ASR]{Provider: x}); err == nil {
		t.Fatal("duplicate names")
	}
}

func TestDoFailoverFatalCommitAndExhausted(t *testing.T) {
	a, b, c := asr("a"), asr("b"), asr("c")
	var events []Event
	r, _ := New[provider.ASR](Options{MaxAttempts: 3, OnEvent: func(e Event) { events = append(events, e) }},
		Route[provider.ASR]{Provider: a, Priority: 0}, Route[provider.ASR]{Provider: b, Priority: 1}, Route[provider.ASR]{Provider: c, Priority: 2})
	ctx := context.Background()

	var tried []string
	err := r.Do(ctx, nil, func(ctx context.Context, p provider.ASR, at *Attempt) error {
		tried = append(tried, p.Name())
		if p.Name() == "a" {
			return govern.ErrServiceBreakerOpen // 快速失败 → 切换
		}
		return nil
	})
	if err != nil || strings.Join(tried, ",") != "a,b" || len(events) != 1 || events[0].Type != EventFailover || events[0].To != "b" {
		t.Fatalf("failover: err=%v tried=%v events=%+v", err, tried, events)
	}

	tried = nil
	fatal := provider.Fatal("a", "E_PARAM", errors.New("bad lang"))
	err = r.Do(ctx, nil, func(ctx context.Context, p provider.ASR, at *Attempt) error {
		tried = append(tried, p.Name())
		return fatal
	})
	if !errors.Is(err, fatal) || len(tried) != 1 {
		t.Fatalf("fatal must not failover: %v %v", err, tried)
	}

	tried = nil
	err = r.Do(ctx, nil, func(ctx context.Context, p provider.ASR, at *Attempt) error {
		tried = append(tried, p.Name())
		at.Commit() // 已开始输出
		return errBusy
	})
	if !errors.Is(err, errBusy) || len(tried) != 1 {
		t.Fatalf("committed attempt must not failover: %v %v", err, tried)
	}

	err = r.Do(ctx, nil, func(ctx context.Context, p provider.ASR, at *Attempt) error { return errBusy })
	var ex *ExhaustedError
	if !errors.As(err, &ex) || len(ex.Attempts) != 3 || !errors.Is(err, errBusy) {
		t.Fatalf("exhausted: %v", err)
	}
	st := r.Stats()
	if st[0].Attempts != 4 || st[0].Failovers < 2 || st[1].Successes != 1 || st[0].LastError == "" {
		t.Fatalf("stats: %+v", st)
	}
	if err := r.Do(ctx, Label("lang", "jp"), nil); !errors.Is(err, ErrNoProvider) {
		t.Fatalf("no provider: %v", err)
	}
}

func TestDoOverallTimeoutAndMaxAttempts(t *testing.T) {
	a, b, c := asr("a"), asr("b"), asr("c")
	r, _ := New[provider.ASR](Options{Timeout: 100 * time.Millisecond, MaxAttempts: 3},
		Route[provider.ASR]{Provider: a}, Route[provider.ASR]{Provider: b, Priority: 1}, Route[provider.ASR]{Provider: c, Priority: 2})
	start := time.Now()
	var tried []string
	err := r.Do(context.Background(), nil, func(ctx context.Context, p provider.ASR, at *Attempt) error {
		tried = append(tried, p.Name())
		<-ctx.Done() // 每个供应商都卡住：共享整体截止时间
		return ctx.Err()
	})
	if err == nil || time.Since(start) > 300*time.Millisecond || len(tried) != 1 {
		t.Fatalf("overall deadline shared across attempts: %v tried=%v took=%v", err, tried, time.Since(start))
	}

	r2, _ := New[provider.ASR](Options{MaxAttempts: 2}, Route[provider.ASR]{Provider: a}, Route[provider.ASR]{Provider: b, Priority: 1}, Route[provider.ASR]{Provider: c, Priority: 2})
	n := 0
	r2.Do(context.Background(), nil, func(context.Context, provider.ASR, *Attempt) error { n++; return errBusy })
	if n != 2 {
		t.Fatalf("MaxAttempts=2: tried %d", n)
	}
}

func TestForwardASRFailoverWithReplay(t *testing.T) {
	a, b := asr("a"), asr("b")
	a.failAfter, a.failErr, a.resultsAfter = 2, errBusy, 100 // a 收到第 2 块音频时失败，失败前没出结果
	r, _ := New[provider.ASR](Options{}, Route[provider.ASR]{Provider: a}, Route[provider.ASR]{Provider: b, Priority: 1})
	var out []string
	err := ForwardASR(context.Background(), r, nil, provider.ASRConfig{Language: "zh"}, feed("1", "2", "3"), ASROptions{},
		func(res *provider.ASRResult) error { out = append(out, res.Text); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if b.got() != "123" || out[0] != "b:1" || out[len(out)-1] != "b:final" {
		t.Fatalf("b should receive the full replayed audio: got=%q out=%v", b.got(), out)
	}
}

func TestForwardASRNoFailoverAfterFirstResult(t *testing.T) {
	a, b := asr("a"), asr("b")
	a.failAfter, a.failErr = 3, errBusy // 已经输出过结果后才失败
	r, _ := New[provider.ASR](Options{}, Route[provider.ASR]{Provider: a}, Route[provider.ASR]{Provider: b, Priority: 1})
	var out []string
	err := ForwardASR(context.Background(), r, nil, provider.ASRConfig{}, feed("1", "2", "3", "4"), ASROptions{},
		func(res *provider.ASRResult) error { out = append(out, res.Text); return nil })
	if !errors.Is(err, errBusy) || b.starts != 0 || len(out) == 0 {
		t.Fatalf("committed: must not switch: err=%v b.starts=%d out=%v", err, b.starts, out)
	}
}

func TestForwardASRReplayLimit(t *testing.T) {
	a, b := asr("a"), asr("b")
	a.failAfter, a.failErr, a.resultsAfter = 3, errBusy, 100
	r, _ := New[provider.ASR](Options{}, Route[provider.ASR]{Provider: a}, Route[provider.ASR]{Provider: b, Priority: 1})
	err := ForwardASR(context.Background(), r, nil, provider.ASRConfig{}, feed("aaaa", "bbbb", "cccc"), ASROptions{MaxReplayBytes: 6},
		func(*provider.ASRResult) error { return nil })
	if !errors.Is(err, errBusy) || b.starts != 0 {
		t.Fatalf("audio beyond replay limit → no failover: err=%v b.starts=%d", err, b.starts)
	}
}

func TestForwardASRStartFailureFailover(t *testing.T) {
	a, b := asr("a"), asr("b")
	a.startErr = govern.ErrNoAvailableInstance
	r, _ := New[provider.ASR](Options{}, Route[provider.ASR]{Provider: a}, Route[provider.ASR]{Provider: b, Priority: 1})
	var final bool
	err := ForwardASR(context.Background(), r, nil, provider.ASRConfig{}, feed("x"), ASROptions{},
		func(res *provider.ASRResult) error { final = final || res.Final; return nil })
	if err != nil || !final || b.got() != "x" {
		t.Fatalf("start failure → next provider: %v", err)
	}
}

// ---------------------------------------------------------------------------

type fakeTTS struct {
	provider.Base
	chunks  []string
	failAt  int // 第 N 段前失败（1 表示一段都没有）
	failErr error
}

func (f *fakeTTS) Synthesize(ctx context.Context, req provider.TTSRequest) (provider.AudioStream, error) {
	return &fakeAudio{f: f}, nil
}

type fakeAudio struct {
	f *fakeTTS
	i int
}

func (a *fakeAudio) Recv(ctx context.Context) ([]byte, error) {
	a.i++
	if a.f.failAt > 0 && a.i >= a.f.failAt {
		return nil, a.f.failErr
	}
	if a.i > len(a.f.chunks) {
		return nil, io.EOF
	}
	return []byte(a.f.chunks[a.i-1]), nil
}

func (a *fakeAudio) Close() error { return nil }

func TestForwardTTS(t *testing.T) {
	a := &fakeTTS{Base: provider.Base{ProviderName: "a"}, failAt: 1, failErr: errBusy}
	b := &fakeTTS{Base: provider.Base{ProviderName: "b"}, chunks: []string{"x", "y"}}
	r, _ := New[provider.TTS](Options{}, Route[provider.TTS]{Provider: a}, Route[provider.TTS]{Provider: b, Priority: 1})
	var got string
	if err := ForwardTTS(context.Background(), r, nil, provider.TTSRequest{Text: "hi"}, func(c []byte) error { got += string(c); return nil }); err != nil || got != "xy" {
		t.Fatalf("tts failover before first chunk: %v %q", err, got)
	}
	// 已输出音频后失败：不切换
	a2 := &fakeTTS{Base: provider.Base{ProviderName: "a"}, chunks: []string{"x", "y"}, failAt: 2, failErr: errBusy}
	r2, _ := New[provider.TTS](Options{}, Route[provider.TTS]{Provider: a2}, Route[provider.TTS]{Provider: b, Priority: 1})
	got = ""
	err := ForwardTTS(context.Background(), r2, nil, provider.TTSRequest{}, func(c []byte) error { got += string(c); return nil })
	if !errors.Is(err, errBusy) || got != "x" {
		t.Fatalf("committed tts: %v %q", err, got)
	}
}
