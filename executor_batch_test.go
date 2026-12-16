package mihomopool

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const executorURL = "https://executor.invalid/"
const executorProxy = "http://127.0.0.1:11111"

type executorStub func(*http.Request) (*http.Response, error)

func (f executorStub) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func executorReply(code int) (*http.Response, error) {
	return &http.Response{StatusCode: code, Body: http.NoBody}, nil
}
func stubExecutor(t *testing.T, nodes []*Node, cfg ExecutorConfig, fn func(string, *http.Request) (*http.Response, error)) *Executor {
	t.Helper()
	p := newTestPool(t, nodes, StrategyLeastInflight)
	cfg.Transport = func(proxy string) http.RoundTripper {
		return executorStub(func(r *http.Request) (*http.Response, error) { return fn(proxy, r) })
	}
	p.exec.Configure(cfg)
	return p.exec
}
func recvExecutor[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("executor stalled")
	}
	panic("unreachable")
}

func TestExecutorWindowOrderAndCancellation(t *testing.T) {
	for _, async := range []bool{true, false} {
		t.Run(map[bool]string{true: "async", false: "callback"}[async], func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			started := make(chan struct{})
			var calls atomic.Int64
			e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 2, Queue: 1}, func(_ string, r *http.Request) (*http.Response, error) {
				calls.Add(1)
				if r.URL.Path == "/slow" {
					close(started)
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				select {
				case <-started:
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
				return executorReply(204)
			})
			reqs := make([]*Request, 10000)
			reqs[0] = &Request{URL: executorURL + "slow", Tag: "slow"}
			for i := 2; i < len(reqs); i++ {
				reqs[i] = &Request{URL: executorURL, Tag: "fast"}
			}
			if async {
				out, err := e.RunAsync(ctx, reqs)
				if err != nil || cap(out) > 4 {
					t.Fatalf("unbounded stream: cap %d, %v", cap(out), err)
				}
				if r := recvExecutor(t, out); r == nil || r.Tag != "fast" {
					t.Fatalf("head-of-line blocking: %+v", r)
				}
				cancel()
				for recvExecutor(t, out) != nil {
				}
			} else {
				done := make(chan error, 1)
				go func() {
					done <- e.ForEach(ctx, reqs, func(r *Response) {
						if r.Tag != "fast" {
							t.Errorf("wrong order: %+v", r)
						}
						cancel()
					})
				}()
				if err := recvExecutor(t, done); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
			}
			e.Close()
			if n := calls.Load(); n > 10 {
				t.Fatalf("ran %d requests despite bounded window", n)
			}
		})
	}
}

func TestExecutorSharedQueueClose(t *testing.T) {
	entered := make(chan struct{}, 8)
	e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 1, Queue: 1}, func(_ string, r *http.Request) (*http.Response, error) {
		entered <- struct{}{}
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	req := &Request{URL: executorURL, AllowDirect: true}
	first, err := e.Submit(nil, req)
	if err != nil {
		t.Fatal(err)
	}
	recvExecutor(t, entered)
	second, err := e.Submit(nil, req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := e.Submit(ctx, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("admission: %v", err)
	}
	done := make(chan *Response, 1)
	go func() { done <- e.Do(nil, req) }()
	out, err := e.RunAsync(nil, []*Request{req, req})
	if err != nil {
		t.Fatal(err)
	}
	cb := make(chan error, 1)
	go func() { cb <- e.ForEach(nil, []*Request{req}, nil) }()
	if s := e.Stats(); s.Workers != 1 || s.QueueCapacity != 1 || s.Queue != 1 || s.Inflight != 1 {
		t.Fatalf("stats: %+v", s)
	}
	closed := make(chan struct{})
	go func() { e.Close(); close(closed) }()
	recvExecutor(t, closed)
	for _, ch := range []<-chan *Response{first, second, done} {
		if r := recvExecutor(t, ch); r == nil || r.Err == nil {
			t.Fatalf("missing terminal response: %+v", r)
		}
	}
	if err := recvExecutor(t, cb); err == nil {
		t.Fatal("callback was not canceled")
	}
	for recvExecutor(t, out) != nil {
	}
	if len(entered) > 0 {
		t.Fatal("worker limit bypassed")
	}
	if s := e.Stats(); s.Inflight != 0 || s.Queue != 0 || s.PeakInflight != 1 || s.QueueTime <= 0 {
		t.Fatalf("final stats: %+v", s)
	}
}

func TestExecutorNodeCapacityAndQuota(t *testing.T) {
	n := proxyNode("a", executorProxy)
	n.Subscription = "s"
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	e := stubExecutor(t, []*Node{n}, ExecutorConfig{Workers: 8, Queue: 12, PerNode: 2}, func(proxy string, r *http.Request) (*http.Response, error) {
		if proxy == "" {
			t.Error("capacity triggered direct")
		}
		entered <- struct{}{}
		select {
		case <-release:
			return executorReply(200)
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	})
	e.pool.SetQuota("s", 0.2)
	req := &Request{URL: executorURL, AllowDirect: true}
	one, _ := e.Submit(nil, req)
	two, _ := e.Submit(nil, req)
	recvExecutor(t, entered)
	recvExecutor(t, entered)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if r := e.Do(ctx, req); !errors.Is(r.Err, context.DeadlineExceeded) || r.Attempts != 0 {
		t.Fatalf("capacity: %+v", r)
	}
	e.quota.mu.Lock()
	total := e.quota.total
	e.quota.mu.Unlock()
	if total != 2 || n.Inflight() != 2 || len(entered) > 0 {
		t.Fatalf("accounting: total=%d inflight=%d", total, n.Inflight())
	}
	e.quota.Release("absent")
	if got := e.pool.QuotaSnapshot()["s"]; got != 1 {
		t.Fatalf("unmatched release skewed quota: %v", got)
	}
	three, _ := e.Submit(nil, req)
	close(release)
	for _, ch := range []<-chan *Response{one, two, three} {
		if r := recvExecutor(t, ch); !r.OK() || r.Node != "a" || r.Attempts != 1 {
			t.Fatalf("waiting request: %+v", r)
		}
	}
	if s := e.Stats(); s.PeakInflight != 2 || s.Inflight != 0 || len(e.pool.QuotaSnapshot()) != 0 || n.Inflight() != 0 {
		t.Fatalf("leak: %+v", s)
	}
}

func TestExecutorDirectPolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		proxy  string
		code   int
		change func(*Request)
	}{
		{"empty", "", 0, nil}, {"whitespace", "  ", 0, nil}, {"badProxy", "ftp://127.0.0.1:1", 0, nil},
		{"badPort", "http://127.0.0.1:65536", 0, nil},
		{"badMethod", executorProxy, 0, func(r *Request) { r.Method = "bad method" }},
		{"badURL", executorProxy, 0, func(r *Request) { r.URL = "relative" }},
		{"badHeader", executorProxy, 0, func(r *Request) { r.Header = map[string]string{"X-Test": "bad\nvalue"} }},
		{"filter", executorProxy, 0, func(r *Request) { r.Filter.NamePrefix = "missing" }},
		{"business", executorProxy, 429, nil}, {"server", executorProxy, 500, nil}, {"gateway", executorProxy, 502, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := proxyNode("a", tc.proxy)
			var calls atomic.Int64
			e := stubExecutor(t, []*Node{n}, ExecutorConfig{Workers: 1, RetryBackoff: time.Millisecond}, func(proxy string, _ *http.Request) (*http.Response, error) {
				if proxy == "" {
					t.Error("unexpected direct")
				}
				calls.Add(1)
				return executorReply(tc.code)
			})
			req := &Request{URL: executorURL, AllowDirect: true, Retries: 1}
			if tc.change != nil {
				tc.change(req)
			}
			r := e.Do(nil, req)
			if tc.code == 0 && (r.Err == nil || calls.Load() != 0) || tc.code != 0 && r.Status != tc.code || r.Node == "direct" {
				t.Fatalf("policy: %+v, calls=%d", r, calls.Load())
			}
			if tc.code != 502 && n.runtimeStats().failCount.Load() != 0 {
				t.Fatalf("penalized: %+v", r)
			}
		})
	}
}

func TestExecutorRetryAndDirect(t *testing.T) {
	a, b := proxyNode("a", executorProxy), proxyNode("b", "http://127.0.0.1:11112")
	b.DelayMS = 2500
	var routes []string
	e := stubExecutor(t, []*Node{a, b}, ExecutorConfig{Workers: 1, RetryBackoff: time.Millisecond}, func(proxy string, r *http.Request) (*http.Response, error) {
		routes = append(routes, proxy)
		data, err := io.ReadAll(r.Body)
		if err != nil || string(data) != "body" {
			t.Errorf("replay: %q %v", data, err)
		}
		if proxy != "" {
			return nil, io.ErrUnexpectedEOF
		}
		return executorReply(200)
	})
	if err := e.pool.SetStrategy(StrategyLowestLatency); err != nil {
		t.Fatal(err)
	}
	r := e.Do(nil, &Request{URL: executorURL, Method: "POST", Body: []byte("body"), Retries: 1, AllowDirect: true})
	if !r.OK() || r.Node != "direct" || r.Attempts != 3 || len(routes) != 3 || routes[0] != a.ProxyURL || routes[1] != b.ProxyURL || routes[2] != "" {
		t.Fatalf("routes=%v r=%+v", routes, r)
	}
	if s := e.Stats(); s.Retries != 1 || s.Completed != 1 {
		t.Fatalf("stats: %+v", s)
	}
}

func TestExecutorCancelDoesNotPenalize(t *testing.T) {
	n := proxyNode("a", executorProxy)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := stubExecutor(t, []*Node{n}, ExecutorConfig{Workers: 1}, func(_ string, _ *http.Request) (*http.Response, error) { cancel(); return nil, io.ErrUnexpectedEOF })
	r := e.Do(ctx, &Request{URL: executorURL, AllowDirect: true, Retries: 2})
	if !errors.Is(r.Err, context.Canceled) || r.Attempts != 1 || n.runtimeStats().failCount.Load() != 0 || e.Stats().Errors["canceled"] != 1 {
		t.Fatalf("cancel: %+v stats: %+v", r, e.Stats())
	}
}

func TestExecutorRouteChangeDuringBackoff(t *testing.T) {
	a, b := proxyNode("a", executorProxy), proxyNode("b", "http://127.0.0.1:11112")
	first := make(chan struct{})
	var once sync.Once
	e := stubExecutor(t, []*Node{a}, ExecutorConfig{Workers: 1, RetryBackoff: 100 * time.Millisecond}, func(proxy string, _ *http.Request) (*http.Response, error) {
		if proxy == a.ProxyURL {
			once.Do(func() { close(first) })
			return nil, io.ErrUnexpectedEOF
		}
		return executorReply(200)
	})
	out, _ := e.Submit(nil, &Request{URL: executorURL, Retries: 1})
	recvExecutor(t, first)
	e.pool.routeMu.Lock()
	e.pool.nodes.Replace([]*Node{b})
	e.clearTransports()
	e.pool.routeMu.Unlock()
	if r := recvExecutor(t, out); !r.OK() || r.Node != "b" {
		t.Fatalf("stale route: %+v", r)
	}
}

func TestExecutorQueuedCancellation(t *testing.T) {
	entered := make(chan struct{}, 2)
	e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 1, Queue: 1}, func(_ string, r *http.Request) (*http.Response, error) {
		entered <- struct{}{}
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	req := &Request{URL: executorURL, Tag: "q"}
	first, err := e.Submit(nil, req)
	if err != nil {
		t.Fatal(err)
	}
	recvExecutor(t, entered)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	second, err := e.Submit(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if r := recvExecutor(t, second); r == nil || r.Tag != "q" || !errors.Is(r.Err, context.Canceled) {
		t.Fatalf("queue cancel: %+v", r)
	}
	if r := recvExecutor(t, second); r != nil {
		t.Fatal("duplicate terminal response")
	}
	e.Close()
	if r := recvExecutor(t, first); r == nil || r.Err == nil || len(entered) > 0 {
		t.Fatalf("close: %+v", r)
	}
	if s := e.Stats(); s.Completed != 2 || s.Errors["canceled"] != 1 || s.Errors["closed"] != 1 {
		t.Fatalf("final stats: %+v", s)
	}
}

func TestExecutorWaitingRouteCancelable(t *testing.T) {
	e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 1}, func(_ string, r *http.Request) (*http.Response, error) {
		t.Error("crossed locked route")
		return executorReply(200)
	})
	e.pool.routeMu.Lock()
	defer e.pool.routeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	out, err := e.Submit(ctx, &Request{URL: executorURL, AllowDirect: true})
	if err != nil {
		t.Fatal(err)
	}
	if r := recvExecutor(t, out); !errors.Is(r.Err, context.DeadlineExceeded) {
		t.Fatalf("route lock deadline: %+v", r)
	}
	done := make(chan struct{})
	go func() { e.Close(); close(done) }()
	recvExecutor(t, done)
}

func TestExecutorHTTPThenTransportNoDirect(t *testing.T) {
	var calls atomic.Int64
	e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 1, RetryBackoff: time.Millisecond}, func(proxy string, r *http.Request) (*http.Response, error) {
		if proxy == "" {
			t.Error("unexpected direct")
		}
		if calls.Add(1) == 1 {
			return executorReply(500)
		}
		return nil, io.ErrUnexpectedEOF
	})
	r := e.Do(nil, &Request{URL: executorURL, Retries: 1, AllowDirect: true})
	if calls.Load() != 2 || !errors.Is(r.Err, io.ErrUnexpectedEOF) || r.Node != "a" {
		t.Fatalf("policy: %+v", r)
	}
}

func TestExecutorAbandonedBatchAndReconfigure(t *testing.T) {
	entered := make(chan struct{}, 16)
	e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 2, Queue: 1}, func(proxy string, r *http.Request) (*http.Response, error) {
		entered <- struct{}{}
		return executorReply(204)
	})
	reqs := make([]*Request, 1000)
	for i := range reqs {
		reqs[i] = &Request{URL: executorURL}
	}
	out, err := e.RunAsync(nil, reqs)
	if err != nil {
		t.Fatal(err)
	}
	// 一旦输出缓冲已满并另有一个结果，协调者即可阻塞；不能强求继续投递。
	for i := 0; i < cap(out)+1; i++ {
		recvExecutor(t, entered)
	}
	done := make(chan struct{})
	go func() { e.Close(); close(done) }()
	recvExecutor(t, done)
	for recvExecutor(t, out) != nil {
	}
	e.Start()
	e.Configure(ExecutorConfig{Workers: 9})
	if _, err := e.Submit(nil, reqs[0]); err == nil {
		t.Fatal("reopened after close")
	}
}

func TestExecutorInlineFairness(t *testing.T) {
	entered := make(chan string, 10)
	release := make(chan struct{}, 10)
	e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 1, Queue: 1}, func(proxy string, r *http.Request) (*http.Response, error) {
		entered <- r.URL.Path
		select {
		case <-release:
			return executorReply(204)
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	})
	do := func(tag string) <-chan *Response {
		done := make(chan *Response, 1)
		go func() { done <- e.Do(nil, &Request{URL: executorURL + tag}) }()
		return done
	}
	first := do("first")
	if s := recvExecutor(t, entered); s != "/first" {
		t.Fatal(s)
	}
	queued, err := e.Submit(nil, &Request{URL: executorURL + "queued"})
	if err != nil {
		t.Fatal(err)
	}
	// 即使 worker 已被唤醒，也不能把排队的任务挪到队列之外等待名额。
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := e.Submit(ctx, &Request{URL: executorURL + "overflow"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Queue bypassed: %v", err)
	}
	e.Configure(ExecutorConfig{Workers: 8, Queue: 8})
	if st := e.Stats(); st.Workers != 1 || st.Inflight != 1 || st.Queue != 1 || st.QueueCapacity != 1 {
		t.Fatalf("reconfigured busy executor: %+v", st)
	}
	later := do("later")
	release <- struct{}{}
	if s := recvExecutor(t, entered); s != "/queued" {
		t.Fatalf("queued task overtaken by %q", s)
	}
	release <- struct{}{}
	if s := recvExecutor(t, entered); s != "/later" {
		t.Fatal(s)
	}
	release <- struct{}{}
	for _, ch := range []<-chan *Response{first, queued, later} {
		if r := recvExecutor(t, ch); r == nil || !r.OK() {
			t.Fatalf("result: %+v", r)
		}
	}
	if st := e.Stats(); st.Completed != 3 || st.Inflight != 0 || st.PeakInflight != 1 {
		t.Fatalf("shared capacity: %+v", st)
	}
	e.Configure(ExecutorConfig{Workers: 2, Queue: 5})
	if st := e.Stats(); st.Workers != 2 || st.QueueCapacity != 5 {
		t.Fatalf("idle configure: %+v", st)
	}
}

func TestExecutorInlineCloseWaits(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 1, Queue: 1}, func(proxy string, r *http.Request) (*http.Response, error) {
		close(started)
		<-r.Context().Done()
		close(canceled)
		<-release
		return nil, r.Context().Err()
	})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	done := make(chan *Response, 1)
	go func() { done <- e.Do(nil, &Request{URL: executorURL}) }()
	recvExecutor(t, started)
	closed := make(chan struct{})
	go func() { e.Close(); close(closed) }()
	recvExecutor(t, canceled)
	select {
	case <-closed:
		t.Fatal("Close returned before active Do")
	default:
	}
	unblock()
	recvExecutor(t, closed)
	if r := recvExecutor(t, done); r == nil || r.Err == nil {
		t.Fatalf("expected close: %+v", r)
	}
	if st := e.Stats(); st.Inflight != 0 || st.Errors["closed"] != 1 {
		t.Fatalf("close: %+v", st)
	}
}

func TestExecutorInlineMixedWorkers(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var current, peak atomic.Int64
	e := stubExecutor(t, []*Node{proxyNode("a", executorProxy)}, ExecutorConfig{Workers: 2, Queue: 2, PerNode: 20}, func(proxy string, r *http.Request) (*http.Response, error) {
		n := current.Add(1)
		defer current.Add(-1)
		for old := peak.Load(); old < n; old = peak.Load() {
			if peak.CompareAndSwap(old, n) {
				break
			}
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return executorReply(200)
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	})
	req := &Request{URL: executorURL}
	done := make(chan *Response, 1)
	go func() { done <- e.Do(nil, req) }()
	recvExecutor(t, entered)
	second, err := e.Submit(nil, req)
	if err != nil {
		t.Fatal(err)
	}
	recvExecutor(t, entered)
	reqs := make([]*Request, 128)
	for i := range reqs {
		reqs[i] = req
	}
	async, err := e.RunAsync(nil, reqs)
	if err != nil {
		t.Fatal(err)
	}
	callback := make(chan error, 1)
	go func() { callback <- e.ForEach(nil, reqs, nil) }()
	close(release)
	if !recvExecutor(t, done).OK() || !recvExecutor(t, second).OK() {
		t.Fatal("single failed")
	}
	for i := 0; i < len(reqs); i++ {
		if r := recvExecutor(t, async); r == nil || !r.OK() {
			t.Fatalf("async: %+v", r)
		}
	}
	if err := recvExecutor(t, callback); err != nil {
		t.Fatal(err)
	}
	if st := e.Stats(); peak.Load() != 2 || st.PeakInflight != 2 || st.Completed != 258 {
		t.Fatalf("mixed peak=%d stats=%+v", peak.Load(), st)
	}
}

func TestExecutorInlineQuotaSnapshot(t *testing.T) {
	inline := proxyNode("inline", executorProxy)
	sub := proxyNode("sub", "http://127.0.0.1:11112")
	sub.Subscription = "s"
	release := make(chan struct{})
	entered := make(chan string, 4)
	e := stubExecutor(t, []*Node{sub, inline}, ExecutorConfig{Workers: 3, Queue: 2}, func(proxy string, r *http.Request) (*http.Response, error) {
		entered <- proxy
		select {
		case <-release:
			return executorReply(204)
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	})
	submit := func(name string) <-chan *Response {
		ch, err := e.Submit(nil, &Request{URL: executorURL, Filter: NodeFilter{NamePrefix: name}})
		if err != nil {
			t.Fatal(err)
		}
		return ch
	}
	first := submit("inline")
	recvExecutor(t, entered)
	e.pool.SetQuota("s", 0.5)
	second := submit("sub")
	recvExecutor(t, entered)
	if got := e.pool.QuotaSnapshot(); got[""] != 0.5 || got["s"] != 0.5 {
		t.Fatalf("half: %v", got)
	}
	third := submit("")
	if proxy := recvExecutor(t, entered); proxy != inline.ProxyURL {
		t.Fatalf("over quota: %s", proxy)
	}
	if got := e.pool.QuotaSnapshot(); got[""] != 2.0/3 || got["s"] != 1.0/3 {
		t.Fatalf("third: %v", got)
	}
	close(release)
	for _, ch := range []<-chan *Response{first, second, third} {
		if r := recvExecutor(t, ch); !r.OK() {
			t.Fatalf("request failed: %+v", r)
		}
	}
	if got := e.pool.QuotaSnapshot(); len(got) != 0 {
		t.Fatalf("after release: %v", got)
	}
}

func TestExecutorInlineConfigureRace(t *testing.T) {
	cfg := ExecutorConfig{Workers: 3, Queue: 2, PerNode: 1, Transport: func(string) http.RoundTripper {
		return executorStub(func(r *http.Request) (*http.Response, error) { return executorReply(204) })
	}}
	e := newTestPool(t, []*Node{proxyNode("inline", executorProxy)}, StrategyLeastInflight).exec
	e.Configure(cfg)
	var wg sync.WaitGroup
	for j := 0; j < 4; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				req := &Request{URL: executorURL}
				if i%2 == 0 {
					if r := e.Do(nil, req); !r.OK() {
						t.Errorf("Do: %+v", r)
						return
					}
				} else {
					out, err := e.Submit(nil, req)
					if err != nil {
						t.Error(err)
						return
					}
					if r := <-out; !r.OK() {
						t.Errorf("Submit: %+v", r)
						return
					}
				}
			}
		}()
	}
	for i := 0; i < 60; i++ {
		cfg.Queue = 1 + i%3
		e.Configure(cfg)
		e.pool.SetQuota("s", float64(i%2)*0.5)
		_ = e.Stats()
	}
	wg.Wait()
	if s := e.Stats(); s.Completed != 240 || s.PeakInflight != 1 || s.Inflight != 0 || s.Queue != 0 {
		t.Fatalf("race: %+v", s)
	}
}
