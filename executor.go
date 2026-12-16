package mihomopool

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/http/httpguts"
)

// Request 是一次要执行的 HTTP 请求。
type Request struct {
	// Method 默认 GET。
	Method string
	// URL 必填。
	URL string
	// Header 附加请求头。
	Header map[string]string
	// Body 请求体（读一次用完，重试时自动回放）。
	Body []byte
	// Timeout 单次请求超时，默认 20s。
	Timeout time.Duration
	// Retries 失败后重试次数，默认 0（不重试）。
	Retries int
	// Filter 限定参与的节点。
	Filter NodeFilter
	// HashKey 给 StrategyHash 用；为空时用 URL。
	HashKey string
	// AllowDirect 仅在池为空或代理传输失败时允许直连。默认 false。
	AllowDirect bool
	// Tag 业务标签，原样带回结果。
	Tag string
	// SkipBody 为 true 时只读状态码不读正文。
	SkipBody bool
	// MaxBodyBytes 限制正文读取长度，默认 1 MiB。
	MaxBodyBytes int64
}

// Response 是一次执行的结果。
type Response struct {
	Tag       string
	Status    int
	Header    http.Header
	Body      []byte
	Truncated bool
	// Node 实际使用的节点名；直连兜底时为 "direct"。
	Node string
	// ProxyURL 实际使用的本地代理地址；直连为空。
	ProxyURL string
	// Attempts 一共尝试了几次。
	Attempts int
	// Duration 总耗时（含重试）。
	Duration time.Duration
	// Err 非 nil 表示本次失败。
	Err error
}

// OK 判断是否成功。
func (r *Response) OK() bool {
	return r.Err == nil && r.Status >= 200 && r.Status < 400
}

// ExecutorConfig 是执行器的可调项。
type ExecutorConfig struct {
	// Workers 并发 worker 数，默认 32。
	Workers int
	// PerNode 单节点最大在飞请求数，默认 4（负数表示不限）。
	PerNode int
	// Queue 任务缓冲长度，默认 Workers*4。
	// 空闲时通过 Configure 调整。
	Queue int
	// DefaultTimeout 单个请求的默认超时，默认 20s。
	DefaultTimeout time.Duration
	// RetryBackoff 重试前的等待基数，第 n 次等 n*Backoff，默认 100ms。
	RetryBackoff time.Duration
	// Transport 自定义传输层；为空时按每个代理独立建 Transport。
	Transport func(proxyURL string) http.RoundTripper
}

func (c *ExecutorConfig) normalize() {
	if c.Workers <= 0 {
		c.Workers = 32
	}
	if c.PerNode < 0 {
		c.PerNode = 0
	} else if c.PerNode == 0 {
		c.PerNode = 4
	}
	if c.Queue <= 0 {
		c.Queue = c.Workers * 4
	}
	if c.DefaultTimeout <= 0 {
		c.DefaultTimeout = 20 * time.Second
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = 100 * time.Millisecond
	}
}

// Executor 的所有入口共用 Workers 个执行名额。mu 的读锁保护一次投递，
// Configure/Close 持写锁更换或关闭队列。worker 不依赖 mu 或业务回调。
type Executor struct {
	pool  *Pool
	cfg   atomic.Pointer[ExecutorConfig]
	quota *quotaTracker
	trMu  sync.RWMutex
	trs   map[string]http.RoundTripper

	mu          sync.RWMutex
	jobs        chan *task
	wake        chan struct{}        // 每个排队任务一个通知，通知不等于出队
	slots       chan context.Context // worker 与同步快速路径共用的执行名额
	cancelSlots []context.CancelFunc
	wg          sync.WaitGroup
	pending     atomic.Int64 // 已投递但尚未处理完的任务（含等待名额及退避）
	life        context.Context
	cancel      context.CancelFunc
	closeOnce   sync.Once

	inflight, peak, retries, completed, queueNanos atomic.Int64
	failures                                       [7]atomic.Int64
}

type task struct {
	req        *Request
	ctx        context.Context
	out        chan<- *Response
	queued     time.Time
	single     bool
	stopQueued func() bool
}

var errExecutorClosed = errors.New("mihomo-pool: Executor 已关闭")

func newExecutor(p *Pool) *Executor {
	life, cancel := context.WithCancel(context.Background())
	e := &Executor{pool: p, quota: newQuotaTracker(), life: life, cancel: cancel}
	e.Configure(ExecutorConfig{})
	return e
}

// Configure 仅在空闲时切换队列、worker 和传输层。正在提交、排队和重试也算忙。
func (e *Executor) Configure(cfg ExecutorConfig) {
	cfg.normalize()
	// 不阻塞正在提交的任务。若仅有 Stats 读锁，下一次空闲配置仍可生效。
	if !e.mu.TryLock() {
		return
	}
	if e.life.Err() != nil || e.pending.Load() != 0 {
		e.mu.Unlock()
		return
	}
	if e.jobs != nil {
		close(e.wake)
		close(e.jobs)
		e.wg.Wait()
	}
	old := e.detachTransports()
	e.cfg.Store(&cfg)
	e.jobs = make(chan *task, cfg.Queue)
	e.wake = make(chan struct{}, cfg.Queue)
	// 每个名额拥有独立的关闭上下文，避免所有请求同时操作同一个父上下文的子表。
	for _, cancel := range e.cancelSlots {
		cancel()
	}
	e.cancelSlots = make([]context.CancelFunc, cfg.Workers)
	e.slots = make(chan context.Context, cfg.Workers)
	for i := range e.cancelSlots {
		slot, cancel := context.WithCancel(e.life)
		e.cancelSlots[i] = cancel
		e.slots <- slot
	}
	e.startLocked()
	e.mu.Unlock()
	closeTransports(old)
}

// Start 保留兼容性，构造时已启动；Close 后不可重启。
func (e *Executor) Start() {
	// newExecutor 同步启动 worker；重复 Start（包括 Close 之后）均幂等。
}

func (e *Executor) startLocked() {
	workers := e.cfg.Load().Workers
	e.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go e.worker(e.jobs)
	}
}

func (e *Executor) worker(jobs <-chan *task) {
	defer e.wg.Done()
	// 先取通知，再等执行名额，最后才从 jobs 出队。所有 worker 都在等
	// 内联调用归还名额时，队列容量仍精确等于 Queue，不藏额外的待执行任务。
	for range e.wake {
		slot := <-e.slots
		t := <-jobs
		e.queueNanos.Add(int64(time.Since(t.queued)))
		if t.stopQueued != nil && !t.stopQueued() {
			// 排队时已取消，结果由取消回调交付；不再读取请求内容。
			e.record(&Response{Err: t.ctx.Err()})
			e.slots <- slot
			e.pending.Add(-1)
			continue
		}
		r := e.executeWithContext(t.ctx, t.req, slot)
		e.record(r)
		e.slots <- slot
		e.pending.Add(-1)
		// 单发有独占缓冲；批量共享缓冲容量覆盖整个提交窗口。
		t.out <- r
		if t.single {
			close(t.out)
		}
	}
}

// Close 先唤醒投递者、名额等待者和正在传输的请求，再关闭队列。
// worker 逐个结清已接收的单发任务，无需等待 RunAsync 的消费者。
func (e *Executor) Close() {
	e.closeOnce.Do(func() {
		e.cancel()
		e.mu.Lock()
		close(e.wake)
		close(e.jobs)
		e.mu.Unlock()
		e.wg.Wait()
		e.clearTransports()
	})
}

// clearTransports 先摘除旧缓存，再在锁外释放连接。路由切换时由调用方持有 routeMu 写锁。
func (e *Executor) clearTransports() { closeTransports(e.detachTransports()) }
func (e *Executor) detachTransports() map[string]http.RoundTripper {
	e.trMu.Lock()
	old := e.trs
	e.trs = make(map[string]http.RoundTripper)
	e.trMu.Unlock()
	return old
}
func closeTransports(old map[string]http.RoundTripper) {
	for _, tr := range old {
		if c, ok := tr.(interface{ CloseIdleConnections() }); ok {
			c.CloseIdleConnections()
		}
	}
}

func (e *Executor) stopped(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.life.Err() != nil {
		return errExecutorClosed
	}
	return nil
}

// offer 同时监听空闲队列和已完成任务，避免队列满时阻塞回调。
// t 为 nil 表示窗口已满或已提交全部任务，只收不发。
func (e *Executor) offer(ctx context.Context, t *task, ready <-chan *Response) (*Response, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if err := e.stopped(ctx); err != nil {
		return nil, err
	}
	var jobs chan *task
	if t != nil {
		jobs = e.jobs
		e.pending.Add(1)
	}
	var r *Response
	var err error
	select {
	case jobs <- t:
		// wake 的容量和 jobs 相同，每次出队之前都必先取走一个通知。
		e.wake <- struct{}{}
		return nil, nil
	case r = <-ready:
	case <-ctx.Done():
		err = ctx.Err()
	case <-e.life.Done():
		err = errExecutorClosed
	}
	if t != nil {
		e.pending.Add(-1)
	}
	return r, err
}

// tryInline 仅在没有已排队的请求且有空闲名额时借用调用方 goroutine。
// 在读锁内登记生命周期，随后即可释放读锁；关闭和重配会等到调用退出。
func (e *Executor) tryInline() context.Context {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.life.Err() != nil || len(e.jobs) != 0 {
		return nil
	}
	select {
	case slot := <-e.slots:
		// 名额获取过程中有任务入队时，优先让已排队任务执行。
		if len(e.jobs) != 0 {
			e.slots <- slot
			return nil
		}
		e.pending.Add(1)
		e.wg.Add(1)
		return slot
	default:
		return nil
	}
}

// Do 与异步入口共用并发上限，繁忙时走相同的有界队列。
func (e *Executor) Do(ctx context.Context, req *Request) *Response {
	if ctx == nil {
		ctx = context.Background()
	}
	if slot := e.tryInline(); slot != nil {
		defer func() { e.slots <- slot; e.pending.Add(-1); e.wg.Done() }()
		r := e.executeWithContext(ctx, req, slot)
		e.record(r)
		return r
	}
	out, err := e.Submit(ctx, req)
	if err != nil {
		r := &Response{Err: err}
		if req != nil {
			r.Tag = req.Tag
		}
		return r
	}
	return <-out
}

// Submit 返回缓冲 1 的结果通道，始终交付一个终态后关闭。
func (e *Executor) Submit(ctx context.Context, req *Request) (<-chan *Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	out := make(chan *Response, 1)
	t := &task{ctx: ctx, req: req, queued: time.Now(), out: out, single: true}
	if ctx.Done() != nil {
		var tag string
		if req != nil {
			tag = req.Tag
		}
		t.stopQueued = context.AfterFunc(ctx, func() { out <- &Response{Tag: tag, Err: ctx.Err()}; close(out) })
	}
	if _, err := e.offer(ctx, t, nil); err != nil {
		if t.stopQueued != nil {
			t.stopQueued()
		}
		return nil, err
	}
	return out, nil
}

// ForEach 在调用方 goroutine 按完成顺序串行回调。未收结果数始终不超过
// Workers + min(Queue, Workers)。回调慢时只阻塞这个批次，不占住 worker。
func (e *Executor) ForEach(ctx context.Context, reqs []*Request, fn func(*Response)) error {
	if len(reqs) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.stopped(ctx); err != nil {
		return err
	}
	cfg := e.cfg.Load()
	ready := make(chan *Response, min(len(reqs), cfg.Workers+min(cfg.Queue, cfg.Workers)))
	var next *task
	pending := 0
	for len(reqs) > 0 || next != nil || pending > 0 {
		if err := e.stopped(ctx); err != nil {
			return err
		}
		if next == nil && pending < cap(ready) && len(reqs) > 0 {
			req := reqs[0]
			reqs = reqs[1:]
			if req == nil {
				continue
			}
			next = &task{req: req, ctx: ctx, out: ready, queued: time.Now()}
		}
		r, err := e.offer(ctx, next, ready)
		if err != nil {
			return err
		}
		if r == nil {
			pending++
			next = nil
			continue
		}
		pending--
		if err := e.stopped(ctx); err != nil {
			return err
		}
		if fn != nil {
			fn(r)
		}
	}
	return e.stopped(ctx)
}

// RunAsync 用一个协调 goroutine 转交完成结果。提前停止消费时应取消 ctx。
func (e *Executor) RunAsync(ctx context.Context, reqs []*Request) (<-chan *Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.stopped(ctx); err != nil {
		return nil, err
	}
	out := make(chan *Response, min(len(reqs), e.cfg.Load().Workers))
	go func() {
		defer close(out)
		_ = e.ForEach(ctx, reqs, func(r *Response) {
			select {
			case out <- r:
			case <-ctx.Done():
			case <-e.life.Done():
			}
		})
	}()
	return out, nil
}

var (
	errBodyRead       = errors.New("mihomo-pool: 读响应失败")
	errInvalidRequest = errors.New("mihomo-pool: 请求无效")
	errTransmission   = errors.New("mihomo-pool: 传输失败")
	errNoRoute        = errors.New("mihomo-pool: 没有可用的独立代理节点")
)

func validEndpoint(u *url.URL) bool {
	if u.Hostname() == "" || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		return err == nil && n != 0
	}
	return true
}

// 在任何代理记账或直连决策之前校验参数。每轮复制请求和重置正文，
// 使重试既能重放 body 又不会携带上一轮的重定向状态。
func prepareRequest(req *Request) (*http.Request, error) {
	if req == nil || strings.TrimSpace(req.URL) == "" {
		return nil, fmt.Errorf("%w: URL 为空", errInvalidRequest)
	}
	var body io.Reader
	if len(req.Body) > 0 {
		body = bytes.NewReader(req.Body)
	}
	r, err := http.NewRequest(req.Method, req.URL, body)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errInvalidRequest, err)
	}
	if !validEndpoint(r.URL) || r.URL.Scheme != "http" && r.URL.Scheme != "https" {
		return nil, fmt.Errorf("%w: 需要完整的 HTTP(S) URL", errInvalidRequest)
	}
	for k, v := range req.Header {
		if !httpguts.ValidHeaderFieldName(k) || !httpguts.ValidHeaderFieldValue(v) {
			return nil, fmt.Errorf("%w: 请求头非法", errInvalidRequest)
		}
		r.Header.Set(k, v)
	}
	if r.Header.Get("User-Agent") == "" {
		r.Header.Set("User-Agent", "mihomo-pool/1.0")
	}
	if r.Header.Get("Accept") == "" {
		r.Header.Set("Accept", "*/*")
	}
	return r, nil
}

func (e *Executor) executeWithContext(ctx context.Context, req *Request, slot context.Context) (resp *Response) {
	start := time.Now()
	resp = &Response{}
	defer func() { resp.Duration = time.Since(start) }()
	if req != nil {
		resp.Tag = req.Tag
	}
	if err := e.stopped(ctx); err != nil {
		resp.Err = err
		return
	}
	base, err := prepareRequest(req)
	if err != nil {
		resp.Err = err
		return
	}
	cfg := e.cfg.Load()
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = cfg.DefaultTimeout
	}
	key := req.HashKey
	if key == "" {
		key = req.URL
	}
	var tried map[string]bool
	var direct, receivedHTTP bool
	for {
		// 这里仅在读锁下取得最新节点；满载、竞争失败或等待重试时不持锁。
		n, err := e.route(ctx, req, key, tried, direct)
		if err != nil {
			resp.Err = err
			return
		}
		if n == nil {
			direct = true
			resp.Node = "direct"
			resp.ProxyURL = ""
		} else {
			resp.Node = n.Name
			resp.ProxyURL = n.ProxyURL
			if resp.Attempts > 0 {
				e.retries.Add(1)
			}
		}
		resp.Attempts++
		out, err := e.roundTrip(ctx, resp.ProxyURL, base, req, timeout, slot)
		if stopped := e.stopped(ctx); stopped != nil {
			err = stopped
		}
		gateway := err == nil && (out.Status == http.StatusBadGateway || out.Status == http.StatusGatewayTimeout)
		transportErr := errors.Is(err, errTransmission) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
		if n != nil {
			stats := n.runtimeStats()
			switch {
			case gateway || transportErr:
				stats.failCount.Add(1)
				stats.lastFail.Store(time.Now().UnixNano())
			case err == nil:
				stats.okCount.Add(1)
				stats.failCount.Store(0)
				stats.lastFail.Store(0)
			}
			e.quota.releaseNode(n)
		}
		e.pool.routeMu.RUnlock()
		if err == nil {
			receivedHTTP = true
			// HTTP 状态从不触发直连。保留 5xx 的节点间重试，只有网关故障计罚。
			if direct || out.Status < 500 || resp.Attempts > req.Retries {
				out.Tag = resp.Tag
				out.Attempts = resp.Attempts
				out.Node = resp.Node
				out.ProxyURL = resp.ProxyURL
				return out
			}
		} else {
			if direct || !transportErr {
				resp.Err = err
				return
			}
			if resp.Attempts > req.Retries {
				if req.AllowDirect && !receivedHTTP {
					direct = true
					continue
				}
				resp.Err = err
				return
			}
		}
		if tried == nil {
			tried = make(map[string]bool)
		}
		tried[n.Name] = true
		if err := e.wait(ctx, nil, time.Duration(resp.Attempts)*cfg.RetryBackoff); err != nil {
			resp.Err = err
			return
		}
	}
}

func (e *Executor) wait(ctx context.Context, available <-chan struct{}, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-available:
		return nil
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-e.life.Done():
		return errExecutorClosed
	}
}

// route 成功时把 routeMu 读锁交给调用者；仅明确授权的直连返回 nil 节点。
// 筛选不匹配、路由未就绪、代理配置错误以及名额不足均不能当成空池。
func (e *Executor) route(ctx context.Context, req *Request, key string, tried map[string]bool, direct bool) (*Node, error) {
	p := e.pool
	for {
		if err := e.stopped(ctx); err != nil {
			return nil, err
		}
		if !p.routeMu.TryRLock() {
			if err := e.wait(ctx, nil, time.Millisecond); err != nil {
				return nil, err
			}
			continue
		}
		if err := p.checkRoute(); err != nil {
			p.routeMu.RUnlock()
			return nil, err
		}
		if direct {
			return nil, nil
		}
		all := p.nodes.All()
		if len(all) == 0 && req.AllowDirect && len(tried) == 0 {
			return nil, nil
		}
		nodes := all[:0]
		for _, n := range all {
			if n != nil && strings.TrimSpace(n.ProxyURL) != "" && req.Filter.Match(n) && n.Healthy() {
				nodes = append(nodes, n)
			}
		}
		if len(nodes) == 0 {
			p.routeMu.RUnlock()
			return nil, errNoRoute
		}
		n, available, err := e.quota.reserve(nodes, e.cfg.Load().PerNode, p.disp.Load(), key, tried)
		if n != nil {
			return n, nil
		}
		p.routeMu.RUnlock()
		if err != nil {
			return nil, err
		}
		// 通知使常规释放立即可见；定时重查也能感知新增节点和路由变更。
		if available != nil {
			if err := e.wait(ctx, available, 50*time.Millisecond); err != nil {
				return nil, err
			}
		}
	}
}

// 只把真正来自 RoundTripper 的失败标为传输错误。重定向策略、请求
// 校验和收到响应后的读错误都不能让请求换成直连重发。
type observedTransport struct {
	http.RoundTripper
	received, failed bool
}

func (t *observedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(r)
	t.received = t.received || resp != nil
	t.failed = err != nil
	return resp, err
}

func (e *Executor) roundTrip(ctx context.Context, proxy string, base *http.Request, req *Request, timeout time.Duration, slot context.Context) (*Response, error) {
	tr, err := e.transport(proxy)
	if err != nil {
		return nil, err
	}
	if err = e.stopped(ctx); err != nil {
		return nil, err
	}
	// Background 无用户值或截止时间，可直接继承执行器生命周期。
	parent := ctx
	if ctx == context.Background() {
		parent = slot
	}
	reqCtx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	if parent != slot {
		stop := context.AfterFunc(slot, cancel)
		defer stop()
	}
	r := base.WithContext(reqCtx)
	if base.GetBody != nil {
		r.Body, err = base.GetBody()
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errInvalidRequest, err)
		}
	}
	cur := e.inflight.Add(1)
	defer e.inflight.Add(-1)
	for peak := e.peak.Load(); cur > peak; peak = e.peak.Load() {
		if e.peak.CompareAndSwap(peak, cur) {
			break
		}
	}
	observed := &observedTransport{RoundTripper: tr}
	client := http.Client{Transport: observed}
	resp, err := client.Do(r)
	if err != nil {
		if observed.failed && !observed.received {
			return nil, fmt.Errorf("%w: %w", errTransmission, err)
		}
		return nil, fmt.Errorf("%w: %w", errInvalidRequest, err)
	}
	defer resp.Body.Close()
	out := &Response{Status: resp.StatusCode, Header: resp.Header}
	if req.SkipBody {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return out, nil
	}
	limit := req.MaxBodyBytes
	if limit <= 0 {
		limit = 1 << 20
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, min(limit, int64(1<<63-2))+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errBodyRead, err)
	}
	if int64(len(b)) > limit {
		b = b[:limit]
		out.Truncated = true
	}
	out.Body = b
	return out, nil
}

// transport 按代理地址拿一个缓存的 RoundTripper。
//
// 每个本地端口在 mihomo 里对应固定出站，所以按代理地址缓存是安全的：
// 同一个端口永远走同一个节点。直连（空串）用无代理 Transport。
// cfg.Transport 返回的自定义 RoundTripper 按原样使用——它自己负责代理设置。
func (e *Executor) transport(proxyURL string) (http.RoundTripper, error) {
	e.trMu.RLock()
	if tr, ok := e.trs[proxyURL]; ok {
		e.trMu.RUnlock()
		return tr, nil
	}
	e.trMu.RUnlock()

	var u *url.URL
	if proxyURL != "" {
		var err error
		u, err = url.Parse(proxyURL)
		if err != nil || !validEndpoint(u) {
			return nil, errors.New("mihomo-pool: 代理地址无效")
		}
		switch u.Scheme {
		case "http", "https", "socks5", "socks5h":
		default:
			return nil, fmt.Errorf("mihomo-pool: 不支持的代理协议 %q", u.Scheme)
		}
	}
	var rt http.RoundTripper
	if cfg := e.cfg.Load(); cfg.Transport != nil {
		rt = cfg.Transport(proxyURL)
	}
	if rt == nil {
		tr := defaultTransport()
		if u != nil {
			tr.Proxy = http.ProxyURL(u)
		}
		rt = tr
	}

	e.trMu.Lock()
	if old, ok := e.trs[proxyURL]; ok {
		e.trMu.Unlock()
		if t, ok := rt.(*http.Transport); ok {
			t.CloseIdleConnections()
		}
		return old, nil
	}
	e.trs[proxyURL] = rt
	e.trMu.Unlock()
	return rt, nil
}

// defaultTransport 返回一个适合高并发的 Transport。
func defaultTransport() *http.Transport {
	return &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		DisableCompression:    false,
		DisableKeepAlives:     false,
	}
}

// Stats 是执行器快照。除当前量外，计数均从创建执行器开始累计。
type Stats struct {
	Workers       int
	QueueCapacity int
	Queue         int64
	Inflight      int64
	PeakInflight  int64
	Retries       int64 // 实际发出的代理重试，不含 direct
	Completed     int64
	QueueTime     time.Duration    // 累计等待 worker 的时间，含入队背压
	Errors        map[string]int64 // 已完成任务的最终错误，每个任务至多计一次
}

var errorKinds = [...]string{"canceled", "timeout", "route", "request", "transport", "http", "closed"}

func (e *Executor) record(r *Response) {
	e.completed.Add(1)
	if r.Err == nil {
		if r.Status >= 400 {
			e.failures[5].Add(1)
		}
		return
	}
	kind := 2
	switch {
	case errors.Is(r.Err, errExecutorClosed):
		kind = 6
	case errors.Is(r.Err, context.Canceled):
		kind = 0
	case errors.Is(r.Err, context.DeadlineExceeded):
		kind = 1
	case errors.Is(r.Err, errInvalidRequest):
		kind = 3
	case errors.Is(r.Err, errTransmission), errors.Is(r.Err, errBodyRead):
		kind = 4
	}
	e.failures[kind].Add(1)
}

func (e *Executor) Stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	s := Stats{Workers: e.cfg.Load().Workers, QueueCapacity: cap(e.jobs), Queue: int64(len(e.jobs)), Inflight: e.inflight.Load(), PeakInflight: e.peak.Load(), Completed: e.completed.Load(), Retries: e.retries.Load(), QueueTime: time.Duration(e.queueNanos.Load()), Errors: make(map[string]int64, len(errorKinds))}
	for i, k := range errorKinds {
		s.Errors[k] = e.failures[i].Load()
	}
	return s
}
