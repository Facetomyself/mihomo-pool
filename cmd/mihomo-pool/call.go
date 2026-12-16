package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	mihomopool "github.com/Facetomyself/mihomo-pool"
)

// call：单次请求。适合 shell 里一条命令搞定，或 Python 里偶尔用一次。
//
// 输出格式与 serve 的响应结构一致，便于两边共用解析代码。
func runCall(argv []string) int {
	fs := flag.NewFlagSet("call", flag.ContinueOnError)
	var cf commonFlags
	cf.bind(fs)

	var (
		method      string
		header      string
		body        string
		bodyFile    string
		timeoutMS   int
		retries     int
		tag         string
		hashKey     string
		allowDirect bool
		skipBody    bool
		maxBody     int64
		strategy    string
		noKernel    bool
		nodesFile   string
		subURL      string
		groups      string
		types       string
		namePrefix  string
		outFile     string
		pretty      bool
	)
	fs.StringVar(&method, "method", "GET", "HTTP 方法")
	fs.StringVar(&header, "header", "", `请求头，形如 "K1: V1;K2: V2"，可重复`)
	fs.StringVar(&body, "body", "", "请求体（文本）")
	fs.StringVar(&bodyFile, "body-file", "", "从文件读请求体")
	fs.IntVar(&timeoutMS, "timeout", 20000, "超时毫秒")
	fs.IntVar(&retries, "retries", 1, "重试次数")
	fs.StringVar(&tag, "tag", "", "标签，原样带回")
	fs.StringVar(&hashKey, "hash-key", "", "一致性哈希 key")
	fs.BoolVar(&allowDirect, "allow-direct", false, "无可用节点时直连兜底")
	fs.BoolVar(&skipBody, "skip-body", false, "只取状态码")
	fs.Int64Var(&maxBody, "max-body", 1<<20, "正文上限字节")
	fs.StringVar(&strategy, "strategy", string(mihomopool.StrategyLeastInflight), "分发策略")
	fs.BoolVar(&noKernel, "no-kernel", false, "连接已有内核，不启动进程")
	fs.StringVar(&nodesFile, "nodes", "", "节点 JSON 文件")
	fs.StringVar(&subURL, "sub", "", "订阅地址")
	fs.StringVar(&groups, "groups", "", "限定分组，逗号分隔")
	fs.StringVar(&types, "types", "", "限定节点类型，逗号分隔")
	fs.StringVar(&namePrefix, "name-prefix", "", "节点名前缀")
	fs.StringVar(&outFile, "o", "", "把正文写到文件（不输出 b64）")
	fs.BoolVar(&pretty, "pretty", false, "输出带缩进的 JSON")

	if err := fs.Parse(argv); err != nil {
		return 2
	}
	url := fs.Arg(0)
	if url == "" {
		return fail("缺少 URL", map[string]any{"usage": "mihomo-pool call [参数] <url>"})
	}

	subURL, err := resolveSubscription(subURL, cf.subFile)
	if err != nil {
		return fail(err.Error(), nil)
	}

	ctx, cancel := signalContext()
	defer cancel()

	opts := cf.toOptions()
	pool, err := mihomopool.New(opts)
	if err != nil {
		return fail(err.Error(), nil)
	}

	defer stopPool(pool)
	attachErr, serr := startOrAttach(ctx, pool, noKernel, subURL, nodesFile, strictAttach(opts))
	if serr != nil {
		return fail(serr.Error(), nil)
	}

	if err := pool.SetStrategy(mihomopool.Strategy(strategy)); err != nil {
		return fail(err.Error(), nil)
	}
	if attachErr != nil && !allowDirect {
		return fail("连接内核失败: "+attachErr.Error(), map[string]any{
			"hint": "加 -allow-direct 可跳过内核直连；或去掉 -no-kernel 让本进程托管内核",
		})
	}

	hdrs := parseHeaderFlag(header)

	var payload []byte
	switch {
	case bodyFile != "":
		b, rerr := os.ReadFile(bodyFile)
		if rerr != nil {
			return fail("读 body 文件失败: "+rerr.Error(), nil)
		}
		payload = b
	case body != "":
		payload = []byte(body)
	}

	req := &mihomopool.Request{
		Method:       method,
		URL:          url,
		Header:       hdrs,
		Body:         payload,
		Timeout:      time.Duration(timeoutMS) * time.Millisecond,
		Retries:      retries,
		Filter:       splitFilter(groups, types, namePrefix),
		HashKey:      hashKey,
		AllowDirect:  allowDirect,
		Tag:          tag,
		SkipBody:     skipBody,
		MaxBodyBytes: maxBody,
	}

	resp := pool.Executor().Do(ctx, req)
	out := fromLibraryResponse("", resp)

	// -o 时正文落文件，JSON 里只留长度
	if outFile != "" && len(resp.Body) > 0 {
		if werr := os.WriteFile(outFile, resp.Body, 0o644); werr != nil {
			return fail("写文件失败: "+werr.Error(), nil)
		}
		out.BodyB64 = ""
		out.Data = map[string]any{"saved_to": outFile}
	}

	writeJSON(out, pretty)
	if !out.OK {
		return 1
	}
	return 0
}

// runBatch：从 stdin 或文件读请求数组，并发跑完，输出 JSON 数组。
//
// 适合不想常驻进程、但又要并发的场景（例如 crontab 里一次跑几百个）。
func runBatch(argv []string) int {
	fs := flag.NewFlagSet("batch", flag.ContinueOnError)
	var cf commonFlags
	cf.bind(fs)

	var (
		input       string
		workers     int
		window      int
		perNode     int
		strategy    string
		timeout     int
		retries     int
		pretty      bool
		outFile     string
		noKernel    bool
		nodesFile   string
		subURL      string
		stream      bool
		allowDirect bool
	)
	fs.StringVar(&input, "i", "", "输入文件（默认 stdin）")
	fs.IntVar(&workers, "workers", 32, "并发数")
	fs.IntVar(&window, "window", 0, "流式窗口：最多保留的未输出请求数，0 跟随 workers")
	fs.IntVar(&perNode, "per-node", 4, "单节点在飞上限")
	fs.StringVar(&strategy, "strategy", string(mihomopool.StrategyLeastInflight), "分发策略")
	fs.IntVar(&timeout, "timeout", 20000, "默认超时毫秒")
	fs.IntVar(&retries, "retries", 1, "默认重试次数")
	fs.BoolVar(&pretty, "pretty", false, "输出缩进 JSON")
	fs.StringVar(&outFile, "o", "", "输出到文件（默认 stdout）")
	fs.BoolVar(&noKernel, "no-kernel", false, "连接已有内核")
	fs.StringVar(&nodesFile, "nodes", "", "节点 JSON 文件")
	fs.StringVar(&subURL, "sub", "", "订阅地址")
	fs.BoolVar(&stream, "stream", false, "边完成边输出 JSONL（不攒成数组）")
	fs.BoolVar(&allowDirect, "allow-direct", false, "默认让所有请求允许直连兜底")

	if err := fs.Parse(argv); err != nil {
		return 2
	}

	subURL, err := resolveSubscription(subURL, cf.subFile)
	if err != nil {
		return fail(err.Error(), nil)
	}

	ctx, cancel := signalContext()
	defer cancel()

	if window < 0 {
		return fail("-window 不能为负数", nil)
	}
	if window == 0 {
		window = workers
		if window <= 0 {
			window = 32
		}
	}
	// stdout 管道断开时让 Write 返回 EPIPE，确保有机会取消请求并停止内核。
	sigpipe := make(chan os.Signal, 1)
	signal.Notify(sigpipe, syscall.SIGPIPE)
	defer signal.Stop(sigpipe)

	in := os.Stdin
	if input != "" {
		f, err := os.Open(input)
		if err != nil {
			return fail("打开输入失败: "+err.Error(), nil)
		}
		defer f.Close()
		in = f
	}

	var msgs []*requestMsg
	if !stream {
		msgs, err = readBatchInput(in, timeout, retries)
		if err != nil {
			return fail(err.Error(), nil)
		}
		if len(msgs) == 0 {
			return fail("输入里没有请求", nil)
		}
		for _, m := range msgs {
			setBatchDirect(m, allowDirect)
		}
	} else if outFile != "" {
		// 流式模式打开输出时输入还未读完，不能截断同一个文件（包括硬链接）。
		if src, e := in.Stat(); e == nil && src.Mode().IsRegular() {
			if dst, e := os.Stat(outFile); e == nil && os.SameFile(src, dst) {
				return fail("流式输入和输出不能是同一文件", nil)
			}
		}
	}

	opts := cf.toOptions()
	pool, err := mihomopool.New(opts)
	if err != nil {
		return fail(err.Error(), nil)
	}
	defer stopPool(pool)
	if _, serr := startOrAttach(ctx, pool, noKernel, subURL, nodesFile, strictAttach(opts)); serr != nil {
		return fail(serr.Error(), nil)
	}

	if err := pool.SetStrategy(mihomopool.Strategy(strategy)); err != nil {
		return fail(err.Error(), nil)
	}
	pool.ConfigureExecutor(workers, perNode)

	var outf *os.File
	if outFile != "" {
		f, err := os.Create(outFile)
		if err != nil {
			return fail("创建输出失败: "+err.Error(), nil)
		}
		outf = f
	} else {
		outf = os.Stdout
	}

	var failed bool
	if stream {
		// 继承的 stdout 可能是不可轮询的阻塞 fd，Close 也未必能唤醒
		// 正在进行的系统调用。命令退出不能依赖下游恢复读取。
		type outcome struct {
			failed bool
			err    error
		}
		done := make(chan outcome, 1)
		submit := pool.Executor().Submit
		go func() {
			bad, streamErr := runBatchStream(ctx, in, outf, submit, window, timeout, retries, allowDirect)
			done <- outcome{bad, streamErr}
		}()
		select {
		case result := <-done:
			failed, err = result.failed, result.err
		case <-ctx.Done():
			err = ctx.Err()
		}
	} else {
		failed, err = runBatchCollect(ctx, pool.Executor().ForEach, msgs, outf, pretty)
	}
	if outFile != "" {
		if closeErr := outf.Close(); err == nil {
			err = closeErr
		}
	}
	if err != nil {
		// 不向 JSONL 流追加非请求记录，也不重试已断开的 stdout。
		fmt.Fprintln(os.Stderr, "mihomo-pool batch:", err)
		return 1
	}
	if failed {
		return 1
	}
	return 0
}

func setBatchDirect(m *requestMsg, allow bool) {
	if allow && m.AllowDirect == nil {
		m.AllowDirect = &allow
	}
}

func batchError(m *requestMsg, err error) *responseMsg {
	return &responseMsg{ID: m.ID, Op: "request", Kind: "err", Tag: m.Tag, Error: err.Error()}
}

type batchForEach func(context.Context, []*mihomopool.Request, func(*mihomopool.Response)) error

// 收集模式按原下标回填，不依赖用户 id 或 tag 唯一，也不依赖回调顺序。
func runBatchCollect(ctx context.Context, each batchForEach, msgs []*requestMsg, out io.Writer, pretty bool) (bool, error) {
	results := make([]*responseMsg, len(msgs))
	reqs := make([]*mihomopool.Request, 0, len(msgs))
	for i, m := range msgs {
		req, err := m.toLibraryRequest()
		if err != nil {
			results[i] = batchError(m, err)
			continue
		}
		req.Tag = strconv.Itoa(i)
		reqs = append(reqs, req)
	}
	err := each(ctx, reqs, func(resp *mihomopool.Response) {
		if resp == nil {
			return
		}
		i, e := strconv.Atoi(resp.Tag)
		if e != nil || i < 0 || i >= len(msgs) {
			return
		}
		result := fromLibraryResponse(msgs[i].ID, resp)
		result.Tag = msgs[i].Tag
		results[i] = result
	})
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	failed := false
	for i, r := range results {
		if r == nil {
			return false, fmt.Errorf("请求 #%d 缺少结果", i)
		}
		failed = failed || !r.OK
	}
	enc := json.NewEncoder(out)
	if pretty {
		enc.SetIndent("", "  ")
	}
	return failed, enc.Encode(results)
}

type batchSubmit func(context.Context, *mihomopool.Request) (<-chan *mihomopool.Response, error)

// 每个请求有独立的 Submit 回包通道，避免慢首项挡住后续结果。
func submitBatch(ctx context.Context, submit batchSubmit, m *requestMsg) *responseMsg {
	req, err := m.toLibraryRequest()
	if err != nil {
		return batchError(m, err)
	}
	ch, err := submit(ctx, req)
	if err != nil {
		return batchError(m, err)
	}
	select {
	case resp := <-ch:
		if resp == nil {
			return batchError(m, fmt.Errorf("执行器未返回结果"))
		}
		result := fromLibraryResponse(m.ID, resp)
		result.Tag = m.Tag
		return result
	case <-ctx.Done():
		return nil
	}
}

// 读、执行、写相互独立。先占窗口再读下一条，JSONL 写成功才归还名额。
// 解析中途失败时先输出已接收请求的结果，然后报告解析错误。
func runBatchStream(parent context.Context, in io.ReadCloser, out io.Writer, submit batchSubmit, window, timeout, retries int, allowDirect bool) (bool, error) {
	if window <= 0 {
		return false, fmt.Errorf("流式窗口必须为正数")
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	slots := make(chan struct{}, window)
	results := make(chan *responseMsg)
	end := make(chan error, 1)
	go func() {
		var wg sync.WaitGroup
		reserve := func() error {
			select {
			case slots <- struct{}{}:
				return ctx.Err()
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := reserve(); err != nil {
			end <- err
			return
		}
		n := 0
		err := decodeBatch(in, func(m *requestMsg) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			batchDefaults(m, n, timeout, retries)
			setBatchDirect(m, allowDirect)
			n++
			wg.Add(1)
			go func() {
				defer wg.Done()
				result := submitBatch(ctx, submit, m)
				select {
				case results <- result:
				case <-ctx.Done():
				}
			}()
			return reserve()
		})
		wg.Wait()
		if n == 0 && err == nil {
			err = fmt.Errorf("输入里没有请求")
		}
		end <- err
	}()
	enc := json.NewEncoder(out)
	failed := false
	// 某些继承的 stdin 是阻塞 fd，不能依赖 Close 立即唤醒 Read。
	// 取消时即使读端未见 EOF，主流程也不等待下一条输入。
	stop := context.AfterFunc(ctx, func() {
		if w, ok := out.(io.Closer); ok {
			_ = w.Close()
		}
		_ = in.Close()
	})
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return failed, ctx.Err()
		case err := <-end:
			if ctx.Err() != nil {
				return failed, ctx.Err()
			}
			return failed, err
		case result := <-results:
			if err := ctx.Err(); err != nil {
				return failed, err
			}
			if err := enc.Encode(result); err != nil {
				// 取消关闭管道也会让 Write 报错，优先保留真正的取消原因。
				if ctx.Err() != nil {
					return failed, ctx.Err()
				}
				cancel()
				return failed, fmt.Errorf("写输出失败: %w", err)
			}
			failed = failed || !result.OK
			<-slots
		}
	}
}

// 只探测首个非空白字节，不要求 Seek，也不等待整行数组或整个输入。
func decodeBatch(r io.Reader, yield func(*requestMsg) error) error {
	br := bufio.NewReader(r)
	for {
		b, err := br.ReadByte()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("读输入失败: %w", err)
		}
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		}
		if err := br.UnreadByte(); err != nil {
			return err
		}
		if b == '[' {
			return decodeBatchArray(br, yield)
		}
		break
	}
	sc := bufio.NewScanner(br)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	for i := 1; sc.Scan(); i++ {
		line := trimSpaceNL(sc.Text())
		if line == "" {
			continue
		}
		m := new(requestMsg)
		if line[0] == '{' {
			if err := json.Unmarshal([]byte(line), m); err != nil {
				return fmt.Errorf("第 %d 行解析失败: %w", i, err)
			}
		} else {
			m.URL = line
		}
		if err := yield(m); err != nil {
			return err
		}
	}
	return sc.Err()
}

func decodeBatchArray(r io.Reader, yield func(*requestMsg) error) error {
	d := json.NewDecoder(r)
	if _, err := d.Token(); err != nil {
		return err
	}
	for i := 1; d.More(); i++ {
		m := new(requestMsg)
		if err := d.Decode(m); err != nil {
			return fmt.Errorf("解析 JSON 数组第 %d 项失败: %w", i, err)
		}
		if err := yield(m); err != nil {
			return err
		}
	}
	if _, err := d.Token(); err != nil {
		return fmt.Errorf("JSON 数组未正确结束: %w", err)
	}
	// Decoder 可能预读了尾部；逐字节验证以免再解码任意大的第二个值。
	tail := bufio.NewReader(io.MultiReader(d.Buffered(), r))
	for {
		b, err := tail.ReadByte()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch b {
		case ' ', '\t', '\r', '\n':
		default:
			return fmt.Errorf("JSON 数组后存在多余内容")
		}
	}
}

func readBatchInput(r io.Reader, timeout, retries int) ([]*requestMsg, error) {
	var arr []requestMsg
	err := decodeBatch(r, func(m *requestMsg) error { arr = append(arr, *m); return nil })
	if err != nil {
		return nil, err
	}
	return applyBatchDefaults(arr, timeout, retries), nil
}

func batchDefaults(m *requestMsg, i, timeout, retries int) {
	if m.Op == "" {
		m.Op = "request"
	}
	if m.TimeoutMS <= 0 {
		m.TimeoutMS = timeout
	}
	if m.Retries == nil {
		m.Retries = &retries
	}
	if m.ID == "" {
		m.ID = fmt.Sprintf("#%d", i)
	}
}

// 只有收集模式维护全局 id 去重表。流式模式原样返回显式 id，不按 id 关联结果。
func applyBatchDefaults(in []requestMsg, timeout, retries int) []*requestMsg {
	out := make([]*requestMsg, 0, len(in))
	used := make(map[string]int, len(in))
	for i, m := range in {
		batchDefaults(&m, i, timeout, retries)
		base := m.ID
		if count := used[base]; count > 0 {
			for {
				count++
				m.ID = fmt.Sprintf("%s~%d", base, count)
				if used[m.ID] == 0 {
					break
				}
			}
			used[base] = count
		}
		used[m.ID] = 1
		out = append(out, &m)
	}
	return out
}

func strictAttach(opts mihomopool.Options) bool {
	return opts.ReadyFile != "" || opts.SecretFile != "" || opts.Secret != ""
}

// startOrAttach 按 noKernel 决定启动内核还是连接已有内核。
//
// noKernel 且未指定就绪文件或口令时，控制面连不上不直接报错：调用方可能就是想用
// -allow-direct 直连跑一次（例如临时抓个页面），这时应该放行，
// 让执行器把"无可用节点"交给 AllowDirect 分支处理。
func startOrAttach(ctx context.Context, pool *mihomopool.Pool, noKernel bool, subURL, nodesFile string, strict bool) (attachErr error, err error) {
	if noKernel {
		if aerr := pool.Attach(ctx); aerr != nil {
			if strict {
				return nil, fmt.Errorf("连接指定内核失败: %w", aerr)
			}
			return aerr, nil
		}
		return nil, nil
	}
	nodes, lerr := loadNodes(ctx, subURL, nodesFile, mihomopool.ParseOptions{})
	if lerr != nil {
		return nil, fmt.Errorf("加载节点失败: %w", lerr)
	}
	return nil, pool.Start(ctx, nodes, nil)
}

// stopPool 收尾。
func stopPool(pool *mihomopool.Pool) {
	sctx, sc := context.WithTimeout(context.Background(), 15*time.Second)
	defer sc()
	_ = pool.Stop(sctx)
}

// parseHeaderFlag 解析 "K1: V1;K2: V2"。
func parseHeaderFlag(s string) map[string]string {
	out := map[string]string{}
	s = trimSpaceNL(s)
	if s == "" {
		return out
	}
	for _, part := range splitOn(s, ';', '\n') {
		part = trimSpaceNL(part)
		if part == "" {
			continue
		}
		idx := indexByte(part, ':')
		if idx <= 0 {
			continue
		}
		k := trimSpaceNL(part[:idx])
		v := trimSpaceNL(part[idx+1:])
		if k != "" {
			out[k] = v
		}
	}
	return out
}

// splitFilter 把逗号分隔的筛选参数转成 NodeFilter。
func splitFilter(groups, types, prefix string) mihomopool.NodeFilter {
	return mihomopool.NodeFilter{
		Groups:     splitCSVFlag(groups),
		Types:      splitCSVFlag(types),
		NamePrefix: prefix,
	}
}

// splitCSVFlag 按逗号切分并去空。
func splitCSVFlag(s string) []string {
	s = trimSpaceNL(s)
	if s == "" {
		return nil
	}
	var out []string
	for _, p := range splitOn(s, ',') {
		if p = trimSpaceNL(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// splitOn 按任一分隔符切分。
func splitOn(s string, seps ...byte) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		for _, sep := range seps {
			if s[i] == sep {
				out = append(out, s[start:i])
				start = i + 1
				break
			}
		}
	}
	out = append(out, s[start:])
	return out
}

// writeJSON 输出一条 JSON。
func writeJSON(v any, pretty bool) {
	var b []byte
	var err error
	if pretty {
		b, err = json.MarshalIndent(v, "", "  ")
	} else {
		b, err = json.Marshal(v)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "mihomo-pool: 序列化失败: %v\n", err)
		return
	}
	os.Stdout.Write(b)
	os.Stdout.Write([]byte("\n"))
}

// trimSpaceNL 去首尾空白。
func trimSpaceNL(s string) string {
	start, end := 0, len(s)
	for start < end && (s[start] == ' ' || s[start] == '\t' || s[start] == '\r' || s[start] == '\n') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t' || s[end-1] == '\r' || s[end-1] == '\n') {
		end--
	}
	return s[start:end]
}
