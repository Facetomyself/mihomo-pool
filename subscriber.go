package mihomopool

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// 订阅抓取与节点解析。
//
// 两条路线：
//   1) 交内核自拉（ProviderSpec）：推荐。订阅 URL 只出现在内核配置里，
//      由 mihomo 自己定时更新，模块不参与内容解析。
//   2) 模块自己拉（FetchSubscription）：需要在起内核之前就知道节点名，
//      才能给每个节点预分配独立端口。此时解析成 NodeSpec 写进配置。
//
// 支持 YAML 的 proxies / 内联 provider payload、逐行分享链接及它们的整包 Base64。
// 这里只读取节点，绝不访问 YAML 中引用的 URL 或文件。

// FetchOptions 控制订阅抓取。
type FetchOptions struct {
	// UserAgent 默认 clash-verge/2.0（多数机场按 UA 决定返回格式）。
	UserAgent string
	// Timeout 默认 25s。
	Timeout time.Duration
	// MaxBytes 默认 4 MiB。
	MaxBytes int64
	// Header 是额外请求头，可带机场的鉴权 token。
	Header map[string]string
	// Parse 是解析清洗选项。零值 = 丢弃信息节点 + 去重（推荐）。
	Parse ParseOptions
}

// ParseReport 只含固定枚举及计数，不包含任何来自订阅的文本。
// Raw = Kept + Filtered + Duplicates + Unsupported；分享链接按展开后的节点计。
type ParseReport struct {
	Format      string `json:"format"` // yaml、links 或 unknown
	Base64      bool   `json:"base64"`
	Converter   string `json:"converter"` // embedded 或 lite，指构建版本
	Raw         int    `json:"raw"`
	Filtered    int    `json:"filtered"`    // 实际过滤的信息节点
	Duplicates  int    `json:"duplicates"`  // 实际删除的重复节点
	Unsupported int    `json:"unsupported"` // 不支持的或格式错误的条目
	Kept        int    `json:"kept"`
}

// FetchSubscription 拉取订阅正文并按格式解析成节点列表。
func FetchSubscription(ctx context.Context, rawURL string, fo FetchOptions) ([]NodeSpec, error) {
	nodes, _, err := FetchSubscriptionWithReport(ctx, rawURL, fo)
	return nodes, err
}

// FetchSubscriptionWithReport 按 fo.Parse 清洗，并提供可安全记录的统计。
func FetchSubscriptionWithReport(ctx context.Context, rawURL string, fo FetchOptions) ([]NodeSpec, ParseReport, error) {
	body, err := fetchSubBody(ctx, rawURL, fo)
	if err != nil {
		return nil, ParseReport{Format: "unknown", Converter: subscriptionConverter}, err
	}
	return ParseSubscriptionWithReport(body, fo.Parse)
}

// fetchSubBody 拉订阅原文。
func fetchSubBody(ctx context.Context, rawURL string, fo FetchOptions) ([]byte, error) {
	if strings.TrimSpace(rawURL) == "" {
		return nil, errors.New("mihomo-pool: 订阅地址为空")
	}
	ua := fo.UserAgent
	if ua == "" {
		ua = "clash-verge/2.0"
	}
	timeout := fo.Timeout
	if timeout <= 0 {
		timeout = 25 * time.Second
	}
	maxBytes := fo.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 4 << 20
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, errors.New("mihomo-pool: 构造订阅请求失败")
	}
	req.Header.Set("User-Agent", ua)
	for k, v := range fo.Header {
		req.Header.Set(k, v)
	}

	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		return nil, subscriptionIOError(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("mihomo-pool: 订阅返回 HTTP %d", resp.StatusCode)
	}
	// 限额正好读完时还需检查 EOF，不能返回可被误解为完整订阅的前缀。
	r := &io.LimitedReader{R: resp.Body, N: maxBytes}
	body, err := io.ReadAll(r)
	if err != nil {
		return nil, subscriptionIOError(err)
	}
	if r.N == 0 {
		var extra [1]byte
		if _, err := io.ReadFull(resp.Body, extra[:]); err == nil {
			return nil, errors.New("mihomo-pool: 订阅正文超过 MaxBytes 限制")
		} else if err != io.EOF {
			return nil, subscriptionIOError(err)
		}
	}
	if len(body) == 0 {
		return nil, errors.New("mihomo-pool: 订阅正文为空")
	}
	return body, nil
}

// net/http 错误可能携带订阅地址；只透传可判别的标准上下文错误。
func subscriptionIOError(err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return errors.New("mihomo-pool: 拉取订阅失败")
}

// ParseSubscription 保持兼容：保留信息节点和重复节点，但保证名字唯一。
func ParseSubscription(body []byte) ([]NodeSpec, error) {
	return ParseSubscriptionWithOptions(body, ParseOptions{KeepInfoNodes: true, KeepDuplicates: true})
}

// FetchSubscriptionWithParse 拉取订阅并按给定选项清洗。
func FetchSubscriptionWithParse(ctx context.Context, rawURL string, fo FetchOptions, po ParseOptions) ([]NodeSpec, error) {
	fo.Parse = po
	return FetchSubscription(ctx, rawURL, fo)
}

// ParseOptions 控制订阅解析的清洗行为。
type ParseOptions struct {
	// KeepInfoNodes 为 true 时保留机场投放的信息节点（剩余流量/套餐到期等）。
	// 默认丢弃：它们和真节点连接参数完全相同，留着只会白占端口、抢流量。
	KeepInfoNodes bool
	// KeepDuplicates 为 true 时保留连接参数完全相同的多条节点。
	// 默认丢弃后出现的重复项（保留第一条）。
	KeepDuplicates bool
}

// ParseSubscriptionWithOptions 是 ParseSubscription 的可配置版本。
func ParseSubscriptionWithOptions(body []byte, po ParseOptions) ([]NodeSpec, error) {
	nodes, _, err := ParseSubscriptionWithReport(body, po)
	return nodes, err
}

// ParseSubscriptionWithReport 离线解析并清洗订阅。统计不含 URL、节点名或原文。
func ParseSubscriptionWithReport(body []byte, po ParseOptions) ([]NodeSpec, ParseReport, error) {
	r := ParseReport{Format: "unknown", Converter: subscriptionConverter}
	text := trimSubscription(string(body))
	if decoded, ok := tryBase64Package(text); ok {
		text, r.Base64 = trimSubscription(decoded), true
	}
	if text == "" || !utf8.ValidString(text) {
		return nil, r, errors.New("mihomo-pool: 订阅内容为空或编码错误")
	}
	var nodes []NodeSpec
	if isLinkList(text) {
		r.Format = "links"
		nodes = parseShareLinks(text, &r)
	} else {
		r.Format = "yaml"
		var err error
		nodes, err = parseClashYAML(text, &r)
		if err != nil {
			return nil, r, err
		}
	}
	r.Raw = len(nodes) + r.Unsupported
	nodes = cleanNodes(nodes, po, &r)
	r.Kept = len(nodes)
	if r.Kept == 0 {
		return nil, r, errors.New("mihomo-pool: 订阅中没有可用的节点")
	}
	return nodes, r, nil
}

func trimSubscription(s string) string {
	return strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(s), "\ufeff"))
}

// 只接受行首的 scheme；配置中的 url: https://... 不是分享链接。
func isLinkList(text string) bool {
	for text != "" {
		line, tail, _ := strings.Cut(text, "\n")
		text = tail
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		scheme, _, ok := strings.Cut(line, "://")
		if ok && scheme != "" && !strings.ContainsAny(scheme, " \t:{}[]\"'") {
			return true
		}
		if strings.Contains(line, ":") || strings.HasPrefix(line, "{") || strings.HasPrefix(line, "---") {
			return false
		}
	}
	return false
}

// CleanNodes 按选项清洗节点列表。
//
// 返回的节点顺序稳定（保留首次出现的位置），并保证名字唯一。
func CleanNodes(nodes []NodeSpec, po ParseOptions) []NodeSpec {
	return cleanNodes(nodes, po, &ParseReport{})
}

func cleanNodes(nodes []NodeSpec, po ParseOptions, r *ParseReport) []NodeSpec {
	if len(nodes) == 0 {
		return nodes
	}
	names := make(map[string]int, len(nodes))
	seen := make(map[string]bool, len(nodes))
	out := make([]NodeSpec, 0, len(nodes))
	for _, n := range nodes {
		n.Name = strings.TrimSpace(n.Name)
		if !po.KeepInfoNodes && InfoNodeName(n.Name) {
			r.Filtered++
			continue
		}
		if !po.KeepDuplicates {
			// 手工创建的 NodeSpec 可能只在外层提供地址；按渲染后的有效配置去重。
			raw := n.Raw
			if (n.Type != "" && raw["type"] != n.Type) || (n.Server != "" && raw["server"] == nil) || (n.Port > 0 && raw["port"] == nil) {
				raw = cloneRaw(raw)
				if n.Type != "" {
					raw["type"] = n.Type
				}
				if n.Server != "" && raw["server"] == nil {
					raw["server"] = n.Server
				}
				if n.Port > 0 && raw["port"] == nil {
					raw["port"] = n.Port
				}
			}
			if fp := connFingerprint(raw); fp != "" {
				if seen[fp] {
					r.Duplicates++
					continue
				}
				seen[fp] = true
			}
		}
		// 生成的名字也要登记，以免 x、x-2、x 或 x、x、x-2 二次冲突。
		base := n.Name
		if i := names[base]; i > 0 {
			for {
				i++
				n.Name = base + "-" + strconv.Itoa(i)
				if names[n.Name] == 0 {
					break
				}
			}
			names[base] = i
		}
		names[n.Name] = 1
		if n.Raw != nil && n.Raw["name"] != n.Name {
			n.Raw = cloneRaw(n.Raw)
			n.Raw["name"] = n.Name
		}
		out = append(out, n)
	}
	return out
}

// cloneRaw 浅拷贝地图，避免改到调用方的数据。
func cloneRaw(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// tryBase64Package 尝试把整包解成文本。
func tryBase64Package(text string) (string, bool) {
	if strings.Contains(text, ":") {
		return "", false
	}
	clean := strings.Map(func(r rune) rune {
		switch r {
		case '\n', '\r', ' ', '\t':
			return -1
		}
		return r
	}, text)
	if len(clean) == 0 {
		return "", false
	}
	dec, err := decodeBase64Flexible(clean)
	if err != nil {
		return "", false
	}
	s := string(dec)
	if strings.Contains(s, ":") && utf8.Valid(dec) {
		return s, true
	}
	return "", false
}

// decodeBase64Flexible 兼容标准/URL 安全、带/不带 padding。
func decodeBase64Flexible(s string) ([]byte, error) {
	encs := []*base64.Encoding{
		base64.StdEncoding, base64.RawStdEncoding,
		base64.URLEncoding, base64.RawURLEncoding,
	}
	var lastErr error
	for _, e := range encs {
		if b, err := e.DecodeString(s); err == nil {
			return b, nil
		} else {
			lastErr = err
		}
	}
	return nil, lastErr
}

// 保留嵌套字段，且单个非映射条目不会导致整批丢失。
type clashDoc struct {
	Proxies   []any `yaml:"proxies"`
	Providers map[string]struct {
		Type    string `yaml:"type"`
		Payload []any  `yaml:"payload"`
	} `yaml:"proxy-providers"`
}

func parseClashYAML(text string, r *ParseReport) ([]NodeSpec, error) {
	decoder := yaml.NewDecoder(strings.NewReader(text))
	var root, trailing yaml.Node
	// Unmarshal 默认忽略第二个文档；禁止静默使用前缀。
	if decoder.Decode(&root) != nil || decoder.Decode(&trailing) != io.EOF {
		return nil, errors.New("mihomo-pool: 订阅 YAML 无效或含多个文档")
	}
	preserveStringFields(&root)
	var doc clashDoc
	if root.Decode(&doc) != nil {
		return nil, errors.New("mihomo-pool: 订阅 YAML 结构错误")
	}
	var keys []string
	for key, provider := range doc.Providers {
		if provider.Type == "inline" {
			keys = append(keys, key)
		} else {
			r.Unsupported++
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		doc.Proxies = append(doc.Proxies, doc.Providers[key].Payload...)
	}
	out := make([]NodeSpec, 0, len(doc.Proxies))
	for _, item := range doc.Proxies {
		p, _ := item.(map[string]any)
		if n, ok := subscriptionNode(p, false); ok {
			out = append(out, n)
		} else {
			r.Unsupported++
		}
	}
	return out, nil
}

// YAML 的隐式数值、布尔值或日期推断可能改变 0012 这样的标识符。
// 只改标量的标签，不展开别名，避免改变嵌套序列和映射结构。
func preserveStringFields(n *yaml.Node) {
	if n.Kind == yaml.MappingNode {
		for i := 0; i < len(n.Content); i += 2 {
			v := n.Content[i+1]
			if v.Kind != yaml.ScalarNode || v.Tag == "!!null" || v.Style&yaml.TaggedStyle != 0 {
				continue
			}
			switch n.Content[i].Value {
			case "name", "server", "uuid", "password", "username", "token", "auth", "auth-str", "short-id", "private-key", "public-key", "obfs-password", "psk":
				v.Tag = "!!str"
			}
		}
	}
	for _, child := range n.Content {
		preserveStringFields(child)
	}
}

// 只转换出站配置，不创建适配器或触发任何拨号。部分协议允许用范围或 peers 替代 host:port。
func subscriptionNode(p map[string]any, share bool) (NodeSpec, bool) {
	name, _ := p["name"].(string)
	typ, _ := p["type"].(string)
	host, _ := p["server"].(string)
	group, _ := p["group"].(string)
	name = strings.TrimSpace(name)
	typ = strings.ToLower(strings.TrimSpace(typ))
	host = strings.TrimSpace(host)
	port := toInt(p["port"])
	validEndpoint := host != "" && port > 0 && port <= 65535
	switch typ {
	case "ss", "ssr", "socks5", "http", "vmess", "vless", "snell", "trojan", "tuic", "shadowquic", "gost-relay", "ssh", "anytls", "sudoku", "masque", "trusttunnel":
		if !validEndpoint {
			return NodeSpec{}, false
		}
	case "hysteria", "hysteria2":
		ports, _ := p["ports"].(string)
		if !validEndpoint && (host == "" || strings.TrimSpace(ports) == "" || p["port"] != nil) {
			return NodeSpec{}, false
		}
	case "mieru":
		if !validEndpoint && (host == "" || p["port-range"] == nil) {
			return NodeSpec{}, false
		}
	case "wireguard", "openvpn", "tailscale", "zerotier", "easytier":
		// 这些类型可从独立配置或 peers 读取连接地址。
	default:
		return NodeSpec{}, false
	}
	if typ == "vmess" || typ == "vless" {
		if id, _ := p["uuid"].(string); strings.TrimSpace(id) == "" {
			return NodeSpec{}, false
		}
	}
	if share {
		name = nameOf(name, typ, host, port)
		switch typ {
		case "trojan", "ss", "ssr", "anytls":
			if pw, _ := p["password"].(string); pw == "" {
				return NodeSpec{}, false
			}
		case "tuic":
			id, _ := p["uuid"].(string)
			token, _ := p["token"].(string)
			if id == "" && token == "" {
				return NodeSpec{}, false
			}
		}
	}
	if name == "" {
		return NodeSpec{}, false
	}
	p["name"], p["type"] = name, typ
	return NodeSpec{Name: name, Type: typ, Server: host, Port: port, Raw: p, Group: group}, true
}

// InfoNodeName 判断节点名是否是机场投放的信息节点。
//
// 真实机场常把"剩余流量/套餐到期/到期时间"这类公告塞进 proxies，
// 它们和某个真节点使用完全相同的连接参数，只是换了名字。
// 这类条目当成节点用会有三个后果：
//   - 白占一个独立端口
//   - 测速后可能排到前面，抢走真节点的流量（它们指向同一台机器）
//   - 让"节点数"失真，用户以为有 46 个出口其实只有 43 个
func InfoNodeName(name string) bool {
	n := strings.TrimSpace(name)
	if n == "" {
		return false
	}
	// 中文冒号或英文冒号后跟数字量，基本只出现在公告里
	for _, kw := range []string{
		"剩余流量", "剩余：", "套餐到期", "到期时间", "下次重置",
		"重置剩余", "距离下次", "过期时间", "流量重置", "官网", "订阅",
		// 以下为实测补充：机场公告节点的常见措辞。
		// 注意别加"线路""节点"这类词——它们会命中
		// "香港BGP线路01" 这种正常节点名，属于不可接受的误伤。
		"总量", "已用", "流量：", "余量", "上次登录",
		"点击", "更新于", "公告",
	} {
		if strings.Contains(n, kw) {
			return true
		}
	}
	return false
}

// 对完整配置做稳定编码。仅排除展示名、业务分组，绝不折叠身份或路径大小写。
// 无法安全编码的配置宁可保留，也不能判为重复。
func connFingerprint(p map[string]any) string {
	if len(p) == 0 {
		return ""
	}
	normalized := cloneRaw(p)
	delete(normalized, "name")
	delete(normalized, "group")
	if len(normalized) == 0 {
		return ""
	}
	if host, ok := p["server"].(string); ok && !strings.Contains(host, "%") {
		normalized["server"] = strings.ToLower(strings.TrimSpace(host))
	}
	if port := toInt(p["port"]); port > 0 && port <= 65535 {
		normalized["port"] = port
	}
	b, err := json.Marshal(normalized) // encoding/json 递归排序字符串键
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return string(sum[:])
}

func parseShareLinks(text string, r *ParseReport) []NodeSpec {
	var nodes []NodeSpec
	for text != "" {
		line, tail, _ := strings.Cut(text, "\n")
		text = tail
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		scheme, body, ok := strings.Cut(line, "://")
		if !ok || body == "" {
			r.Unsupported++
			continue
		}
		scheme = strings.ToLower(scheme)
		// Query() 会忽略错误并返回不完整的字段集。不得把损坏的编码当成无参数节点。
		beforeFragment, _, _ := strings.Cut(body, "#")
		if _, q, ok := strings.Cut(beforeFragment, "?"); ok {
			if _, err := url.ParseQuery(q); err != nil {
				r.Unsupported++
				continue
			}
		}
		rows := convertShare(scheme, scheme+"://"+body)
		if len(rows) == 0 {
			r.Unsupported++
			continue
		}
		for _, raw := range rows {
			if n, ok := subscriptionNode(raw, true); ok {
				nodes = append(nodes, n)
			} else {
				r.Unsupported++
			}
		}
	}
	return nodes
}

// parseShareLink 是 lite 转换入口，也是原生转换不兼容的旧编码的兜底。
func parseShareLink(scheme, link string) []map[string]any {
	var node NodeSpec
	var ok bool
	switch scheme {
	case "ss":
		node, ok = parseSS(link)
	case "vmess":
		node, ok = parseVMess(link)
	case "socks", "socks5", "socks5h", "http", "https":
		node, ok = parsePlainProxy(link)
	}
	if !ok {
		return nil
	}
	return []map[string]any{node.Raw}
}

// v1.19.34 的原生转换会在 V 系 URL 缺少地址或 ed 无效时把整行写入日志。
// 在进入转换器前完成这些校验，不修改进程级日志设置。
func validatedVURL(link string) (*url.URL, bool) {
	u, err := url.Parse(link)
	if err != nil || u.User.Username() == "" {
		return nil, false
	}
	if _, _, ok := splitHostPort(u.Host); !ok {
		return nil, false
	}
	q := u.Query()
	switch strings.ToLower(q.Get("type")) {
	case "", "tcp", "http", "h2", "grpc":
	case "xhttp":
		if extra := q.Get("extra"); extra != "" {
			var fields map[string]any
			if json.Unmarshal([]byte(extra), &fields) != nil || fields == nil {
				return nil, false
			}
		}
	case "ws", "httpupgrade":
		if ed := q.Get("ed"); ed != "" {
			if n, err := strconv.Atoi(ed); err != nil || n < 0 {
				return nil, false
			}
		}
	default:
		return nil, false
	}
	return u, true
}

// SIP002、明文 userinfo、旧式整段 Base64 均可用，先分离查询串避免丢失 /?plugin。
func parseSS(link string) (NodeSpec, bool) {
	rest, fragment, _ := strings.Cut(strings.TrimPrefix(link, "ss://"), "#")
	name, err := url.PathUnescape(fragment)
	if err != nil {
		return NodeSpec{}, false
	}
	rest, query, _ := strings.Cut(rest, "?")
	var cred, addr string
	if i := strings.LastIndexByte(rest, '@'); i >= 0 {
		addr = rest[i+1:]
		cred, err = url.PathUnescape(rest[:i])
		if err != nil {
			return NodeSpec{}, false
		}
		if !strings.Contains(cred, ":") {
			decoded, err := decodeBase64Flexible(cred)
			if err != nil {
				return NodeSpec{}, false
			}
			cred = string(decoded)
		}
	} else {
		decoded, err := decodeBase64Flexible(rest)
		if err != nil {
			return NodeSpec{}, false
		}
		value := string(decoded)
		i := strings.LastIndexByte(value, '@')
		if i < 0 {
			return NodeSpec{}, false
		}
		cred, addr = value[:i], value[i+1:]
	}
	host, port, ok := splitHostPort(addr)
	cipher, pw, found := strings.Cut(cred, ":")
	if !ok || !found || cipher == "" || !utf8.ValidString(cred) {
		return NodeSpec{}, false
	}
	raw := map[string]any{"name": nameOf(name, "ss", host, port), "type": "ss", "server": host, "port": port, "cipher": cipher, "password": pw, "udp": true}
	q, err := url.ParseQuery(query)
	if err != nil {
		return NodeSpec{}, false
	}
	if q.Get("uot") == "1" || q.Get("udp-over-tcp") == "true" {
		raw["udp-over-tcp"] = true
	}
	if plugin := q.Get("plugin"); plugin != "" {
		id, params, _ := strings.Cut(plugin, ";")
		if params == "" {
			params = q.Get("plugin-opts")
		}
		opts := map[string]any{}
		for _, item := range strings.Split(params, ";") {
			key, val, hasValue := strings.Cut(item, "=")
			if key == "" {
				continue
			}
			if key == "obfs" {
				key = "mode"
			} else if key == "obfs-host" {
				key = "host"
			}
			if !hasValue {
				opts[key] = true
			} else {
				opts[key] = val
			}
		}
		if id == "obfs-local" || id == "simple-obfs" {
			id = "obfs"
		}
		raw["plugin"], raw["plugin-opts"] = id, opts
	}
	return NodeSpec{Raw: raw}, true
}

// parseVMess 解析 vmess://（标准 base64 JSON）。
func parseVMess(link string) (NodeSpec, bool) {
	payload := strings.TrimPrefix(link, "vmess://")
	if i := strings.LastIndex(payload, "#"); i >= 0 {
		payload = payload[:i]
	}
	dec, err := decodeBase64Flexible(payload)
	if err != nil {
		return NodeSpec{}, false
	}
	var v struct {
		Scy  string `json:"scy"`
		PS   string `json:"ps"`
		Add  string `json:"add"`
		Port any    `json:"port"`
		ID   string `json:"id"`
		Aid  any    `json:"aid"`
		Net  string `json:"net"`
		Type string `json:"type"`
		Host string `json:"host"`
		Path string `json:"path"`
		TLS  string `json:"tls"`
		SNI  string `json:"sni"`
		Alpn string `json:"alpn"`
	}
	if err := json.Unmarshal(dec, &v); err != nil {
		return NodeSpec{}, false
	}
	port := toInt(v.Port)
	if v.Add == "" || port == 0 || v.ID == "" {
		return NodeSpec{}, false
	}
	name := nameOf(v.PS, "vmess", v.Add, port)
	raw := map[string]any{
		"name": name, "type": "vmess", "server": v.Add, "port": port,
		"uuid": v.ID, "alterId": toInt(v.Aid), "cipher": "auto",
	}
	if v.Scy != "" {
		raw["cipher"] = v.Scy
	}
	raw["udp"] = true
	v.Net = strings.ToLower(v.Net)
	if v.Net != "" {
		raw["network"] = v.Net
	}
	if v.TLS == "tls" {
		raw["tls"] = true
		if v.SNI != "" {
			raw["servername"] = v.SNI
		}
		if v.Alpn != "" {
			raw["alpn"] = splitCSV(v.Alpn)
		}
	}
	if v.Net == "ws" || v.Net == "httpupgrade" {
		ws := map[string]any{"path": "/"}
		if v.Net == "httpupgrade" {
			raw["network"] = "ws"
			ws["v2ray-http-upgrade"] = true
		}
		if v.Path != "" {
			ws["path"] = v.Path
		}
		if v.Host != "" {
			ws["headers"] = map[string]any{"Host": v.Host}
		}
		if len(ws) > 0 {
			raw["ws-opts"] = ws
		}
	}
	if v.Type == "http" {
		raw["network"] = "http"
		headers := map[string]any{}
		if v.Host != "" {
			headers["Host"] = []string{v.Host}
		}
		raw["http-opts"] = map[string]any{"path": []string{firstNonEmpty(v.Path, "/")}, "headers": headers}
	} else if v.Net == "h2" || v.Net == "http" {
		raw["network"] = "h2"
		opts := map[string]any{"path": firstNonEmpty(v.Path, "/")}
		if v.Host != "" {
			opts["host"] = []string{v.Host}
		}
		raw["h2-opts"] = opts
	} else if v.Net == "grpc" && v.Path != "" {
		raw["grpc-opts"] = map[string]any{"grpc-service-name": v.Path}
	}
	return NodeSpec{Name: name, Type: "vmess", Server: v.Add, Port: port, Raw: raw}, true
}

// parsePlainProxy 解析裸 http/socks5 代理链接。
func parsePlainProxy(link string) (NodeSpec, bool) {
	u, err := url.Parse(link)
	if err != nil || u.Host == "" {
		return NodeSpec{}, false
	}
	host, port, ok := splitHostPort(u.Host)
	if !ok {
		return NodeSpec{}, false
	}
	typ := "http"
	if strings.HasPrefix(u.Scheme, "socks") {
		typ = "socks5"
	}
	name := nameOf(u.Fragment, typ, host, port)
	raw := map[string]any{
		"name": name, "type": typ, "server": host, "port": port,
	}
	if u.Scheme == "https" {
		raw["tls"] = true
	}
	if u.User != nil {
		user := u.User.Username()
		pass, hasPass := u.User.Password()
		if !hasPass {
			if dec, err := decodeBase64Flexible(user); err == nil && utf8.Valid(dec) {
				if a, b, ok := strings.Cut(string(dec), ":"); ok {
					user, pass, hasPass = a, b, true
				}
			}
		}
		raw["username"] = user
		if hasPass {
			raw["password"] = pass
		}
	}
	return NodeSpec{Name: name, Type: typ, Server: host, Port: port, Raw: raw}, true
}

func nameOf(fragment, typ, host string, port int) string {
	f := strings.TrimSpace(fragment)
	if f != "" {
		return f
	}
	return typ + "-" + host + "-" + strconv.Itoa(port)
}

func splitHostPort(hostport string) (string, int, bool) {
	hostport = strings.TrimSpace(strings.TrimSuffix(hostport, "/"))
	if hostport == "" {
		return "", 0, false
	}
	host, portStr, err := net.SplitHostPort(hostport)
	if err != nil {
		return "", 0, false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || host == "" || port <= 0 || port > 65535 {
		return "", 0, false
	}
	return host, port, true
}

func toInt(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		if x == float64(int(x)) {
			return int(x)
		}
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n
		}
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return int(n)
		}
	}
	return 0
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
