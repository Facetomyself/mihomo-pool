//go:build !embedded

package mihomopool

import (
	"net"
	"net/url"
	"strconv"
	"strings"
)

const subscriptionConverter = "lite"

func convertShare(scheme, link string) []map[string]any {
	var node NodeSpec
	var ok bool
	switch scheme {
	case "trojan":
		node, ok = parseTrojan(link)
	case "hysteria2", "hy2":
		node, ok = parseHysteria2(link)
	case "tuic":
		node, ok = parseTUIC(link)
	case "vless", "vmess":
		body, _, _ := strings.Cut(link, "#")
		if scheme == "vmess" && !strings.Contains(body, "@") {
			return parseShareLink(scheme, link)
		}
		return convertVLink(scheme, link)
	default:
		return parseShareLink(scheme, link)
	}
	if !ok {
		return nil
	}
	return []map[string]any{node.Raw}
}

// 轻量版仅实现明确支持的传输；不能转换的嵌套结构不降级成普通 TCP。
func convertVLink(scheme, link string) []map[string]any {
	u, ok := validatedVURL(link)
	if !ok {
		return nil
	}
	q := u.Query()
	raw := map[string]any{"type": scheme, "name": u.Fragment, "server": u.Hostname(), "port": u.Port(), "uuid": u.User.Username(), "udp": true}
	if scheme == "vmess" {
		raw["cipher"], raw["alterId"] = firstNonEmpty(q.Get("encryption"), "auto"), 0
	} else {
		if flow := q.Get("flow"); flow != "" {
			raw["flow"] = strings.ToLower(flow)
		}
		if enc := q.Get("encryption"); enc != "" {
			raw["encryption"] = enc
		}
	}
	if sni := q.Get("sni"); sni != "" {
		raw["servername"] = sni
	}
	security := strings.ToLower(q.Get("security"))
	if strings.HasSuffix(security, "tls") || security == "reality" {
		raw["tls"] = true
		raw["client-fingerprint"] = firstNonEmpty(q.Get("fp"), "chrome")
		if v := q.Get("alpn"); v != "" {
			raw["alpn"] = splitCSV(v)
		}
		if v := q.Get("pcs"); v != "" {
			raw["fingerprint"] = v
		}
	}
	if key := q.Get("pbk"); key != "" {
		opts := map[string]any{"public-key": key, "short-id": q.Get("sid")}
		if b, err := strconv.ParseBool(q.Get("support-x25519mlkem768")); err == nil {
			opts["support-x25519mlkem768"] = b
		}
		raw["reality-opts"] = opts
	}
	switch q.Get("packetEncoding") {
	case "none":
	case "packet":
		raw["packet-addr"] = true
	default:
		raw["xudp"] = true
	}
	network := strings.ToLower(firstNonEmpty(q.Get("type"), "tcp"))
	host, path := q.Get("host"), q.Get("path")
	switch network {
	case "tcp":
		if strings.EqualFold(q.Get("headerType"), "http") {
			network = "http"
			headers := map[string]any{}
			if host != "" {
				headers["Host"] = []string{host}
			}
			opts := map[string]any{"headers": headers, "path": []string{firstNonEmpty(path, "/")}}
			if method := q.Get("method"); method != "" {
				opts["method"] = method
			}
			raw["http-opts"] = opts
		}
	case "http", "h2":
		network = "h2"
		opts := map[string]any{"path": firstNonEmpty(path, "/")}
		if host != "" {
			opts["host"] = []string{host}
		}
		raw["h2-opts"] = opts
	case "ws", "httpupgrade":
		opts := map[string]any{"path": path, "headers": map[string]any{"Host": host}}
		if network == "httpupgrade" {
			network = "ws"
			opts["v2ray-http-upgrade"] = true
			if q.Has("ed") {
				opts["v2ray-http-upgrade-fast-open"] = true
			}
		} else if ed, err := strconv.Atoi(q.Get("ed")); err == nil {
			opts["max-early-data"], opts["early-data-header-name"] = ed, "Sec-WebSocket-Protocol"
		}
		if eh := q.Get("eh"); eh != "" {
			opts["early-data-header-name"] = eh
		}
		raw["ws-opts"] = opts
	case "grpc":
		raw["grpc-opts"] = map[string]any{"grpc-service-name": q.Get("serviceName")}
	case "xhttp":
		if q.Get("extra") != "" {
			return nil
		}
		raw["xhttp-opts"] = map[string]any{"host": host, "path": path, "mode": q.Get("mode")}
	default:
		return nil
	}
	raw["network"] = network
	return []map[string]any{raw}
}

// parseTrojan 解析 trojan://password@host:port?params#name。
func parseTrojan(link string) (NodeSpec, bool) {
	u, err := url.Parse(link)
	if err != nil || u.Host == "" {
		return NodeSpec{}, false
	}
	pass, _ := url.PathUnescape(u.User.String())
	if pass == "" {
		return NodeSpec{}, false
	}
	host, port, ok := splitHostPort(u.Host)
	if !ok {
		return NodeSpec{}, false
	}
	name := nameOf(u.Fragment, "trojan", host, port)
	raw := map[string]any{
		"name": name, "type": "trojan", "server": host, "port": port, "password": pass,
	}
	q := u.Query()
	if q.Get("sni") != "" {
		raw["sni"] = q.Get("sni")
	} else if q.Get("peer") != "" {
		raw["sni"] = q.Get("peer")
	}
	if q.Get("allowInsecure") == "1" || q.Get("allowInsecure") == "true" {
		raw["skip-cert-verify"] = true
	}
	raw["udp"] = true
	raw["client-fingerprint"] = firstNonEmpty(q.Get("fp"), "chrome")
	if v := q.Get("pcs"); v != "" {
		raw["fingerprint"] = v
	}
	if v := q.Get("alpn"); v != "" {
		raw["alpn"] = splitCSV(v)
	}
	if q.Get("type") == "ws" || q.Get("type") == "httpupgrade" {
		ws := map[string]any{"path": q.Get("path")}
		if q.Get("type") == "httpupgrade" {
			ws["v2ray-http-upgrade"] = true
		}
		if h := firstNonEmpty(q.Get("host"), q.Get("sni")); h != "" {
			ws["headers"] = map[string]any{"Host": h}
		}
		if len(ws) > 0 {
			raw["network"] = "ws"
			raw["ws-opts"] = ws
		}
	}
	if q.Get("type") == "grpc" {
		raw["network"] = "grpc"
		if sn := q.Get("serviceName"); sn != "" {
			raw["grpc-opts"] = map[string]any{"grpc-service-name": sn}
		}
	}
	return NodeSpec{Name: name, Type: "trojan", Server: host, Port: port, Raw: raw}, true
}

// parseHysteria2 解析 hysteria2:// / hy2://。
func parseHysteria2(link string) (NodeSpec, bool) {
	link = strings.Replace(link, "hy2://", "hysteria2://", 1)
	u, err := url.Parse(link)
	if err != nil || u.Host == "" {
		return NodeSpec{}, false
	}
	if u.Hostname() != "" && u.Port() == "" {
		u.Host = net.JoinHostPort(u.Hostname(), "443")
	}
	host, port, ok := splitHostPort(u.Host)
	if !ok {
		return NodeSpec{}, false
	}
	name := nameOf(u.Fragment, "hy2", host, port)
	raw := map[string]any{
		"name": name, "type": "hysteria2", "server": host, "port": port,
	}
	if pass, _ := url.PathUnescape(u.User.String()); pass != "" {
		raw["password"] = pass
	}
	q := u.Query()
	if q.Get("sni") != "" {
		raw["sni"] = q.Get("sni")
	}
	if q.Get("insecure") == "1" || q.Get("insecure") == "true" {
		raw["skip-cert-verify"] = true
	}
	if v := q.Get("alpn"); v != "" {
		raw["alpn"] = splitCSV(v)
	}
	if v := q.Get("pinSHA256"); v != "" {
		raw["fingerprint"] = v
	}
	for _, k := range []string{"up", "down"} {
		if v := q.Get(k); v != "" {
			raw[k] = v
		}
	}
	if q.Get("obfs") != "" {
		raw["obfs"] = q.Get("obfs")
		if q.Get("obfs-password") != "" {
			raw["obfs-password"] = q.Get("obfs-password")
		}
	}
	return NodeSpec{Name: name, Type: "hysteria2", Server: host, Port: port, Raw: raw}, true
}

// parseTUIC 解析 tuic://uuid:password@host:port。
func parseTUIC(link string) (NodeSpec, bool) {
	u, err := url.Parse(link)
	if err != nil || u.Host == "" {
		return NodeSpec{}, false
	}
	host, port, ok := splitHostPort(u.Host)
	if !ok {
		return NodeSpec{}, false
	}
	name := nameOf(u.Fragment, "tuic", host, port)
	raw := map[string]any{
		"name": name, "type": "tuic", "server": host, "port": port,
	}
	if pass, ok := u.User.Password(); ok {
		raw["uuid"], raw["password"] = u.User.Username(), pass
	} else {
		raw["token"] = u.User.Username()
	}
	raw["udp"] = true
	q := u.Query()
	if q.Get("sni") != "" {
		raw["sni"] = q.Get("sni")
	}
	if v := q.Get("alpn"); v != "" {
		raw["alpn"] = splitCSV(v)
	}
	if q.Get("disable_sni") == "1" {
		raw["disable-sni"] = true
	}
	if v := q.Get("udp_relay_mode"); v != "" {
		raw["udp-relay-mode"] = v
	}
	if q.Get("congestion_control") != "" {
		raw["congestion-controller"] = q.Get("congestion_control")
	}
	return NodeSpec{Name: name, Type: "tuic", Server: host, Port: port, Raw: raw}, true
}
