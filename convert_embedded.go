//go:build embedded

package mihomopool

import (
	"encoding/base64"
	"encoding/json"
	"net/url"
	"strings"

	"github.com/metacubex/mihomo/common/convert"
)

const subscriptionConverter = "embedded"

// 逐行调用，便于确切统计未转换的条目。名字唯一化由清洗阶段统一处理。
func convertShare(scheme, link string) []map[string]any {
	switch scheme {
	case "http", "https", "socks", "socks5", "socks5h":
		// 原生转换会丢失含冒号的口令，并无条件设置 skip-cert-verify。
		return parseShareLink(scheme, link)
	case "hysteria", "hysteria2", "hy2", "hysteria2+realm", "hy2+realm", "tuic", "trojan", "ss", "ssr", "anytls", "mierus":
		// 其余受 v1.19.34 支持的协议直接交给转换器。
	case "vmess":
		body, _, _ := strings.Cut(strings.TrimPrefix(link, "vmess://"), "#")
		if decoded, err := decodeBase64Flexible(body); err == nil {
			if !json.Valid(decoded) {
				return nil
			}
			link = "vmess://" + base64.StdEncoding.EncodeToString(decoded)
			break
		}
		fallthrough
	case "vless":
		if _, ok := validatedVURL(link); !ok {
			return nil
		}
	default:
		return nil
	}
	rows, err := convert.ConvertsV2Ray([]byte(link))
	if err != nil {
		return parseShareLink(scheme, link)
	}
	for _, row := range rows {
		if ws, ok := row["ws-opts"].(map[string]any); ok {
			// 仅移除转换器随机生成的 UA，避免完全相同的链接被误判为不同；YAML 原始头不变。
			if headers, ok := ws["headers"].(map[string]any); ok {
				delete(headers, "User-Agent")
				if scheme == "trojan" {
					u, _ := url.Parse(link)
					if host := firstNonEmpty(u.Query().Get("host"), u.Query().Get("sni")); host != "" {
						headers["Host"] = host
					}
				}
			}
		}
		switch scheme {
		case "hy2", "hysteria2":
			if pw, ok := row["password"].(string); ok {
				row["password"], _ = url.PathUnescape(pw)
			}
		case "trojan":
			u, _ := url.Parse(link)
			row["password"], _ = url.PathUnescape(u.User.String())
			if _, ok := row["sni"]; !ok && u.Query().Get("peer") != "" {
				row["sni"] = u.Query().Get("peer")
			}
		case "ss":
			if row["cipher"] == "" || row["password"] == "" || (row["plugin"] == nil && strings.Contains(link, "plugin=")) {
				return parseShareLink(scheme, link)
			}
		}
	}
	return rows
}
