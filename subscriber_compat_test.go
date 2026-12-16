package mihomopool

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSubscriptionReportYAML(t *testing.T) {
	const body = `
"proxies":
  - &base {name: A, type: vless, server: NODE.test, port: '443', uuid: CaseID, reality-opts: {short-id: 0012, public-key: KeyA}}
  - {<<: *base, name: 剩余流量}
  - {<<: *base, name: A2, server: node.test, port: 443}
  - {<<: *base, name: A-2, uuid: caseID}
  - {<<: *base, name: A, reality-opts: {short-id: '0013', public-key: KeyA}}
  - {name: unknown, type: not-a-protocol, server: ignored.test, port: 1}
  - invalid
  - {name: invalid-port, type: http, server: a.test, port: 1.5}
proxy-providers:
  synthetic: {type: inline, payload: [{name: 02, type: http, server: b.test, port: 443, password: 0012}]}
  external: {type: http, url: 'https://ignored.invalid/not-fetched'}
`
	for _, encoded := range []bool{false, true} {
		data := "\ufeff" + body
		if encoded {
			s := base64.RawURLEncoding.EncodeToString([]byte(data))
			data = "\ufeff" + s[:20] + " \r\n\t" + s[20:]
		}
		nodes, r, err := ParseSubscriptionWithReport([]byte(data), ParseOptions{})
		want := ParseReport{Format: "yaml", Converter: subscriptionConverter, Base64: encoded, Raw: 10, Kept: 4, Filtered: 1, Duplicates: 1, Unsupported: 4}
		if err != nil || r != want {
			t.Fatalf("report=%+v want=%+v err=%v", r, want, err)
		}
		if strings.Join(nodeNames(nodes), ",") != "A,A-2,A-3,02" {
			t.Fatal("wrong names or order")
		}
		for _, n := range nodes {
			if n.Raw["name"] != n.Name {
				t.Fatal("raw name out of sync")
			}
		}
		if nodes[0].Raw["reality-opts"].(map[string]any)["short-id"] != "0012" || nodes[3].Raw["password"] != "0012" {
			t.Fatal("scalar identity was coerced")
		}
	}
}

func TestSubscriptionReportLinks(t *testing.T) {
	const link = "VLESS://CaseID@[2001:db8::3]:443?security=reality&sni=site.test&fp=firefox&pbk=AbCd&sid=00aA&type=ws&host=Cdn.test&path=%2FPath&ed=16&eh=X-Ed&flow=xtls-rprx-vision&encryption=none"
	lines := []string{"# skip", link + "#%E5%85%AC%E5%91%8A", link + "#A", link + "#B", strings.Replace(link, "%2FPath", "%2Fpath", 1) + "#C", "bad-protocol://ignored.test:1", "vless://CaseID@a.test:443?type=ws&ed=invalid", "vmess://malformed", "not a link"}
	body := []byte(strings.Join(lines, "\r\n"))
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		nodes, r, err := ParseSubscriptionWithReport([]byte(enc.EncodeToString(body)), ParseOptions{})
		if err != nil || !r.Base64 || r.Format != "links" || r.Raw != 8 || r.Filtered != 1 || r.Duplicates != 1 || r.Unsupported != 4 || r.Kept != 2 {
			t.Fatalf("%+v err=%v", r, err)
		}
		a := nodes[0]
		p := a.Raw
		if a.Name != "A" || a.Server != "2001:db8::3" || a.Port != 443 || p["uuid"] != "CaseID" || p["tls"] != true || p["client-fingerprint"] != "firefox" || p["servername"] != "site.test" || p["flow"] != "xtls-rprx-vision" || p["encryption"] != "none" {
			t.Fatal("missing V fields")
		}
		ws := p["ws-opts"].(map[string]any)
		reality := p["reality-opts"].(map[string]any)
		if ws["headers"].(map[string]any)["Host"] != "Cdn.test" || ws["path"] != "/Path" || ws["max-early-data"] != 16 || ws["early-data-header-name"] != "X-Ed" || reality["public-key"] != "AbCd" || reality["short-id"] != "00aA" {
			t.Fatal("missing nested fields")
		}
	}
	nodes, r, err := ParseSubscriptionWithReport(body, ParseOptions{KeepInfoNodes: true, KeepDuplicates: true})
	if err != nil || r.Kept != 4 || len(nodes) != 4 || r.Duplicates != 0 || r.Filtered != 0 {
		t.Fatalf("keep options: %+v err=%v", r, err)
	}
}

func TestSubscriptionConnectionIdentity(t *testing.T) {
	const base = `proxies:
 - &n {name: z, type: http, server: node.test, port: 443, username: ID, password: Pass, ws-opts: {headers: {Host: X, User-Agent: A}, path: /A}, alpn: [h2,http]}
 - {<<: *n, name: z, ws-opts: {path: /A, headers: {User-Agent: A, Host: X}}}
 - {<<: *n, name: z-2, password: pass}
 - {<<: *n, username: id}
 - {<<: *n, password: 'Pass '}
 - {<<: *n, alpn: [http,h2]}
 - {<<: *n, ws-opts: {headers: {Host: X, User-Agent: B}, path: /A}}
 - {<<: *n, ws-opts: {headers: {Host: X, User-Agent: A}, path: /a}}
`
	nodes, r, err := ParseSubscriptionWithReport([]byte(base), ParseOptions{})
	if err != nil || r.Duplicates != 1 || len(nodes) != 7 {
		t.Fatalf("%+v err=%v", r, err)
	}
	if connFingerprint(map[string]any{"invalid": math.NaN()}) != "" {
		t.Fatal("unsafe identity")
	}
}

func TestSubscriptionMixedSharedOptions(t *testing.T) {
	data := strings.Join([]string{
		"https://User%3AName:P%40ss%3Aa@host.test:443#A",
		"socks5h://" + base64.RawURLEncoding.EncodeToString([]byte("User:Pa:ss")) + "@host.test:1080#A",
		"ss://aes-128-gcm:Pass%3Aword@host.test:443/?plugin=v2ray-plugin%3Bmode%3Dwebsocket%3Bhost%3DTest%3Bpath%3D%2FPath%3Btls#A-2",
		"vmess://User@v.test:443?type=grpc&serviceName=CaseService&security=tls&encryption=auto#VM",
		"trojan://Pass%3Aword@t.test:443?type=ws&host=ws.test&path=%2FWeb#T",
		"hy2://A%3Ab%40C@h.test#HY",
		"tuic://CaseToken@tu.test:443#TU",
	}, "\n")
	ns, r, err := ParseSubscriptionWithReport([]byte(data), ParseOptions{})
	if err != nil || len(ns) != 7 {
		t.Fatalf("%+v err=%v", r, err)
	}
	if ns[0].Raw["tls"] != true || ns[0].Raw["username"] != "User:Name" || ns[0].Raw["password"] != "P@ss:a" || ns[0].Raw["skip-cert-verify"] == true || ns[1].Raw["password"] != "Pa:ss" {
		t.Fatal("HTTP/SOCKS identity or TLS")
	}
	if ns[2].Name == ns[1].Name || ns[2].Raw["plugin-opts"].(map[string]any)["path"] != "/Path" || ns[2].Raw["password"] != "Pass:word" {
		t.Fatal("SIP002")
	}
	if ns[3].Raw["grpc-opts"].(map[string]any)["grpc-service-name"] != "CaseService" || ns[4].Raw["ws-opts"].(map[string]any)["headers"].(map[string]any)["Host"] != "ws.test" {
		t.Fatal("transport")
	}
	if ns[5].Port != 443 || ns[5].Raw["password"] != "A:b@C" || ns[6].Raw["token"] != "CaseToken" {
		t.Fatal("HY2/TUIC")
	}
}

func TestSubscriptionFetchNoTruncationOrEcho(t *testing.T) {
	const line = "http://proxy.test:80#A"
	const marker = "private-marker"
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/overflow":
			w.(http.Flusher).Flush()
			io.WriteString(w, line+"\n")
		case "/status":
			http.Error(w, marker, 403)
		case "/bad":
			io.WriteString(w, "proxies: [{name: "+marker)
		default:
			io.WriteString(w, line)
		}
	}))
	defer s.Close()
	for _, limit := range []int64{int64(len(line)), math.MaxInt64} {
		ns, r, err := FetchSubscriptionWithReport(context.Background(), s.URL, FetchOptions{MaxBytes: limit})
		if err != nil || r.Kept != 1 || len(ns) != 1 {
			t.Fatalf("exact limit: %+v err=%v", r, err)
		}
	}
	for _, target := range []string{s.URL + "/overflow", s.URL + "/status", s.URL + "/bad", "://" + marker, "unsupported://invalid.test/" + marker} {
		max := int64(4096)
		if strings.HasSuffix(target, "/overflow") {
			max = int64(len(line))
		}
		ns, r, err := FetchSubscriptionWithReport(context.Background(), target+"?q="+marker, FetchOptions{MaxBytes: max})
		if err == nil || ns != nil {
			t.Fatal("expected an error and no partial nodes")
		}
		report, _ := json.Marshal(r)
		for _, sensitive := range []string{marker, s.URL, "invalid.test", "proxy.test"} {
			if strings.Contains(err.Error()+string(report), sensitive) {
				t.Fatal("private data in error or report")
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := FetchSubscription(ctx, s.URL, FetchOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatal("lost cancellation")
	}
}

func TestSubscriptionRejectInvalidOrTrailingInput(t *testing.T) {
	for _, data := range []string{"proxies: []\n---\nproxies: []", clashYAML + "\n---\nprivate-marker: broken", "unknown://private-marker", "vless://private-marker@host.test", "vmess://private-marker@host.test:443?type=ws&ed=oops", "vless://private-marker@host.test:65536", "http://:80", "http://x.test:1#公告", "proxies: {private-marker: x}"} {
		ns, r, err := ParseSubscriptionWithReport([]byte(data), ParseOptions{})
		report, _ := json.Marshal(r)
		if ns != nil || err == nil || strings.Contains(err.Error()+string(report), "private-marker") {
			t.Fatal("failed to reject input safely")
		}
	}
}

func TestSubscriptionFlavorCoverage(t *testing.T) {
	input := "anytls://Example@host.test:443#A\nss://aes-128-gcm:Pass@host.test:8080#SS\n"
	_, r, err := ParseSubscriptionWithReport([]byte(input), ParseOptions{})
	want := 1
	if subscriptionConverter == "embedded" {
		want = 2
	}
	if err != nil || r.Kept != want || r.Unsupported != 2-want {
		t.Fatalf("%+v err=%v", r, err)
	}
}

func TestSubscriptionRangeAndInvalidFields(t *testing.T) {
	body := `{"proxies":[{"name":"HY","type":"hysteria2","server":"h.test","ports":"443-445"},{"name":"V","type":"vless","server":"v.test","port":443}]}`
	nodes, r, err := ParseSubscriptionWithReport([]byte(body), ParseOptions{})
	if err != nil || r.Kept != 1 || r.Unsupported != 1 || nodes[0].Raw["ports"] != "443-445" {
		t.Fatalf("%+v err=%v", r, err)
	}
	const links = "http://h.test:443#A\nvless://ID@h.test:443?type=ws&path=%zz\nvless://ID@h.test:443?type=xhttp&extra=bad\nvless://ID@h.test:443?type=unknown"
	_, r, err = ParseSubscriptionWithReport([]byte(links), ParseOptions{})
	if err != nil || r.Kept != 1 || r.Unsupported != 3 {
		t.Fatalf("%+v err=%v", r, err)
	}
	raw := map[string]any{"username": "Same"}
	specs := []NodeSpec{{Name: "A", Type: "http", Server: "a.test", Port: 80, Raw: raw}, {Name: "B", Type: "http", Server: "b.test", Port: 80, Raw: raw}}
	if got := CleanNodes(specs, ParseOptions{}); len(got) != 2 || len(raw) != 1 {
		t.Fatal("lost distinct outer addresses or mutated raw configuration")
	}
}
