//go:build embedded

package mihomopool

import (
	"reflect"
	"testing"

	"github.com/metacubex/mihomo/common/convert"
)

func TestSubscriptionNativeParity(t *testing.T) {
	for _, line := range []string{
		"vless://ID@host.test:443?type=grpc&serviceName=CaseService&security=reality&pbk=PublicKey&sid=00AA&fp=firefox&sni=s.test#V",
		"vless://ID@host.test:443?type=xhttp&path=%2FA&extra=%7B%22headers%22%3A%7B%22X-Test%22%3A%22CaseA%22%7D%7D#X",
		"vmess://ID@host.test:443?type=http&host=Test&path=%2FPath&security=tls#VM",
		"hy2://Example@host.test:443,8443?alpn=h3#H",
		"tuic://ID:Example@host.test:443?congestion_control=cubic&alpn=h3#T",
		"anytls://Example@host.test:443?sni=s.test#A",
		"mierus://U:Example@host.test?port=1111&protocol=TCP&port=2222&protocol=UDP#M",
	} {
		want, err := convert.ConvertsV2Ray([]byte(line))
		if err != nil {
			t.Fatal("invalid synthetic reference")
		}
		got, r, err := ParseSubscriptionWithReport([]byte(line), ParseOptions{})
		if err != nil || len(got) != len(want) || r.Raw != len(want) || r.Unsupported != 0 {
			t.Fatalf("%+v err=%v", r, err)
		}
		for i, n := range got {
			if !reflect.DeepEqual(n.Raw, want[i]) {
				t.Errorf("native configuration differs for %s", n.Type)
			}
		}
	}
}
