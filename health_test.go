package mihomopool

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 内存 transport；没有监听端口、真实内核或对外网络。
type probeTransport func(*http.Request) (int, string, error)

func (f probeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	code, body, err := f(req)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header), Request: req}, nil
}
func probeControl(fn probeTransport) *Control {
	return &Control{base: "http://controller.invalid", timeout: 5 * time.Second, client: &http.Client{Transport: fn}}
}
func probeResponse(code int, body string) *Control {
	return probeControl(func(*http.Request) (int, string, error) { return code, body, nil })
}
func probeSet() *NodeSet {
	s := newNodeSet()
	s.Replace([]*Node{{Name: "n", Type: "ss", Alive: true, DelayMS: -1}})
	return s
}
func runProbe(s *NodeSet, c *Control) DelayResult {
	return s.DelayAll(context.Background(), c, nil, "", 5*time.Second, 1)[0]
}

func TestHealthRuntimeStatsAcrossSnapshots(t *testing.T) {
	s := probeSet()
	first, _ := s.Get("n")
	stats := first.runtimeStats()
	stats.inflight.Add(1)
	s.update("n", func(n *Node) { n.Subscription = "sub"; n.Tags = []string{"x"} })
	if !runProbe(s, probeResponse(200, `{"delay":31}`)).Applied {
		t.Fatal("valid measurement not applied")
	}
	ctl := probeResponse(200, `{"proxies":{"n":{"name":"n","type":"ss","alive":false}}}`)
	if err := s.Refresh(context.Background(), ctl, nil); err != nil {
		t.Fatal(err)
	}
	after, _ := s.Get("n")
	if after == first || after.runtimeStats() != stats || after.Inflight() != 1 || after.Subscription != "sub" || after.Tags[0] != "x" || after.DelayMS != 31 || !after.Healthy() {
		t.Fatalf("refresh lost state: %+v", after)
	}
	s.Replace([]*Node{{Name: "n", Alive: true, DelayMS: 10}})
	current, _ := s.Get("n")
	stats.inflight.Add(-1)
	stats.okCount.Add(1)
	after.runtimeStats().failCount.Add(1)
	if current.runtimeStats() != stats || current.Inflight() != 0 || current.runtimeStats().okCount.Load() != 1 || current.runtimeStats().failCount.Load() != 1 || first.DelayMS != -1 {
		t.Fatal("snapshots diverged or mutated")
	}
}

func TestHealthFailureEvidenceAndRecovery(t *testing.T) {
	s := probeSet()
	n, _ := s.Get("n")
	if n.ProbeState() != ProbeUntested || !n.Healthy() {
		t.Fatal("unknown must remain dispatchable")
	}
	failure := probeResponse(503, `{"message":"An error occurred in the delay test"}`)
	if r := runProbe(s, failure); r.Kind != ProbeFailure || r.OK || !r.Applied {
		t.Fatalf("%+v", r)
	}
	first, _ := s.Get("n")
	if first.ProbeState() != ProbeFailed || first.ProbeFailures != 1 || !first.Healthy() {
		t.Fatalf("first: %+v", first)
	}
	for _, c := range []*Control{
		probeResponse(503, `{"message":"backend unavailable"}`), probeResponse(504, `<gateway>`),
		probeResponse(500, `{"message":"Timeout"}`), probeResponse(404, `{}`), probeResponse(401, `{}`),
		probeResponse(200, `{"delay":0}`), probeResponse(200, `not json`), probeResponse(200, `{"delay":99999}`),
		probeControl(func(*http.Request) (int, string, error) { return 0, "", errors.New("local control offline") }),
	} {
		r := runProbe(s, c)
		n, _ = s.Get("n")
		if r.Kind != ProbeControlError || r.Applied || n != first || s.LastProbe().ControlErrors != 1 {
			t.Fatalf("control error penalized node: %+v", r)
		}
	}
	if r := runProbe(s, probeResponse(504, `{"message":"Timeout"}`)); r.Kind != ProbeFailure || !r.Applied {
		t.Fatalf("timeout: %+v", r)
	}
	n, _ = s.Get("n")
	if n.ProbeFailures != 2 || n.Alive || n.Healthy() || s.LastProbe().Failed != 1 {
		t.Fatal("two real failures must demote")
	}
	if r := runProbe(s, probeResponse(200, `{"delay":73}`)); !r.Applied || !r.OK || r.Kind != ProbeOK {
		t.Fatalf("%+v", r)
	}
	n, _ = s.Get("n")
	if !n.Healthy() || n.ProbeState() != ProbeMeasured || n.ProbeFailures != 0 || n.EffectiveDelayMS() != 73 || s.LastProbe().Succeeded != 1 {
		t.Fatalf("did not recover: %+v", n)
	}
	s.update("n", func(x *Node) { x.ProbedAt = time.Now().Add(-ProbeTTL) })
	n, _ = s.Get("n")
	if n.ProbeState() != ProbeStale || n.EffectiveDelayMS() != -1 || n.Score() != 500 {
		t.Fatal("stale data used for ranking")
	}
}

func TestHealthTargetHistoryIsolated(t *testing.T) {
	s := newNodeSet()
	now := time.Now().Add(-time.Minute)
	other := "https://other.invalid/test"
	p := ProxyItem{Name: "n", Type: "ss", Alive: false, History: []DelayHistory{{Time: now, Delay: 1}}, Extra: map[string]ProxyState{other: {Alive: true, History: []DelayHistory{{Time: now, Delay: 9}}}}}
	refresh := func() *Node {
		data, err := json.Marshal(map[string]any{"proxies": map[string]ProxyItem{"n": p}})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Refresh(context.Background(), probeResponse(200, string(data)), nil); err != nil {
			t.Fatal(err)
		}
		n, _ := s.Get("n")
		return n
	}
	if n := refresh(); n.ProbeState() != ProbeUntested || !n.Alive || p.DelayForURL("") != -1 || p.DelayForURL(other) != 9 {
		t.Fatalf("global/other target leaked: %+v", n)
	}
	p.Extra[DefaultDelayTestURL] = ProxyState{Alive: true, History: []DelayHistory{{Time: now, Delay: 77}}}
	if n := refresh(); !n.Alive || n.DelayMS != 77 {
		t.Fatalf("global alive overrode target: %+v", n)
	}
	p.Alive = true
	p.Extra[DefaultDelayTestURL] = ProxyState{History: []DelayHistory{{Time: now, Delay: 77}, {Time: now.Add(time.Second)}}}
	for range 2 {
		if n := refresh(); !n.Alive || n.ProbeFailures != 1 || n.EffectiveDelayMS() != -1 {
			t.Fatalf("replayed failure: %+v", n)
		}
	}
	p.Extra[DefaultDelayTestURL] = ProxyState{History: []DelayHistory{{Time: now.Add(time.Second)}, {Time: now.Add(2 * time.Second)}}}
	if n := refresh(); n.Alive || n.ProbeFailures != 2 {
		t.Fatalf("second failure missing: %+v", n)
	}
	s.DelayAll(context.Background(), probeResponse(200, `{"delay":44}`), nil, other, time.Second, 1)
	if n := refresh(); !n.Alive || n.DelayMS != 44 || n.ProbeFailures != 0 {
		t.Fatalf("custom target replaced: %+v", n)
	}
}

func TestHealthRoundSuperseded(t *testing.T) {
	for _, mode := range []string{"replace", "metadata", "newer"} {
		t.Run(mode, func(t *testing.T) {
			s := probeSet()
			started, release := make(chan struct{}), make(chan struct{})
			slow := probeControl(func(req *http.Request) (int, string, error) {
				close(started)
				<-release
				return 503, `{"message":"An error occurred in the delay test"}`, nil
			})
			done := make(chan DelayResult, 1)
			go func() { done <- runProbe(s, slow) }()
			<-started
			switch mode {
			case "replace":
				s.Replace([]*Node{{Name: "n", Alive: true, DelayMS: 17}})
			case "metadata":
				s.update("n", func(n *Node) { n.Group = "updated" })
			case "newer":
				runProbe(s, probeResponse(200, `{"delay":22}`))
			}
			before, _ := s.Get("n")
			close(release)
			r := <-done
			after, _ := s.Get("n")
			if r.Applied || r.Kind != ProbeFailure || before != after {
				t.Fatalf("stale result applied: %+v", r)
			}
			sum := s.LastProbe()
			if (mode == "newer" && sum.Succeeded != 1) || (mode != "newer" && sum.Superseded != 1) {
				t.Fatalf("bad summary: %+v", sum)
			}
		})
	}
}

func TestHealthWorkersOrderAndCancellation(t *testing.T) {
	const count = 512
	const workers = 3
	s := newNodeSet()
	var nodes []*Node
	for i := range count {
		nodes = append(nodes, &Node{Name: strconv.Itoa(i), Alive: true, DelayMS: -1})
	}
	s.Replace(nodes)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	var started sync.WaitGroup
	started.Add(workers)
	ctl := probeControl(func(req *http.Request) (int, string, error) {
		if calls.Add(1) <= workers {
			started.Done()
		}
		<-req.Context().Done()
		return 0, "", req.Context().Err()
	})
	done := make(chan []DelayResult, 1)
	go func() { done <- s.DelayAll(ctx, ctl, nil, "", time.Second, workers) }()
	started.Wait()
	cancel()
	res := <-done
	if calls.Load() != workers || len(res) != count || s.LastProbe().Canceled != count {
		t.Fatalf("requests=%d: %+v", calls.Load(), s.LastProbe())
	}
	for i, r := range res {
		n, _ := s.Get(r.Node)
		if r.Node != nodes[i].Name || r.Kind != ProbeCanceled || r.Applied || n != nodes[i] {
			t.Fatalf("idx=%d: %+v", i, r)
		}
	}
}

func TestHealthTimeoutBudgets(t *testing.T) {
	ctl := probeResponse(200, `{"delay":1}`)
	for _, tc := range []struct {
		api, requested time.Duration
		want           string
	}{
		{time.Minute, time.Hour, "32767"}, {5 * time.Second, 5 * time.Second, "4750"}, {time.Second, time.Nanosecond, "1"}, {100 * time.Millisecond, 0, "90"},
	} {
		ctl.timeout = tc.api
		query, budget, err := ctl.delayQuery(context.Background(), "", tc.requested)
		q, _ := url.ParseQuery(query)
		if err != nil || q.Get("timeout") != tc.want || budget > tc.api || q.Get("url") != DefaultDelayTestURL {
			t.Fatalf("%v: %s %s %v", tc, query, budget, err)
		}
	}
	for _, bad := range []string{"bad", "http://", "ftp://example.invalid", "https://host.invalid:99999/"} {
		if _, err := ctl.Delay(context.Background(), "n", bad, time.Second); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	ctl = probeControl(func(req *http.Request) (int, string, error) {
		<-req.Context().Done()
		return 0, "", req.Context().Err()
	})
	ctl.timeout = 20 * time.Millisecond
	s := probeSet()
	if r := runProbe(s, ctl); r.Kind != ProbeControlError || r.Applied {
		t.Fatalf("control timeout %+v", r)
	}
	short, cancel := context.WithTimeout(context.Background(), -time.Second)
	defer cancel()
	if r := s.DelayAll(short, ctl, nil, "", time.Second, 1)[0]; r.Kind != ProbeCanceled || r.Applied {
		t.Fatalf("caller timeout %+v", r)
	}
}

func TestHealthFilterNoPerNodeAllocations(t *testing.T) {
	n := &Node{Name: "n", Type: "SS", Group: " hk ", Alive: true}
	f := NodeFilter{Groups: []string{" ", " HK"}, Types: []string{"ss"}, HealthyOnly: true}
	if !f.Match(n) || !(NodeFilter{Types: []string{" "}}).Match(n) {
		t.Fatal("filter changed")
	}
	if got := testing.AllocsPerRun(100, func() { _ = f.Match(n) }); got != 0 {
		t.Fatalf("Match allocated %.0f", got)
	}
}

func TestHealthConcurrentStats(t *testing.T) {
	s := probeSet()
	n, _ := s.Get("n")
	stats := n.runtimeStats()
	const count = 200
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range count {
				current, _ := s.Get("n")
				runtime := current.runtimeStats()
				runtime.inflight.Add(1)
				_ = current.Score()
				runtime.okCount.Add(1)
				runtime.inflight.Add(-1)
			}
		}()
	}
	close(start)
	for range count {
		s.update("n", func(n *Node) { n.Group = "test" })
		s.Replace([]*Node{{Name: "n", Alive: true, DelayMS: 20}})
	}
	wg.Wait()
	current, _ := s.Get("n")
	if current.runtimeStats() != stats || current.Inflight() != 0 || stats.okCount.Load() != 4*count {
		t.Fatalf("lost stats: inflight=%d ok=%d", current.Inflight(), stats.okCount.Load())
	}
}

func TestHealthDoNotDemoteFromStaleHistory(t *testing.T) {
	old := time.Now().Add(-2 * ProbeTTL)
	p := ProxyItem{Extra: map[string]ProxyState{DefaultDelayTestURL: {History: []DelayHistory{{Time: old}, {Time: old.Add(time.Second)}}}}}
	n := &Node{Alive: true, DelayMS: -1}
	n.mergeHistory(p)
	if n.ProbeState() != ProbeStale || !n.Healthy() || n.ProbeFailures != 0 || n.EffectiveDelayMS() != -1 {
		t.Fatalf("stale history demoted node: %+v", n)
	}
	n.recordProbe(DefaultDelayTestURL, time.Now(), -1)
	if n.ProbeFailures != 1 || !n.Alive {
		t.Fatal("stale strike reused")
	}
	n.recordProbe("https://other.invalid/", time.Now(), -1)
	if n.ProbeFailures != 1 || !n.Alive {
		t.Fatal("strike reused for another target")
	}
}

func TestHealthMixedRound(t *testing.T) {
	s := newNodeSet()
	s.Replace([]*Node{{Name: "ok", Alive: true}, {Name: "fail", Alive: true}, {Name: "control", Alive: true}})
	ctl := probeControl(func(req *http.Request) (int, string, error) {
		switch req.URL.Path {
		case "/proxies/ok/delay":
			return 200, `{"delay":13}`, nil
		case "/proxies/fail/delay":
			return 504, `{"message":"Timeout"}`, nil
		default:
			return 401, `{"message":"private"}`, nil
		}
	})
	got := s.DelayAll(context.Background(), ctl, []string{"fail", "ok", "control"}, "", time.Second, 2)
	sum := s.LastProbe()
	if sum.Total != 3 || sum.Failed != 1 || sum.Succeeded != 1 || sum.ControlErrors != 1 || sum.Canceled != 0 || sum.Superseded != 0 || sum.StartedAt.IsZero() || sum.FinishedAt.Before(sum.StartedAt) {
		t.Fatalf("%+v", sum)
	}
	if got[0].Kind != ProbeFailure || !got[1].OK || got[2].Applied || !strings.Contains(got[2].Error, "401") || strings.Contains(got[2].Error, "private") {
		t.Fatalf("%+v", got)
	}
}

func TestHealthReAdmitAfterRequestFailures(t *testing.T) {
	s := probeSet()
	n, _ := s.Get("n")
	n.runtimeStats().failCount.Store(3)
	if n.Healthy() {
		t.Fatal("failed node should be excluded")
	}
	runProbe(s, probeResponse(200, `{"delay":15}`))
	n, _ = s.Get("n")
	if !n.Healthy() {
		t.Fatal("successful probe did not restore eligibility")
	}
}
