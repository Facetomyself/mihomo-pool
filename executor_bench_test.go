package mihomopool

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"
)

// No sockets or kernel: isolate routing, scheduling, and HTTP request overhead.
type executorBenchTransport struct{}

func (executorBenchTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Request: r}, nil
}

func BenchmarkExecutorDo(b *testing.B)      { benchmarkExecutor(b, false) }
func BenchmarkExecutorForEach(b *testing.B) { benchmarkExecutor(b, true) }

func benchmarkExecutor(b *testing.B, batch bool) {
	for _, count := range []int{1, 32, 128} {
		for _, workers := range []int{8, 16, 32, 64} {
			b.Run(fmt.Sprintf("nodes=%d/workers=%d", count, workers), func(b *testing.B) {
				p := &Pool{nodes: newNodeSet()}
				d, err := NewDispatcher(StrategyLeastInflight)
				if err != nil {
					b.Fatal(err)
				}
				p.disp.Store(d)
				ns := make([]*Node, count)
				for i := range ns {
					ns[i] = &Node{Name: fmt.Sprintf("n%03d", i), Alive: true, DelayMS: 50, Port: 12000 + i, ProxyURL: fmt.Sprintf("http://127.0.0.1:%d", 12000+i)}
				}
				p.nodes.Replace(ns)
				e := newExecutor(p)
				p.exec = e
				b.Cleanup(e.Close)
				e.Configure(ExecutorConfig{Workers: workers, Queue: workers * 2, PerNode: workers, Transport: func(string) http.RoundTripper { return executorBenchTransport{} }})
				ctx := context.Background()
				req := &Request{URL: "https://benchmark.invalid/", SkipBody: true}
				reqs := make([]*Request, 1024)
				for i := range reqs {
					reqs[i] = req
				}
				if r := e.Do(ctx, req); !r.OK() || r.ProxyURL == "" {
					b.Fatalf("warmup: %+v", r)
				}
				// Sample at most 64K operations. Do records end-to-end request latency;
				// ForEach records the latency of the whole 1024-request batch.
				stride := 1 + (b.N-1)/65536
				samples := make([]int64, 1+(b.N-1)/stride)
				report := func(unit string) {
					slices.Sort(samples)
					for _, p := range []int{50, 95, 99} {
						b.ReportMetric(float64(samples[(p*len(samples)-1)/100]), fmt.Sprintf("p%d-ns/%s", p, unit))
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				if batch {
					done := 0
					for i := 0; i < b.N; i++ {
						start := time.Now()
						if err := e.ForEach(ctx, reqs, func(r *Response) {
							if r.OK() && r.ProxyURL != "" {
								done++
							}
						}); err != nil {
							b.Fatal(err)
						}
						if i%stride == 0 {
							samples[i/stride] = time.Since(start).Nanoseconds()
						}
					}
					b.StopTimer()
					report("batch")
					if done != b.N*len(reqs) {
						b.Fatalf("completed %d/%d", done, b.N*len(reqs))
					}
					b.ReportMetric(float64(done)/b.Elapsed().Seconds(), "req/s")
					return
				}
				var wg sync.WaitGroup
				wg.Add(workers)
				for j := 0; j < workers; j++ {
					go func(j int) {
						defer wg.Done()
						for i := j; i < b.N; i += workers {
							start := time.Now()
							if r := e.Do(ctx, req); !r.OK() || r.ProxyURL == "" {
								b.Errorf("request: %+v", r)
								return
							}
							if i%stride == 0 {
								samples[i/stride] = time.Since(start).Nanoseconds()
							}
						}
					}(j)
				}
				wg.Wait()
				b.StopTimer()
				report("req")
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "req/s")
			})
		}
	}
}
