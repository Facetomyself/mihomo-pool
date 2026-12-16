package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	mihomopool "github.com/Facetomyself/mihomo-pool"
)

func batchEcho(_ context.Context, req *mihomopool.Request) (<-chan *mihomopool.Response, error) {
	ch := make(chan *mihomopool.Response, 1)
	ch <- &mihomopool.Response{Status: 200, Tag: req.Tag, Node: req.URL}
	return ch, nil
}

func TestBatchStreamBeforeEOF(t *testing.T) {
	for _, tc := range []struct{ name, first, rest string }{
		{"array", " \n[ {\"url\":\"first\"}", ",{\"url\":\"second\"}]"},
		{"jsonl", "\r\n{\"url\":\"first\"}\r\n", "{\"url\":\"second\"}\n"},
		{"lines", " first \n", "second"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, w := io.Pipe()
			defer w.Close()
			out, sink := io.Pipe()
			defer out.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			end := make(chan error, 1)
			go func() {
				defer sink.Close()
				failed, err := runBatchStream(ctx, r, sink, batchEcho, 4, 100, 0, false)
				if failed && err == nil {
					err = errors.New("unexpected request failure")
				}
				end <- err
			}()
			if _, err := io.WriteString(w, tc.first); err != nil {
				t.Fatal(err)
			}
			dec := json.NewDecoder(out)
			var first, second responseMsg
			if err := dec.Decode(&first); err != nil || first.Node != "first" || first.ID != "#0" {
				t.Fatalf("before EOF: %+v %v", first, err)
			}
			if _, err := io.WriteString(w, tc.rest); err != nil {
				t.Fatal(err)
			}
			w.Close()
			if err := dec.Decode(&second); err != nil || second.Node != "second" || second.ID != "#1" {
				t.Fatalf("second: %+v %v", second, err)
			}
			if err := <-end; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBatchStreamWindowAndCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	writes := make(chan string, 4)
	slow := make(chan *mihomopool.Response, 1)
	fast := make(chan *mihomopool.Response, 1)
	submit := func(ctx context.Context, req *mihomopool.Request) (<-chan *mihomopool.Response, error) {
		writes <- req.URL
		switch req.URL {
		case "slow":
			return slow, nil
		case "fast":
			return fast, nil
		}
		return batchEcho(ctx, req)
	}
	input := io.NopCloser(strings.NewReader("slow\nfast\nthird\n"))
	r, w := io.Pipe()
	defer r.Close()
	end := make(chan error, 1)
	go func() { defer w.Close(); _, err := runBatchStream(ctx, input, w, submit, 2, 10, 0, false); end <- err }()
	for i := 0; i < 2; i++ {
		select {
		case u := <-writes:
			if u == "third" {
				t.Fatal("window exceeded")
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	fast <- &mihomopool.Response{Status: 200}
	select {
	case u := <-writes:
		t.Fatalf("read ahead of blocked consumer: %s", u)
	case <-time.After(20 * time.Millisecond):
	}
	dec := json.NewDecoder(r)
	for _, id := range []string{"#1", "#2", "#0"} {
		if id == "#0" {
			slow <- &mihomopool.Response{Status: 200}
		}
		var result responseMsg
		if err := dec.Decode(&result); err != nil || result.ID != id {
			t.Fatalf("want %s got %+v %v", id, result, err)
		}
	}
	if err := <-end; err != nil {
		t.Fatal(err)
	}
}

func TestBatchStreamCancellationAndBrokenPipe(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprint(broken), func(t *testing.T) {
			r, w := io.Pipe()
			defer w.Close()
			out, sink := io.Pipe()
			defer out.Close()
			defer sink.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			end := make(chan error, 1)
			go func() { _, err := runBatchStream(ctx, r, sink, batchEcho, 4, 10, 0, false); end <- err }()
			if _, err := io.WriteString(w, "url\n"); err != nil {
				t.Fatal(err)
			}
			want := error(context.Canceled)
			if broken {
				out.Close()
				want = io.ErrClosedPipe
			} else {
				cancel()
			}
			select {
			case err := <-end:
				if !errors.Is(err, want) {
					t.Fatalf("want %v got %v", want, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("stalled on open stdin")
			}
		})
	}
}

func TestBatchStreamErrorsAndDefaults(t *testing.T) {
	for _, bad := range []string{"", "[]", `[{"url":"one"}`, `[{"url":"one"}]garbage`, "one\n{bad\n"} {
		_, err := runBatchStream(context.Background(), io.NopCloser(strings.NewReader(bad)), io.Discard, batchEcho, 2, 100, 0, false)
		if err == nil {
			t.Fatalf("accepted invalid input %q", bad)
		}
	}
	data := `[{"url":"x","tag":"A","id":"same"},{"url":"y","tag":"B","id":"same","allow_direct":false,"retries":0},{"tag":"C"}]`
	submit := func(ctx context.Context, req *mihomopool.Request) (<-chan *mihomopool.Response, error) {
		if req.Timeout != 100*time.Millisecond || (req.URL == "x" && (!req.AllowDirect || req.Retries != 2)) || (req.URL == "y" && (req.AllowDirect || req.Retries != 0)) {
			return nil, errors.New("bad defaults")
		}
		return batchEcho(ctx, req)
	}
	var buf bytes.Buffer
	failed, err := runBatchStream(context.Background(), io.NopCloser(strings.NewReader(data)), &buf, submit, 1, 100, 2, true)
	if !failed || err != nil {
		t.Fatalf("failed=%v err=%v", failed, err)
	}
	dec := json.NewDecoder(&buf)
	for i, tag := range []string{"A", "B", "C"} {
		var result responseMsg
		if err := dec.Decode(&result); err != nil || result.Tag != tag || result.OK != (i < 2) || (i < 2 && result.ID != "same") {
			t.Fatalf("%+v %v", result, err)
		}
	}
}

func TestBatchCollectCollisionsAndReverseCompletion(t *testing.T) {
	msgs, err := readBatchInput(strings.NewReader(`[{"url":"a","id":"x","tag":"dup"},{"url":"b","id":"x~2"},{"url":"c","id":"x","tag":"dup"},{"id":"#4","tag":"invalid"},{"url":"d"}]`), 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	each := func(_ context.Context, reqs []*mihomopool.Request, fn func(*mihomopool.Response)) error {
		for i := len(reqs) - 1; i >= 0; i-- {
			fn(&mihomopool.Response{Tag: reqs[i].Tag, Status: 200, Node: reqs[i].URL})
		}
		return nil
	}
	var buf bytes.Buffer
	failed, err := runBatchCollect(context.Background(), each, msgs, &buf, true)
	if !failed || err != nil {
		t.Fatalf("%v %v", failed, err)
	}
	var arr []responseMsg
	if err = json.Unmarshal(buf.Bytes(), &arr); err != nil || len(arr) != len(msgs) {
		t.Fatalf("%s %v", buf.Bytes(), err)
	}
	seen := map[string]bool{}
	for i, r := range arr {
		if seen[r.ID] || r.ID == "" || r.Tag != msgs[i].Tag || r.Node != msgs[i].URL || r.OK != (i != 3) {
			t.Fatalf("%d: %+v", i, r)
		}
		seen[r.ID] = true
	}
}

func TestBatchStrictAttach(t *testing.T) {
	if strictAttach(mihomopool.Options{}) {
		t.Fatal("unspecified")
	}
	for _, o := range []mihomopool.Options{{Secret: "fixture"}, {SecretFile: "fixture"}, {ReadyFile: "fixture"}} {
		if !strictAttach(o) {
			t.Fatal("expected strict attach")
		}
	}
}

// 不启动、不 Attach、没有节点且不允许直连。唯一 worker 在重试等待，
// 其余 Submit 可能阻塞在队列上；取消后所有调用均须能退出。
func TestBatchStreamCancelQueuedSubmit(t *testing.T) {
	pool, err := mihomopool.New(mihomopool.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	pool.ConfigureExecutor(1, 1)
	exec := pool.Executor()
	defer exec.Close()
	const count = 192
	entered := make(chan struct{}, count)
	returned := make(chan struct{}, count)
	submit := func(ctx context.Context, req *mihomopool.Request) (<-chan *mihomopool.Response, error) {
		entered <- struct{}{}
		defer func() { returned <- struct{}{} }()
		return exec.Submit(ctx, req)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	end := make(chan error, 1)
	go func() {
		in := io.NopCloser(strings.NewReader(strings.Repeat("fixture\n", count)))
		_, err := runBatchStream(ctx, in, io.Discard, submit, count, 30000, 20, false)
		end <- err
	}()
	for i := 0; i < count; i++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("window did not fill", i)
		}
	}
	cancel()
	deadline := time.After(3 * time.Second)
	select {
	case err := <-end:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-deadline:
		t.Fatal("stream did not stop")
	}
	for i := 0; i < count; i++ {
		select {
		case <-returned:
		case <-deadline:
			t.Fatalf("only %d submits returned", i)
		}
	}
}

type batchCounter int

func (c *batchCounter) Write(p []byte) (int, error) {
	*c += batchCounter(bytes.Count(p, []byte{'\n'}))
	return len(p), nil
}

func TestBatchStreamLargeInput(t *testing.T) {
	const count = 10000
	r, w := io.Pipe()
	defer r.Close()
	go func() {
		defer w.Close()
		for i := 0; i < count; i++ {
			if _, err := io.WriteString(w, "fixture\n"); err != nil {
				return
			}
		}
	}()
	var got batchCounter
	failed, err := runBatchStream(context.Background(), r, &got, batchEcho, 7, 10, 0, false)
	if failed || err != nil || got != count {
		t.Fatalf("failed=%v err=%v got=%d", failed, err, got)
	}
}
