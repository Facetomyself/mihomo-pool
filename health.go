package mihomopool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// ProbeTTL 是测量结果参与调度的有效期；过期延迟不再被当成实时值。
const ProbeTTL = 5 * time.Minute

// ProbeState 表示最近一次有效测量的状态，与当前是否允许派发相互独立。
type ProbeState string

const (
	ProbeUntested ProbeState = "untested"
	ProbeMeasured ProbeState = "measured"
	ProbeStale    ProbeState = "stale"
	ProbeFailed   ProbeState = "failed"
)

// ProbeState 返回当前状态。兼容手动构造且只指定了正延迟的 Node。
func (n *Node) ProbeState() ProbeState {
	if !n.ProbedAt.IsZero() && time.Since(n.ProbedAt) >= ProbeTTL {
		return ProbeStale
	}
	if n.ProbeFailures > 0 {
		return ProbeFailed
	}
	if n.DelayMS > 0 {
		return ProbeMeasured
	}
	return ProbeUntested
}

// EffectiveDelayMS 返回当前有效的测量延迟；不可用时为 -1。
func (n *Node) EffectiveDelayMS() int64 {
	if n.ProbeState() != ProbeMeasured {
		return -1
	}
	return n.DelayMS
}

// recordProbe 只修改尚未发布的快照；失败仅指得到内核明确的失败响应。
func (n *Node) recordProbe(target string, at time.Time, delay int64) {
	if probeTarget(n.probeURL) != target {
		n.ProbeFailures = 0
		n.Alive = true
	}
	if at.Sub(n.ProbedAt) >= ProbeTTL {
		n.ProbeFailures = 0
	}
	n.probeURL, n.ProbedAt = target, at
	if delay > 0 {
		n.Alive, n.DelayMS, n.ProbeFailures = true, delay, 0
		return
	}
	n.ProbeFailures++
	n.DelayMS = -1
	if n.ProbeFailures >= 2 {
		n.Alive = false
	}
}

// mergeHistory 只认 extra[当前目标]。全局 alive/history 可能来自另一个 URL；
// 没有匹配历史时，不能据此推断本目标成功或失败。相同时间戳不重复计数。
func (n *Node) mergeHistory(item ProxyItem) {
	target := probeTarget(n.probeURL)
	state, ok := item.Extra[target]
	if !ok || len(state.History) == 0 {
		return
	}
	last := state.History[len(state.History)-1]
	if (last.Delay > 0) != state.Alive {
		return
	} // 内核读快照时状态和队列可能不同步
	now := time.Now()
	for _, row := range state.History {
		if row.Delay < 0 || row.Delay > 65535 || !row.Time.After(n.ProbedAt) || row.Time.After(now) {
			continue
		}
		// 历史首次导入时，过期的失败可标记 stale，不能把新节点直接摘除。
		if now.Sub(row.Time) >= ProbeTTL {
			n.probeURL, n.ProbedAt, n.ProbeFailures = target, row.Time, 0
			n.DelayMS = row.Delay
			if row.Delay == 0 {
				n.DelayMS = -1
			}
			continue
		}
		n.recordProbe(target, row.Time, row.Delay)
	}
}

// ProbeKind 区分节点测量和控制面/调用方导致的不可判定结果。
type ProbeKind string

const (
	ProbeOK           ProbeKind = "ok"
	ProbeFailure      ProbeKind = "failure"
	ProbeControlError ProbeKind = "control_error"
	ProbeCanceled     ProbeKind = "canceled"
)

// DelayResult 按输入顺序返回。Applied 标记结果是否真正写入当前节点快照。
type DelayResult struct {
	Node    string
	DelayMS int64
	OK      bool
	Error   string
	Kind    ProbeKind
	Applied bool
}

// ProbeSummary 为最近完成的整轮结果。Superseded 是前两类中未写入快照的子集。
type ProbeSummary struct {
	Total, Succeeded, Failed, ControlErrors, Canceled, Superseded int
	StartedAt, FinishedAt                                         time.Time
}

// LastProbe 不会被启动较早、返回较晚的旧轮次覆盖。
func (s *NodeSet) LastProbe() ProbeSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastProbe
}

// v1.19.34 的 getProxyDelay 有明确的状态码与消息组合。不能只按 HTTP 5xx
// 判断失败：反向代理、鉴权、传输、解码和控制客户端超时均不构成节点证据。
func isProbeFailure(err error) bool {
	var api *APIError
	if !errors.As(err, &api) {
		return false
	}
	var body struct {
		Message string `json:"message"`
	}
	if json.Unmarshal([]byte(api.Body), &body) != nil {
		return false
	}
	return (api.Code == http.StatusServiceUnavailable && body.Message == "An error occurred in the delay test") ||
		(api.Code == http.StatusGatewayTimeout && body.Message == "Timeout")
}

func probeOne(ctx context.Context, ctl *Control, name, target string, timeout time.Duration) DelayResult {
	r := DelayResult{Node: name, DelayMS: -1}
	if err := ctx.Err(); err != nil {
		r.Kind, r.Error = ProbeCanceled, err.Error()
		return r
	}
	delay, err := ctl.Delay(ctx, name, target, timeout)
	switch {
	case ctx.Err() != nil:
		r.Kind, r.Error = ProbeCanceled, ctx.Err().Error()
	case err == nil:
		r.Kind, r.OK, r.DelayMS = ProbeOK, true, delay
	case isProbeFailure(err):
		r.Kind, r.Error = ProbeFailure, "mihomo-pool: 节点测速失败"
	default:
		r.Kind, r.Error = ProbeControlError, "mihomo-pool: 测速控制面错误"
		// 不把带 query 的 URL、响应原文或凭据放入汇总结果。
		var api *APIError
		if errors.As(err, &api) {
			r.Error = fmt.Sprintf("mihomo-pool: 测速控制面 HTTP %d", api.Code)
		} else if errors.Is(err, context.DeadlineExceeded) {
			r.Error = "mihomo-pool: 测速控制面超时"
		}
	}
	return r
}

// DelayAll 使用固定数量的 worker，输入顺序和返回顺序一致。全轮预先捕获
// 节点快照；排队期间发生 Replace、Refresh、元数据更新或新一轮测试时，
// 旧的完成回调不能写入新快照。重复名字同轮最多记一次有效结果。
func (s *NodeSet) DelayAll(ctx context.Context, ctl *Control, names []string, testURL string, timeout time.Duration, concurrency int) []DelayResult {
	target := probeTarget(testURL)
	s.mu.Lock()
	s.round++
	round := s.round
	if len(names) == 0 {
		names = s.order
	}
	summary := ProbeSummary{StartedAt: time.Now(), Total: len(names)}
	if s.probing == nil {
		s.probing = make(map[string]uint64)
	}
	snapshots := make([]*Node, len(names))
	for i, name := range names {
		snapshots[i] = s.nodes[name]
		if snapshots[i] != nil {
			s.probing[name] = round
		}
	}
	s.mu.Unlock()

	if concurrency <= 0 {
		concurrency = 16
	}
	workers := min(len(names), concurrency, 128)
	var results []DelayResult
	if len(names) > 0 {
		results = make([]DelayResult, len(names))
	}
	var cursor atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				i := int(cursor.Add(1) - 1)
				if i >= len(names) {
					return
				}
				name := names[i]
				r := probeOne(ctx, ctl, name, target, timeout)
				if r.OK || r.Kind == ProbeFailure {
					s.mu.Lock()
					if err := ctx.Err(); err != nil {
						r = DelayResult{Node: name, DelayMS: -1, Kind: ProbeCanceled, Error: err.Error()}
					} else if old := snapshots[i]; old != nil && s.nodes[name] == old && s.probing[name] == round {
						cp := cloneNode(old)
						cp.recordProbe(target, time.Now(), r.DelayMS)
						// A later successful probe may re-admit a circuit that
						// cannot recover by request success while it is excluded.
						if stats := cp.runtimeStats(); r.OK {
							if fails := stats.failCount.Load(); fails >= 3 && stats.lastFail.Load() < summary.StartedAt.UnixNano() {
								stats.failCount.CompareAndSwap(fails, 0)
							}
						}
						s.nodes[name] = cp
						r.Applied = true
					}
					s.mu.Unlock()
				}
				results[i] = r
			}
		}()
	}
	wg.Wait()
	for _, r := range results {
		switch r.Kind {
		case ProbeOK:
			summary.Succeeded++
		case ProbeFailure:
			summary.Failed++
		case ProbeControlError:
			summary.ControlErrors++
		case ProbeCanceled:
			summary.Canceled++
		}
		if (r.OK || r.Kind == ProbeFailure) && !r.Applied {
			summary.Superseded++
		}
	}
	summary.FinishedAt = time.Now()
	s.mu.Lock()
	if round > s.lastRound {
		s.lastRound, s.lastProbe = round, summary
	}
	s.mu.Unlock()
	return results
}
