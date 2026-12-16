package mihomopool

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// 配额调度。
//
// 目的：防止某一个订阅吃掉全部并发。
//
// 典型场景——池里有三个订阅：A 便宜但限速低、B 贵但快、C 不稳定。
// 不设配额时，延迟最低的 A 会被打满，B 完全闲置，A 一被限速整体就崩。
// 设了配额（A 最多 50%），调度器会把剩余流量分给 B/C。
//
// 判定口径：以「该订阅在飞数 / 全局在飞数」为占比，
// 与 spec.Quota 比较。全局在飞为 0 时视为不超（首个请求总能通过）。

// quotaTracker 记录每个订阅的在飞数。
type quotaTracker struct {
	inline    atomic.Int64 // 执行器的无订阅节点独立计数；占比计算时仍计入分母。
	limited   atomic.Bool
	waiting   atomic.Bool
	mu        sync.Mutex
	inflight  map[string]int64
	total     int64
	available chan struct{}      // 仅有等待者时创建。释放名额时一次唤醒全部筛选范围的等待者。
	limits    map[string]float64 // 订阅名 → 最大占比
}

// newQuotaTracker 构造配额跟踪器。
func newQuotaTracker() *quotaTracker {
	return &quotaTracker{
		inflight: make(map[string]int64),
		limits:   make(map[string]float64),
	}
}

// SetLimit 设置订阅的配额上限（0 表示不限）。
func (q *quotaTracker) SetLimit(sub string, ratio float64) {
	if sub == "" {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if ratio <= 0 || ratio >= 1 {
		delete(q.limits, sub)
		q.limited.Store(len(q.limits) > 0)
		return
	}
	q.limits[sub] = ratio
	q.limited.Store(true)
}

// Acquire 尝试为某订阅占一个在飞名额。
//
// 返回 false 表示该订阅已到配额上限，调用方应换一个订阅的节点。
// sub 为空（inline 节点）时不参与配额判定，永远放行。
func (q *quotaTracker) Acquire(sub string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.allowed(sub) {
		return false
	}
	q.acquire(sub)
	return true
}

// allowed、acquire、release 均由持有 q.mu 的调用方使用。
func (q *quotaTracker) allowed(sub string) bool {
	limit, ok := q.limits[sub]
	total := q.total + q.inline.Load()
	return !ok || total == 0 || float64(q.inflight[sub]+1)/float64(total+1) <= limit
}
func (q *quotaTracker) acquire(sub string) { q.inflight[sub]++; q.total++ }
func (q *quotaTracker) release(sub string) {
	if q.inflight[sub] == 0 {
		return
	}
	q.inflight[sub]--
	q.total--
	if q.inflight[sub] == 0 {
		delete(q.inflight, sub)
	}
}

// Release 仅释放该订阅实际持有的名额，重复释放不影响其他订阅。
func (q *quotaTracker) Release(sub string) { q.mu.Lock(); q.release(sub); q.mu.Unlock() }

// reserve 按最新负载筛选并同时占用节点和配额。调用方传入独占的候选切片。
// 没有限额时不把分发器扫描串行化；有配额时判定和计数必须在同一个临界区。
func (q *quotaTracker) reserve(nodes []*Node, perNode int, d *Dispatcher, key string, tried map[string]bool) (*Node, <-chan struct{}, error) {
	limited := q.limited.Load()
	if limited {
		q.mu.Lock()
		defer q.mu.Unlock()
	}
	usable := nodes[:0]
	for _, n := range nodes {
		if perNode <= 0 || n.Inflight() < int64(perNode) {
			usable = append(usable, n)
		}
	}
	if len(usable) == 0 {
		if !limited {
			q.mu.Lock()
			defer q.mu.Unlock()
		}
		// 先开启释放通知，再复查名额，避免注册窗口丢失唤醒。
		q.waiting.Store(true)
		for _, n := range nodes {
			if n.Inflight() < int64(perNode) {
				if q.available == nil {
					q.waiting.Store(false)
				}
				return nil, nil, nil
			}
		}
		if q.available == nil {
			q.available = make(chan struct{})
		}
		return nil, q.available, nil
	}
	if limited {
		usable = q.filterLocked(usable)
	}
	if len(tried) > 0 {
		fresh := usable[:0]
		for _, n := range usable {
			if !tried[n.Name] {
				fresh = append(fresh, n)
			}
		}
		if len(fresh) > 0 {
			usable = fresh
		}
	}
	n := usable[0]
	if len(usable) > 1 {
		var err error
		n, err = d.Pick(usable, key)
		if err != nil {
			return nil, nil, err
		}
	}
	if !limited && n.Subscription != "" {
		q.mu.Lock()
		defer q.mu.Unlock()
		if len(q.limits) > 0 {
			return nil, nil, nil
		}
	}
	in := &n.runtimeStats().inflight
	cur := in.Load()
	if perNode > 0 && cur >= int64(perNode) || !in.CompareAndSwap(cur, cur+1) {
		return nil, nil, nil
	}
	if n.Subscription == "" {
		q.inline.Add(1)
	} else {
		q.acquire(n.Subscription)
	}
	return n, nil, nil
}

func (q *quotaTracker) releaseNode(n *Node) {
	if n.Subscription == "" {
		n.runtimeStats().inflight.Add(-1)
		q.inline.Add(-1)
		if !q.waiting.Load() {
			return
		}
		q.mu.Lock()
	} else {
		q.mu.Lock()
		n.runtimeStats().inflight.Add(-1)
		q.release(n.Subscription)
	}
	if q.available != nil {
		close(q.available)
		q.available = nil
	}
	q.waiting.Store(false)
	q.mu.Unlock()
}

// Snapshot 返回当前占比，便于观测。
func (q *quotaTracker) Snapshot() map[string]float64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make(map[string]float64, len(q.inflight))
	inline := q.inline.Load()
	total := q.total + inline
	if total == 0 {
		return out
	}
	for sub, n := range q.inflight {
		out[sub] = float64(n) / float64(total)
	}
	if inline != 0 {
		out[""] = float64(inline+q.inflight[""]) / float64(total)
	}
	return out
}

// filterByQuota 从候选里剔除已超配额的订阅节点。
//
// 保留原则：只要还有空闲配额的订阅节点可用就用它们；
// 全部超配额时退回原始候选（宁可略超配额，也不让请求无节点可用）。
func (q *quotaTracker) filterByQuota(candidates []*Node) []*Node {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.filterLocked(candidates)
}
func (q *quotaTracker) filterLocked(candidates []*Node) []*Node {
	if len(q.limits) == 0 || q.total+q.inline.Load() == 0 {
		return candidates
	}
	out := make([]*Node, 0, len(candidates))
	for _, n := range candidates {
		if n != nil && q.allowed(n.Subscription) {
			out = append(out, n)
		}
	}
	// 保留原有软配额：只有全部超额时才回退，但实际在飞仍需入账。
	if len(out) == 0 {
		return candidates
	}
	return out
}

// DescribeQuota 生成人类可读的配额说明。
func (q *quotaTracker) DescribeQuota() string {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.limits) == 0 {
		return "未设置配额"
	}
	total := q.total + q.inline.Load()
	if total == 0 {
		return fmt.Sprintf("已设 %d 个配额，当前无在飞", len(q.limits))
	}
	s := ""
	for sub, limit := range q.limits {
		cur := float64(q.inflight[sub]) / float64(total)
		s += fmt.Sprintf("%s:%.0f%%/%.0f%% ", sub, cur*100, limit*100)
	}
	return s
}
