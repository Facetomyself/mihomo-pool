package mihomopool

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// 节点视图与并发测速。
//
// 节点来源有两条：
//   - inline 节点：Start/Reload 时由配置直接写死，端口在 Bindings 里预先分配
//   - provider 节点：订阅由内核自拉，节点名运行时才知道，没有独立端口
//
// 两类节点都能参与"按延迟/权重分发"，但只有 inline 节点能提供
// 独立端口的强隔离。provider 节点只能经共享端口 + selector 使用，
// 高并发下不要依赖它。

// Node 是模块视角下的一个可用出站。
type Node struct {
	// Name 是 mihomo 里的节点名。
	Name string
	// Type 是节点类型（ss/vmess/trojan/...）。
	Type string
	// Group 是业务分组（inline 节点由 NodeSpec.Group 给出，provider 节点为 provider 名）。
	Group string
	// Provider 是来源 provider，inline 节点为空。
	Provider string
	// ProxyURL 是该节点专属的本地代理地址；provider 节点为空表示无独立端口。
	ProxyURL string
	// Port 是独立本地端口，0 表示没有。
	Port int
	// DelayMS 是快照中的测速延迟；无有效值为 -1。调度请用 EffectiveDelayMS。
	DelayMS int64
	// Alive 是当前目标的可用性判定；首次探测失败不立即下线。
	Alive bool

	// Subscription 是该节点的来源订阅名；inline 节点为空。
	//
	// 这是订阅池的核心字段：配额、权重、统计、去重判定全部按它归集。
	// 同一物理节点若来自不同订阅，会保留为两条独立记录——因为
	// 两个订阅的额度、限速、到期时间是各自独立的，合并会丢失归属。
	Subscription string

	// Tags 是从节点名/类型提取的细粒度标签（地区、倍率、流媒体等）。
	Tags []string

	// ProbedAt 是当前目标最近一次有效探测时间，控制面异常不更新。
	ProbedAt time.Time
	// ProbeFailures 是当前目标连续有效失败次数。
	ProbeFailures int
	probeURL      string

	// 零值和旧的包内构造方式使用内嵌计数器；发布新快照后以 shared 为准。
	nodeStats
	shared *nodeStats
}

// nodeStats 由同名节点的所有快照共享，不复制已使用的 atomic。
type nodeStats struct {
	inflight  atomic.Int64
	okCount   atomic.Int64
	failCount atomic.Int64
	lastFail  atomic.Int64 // unix nano
}

func (n *Node) runtimeStats() *nodeStats {
	if n.shared != nil {
		return n.shared
	}
	return &n.nodeStats
}

// Inflight 返回当前在飞请求数。
func (n *Node) Inflight() int64 { return n.runtimeStats().inflight.Load() }

// Score 返回调度用的综合分，越小越优先。
//
// 打分规则（可解释、无隐藏状态）：
//   - 失败过的节点按失败次数线性抬高基础分，避免反复撞墙
//   - 最近一次失败在 30s 内，额外罚分（冷却）
//   - 延迟 >0 时直接参与比较；未测速按 500ms 计入
//   - 在飞数 × 20ms 作为负载惩罚，天然实现"最少在飞优先"
func (n *Node) Score() int64 {
	delay := n.EffectiveDelayMS()
	if delay <= 0 {
		delay = 500
	}
	base := delay
	stats := n.runtimeStats()
	fails := stats.failCount.Load()
	if fails > 0 {
		// 惩罚线性累加且倍数较高：连续失败 3 次即越过健康阈值，
		// 避免"屡败仍在候选里排前面"。
		base += fails * 800
		if lf := stats.lastFail.Load(); lf > 0 {
			if time.Since(time.Unix(0, lf)) < 30*time.Second {
				base += 600
			}
		}
	}
	base += stats.inflight.Load() * 20
	return base
}

// Healthy 不按瞬时负载或单次延迟摘除节点；业务失败与探测独立记账。
func (n *Node) Healthy() bool {
	return n.Alive && n.runtimeStats().failCount.Load() < 3
}

// NodeFilter 是节点筛选条件。
type NodeFilter struct {
	// Groups 非空时只保留这些分组。
	Groups []string
	// Types 非空时只保留这些类型。
	Types []string
	// RequirePort 为 true 时只保留有独立端口的节点。
	RequirePort bool
	// HealthyOnly 为 true 时丢弃不健康节点。
	HealthyOnly bool
	// NamePrefix 按名字前缀筛选。
	NamePrefix string
}

// Match 判断节点是否满足筛选条件。
func (f NodeFilter) Match(n *Node) bool {
	if f.RequirePort && n.Port == 0 {
		return false
	}
	if f.HealthyOnly && !n.Healthy() {
		return false
	}
	if f.NamePrefix != "" && !strings.HasPrefix(n.Name, f.NamePrefix) {
		return false
	}
	return matchesFold(f.Groups, n.Group) && matchesFold(f.Types, n.Type)
}

// 空白项不参与匹配；全为空白等价于未指定。不为每个节点分配过滤切片。
func matchesFold(list []string, value string) bool {
	anyValue := false
	value = strings.TrimSpace(value)
	for _, item := range list {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		anyValue = true
		if strings.EqualFold(item, value) {
			return true
		}
	}
	return !anyValue
}

// NodeSet 是线程安全的节点集合。
type NodeSet struct {
	mu         sync.RWMutex
	nodes      map[string]*Node
	order      []string
	generation uint64
	round      uint64
	probing    map[string]uint64
	lastRound  uint64
	lastProbe  ProbeSummary
}

// newNodeSet 构造空集合。
func newNodeSet() *NodeSet {
	return &NodeSet{nodes: make(map[string]*Node)}
}

// Replace 用新列表整体替换（保留同名节点的运行期统计）。
//
// 同名节点只共享请求统计；旧快照中的测量结果不会覆盖显式传入的新状态。
func (s *NodeSet) Replace(list []*Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replaceLocked(list)
}

func (s *NodeSet) replaceLocked(list []*Node) {
	next := make(map[string]*Node, len(list))
	order := make([]string, 0, len(list))
	for _, n := range list {
		if n == nil || n.Name == "" {
			continue
		}
		if _, exists := next[n.Name]; exists {
			continue
		}
		if old := s.nodes[n.Name]; old != nil {
			n = cloneWithStats(n, old.runtimeStats())
		}
		next[n.Name] = n
		order = append(order, n.Name)
	}
	s.nodes, s.order = next, order
	s.generation++
	clear(s.probing)
}

// update 对指定节点做写时复制式修改。
//
// 节点字段不原地改：Filter/Pick 等读路径不加锁，
// 原地改 Alive/DelayMS/Tags 会与读者产生数据竞争。
func (s *NodeSet) update(name string, mutate func(*Node)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.nodes[name]
	if !ok {
		return
	}
	cp := cloneNode(old)
	mutate(cp)
	s.nodes[name] = cp
}

// cloneNode 复制节点，运行期统计一并带走。
func cloneNode(n *Node) *Node {
	return cloneWithStats(n, n.runtimeStats())
}

func cloneWithStats(n *Node, stats *nodeStats) *Node {
	cp := &Node{
		Name:          n.Name,
		Type:          n.Type,
		Group:         n.Group,
		Provider:      n.Provider,
		ProxyURL:      n.ProxyURL,
		Port:          n.Port,
		DelayMS:       n.DelayMS,
		Alive:         n.Alive,
		Subscription:  n.Subscription,
		Tags:          append([]string(nil), n.Tags...),
		ProbedAt:      n.ProbedAt,
		ProbeFailures: n.ProbeFailures,
		probeURL:      n.probeURL,
		shared:        stats,
	}
	// 兼容旧包内代码对快照字段的直接读取。动态读写必须经 runtimeStats。
	cp.inflight.Store(stats.inflight.Load())
	cp.okCount.Store(stats.okCount.Load())
	cp.failCount.Store(stats.failCount.Load())
	cp.lastFail.Store(stats.lastFail.Load())
	return cp
}

// All 返回全部节点的副本切片（按插入顺序）。
func (s *NodeSet) All() []*Node {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Node, 0, len(s.order))
	for _, name := range s.order {
		if n, ok := s.nodes[name]; ok {
			out = append(out, n)
		}
	}
	return out
}

// Get 按名字取节点。
func (s *NodeSet) Get(name string) (*Node, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n, ok := s.nodes[name]
	return n, ok
}

// Len 返回节点数。
func (s *NodeSet) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.nodes)
}

// Filter 按条件筛选并按 Score 升序返回。
func (s *NodeSet) Filter(f NodeFilter) []*Node {
	// 排序前冻结分数，避免比较器反复读取并发变化的计数器。
	type ranked struct {
		node  *Node
		score int64
	}
	all := s.All()
	scores := make([]ranked, 0, len(all))
	for _, n := range all {
		if f.Match(n) {
			scores = append(scores, ranked{n, n.Score()})
		}
	}
	slices.SortFunc(scores, func(a, b ranked) int {
		if d := cmp.Compare(a.score, b.score); d != 0 {
			return d
		}
		return strings.Compare(a.node.Name, b.node.Name)
	})
	for i, r := range scores {
		all[i] = r.node
	}
	clear(all[len(scores):])
	return all[:len(scores)]
}

// Refresh 从控制面重新拉取节点列表并合并进集合。
//
// 已有独立端口映射通过 bindings 保留；provider 节点没有端口。
func (s *NodeSet) Refresh(ctx context.Context, ctl *Control, bindings []listenerBinding) error {
	s.mu.RLock()
	generation := s.generation
	s.mu.RUnlock()
	items, err := ctl.Nodes(ctx)
	if err != nil {
		return err
	}
	portOf := make(map[string]listenerBinding, len(bindings))
	for _, b := range bindings {
		portOf[b.Node] = b
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.generation != generation {
		return errors.New("mihomo-pool: 刷新期间节点集合已替换")
	}
	list := make([]*Node, 0, len(items))
	for _, it := range items {
		n := &Node{Name: it.Name, Type: it.Type, Provider: it.ProviderName, Group: it.ProviderName, Alive: true, DelayMS: -1}
		if b, ok := portOf[it.Name]; ok {
			n.Port, n.ProxyURL = b.Port, b.ProxyURL
		}
		old := s.nodes[it.Name]
		if old != nil && old.Type == n.Type && old.Provider == n.Provider && old.ProxyURL == n.ProxyURL {
			n.Subscription, n.Tags = old.Subscription, old.Tags
			n.probeURL, n.ProbedAt, n.ProbeFailures = old.probeURL, old.ProbedAt, old.ProbeFailures
			n.Alive, n.DelayMS = old.Alive, old.DelayMS
		}
		n.mergeHistory(it)
		list = append(list, n)
	}
	s.replaceLocked(list)
	return nil
}
