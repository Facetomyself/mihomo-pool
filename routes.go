package mihomopool

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// The selector is inert. Its name commits to exactly one generation of the
// advertised table, so /proxies can attest it without exposing kernel config.
type routeTable struct {
	Instance   string            `json:"instance"`
	Generation uint64            `json:"generation"`
	APIHost    string            `json:"api_host"`
	Mode       ProxyMode         `json:"mode"`
	Ports      map[string]any    `json:"ports"`
	NodePorts  map[string]string `json:"node_ports"`
	Next       int               `json:"next_port"`
}
type routeFile struct {
	routeTable
	Schema    int          `json:"schema"`
	OK        bool         `json:"ok"`
	Kind      string       `json:"kind"`
	State     ProcessState `json:"state"`
	PID       int          `json:"pid"`
	KernelPID int          `json:"kernel_pid"`
	Version   string       `json:"version"`
	Protocol  int          `json:"protocol"`
	Nodes     int          `json:"nodes"`
}

func (t routeTable) marker() string {
	b, _ := json.Marshal(t)
	return fmt.Sprintf("mp-generation-%x", sha256.Sum256(b))
}
func (t routeTable) bindings(o Options) ([]listenerBinding, error) {
	var bindings []listenerBinding
	seen := map[int]bool{o.SocksPort: true, o.APIPort: true}
	for name, addr := range t.NodePorts {
		u, err := url.Parse(addr)
		if err != nil {
			return nil, errors.New("bad listener URL")
		}
		port, err := strconv.Atoi(u.Port())
		if err != nil || port < o.BasePort || port > 65535 || seen[port] || name == "" || addr != o.localProxyURL(port) || port >= t.Next {
			return nil, errors.New("invalid or duplicate listener mapping")
		}
		seen[port] = true
		bindings = append(bindings, listenerBinding{Node: name, Port: port, ProxyURL: addr})
	}
	return bindings, nil
}
func readRoutes(o Options) (r routeFile, info os.FileInfo, err error) {
	f, err := os.Open(o.ReadyFile)
	if err != nil {
		return r, nil, err
	}
	defer f.Close()
	info, err = f.Stat()
	if err != nil {
		return r, nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > 16<<20 || (runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0) {
		return r, nil, errors.New("expected private ready file (0600)")
	}
	data, err := io.ReadAll(io.LimitReader(f, 16<<20+1))
	if err != nil || len(data) > 16<<20 || json.Unmarshal(data, &r) != nil {
		return r, nil, errors.New("cannot decode ready file")
	}
	if r.Schema != 2 || r.Protocol != 1 || r.Instance == "" || r.Generation == 0 || r.APIHost != o.APIHost || r.Mode != o.Mode || r.Next < o.BasePort || r.Next > 65536 || r.Ports["api"] != float64(o.APIPort) || r.Ports["socks"] != float64(o.SocksPort) || r.Ports["base"] != float64(o.BasePort) || r.Ports["shared"] != o.localProxyURL(o.SocksPort) {
		return r, nil, errors.New("ready file schema or controller mismatch")
	}
	_, err = r.bindings(o)
	return r, info, err
}

// Never assign a withdrawn port to a different name within a persisted pool.
func (p *Pool) plan(nodes []NodeSpec, prev routeTable, initial bool) (routeTable, Options, error) {
	o := p.opts
	if prev.Next == 0 {
		prev.Next = o.BasePort
	}
	next := routeTable{Instance: prev.Instance, Generation: prev.Generation + 1, Next: prev.Next, APIHost: o.APIHost, Mode: o.Mode, NodePorts: map[string]string{}, Ports: map[string]any{"api": o.APIPort, "socks": o.SocksPort, "base": o.BasePort, "shared": o.localProxyURL(o.SocksPort)}}
	if initial {
		var buf [16]byte
		if _, err := rand.Read(buf[:]); err != nil {
			return next, o, err
		}
		next.Instance = hex.EncodeToString(buf[:])
	}
	old, err := prev.bindings(o)
	if err != nil {
		return next, o, err
	}
	o.portPlan = make(map[string]int, len(nodes))
	for _, b := range old {
		o.portPlan[b.Node] = b.Port
	}
	seen := map[string]bool{}
	for _, node := range nodes {
		name := strings.TrimSpace(node.Name)
		key := listenerName(name)
		if seen[key] || name == "" || isBuiltinOutbound(name) || strings.HasPrefix(name, "mp-generation-") {
			return next, o, errors.New("duplicate, reserved or empty listener name")
		}
		seen[key] = true
		port := o.portPlan[name]
		if port == 0 {
			port = next.Next
			next.Next++
			o.portPlan[name] = port
		}
		if port > 65535 || port == o.SocksPort || port == o.APIPort {
			return next, o, fmt.Errorf("invalid listener port %d", port)
		}
		if initial || prev.NodePorts[name] == "" {
			if err = available(port); err != nil {
				return next, o, err
			}
		}
		next.NodePorts[name] = o.localProxyURL(port)
	}
	if initial {
		if err = available(o.APIPort); err != nil {
			return next, o, err
		}
		if !o.SkipSharedProbe {
			if err = available(o.SocksPort); err != nil {
				return next, o, err
			}
		}
	}
	o.marker = next.marker()
	return next, o, nil
}
func available(port int) error {
	l, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return fmt.Errorf("listener unavailable: %w", err)
	}
	return l.Close()
}
func (p *Pool) verifyTable(ctx context.Context, t routeTable) error {
	proxies, err := p.ctl.Proxies(ctx)
	if err != nil {
		return err
	}
	if m, ok := proxies[t.marker()]; !ok || m.Type != "Selector" || len(m.All) != 1 || m.All[0] != "REJECT" {
		return errors.New("controller generation does not match route table")
	}
	bindings, err := t.bindings(p.opts)
	if err != nil {
		return err
	}
	for _, b := range bindings {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, ok := proxies[b.Node]
		if !ok || n.Name != b.Node || n.IsGroup() || !portOpen(b.Port) {
			return fmt.Errorf("unverified listener on port %d", b.Port)
		}
	}
	return nil
}
func (p *Pool) publish(ctx context.Context, t routeTable) error {
	if p.opts.ReadyFile == "" {
		return nil
	}
	v, err := p.ctl.Version(ctx)
	if err != nil {
		return err
	}
	r := routeFile{routeTable: t, Schema: 2, OK: true, Kind: "ready", State: StateRunning, PID: os.Getpid(), KernelPID: p.kernel.backend.PID(), Version: v, Protocol: 1, Nodes: p.nodes.Len()}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return writePrivate(p.opts.ReadyFile, b)
}
func (p *Pool) invalidate() error {
	if p.opts.ReadyFile == "" || p.table.Generation == 0 || p.attached {
		return nil
	}
	r := routeFile{routeTable: p.table, Schema: 2, Protocol: 1, State: StateStopped, Kind: "unavailable"}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return writePrivate(p.opts.ReadyFile, b)
}

var ErrRouteChanged = errors.New("route generation unavailable or changed; refresh the pool")

// checkRoute is called under routeMu.RLock, not once per batch.
func (p *Pool) checkRoute() error {
	if p.routeFailed {
		return ErrRouteChanged
	}
	if p.fileInfo != nil {
		st, err := os.Stat(p.opts.ReadyFile)
		if err != nil || !os.SameFile(st, p.fileInfo) || !st.ModTime().Equal(p.fileInfo.ModTime()) || st.Size() != p.fileInfo.Size() {
			return ErrRouteChanged
		}
	}
	if p.table.Generation != 0 && p.fileInfo == nil && !p.attached && !p.kernel.backend.Running() {
		return ErrRouteChanged
	}
	return nil
}
func (p *Pool) attachRoutes(ctx context.Context) error {
	if p.opts.ReadyFile == "" {
		return p.syncNodes(ctx, 3)
	}
	p.routeFailed = true
	r, info, err := readRoutes(p.opts)
	if err != nil {
		return err
	}
	if !r.OK || r.Kind != "ready" || r.State != StateRunning || r.PID < 1 || r.KernelPID < 1 {
		return ErrRouteChanged
	}
	if err = p.verifyTable(ctx, r.routeTable); err != nil {
		return err
	}
	bindings, err := r.bindings(p.opts)
	if err != nil {
		return err
	}
	if err = p.nodes.Refresh(ctx, p.ctl, bindings); err != nil {
		return err
	}
	p.exec.clearTransports()
	p.table = r.routeTable
	p.fileInfo = info
	p.attachedPID = r.KernelPID
	p.routeFailed = false
	return p.checkRoute()
}
func (p *Pool) applyRoutes(ctx context.Context, t routeTable, o Options, nodes []NodeSpec, providers []ProviderSpec) error {
	p.kernel.setRouting(o)
	if err := p.kernel.Reload(nodes, providers); err != nil {
		return err
	}
	for i := 0; ; i++ {
		err := p.verifyTable(ctx, t)
		if err == nil {
			break
		}
		if i == 9 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := p.syncNodes(ctx, 3); err != nil {
		return err
	}
	if err := p.publish(ctx, t); err != nil {
		return err
	}
	p.table = t
	p.nodesSpec = nodes
	p.providers = providers
	p.routeFailed = false
	return nil
}
func (k *Kernel) setRouting(o Options) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.opts.portPlan = o.portPlan
	k.opts.marker = o.marker
}
