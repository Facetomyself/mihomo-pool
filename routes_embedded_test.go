//go:build embedded

package mihomopool

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestManifestLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	o := DefaultOptions()
	o.WorkDir = t.TempDir()
	o.ReadyFile = filepath.Join(o.WorkDir, "ready.json")
	o.APIPort = freePort(t)
	o.SocksPort = freePort(t)
	o.BasePort = freePort(t)
	for o.BasePort > 65531 || available(o.BasePort+1) != nil || available(o.BasePort+2) != nil {
		o.BasePort = freePort(t)
	}
	makePool := func() *Pool {
		p, e := New(o)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { p.Stop(context.Background()) })
		return p
	}
	a := NodeSpec{Name: "node A", Type: "socks5", Server: "127.0.0.1", Port: 1}
	b := a
	b.Name = "node B"
	c := a
	c.Name = "node C"
	p := makePool()
	if err := p.Start(ctx, []NodeSpec{a, b}, nil); err != nil {
		t.Fatal(err)
	}
	peer := makePool()
	if err := peer.Attach(ctx); err != nil {
		t.Fatal(err)
	}
	before := peer.ProxyURLFor(a.Name)
	if before == "" || before != p.ProxyURLFor(a.Name) || peer.Status(ctx).Ports != 2 {
		t.Fatal("missing attached port")
	}
	if err := p.Reload(ctx, []NodeSpec{b, a}, nil); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(peer.checkRoute(), ErrRouteChanged) || peer.ProxyURLFor(a.Name) != "" {
		t.Fatal("stale routes accepted")
	}
	if err := peer.RefreshNodes(ctx); err != nil {
		t.Fatal(err)
	}
	if peer.ProxyURLFor(a.Name) != before {
		t.Fatal("node changed port")
	}
	oldB := peer.ProxyURLFor(b.Name)
	if err := p.Reload(ctx, []NodeSpec{a, c}, nil); err != nil {
		t.Fatal(err)
	}
	if p.ProxyURLFor(c.Name) == oldB || p.ProxyURLFor(b.Name) != "" {
		t.Fatal("retired port reassigned")
	}
	bad := a
	bad.Type = "invalid-node-type"
	if err := p.Reload(ctx, []NodeSpec{bad}, nil); err == nil || p.ProxyURLFor(a.Name) != before {
		t.Fatal("invalid reload did not roll back")
	}
	if err := peer.RefreshNodes(ctx); err != nil {
		t.Fatal(err)
	}
	r, st, err := readRoutes(o)
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatal("manifest permissions", err)
	}
	r.NodePorts[a.Name], r.NodePorts[c.Name] = r.NodePorts[c.Name], r.NodePorts[a.Name]
	data, _ := json.Marshal(r)
	if err = writePrivate(o.ReadyFile, data); err != nil {
		t.Fatal(err)
	}
	if err = makePool().Attach(ctx); err == nil {
		t.Fatal("swapped routes accepted")
	}
	if err = p.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err = p.Start(ctx, []NodeSpec{a, c}, nil); err != nil {
		t.Fatal(err)
	}
	if p.ProxyURLFor(a.Name) != before {
		t.Fatal("port changed across restart")
	}
	ch, err := p.Executor().Submit(ctx, &Request{})
	if err != nil {
		t.Fatal(err)
	}
	if r := <-ch; r == nil || r.Err == nil {
		t.Fatal("missing validation error")
	}
	if _, err = os.Stat(o.ReadyFile); err != nil {
		t.Fatal(err)
	}
}
func TestOccupiedListener(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	p := newEmbedTestPool(t)
	defer p.Stop(context.Background())
	p.opts.BasePort = l.Addr().(*net.TCPAddr).Port
	if err = p.Start(context.Background(), []NodeSpec{{Name: "A", Type: "socks5", Server: "127.0.0.1", Port: 1}}, nil); err == nil {
		t.Fatal("occupied port accepted")
	}
}
