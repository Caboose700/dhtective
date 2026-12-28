package crawler

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dhtective/internal/dht"
	"dhtective/internal/metadata"
	"dhtective/internal/wire"
)

// network is a small DHT on loopback addresses 127.0.0.2 and up. Each node
// knows all others and stores one infohash, except that odd-numbered nodes
// don't support BEP 51.
type network struct {
	addrs  []netip.AddrPort
	silent atomic.Bool
}

func compact(a netip.AddrPort) string {
	ip := a.Addr().As4()
	return string(binary.BigEndian.AppendUint16(ip[:], a.Port()))
}

func hashOf(i int) wire.Hash { return wire.Hash{'h', byte(i)} }

func newNetwork(t *testing.T, size int) *network {
	t.Helper()
	n := &network{}
	var conns []*net.UDPConn
	for i := range size {
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, byte(2+i))})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		conns = append(conns, conn)
		n.addrs = append(n.addrs, conn.LocalAddr().(*net.UDPAddr).AddrPort())
	}
	for i, conn := range conns {
		go n.serve(conn, i)
	}
	return n
}

func (n *network) serve(conn *net.UDPConn, i int) {
	id := strings.Repeat(string(rune('A'+i)), 20)
	var nodes string
	for j, a := range n.addrs {
		nodes += strings.Repeat(string(rune('A'+j)), 20) + compact(a)
	}
	buf := make([]byte, 2048)
	for {
		size, from, err := conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		if n.silent.Load() {
			continue
		}
		q := string(buf[:size])
		_, rest, _ := strings.Cut(q, "1:t4:")
		tail := "1:t4:" + rest[:4]
		body := fmt.Sprintf("d2:id20:%s", id)
		nodesField := fmt.Sprintf("5:nodes%d:%s", len(nodes), nodes)
		h := hashOf(i)
		switch {
		case strings.Contains(q, wire.SampleInfohashes) && i%2 == 1:
			conn.WriteToUDPAddrPort([]byte("d1:eli204e14:Method Unknowne"+tail+"1:y1:ee"), from)
			continue
		case strings.Contains(q, wire.SampleInfohashes):
			body += "8:intervali21600e" + nodesField + "7:samples20:" + string(h[:])
		case strings.Contains(q, wire.GetPeers):
			body += nodesField
			if strings.Contains(q, string(h[:])) {
				body += "6:valuesl6:" + compact(netip.MustParseAddrPort("127.0.0.1:7000")) + "e"
			}
		default:
			body += nodesField
		}
		conn.WriteToUDPAddrPort([]byte("d1:r"+body+"e"+tail+"1:y1:re"), from)
	}
}

type harness struct {
	*Crawler
	ifaceDown atomic.Bool
	mu        sync.Mutex
	found     map[wire.Hash]int
}

func (h *harness) foundCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.found)
}

type fetchFunc = func(context.Context, netip.AddrPort, wire.Hash) (*metadata.Info, error)

func start(t *testing.T, n *network, fetch fetchFunc) *harness {
	t.Helper()
	loopback := func(a netip.AddrPort) bool { return a.Addr().IsLoopback() }
	log := slog.New(slog.DiscardHandler)
	client, err := dht.Listen(dht.Config{
		QueriesPerSecond: 2000, Timeout: 100 * time.Millisecond, Allow: loopback, Log: log,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{found: map[wire.Hash]int{}}
	h.Crawler = New(Config{
		Client: client,
		Fetch:  fetch,
		Found: func(hash wire.Hash, _ *metadata.Info) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.found[hash]++
		},
		InterfaceUp: func() error {
			if h.ifaceDown.Load() {
				return errors.New("down")
			}
			return nil
		},
		Allow:               loopback,
		Bootstrap:           []string{n.addrs[0].String()},
		MetadataConcurrency: 4,
		CheckInterval:       20 * time.Millisecond,
		RetryInterval:       50 * time.Millisecond,
		LogInterval:         10 * time.Millisecond,
		Log:                 log,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { h.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the crawler did not stop")
		}
		client.Close()
	})
	return h
}

func goodFetch(context.Context, netip.AddrPort, wire.Hash) (*metadata.Info, error) {
	return &metadata.Info{Name: "x"}, nil
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting until %s", what)
}

func (h *harness) nodes() int { known, _ := h.table.Len(); return known }

func TestCrawl(t *testing.T) {
	n := newNetwork(t, 8)
	h := start(t, n, goodFetch)
	eventually(t, "all nodes and infohashes are found", func() bool {
		return h.nodes() == 8 && h.foundCount() == 4
	})
	for i := 0; i < 8; i += 2 {
		if h.found[hashOf(i)] != 1 {
			t.Errorf("hash %d found %d times", i, h.found[hashOf(i)])
		}
	}
}

func TestPanickingFetch(t *testing.T) {
	n := newNetwork(t, 4)
	h := start(t, n, func(_ context.Context, _ netip.AddrPort, hash wire.Hash) (*metadata.Info, error) {
		if hash == hashOf(0) {
			panic("hostile metadata")
		}
		return &metadata.Info{}, nil
	})
	eventually(t, "the other infohash is found", func() bool {
		return h.foundCount() == 1 && h.stats.panics.Load() == 1
	})
}

func TestOutage(t *testing.T) {
	n := newNetwork(t, 8)
	h := start(t, n, goodFetch)
	eventually(t, "all nodes are known", func() bool { return h.nodes() == 8 })

	// Everything goes quiet. Failures build up until the crawler notices.
	n.silent.Store(true)
	for range 200 {
		h.cfg.Client.Health.Record(false)
	}
	eventually(t, "crawling pauses", func() bool { return h.state.Load() == "paused: no DHT node answers" })
	time.Sleep(300 * time.Millisecond) // several bootstrap attempts
	if got := h.nodes(); got != 8 {
		t.Errorf("%d nodes left after the outage, want 8", got)
	}

	n.silent.Store(false)
	eventually(t, "crawling resumes", func() bool { return h.state.Load() == "crawling" })
}

func TestInterfaceLost(t *testing.T) {
	n := newNetwork(t, 4)
	h := start(t, n, goodFetch)
	eventually(t, "all nodes are known", func() bool { return h.nodes() == 4 })

	h.ifaceDown.Store(true)
	eventually(t, "crawling pauses", func() bool {
		return h.state.Load() == "paused: required interface is not up"
	})
	short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := h.gate.wait(short); err == nil {
		t.Error("workers may still run")
	}

	h.ifaceDown.Store(false)
	eventually(t, "crawling resumes", func() bool { return h.state.Load() == "crawling" })
}
