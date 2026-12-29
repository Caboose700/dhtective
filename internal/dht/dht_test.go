package dht

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"dhtective/internal/wire"
)

func addr(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }

func testClient(t *testing.T, allow func(netip.AddrPort) bool) *Client {
	t.Helper()
	c, err := Listen(Config{
		QueriesPerSecond: 1000, Timeout: 200 * time.Millisecond, Allow: allow,
		Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func loopback(a netip.AddrPort) bool { return a.Addr().IsLoopback() }

// fakeNode calls answer for every query. tid is the query's transaction ID.
func fakeNode(t *testing.T, answer func(conn *net.UDPConn, from netip.AddrPort, tid string)) netip.AddrPort {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := conn.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			q := string(buf[:n])
			if !strings.Contains(q, "2:roi1e") {
				t.Errorf("query is not marked read-only: %q", q)
			}
			_, rest, _ := strings.Cut(q, "1:t4:")
			answer(conn, from, rest[:4])
		}
	}()
	return conn.LocalAddr().(*net.UDPAddr).AddrPort()
}

func response(tid string) []byte {
	return []byte("d1:rd2:id20:" + strings.Repeat("n", 20) + "e1:t4:" + tid + "1:y1:re")
}

func TestQuery(t *testing.T) {
	c := testClient(t, loopback)
	node := fakeNode(t, func(conn *net.UDPConn, from netip.AddrPort, tid string) {
		conn.WriteToUDPAddrPort([]byte("garbage"), from)
		conn.WriteToUDPAddrPort(response("nope"), from)
		conn.WriteToUDPAddrPort(response(tid), from)
		conn.WriteToUDPAddrPort(response(tid), from)
	})
	for range 3 {
		r, err := c.Query(context.Background(), node, wire.FindNode, wire.Hash{})
		if err != nil {
			t.Fatal(err)
		}
		if r.ID[0] != 'n' {
			t.Errorf("got ID %q", r.ID)
		}
	}
}

func TestQueryRemoteError(t *testing.T) {
	c := testClient(t, loopback)
	node := fakeNode(t, func(conn *net.UDPConn, from netip.AddrPort, tid string) {
		conn.WriteToUDPAddrPort([]byte("d1:eli204e1:xe1:t4:"+tid+"1:y1:ee"), from)
	})
	_, err := c.Query(context.Background(), node, wire.SampleInfohashes, wire.Hash{})
	var remote *wire.RemoteError
	if !errors.As(err, &remote) || remote.Code != 204 {
		t.Errorf("got %v", err)
	}
}

func TestReplyFromElsewhereIgnored(t *testing.T) {
	c := testClient(t, loopback)
	node := fakeNode(t, func(_ *net.UDPConn, from netip.AddrPort, tid string) {
		other, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			return
		}
		defer other.Close()
		other.WriteToUDPAddrPort(response(tid), from)
	})
	if _, err := c.Query(context.Background(), node, wire.FindNode, wire.Hash{}); !errors.Is(err, ErrTimeout) {
		t.Errorf("got %v, want a timeout", err)
	}
}

func TestDisallowedAddress(t *testing.T) {
	c := testClient(t, func(netip.AddrPort) bool { return false })
	if _, err := c.Query(context.Background(), addr("127.0.0.1:9"), wire.FindNode, wire.Hash{}); !errors.Is(err, ErrNotAllowed) {
		t.Errorf("got %v", err)
	}
}

func TestIncomingQueriesUnanswered(t *testing.T) {
	c := testClient(t, loopback)
	conn, err := net.Dial("udp4", net.JoinHostPort("127.0.0.1", c.LocalAddr().String()[len("0.0.0.0:"):]))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write([]byte("d1:ad2:id20:" + strings.Repeat("q", 20) + "e1:q4:ping1:t2:aa1:y1:qe"))
	conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if n, err := conn.Read(make([]byte, 100)); err == nil {
		t.Errorf("got a %d-byte answer", n)
	}
}

func TestHealth(t *testing.T) {
	var h Health
	for range healthWindow - 1 {
		h.Record(false)
	}
	if h.Bad() {
		t.Error("judged before enough queries were made")
	}
	h.Record(false)
	if !h.Bad() {
		t.Error("total failure was not noticed")
	}
	for range healthMin {
		h.Record(true)
	}
	if h.Bad() {
		t.Error("5% success should be enough")
	}
	if got := h.Percent(); got != 5 {
		t.Errorf("Percent = %v", got)
	}
	h.Reset()
	if h.Bad() || h.Percent() != 0 {
		t.Error("Reset kept something")
	}
}

func TestRecent(t *testing.T) {
	r := NewRecent[int](10, time.Hour)
	if !r.Add(1) || r.Add(1) {
		t.Error("Add should report only the first time")
	}
	for i := 2; i <= 100; i++ {
		r.Add(i)
	}
	if n := len(r.current) + len(r.old); n > 20 {
		t.Errorf("holds %d entries", n)
	}
	if !r.Has(100) || r.Has(1) {
		t.Error("should have kept the newest and dropped the oldest")
	}
	r.Remove(100)
	if r.Has(100) {
		t.Error("Remove did nothing")
	}
}

func TestTableSchedule(t *testing.T) {
	tab, now := NewTable(), time.Now()
	tab.AddCandidate(addr("8.0.0.1:1"))
	tab.AddCandidate(addr("8.0.0.1:2")) // same IP
	tab.AddCandidate(addr("8.0.0.2:1"))
	if _, n := tab.Len(); n != 2 {
		t.Fatalf("%d candidates, want 2", n)
	}
	v, _ := tab.Next(now)
	if v != (Visit{Addr: addr("8.0.0.1:1")}) {
		t.Errorf("first visit: %+v", v)
	}
	tab.Answered(v.Addr, wire.Hash{}, true, now.Add(6*time.Hour))
	tab.Next(now)
	if v, ok := tab.Next(now.Add(5 * time.Hour)); ok {
		t.Errorf("visited too soon: %+v", v)
	}
	// A failed get_peers query must not bring the next sampling forward.
	tab.Silent(addr("8.0.0.1:1"))
	if v, ok := tab.Next(now.Add(5 * time.Hour)); ok {
		t.Errorf("visited too soon after a failure: %+v", v)
	}
	if v, ok := tab.Next(now.Add(7 * time.Hour)); !ok || !v.Known || !v.BEP51 {
		t.Errorf("due node not visited: %+v %v", v, ok)
	}
}

func TestTableStrikes(t *testing.T) {
	tab, a := NewTable(), addr("8.0.0.1:1")
	tab.Answered(a, wire.Hash{}, true, time.Now())
	tab.Silent(a)
	tab.Silent(a)
	tab.Forgive()
	tab.Silent(a)
	tab.Silent(a)
	if n, _ := tab.Len(); n != 1 {
		t.Fatal("node dropped although it was forgiven")
	}
	tab.Silent(a)
	if n, _ := tab.Len(); n != 0 || tab.due.Len() != 0 {
		t.Fatal("silent node kept")
	}
	tab.AddCandidate(a)
	if _, n := tab.Len(); n != 0 {
		t.Error("a node that just failed was accepted again")
	}
}

func TestTableFull(t *testing.T) {
	tab := NewTable()
	tab.maxNodes = 2
	later := time.Now().Add(time.Hour)
	tab.Answered(addr("8.0.0.1:1"), wire.Hash{}, true, later)
	tab.Answered(addr("8.0.0.2:1"), wire.Hash{}, false, later)
	tab.Answered(addr("8.0.0.3:1"), wire.Hash{}, true, later) // replaces the plain node
	tab.Answered(addr("8.0.0.4:1"), wire.Hash{}, true, later) // no room
	for ip, want := range map[string]bool{"8.0.0.1": true, "8.0.0.2": false, "8.0.0.3": true, "8.0.0.4": false} {
		if _, ok := tab.known[netip.MustParseAddr(ip)]; ok != want {
			t.Errorf("%s known = %v, want %v", ip, ok, want)
		}
	}
}

func TestTableClosest(t *testing.T) {
	tab, later := NewTable(), time.Now().Add(time.Hour)
	if got := tab.Closest(wire.Hash{}, 2); len(got) != 0 {
		t.Errorf("empty table returned %v", got)
	}
	for i, id := range []byte{0x80, 0x11, 0x40, 0x13, 0x10} {
		tab.Answered(netip.AddrPortFrom(netip.AddrFrom4([4]byte{8, 0, 0, byte(i)}), 1), wire.Hash{id}, true, later)
	}
	got := tab.Closest(wire.Hash{0x10}, 3)
	if len(got) != 3 || got[0].ID[0] != 0x10 || got[1].ID[0] != 0x11 || got[2].ID[0] != 0x13 {
		t.Fatalf("got %v", got)
	}
	if got[0].Addr != addr("8.0.0.4:1") {
		t.Errorf("closest is at %v", got[0].Addr)
	}
}

func TestDistance(t *testing.T) {
	if Distance(wire.Hash{0xf0}, wire.Hash{0xf1}, wire.Hash{0x0f}) >= 0 {
		t.Error("the closer node was not preferred")
	}
}
