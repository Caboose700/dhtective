package wire

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/dht/v2/krpc"
)

var (
	id20 = strings.Repeat("a", 20)
	ih20 = strings.Repeat("b", 20)
)

func TestEncodeQuery(t *testing.T) {
	self, target := Hash([]byte(id20)), Hash([]byte(ih20))
	for method, field := range map[string]string{
		FindNode:         "6:target",
		SampleInfohashes: "6:target",
		GetPeers:         "9:info_hash",
	} {
		got, err := EncodeQuery("xy", method, self, target)
		if err != nil {
			t.Fatal(err)
		}
		want := "d1:ad2:id20:" + id20 + field + "20:" + ih20 + "e1:q" +
			map[string]string{FindNode: "9:", SampleInfohashes: "17:", GetPeers: "9:"}[method] + method +
			"2:roi1e1:t2:xy1:y1:qe"
		if string(got) != want {
			t.Errorf("%s:\n got %q\nwant %q", method, got, want)
		}
	}
	got, err := EncodeQuery("xy", Scrape, self, target)
	want := "d1:ad2:id20:" + id20 + "9:info_hash20:" + ih20 + "6:scrapei1ee1:q9:get_peers2:roi1e1:t2:xy1:y1:qe"
	if err != nil || string(got) != want {
		t.Errorf("scrape: got %q, %v", got, err)
	}
	if _, err := EncodeQuery("xy", "announce_peer", self, target); err == nil {
		t.Error("an unsupported method was encoded")
	}
}

func TestDecodeResponse(t *testing.T) {
	node := id20 + "\x08\x08\x08\x08\x1a\xe1"
	peer := "\x01\x02\x03\x04\x1a\xe1"
	r, err := DecodeReply([]byte("d1:rd2:id20:" + id20 + "8:intervali60e5:nodes26:" + node +
		"7:samples40:" + ih20 + id20 + "6:valuesl6:" + peer + "18:" + strings.Repeat("6", 18) + "ee1:t2:xy1:y1:re"))
	if err != nil {
		t.Fatal(err)
	}
	if r.TID != "xy" || string(r.ID[:]) != id20 || r.Err != nil {
		t.Errorf("bad header: %+v", r)
	}
	if len(r.Nodes) != 1 || r.Nodes[0].Addr != netip.MustParseAddrPort("8.8.8.8:6881") {
		t.Errorf("nodes = %v", r.Nodes)
	}
	if len(r.Peers) != 1 || r.Peers[0] != netip.MustParseAddrPort("1.2.3.4:6881") {
		t.Errorf("peers = %v", r.Peers)
	}
	if !r.Sampled || len(r.Samples) != 2 || string(r.Samples[0][:]) != ih20 || r.Interval != time.Minute {
		t.Errorf("samples = %v %v %v", r.Sampled, r.Samples, r.Interval)
	}
}

func TestSamplesPresence(t *testing.T) {
	for body, want := range map[string]bool{"": false, "7:samples0:": true} {
		r, err := DecodeReply([]byte("d1:rd2:id20:" + id20 + body + "e1:t1:x1:y1:re"))
		if err != nil {
			t.Fatal(err)
		}
		if r.Sampled != want {
			t.Errorf("%q: Sampled = %v, want %v", body, r.Sampled, want)
		}
	}
}

func TestIntervalClamped(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"-5": 0, "21600": maxInterval, "9223372036854775807": maxInterval,
	} {
		r, err := DecodeReply([]byte("d1:rd2:id20:" + id20 + "8:intervali" + in + "e7:samples0:e1:t1:x1:y1:re"))
		if err != nil {
			t.Fatal(err)
		}
		if r.Interval != want {
			t.Errorf("interval %s became %v, want %v", in, r.Interval, want)
		}
	}
}

func TestSeeders(t *testing.T) {
	filter := func(addrs int) string {
		var f krpc.ScrapeBloomFilter
		for i := range addrs {
			f.AddIp(net.IPv4(10, 0, byte(i>>8), byte(i)).To4())
		}
		return string(f[:])
	}
	for name, c := range map[string]struct {
		filter   string
		min, max int
	}{
		"none":      {filter(0), 0, 0},
		"one":       {filter(1), 1, 1},
		"many":      {filter(1000), 930, 1070},
		"full":      {strings.Repeat("\xff", 256), -1, -1},
		"too many":  {strings.Repeat("\xff", 255) + "\x0f", -1, -1},
		"too short": {strings.Repeat("\x01", 255), -1, -1},
		"too long":  {strings.Repeat("\x01", 257), -1, -1},
	} {
		r, err := DecodeReply(fmt.Appendf(nil, "d1:rd4:BFsd%d:%s2:id20:%se1:t1:x1:y1:re", len(c.filter), c.filter, id20))
		if err != nil {
			t.Fatal(err)
		}
		if r.Seeders < c.min || r.Seeders > c.max {
			t.Errorf("%s: Seeders = %d, want %d to %d", name, r.Seeders, c.min, c.max)
		}
	}
}

func TestDecodeErrorMessage(t *testing.T) {
	for in, want := range map[string]RemoteError{
		"d1:eli204e14:Method Unknowne1:t1:x1:y1:ee":                  {204, "Method Unknown"},
		"d1:e3:bad1:t1:x1:y1:ee":                                     {},
		"d1:ele1:t1:x1:y1:ee":                                        {},
		"d1:t1:x1:y1:ee":                                             {},
		"d1:eli1e500:" + strings.Repeat("z", 500) + "e1:t1:x1:y1:ee": {1, strings.Repeat("z", maxErrorLen)},
	} {
		r, err := DecodeReply([]byte(in))
		if err != nil {
			t.Errorf("%q: %v", in, err)
			continue
		}
		if r.Err == nil || *r.Err != want {
			t.Errorf("%q: got %+v, want %+v", in, r.Err, want)
		}
	}
}

func TestDecodeRejects(t *testing.T) {
	for name, in := range map[string]string{
		"empty":          "",
		"not a dict":     "i1e",
		"no body":        "d1:t1:x1:y1:re",
		"no type":        "d1:t1:xe",
		"short id":       "d1:rd2:id2:abe1:t1:x1:y1:re",
		"long id":        "d1:rd2:id21:" + id20 + "ae1:t1:x1:y1:re",
		"short node":     "d1:rd2:id20:" + id20 + "5:nodes3:abce1:t1:x1:y1:re",
		"short sample":   "d1:rd2:id20:" + id20 + "7:samples3:abce1:t1:x1:y1:re",
		"huge string":    "d1:t99999999999:x",
		"deep nesting":   strings.Repeat("l", 2000) + strings.Repeat("e", 2000),
		"over max size":  "d1:t5000:" + strings.Repeat("x", 5000) + "1:y1:re",
		"negative sizes": "d1:t-1:x1:y1:re",
	} {
		if r, err := DecodeReply([]byte(in)); err == nil {
			t.Errorf("%s was accepted: %+v", name, r)
		}
	}
	if _, err := DecodeReply([]byte("d1:ade1:q4:ping1:t1:x1:y1:qe")); !errors.Is(err, ErrQuery) {
		t.Errorf("query: got %v, want ErrQuery", err)
	}
}

func FuzzDecodeReply(f *testing.F) {
	f.Add([]byte("d1:rd2:id20:" + id20 + "8:intervali60e5:nodes26:" + id20 + "\x08\x08\x08\x08\x1a\xe1" +
		"7:samples20:" + ih20 + "6:valuesl6:abcdefee1:t2:xy1:y1:re"))
	f.Add([]byte("d1:eli204e14:Method Unknowne1:t1:x1:y1:ee"))
	f.Add([]byte("d2:ip1:x1:t1:x1:y1:re")) // the short address behind CVE-2026-156779
	f.Add([]byte("d1:rd4:BFsd256:" + strings.Repeat("\x01", 256) + "2:id20:" + id20 + "e1:t1:x1:y1:re"))
	f.Add([]byte("d1:ade1:q4:ping1:t1:x1:y1:qe"))
	f.Fuzz(func(t *testing.T, b []byte) {
		r, err := DecodeReply(b)
		if err != nil {
			return
		}
		if len(r.Nodes) > maxNodes || len(r.Peers) > maxPeers || r.Interval < 0 || r.Interval > maxInterval ||
			r.Seeders < -1 || r.Seeders > maxSeeders {
			t.Fatalf("limits not applied: %+v", r)
		}
		for _, n := range r.Nodes {
			if !n.Addr.IsValid() {
				t.Fatalf("invalid node address: %+v", n)
			}
		}
	})
}
