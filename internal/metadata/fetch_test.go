package metadata

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"
)

// bigInfo is valid metadata that spans several pieces.
var bigInfo = []byte(fmt.Sprintf("d6:lengthi42e4:name5:a.iso6:pieces%d:%se", 6*pieceSize, strings.Repeat("p", 6*pieceSize)))

func dataMessage(piece int64, data []byte) []byte {
	return frameExtended(ourMetaID, append(fmt.Appendf(nil, "d8:msg_typei1e5:piecei%de10:total_sizei1ee", piece), data...))
}

func pieceOf(info []byte, n int) []byte {
	return info[n*pieceSize : min(len(info), (n+1)*pieceSize)]
}

// fakePeer accepts one connection on loopback and handles it with serve,
// after completing the handshakes. It claims a metadata size of size.
func fakePeer(t *testing.T, hash [20]byte, size int, serve func(net.Conn)) netip.AddrPort {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := io.ReadFull(conn, make([]byte, handshakeSize)); err != nil {
			return
		}
		conn.Write(buildHandshake(hash, [20]byte{}))
		// Things a real peer sends first: a bitfield and a keep-alive.
		conn.Write([]byte{0, 0, 0, 3, 5, 0xff, 0xff, 0, 0, 0, 0})
		conn.Write(frameExtended(0, fmt.Appendf(nil, "d1:md11:ut_metadatai9ee13:metadata_sizei%dee", size)))
		serve(conn)
	}()
	return l.Addr().(*net.TCPAddr).AddrPort()
}

// servePieces answers piece requests honestly.
func servePieces(info []byte) func(net.Conn) {
	return func(conn net.Conn) {
		for {
			id, body, err := readExtended(conn)
			if err != nil {
				return
			}
			if id != 9 { // our extended handshake
				continue
			}
			_, piece, _, err := parseMetaMessage(body)
			if err != nil {
				return
			}
			conn.Write(dataMessage(piece, pieceOf(info, int(piece))))
		}
	}
}

func testFetcher() *Fetcher {
	f := NewFetcher()
	f.timeout = 2 * time.Second
	return f
}

func TestFetch(t *testing.T) {
	hash := sha1.Sum(bigInfo)
	peer := fakePeer(t, hash, len(bigInfo), servePieces(bigInfo))
	info, err := testFetcher().Fetch(context.Background(), peer, hash)
	if err != nil {
		t.Fatal(err)
	}
	if info.Name != "a.iso" || info.Size != 42 {
		t.Errorf("got %+v", info)
	}
}

func TestFetchHostilePeers(t *testing.T) {
	hash := sha1.Sum(bigInfo)
	send := func(msgs ...[]byte) func(net.Conn) {
		return func(conn net.Conn) {
			conn.Write(bytes.Join(msgs, nil))
			io.Copy(io.Discard, conn)
		}
	}
	first := pieceOf(bigInfo, 0)
	for name, c := range map[string]struct {
		size  int
		serve func(net.Conn)
		want  string
		why   Reason
	}{
		"negative piece":   {len(bigInfo), send(dataMessage(-1, first)), "not requested", BadData},
		"huge piece":       {len(bigInfo), send(dataMessage(1<<62, first)), "not requested", BadData},
		"unrequested":      {len(bigInfo), send(dataMessage(pipeline+1, first)), "not requested", BadData},
		"duplicate":        {len(bigInfo), send(dataMessage(0, first), dataMessage(0, first)), "twice", BadData},
		"short piece":      {len(bigInfo), send(dataMessage(0, first[:10])), "10 bytes", BadData},
		"long piece":       {len(bigInfo), send(dataMessage(0, append(first[:pieceSize:pieceSize], 'x'))), "16385 bytes", BadData},
		"zero size":        {0, send(), "no metadata yet", NoMetadata},
		"negative size":    {-1, send(), "out of range", BadData},
		"oversized":        {DefaultMaxSize + 1, send(), "out of range", BadData},
		"reject":           {len(bigInfo), send(frameExtended(ourMetaID, []byte("d8:msg_typei2e5:piecei0ee"))), "refused", NoMetadata},
		"garbage":          {len(bigInfo), send(frameExtended(ourMetaID, []byte("zzz"))), "", BadData},
		"oversized frame":  {len(bigInfo), send([]byte{0xff, 0xff, 0xff, 0xff, 20}), "too large", BadData},
		"altered metadata": {len(bigInfo), servePieces(bytes.ReplaceAll(bigInfo, []byte("a.iso"), []byte("b.iso"))), "does not match", BadData},
		"hangs up":         {len(bigInfo), func(c net.Conn) { readExtended(c) }, "", ClosedLater},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := testFetcher().Fetch(context.Background(), fakePeer(t, hash, c.size, c.serve), hash)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("got error %v, want one containing %q", err, c.want)
			}
			if got := reason(err); got != c.why {
				t.Errorf("%v: got reason %d, want %d", err, got, c.why)
			}
		})
	}
}

func reason(err error) Reason {
	var e *Error
	if errors.As(err, &e) {
		return e.Reason
	}
	return -1
}

func TestFetchReasons(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().(*net.TCPAddr).AddrPort()
	go func() { // hangs up early, like a peer that insists on encryption
		if conn, err := l.Accept(); err == nil {
			io.ReadFull(conn, make([]byte, 1))
			conn.Close()
		}
	}()
	if _, err := testFetcher().Fetch(context.Background(), addr, [20]byte{}); reason(err) != ClosedInHandshake {
		t.Errorf("hanging up: %v (%d)", err, reason(err))
	}
	l.Close()
	if _, err := testFetcher().Fetch(context.Background(), addr, [20]byte{}); reason(err) != NoConnection {
		t.Errorf("refusing: %v (%d)", err, reason(err))
	}
}

func TestFetchGivesUp(t *testing.T) {
	hash := sha1.Sum(bigInfo)
	stall := func(conn net.Conn) { io.Copy(io.Discard, conn) }
	f := testFetcher()
	f.timeout = 200 * time.Millisecond
	start := time.Now()
	if _, err := f.Fetch(context.Background(), fakePeer(t, hash, len(bigInfo), stall), hash); reason(err) != TimedOut {
		t.Errorf("a stalled peer: got %v, want a timeout", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("giving up took %v", took)
	}

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	start = time.Now()
	if _, err := testFetcher().Fetch(ctx, fakePeer(t, hash, len(bigInfo), stall), hash); err == nil {
		t.Error("a cancelled fetch produced metadata")
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("cancelling took %v", took)
	}
}

func FuzzCheckHandshake(f *testing.F) {
	f.Add(buildHandshake([20]byte{1}, [20]byte{2}))
	f.Add([]byte("\x13BitTorrent protocol"))
	f.Fuzz(func(t *testing.T, b []byte) {
		if checkHandshake(b, [20]byte{1}) == nil && len(b) != handshakeSize {
			t.Fatalf("accepted %d bytes", len(b))
		}
	})
}

func FuzzParseExtendedHandshake(f *testing.F) {
	f.Add([]byte("d1:md11:ut_metadatai9ee13:metadata_sizei100ee"))
	f.Add([]byte("d1:md11:ut_metadatai-1ee13:metadata_sizei99999999999ee"))
	f.Fuzz(func(t *testing.T, b []byte) {
		id, size, err := parseExtendedHandshake(b, DefaultMaxSize)
		if err == nil && (id == 0 || size < 1 || size > DefaultMaxSize) {
			t.Fatalf("accepted id %d, size %d", id, size)
		}
	})
}

func FuzzReadExtended(f *testing.F) {
	f.Add(append([]byte{0, 0, 0, 0, 0, 0, 0, 2, 5, 1}, extendedHandshake()...))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 20})
	f.Fuzz(func(t *testing.T, b []byte) {
		if _, body, err := readExtended(bytes.NewReader(b)); err == nil && len(body) >= maxExtended {
			t.Fatalf("message of %d bytes", len(body))
		}
	})
}

// FuzzPieces feeds a stream of length-prefixed messages to the metadata
// parser and assembler.
func FuzzPieces(f *testing.F) {
	f.Add(uint32(5), append([]byte{0, 46}, []byte("d8:msg_typei1e5:piecei0e10:total_sizei5eehello")...))
	f.Add(uint32(40000), []byte("\x00\x1ad8:msg_typei1e5:piecei-1ee"))
	f.Fuzz(func(t *testing.T, size uint32, b []byte) {
		a := newAssembler(1 + int(size%DefaultMaxSize))
		for range pipeline {
			a.next()
		}
		for len(b) >= 2 && !a.done() {
			n := min(int(binary.BigEndian.Uint16(b)), len(b)-2)
			msg := b[2 : 2+n]
			b = b[2+n:]
			if _, piece, data, err := parseMetaMessage(msg); err == nil {
				a.add(piece, data)
			}
		}
		if a.done() && len(a.bytes()) != a.size {
			t.Fatalf("assembled %d bytes, want %d", len(a.bytes()), a.size)
		}
	})
}
