package metadata

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/netip"
	"time"
)

const (
	// DefaultMaxSize is the largest metadata we download.
	DefaultMaxSize = 4 << 20

	dialTimeout   = 5 * time.Second
	peerTimeout   = 15 * time.Second
	pipeline      = 4       // piece requests in flight per peer
	otherTraffic  = 1 << 20 // bytes a peer may send besides the metadata
	parallelParse = 4       // parsing can take many times the metadata's size in memory
)

// Fetcher downloads metadata over outbound TCP connections.
type Fetcher struct {
	maxSize int
	timeout time.Duration
	parsing chan struct{}
}

// NewFetcher returns a Fetcher with the default limits.
func NewFetcher() *Fetcher {
	return &Fetcher{
		maxSize: DefaultMaxSize,
		timeout: peerTimeout,
		parsing: make(chan struct{}, parallelParse),
	}
}

// Fetch gets the metadata for hash from one peer, verifies and parses it.
func (f *Fetcher) Fetch(ctx context.Context, peer netip.AddrPort, hash [20]byte) (*Info, error) {
	ctx, cancel := context.WithTimeout(ctx, f.timeout)
	defer cancel()

	d := net.Dialer{Timeout: dialTimeout}
	conn, err := d.DialContext(ctx, "tcp4", peer.String())
	if err != nil {
		return nil, fail(NoConnection, err)
	}
	defer conn.Close()
	// Closing the connection interrupts any read or write in progress, both
	// at the deadline and when crawling is paused.
	defer context.AfterFunc(ctx, func() { conn.Close() })()

	raw, err := f.download(conn, hash)
	if err != nil {
		// Closing the connection at the deadline looks like a disconnection.
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = &Error{TimedOut, err}
		}
		return nil, err
	}
	if !Matches(raw, hash) {
		return nil, fail(BadData, errors.New("metadata does not match the infohash"))
	}

	select {
	case f.parsing <- struct{}{}:
		defer func() { <-f.parsing }()
	case <-ctx.Done():
		return nil, fail(TimedOut, ctx.Err())
	}
	info, err := ParseInfo(raw)
	if err != nil {
		return nil, fail(BadData, err)
	}
	return info, nil
}

// download returns errors of type *Error.
func (f *Fetcher) download(conn io.ReadWriter, hash [20]byte) ([]byte, error) {
	r := bufio.NewReader(io.LimitReader(conn, int64(f.maxSize)+otherTraffic))

	var peerID [20]byte
	rand.Read(peerID[:])
	if _, err := conn.Write(buildHandshake(hash, peerID)); err != nil {
		return nil, fail(ClosedInHandshake, err)
	}
	reply := make([]byte, handshakeSize)
	if _, err := io.ReadFull(r, reply); err != nil {
		return nil, fail(ClosedInHandshake, err)
	}
	if err := checkHandshake(reply, hash); err != nil {
		return nil, err
	}
	if _, err := conn.Write(extendedHandshake()); err != nil {
		return nil, fail(ClosedLater, err)
	}

	var pieces *assembler
	var theirID byte
	request := func() error {
		if n, ok := pieces.next(); ok {
			if _, err := conn.Write(pieceRequest(theirID, n)); err != nil {
				return fail(ClosedLater, err)
			}
		}
		return nil
	}
	for pieces == nil || !pieces.done() {
		id, body, err := readExtended(r)
		if err != nil {
			return nil, fail(ClosedLater, err)
		}
		switch {
		case id == 0 && pieces == nil:
			var size int
			if theirID, size, err = parseExtendedHandshake(body, f.maxSize); err != nil {
				return nil, err
			}
			pieces = newAssembler(size)
			for range pipeline {
				if err := request(); err != nil {
					return nil, err
				}
			}
		case id == ourMetaID && pieces != nil:
			kind, piece, data, err := parseMetaMessage(body)
			if err != nil {
				return nil, fail(BadData, err)
			}
			switch kind {
			case metaData:
				if err := pieces.add(piece, data); err != nil {
					return nil, fail(BadData, err)
				}
				if err := request(); err != nil {
					return nil, err
				}
			case metaReject:
				return nil, fail(NoMetadata, errors.New("peer refused to send metadata"))
			}
		}
	}
	return pieces.bytes(), nil
}
