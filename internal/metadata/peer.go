package metadata

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/anacrolix/torrent/bencode"
)

// Reason says why metadata could not be fetched from a peer.
type Reason int

// The reasons.
const (
	NoConnection      Reason = iota
	ClosedInHandshake        // includes peers that insist on encryption
	ClosedLater
	NoMetadata // the peer doesn't have it or won't send it
	TimedOut   // after connecting
	BadData
	NumReasons int = iota
)

// Error is the error type returned by Fetcher.Fetch.
type Error struct {
	Reason Reason
	Err    error
}

func (e *Error) Error() string { return e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

// fail gives err a reason, unless it already has one.
func fail(reason Reason, err error) error {
	if e := (*Error)(nil); errors.As(err, &e) {
		return err
	}
	return &Error{reason, err}
}

const (
	pieceSize = 16 * 1024

	protocolName  = "\x13BitTorrent protocol"
	handshakeSize = len(protocolName) + 8 + 20 + 20
	extensionByte = len(protocolName) + 5 // reserved byte holding the BEP 10 bit
	extensionBit  = 0x10

	msgExtended = 20
	ourMetaID   = 1 // the ID we ask peers to use for ut_metadata messages

	maxMessage  = 1 << 20  // any message; unwanted ones are skipped, not stored
	maxExtended = 64 << 10 // extension messages, which are held in memory

	metaRequest = 0
	metaData    = 1
	metaReject  = 2
)

func buildHandshake(hash, peerID [20]byte) []byte {
	b := make([]byte, 0, handshakeSize)
	b = append(b, protocolName...)
	b = append(b, make([]byte, 8)...)
	b[extensionByte] |= extensionBit
	b = append(b, hash[:]...)
	return append(b, peerID[:]...)
}

func checkHandshake(b []byte, hash [20]byte) error {
	switch {
	case len(b) != handshakeSize || string(b[:len(protocolName)]) != protocolName:
		return fail(BadData, errors.New("not a BitTorrent handshake"))
	case b[extensionByte]&extensionBit == 0:
		return fail(NoMetadata, errors.New("peer has no extension protocol"))
	case [20]byte(b[len(protocolName)+8:][:20]) != hash:
		return fail(BadData, errors.New("peer answered for another torrent"))
	}
	return nil
}

func frameExtended(id byte, body []byte) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(body)+2))
	b = append(b, msgExtended, id)
	return append(b, body...)
}

func extendedHandshake() []byte {
	return frameExtended(0, fmt.Appendf(nil, "d1:md11:ut_metadatai%deee", ourMetaID))
}

func pieceRequest(theirID byte, piece int) []byte {
	return frameExtended(theirID, fmt.Appendf(nil, "d8:msg_typei%de5:piecei%dee", metaRequest, piece))
}

// readExtended returns the next extension message, skipping everything else.
// The caller must limit how much r can yield.
func readExtended(r io.Reader) (id byte, body []byte, err error) {
	for {
		var head [4]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			return 0, nil, err
		}
		size := binary.BigEndian.Uint32(head[:])
		if size == 0 { // keep-alive
			continue
		}
		if size > maxMessage {
			return 0, nil, fail(BadData, fmt.Errorf("message of %d bytes is too large", size))
		}
		var kind [1]byte
		if _, err := io.ReadFull(r, kind[:]); err != nil {
			return 0, nil, err
		}
		size--
		if kind[0] != msgExtended {
			if _, err := io.CopyN(io.Discard, r, int64(size)); err != nil {
				return 0, nil, err
			}
			continue
		}
		if size < 1 || size > maxExtended {
			return 0, nil, fail(BadData, fmt.Errorf("extension message of %d bytes", size))
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(r, body); err != nil {
			return 0, nil, err
		}
		return body[0], body[1:], nil
	}
}

// parseExtendedHandshake returns the peer's ID for ut_metadata messages and
// the metadata size it claims.
func parseExtendedHandshake(b []byte, maxSize int) (theirID byte, size int, err error) {
	var m struct {
		M struct {
			Metadata int64 `bencode:"ut_metadata"`
		} `bencode:"m"`
		Size int64 `bencode:"metadata_size"`
	}
	if err := bencode.Unmarshal(b, &m); err != nil {
		return 0, 0, fail(BadData, err)
	}
	if m.M.Metadata < 1 || m.M.Metadata > 255 {
		return 0, 0, fail(NoMetadata, errors.New("peer does not offer metadata"))
	}
	if m.Size == 0 {
		return 0, 0, fail(NoMetadata, errors.New("peer has no metadata yet"))
	}
	if m.Size < 0 || m.Size > int64(maxSize) {
		return 0, 0, fail(BadData, fmt.Errorf("metadata size %d is out of range", m.Size))
	}
	return byte(m.M.Metadata), int(m.Size), nil
}

// parseMetaMessage splits a ut_metadata message into its header and data.
// The piece number is whatever the peer claims; assembler.add checks it.
func parseMetaMessage(b []byte) (kind, piece int64, data []byte, err error) {
	var m struct {
		Kind  int64 `bencode:"msg_type"`
		Piece int64 `bencode:"piece"`
	}
	dec := bencode.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(&m); err != nil {
		return 0, 0, nil, err
	}
	if dec.Offset < 0 || dec.Offset > int64(len(b)) {
		return 0, 0, nil, errors.New("bad message header")
	}
	return m.Kind, m.Piece, b[dec.Offset:], nil
}

// assembler collects metadata pieces. It accepts only pieces that were
// requested, once each, at exactly the right length.
type assembler struct {
	size      int
	pieces    [][]byte
	requested int // pieces below this number have been requested
	received  int
}

func newAssembler(size int) *assembler {
	return &assembler{size: size, pieces: make([][]byte, (size+pieceSize-1)/pieceSize)}
}

// next returns the next piece to request, or false if all have been.
func (a *assembler) next() (int, bool) {
	if a.requested >= len(a.pieces) {
		return 0, false
	}
	a.requested++
	return a.requested - 1, true
}

func (a *assembler) add(piece int64, data []byte) error {
	if piece < 0 || piece >= int64(a.requested) {
		return fmt.Errorf("piece %d was not requested", piece)
	}
	if a.pieces[piece] != nil {
		return fmt.Errorf("piece %d was sent twice", piece)
	}
	want := min(pieceSize, a.size-int(piece)*pieceSize)
	if len(data) != want {
		return fmt.Errorf("piece %d has %d bytes, not %d", piece, len(data), want)
	}
	a.pieces[piece] = data
	a.received++
	return nil
}

func (a *assembler) done() bool { return a.received == len(a.pieces) }

func (a *assembler) bytes() []byte { return bytes.Join(a.pieces, nil) }
