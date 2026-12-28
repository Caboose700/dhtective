// Package wire encodes DHT queries and decodes DHT replies (BEP 5, 33, 43, 51).
// Everything it decodes is untrusted.
package wire

import (
	"errors"
	"fmt"
	"math"
	"net/netip"
	"time"

	"github.com/anacrolix/dht/v2/krpc"
	"github.com/anacrolix/torrent/bencode"
)

const (
	// MaxPacket is the largest reply we accept. Real ones fit in one MTU.
	MaxPacket = 4096

	maxNodes    = 64
	maxPeers    = 512
	maxInterval = 6 * time.Hour // the limit set by BEP 51
	maxErrorLen = 128

	// maxSeeders is where BEP 33 filters stop being reliable. A higher
	// estimate, up to infinity for a full filter, is treated as bogus.
	maxSeeders = 6000
)

// Hash is a 20-byte infohash or node ID.
type Hash = [20]byte

// Query methods.
const (
	FindNode         = "find_node"
	GetPeers         = "get_peers"
	SampleInfohashes = "sample_infohashes"
	// Scrape is get_peers with the BEP 33 scrape flag. Nodes answer it with
	// seeder statistics, often instead of peers.
	Scrape = "scrape"
)

type queryArgs struct {
	ID       string `bencode:"id"`
	InfoHash string `bencode:"info_hash,omitempty"`
	Scrape   int    `bencode:"scrape,omitempty"`
	Target   string `bencode:"target,omitempty"`
}

type queryMsg struct {
	A  queryArgs `bencode:"a"`
	Q  string    `bencode:"q"`
	RO int       `bencode:"ro"`
	T  string    `bencode:"t"`
	Y  string    `bencode:"y"`
}

// EncodeQuery builds a query packet. All our queries carry the BEP 43
// read-only flag, because nobody can reach us.
func EncodeQuery(tid, method string, self, target Hash) ([]byte, error) {
	m := queryMsg{A: queryArgs{ID: string(self[:])}, Q: method, RO: 1, T: tid, Y: "q"}
	switch method {
	case GetPeers:
		m.A.InfoHash = string(target[:])
	case Scrape:
		m.Q = GetPeers
		m.A.InfoHash = string(target[:])
		m.A.Scrape = 1
	case FindNode, SampleInfohashes:
		m.A.Target = string(target[:])
	default:
		return nil, fmt.Errorf("unknown query method %q", method)
	}
	return bencode.Marshal(m)
}

// Node is a DHT node mentioned in a reply.
type Node struct {
	ID   Hash
	Addr netip.AddrPort
}

// Reply is a decoded and checked response or error message.
type Reply struct {
	TID string
	Err *RemoteError // set for error messages; the fields below are then empty

	ID    Hash
	Nodes []Node
	Peers []netip.AddrPort

	// Sampled is true if the node supports BEP 51, even with no samples.
	Sampled  bool
	Samples  []Hash
	Interval time.Duration

	// Seeders is the node's own estimate, or -1 if it gave no usable one.
	Seeders int
}

// RemoteError is a DHT error message. The node is alive but refused us.
type RemoteError struct {
	Code    int64
	Message string
}

func (e *RemoteError) Error() string {
	return fmt.Sprintf("remote error %d: %q", e.Code, e.Message)
}

// ErrQuery is returned for queries from other nodes, which we never answer.
var ErrQuery = errors.New("message is a query")

// Variable-length fields are decoded as strings, not fixed-size arrays: the
// bencode package silently pads or truncates when filling an array.
type replyMsg struct {
	T string        `bencode:"t"`
	Y string        `bencode:"y"`
	R *replyBody    `bencode:"r"`
	E bencode.Bytes `bencode:"e"`
}

type replyBody struct {
	ID       string   `bencode:"id"`
	Nodes    string   `bencode:"nodes"`
	Values   []string `bencode:"values"`
	Samples  *string  `bencode:"samples"`
	Interval int64    `bencode:"interval"`
	Seeds    string   `bencode:"BFsd"`
}

// DecodeReply parses one packet.
func DecodeReply(b []byte) (*Reply, error) {
	if len(b) > MaxPacket {
		return nil, fmt.Errorf("packet of %d bytes is too large", len(b))
	}
	var m replyMsg
	if err := bencode.Unmarshal(b, &m); err != nil {
		// Some clients append junk after a valid message; that is harmless.
		var trailing bencode.ErrUnusedTrailingBytes
		if !errors.As(err, &trailing) {
			return nil, err
		}
	}
	switch m.Y {
	case "r":
		if m.R == nil {
			return nil, errors.New("response has no body")
		}
		r := &Reply{TID: m.T}
		return r, r.fill(m.R)
	case "e":
		return &Reply{TID: m.T, Err: decodeError(m.E)}, nil
	case "q":
		return nil, ErrQuery
	default:
		return nil, errors.New("unknown message type")
	}
}

func (r *Reply) fill(body *replyBody) error {
	if len(body.ID) != len(r.ID) {
		return fmt.Errorf("node ID has %d bytes", len(body.ID))
	}
	copy(r.ID[:], body.ID)

	var nodes krpc.CompactIPv4NodeInfo
	if err := nodes.UnmarshalBinary([]byte(body.Nodes)); err != nil {
		return fmt.Errorf("nodes: %w", err)
	}
	for _, n := range nodes[:min(len(nodes), maxNodes)] {
		if ip, ok := netip.AddrFromSlice(n.Addr.IP); ok {
			r.Nodes = append(r.Nodes, Node{ID: n.ID, Addr: netip.AddrPortFrom(ip, uint16(n.Addr.Port))})
		}
	}

	for _, v := range body.Values[:min(len(body.Values), maxPeers)] {
		if len(v) != 6 { // 18 bytes would be IPv6, which we don't use
			continue
		}
		ip := netip.AddrFrom4([4]byte([]byte(v[:4])))
		r.Peers = append(r.Peers, netip.AddrPortFrom(ip, uint16(v[4])<<8|uint16(v[5])))
	}

	r.Seeders = estimateSeeders(body.Seeds)

	if body.Samples != nil {
		s := *body.Samples
		if len(s)%len(Hash{}) != 0 {
			return fmt.Errorf("samples has %d bytes", len(s))
		}
		r.Sampled = true
		for ; len(s) > 0; s = s[len(Hash{}):] {
			r.Samples = append(r.Samples, Hash([]byte(s[:len(Hash{})])))
		}
		// Clamp before converting, so a huge value can't overflow.
		secs := min(max(body.Interval, 0), int64(maxInterval/time.Second))
		r.Interval = time.Duration(secs) * time.Second
	}
	return nil
}

// estimateSeeders reads a BEP 33 Bloom filter. It returns -1 for anything that
// is not exactly the right size or has too many bits set to be believable.
func estimateSeeders(b string) int {
	var filter krpc.ScrapeBloomFilter
	if len(b) != len(filter) {
		return -1
	}
	copy(filter[:], b)
	if filter == (krpc.ScrapeBloomFilter{}) {
		return 0 // the formula would give 0.5
	}
	n := filter.EstimateCount()
	if math.IsNaN(n) || n > maxSeeders {
		return -1
	}
	return max(1, int(math.Round(n)))
}

// decodeError never fails: any error message proves that the node is alive.
func decodeError(b []byte) *RemoteError {
	e := &RemoteError{}
	// Decoded as any, because the bencode package can't fill a []any.
	var v any
	if len(b) == 0 || bencode.Unmarshal(b, &v) != nil {
		return e
	}
	parts, _ := v.([]any)
	if len(parts) > 0 {
		e.Code, _ = parts[0].(int64)
	}
	if len(parts) > 1 {
		msg, _ := parts[1].(string)
		e.Message = msg[:min(len(msg), maxErrorLen)]
	}
	return e
}
