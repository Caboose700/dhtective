// Package dht is a query-only DHT client. It never answers other nodes.
package dht

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"dhtective/internal/wire"
)

var (
	// ErrTimeout means that the node did not answer. It is the only error
	// that says anything bad about the node itself.
	ErrTimeout = errors.New("no reply")
	// ErrNotAllowed means that the address must not be contacted.
	ErrNotAllowed = errors.New("address not allowed")
)

// Config configures a Client.
type Config struct {
	Port             int // 0 lets the OS choose
	QueriesPerSecond int
	Timeout          time.Duration
	Allow            func(netip.AddrPort) bool
	Log              *slog.Logger
}

// Client sends queries from a single UDP socket.
type Client struct {
	cfg     Config
	conn    *net.UDPConn
	self    wire.Hash
	limiter *rate.Limiter
	done    chan struct{}

	mu      sync.Mutex
	pending map[transaction]chan *wire.Reply

	Health Health
	Sent   atomic.Int64 // queries
	Panics atomic.Int64
}

// transaction identifies a query. Including the address means that only the
// node we asked can answer.
type transaction struct {
	addr netip.AddrPort
	tid  string
}

// Listen opens the socket and starts reading replies.
func Listen(cfg Config) (*Client, error) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: cfg.Port})
	if err != nil {
		return nil, err
	}
	c := &Client{
		cfg:     cfg,
		conn:    conn,
		limiter: rate.NewLimiter(rate.Limit(cfg.QueriesPerSecond), max(1, cfg.QueriesPerSecond/10)),
		done:    make(chan struct{}),
		pending: make(map[transaction]chan *wire.Reply),
	}
	rand.Read(c.self[:])
	go c.read()
	return c, nil
}

// LocalAddr returns the socket's address.
func (c *Client) LocalAddr() net.Addr { return c.conn.LocalAddr() }

// Close closes the socket and waits for the reader to finish.
func (c *Client) Close() {
	c.conn.Close()
	<-c.done
}

// Query sends one query and waits for its reply. If the node answers with an
// error message, that is returned as a *wire.RemoteError.
func (c *Client) Query(ctx context.Context, to netip.AddrPort, method string, target wire.Hash) (*wire.Reply, error) {
	if !c.cfg.Allow(to) {
		return nil, ErrNotAllowed
	}
	if err := c.limiter.Wait(ctx); err != nil {
		return nil, err
	}

	var tid [4]byte
	rand.Read(tid[:])
	packet, err := wire.EncodeQuery(string(tid[:]), method, c.self, target)
	if err != nil {
		return nil, err
	}

	key := transaction{to, string(tid[:])}
	replies := make(chan *wire.Reply, 1)
	c.mu.Lock()
	c.pending[key] = replies
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, key)
		c.mu.Unlock()
	}()

	// Unreachable, permission and similar errors are treated as temporary.
	// They count against our own connectivity, not against the node.
	if _, err := c.conn.WriteToUDPAddrPort(packet, to); err != nil {
		c.Health.Record(false)
		return nil, fmt.Errorf("sending to %s: %w", to, err)
	}

	c.Sent.Add(1)

	timeout := time.NewTimer(c.cfg.Timeout)
	defer timeout.Stop()
	select {
	case r := <-replies:
		c.Health.Record(true)
		if r.Err != nil {
			return nil, r.Err
		}
		return r, nil
	case <-timeout.C:
		c.Health.Record(false)
		return nil, ErrTimeout
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// read runs until the socket is closed. No other error stops it.
func (c *Client) read() {
	defer close(c.done)
	buf := make([]byte, wire.MaxPacket+1)
	for {
		n, from, err := c.conn.ReadFromUDPAddrPort(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			c.cfg.Log.Warn("reading from the DHT socket failed; retrying", "err", err)
			time.Sleep(time.Second)
			continue
		}
		c.handle(buf[:n], from)
	}
}

func (c *Client) handle(packet []byte, from netip.AddrPort) {
	defer func() {
		if p := recover(); p != nil {
			c.Panics.Add(1)
			c.cfg.Log.Error("panic while handling a packet",
				"from", from, "panic", p, "stack", string(debug.Stack()))
		}
	}()
	from = netip.AddrPortFrom(from.Addr().Unmap(), from.Port())
	reply, err := wire.DecodeReply(packet)
	if err != nil { // includes queries, which we never answer
		return
	}
	key := transaction{from, reply.TID}
	c.mu.Lock()
	replies, ok := c.pending[key]
	delete(c.pending, key) // so a second reply is ignored
	c.mu.Unlock()
	if ok {
		replies <- reply
	}
}
