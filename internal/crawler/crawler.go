// Package crawler finds torrents in the DHT using outbound queries only:
//
//	nodes -> sample_infohashes -> get_peers -> metadata -> blocklist -> index
//
// Queues between the stages are bounded. When a later stage is busy, the
// earlier ones wait. Separately, stored torrents are scraped for their seeders,
// again and again; the index says which ones are due.
package crawler

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"dhtective/internal/dht"
	"dhtective/internal/metadata"
	"dhtective/internal/wire"
)

const (
	// Sampling is far faster than fetching metadata, so it runs only while few
	// infohashes are waiting. That keeps discovery steady and peers fresh. The
	// queue has room for what every sampler may add after the last check.
	samplers           = 16
	maxSamplesPerReply = 50
	lowWater           = 100
	hashQueue          = lowWater + samplers*maxSamplesPerReply
	peerQueue          = 32

	scrapeBatch   = 2000
	scrapeStart   = 4 // known nodes a scrape starts from
	enoughScrapes = 4 // estimates to take the median of
	rescrapeAfter = 24 * time.Hour

	flushInterval = 10 * time.Second

	maxLookupQueries = 8  // get_peers queries per infohash
	enoughPeers      = 5  // stop looking for more after this many
	maxPeersKept     = 50 // per infohash
	maxPeersTried    = 10 // per infohash

	minRevisit   = 5 * time.Minute // even if a node allows sampling sooner
	plainRevisit = time.Hour       // for nodes without BEP 51

	explorers      = 4
	fewCandidates  = 200
	bootstrapKnown = 20 // known nodes asked when bootstrapping again
)

// DefaultBootstrap lists well-known public DHT routers.
var DefaultBootstrap = []string{
	"router.bittorrent.com:6881",
	"router.utorrent.com:6881",
	"dht.transmissionbt.com:6881",
	"dht.libtorrent.org:25401",
}

// Index is where torrents are stored.
type Index interface {
	Has(wire.Hash) (bool, error) // false if it should be fetched, even again
	Save(wire.Hash, *metadata.Info) error
	// ScrapeDue returns torrents not scraped for maxAge, most urgent first.
	ScrapeDue(maxAge time.Duration, limit int) ([]wire.Hash, error)
	SetSeeders(wire.Hash, int) error // negative if nobody knew
	Seen(wire.Hash)                  // cheap; written by the next Flush
	Flush() error
	Len() int64
}

// Config configures a Crawler. All fields are required.
type Config struct {
	Client              *dht.Client
	Fetch               func(context.Context, netip.AddrPort, wire.Hash) (*metadata.Info, error)
	Index               Index
	Blocked             func(*metadata.Info) bool
	InterfaceUp         func() error
	Allow               func(netip.AddrPort) bool // which addresses may be contacted
	Bootstrap           []string
	MetadataConcurrency int
	ScrapeConcurrency   int
	MaxFiles            int           // stored per torrent
	CheckInterval       time.Duration // how often connectivity is checked
	RetryInterval       time.Duration // how long to wait between bootstrap attempts
	LogInterval         time.Duration
	Log                 *slog.Logger
}

// Crawler is the whole pipeline.
type Crawler struct {
	cfg   Config
	table *dht.Table
	gate  *gate
	state atomic.Value // string, for the log

	hashes    chan sighting
	peers     chan swarm
	attempted *dht.Recent[wire.Hash] // infohashes looked at recently
	blocked   *dht.Recent[wire.Hash] // blocklisted ones; never written to disk

	indexErrors rate.Sometimes // limits how often they are logged

	stats struct {
		newHashes, repeats        atomic.Int64
		noPeers                   atomic.Int64
		metadataTried, metadataOK atomic.Int64
		blocked                   atomic.Int64
		scrapesTried, scraped     atomic.Int64
		indexErrors, panics       atomic.Int64
		peersTried                atomic.Int64
		peerFailures              [metadata.NumReasons]atomic.Int64
	}
}

// sighting is an infohash and the node that reported it.
type sighting struct {
	hash wire.Hash
	from netip.AddrPort
}

// swarm is a sighting and some peers that may have the metadata.
type swarm struct {
	sighting
	peers []netip.AddrPort
}

// New returns a Crawler that is ready to Run.
func New(cfg Config) *Crawler {
	c := &Crawler{
		cfg:       cfg,
		table:     dht.NewTable(),
		gate:      newGate(),
		hashes:    make(chan sighting, hashQueue),
		peers:     make(chan swarm, peerQueue),
		attempted: dht.NewRecent[wire.Hash](500_000, 3*time.Hour),
		blocked:   dht.NewRecent[wire.Hash](500_000, 30*24*time.Hour),

		indexErrors: rate.Sometimes{Interval: time.Minute},
	}
	c.state.Store("starting")
	return c
}

// Run crawls until ctx is cancelled.
func (c *Crawler) Run(ctx context.Context) {
	var wg sync.WaitGroup
	start := func(n int, name string, work func(ctx, period context.Context)) {
		for range n {
			wg.Go(func() {
				for {
					period, err := c.gate.wait(ctx)
					if err != nil {
						return
					}
					c.safely(name, func() { work(ctx, period) })
				}
			})
		}
	}
	start(samplers, "discovery", c.discover)
	start(c.cfg.MetadataConcurrency, "get_peers", c.lookUp)
	start(explorers, "exploration", c.explore)
	start(c.cfg.MetadataConcurrency, "metadata", c.fetch)
	start(1, "scrape", c.scrapeDue)
	wg.Go(func() { c.monitor(ctx) })
	wg.Go(func() {
		for sleep(ctx, flushInterval) {
			c.indexError(c.cfg.Index.Flush())
		}
	})
	wg.Go(func() { c.logStats(ctx) })
	wg.Wait()
}

// safely runs one unit of work and survives a panic in it.
func (c *Crawler) safely(name string, work func()) {
	defer func() {
		if p := recover(); p != nil {
			c.stats.panics.Add(1)
			c.cfg.Log.Error("panic in "+name, "panic", p, "stack", string(debug.Stack()))
		}
	}()
	work()
}

// monitor opens the gate once the DHT can be reached, and closes it when the
// interface or the connection goes away.
func (c *Crawler) monitor(ctx context.Context) {
	defer c.gate.close()
	for ctx.Err() == nil {
		if err := c.cfg.InterfaceUp(); err != nil {
			c.setState("paused: required interface is not up", "err", err)
			sleep(ctx, c.cfg.CheckInterval)
			continue
		}
		answered := c.bootstrap(ctx)
		if answered == 0 {
			c.setState("paused: no DHT node answers")
			sleep(ctx, c.cfg.RetryInterval)
			continue
		}
		c.cfg.Client.Health.Reset()
		c.gate.open(ctx)
		c.setState("crawling", "bootstrap_replies", answered)

		for c.connected() && sleep(ctx, c.cfg.CheckInterval) {
		}
		c.gate.close()
		c.table.Forgive()
	}
}

func (c *Crawler) connected() bool {
	if err := c.cfg.InterfaceUp(); err != nil {
		c.setState("paused: required interface is not up", "err", err)
		return false
	}
	if c.cfg.Client.Health.Bad() {
		c.setState("paused: nearly all queries fail")
		return false
	}
	return true
}

func (c *Crawler) setState(state string, attrs ...any) {
	if c.state.Swap(state) != state {
		c.cfg.Log.Info(state, attrs...)
	}
}

// bootstrap asks the public routers and some known nodes for more nodes, and
// returns how many answered.
func (c *Crawler) bootstrap(ctx context.Context) int {
	var wg sync.WaitGroup
	var answered atomic.Int64
	ask := func(addr netip.AddrPort) {
		if c.findNodes(ctx, addr) == nil {
			answered.Add(1)
		}
	}
	for _, addr := range c.table.Random(bootstrapKnown) {
		wg.Go(func() { c.safely("bootstrap", func() { ask(addr) }) })
	}
	for _, name := range c.cfg.Bootstrap {
		wg.Go(func() {
			c.safely("bootstrap", func() {
				addrs, err := resolve(ctx, name)
				if err != nil { // temporary: tried again next time
					c.cfg.Log.Warn("can't resolve bootstrap node", "name", name, "err", err)
				}
				for _, addr := range addrs {
					ask(addr)
				}
			})
		})
	}
	wg.Wait()
	return int(answered.Load())
}

func resolve(ctx context.Context, name string) ([]netip.AddrPort, error) {
	host, portText, err := net.SplitHostPort(name)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip4", host)
	if err != nil {
		return nil, err
	}
	var addrs []netip.AddrPort
	for _, ip := range ips[:min(len(ips), 4)] {
		addrs = append(addrs, netip.AddrPortFrom(ip.Unmap(), uint16(port)))
	}
	return addrs, nil
}

// findNodes asks one node for others near a random target.
func (c *Crawler) findNodes(ctx context.Context, addr netip.AddrPort) error {
	r, err := c.cfg.Client.Query(ctx, addr, wire.FindNode, randomHash())
	if err != nil {
		return err
	}
	c.addNodes(r.Nodes)
	return nil
}

func (c *Crawler) addNodes(nodes []wire.Node) {
	for _, n := range nodes {
		if c.cfg.Allow(n.Addr) {
			c.table.AddCandidate(n.Addr)
		}
	}
}

// queryFailed blames the node only if it was the node's fault.
func (c *Crawler) queryFailed(addr netip.AddrPort, err error) {
	if errors.Is(err, dht.ErrTimeout) {
		c.table.Silent(addr)
	}
}

// discover visits the next node that is due and samples its infohashes.
func (c *Crawler) discover(_, period context.Context) {
	if len(c.hashes) >= lowWater {
		sleep(period, 250*time.Millisecond)
		return
	}
	visit, ok := c.table.Next(time.Now())
	if !ok {
		sleep(period, 250*time.Millisecond)
		return
	}

	method := wire.SampleInfohashes
	if visit.Known && !visit.BEP51 {
		method = wire.FindNode
	}
	r, err := c.cfg.Client.Query(period, visit.Addr, method, randomHash())
	var refused *wire.RemoteError
	if errors.As(err, &refused) && method == wire.SampleInfohashes {
		// Alive, but without BEP 51. It can still tell us about other nodes.
		r, err = c.cfg.Client.Query(period, visit.Addr, wire.FindNode, randomHash())
	}
	if err != nil {
		c.queryFailed(visit.Addr, err)
		return
	}

	revisit := plainRevisit
	if r.Sampled {
		revisit = max(r.Interval, minRevisit)
	}
	c.table.Answered(visit.Addr, r.ID, r.Sampled, time.Now().Add(revisit))
	c.addNodes(r.Nodes)
	for _, hash := range r.Samples[:min(len(r.Samples), maxSamplesPerReply)] {
		c.sighted(hash, visit.Addr)
	}
}

func (c *Crawler) sighted(hash wire.Hash, from netip.AddrPort) {
	if c.blocked.Has(hash) {
		return
	}
	c.cfg.Index.Seen(hash)
	if !c.attempted.Add(hash) {
		c.stats.repeats.Add(1)
		return
	}
	known, err := c.cfg.Index.Has(hash)
	if c.indexError(err) {
		c.attempted.Remove(hash)
		return
	}
	if known {
		c.stats.repeats.Add(1)
		return
	}
	select {
	case c.hashes <- sighting{hash, from}:
		c.stats.newHashes.Add(1)
	default: // full: let a later sighting try again
		c.attempted.Remove(hash)
	}
}

// indexError counts and logs a database error, and reports whether there was
// one. Crawling goes on, because the cause may be temporary.
func (c *Crawler) indexError(err error) bool {
	if err == nil {
		return false
	}
	c.stats.indexErrors.Add(1)
	c.indexErrors.Do(func() { c.cfg.Log.Error("database error", "err", err) })
	return true
}

// explore looks for more nodes when few candidates are left.
func (c *Crawler) explore(_, period context.Context) {
	if _, candidates := c.table.Len(); candidates < fewCandidates {
		for _, addr := range c.table.Random(1) {
			if err := c.findNodes(period, addr); err != nil {
				c.queryFailed(addr, err)
			}
		}
	}
	sleep(period, 500*time.Millisecond)
}

// lookUp finds peers for one infohash.
func (c *Crawler) lookUp(ctx, period context.Context) {
	var s sighting
	select {
	case s = <-c.hashes:
	case <-period.Done():
		return
	}
	var peers []netip.AddrPort
	// The node that reported the infohash most likely knows its peers.
	from := []wire.Node{{Addr: s.from}}
	c.lookup(period, s.hash, from, wire.GetPeers, func(r *wire.Reply) (enough bool) {
		for _, p := range r.Peers {
			if len(peers) < maxPeersKept && c.cfg.Allow(p) && !slices.Contains(peers, p) {
				peers = append(peers, p)
			}
		}
		return len(peers) >= enoughPeers
	})
	if period.Err() != nil {
		c.attempted.Remove(s.hash) // interrupted, so not a real attempt
		return
	}
	if len(peers) == 0 {
		c.stats.noPeers.Add(1)
		return
	}
	select {
	case c.peers <- swarm{s, peers}:
	case <-ctx.Done():
	}
}

// lookup queries nodes about an infohash until visit has seen enough replies.
// It starts at the given nodes, which must have different IPs, and moves
// towards nodes closer to the infohash.
func (c *Crawler) lookup(ctx context.Context, hash wire.Hash, next []wire.Node, method string, visit func(*wire.Reply) (enough bool)) {
	asked := map[netip.Addr]bool{} // or about to be
	for _, n := range next {
		asked[n.Addr.Addr()] = true
	}
	for range maxLookupQueries {
		if len(next) == 0 || ctx.Err() != nil {
			return
		}
		node := next[0]
		next = next[1:]

		r, err := c.cfg.Client.Query(ctx, node.Addr, method, hash)
		if err != nil {
			c.queryFailed(node.Addr, err)
			continue
		}
		c.addNodes(r.Nodes)
		if visit(r) {
			return
		}
		for _, n := range r.Nodes {
			ip := n.Addr.Addr()
			if c.cfg.Allow(n.Addr) && !asked[ip] {
				asked[ip] = true
				next = append(next, n)
			}
		}
		slices.SortStableFunc(next, func(a, b wire.Node) int { return dht.Distance(hash, a.ID, b.ID) })
	}
}

// scrapeDue scrapes one batch of the torrents that need it most. It waits for
// the whole batch, so that the next one can't contain the same torrents.
func (c *Crawler) scrapeDue(_, period context.Context) {
	// Without nodes to ask, every attempt would fail and be recorded.
	if known, _ := c.table.Len(); known == 0 {
		sleep(period, time.Second)
		return
	}
	due, err := c.cfg.Index.ScrapeDue(rescrapeAfter, scrapeBatch)
	if c.indexError(err) || len(due) == 0 {
		sleep(period, time.Second)
		return
	}
	batch := make(chan wire.Hash, len(due))
	for _, hash := range due {
		batch <- hash
	}
	close(batch)
	var wg sync.WaitGroup
	for range min(c.cfg.ScrapeConcurrency, len(due)) {
		wg.Go(func() {
			for hash := range batch {
				if period.Err() != nil {
					return
				}
				c.safely("scrape", func() { c.scrape(period, hash) })
			}
		})
	}
	wg.Wait()
}

// scrape estimates how many seeders a stored torrent has. It uses the median
// of several nodes' answers, so that no single node can inflate the result.
func (c *Crawler) scrape(period context.Context, hash wire.Hash) {
	var estimates []int
	c.lookup(period, hash, c.table.Closest(hash, scrapeStart), wire.Scrape, func(r *wire.Reply) (enough bool) {
		if r.Seeders >= 0 {
			estimates = append(estimates, r.Seeders)
		}
		return len(estimates) >= enoughScrapes
	})
	if period.Err() != nil {
		return // interrupted, so not a real attempt
	}
	c.stats.scrapesTried.Add(1)
	seeders := -1
	if len(estimates) > 0 {
		seeders = median(estimates)
	}
	if !c.indexError(c.cfg.Index.SetSeeders(hash, seeders)) && seeders >= 0 {
		c.stats.scraped.Add(1)
	}
}

// median returns the middle value, or the lower of the two middle ones.
func median(values []int) int {
	slices.Sort(values)
	return values[(len(values)-1)/2]
}

// fetch gets the metadata for one infohash, trying its peers in turn.
func (c *Crawler) fetch(_, period context.Context) {
	var s swarm
	select {
	case s = <-c.peers:
	case <-period.Done():
		return
	}
	var info *metadata.Info
	for _, peer := range s.peers[:min(len(s.peers), maxPeersTried)] {
		var err error
		if info, err = c.fetchFrom(period, peer, s.hash); err == nil {
			c.stats.peersTried.Add(1)
			break
		}
		if period.Err() != nil {
			c.attempted.Remove(s.hash) // interrupted, so not a real attempt
			return
		}
		c.stats.peersTried.Add(1)
		if failure := (*metadata.Error)(nil); errors.As(err, &failure) {
			c.stats.peerFailures[failure.Reason].Add(1)
		}
		c.cfg.Log.Debug("no metadata from peer", "peer", peer, "err", err)
	}
	c.stats.metadataTried.Add(1)
	if info == nil {
		return
	}
	c.stats.metadataOK.Add(1)
	if c.cfg.Blocked(info) {
		c.blocked.Add(s.hash)
		c.stats.blocked.Add(1)
		return
	}
	// Only now, so that the blocklist has seen every file name.
	info.KeepLargest(c.cfg.MaxFiles)
	if c.indexError(c.cfg.Index.Save(s.hash, info)) {
		c.attempted.Remove(s.hash)
	}
}

// fetchFrom turns a panic into an error, so the remaining peers get a chance.
func (c *Crawler) fetchFrom(ctx context.Context, peer netip.AddrPort, hash wire.Hash) (info *metadata.Info, err error) {
	defer func() {
		if p := recover(); p != nil {
			c.stats.panics.Add(1)
			c.cfg.Log.Error("panic while fetching metadata",
				"peer", peer, "panic", p, "stack", string(debug.Stack()))
			info, err = nil, fmt.Errorf("panic: %v", p)
		}
	}()
	return c.cfg.Fetch(ctx, peer, hash)
}

func (c *Crawler) logStats(ctx context.Context) {
	last, lastHashes, lastSent := time.Now(), int64(0), int64(0)
	for sleep(ctx, c.cfg.LogInterval) {
		known, candidates := c.table.Len()
		now, hashes := time.Now(), c.stats.newHashes.Load()
		perMinute := float64(hashes-lastHashes) / now.Sub(last).Minutes()
		sent := c.cfg.Client.Sent.Load()
		perSecond := float64(sent-lastSent) / now.Sub(last).Seconds()
		last, lastHashes, lastSent = now, hashes, sent

		tried, ok := c.stats.metadataTried.Load(), c.stats.metadataOK.Load()
		success := "n/a"
		if tried > 0 {
			success = fmt.Sprintf("%.1f%%", 100*float64(ok)/float64(tried))
		}
		c.cfg.Log.Info("status",
			"state", c.state.Load(),
			"nodes", known,
			"candidates", candidates,
			"hashes_per_min", int64(perMinute),
			"hashes", hashes,
			"repeats", c.stats.repeats.Load(),
			"no_peers", c.stats.noPeers.Load(),
			"metadata_ok", ok,
			"metadata_tried", tried,
			"metadata_success", success,
			"queries_per_sec", int64(perSecond),
			"queries_answered", fmt.Sprintf("%.0f%%", c.cfg.Client.Health.Percent()),
			"queue", len(c.hashes),
			"panics", c.stats.panics.Load()+c.cfg.Client.Panics.Load(),
		)
		c.cfg.Log.Info("index",
			"torrents", c.cfg.Index.Len(),
			"blocked", c.stats.blocked.Load(),
			"scraped", c.stats.scraped.Load(),
			"scrapes_tried", c.stats.scrapesTried.Load(),
			"errors", c.stats.indexErrors.Load(),
		)
		failures := func(r metadata.Reason) int64 { return c.stats.peerFailures[r].Load() }
		c.cfg.Log.Info("peers",
			"tried", c.stats.peersTried.Load(),
			"ok", ok,
			"no_connection", failures(metadata.NoConnection),
			"closed_in_handshake", failures(metadata.ClosedInHandshake),
			"closed_later", failures(metadata.ClosedLater),
			"no_metadata", failures(metadata.NoMetadata),
			"timed_out", failures(metadata.TimedOut),
			"bad_data", failures(metadata.BadData),
		)
	}
}

// sleep waits for d and reports whether ctx is still alive.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func randomHash() (h wire.Hash) {
	rand.Read(h[:])
	return h
}
