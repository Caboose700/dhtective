package dht

import (
	"container/heap"
	"net/netip"
	"slices"
	"sync"
	"time"

	"dhtective/internal/wire"
)

const (
	defaultMaxNodes = 200_000
	maxCandidates   = 50_000
	maxStrikes      = 3
	retryDelay      = 2 * time.Minute
	evictionTries   = 32
)

// Table remembers DHT nodes: known ones, which have answered us, and
// candidates, which we have only heard of. There is at most one node per IP
// address, so a single host can't flood it.
type Table struct {
	maxNodes int

	mu         sync.Mutex
	known      map[netip.Addr]*node
	due        dueHeap // the known nodes, soonest due first
	candidates []netip.AddrPort
	waiting    map[netip.Addr]struct{} // the IPs in candidates
	silent     *Recent[netip.Addr]     // candidates that didn't answer
}

type node struct {
	addr    netip.AddrPort
	id      wire.Hash
	due     time.Time // when it may be visited again
	bep51   bool
	strikes int
	index   int // position in the heap
}

// Visit is a node whose turn it is to be queried.
type Visit struct {
	Addr  netip.AddrPort
	Known bool
	BEP51 bool // for known nodes: whether it supports sample_infohashes
}

// NewTable returns an empty table.
func NewTable() *Table {
	return &Table{
		maxNodes: defaultMaxNodes,
		known:    map[netip.Addr]*node{},
		waiting:  map[netip.Addr]struct{}{},
		silent:   NewRecent[netip.Addr](200_000, 30*time.Minute),
	}
}

// AddCandidate notes a node that another node told us about. The caller must
// have checked that the address may be contacted.
func (t *Table) AddCandidate(addr netip.AddrPort) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ip := addr.Addr()
	if _, ok := t.known[ip]; ok || len(t.candidates) >= maxCandidates {
		return
	}
	if _, ok := t.waiting[ip]; ok || t.silent.Has(ip) {
		return
	}
	t.waiting[ip] = struct{}{}
	t.candidates = append(t.candidates, addr)
}

// Next returns the next node to visit: a known node that is due, or else the
// oldest candidate.
func (t *Table) Next(now time.Time) (Visit, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.due) > 0 && !t.due[0].due.After(now) {
		n := t.due[0]
		// Keep others away while the visit is in progress.
		t.setDue(n, now.Add(retryDelay))
		return Visit{Addr: n.addr, Known: true, BEP51: n.bep51}, true
	}
	if len(t.candidates) > 0 {
		addr := t.candidates[0]
		t.candidates = t.candidates[1:]
		delete(t.waiting, addr.Addr())
		return Visit{Addr: addr}, true
	}
	return Visit{}, false
}

// Answered records a successful visit. The node won't be visited again
// before due.
func (t *Table) Answered(addr netip.AddrPort, id wire.Hash, bep51 bool, due time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if n, ok := t.known[addr.Addr()]; ok {
		n.addr, n.id, n.bep51, n.strikes = addr, id, bep51, 0
		t.setDue(n, due)
		return
	}
	if len(t.known) >= t.maxNodes && !t.makeRoom() {
		return
	}
	n := &node{addr: addr, id: id, bep51: bep51, due: due}
	t.known[addr.Addr()] = n
	heap.Push(&t.due, n)
}

// makeRoom drops a node without BEP 51 support, if it finds one quickly.
// Nodes with support are kept: forgetting when they may next be sampled
// could make us ignore the interval they asked for.
func (t *Table) makeRoom() bool {
	tries := 0
	for _, n := range t.known { // starts at a random position
		if !n.bep51 {
			t.remove(n)
			return true
		}
		if tries++; tries >= evictionTries {
			break
		}
	}
	return false
}

// Silent records that a node didn't answer. Known nodes are dropped after
// several failures in a row.
func (t *Table) Silent(addr netip.AddrPort) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n, ok := t.known[addr.Addr()]
	if !ok {
		t.silent.Add(addr.Addr())
		return
	}
	if n.addr != addr {
		return
	}
	n.strikes++
	if n.strikes >= maxStrikes {
		t.remove(n)
		t.silent.Add(addr.Addr())
		return
	}
	// Never bring a visit forward: the node may have asked us to wait.
	if retry := time.Now().Add(retryDelay); retry.After(n.due) {
		t.setDue(n, retry)
	}
}

// Forgive clears all failures. It is called when the fault was ours.
func (t *Table) Forgive() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, n := range t.known {
		n.strikes = 0
	}
	t.silent.Clear()
}

// Random returns up to n known nodes.
func (t *Table) Random(n int) []netip.AddrPort {
	t.mu.Lock()
	defer t.mu.Unlock()
	addrs := make([]netip.AddrPort, 0, n)
	for _, node := range t.known { // starts at a random position
		if len(addrs) == n {
			break
		}
		addrs = append(addrs, node.addr)
	}
	return addrs
}

// Closest returns up to n known nodes, those closest to target first.
func (t *Table) Closest(target wire.Hash, n int) []wire.Node {
	t.mu.Lock()
	defer t.mu.Unlock()
	best := make([]wire.Node, 0, n+1)
	for _, node := range t.known {
		if len(best) == n && Distance(target, node.id, best[n-1].ID) >= 0 {
			continue
		}
		i, _ := slices.BinarySearchFunc(best, node.id, func(b wire.Node, id wire.Hash) int {
			return Distance(target, b.ID, id)
		})
		best = slices.Insert(best, i, wire.Node{ID: node.id, Addr: node.addr})
		best = best[:min(len(best), n)]
	}
	return best
}

// Len returns the number of known nodes and candidates.
func (t *Table) Len() (known, candidates int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.known), len(t.candidates)
}

func (t *Table) setDue(n *node, due time.Time) {
	n.due = due
	heap.Fix(&t.due, n.index)
}

func (t *Table) remove(n *node) {
	heap.Remove(&t.due, n.index)
	delete(t.known, n.addr.Addr())
}

type dueHeap []*node

func (h dueHeap) Len() int           { return len(h) }
func (h dueHeap) Less(i, j int) bool { return h[i].due.Before(h[j].due) }
func (h dueHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *dueHeap) Push(x any) {
	n := x.(*node)
	n.index = len(*h)
	*h = append(*h, n)
}

func (h *dueHeap) Pop() any {
	old := *h
	n := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return n
}

// Distance compares how close a and b are to target; it is negative if a is
// closer.
func Distance(target, a, b wire.Hash) int {
	for i := range target {
		if x, y := a[i]^target[i], b[i]^target[i]; x != y {
			return int(x) - int(y)
		}
	}
	return 0
}
