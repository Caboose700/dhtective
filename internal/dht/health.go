package dht

import "sync"

const (
	healthWindow = 200 // recent queries considered
	healthMin    = 10  // fewer successes than this (5%) means we are offline
)

// Health tracks how many recent queries succeeded.
type Health struct {
	mu     sync.Mutex
	window [healthWindow]bool
	pos    int
	filled int
	ok     int
}

// Record adds the outcome of one query.
func (h *Health) Record(ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.filled < healthWindow {
		h.filled++
	} else if h.window[h.pos] {
		h.ok--
	}
	h.window[h.pos] = ok
	if ok {
		h.ok++
	}
	h.pos = (h.pos + 1) % healthWindow
}

// Bad reports whether nearly all recent queries failed.
func (h *Health) Bad() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.filled == healthWindow && h.ok < healthMin
}

// Percent returns the share of recent queries that succeeded.
func (h *Health) Percent() float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.filled == 0 {
		return 0
	}
	return 100 * float64(h.ok) / float64(h.filled)
}

// Reset forgets all outcomes.
func (h *Health) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pos, h.filled, h.ok = 0, 0, 0
}
