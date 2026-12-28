package dht

import (
	"sync"
	"time"
)

// Recent is a set that forgets. Entries stay for between one and two periods,
// or less if more than limit are added in a period, so memory use is bounded.
type Recent[K comparable] struct {
	limit  int
	period time.Duration

	mu      sync.Mutex
	current map[K]struct{}
	old     map[K]struct{}
	started time.Time
}

// NewRecent returns an empty set holding at most twice limit entries.
func NewRecent[K comparable](limit int, period time.Duration) *Recent[K] {
	return &Recent[K]{limit: limit, period: period, current: map[K]struct{}{}, started: time.Now()}
}

// Add adds k and reports whether it was new.
func (r *Recent[K]) Add(k K) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rotate()
	if r.has(k) {
		return false
	}
	r.current[k] = struct{}{}
	return true
}

// Has reports whether k is in the set.
func (r *Recent[K]) Has(k K) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rotate()
	return r.has(k)
}

// Remove removes k.
func (r *Recent[K]) Remove(k K) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.current, k)
	delete(r.old, k)
}

// Clear removes everything.
func (r *Recent[K]) Clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.current, r.old, r.started = map[K]struct{}{}, nil, time.Now()
}

func (r *Recent[K]) has(k K) bool {
	if _, ok := r.current[k]; ok {
		return true
	}
	_, ok := r.old[k]
	return ok
}

func (r *Recent[K]) rotate() {
	age := time.Since(r.started)
	if age < r.period && len(r.current) < r.limit {
		return
	}
	r.old = r.current
	if age >= 2*r.period {
		r.old = nil
	}
	r.current, r.started = map[K]struct{}{}, time.Now()
}
