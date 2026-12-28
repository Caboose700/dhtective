package crawler

import (
	"context"
	"sync"
)

// gate pauses the workers. Each open period has its own context, which is
// cancelled on closing, so that work in progress stops at once and its
// failures are not blamed on other nodes.
type gate struct {
	mu     sync.Mutex
	opened chan struct{} // closed while the gate is open
	period context.Context
	cancel context.CancelFunc
}

func newGate() *gate { return &gate{opened: make(chan struct{})} }

func (g *gate) open(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cancel != nil {
		return
	}
	g.period, g.cancel = context.WithCancel(ctx)
	close(g.opened)
}

func (g *gate) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cancel == nil {
		return
	}
	g.cancel()
	g.period, g.cancel = nil, nil
	g.opened = make(chan struct{})
}

// wait blocks until the gate is open and returns that period's context.
func (g *gate) wait(ctx context.Context) (context.Context, error) {
	for {
		g.mu.Lock()
		opened, period := g.opened, g.period
		g.mu.Unlock()
		if period != nil {
			return period, ctx.Err()
		}
		select {
		case <-opened:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
