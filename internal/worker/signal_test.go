package worker

import (
	"sync"
	"sync/atomic"
	"testing"
)

// broadcast lets any number of waiters block until shared state changes. It is the package's
// only close-and-replace wait primitive (research R-14): every test wait that is not a direct
// channel receive goes through it.
type broadcast struct {
	mu sync.Mutex
	ch chan struct{}
}

// newBroadcast returns a broadcast with no waiters.
func newBroadcast() *broadcast {
	return &broadcast{ch: make(chan struct{})}
}

// notify wakes every current waiter. Call it after changing the watched state.
func (b *broadcast) notify() {
	b.mu.Lock()
	close(b.ch)
	b.ch = make(chan struct{})
	b.mu.Unlock()
}

// waitUntil blocks until cond() is true. It takes the current channel before evaluating cond, so a
// change made after cond returned false always closes a channel it is waiting on. b.mu is released
// before cond runs and is never held while blocking.
func (b *broadcast) waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	for {
		b.mu.Lock()
		ch := b.ch
		b.mu.Unlock()
		if cond() {
			return
		}
		<-ch
	}
}

// signalCounter is a monotonic counter whose changes can be waited on.
type signalCounter struct {
	n       atomic.Int64
	changed *broadcast
}

// newSignalCounter returns a counter at zero.
func newSignalCounter() *signalCounter {
	return &signalCounter{changed: newBroadcast()}
}

// Add adds delta to the counter and wakes every waiter.
func (c *signalCounter) Add(delta int64) {
	c.n.Add(delta)
	c.changed.notify()
}

// Load returns the current count.
func (c *signalCounter) Load() int64 { return c.n.Load() }

// waitAtLeast blocks until the count is at least n.
func (c *signalCounter) waitAtLeast(t *testing.T, n int64) {
	t.Helper()
	c.changed.waitUntil(t, func() bool { return c.Load() >= n })
}
