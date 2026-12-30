// Package state holds the pure, deterministic lifecycle core for ianus-go.
// It must remain free of OS, network, and database I/O so it can be formally
// verified and deterministically replayed.
package state

import (
	"sync"
	"time"
)

// Clock supplies timestamps to the deterministic state core.
type Clock interface {
	Now() time.Time
}

// FakeClock is a thread-safe controllable clock for tests and replay.
type FakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

// NewFakeClock creates a FakeClock initialized to start (UTC).
func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start.UTC()}
}

// Now returns the current clock time.
func (c *FakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

// Advance moves the clock forward by d. Negative durations are ignored so
// simulated time remains monotonic.
func (c *FakeClock) Advance(d time.Duration) {
	if d < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}
