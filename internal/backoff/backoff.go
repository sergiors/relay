// Package backoff provides a concurrency-safe, bounded exponential retry
// delay sequence with jitter. It is broker-neutral: callers own the retry
// policy (when to retry and which condition warrants it) and use this only to
// pace the wait.
package backoff

import (
	"math/rand/v2"
	"sync"
	"time"
)

// defaultTable is the fixed, bounded retry progression. After the last entry
// the delay stays capped at the final value forever.
var defaultTable = []time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	15 * time.Second,
	30 * time.Second,
}

// defaultJitter scales a base delay by a factor in [0.8, 1.2). Jitter exists so
// that replicas observing the same outage do not retry in lockstep: without it,
// synchronized retries would re-hit the dependency simultaneously the moment it
// returns.
func defaultJitter(base float64) float64 {
	return base * (0.8 + 0.4*rand.Float64())
}

// Backoff implements bounded exponential backoff with jitter. It is safe for
// concurrent use. Waits are context-aware at the call site (not here) so a
// pending retry can be interrupted promptly on shutdown.
type Backoff struct {
	mu     sync.Mutex
	step   int
	table  []time.Duration
	jitter func(float64) float64 // injectable for tests; default rand-based
}

// New returns a Backoff stepping through table. An empty table selects the
// built-in bounded progression; a nil jitter selects the default rand-based
// jitter. The table slice is retained, not copied.
func New(table []time.Duration, jitter func(float64) float64) *Backoff {
	if len(table) == 0 {
		table = defaultTable
	}
	if jitter == nil {
		jitter = defaultJitter
	}
	return &Backoff{table: table, jitter: jitter}
}

// Next returns the current table value (jittered) and advances the step,
// capped at the final table entry.
func (b *Backoff) Next() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	base := b.table[b.step]
	if b.step < len(b.table)-1 {
		b.step++
	}
	return time.Duration(b.jitter(float64(base)))
}

// Peek returns the current table value without advancing the step. It is for
// callers paced by their own ticker that must not consume the backoff
// progression.
func (b *Backoff) Peek() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.table[b.step]
}

// Reset returns the sequence to its first entry.
func (b *Backoff) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.step = 0
}
