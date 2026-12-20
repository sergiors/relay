package backoff

import (
	"sync"
	"testing"
	"time"
)

func identity(f float64) float64 { return f }

// TestBackoffNextStartsAtFirstTableEntry pins the initial state: a fresh
// sequence yields the first table entry before any advancement.
func TestBackoffNextStartsAtFirstTableEntry(t *testing.T) {
	// given a fresh sequence over a two-entry table with no jitter
	b := New([]time.Duration{time.Second, 2 * time.Second}, identity)

	// when the first delay is requested
	got := b.Next()

	// then it is the first table entry
	if got != time.Second {
		t.Fatalf("initial next = %s, want 1s", got)
	}
}

// TestBackoffNextAdvancesThroughFullProgression pins that next walks the
// default bounded progression exactly (deterministic: no jitter) and then
// repeats the final entry, covering full progression and saturation.
func TestBackoffNextAdvancesThroughFullProgression(t *testing.T) {
	// given the default table with identity jitter so values are exact
	b := New(nil, identity)

	// when eight consecutive delays are requested
	want := []time.Duration{1, 2, 4, 8, 15, 30, 30, 30}
	for i, w := range want {
		// then each delay matches the table, saturating at the final entry
		if got := b.Next(); got != w*time.Second {
			t.Fatalf("step %d: got %s, want %s", i, got, w*time.Second)
		}
	}
}

// TestBackoffNextSaturationIsStable pins that once the final entry is
// reached, repeated requests stay capped there instead of growing or
// wrapping.
func TestBackoffNextSaturationIsStable(t *testing.T) {
	// given a sequence advanced past its final entry
	b := New([]time.Duration{time.Second, 2 * time.Second}, identity)
	b.Next()
	b.Next()

	// when more delays are requested
	for i := 0; i < 5; i++ {
		// then each one repeats the final entry
		if got := b.Next(); got != 2*time.Second {
			t.Fatalf("saturated next %d = %s, want 2s", i, got)
		}
	}
}

// TestBackoffResetReturnsToFirstEntry pins reset: after any advancement the
// sequence starts over from the first table entry.
func TestBackoffResetReturnsToFirstEntry(t *testing.T) {
	// given a sequence advanced twice
	b := New(nil, identity)
	b.Next()
	b.Next()
	b.Reset()

	// when the next delay is requested
	got := b.Next()

	// then the sequence has returned to the first entry
	if got != time.Second {
		t.Fatalf("after reset, got %s, want 1s", got)
	}
}

// TestBackoffNextAppliesInjectedJitterExactly pins that next applies the
// injected jitter function to the base delay exactly (here the max 1.2x and
// min 0.8x factors), so the bounds test below can trust the scaling
// arithmetic.
func TestBackoffNextAppliesInjectedJitterExactly(t *testing.T) {
	// given a jitter function at the maximum supported factor
	b := New(nil, func(f float64) float64 { return f * 1.2 })

	// when the first delay is requested
	got := b.Next()

	// then it is the base scaled by exactly 1.2
	if got != 1200*time.Millisecond {
		t.Fatalf("max jitter: got %s, want 1.2s", got)
	}

	// given a jitter function at the minimum supported factor
	b = New(nil, func(f float64) float64 { return f * 0.8 })

	// when the first delay is requested
	got = b.Next()

	// then it is the base scaled by exactly 0.8
	if got != 800*time.Millisecond {
		t.Fatalf("min jitter: got %s, want 800ms", got)
	}
}

// TestBackoffNextAppliesJitterAboveMaxBase pins that the jittered result is
// not re-capped to the table entry: with the maximum table base and the 1.2x
// factor, next returns 36s rather than a post-jitter 30s ceiling.
func TestBackoffNextAppliesJitterAboveMaxBase(t *testing.T) {
	// given a single-entry table at the default maximum base of 30s with a
	// deterministic 1.2x jitter factor
	b := New([]time.Duration{30 * time.Second},
		func(f float64) float64 { return f * 1.2 })

	// when the delay is requested
	got := b.Next()

	// then it is the base scaled by 1.2 with no post-jitter cap
	if got != 36*time.Second {
		t.Fatalf("jittered max base = %s, want 36s (no post-jitter cap)", got)
	}
}

// TestBackoffDefaultJitterStaysWithinBounds pins that the default rand-based
// jitter never produces a value outside [0.8, 1.2) of the base across many
// draws. A single-entry table keeps the base constant so the jitter factor is
// what varies; nil jitter selects the default.
func TestBackoffDefaultJitterStaysWithinBounds(t *testing.T) {
	// given a sequence using the default rand-based jitter
	b := New([]time.Duration{time.Second}, nil)

	// when many delays are requested
	for i := 0; i < 1000; i++ {
		got := b.Next()

		// then each delay stays within [0.8, 1.2) of the base
		if got < 800*time.Millisecond || got >= 1200*time.Millisecond {
			t.Fatalf("jitter out of bounds: %s", got)
		}
	}
}

// TestBackoffPeekDoesNotAdvanceProgression pins peek: it returns the current
// table value without advancing the step, so a ticker-paced caller never
// consumes the progression another caller is waiting on.
func TestBackoffPeekDoesNotAdvanceProgression(t *testing.T) {
	// given a two-entry sequence with no jitter
	b := New([]time.Duration{time.Second, 2 * time.Second}, identity)

	// when peek is called before any advancement
	// then it reports the first entry
	if got := b.Peek(); got != time.Second {
		t.Fatalf("initial peek = %s, want 1s", got)
	}

	// when peek is called again
	// then it still reports the first entry (peek must not advance)
	if got := b.Peek(); got != time.Second {
		t.Fatalf("repeated peek = %s, want 1s (must not advance)", got)
	}

	// when next is called after the peeks
	// then peek never advanced it, so next starts at the first entry
	if got := b.Next(); got != time.Second {
		t.Fatalf("next after peek = %s, want 1s", got)
	}

	// when peek is called after next
	// then it reports the now-current second entry
	if got := b.Peek(); got != 2*time.Second {
		t.Fatalf("peek after next = %s, want 2s", got)
	}
}

// TestBackoffPeekDoesNotConsumeJitter pins that peek reports the raw table
// value: it neither advances the step nor invokes the jitter function that
// only Next applies.
func TestBackoffPeekDoesNotConsumeJitter(t *testing.T) {
	// given a sequence whose jitter scales delays by 1.2 and counts its
	// invocations deterministically
	jitterCalls := 0
	b := New([]time.Duration{time.Second, 2 * time.Second}, func(f float64) float64 {
		jitterCalls++
		return f * 1.2
	})

	// when peek is called
	// then it returns the unjittered base value and never calls jitter
	if got := b.Peek(); got != time.Second {
		t.Fatalf("peek with jitter = %s, want raw 1s", got)
	}
	if jitterCalls != 0 {
		t.Fatalf("peek invoked jitter %d times, want 0", jitterCalls)
	}

	// when next is called
	// then it applies jitter exactly once to the same entry
	if got := b.Next(); got != 1200*time.Millisecond {
		t.Fatalf("next with jitter = %s, want 1.2s", got)
	}
	if jitterCalls != 1 {
		t.Fatalf("next invoked jitter %d times, want exactly 1", jitterCalls)
	}

	// when peek is called after next
	// then it again reports the raw value without consuming more jitter
	if got := b.Peek(); got != 2*time.Second {
		t.Fatalf("peek after jittered next = %s, want raw 2s", got)
	}
	if jitterCalls != 1 {
		t.Fatalf("peek after next invoked jitter %d times, want unchanged 1", jitterCalls)
	}
}

// TestBackoffEmptyTableUsesDefaultProgression pins the existing input
// behavior: a nil or empty table selects the built-in bounded progression
// rather than failing.
func TestBackoffEmptyTableUsesDefaultProgression(t *testing.T) {
	cases := []struct {
		name  string
		table []time.Duration
	}{
		{name: "nil table", table: nil},
		{name: "empty table", table: []time.Duration{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// given a constructor call with an empty or nil table
			b := New(tc.table, identity)

			// when delays are requested through the full default range
			want := []time.Duration{1, 2, 4, 8, 15, 30, 30}
			for i, w := range want {
				// then the default bounded progression applies
				if got := b.Next(); got != w*time.Second {
					t.Fatalf("step %d: got %s, want %s", i, got, w*time.Second)
				}
			}
		})
	}
}

// TestBackoffConcurrentNextIsSafe pins that concurrent Next calls are free
// of data races and only ever observe valid table entries, and that the
// shared sequence still saturates at the final entry.
func TestBackoffConcurrentNextIsSafe(t *testing.T) {
	// given a sequence shared across goroutines
	table := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	b := New(table, identity)
	const goroutines = 8
	const perGoroutine = 250

	results := make(chan time.Duration, goroutines*perGoroutine)
	var wg sync.WaitGroup

	// when every goroutine requests delays concurrently
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				results <- b.Next()
			}
		}()
	}
	wg.Wait()
	close(results)

	// then every observed delay is a valid table entry
	valid := map[time.Duration]bool{
		time.Second: true, 2 * time.Second: true, 4 * time.Second: true,
	}
	for got := range results {
		if !valid[got] {
			t.Fatalf("concurrent next produced %s, not a table entry", got)
		}
	}

	// and the shared sequence has saturated at the final entry
	if got := b.Peek(); got != 4*time.Second {
		t.Fatalf("after concurrent next, peek = %s, want 4s", got)
	}
}

// TestBackoffConcurrentResetAndNextIsSafe pins that interleaving Reset with
// Next across goroutines stays race-free and every returned delay remains a
// valid table entry, never an out-of-range or negative value.
func TestBackoffConcurrentResetAndNextIsSafe(t *testing.T) {
	// given a sequence shared by resetting and advancing goroutines
	table := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	b := New(table, identity)
	const iterations = 500
	const goroutines = 4

	results := make(chan time.Duration, goroutines*iterations)
	var wg sync.WaitGroup

	// when resets and advances run concurrently
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				b.Reset()
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				results <- b.Next()
			}
		}()
	}
	wg.Wait()
	close(results)

	// then every observed delay is a valid table entry
	valid := map[time.Duration]bool{
		time.Second: true, 2 * time.Second: true, 4 * time.Second: true,
	}
	for got := range results {
		if !valid[got] {
			t.Fatalf("concurrent reset+next produced %s, not a table entry", got)
		}
	}

	// and the sequence remains usable after the interleaving
	if got := b.Next(); !valid[got] {
		t.Fatalf("next after interleaving = %s, not a table entry", got)
	}
}
