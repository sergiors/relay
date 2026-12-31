//go:build integration

// End-to-end coverage (package-local remainder) with a REAL runner and a
// REAL Redis consumer: with a tiny local buffer and a held execution slot,
// reads stop at the local bound — the holder plus one SCHEDULER-RESIDENT
// delivery occupy the buffer while every other message stays
// broker-UNACQUIRED (never read, never in the PEL). The acquired entries are
// pending with no claims beyond the holder and the buffer gauge stays within
// capacity; releasing capacity then drains the backlog (the resident task
// resumes on the genuine slot wake, the backlog is read as slots free) and
// every message ACKs with exactly one execution each. This encodes the
// shared admission scheduler's retention semantics, which superseded the
// pre-scheduler expectation that a zero slot wait bounced capacity-refused
// deliveries out of sequential reserveSlots so that ALL messages entered the
// PEL while the buffer stayed full. Requires Redis at TEST_REDIS_URI. The
// exported-seam companion (delivered-while-saturated, pre-claim invariant,
// and drain after capacity frees) lives in tests/integration/runner.
package runner

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

// runnerSlotSaturationFn builds a prepared app whose single rule matches any
// event, carries a long timeout (so a held execution stays held until the test
// releases it), and runs one invocation at a time (template concurrency 1).
func runnerSlotSaturationFn(t *testing.T, name string, exec Executor) *PreparedApp {
	t.Helper()
	rule := alwaysMatchRule(time.Minute)
	rule.Retries = 0
	return buildFn(fnSpec{name: name, concurrency: 1, rules: []app.EventRule{rule}}, exec)
}

// pendingCount reports how many of the given message IDs are currently in the
// group PEL.
func (e *eventEnv) pendingCount(ids []string) int {
	count := 0
	for _, id := range ids {
		if _, ok := e.pending(id); ok {
			count++
		}
	}
	return count
}

// TestIntegrationCumulativePELExceedsLocalBuffer pins the Phase 4 distinction
// between SCHEDULER-RESIDENT deliveries and broker-UNACQUIRED messages under
// the shared admission scheduler: the local buffer bound is NOT a bound on
// durable safety, and messages it cannot dispatch are simply never read. With
// a tiny local buffer (2), more messages than that, a single held execution
// slot, and the shared scheduler retaining the capacity-refused delivery
// (there is no instant-rejection knob: r.slotWait only shapes the scheduler's
// logical deadline through slotWaitDuration, where 0 means the 30s default),
// the consumer reads only as many messages as it has free slots. Exactly the
// buffer's worth is broker-acquired: the holder claims and runs, the resident
// delivery stays strictly pre-claim (no invocation state at all), nothing is
// ACKed or DLQ'd, and the buffered gauge stays at or below capacity while the
// remaining messages stay out of the PEL entirely. Releasing the execution
// then drains everything: the resident task resumes on the genuine slot wake,
// freed buffer slots let the consumer read the backlog, and all messages
// execute exactly once and ACK.
func TestIntegrationCumulativePELExceedsLocalBuffer(t *testing.T) {
	const (
		buffer = 2
		n      = 6
	)
	if n <= buffer {
		t.Fatalf("test precondition: n=%d must exceed the local buffer=%d", n, buffer)
	}
	m := metrics.New()
	e := newEventEnvWith(t, buffer, m)

	ids := make([]string, n)
	for i := range ids {
		ids[i] = e.xadd(fmt.Sprintf(`{"i":%d}`, i))
	}

	release := make(chan struct{})
	exec := newBlockingExecutor(release)
	r := NewWithMetrics([]*PreparedApp{runnerSlotSaturationFn(t, "fn", exec)}, testutil.DiscardLogger(), m)
	r.SetMaxConcurrentInvocations(1) // MAX_CONCURRENT_INVOCATIONS = 1

	e.start(r.Handle)
	exec.waitEntered() // the sole execution slot is now held by one delivery

	// While saturated, reads stop at the local bound: exactly the buffer's
	// worth of messages is broker-acquired (the holder plus one resident),
	// the rest stay broker-unacquired, and the buffer gauge never exceeds
	// its capacity.
	e.eventually("buffer's worth of messages acquired while saturated", func() bool {
		return e.pendingCount(ids) == buffer
	})
	waitSustained(t, "acquired set bounded by the local buffer with the gauge "+
		"within capacity while saturated", 300*time.Millisecond, func() bool {
		return e.pendingCount(ids) == buffer &&
			m.Gauge(metrics.MetricBufferedEvents) <= buffer
	})

	// Durable-safety classification of BOTH classes while saturated:
	//   - broker-acquired messages are pending (never ACKed, never DLQ'd);
	//     the holder is the ONLY claimed (running:) entry, and every other
	//     acquired message has NO invocation state at all — the resident
	//     capacity refusal stays strictly pre-claim;
	//   - broker-unacquired messages were never delivered, so they carry no
	//     invocation state either.
	acquired, claimed := 0, 0
	for _, id := range ids {
		_, inPEL := e.pending(id)
		v, err := e.stateField(id, "fn/index.run")
		if !inPEL {
			if !errors.Is(err, redis.Nil) {
				t.Fatalf("unacquired event %s carries invocation state (%q, %v); "+
					"never-delivered messages must have none", id, v, err)
			}
			continue
		}
		acquired++
		if entries := e.dlqEntries(id); len(entries) != 0 {
			t.Fatalf("acquired event %s dead-lettered while saturated; want pending", id)
		}
		if err == nil && strings.HasPrefix(v, "running:") {
			claimed++
			continue
		}
		if !errors.Is(err, redis.Nil) {
			t.Fatalf("acquired event %s fn/index.run = (%q, %v); the resident "+
				"refusal must carry no invocation state (redis.Nil)", id, v, err)
		}
	}
	if acquired != buffer {
		t.Fatalf("broker-acquired messages while saturated = %d, want exactly "+
			"the local buffer %d", acquired, buffer)
	}
	if claimed != 1 {
		t.Fatalf("claimed (running) invocations while saturated = %d, want the "+
			"sole holder", claimed)
	}
	if got := exec.callCount(); got != 1 {
		t.Fatalf("executor calls while saturated = %d, want 1 (the holder)", got)
	}
	// The resident delivery is exactly one scheduler-pending task — the
	// Phase 4 "scheduler-resident" class of a pre-claim refusal. With the
	// sole worker executing the holder, the resident task is retained by
	// worker scarcity (attemptTask's admitNoWorker) before any slot check,
	// so concurrency_waits legitimately stays 0 here: what must hold is the
	// residency itself plus the durable invariants asserted above (no
	// invocation state, no execution, no ACK, no DLQ).
	r.sched.mu.Lock()
	resident := 0
	for task := range r.sched.pending {
		if task.phase == taskPending {
			resident++
		}
	}
	r.sched.mu.Unlock()
	if resident != 1 {
		t.Fatalf("scheduler-resident tasks while saturated = %d, want 1", resident)
	}

	// Release capacity: the holder completes and ACKs, the resident task
	// resumes on the genuine slot wake, and each freed buffer slot lets the
	// consumer read the broker-unacquired backlog — all messages eventually
	// ACK with exactly one execution each and no DLQ entry.
	close(release)
	e.eventually("all messages drained and ACKed after capacity frees", func() bool {
		return e.pendingCount(ids) == 0
	})
	if got := exec.callCount(); got != n {
		t.Fatalf("total executor calls = %d, want %d (each event executed exactly once)", got, n)
	}
	for _, id := range ids {
		if entries := e.dlqEntries(id); len(entries) != 0 {
			t.Fatalf("event %s was dead-lettered; want completed", id)
		}
	}
}

// waitSustained asserts pred holds continuously for dur, then returns; it fails
// after a generous 10s budget. It is the deterministic replacement for a fixed
// "grace period" sleep when a state must persist for a minimum window (mirrors
// the stream package's test helper). Callers must invoke it from the test
// goroutine.
func waitSustained(t *testing.T, what string, dur time.Duration, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	holdStart := time.Time{}
	for time.Now().Before(deadline) {
		if pred() {
			if holdStart.IsZero() {
				holdStart = time.Now()
			} else if time.Since(holdStart) >= dur {
				return
			}
		} else {
			holdStart = time.Time{}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to hold for %v", what, dur)
}
