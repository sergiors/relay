//go:build integration

// These three end-to-end cases pin the package-private invocation-marker
// grammar together with the public message disposition: they SEED the private
// marker states (an elapsed next_attempt_at retry backoff, a running claim
// left behind by a crashed process) and assert the persisted marker values
// themselves. No exported API can construct those states — a crash is a
// process death, and the real retry backoff is 1m+ — and the marker reads are
// the synchronization points the seeds depend on, so the architecture audit
// keeps this coverage same-package, beside the private store grammar. The
// sibling lifecycle cases whose assertions remain behavioral (PEL/ACK
// disposition, durable DLQ rows, execution counts) live externally in
// tests/integration/runner.
package runner

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/testutil"
)

// pastNextAttempt encodes an already-elapsed next_attempt_at marker carrying the
// given persisted attempt count and a valid claim token, so a protected
// invocation becomes eligible on the next delivery without waiting out the real
// (1m+) retry backoff.
func pastNextAttempt(attempt int) string {
	return "next_attempt_at:" + strconv.FormatInt(time.Now().Add(-time.Hour).UnixMilli(), 10) +
		":" + strconv.Itoa(attempt) + ":" + strings.Repeat("a", 32)
}

// TestIntegrationEventSuccessAndExhaustionRoutesToDLQ is the primary end-to-end
// aggregate test for the requested scenario: one message matches handler A
// (succeeds) and handler B (fails its configured retries and exhausts). It pins
// the whole contract:
//
//   - A succeeds on delivery 1 and is marked complete; it is NOT re-run on any
//     later delivery (its execution count stays 1).
//   - B runs attempt 1 (retryable failure, backoff recorded) and, after the
//     backoff is expired, attempt 2 (retries:1 → exhausted). Its execution count
//     is 2 — the real handler execution count, not the Redis delivery count.
//   - While B is unresolved the message stays pending and is NOT ACKed.
//   - Once A is complete and B is exhausted (every matched invocation terminal),
//     the whole message is routed to the DLQ and the original is ACKed; the
//     DLQ's handler_attempts is B's exhaustion attempt (2) and deliveries is the
//     diagnostic Redis/PEL count (>= 2, including protected reclaims).
//   - The invocation-state key is cleared after the DLQ + ACK.
func TestIntegrationEventSuccessAndExhaustionRoutesToDLQ(t *testing.T) {
	aExec := &countingExecutor{}           // handler A: always succeeds
	bExec := &countingExecutor{fail: true} // handler B: always fails
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, aExec),
		fnWithRetries(t, "beta", 1, bExec),
	}, testutil.DiscardLogger(), nil)
	e := newEventEnv(t)
	id := e.xadd(`{"a":1}`)
	e.start(r.Handle)

	// Delivery 1: A succeeds; B fails attempt 1 (retryable) and records a
	// next_attempt_at marker. The message must stay pending (B unresolved).
	e.eventually("A marked complete and B backoff recorded", func() bool {
		av, aerr := e.stateField(id, "alpha/index.run")
		bv, berr := e.stateField(id, "beta/index.run")
		return aerr == nil && av == "ok" &&
			berr == nil && len(bv) > len("next_attempt_at:") && bv[:len("next_attempt_at:")] == "next_attempt_at:"
	})
	if _, ok := e.pending(id); !ok {
		t.Fatalf("message must stay pending while B is unresolved")
	}
	if entries := e.dlqEntries(id); len(entries) != 0 {
		t.Fatalf("message must not be DLQ'd while B is unresolved, got %d rows", len(entries))
	}
	if got := aExec.count(); got != 1 {
		t.Fatalf("A executions after delivery 1 = %d, want 1", got)
	}
	if got := bExec.count(); got != 1 {
		t.Fatalf("B executions after delivery 1 = %d, want 1", got)
	}

	// Expire B's retry backoff deterministically (the real backoff is 1m+),
	// carrying its persisted attempt count (1) forward so the next execution is
	// attempt 2, which exhausts (retries:1 → maxAttempts 2).
	if err := e.client.HSet(context.Background(), e.invocationKey(id),
		"beta/index.run", pastNextAttempt(1),
		"__generation:beta/index.run", "0").Err(); err != nil {
		t.Fatalf("expire retry marker: %v", err)
	}

	// Delivery 2 (reclaim): A is skipped (already complete), B executes attempt 2
	// and exhausts. Every matched invocation is terminal → the message routes to
	// the DLQ and is ACKed.
	e.eventually("message routed to DLQ", func() bool {
		_, ok := e.dlqEntry(id)
		return ok
	})
	e.eventually("message acked (gone from PEL)", func() bool {
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("invocation-state key terminal-retained after DLQ", func() bool {
		return e.isRetained(id)
	})

	// The successful handler was never re-run; each handler executed exactly its
	// real attempt count.
	if got := aExec.count(); got != 1 {
		t.Fatalf("A executions = %d, want 1 (successful handler must not be re-run)", got)
	}
	if got := bExec.count(); got != 2 {
		t.Fatalf("B executions = %d, want 2 (attempt 1 fails, attempt 2 exhausts)", got)
	}

	m, ok := e.dlqEntry(id)
	if !ok {
		t.Fatalf("expected a DLQ entry for %s", id)
	}
	if m.Source != e.stream {
		t.Errorf("Source = %q, want %q", m.Source, e.stream)
	}
	// The DLQ entry names the exact exhausted invocation (B), not the message or
	// a sibling that succeeded.
	if m.App != "beta" || m.Handler != "index.run" {
		t.Errorf("function/handler = %q/%q, want beta/index.run", m.App, m.Handler)
	}
	// handler_attempts is the execution attempt that exhausted (2), attributed
	// from the invocation retry state.
	if m.HandlerAttempts != 2 {
		t.Errorf("HandlerAttempts = %d, want 2 (B's exhausting execution attempt)", m.HandlerAttempts)
	}
	// Exactly one entry: A succeeded and must never be dead-lettered.
	if entries := e.dlqEntries(id); len(entries) != 1 {
		t.Errorf("DLQ entries = %d, want 1 (only the exhausted B)", len(entries))
	}
	// deliveries is the diagnostic Redis/PEL count and is >= handler_attempts
	// (protected reclaims count as deliveries without advancing the handler
	// attempt).
	if m.Deliveries < 2 {
		t.Errorf("Deliveries = %d, want >= 2", m.Deliveries)
	}
	if m.Reason == "" {
		t.Errorf("reason missing")
	}
	// Every matched invocation is terminal, so the confirmed ACK settles the
	// delivery's rows. The settlement write follows the ACK on the wire, so it
	// is observed by polling (an observed ACK does not yet prove the
	// PostgreSQL update committed).
	e.eventually("the DLQ entry settled after the confirmed ACK", func() bool {
		entry, ok := e.dlqEntry(id)
		return ok && entry.SettledAt != ""
	})
}

// TestIntegrationCrashAfterClaimSpendsAttemptWithoutHandlerExecution pins the
// F-002 claim-before-execute window end to end against real Redis. A running
// marker for attempt 1 with an already-elapsed deadline is exactly the value a
// confirmed TryStart leaves if the process dies before the handler runs (the
// TryStart transition itself is pinned by the Redis adapter's
// TestIntegrationAtomicCrashReclaimAfterDeadline). Once the reclaim observes the
// elapsed deadline it claims attempt 2, runs the handler exactly once, and — with
// retries:0 — exhausts. The whole message is terminal, so it routes to the DLQ and
// is ACKed, and the DLQ's handler_attempts is 2 even though the handler executed
// once: the unexecuted claim was spent. Note the DLQ is driven by the reclaim's
// real failing EXECUTION, not by the crash: a crash alone claims an attempt but
// never exhausts (TryStart has no retry budget).
func TestIntegrationCrashAfterClaimSpendsAttemptWithoutHandlerExecution(t *testing.T) {
	exec := &countingExecutor{fail: true}
	r := NewWithMetrics([]*PreparedApp{fnWithRetries(t, "beta", 0, exec)}, testutil.DiscardLogger(), nil)
	e := newEventEnv(t)
	id := e.xadd(`{"a":1}`)

	// Seed the post-claim crash state BEFORE the consumer starts: attempt 1 is
	// persisted as running with an already-elapsed deadline, and no transition ever
	// followed.
	if err := e.client.HSet(context.Background(), e.invocationKey(id),
		"beta/index.run", runningValue(time.Now().Add(-time.Hour), 1),
		"__generation:beta/index.run", "0").Err(); err != nil {
		t.Fatalf("seed crash state: %v", err)
	}

	e.start(r.Handle)

	// The reclaim claims attempt 2, which fails and exhausts: the message routes to
	// the DLQ and is ACKed.
	e.eventually("message routed to DLQ after the post-crash attempt", func() bool {
		_, ok := e.dlqEntry(id)
		return ok
	})
	e.eventually("message acked (gone from PEL)", func() bool {
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("invocation-state key terminal-retained after DLQ", func() bool {
		return e.isRetained(id)
	})

	// The handler ran exactly once (attempt 2); the crashed claim of attempt 1 was
	// spent without executing.
	if got := exec.count(); got != 1 {
		t.Fatalf("handler executions = %d, want 1 (attempt 1 was claimed but never ran)", got)
	}
	m, ok := e.dlqEntry(id)
	if !ok {
		t.Fatalf("expected a DLQ entry for %s", id)
	}
	if m.HandlerAttempts != 2 {
		t.Errorf("HandlerAttempts = %d, want 2 (the claim before the crash consumed attempt 1)", m.HandlerAttempts)
	}
	if m.App != "beta" || m.Handler != "index.run" {
		t.Errorf("DLQ app/handler = %q/%q, want beta/index.run", m.App, m.Handler)
	}
}

// TestIntegrationProtectedClaimStaysPendingWithoutAckOrDLQ pins the other half of
// the window against real Redis: while the persisted running marker's deadline has
// not elapsed (the crashed attempt could still be executing elsewhere, or is being
// waited out), every reclaim leaves the message PENDING — never ACKed, never
// DLQ'd, and the handler is never called. Nothing is charged until the claim's
// deadline actually elapses.
func TestIntegrationProtectedClaimStaysPendingWithoutAckOrDLQ(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{fnWithRetries(t, "beta", 0, exec)}, testutil.DiscardLogger(), nil)
	e := newEventEnv(t)
	id := e.xadd(`{"a":1}`)

	// A future deadline (the crashed attempt's protected window): reclaims must not
	// run the handler.
	if err := e.client.HSet(context.Background(), e.invocationKey(id),
		"beta/index.run", runningValue(time.Now().Add(time.Hour), 1),
		"__generation:beta/index.run", "0").Err(); err != nil {
		t.Fatalf("seed protected state: %v", err)
	}

	// Count deliveries so the test observes the protected path REPEATEDLY (the
	// first delivery plus at least one reclaim) without any wall-clock sleep: each
	// reclaim re-delivers the still-pending message and must again skip it. An ACK
	// or DLQ on the first delivery would stop re-delivery, so waiting for at least
	// two deliveries is itself the deterministic proof that the message stayed
	// pending across a reclaim.
	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		deliveries.Add(1)
		return r.Handle(ctx, msgID, event)
	})

	e.eventually("protected invocation delivered, then reclaimed at least once", func() bool {
		return deliveries.Load() >= 2
	})

	// Invariants hold at every protected delivery: still pending, never DLQ'd, the
	// handler never ran, and the running marker is untouched.
	if _, ok := e.pending(id); !ok {
		t.Fatalf("message left the PEL while its invocation was protected")
	}
	if _, ok := e.dlqEntry(id); ok {
		t.Fatalf("a protected invocation must never be DLQ'd")
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (protected claim must not execute)", exec.count())
	}
	if v, err := e.stateField(id, "beta/index.run"); err != nil || !strings.HasPrefix(v, "running:") {
		t.Fatalf("marker = %q, err=%v, want an unchanged running marker", v, err)
	}
}
