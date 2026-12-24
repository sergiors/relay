//go:build integration

// This file pins the retry-timing contract end to end against real Redis with
// the PRODUCTION broker pacing — not the accelerated harness defaults:
//
//   - One event matches two apps. The completed sibling (alpha, retries:0)
//     succeeds on delivery 1 and must NEVER be invoked again on any later
//     delivery. beta (retries:1) fails attempt 1, persists the real runner
//     retry backoff (retryBackoff(1) = 1m, the fixed non-configurable
//     schedule in execution.go), and succeeds attempt 2.
//   - The consumer runs with the production reclaim defaults (zero config →
//     60s MinPendingIdle / 60s ReclaimInterval), so the redelivery arrives on
//     real broker pacing (~2nd reclaim tick), after the 1m backoff has
//     elapsed: attempt 2 executes exactly once, both invocations end "ok",
//     the delivery is ACKed, and no DLQ row exists.
//   - Timestamps (failure, persisted next_attempt_at deadline — recorded
//     without the claim token — reclaim/PEL deliveries, second executor
//     entry, final ACK) are logged as observations; assertions bound them
//     tolerantly (never-before-eligibility is exact, after-eligibility is
//     bounded by generous wait budgets under a ~4m test timeout).
//
// It requires Redis at TEST_REDIS_URI and PostgreSQL at TEST_DATABASE_URI
// (the harness's DLQ store), like the other runner integration tests.
package runner

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// retryExecutor fails exactly its first execution, succeeds afterwards, and
// GATES its second entry until the test releases it. The gate holds the
// delivery mid-processing (still in the PEL, ACK impossible), so the test can
// deterministically observe the reclaimed PEL delivery count and idle window
// instead of racing the milliseconds between reclaim and ACK.
type retryExecutor struct {
	mu        sync.Mutex
	entries   []time.Time
	failureAt time.Time
	entered   chan struct{}
	release   chan struct{}
	once      sync.Once
}

func newRetryExecutor() *retryExecutor {
	return &retryExecutor{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (x *retryExecutor) Execute(ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string) error {
	x.mu.Lock()
	x.entries = append(x.entries, time.Now())
	attempt := len(x.entries)
	x.mu.Unlock()
	if attempt == 1 {
		x.mu.Lock()
		x.failureAt = time.Now()
		x.mu.Unlock()
		return fmt.Errorf("injected first-attempt failure")
	}
	x.once.Do(func() { close(x.entered) })
	select {
	case <-x.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(90 * time.Second):
		return fmt.Errorf("second attempt was never released by the test")
	}
}

func (x *retryExecutor) count() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.entries)
}

func (x *retryExecutor) entryTime(i int) time.Time {
	x.mu.Lock()
	defer x.mu.Unlock()
	if i < 0 || i >= len(x.entries) {
		return time.Time{}
	}
	return x.entries[i]
}

func (x *retryExecutor) failureTime() time.Time {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.failureAt
}

// TestIntegrationRetrySucceedsOnProductionPacedReclaim is the retry-timing
// regression test under real broker pacing. Given a completed sibling and a
// retryable failure, when the production-paced reclaim (60s/60s defaults)
// redelivers the message, then the retryable invocation executes attempt 2
// only after its persisted next_attempt_at deadline, the sibling is never
// re-invoked, and the delivery ACKs with no DLQ row.
func TestIntegrationRetrySucceedsOnProductionPacedReclaim(t *testing.T) {
	// The ~4m budget assumes both reclaim knobs share this production default:
	// entries become reclaim-eligible only after 60s idle and are scanned every
	// 60s, so the redelivery lands on the second tick (~2m), after the 1m
	// backoff. A changed default needs a re-derived budget, not a silent
	// timeout.
	if d := brokerredis.DefaultReclaimInterval; d != time.Minute {
		t.Fatalf("DefaultReclaimInterval = %s, want 60s (this test's pacing budget and backoff ordering depend on it)", d)
	}

	alphaExec := &countingExecutor{} // completed sibling: succeeds on delivery 1
	betaExec := newRetryExecutor()   // retries:1 — fails attempt 1, succeeds attempt 2
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alphaExec),
		fnWithRetries(t, "beta", 1, betaExec),
	}, testutil.DiscardLogger(), nil)
	// Production pacing: both reclaim values zero → the consumer's own 60s
	// defaults, never the accelerated harness values.
	e := newEventEnvWithPacing(t, 0, nil, nil, 0, 0)

	// Given: one event matching both apps; alpha completes, beta fails attempt
	// 1 and persists the real retry backoff on durable Redis invocation state.
	startedAt := time.Now()
	id := e.xadd(`{"a":1}`)
	e.start(r.Handle)

	e.eventually("alpha complete and beta next_attempt_at persisted", func() bool {
		av, aerr := e.stateField(id, "alpha/index.run")
		bv, berr := e.stateField(id, "beta/index.run")
		return aerr == nil && av == "ok" &&
			berr == nil && strings.HasPrefix(bv, "next_attempt_at:")
	})
	failureAt := betaExec.failureTime()

	// Record the persisted deadline WITHOUT the claim token: the marker is
	// next_attempt_at:<deadline_ms>:<attempt>:<token>, and tokens are never
	// recorded or logged — only the deadline and attempt are read back.
	bv, err := e.stateField(id, "beta/index.run")
	if err != nil {
		t.Fatalf("read persisted beta marker: %v", err)
	}
	parts := strings.Split(bv, ":")
	if len(parts) != 4 || parts[0] != "next_attempt_at" {
		t.Fatalf("persisted beta marker = %q, want next_attempt_at:<deadline>:<attempt>:<token>", bv)
	}
	deadlineMs, convErr := strconv.ParseInt(parts[1], 10, 64)
	persistedAttempt, attemptErr := strconv.Atoi(parts[2])
	if convErr != nil || attemptErr != nil {
		t.Fatalf("persisted beta marker %q carries an unreadable deadline/attempt", bv)
	}
	nextAttemptAt := time.UnixMilli(deadlineMs)
	if persistedAttempt != 1 {
		t.Errorf("persisted attempt = %d, want 1 (attempt 1's failure wrote the backoff)", persistedAttempt)
	}

	// The deadline must sit one actual retryBackoff(1) after the failure —
	// the runner's fixed schedule, referenced from source, not assumed.
	backoff := retryBackoff(1)
	if span := nextAttemptAt.Sub(failureAt); span < backoff-time.Millisecond || span > backoff+5*time.Second {
		t.Errorf("persisted next_attempt_at is %s after the failure, want ~%s (retryBackoff(1))",
			span.Round(time.Millisecond), backoff)
	}

	// The initial delivery is the ONLY PEL delivery so far, the message stays
	// pending (beta unresolved), and nothing was dead-lettered.
	deliveries, ok := e.pending(id)
	if !ok || deliveries != 1 {
		t.Fatalf("initial PEL delivery count = %d (present=%v), want 1", deliveries, ok)
	}
	if entries := e.dlqEntries(id); len(entries) != 0 {
		t.Fatalf("a retryable failure must not dead-letter while retries remain, got %d rows", len(entries))
	}

	// While the backoff is protected (far ahead of any 60s reclaim tick),
	// nothing re-executes: the delivery stays pending, each executor ran
	// exactly once, and no DLQ row appears.
	holdUntil := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(holdUntil) {
		if _, present := e.pending(id); !present {
			t.Fatalf("message left the PEL during the protected backoff")
		}
		if alphaExec.count() != 1 || betaExec.count() != 1 {
			t.Fatalf("executions during the protected backoff = (alpha %d, beta %d), want 1 1",
				alphaExec.count(), betaExec.count())
		}
		if entries := e.dlqEntries(id); len(entries) != 0 {
			t.Fatalf("DLQ rows during the protected backoff = %d, want 0", len(entries))
		}
		time.Sleep(50 * time.Millisecond)
	}

	// When: the production-paced reclaim loop redelivers the message. The
	// pred records the reclaimed PEL delivery (count 1→≥2) while it is still
	// pending, then waits for beta's gated second executor entry — by then
	// the 1m backoff has long elapsed, so TryStart claims attempt 2.
	var (
		reclaimObservedAt time.Time
		reclaimDeliveries int64
	)
	testutil.WaitFor(t, 190*time.Second, "production-paced reclaim re-executes beta after the backoff", func() bool {
		if n, present := e.pending(id); present && n >= 2 && reclaimObservedAt.IsZero() {
			reclaimObservedAt = time.Now()
			reclaimDeliveries = n
		}
		return betaExec.count() >= 2
	})
	secondEntryAt := betaExec.entryTime(1)

	// Then: the reclaim is observed (delivery count updated), the delivery is
	// still pending while the gated executor holds it, and the completed
	// sibling was NOT re-invoked — only beta's retry executed.
	if reclaimObservedAt.IsZero() || reclaimDeliveries < 2 {
		t.Fatalf("reclaimed PEL delivery never observed (deliveries=%d, observed=%v)", reclaimDeliveries, !reclaimObservedAt.IsZero())
	}
	if _, present := e.pending(id); !present {
		t.Fatal("message must stay pending while the second attempt is gated in the executor")
	}
	if got := alphaExec.count(); got != 1 {
		t.Fatalf("completed sibling alpha executions = %d, want 1 (never re-invoked on the reclaim)", got)
	}
	if got := betaExec.count(); got != 2 {
		t.Fatalf("beta executions = %d, want 2 (attempt 1 fails, attempt 2 succeeds)", got)
	}
	if entries := e.dlqEntries(id); len(entries) != 0 {
		t.Fatalf("a successful retry must not dead-letter, got %d rows", len(entries))
	}

	// Eligibility-to-execution: attempt 2 must never enter the executor
	// before its persisted deadline (exact with 1ms tolerance for the Unix-ms
	// encoding); how far after is an observation bounded by the wait budget.
	if secondEntryAt.Before(nextAttemptAt.Add(-time.Millisecond)) {
		t.Errorf("beta attempt 2 entered the executor at %s, before eligibility %s", secondEntryAt, nextAttemptAt)
	}
	eligibilityDelay := secondEntryAt.Sub(nextAttemptAt)

	// When released, attempt 2 completes, every matched invocation is
	// terminal, and the delivery is ACKed.
	close(betaExec.release)
	e.eventually("message acked (gone from PEL)", func() bool {
		_, present := e.pending(id)
		return !present
	})
	ackObservedAt := time.Now()
	if ackObservedAt.Before(secondEntryAt) {
		t.Errorf("ACK observed at %s, before the second execution entered at %s", ackObservedAt, secondEntryAt)
	}

	// Then: both invocations end terminal "ok", the sibling never re-ran,
	// beta ran exactly twice, and no DLQ row exists.
	for _, inv := range []string{"alpha/index.run", "beta/index.run"} {
		if got, err := e.stateField(id, inv); err != nil || got != "ok" {
			t.Errorf("final %s marker = %q (err=%v), want ok", inv, got, err)
		}
	}
	if got := alphaExec.count(); got != 1 {
		t.Errorf("completed sibling alpha executions = %d, want 1", got)
	}
	if got := betaExec.count(); got != 2 {
		t.Errorf("beta executions = %d, want 2", got)
	}
	if entries := e.dlqEntries(id); len(entries) != 0 {
		t.Errorf("DLQ rows = %d, want 0 (retry succeeded and the message ACKed)", len(entries))
	}
	if !failureAt.Before(nextAttemptAt) {
		t.Errorf("failure at %s must precede its persisted deadline %s", failureAt, nextAttemptAt)
	}

	t.Logf("observations: failure at +%s; persisted next_attempt_at at +%s (attempt %d, %s after failure = retryBackoff(1)); PEL deliveries 1->%d with reclaim observed at +%s; attempt 2 entered executor at +%s; ACK observed at +%s; eligibility-to-execution delay %s; alpha executions %d (sibling never re-invoked); beta executions %d",
		failureAt.Sub(startedAt).Round(time.Millisecond),
		nextAttemptAt.Sub(startedAt).Round(time.Millisecond),
		persistedAttempt, nextAttemptAt.Sub(failureAt).Round(time.Millisecond),
		reclaimDeliveries, reclaimObservedAt.Sub(startedAt).Round(time.Millisecond),
		secondEntryAt.Sub(startedAt).Round(time.Millisecond),
		ackObservedAt.Sub(startedAt).Round(time.Millisecond),
		eligibilityDelay.Round(time.Millisecond),
		alphaExec.count(), betaExec.count())
}
