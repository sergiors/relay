//go:build integration

// This file pins the reclaim/eligibility contract where the real Consumer's
// XAUTOCLAIM recovery path drives the production invocation-state store,
// using accelerated test-only MinPendingIdle/ReclaimInterval values:
//
//   - A self-owned pending delivery is reclaimed while its durable
//     invocation markers are still protected: the reclaim raises the PEL
//     delivery count and resets the observed PEL idle, the handler re-runs
//     on the redelivery, and nothing executes.
//   - Execution cannot occur before a marker's TryStart eligibility
//     deadline: each protected invocation executes exactly once on a LATER
//     reclaim after its deadline elapsed, while the completed sibling stays
//     complete and is never re-executed.
//   - Once every invocation is terminal the delivery is ACKed and no DLQ
//     row exists.
//
// The accelerated reclaim pacing (200ms MinPendingIdle / 100ms
// ReclaimInterval) and the seconds-scale seeded eligibility deadlines
// establish the reclaim/eligibility LOGIC, not production cadence:
// production runs the 60s/60s reclaim defaults with 1m+ retry backoffs,
// whose real pacing is measured separately. The seeded deadlines carry
// generous slack over the expected reclaim instant so a slow CI machine
// cannot expire them before the protected-window assertions, while the
// test stays bounded (under ~10s).
//
// It requires Redis at TEST_REDIS_URI and PostgreSQL at TEST_DATABASE_URI
// (the env's DLQ store), like the other stream integration tests.
package redis

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/testutil"
)

// pendingEntry reads one message's group PEL entry, preserving the idle
// observation that pending() drops: the reclaim under test must reset it.
func (e *testEnv) pendingEntry(t *testing.T, id string) (deliveries int64, idle time.Duration, ok bool) {
	t.Helper()
	entries, err := e.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: e.stream,
		Group:  e.group,
		Start:  id,
		End:    id,
		Count:  1,
	}).Result()
	if err != nil {
		t.Fatalf("xpending %s: %v", id, err)
	}
	if len(entries) == 0 {
		return 0, 0, false
	}
	return entries[0].RetryCount, entries[0].Idle, true
}

// TestIntegrationSelfReclaimProtectedMarkersExecuteOnlyAfterEligibility is
// the regression test for reclaim versus invocation-state protection on ONE
// consumer: the message is owned by the same consumer that reclaims it, so a
// reclaim must transfer nothing foreign yet still must not execute while the
// durable running/next_attempt_at markers protect their claims. Timings are
// logged as observations; assertions bound them tolerantly (never-before-
// eligibility is exact, after-eligibility only within generous wait budgets).
func TestIntegrationSelfReclaimProtectedMarkersExecuteOnlyAfterEligibility(t *testing.T) {
	testutil.RequireRedis(t)

	// Given: a consumer with accelerated test-only reclaim pacing and one
	// message whose durable invocation hash carries a protected running
	// marker, a protected retry-backoff marker, and a completed sibling.
	const (
		runInv   = "fn/run"
		retryInv = "fn/retry"
		doneInv  = "fn/done"
	)
	minPendingIdle := 200 * time.Millisecond
	e := newEnv(t, ConsumerConfig{
		MinPendingIdle:  minPendingIdle,
		ReclaimInterval: 100 * time.Millisecond,
	})
	id := e.xadd(t, `{"a":1}`)
	seededAt := time.Now()
	// Deadlines keep wide slack over the expected reclaim instant (~250ms
	// after delivery) so assertion phases cannot outlive eligibility on a
	// slow machine, while the total test stays bounded (~run deadline + one
	// reclaim tick).
	runDeadline := seededAt.Add(8 * time.Second)
	retryDeadline := seededAt.Add(3 * time.Second)
	seedMarker(t, e.client, e.stream, e.group, id, runInv,
		runningValue(runDeadline, InvocationClaim{Attempt: 1, Token: "aa11bb22"}))
	seedMarker(t, e.client, e.stream, e.group, id, retryInv,
		nextAttemptValue(retryDeadline, InvocationClaim{Attempt: 1, Token: "cc33dd44"}))
	seedMarker(t, e.client, e.stream, e.group, id, doneInv, "ok")

	var (
		handlerCalls atomic.Int64
		runExecs     atomic.Int64
		retryExecs   atomic.Int64
		doneExecs    atomic.Int64
	)
	// An execution's evidence: when it ran and which handler delivery carried
	// it. Call 1 is the initial XREADGROUP delivery; every later call is a
	// reclaim redelivery, because the single-message stream delivers nothing
	// new after the initial read.
	type executionObservation struct {
		at   time.Time
		call int64
	}
	var (
		mu            sync.Mutex
		runObserved   executionObservation
		retryObserved executionObservation
	)
	record := func(observed *executionObservation, at time.Time, call int64) {
		mu.Lock()
		*observed = executionObservation{at: at, call: call}
		mu.Unlock()
	}
	observed := func(o *executionObservation) executionObservation {
		mu.Lock()
		defer mu.Unlock()
		return *o
	}

	// When: the consumer delivers the message and later reclaims its own
	// idle pending delivery; the handler mirrors the runner's per-invocation
	// aggregate — claim each unresolved invocation, complete what it claims,
	// and keep the delivery pending while anything is protected.
	e.start(func(ctx context.Context, msgID string, _ map[string]any) error {
		if msgID != id {
			return nil
		}
		p, ok := invocationStateFromCtx(t, ctx)
		if !ok {
			return fmt.Errorf("no invocation state in ctx")
		}
		call := handlerCalls.Add(1)

		// The completed sibling must stay terminal on every delivery: a
		// reclaim may never re-open or re-execute it.
		if !p.IsComplete(doneInv) {
			started, claim, _, err := p.TryStart(doneInv, time.Hour)
			if err != nil {
				return ErrInvocationNotEligible
			}
			if started {
				doneExecs.Add(1)
				p.MarkComplete(doneInv, claim)
			}
		}

		runResolved := p.IsComplete(runInv)
		if !runResolved {
			started, claim, _, err := p.TryStart(runInv, time.Hour)
			if err != nil {
				// Ambiguous claim: keep the delivery pending, never execute.
				return ErrInvocationNotEligible
			}
			if started {
				record(&runObserved, time.Now(), call)
				runExecs.Add(1)
				if !p.MarkComplete(runInv, claim) {
					return fmt.Errorf("mark %s complete: completion refused", runInv)
				}
				runResolved = true
			}
		}

		retryResolved := p.IsComplete(retryInv)
		if !retryResolved {
			started, claim, _, err := p.TryStart(retryInv, time.Hour)
			if err != nil {
				return ErrInvocationNotEligible
			}
			if started {
				record(&retryObserved, time.Now(), call)
				retryExecs.Add(1)
				if !p.MarkComplete(retryInv, claim) {
					return fmt.Errorf("mark %s complete: completion refused", retryInv)
				}
				retryResolved = true
			}
		}

		if !runResolved || !retryResolved || !p.IsComplete(doneInv) {
			// At least one invocation is protected: the aggregate keeps the
			// delivery pending (no ACK, no DLQ).
			return ErrInvocationNotEligible
		}
		return nil
	})

	// Then: the initial delivery executes nothing — both markers are
	// protected and the sibling is already complete.
	testutil.WaitFor(t, 8*time.Second, "initial delivery reaches the handler", func() bool {
		return handlerCalls.Load() >= 1
	})
	deliveredObservedAt := time.Now()
	if runExecs.Load() != 0 || retryExecs.Load() != 0 || doneExecs.Load() != 0 {
		t.Fatalf("executions after initial delivery = (run %d, retry %d, done %d), want 0 0 0 (markers protected)",
			runExecs.Load(), retryExecs.Load(), doneExecs.Load())
	}

	// Then: the consumer reclaims its OWN idle pending delivery while the
	// running marker is still protected — the PEL delivery count rises past
	// the initial delivery and the claim resets the observed idle below the
	// reclaim threshold (the claim only fires once idle reached it).
	var maxIdleBeforeReclaim time.Duration
	reclaimIdle := time.Duration(-1)
	var reclaimDeliveries int64
	var reclaimedAt time.Time
	testutil.WaitFor(t, 8*time.Second, "self-owned reclaim (PEL delivery count >= 2)", func() bool {
		deliveries, idle, ok := e.pendingEntry(t, id)
		if !ok {
			return false
		}
		if deliveries == 1 && idle > maxIdleBeforeReclaim {
			maxIdleBeforeReclaim = idle
		}
		// Resample rather than trusting the first count>=2 sample: if that
		// poll is delayed, the post-claim idle may already have grown back
		// toward the threshold. Every later claim resets idle to ~0, so
		// qualify the reclaim only on a sample observed below
		// MinPendingIdle — the pacing loop keeps producing such windows.
		if deliveries >= 2 && idle < minPendingIdle {
			reclaimIdle = idle
			reclaimDeliveries = deliveries
			reclaimedAt = time.Now()
			return true
		}
		return false
	})
	if reclaimIdle >= minPendingIdle {
		t.Errorf("PEL idle after reclaim = %s, want < MinPendingIdle %s (the claim resets idle)",
			reclaimIdle, minPendingIdle)
	}
	if maxIdleBeforeReclaim > 0 && reclaimIdle >= maxIdleBeforeReclaim {
		t.Errorf("PEL idle after reclaim = %s, not below the pre-reclaim idle %s",
			reclaimIdle, maxIdleBeforeReclaim)
	}

	// The reclaimed redelivery must re-run the handler without executing
	// anything: the durable running marker is still protected and its claim
	// is untouched.
	testutil.WaitFor(t, 8*time.Second, "reclaimed redelivery reaches the handler", func() bool {
		return handlerCalls.Load() >= 2
	})
	if runExecs.Load() != 0 || retryExecs.Load() != 0 {
		t.Fatalf("executions after the protected reclaim = (run %d, retry %d), want 0 0",
			runExecs.Load(), retryExecs.Load())
	}
	v := marker(t, e.client, e.stream, e.group, id, runInv)
	kind, deadline, attempts, parsed := parseInvocationState(v)
	if !parsed || kind != kindRunning || !deadline.After(time.Now()) {
		t.Fatalf("fn/run marker at the reclaim = %q, want a running marker still protected", v)
	}
	if attempts != 1 {
		t.Errorf("fn/run attempt at the reclaim = %d, want 1 (a refused start spends no attempt)", attempts)
	}
	if _, pending := e.pending()[id]; !pending {
		t.Fatal("message left the PEL although its durable marker is protected")
	}

	// Then: while the running marker stays protected the delivery never
	// leaves the PEL, nothing executes, and the completed sibling stays
	// complete — held as a sustained window that ends before the running
	// deadline, so an eligible execution can never fail it.
	hold := 600 * time.Millisecond
	if until := time.Until(runDeadline) - 150*time.Millisecond; hold > until {
		hold = until
	}
	if hold > 0 {
		waitSustained(t, "no execution while the running marker stays protected", hold, func() bool {
			_, pending := e.pending()[id]
			return pending &&
				runExecs.Load() == 0 &&
				marker(t, e.client, e.stream, e.group, id, doneInv) == "ok"
		})
	} else {
		t.Logf("observation: no protected window left before %s (earlier phases consumed it)", runDeadline)
	}

	// Then: execution cannot occur before eligibility, but occurs on a later
	// reclaim after the retry deadline elapsed — call index >= 2 proves the
	// claim happened on a redelivery, never on the initial delivery.
	testutil.WaitFor(t, 8*time.Second, "fn/retry executed after its retry deadline", func() bool {
		return retryExecs.Load() >= 1
	})
	retry := observed(&retryObserved)
	if retry.at.Before(retryDeadline.Add(-time.Millisecond)) {
		t.Errorf("fn/retry executed at %s, before its eligibility deadline %s", retry.at, retryDeadline)
	}
	if retry.call < 2 {
		t.Errorf("fn/retry executed on handler delivery %d, want >= 2 (a later reclaim)", retry.call)
	}
	if runExecs.Load() != 0 {
		t.Errorf("fn/run executed %d times while its running deadline %s has not elapsed",
			runExecs.Load(), runDeadline)
	}

	// And the running invocation likewise executes only after its own
	// deadline, on an even later reclaim.
	testutil.WaitFor(t, 8*time.Second, "fn/run executed after its running deadline", func() bool {
		return runExecs.Load() >= 1
	})
	run := observed(&runObserved)
	if run.at.Before(runDeadline.Add(-time.Millisecond)) {
		t.Errorf("fn/run executed at %s, before its eligibility deadline %s", run.at, runDeadline)
	}
	if run.call < 2 {
		t.Errorf("fn/run executed on handler delivery %d, want >= 2 (a later reclaim)", run.call)
	}

	// And once every invocation is terminal the same self-owned delivery is
	// ACKed — with no dead-letter row.
	e.waitGone(t, id)
	e.stop(t)

	if got := runExecs.Load(); got != 1 {
		t.Errorf("fn/run executions = %d, want exactly 1", got)
	}
	if got := retryExecs.Load(); got != 1 {
		t.Errorf("fn/retry executions = %d, want exactly 1", got)
	}
	if got := doneExecs.Load(); got != 0 {
		t.Errorf("completed sibling fn/done executed %d times, want 0 (terminal markers are never re-executed)", got)
	}
	if run.call <= retry.call {
		t.Errorf("fn/run delivery %d does not follow fn/retry delivery %d", run.call, retry.call)
	}
	if minCalls := int64(3); handlerCalls.Load() < minCalls {
		t.Errorf("handler deliveries = %d, want >= %d (initial + protected reclaim + post-eligibility reclaim)",
			handlerCalls.Load(), minCalls)
	}
	for _, inv := range []string{runInv, retryInv, doneInv} {
		if got := marker(t, e.client, e.stream, e.group, id, inv); got != "ok" {
			t.Errorf("final %s marker = %q, want %q", inv, got, "ok")
		}
	}
	if _, ok := e.dlqEntry(id); ok {
		t.Errorf("protected skips and gated executions must not dead-letter: found a DLQ row for %s", id)
	}

	t.Logf("observations: initial delivery observed %s after seeding; self-reclaim observed %s after seeding (deliveries 1->%d, idle %s->%s); fn/retry executed %s after eligibility on delivery %d; fn/run executed %s after eligibility on delivery %d; total %s",
		deliveredObservedAt.Sub(seededAt).Round(time.Millisecond),
		reclaimedAt.Sub(seededAt).Round(time.Millisecond),
		reclaimDeliveries, maxIdleBeforeReclaim.Round(time.Millisecond), reclaimIdle.Round(time.Millisecond),
		retry.at.Sub(retryDeadline).Round(time.Millisecond), retry.call,
		run.at.Sub(runDeadline).Round(time.Millisecond), run.call,
		time.Since(seededAt).Round(time.Millisecond))
}
