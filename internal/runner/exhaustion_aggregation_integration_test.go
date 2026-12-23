//go:build integration

// End-to-end coverage for the two-sibling exhausted aggregate through the REAL
// event path: a production consumer with the real runner's Handle on a unique
// Redis stream/group, the real invocation-state markers, and the production
// PostgreSQL DLQ store. It pins the corrected outcome the unit regressions
// characterize (a pre-TryStart admission skip of an already-exhausted sibling
// must keep the message pending) together with its settlement consequences:
// no partial row, no ACK while metadata is uncollected, then both rows
// persisted and settled exactly once after capacity frees.
package runner

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	invstate "relay/internal/invocation"
	"relay/internal/testutil"
)

// exhaustedMarker renders the persisted terminal exhaustion marker
// "exhausted:<attempt>:<token>" with a canonical lowercase-hex token, in the
// exact grammar the Redis adapter parses (see runningValue for the sibling
// running marker).
func exhaustedMarker(attempt int) string {
	return "exhausted:" + strconv.Itoa(attempt) + ":" + strings.Repeat("a", 32)
}

// TestIntegrationExhaustedSiblingsWithCapacitySkipSettleBothRows drives the
// corrected aggregate end to end against real Redis and PostgreSQL:
//
//	Given one delivery matching two invocations that BOTH already carry
//	terminal exhausted markers (attempt 3) while the message is still pending
//	—the re-route window where an earlier DLQ write or post-DLQ ACK failed and
//	both dead-letter rows are still owed —
//	When the first phase runs with every per-app slot of beta held, so beta is
//	rejected at reserveSlots BEFORE TryStart and its marker is never read,
//	Then the message stays pending across repeated deliveries: no DLQ row, no
//	ACK, no marker mutation, no handler execution (the partial aggregate must
//	never reach the persistence step).
//
//	When capacity is then released and the message is redelivered,
//	Then every exhausted marker is collected, BOTH rows are persisted with
//	attributed attempt counts, the source is ACKed, and both rows are marked
//	settled exactly once — and the row count stays at two.
//
// Redis has no separate settlement-authorization stage: its equivalent of the
// no-authorization invariant is the ordered contract below — zero rows while
// pending, and rows only ever appearing before the ACK of the same delivery.
func TestIntegrationExhaustedSiblingsWithCapacitySkipSettleBothRows(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)
	// Short slot wait so beta's blocked per-app acquisition is rejected
	// quickly (same test override the existing slot-timeout tests use).
	r.slotWait = 50 * time.Millisecond

	// Hold every per-app slot of beta for phase 1: beta's rule times out at
	// reserveSlots — strictly before TryStart — so the rule loop never reads
	// beta's persisted exhausted marker. The semaphore is created here at its
	// resolved capacity and is not resized by a later reserveSlots call.
	_, betaSem := r.concurrencySems("beta", 0)
	for i := 0; i < cap(betaSem.slots); i++ {
		betaSem.slots <- struct{}{}
	}

	e := newEventEnv(t)
	id := e.xadd(`{"agg":"exhaust"}`)

	// Seed the re-route window directly in the invocation-state hash, in the
	// exact grammar the adapter parses: both invocations are terminal and owe
	// a dead-letter row each, but the message was never ACKed.
	if err := e.client.HSet(context.Background(), e.invocationKey(id), map[string]any{
		"alpha/index.run":              exhaustedMarker(3),
		"__generation:alpha/index.run": "0",
		"beta/index.run":               exhaustedMarker(3),
		"__generation:beta/index.run":  "0",
	}).Err(); err != nil {
		t.Fatalf("seed exhausted markers: %v", err)
	}

	// Count a dispatch only after Handle returned, so an observed count means
	// the aggregate decision for that delivery has been made (the stream's own
	// persistence/ACK steps still follow asynchronously).
	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		deliveries.Add(1)
		return err
	})

	// Phase 1: beta's capacity stays held. Wait until the disposition is
	// observable one way or the other — a second pending delivery (the safe
	// contract repeating across a reclaim) or the defect's signature (a DLQ
	// row appearing, or the message leaving the PEL) showing up early.
	e.eventually("a second pending delivery or an early defect signature", func() bool {
		if deliveries.Load() < 1 {
			return false
		}
		if len(e.dlqEntries(id)) > 0 {
			return true
		}
		if _, ok := e.pending(id); !ok {
			return true
		}
		return deliveries.Load() >= 2
	})

	if rows := e.dlqEntries(id); len(rows) != 0 {
		t.Fatalf("DLQ rows = %+v, want none while beta's exhausted metadata is uncollected (a partial aggregate must never be persisted before the ACK)", rows)
	}
	if _, ok := e.pending(id); !ok {
		t.Fatal("message left the PEL while beta's marker was unread; beta's dead letter would be lost")
	}
	if d := deliveries.Load(); d < 2 {
		t.Fatalf("deliveries = %d, want >= 2 (the pending outcome must repeat across a reclaim)", d)
	}
	if v, err := e.stateField(id, "alpha/index.run"); err != nil || v != exhaustedMarker(3) {
		t.Fatalf("alpha marker = %q, err = %v, want an unchanged exhausted:3 marker", v, err)
	}
	if v, err := e.stateField(id, "beta/index.run"); err != nil || v != exhaustedMarker(3) {
		t.Fatalf("beta marker = %q, err = %v, want an unchanged exhausted:3 marker", v, err)
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; beta rejected pre-claim)", alpha.count(), beta.count())
	}

	// Phase 2: capacity frees; the next redelivery collects both markers.
	for i := 0; i < cap(betaSem.slots); i++ {
		<-betaSem.slots
	}

	e.eventually("both DLQ rows persisted and the message acknowledged", func() bool {
		if len(e.dlqEntries(id)) != 2 {
			return false
		}
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("both rows settled after the confirmed ACK", func() bool {
		rows := e.dlqEntries(id)
		if len(rows) != 2 {
			return false
		}
		return rows[0].SettledAt != "" && rows[1].SettledAt != ""
	})
	e.eventually("invocation-state key terminal-retained after DLQ and ACK", func() bool {
		return e.isRetained(id)
	})

	// Exactly one row per exhausted invocation, attributed from the invocation
	// state (attempt 3 each), settled exactly once: the row count must stay at
	// two — a redelivery around the ACK must not duplicate a row.
	rows := e.dlqEntries(id)
	if len(rows) != 2 {
		t.Fatalf("DLQ rows = %d, want exactly 2 (one per exhausted invocation, persisted once)", len(rows))
	}
	got := map[string]int{}
	for _, row := range rows {
		got[row.App+"/"+row.Handler] = row.HandlerAttempts
		if row.SettledAt == "" {
			t.Errorf("row %s/%s settled_at = empty, want settled from the confirmed ACK", row.App, row.Handler)
		}
	}
	want := map[string]int{
		"alpha/index.run": 3,
		"beta/index.run":  3,
	}
	if len(got) != len(want) {
		t.Fatalf("row attribution = %+v, want exactly %+v", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("row %s attempts = %d, want %d", inv, got[inv], attempts)
		}
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (terminal skips never execute)", alpha.count(), beta.count())
	}
}

// terminalReadFault is the shared on/off switch for one invocation's terminal
// read failure, flipped by the test between the pending and settling phases.
type terminalReadFault struct {
	failFor string
	failing atomic.Bool
}

// terminalFailingState wraps the REAL per-message invocation.State the broker
// injected into the handler context: every method delegates to the live
// adapter, except IsTerminal, which reports false for the target invocation
// while the fault is on — the documented fail-closed result of a terminal read
// error. The wrapper is installed only on the ctx handed to Handle inside the
// test's dispatch wrapper; the consumer's own coordinator ctx and state handle
// (classification, DLQ validation, ACK, retention) are untouched, so the whole
// broker/store/settlement path stays real.
type terminalFailingState struct {
	invstate.State
	fault *terminalReadFault
}

func (s *terminalFailingState) IsTerminal(invocation string) bool {
	if s.fault.failing.Load() && invocation == s.fault.failFor {
		return false
	}
	return s.State.IsTerminal(invocation)
}

// seedTerminalPair persists ONE exhausted and ONE complete sibling through the
// REAL adapter transitions (a confirmed TryStart claim each, then
// MarkExhausted / MarkComplete) — the state a prior delivery would have left
// behind: alpha owes a dead-letter row, beta's share is settled.
func seedTerminalPair(st invstate.State, horizon time.Duration) error {
	started, claim, wait, err := st.TryStart(alphaInvocation, horizon)
	if err != nil {
		return fmt.Errorf("TryStart %s: %w", alphaInvocation, err)
	}
	if !started || wait != 0 {
		return fmt.Errorf("TryStart %s = (started %v, wait %v), want a fresh claim", alphaInvocation, started, wait)
	}
	if !st.MarkExhausted(alphaInvocation, claim) {
		return fmt.Errorf("MarkExhausted(%s) refused the confirmed claim", alphaInvocation)
	}
	started, claim, wait, err = st.TryStart(betaInvocation, horizon)
	if err != nil {
		return fmt.Errorf("TryStart %s: %w", betaInvocation, err)
	}
	if !started || wait != 0 {
		return fmt.Errorf("TryStart %s = (started %v, wait %v), want a fresh claim", betaInvocation, started, wait)
	}
	if !st.MarkComplete(betaInvocation, claim) {
		return fmt.Errorf("MarkComplete(%s) refused the confirmed claim", betaInvocation)
	}
	return nil
}

const (
	alphaInvocation = "alpha/index.run"
	betaInvocation  = "beta/index.run"
)

// TestIntegrationExhaustedMarkerWithFailedTerminalReadStaysPendingThenSettles
// is the real-pipeline counterpart of the unit regression
// TestHandleExhaustedMarkerWithFailedIsTerminalReadMustNotAck: the terminal
// verification failure is injected by wrapping the REAL invocation.State in
// the handler context (IsTerminal(alpha) fails closed) while every other
// method — and the entire Redis stream/PEL/ACK/PostgreSQL path — stays
// production.
//
//	Given one delivery where alpha carries a real terminal exhausted marker
//	and beta a real complete marker (seeded through confirmed claims),
//	When dispatch runs with alpha's terminal read failing,
//	Then Handle must stay pending: no DLQ row, the message remains in the
//	PEL across a reclaim, markers and executors untouched (returning nil
//	would ACK alpha's owed dead letter away; routing would validate against a
//	failed terminal read).
//
//	When the terminal read is restored,
//	Then the redelivery collects alpha's metadata, persists exactly one DLQ
//	row for alpha (beta is complete, never dead-lettered), ACKs, and marks
//	the row settled exactly once.
func TestIntegrationExhaustedMarkerWithFailedTerminalReadStaysPendingThenSettles(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	e := newEventEnv(t)
	id := e.xadd(`{"agg":"verify"}`)

	fault := &terminalReadFault{failFor: alphaInvocation}
	fault.failing.Store(true)
	var seeded atomic.Bool
	var seedProblem atomic.Value
	seedProblem.Store("")
	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		st, ok := invstate.StateFrom(ctx)
		if !ok {
			seedProblem.Store("handler context carried no invocation state")
		} else {
			if seeded.CompareAndSwap(false, true) {
				if err := seedTerminalPair(st, claimProtectionHorizon(time.Second)); err != nil {
					seedProblem.Store(err.Error())
				}
			}
			ctx = invstate.WithState(ctx, &terminalFailingState{State: st, fault: fault})
		}
		err := r.Handle(ctx, msgID, event)
		deliveries.Add(1)
		return err
	})

	// Phase 1: alpha's terminal read fails on every dispatch. Wait until the
	// disposition is observable — a second pending delivery (the safe contract
	// repeating across a reclaim) or the defect's signature (a DLQ row or an
	// ACK) showing up early.
	e.eventually("a second pending delivery or an early defect signature", func() bool {
		if deliveries.Load() < 1 {
			return false
		}
		if len(e.dlqEntries(id)) > 0 {
			return true
		}
		if _, ok := e.pending(id); !ok {
			return true
		}
		return deliveries.Load() >= 2
	})

	if p := seedProblem.Load().(string); p != "" {
		t.Fatalf("real-state seeding failed: %s", p)
	}
	// Safety contract: with anyExhausted and a failed terminal read the
	// delivery must stay pending — nil would ACK alpha's owed dead letter
	// with no row, and DLQ routing would be wrong while verification is
	// unresolved.
	if rows := e.dlqEntries(id); len(rows) != 0 {
		t.Fatalf("DLQ rows = %+v, want none while alpha's terminal read fails (the owed row must wait for a successful verification)", rows)
	}
	if _, ok := e.pending(id); !ok {
		t.Fatal("message left the PEL while alpha's terminal read failed; alpha's dead letter would be lost")
	}
	if d := deliveries.Load(); d < 2 {
		t.Fatalf("deliveries = %d, want >= 2 (the pending outcome must repeat across a reclaim)", d)
	}
	if v, err := e.stateField(id, alphaInvocation); err != nil || !strings.HasPrefix(v, "exhausted:1:") {
		t.Fatalf("alpha marker = %q, err = %v, want the real attempt-1 exhausted marker", v, err)
	}
	if v, err := e.stateField(id, betaInvocation); err != nil || v != "ok" {
		t.Fatalf("beta marker = %q, err = %v, want the real complete marker", v, err)
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; no handler runs)", alpha.count(), beta.count())
	}

	// Restore the terminal read; the next redelivery may verify and settle.
	fault.failing.Store(false)

	e.eventually("the DLQ row persisted and the message acknowledged", func() bool {
		if len(e.dlqEntries(id)) != 1 {
			return false
		}
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("the row settled after the confirmed ACK", func() bool {
		rows := e.dlqEntries(id)
		return len(rows) == 1 && rows[0].SettledAt != ""
	})
	e.eventually("invocation-state key terminal-retained after DLQ and ACK", func() bool {
		return e.isRetained(id)
	})

	// Exactly one row: alpha's owed dead letter, attributed from the real
	// invocation state, settled exactly once — beta's completion never earns
	// a row, and a redelivery around the ACK must not duplicate one.
	rows := e.dlqEntries(id)
	if len(rows) != 1 {
		t.Fatalf("DLQ rows = %d, want exactly 1 (only alpha is exhausted; persisted once)", len(rows))
	}
	row := rows[0]
	if row.App != "alpha" || row.Handler != "index.run" || row.HandlerAttempts != 1 {
		t.Errorf("row attribution = (%s/%s, attempts %d), want (alpha/index.run, 1) from the invocation state", row.App, row.Handler, row.HandlerAttempts)
	}
	if row.SettledAt == "" {
		t.Error("row settled_at = empty, want settled from the confirmed ACK")
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (terminal skips never execute)", alpha.count(), beta.count())
	}
}
