//go:build integration && nats

// Real-broker characterization of the removed-exhausted scenario on
// the NATS path: both invocations carry REAL terminal exhausted
// markers (persisted through the production KV-backed state
// transitions) while the delivery is still unacknowledged, and
// alpha is removed from the registry before redelivery. The runner
// re-reports only the still-matched beta's exhaustion, but NATS
// settlement authorization validates exhausted-marker coverage
// BEFORE persisting any dead-letter row and refuses when any
// exhausted marker lacks a covered row — so the beta-only aggregate
// persists ZERO rows, records no settlement authorization or
// acknowledgment evidence, never ACKs, and the delivery repeats
// across genuine JetStream redeliveries with both markers retained.
// (Redis has no equivalent coverage gate: its partial aggregate
// persists beta's row, settles it, and ACKs — see the Redis
// counterpart in internal/runner.)
package nats_test

import (
	"context"
	"sync/atomic"
	"testing"

	"relay/internal/delivery"
	"relay/internal/runner"
	"relay/internal/testutil"
)

// TestConsumeRunnerRemovedExhaustedSiblingStaysPendingWithoutRows
// drives the removed-exhausted scenario end to end against real
// JetStream and PostgreSQL:
//
//	Given one delivery matching two invocations that BOTH already
//	carry terminal exhausted markers (attempt 1) while the delivery
//	is still unacknowledged — the re-route window where an earlier
//	settlement never confirmed and both dead-letter rows are owed —
//	and alpha is then removed from the registry,
//	When the message is redelivered (only beta still matches),
//	Then settlement authorization refuses the beta-only aggregate
//	before any row is persisted: zero dead-letter rows, no
//	settlement authorization, no acknowledgment evidence, the
//	delivery stays AckPending across genuine native redeliveries,
//	and the durable record retains BOTH exhausted markers.
func TestConsumeRunnerRemovedExhaustedSiblingStaysPendingWithoutRows(t *testing.T) {
	alphaExec := &countingExecutor{}
	betaExec := &countingExecutor{}
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		exhaustedFn(t, "alpha", alphaExec),
		exhaustedFn(t, "beta", betaExec),
	}, testutil.DiscardLogger(), nil)

	scope := newConsumeScope(t, nil)
	identity := scope.publishEvent(t, `{"agg":"removed-exhausted"}`)

	// Seed the re-route window through the production state
	// transitions: claim each invocation once and persist its
	// terminal exhausted marker, then drop the acquired handle
	// WITHOUT acknowledging or authorizing anything.
	seedCtx, cancelSeed := context.WithTimeout(t.Context(), operationTimeout)
	msg := scope.acquireDelivery(t, seedCtx)
	state, err := scope.harness.backend.InvocationState(
		seedCtx, msg, scope.harness.log)
	if err != nil {
		cancelSeed()
		t.Fatalf("InvocationState: %v", err)
	}
	for _, inv := range []string{exhaustedAlpha, exhaustedBeta} {
		started, claim, wait, startErr := state.TryStart(inv, resilienceHorizon)
		if startErr != nil || !started || claim.Attempt != 1 ||
			claim.Token == "" || wait != 0 {
			cancelSeed()
			t.Fatalf("TryStart(%s) = (started %v, claim %+v, wait %s, err %v), "+
				"want a fresh attempt-1 claim", inv, started, claim, wait, startErr)
		}
		if !state.MarkExhausted(inv, claim) {
			cancelSeed()
			t.Fatalf("MarkExhausted(%s) refused the confirmed claim", inv)
		}
	}
	cancelSeed()

	// Alpha is removed before the redelivery.
	r.Registry().Replace("alpha", nil)

	var dispatches atomic.Int64
	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		dispatches.Add(1)
		return err
	}
	run := scope.run(t, handler)

	// Wait until the disposition is observable one way or the
	// other — a second pending dispatch (the refusal repeating
	// across a genuine native redelivery) or the defect's
	// signature (a row appearing, or the delivery ACKed).
	testutil.WaitFor(t, operationTimeout,
		"a second pending dispatch or an early defect signature", func() bool {
			if dispatches.Load() < 1 {
				return false
			}
			if len(scope.rows(t)) > 0 {
				return true
			}
			if scope.harness.consumerInfo().NumAckPending == 0 {
				return true
			}
			return dispatches.Load() >= 2
		})

	// Settlement coverage validation refuses before persisting:
	// zero rows, still AckPending, stream message preserved.
	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %+v, want none (the beta-only "+
			"aggregate must be refused before SaveDLQEntry because "+
			"alpha's exhausted marker has no covered row)", rows)
	}
	if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d, want 1 (no ACK while "+
			"settlement authorization is refused)", pending)
	}
	if msgs := scope.harness.streamInfo().State.Msgs; msgs != 1 {
		t.Fatalf("stream messages = %d, want 1 (delivery preserved)", msgs)
	}
	if d := dispatches.Load(); d < 2 {
		t.Fatalf("dispatches = %d, want >= 2 (the refusal must repeat "+
			"across a genuine JetStream redelivery)", d)
	}
	info := scope.harness.consumerInfo()
	if info.Delivered.Consumer < 2 && info.NumRedelivered < 1 {
		t.Fatalf("consumer delivered = %+v with NumRedelivered = %d, want a "+
			"genuine redelivery (consumer sequence >= 2 or NumRedelivered >= 1)",
			info.Delivered, info.NumRedelivered)
	}

	// The durable record retains BOTH exhausted markers and carries
	// neither settlement authorization nor acknowledgment evidence.
	record := scope.recordJSON(t)
	if record.SettlementAuthorized || record.AckEvidence != nil {
		t.Fatalf("record = %+v, want no settlement authorization or ack "+
			"evidence while alpha's exhausted marker is uncovered", record)
	}
	for _, inv := range []string{exhaustedAlpha, exhaustedBeta} {
		entry := record.Invocations[inv]
		if entry.Phase != "exhausted" || entry.Attempt != 1 {
			t.Fatalf("marker %s = %+v, want a retained attempt-1 exhausted "+
				"terminal marker", inv, entry)
		}
	}
	if alphaExec.count() != 0 || betaExec.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; "+
			"terminal skips never execute)", alphaExec.count(), betaExec.count())
	}
	scope.requireDisposition(t, identity, delivery.Unknown)
	run.stop(t)
}
