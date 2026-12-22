//go:build integration && nats

// Real-broker characterization of the removed-exhausted scenario on the NATS
// path through shared historical exhaustion recovery: both invocations carry
// REAL terminal exhausted markers (persisted through the production
// KV-backed state transitions) while the delivery is still unacknowledged, and
// alpha is removed from the registry before redelivery. The runner re-reports
// only the still-matched beta's exhaustion, so the alpha row that MUST appear
// before settlement can only come from the processor's recovery pass over the
// durable record: NATS settlement authorization validates the merged coverage
// against the latest record revision, both dead-letter rows are persisted with
// their exact retained attempts, durable authorization and acknowledgment
// evidence are recorded, and the delivery settles exactly once. Requires
// JetStream (TEST_NATS_URI) and PostgreSQL (TEST_DATABASE_URI); fails rather
// than skips when they are absent.
package nats_test

import (
	"context"
	"sync/atomic"
	"testing"

	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/runner"
	"relay/internal/testutil"
)

// TestConsumeRunnerRemovedExhaustedSiblingSettlesRecoveredBothRows drives the
// removed-exhausted scenario end to end against real JetStream and
// PostgreSQL:
//
//	Given one delivery matching two invocations that BOTH already carry
//	terminal exhausted markers (attempt 1) while the delivery is still
//	unacknowledged — the re-route window where an earlier settlement never
//	confirmed and both dead-letter rows are owed —
//	and alpha is then removed from the registry,
//	When the message is redelivered (only beta still matches, so
//	runner.Handle attributes only beta),
//	Then shared processing's bounded recovery pass discovers alpha's
//	uncovered obligation from the durable record, BOTH rows are
//	persisted with exact attempt counts for this exact delivery,
//	settlement authorization and acknowledgment evidence are
//	committed, the source is ACKed and drained, and both rows are
//	settled exactly once — with the durable markers retained and no
//	handler ever executed.
//
// The alpha row is the recovery proof: the current matched set can no longer
// produce it, and an uncovered exhausted marker must refuse settlement rather
// than be ACKed away, so a beta-only aggregate can never settle.
func TestConsumeRunnerRemovedExhaustedSiblingSettlesRecoveredBothRows(t *testing.T) {
	alphaExec := &countingExecutor{}
	betaExec := &countingExecutor{}
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		exhaustedFn(t, "alpha", alphaExec),
		exhaustedFn(t, "beta", betaExec),
	}, testutil.DiscardLogger(), nil)

	scope := newConsumeScope(t, nil)
	identity := scope.publishEvent(t, `{"agg":"removed-exhausted"}`)

	// Seed the re-route window through the production state transitions:
	// claim each invocation once and persist its terminal exhausted marker,
	// then drop the acquired handle WITHOUT acknowledging or authorizing
	// anything.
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

	// Alpha is removed before the redelivery: the current matched set can no
	// longer attribute its exhausted marker.
	r.Registry().Replace("alpha", nil)

	var dispatches atomic.Int64
	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		dispatches.Add(1)
		return err
	}
	run := scope.run(t, handler)

	testutil.WaitFor(t, operationTimeout,
		"both dead-letter rows persisted (including the recovered sibling) "+
			"and the delivery acknowledged", func() bool {
			return len(scope.rows(t)) == 2 &&
				scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})
	testutil.WaitFor(t, operationTimeout,
		"both rows settled from the confirmed acknowledgment", func() bool {
			rows := scope.rows(t)
			if len(rows) != 2 {
				return false
			}
			for _, row := range rows {
				if row.SettledAt == "" {
					return false
				}
			}
			return true
		})

	// Exactly one row per exhausted invocation — alpha's row recovered from
	// durable state, beta's attributed by the runner — bound to THIS delivery
	// and settled exactly once: the row count must stay at two across the
	// settlement window.
	rows := scope.rows(t)
	if len(rows) != 2 {
		t.Fatalf("dead-letter rows = %+v, want exactly 2 "+
			"(alpha recovered before the ACK, beta attributed; a beta-only "+
			"aggregate must refuse settlement instead)", rows)
	}
	wantDeliveryID := dlq.NewDeliveryID(
		identity.Stream, identity.Consumer, identity.String())
	got := map[string]int{}
	for _, row := range rows {
		got[row.App+"/"+row.Handler] = row.HandlerAttempts
		if row.Source != identity.Stream ||
			row.SourceGroup != identity.Consumer ||
			row.SourceMessageID != identity.String() ||
			row.DeliveryID != wantDeliveryID {
			t.Errorf("row %s/%s provenance = (source %q, group %q, message %q, "+
				"delivery %q), want this delivery's own identity",
				row.App, row.Handler, row.Source, row.SourceGroup,
				row.SourceMessageID, row.DeliveryID)
		}
		if row.SettledAt == "" {
			t.Errorf("row %s/%s settled_at = empty, want settled from the "+
				"confirmed acknowledgment", row.App, row.Handler)
		}
	}
	want := map[string]int{
		exhaustedAlpha: 1,
		exhaustedBeta:  1,
	}
	if len(got) != len(want) {
		t.Fatalf("row attribution = %+v, want exactly %+v", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("row %s attempts = %d, want %d (the marker's retained attempt, never the broker delivery count)",
				inv, got[inv], attempts)
		}
	}

	// Durable settlement authorization and confirmed acknowledgment evidence
	// are recorded; the exhausted markers themselves are retained verbatim.
	record := scope.recordJSON(t)
	if !record.SettlementAuthorized || record.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and acknowledgment "+
			"evidence after the recovered settlement", record)
	}
	for _, inv := range []string{exhaustedAlpha, exhaustedBeta} {
		if entry := record.Invocations[inv]; entry.Phase != "exhausted" ||
			entry.Attempt != 1 {
			t.Fatalf("marker %s = %+v, want a retained attempt-1 exhausted "+
				"terminal marker", inv, entry)
		}
	}
	scope.requireDisposition(t, identity, delivery.Settled)
	if dispatches.Load() < 1 {
		t.Fatalf("dispatches = %d, want >= 1", dispatches.Load())
	}
	if alphaExec.count() != 0 || betaExec.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; "+
			"recovery never executes a handler)", alphaExec.count(), betaExec.count())
	}
	run.stop(t)
}
