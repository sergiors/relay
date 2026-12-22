//go:build integration && nats

// End-to-end coverage for the two-sibling exhausted aggregate through the REAL
// NATS processing path: JetStream delivery, the KV-backed invocation state,
// the broker-neutral processor's pending/DLQ dispositions, durable settlement
// authorization, and the schema-isolated PostgreSQL dead-letter store — with
// the actual runner.Runner.Handle as the dispatched handler, not a stand-in.
package nats_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

const (
	exhaustedAlpha = "alpha/index.run"
	exhaustedBeta  = "beta/index.run"
)

// countingExecutor counts handler executions; it never fails.
type countingExecutor struct {
	calls atomic.Int64
}

func (e *countingExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.calls.Add(1)
	return nil
}

func (e *countingExecutor) count() int64 { return e.calls.Load() }

// warmGateExecutor is the deterministic admission seam for this scenario: it
// implements the public runtime.WarmAdmitter capability the runner consults
// BEFORE TryStart. While the gate is closed it admits the ODD-numbered
// acquisitions and rejects the even ones — the rule loop is strictly
// sequential and name-sorted, so per dispatch admission call 1 is alpha
// (admitted, its terminal marker collected) and call 2 is beta (rejected
// pre-claim, its marker never read). Once opened it admits everything, which
// restores full admission for the settling redelivery. No private runner seam
// or production hook is involved.
type warmGateExecutor struct {
	countingExecutor
	admits atomic.Int64
	open   atomic.Bool
}

func (e *warmGateExecutor) AcquireWarmPermit(
	context.Context,
) (*runtime.WarmPermit, error) {
	n := e.admits.Add(1)
	if e.open.Load() || n%2 == 1 {
		return nil, nil
	}
	return nil, errors.New("warm budget saturated")
}

// exhaustedFn builds an always-matching single-rule app with retries:0 (the
// first failing attempt exhausts) around the given executor.
func exhaustedFn(t *testing.T, name string, exec runner.Executor) *runner.PreparedApp {
	t.Helper()
	return runner.NewPrepared(
		app.App{
			Name: name,
			Template: &app.Template{
				Runtime: "nodejs24.x",
				Events: []app.EventRule{{
					Handler: "index.run",
					Pattern: app.Pattern{},
					Timeout: time.Second,
					Retries: 0,
				}},
			},
		},
		&runtime.Prepared{Name: name, Image: "x"},
		exec,
	)
}

// TestConsumeRunnerExhaustedAggregateKeepsPendingThenSettlesBothRows drives
// the corrected aggregate end to end against real JetStream and PostgreSQL:
//
//	Given one delivery matching two invocations that BOTH already carry
//	terminal exhausted markers (attempt 1) while the delivery is still
//	unacknowledged — the re-route window where an earlier settlement never
//	confirmed, both dead-letter rows owed, no authorization —
//	When dispatches run with the warm gate closed, so beta is rejected at
//	warm admission BEFORE TryStart and its marker is never read while alpha's
//	metadata is collected,
//	Then the delivery stays pending across a genuine JetStream redelivery: no
//	dead-letter rows, no settlement authorization, no acknowledgment evidence,
//	disposition never Settled, markers and executors untouched (the partial
//	aggregate must never reach the persistence step).
//
//	When the gate is then opened and the message is redelivered,
//	Then every exhausted marker is collected, BOTH rows are persisted with
//	attributed attempt counts for this exact delivery, durable settlement
//	authorization and acknowledgment evidence are recorded, the source is
//	ACKed and drained, and both rows are settled exactly once.
func TestConsumeRunnerExhaustedAggregateKeepsPendingThenSettlesBothRows(t *testing.T) {
	gate := &warmGateExecutor{}
	betaExec := &countingExecutor{}
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		exhaustedFn(t, "alpha", gate),
		exhaustedFn(t, "beta", betaExec),
	}, testutil.DiscardLogger(), nil)

	scope := newConsumeScope(t, nil)
	identity := scope.publishEvent(t, `{"agg":"exhaust"}`)

	// Seed the re-route window through the production state transitions: claim
	// each invocation once and persist its terminal exhausted marker, then
	// drop the acquired handle WITHOUT acknowledging or authorizing anything —
	// exactly what an earlier delivery leaves behind when settlement never
	// confirmed: both rows owed, no durable authorization, delivery
	// recoverable by redelivery.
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

	// The real runner.Handle as the dispatched handler; a dispatch is counted
	// only after Handle returned, so an observed count means the aggregate
	// decision for that delivery has been made.
	var dispatches atomic.Int64
	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		dispatches.Add(1)
		return err
	}
	run := scope.run(t, handler)

	// Phase 1: the warm gate stays closed. Wait until the disposition is
	// observable one way or the other — a second pending dispatch (the safe
	// contract repeating across a redelivery) or the defect's signature (rows
	// or an ACK) showing up early.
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

	// Safety contract: beta's exhausted metadata was never collected, so the
	// delivery must remain pending and un-authorized — no partial row may
	// exist, no ACK may have happened, and the record must carry neither
	// settlement authorization nor acknowledgment evidence.
	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %+v, want none while beta's exhausted "+
			"metadata is uncollected (a partial aggregate must never be "+
			"persisted before the ACK)", rows)
	}
	if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d, want 1 (no ACK while a "+
			"sibling's marker is unread)", pending)
	}
	if msgs := scope.harness.streamInfo().State.Msgs; msgs != 1 {
		t.Fatalf("stream messages = %d, want 1 (delivery preserved)", msgs)
	}
	record := scope.recordJSON(t)
	if record.SettlementAuthorized || record.AckEvidence != nil {
		t.Fatalf("record = %+v, want no settlement authorization or ack "+
			"evidence while a sibling's metadata is uncollected", record)
	}
	for _, inv := range []string{exhaustedAlpha, exhaustedBeta} {
		entry := record.Invocations[inv]
		if entry.Phase != "exhausted" || entry.Attempt != 1 {
			t.Fatalf("marker %s = %+v, want an unchanged attempt-1 exhausted "+
				"terminal marker", inv, entry)
		}
	}
	if d := dispatches.Load(); d < 2 {
		t.Fatalf("dispatches = %d, want >= 2 (the pending outcome must repeat "+
			"across a genuine JetStream redelivery)", d)
	}
	// The repeat came from the server: our seeding acquisition was consumer
	// delivery 1, so at least one later delivery proves JetStream redelivered.
	info := scope.harness.consumerInfo()
	if info.Delivered.Consumer < 2 && info.NumRedelivered < 1 {
		t.Fatalf("consumer delivered = %+v with NumRedelivered = %d, want a "+
			"genuine redelivery (consumer sequence >= 2 or NumRedelivered >= 1)",
			info.Delivered, info.NumRedelivered)
	}
	if gate.count() != 0 || betaExec.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; "+
			"beta rejected pre-claim)", gate.count(), betaExec.count())
	}
	scope.requireDisposition(t, identity, delivery.Unknown)

	// Phase 2: restore admission; the next redelivery collects both markers
	// and routes the complete dead letter.
	gate.open.Store(true)

	testutil.WaitFor(t, operationTimeout,
		"both dead-letter rows persisted and the delivery acknowledged",
		func() bool {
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

	// Exactly one row per exhausted invocation, attributed from the invocation
	// state (attempt 1 each), bound to THIS delivery and settled exactly once:
	// the row count must stay at two — a redelivery around the ACK must not
	// duplicate a row.
	rows := scope.rows(t)
	if len(rows) != 2 {
		t.Fatalf("dead-letter rows = %d, want exactly 2 (one per exhausted "+
			"invocation, persisted once)", len(rows))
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
			t.Errorf("row %s attempts = %d, want %d", inv, got[inv], attempts)
		}
	}

	finalRecord := scope.recordJSON(t)
	if !finalRecord.SettlementAuthorized || finalRecord.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and acknowledgment "+
			"evidence after settlement", finalRecord)
	}
	scope.requireDisposition(t, identity, delivery.Settled)
	if gate.count() != 0 || betaExec.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (terminal skips "+
			"never execute)", gate.count(), betaExec.count())
	}
	run.stop(t)
}

// terminalReadFault is the shared on/off switch for one invocation's terminal
// read failure, flipped by the test between the pending and settling phases.
type terminalReadFault struct {
	failFor string
	failing atomic.Bool
}

// terminalFailingState wraps the REAL KV-backed invocation.State the
// coordinator injected into the handler context: every method delegates to
// the live adapter, except IsTerminal, which reports false for the target
// invocation while the fault is on — the documented fail-closed result of a
// terminal read error. The wrapper is installed only on the ctx handed to
// Handle inside the test's dispatch wrapper; the coordinator's own state and
// context (classification, settlement authorization, ACK, evidence) are
// untouched, so the whole JetStream/ack/settlement/PostgreSQL path stays
// production.
type terminalFailingState struct {
	invocation.State
	fault *terminalReadFault
}

func (s *terminalFailingState) IsTerminal(inv string) bool {
	if s.fault.failing.Load() && inv == s.fault.failFor {
		return false
	}
	return s.State.IsTerminal(inv)
}

// seedTerminalPair persists ONE exhausted and ONE complete sibling through
// the REAL KV-backed transitions (a confirmed TryStart claim each, then
// MarkExhausted / MarkComplete) — the state a prior delivery would have left
// behind: alpha owes a dead-letter row, beta's share is settled.
func seedTerminalPair(st invocation.State) error {
	started, claim, wait, err := st.TryStart(exhaustedAlpha, resilienceHorizon)
	if err != nil {
		return fmt.Errorf("TryStart %s: %w", exhaustedAlpha, err)
	}
	if !started || wait != 0 {
		return fmt.Errorf("TryStart %s = (started %v, wait %v), want a fresh claim", exhaustedAlpha, started, wait)
	}
	if !st.MarkExhausted(exhaustedAlpha, claim) {
		return fmt.Errorf("MarkExhausted(%s) refused the confirmed claim", exhaustedAlpha)
	}
	started, claim, wait, err = st.TryStart(exhaustedBeta, resilienceHorizon)
	if err != nil {
		return fmt.Errorf("TryStart %s: %w", exhaustedBeta, err)
	}
	if !started || wait != 0 {
		return fmt.Errorf("TryStart %s = (started %v, wait %v), want a fresh claim", exhaustedBeta, started, wait)
	}
	if !st.MarkComplete(exhaustedBeta, claim) {
		return fmt.Errorf("MarkComplete(%s) refused the confirmed claim", exhaustedBeta)
	}
	return nil
}

// TestConsumeRunnerFailedTerminalReadKeepsPendingThenSettlesRow is the
// real-pipeline counterpart of the unit regression
// TestHandleExhaustedMarkerWithFailedIsTerminalReadMustNotAck: the terminal
// verification failure is injected by wrapping the REAL invocation.State in
// the handler context (IsTerminal(alpha) fails closed) while every other
// method — and the entire JetStream delivery/ack/settlement/PostgreSQL path —
// stays production.
//
//	Given one delivery where alpha carries a real terminal exhausted marker
//	and beta a real complete marker (seeded through confirmed claims),
//	When dispatches run with alpha's terminal read failing,
//	Then the delivery must stay pending across a genuine JetStream
//	redelivery: no dead-letter rows, still in AckPending, no settlement
//	authorization, no acknowledgment evidence, disposition never Settled
//	(returning nil would ACK alpha's owed dead letter away).
//
//	When the terminal read is restored,
//	Then the redelivery persists exactly one DLQ row for alpha (beta is
//	complete, never dead-lettered), authorizes settlement, ACKs and drains
//	the stream, and settles the row exactly once.
func TestConsumeRunnerFailedTerminalReadKeepsPendingThenSettlesRow(t *testing.T) {
	alphaExec := &countingExecutor{}
	betaExec := &countingExecutor{}
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		exhaustedFn(t, "alpha", alphaExec),
		exhaustedFn(t, "beta", betaExec),
	}, testutil.DiscardLogger(), nil)

	scope := newConsumeScope(t, nil)
	identity := scope.publishEvent(t, `{"agg":"verify"}`)

	fault := &terminalReadFault{failFor: exhaustedAlpha}
	fault.failing.Store(true)
	var seeded atomic.Bool
	var seedProblem atomic.Value
	seedProblem.Store("")
	var dispatches atomic.Int64
	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		st, ok := invocation.StateFrom(ctx)
		if !ok {
			seedProblem.Store("handler context carried no invocation state")
		} else {
			if seeded.CompareAndSwap(false, true) {
				if err := seedTerminalPair(st); err != nil {
					seedProblem.Store(err.Error())
				}
			}
			ctx = invocation.WithState(ctx, &terminalFailingState{State: st, fault: fault})
		}
		err := r.Handle(ctx, msgID, event)
		dispatches.Add(1)
		return err
	}
	run := scope.run(t, handler)

	// Phase 1: alpha's terminal read fails on every dispatch. Wait until the
	// disposition is observable — a second dispatch (the safe contract
	// repeating across a genuine redelivery) or the defect's signature (rows
	// or an ACK) showing up early.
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

	if p := seedProblem.Load().(string); p != "" {
		t.Fatalf("real-state seeding failed: %s", p)
	}
	// Safety contract: with anyExhausted and a failed terminal read the
	// delivery must stay pending — no row, no ACK, no authorization, no ack
	// evidence.
	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %+v, want none while alpha's terminal "+
			"read fails (the owed row must wait for a successful verification)",
			rows)
	}
	if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d, want 1 (no ACK while "+
			"verification fails)", pending)
	}
	if msgs := scope.harness.streamInfo().State.Msgs; msgs != 1 {
		t.Fatalf("stream messages = %d, want 1 (delivery preserved)", msgs)
	}
	if d := dispatches.Load(); d < 2 {
		t.Fatalf("dispatches = %d, want >= 2 (the pending outcome must repeat "+
			"across a genuine JetStream redelivery)", d)
	}
	record := scope.recordJSON(t)
	if record.SettlementAuthorized || record.AckEvidence != nil {
		t.Fatalf("record = %+v, want no settlement authorization or ack "+
			"evidence while verification fails", record)
	}
	if entry := record.Invocations[exhaustedAlpha]; entry.Phase != "exhausted" ||
		entry.Attempt != 1 {
		t.Fatalf("alpha marker = %+v, want the real attempt-1 exhausted "+
			"marker", entry)
	}
	if entry := record.Invocations[exhaustedBeta]; entry.Phase != "complete" {
		t.Fatalf("beta marker = %+v, want the real complete marker", entry)
	}
	if alphaExec.count() != 0 || betaExec.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; "+
			"no handler runs)", alphaExec.count(), betaExec.count())
	}
	info := scope.harness.consumerInfo()
	if info.Delivered.Consumer < 2 && info.NumRedelivered < 1 {
		t.Fatalf("consumer delivered = %+v with NumRedelivered = %d, want a "+
			"genuine redelivery (consumer sequence >= 2 or NumRedelivered >= 1)",
			info.Delivered, info.NumRedelivered)
	}
	scope.requireDisposition(t, identity, delivery.Unknown)

	// Restore the terminal read; the next redelivery may verify and settle.
	fault.failing.Store(false)

	testutil.WaitFor(t, operationTimeout,
		"the DLQ row persisted and the delivery acknowledged", func() bool {
			return len(scope.rows(t)) == 1 &&
				scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})
	testutil.WaitFor(t, operationTimeout,
		"the row settled from the confirmed acknowledgment", func() bool {
			rows := scope.rows(t)
			return len(rows) == 1 && rows[0].SettledAt != ""
		})

	// Exactly one row: alpha's owed dead letter, attributed from the real
	// invocation state and bound to THIS delivery, settled exactly once —
	// beta's completion never earns a row.
	rows := scope.rows(t)
	if len(rows) != 1 {
		t.Fatalf("dead-letter rows = %d, want exactly 1 (only alpha is "+
			"exhausted; persisted once)", len(rows))
	}
	row := rows[0]
	wantDeliveryID := dlq.NewDeliveryID(
		identity.Stream, identity.Consumer, identity.String())
	if row.App != "alpha" || row.Handler != "index.run" ||
		row.HandlerAttempts != 1 {
		t.Errorf("row attribution = (%s/%s, attempts %d), want "+
			"(alpha/index.run, 1) from the invocation state",
			row.App, row.Handler, row.HandlerAttempts)
	}
	if row.Source != identity.Stream || row.SourceGroup != identity.Consumer ||
		row.SourceMessageID != identity.String() ||
		row.DeliveryID != wantDeliveryID {
		t.Errorf("row provenance = (source %q, group %q, message %q, "+
			"delivery %q), want this delivery's own identity",
			row.Source, row.SourceGroup, row.SourceMessageID, row.DeliveryID)
	}
	if row.SettledAt == "" {
		t.Error("row settled_at = empty, want settled from the confirmed ACK")
	}

	finalRecord := scope.recordJSON(t)
	if !finalRecord.SettlementAuthorized || finalRecord.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and acknowledgment "+
			"evidence after settlement", finalRecord)
	}
	scope.requireDisposition(t, identity, delivery.Settled)
	if alphaExec.count() != 0 || betaExec.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (terminal skips "+
			"never execute)", alphaExec.count(), betaExec.count())
	}
	run.stop(t)
}
