//go:build integration && nats

package nats_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/testutil"
)

// This file pins the durable settlement-authorization redelivery contract
// through the REAL Consume component: a delivery whose record is already
// settlement-authorized but not yet acknowledged (the worker died between
// authorization and ACK) is redelivered by JetStream. Expected outcomes: the
// component skips dispatch entirely — zero handler invocations and zero
// admitted claims — proves the delivery was genuinely redelivered through
// JetStream consumer information, resumes settlement to a confirmed ACK with
// durable evidence, and answers Settled from the inspector.

// authorizeWithoutAck drives one delivery to a terminal marker and durable
// settlement authorization while deliberately leaving it unacknowledged: the
// acquired handle is never settled, so the delivery stays pending exactly as
// it would after a worker died between AuthorizeSettlement and the ACK. When
// exhausted, the owed dead-letter row is persisted through that same
// authorization and returned unsettled.
func authorizeWithoutAck(
	t *testing.T, ctx context.Context, scope *consumeScope,
	invocationID string, exhausted bool,
) (brokernats.MessageIdentity, *dlq.Entry) {
	t.Helper()
	identity := scope.publishEvent(t, fmt.Sprintf(
		`{"invocation":%q}`, invocationID))
	message := scope.acquireDelivery(t, ctx)
	if message.Identity != identity {
		t.Fatalf("acquired identity = %s, want the published delivery %s",
			message.Identity, identity)
	}
	state, err := scope.harness.backend.InvocationState(ctx, message, scope.harness.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart(invocationID, resilienceHorizon)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" ||
		wait != 0 {
		t.Fatalf("TryStart = (started %v, claim %+v, wait %s, err %v), want a "+
			"fresh attempt-1 claim", started, claim, wait, err)
	}
	var rows []dlq.Entry
	var row *dlq.Entry
	if exhausted {
		if !state.MarkExhausted(invocationID, claim) {
			t.Fatalf("MarkExhausted refused the confirmed claim")
		}
		persisted := deliveryRow(t, identity, invocationID, 1)
		row = &persisted
		rows = []dlq.Entry{persisted}
	} else if !state.MarkComplete(invocationID, claim) {
		t.Fatalf("MarkComplete refused the confirmed claim")
	}
	authorized, err := scope.harness.backend.AuthorizeSettlement(
		ctx, message, scope.harness.log, scope.store, rows)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want durable authorization",
			authorized, err)
	}
	return identity, row
}

// neverDispatchAuthorized fails the test if the handler handoff ever runs for
// an already-authorized delivery: the component must skip dispatch entirely.
func neverDispatchAuthorized(
	script *handlerScript,
) func(context.Context, string, map[string]any) error {
	return func(ctx context.Context, msgID string, event map[string]any) error {
		script.noteDispatch(msgID)
		script.noteDefect(errors.New(
			"handler dispatched on an already-authorized delivery"))
		return nil
	}
}

// requireSettledResume asserts the shared expected outcomes of an
// authorized-delivery redelivery: the confirmed ACK drained the source, no
// handler ran and no claim was admitted, JetStream proves a genuine server
// redelivery, and the inspector answers Settled from durable evidence.
func requireSettledResume(
	t *testing.T, scope *consumeScope, identity brokernats.MessageIdentity,
	script *handlerScript,
) {
	t.Helper()
	testutil.WaitFor(t, operationTimeout,
		"the authorized delivery to resume settlement and leave the pending "+
			"set", func() bool {
			return scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})
	script.requireClean(t)
	if count := script.dispatchCount(); count != 0 {
		t.Fatalf("handler dispatches = %d, want none: an already-authorized "+
			"delivery must skip the stand-in handler", count)
	}
	requireClaimSequence(t, script.admittedClaims(), nil)

	// The delivery was first acquired manually (consumer sequence 1), so the
	// settlement resume only happens if JetStream redelivered the same stream
	// message to the consume loop: its consumer sequence advances to >= 2 (or
	// the server reports it redelivered — either proof is sufficient).
	info := scope.harness.consumerInfo()
	if info.Delivered.Consumer < 2 && info.NumRedelivered < 1 {
		t.Fatalf("consumer delivered = %+v with NumRedelivered = %d, want a "+
			"genuine redelivery (consumer sequence >= 2 or NumRedelivered >= 1)",
			info.Delivered, info.NumRedelivered)
	}

	record := scope.recordJSON(t)
	if !record.SettlementAuthorized || record.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and resumed "+
			"acknowledgment evidence", record)
	}
	scope.requireDisposition(t, identity, delivery.Settled)
}

// TestConsumeResumesSettlementWithoutReexecutingAuthorizedDelivery covers the
// two terminal shapes of the authorized-but-unacknowledged window. In both, the
// durable authorization predates any ACK, the redelivery must skip dispatch —
// zero handler invocations, zero admitted claims — and settlement must resume
// to a confirmed acknowledgment with the inspector answering Settled from
// durable evidence.
func TestConsumeResumesSettlementWithoutReexecutingAuthorizedDelivery(t *testing.T) {
	t.Run("completed invocation resumes through acknowledge", func(t *testing.T) {
		const invocationID = "billing/paid.run"
		scope := newConsumeScope(t, func(cfg *brokernats.Config) {
			cfg.AckWait = 400 * time.Millisecond
		})
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()

		identity, row := authorizeWithoutAck(t, ctx, scope, invocationID, false)
		if row != nil {
			t.Fatal("a completed invocation owes no dead-letter row")
		}

		// Authorized but unacknowledged: durable authorization exists, no
		// acknowledgment intent or evidence yet, and the delivery is pending.
		record := scope.recordJSON(t)
		if !record.SettlementAuthorized || record.AckIntent != nil ||
			record.AckEvidence != nil {
			t.Fatalf("record = %+v, want authorization without any "+
				"acknowledgment intent or evidence", record)
		}
		if rows := scope.rows(t); len(rows) != 0 {
			t.Fatalf("dead-letter rows = %d, want none", len(rows))
		}
		if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
			t.Fatalf("pending acknowledgments = %d, want the authorized "+
				"delivery preserved unacknowledged", pending)
		}

		script := &handlerScript{}
		run := scope.run(t, neverDispatchAuthorized(script))

		requireSettledResume(t, scope, identity, script)
		if entry := scope.recordJSON(t).Invocations[invocationID]; entry.Phase !=
			"complete" {
			t.Fatalf("invocation record = %+v, want a complete terminal marker",
				entry)
		}
		if rows := scope.rows(t); len(rows) != 0 {
			t.Fatalf("dead-letter rows = %d, want none", len(rows))
		}
		run.stop(t)
	})

	t.Run("exhausted invocation with a persisted row resumes through dead "+
		"letter", func(t *testing.T) {
		const invocationID = "billing/charge.run"
		scope := newConsumeScope(t, func(cfg *brokernats.Config) {
			cfg.AckWait = 400 * time.Millisecond
		})
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()

		identity, row := authorizeWithoutAck(t, ctx, scope, invocationID, true)
		if row == nil {
			t.Fatal("an exhausted invocation owes its dead-letter row")
		}

		// The row persisted before the ACK must start unsettled: only the
		// resumed confirmed settlement may mark it.
		stored, ok, err := scope.store.GetDLQEntry(ctx, row.ID)
		if err != nil || !ok {
			t.Fatalf("GetDLQEntry(%s) = (ok %v, err %v), want the persisted row",
				row.ID, ok, err)
		}
		if stored.SettledAt != "" {
			t.Fatalf("row settled at %q before any acknowledgment",
				stored.SettledAt)
		}
		if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
			t.Fatalf("pending acknowledgments = %d, want the authorized "+
				"delivery preserved unacknowledged", pending)
		}

		script := &handlerScript{}
		run := scope.run(t, neverDispatchAuthorized(script))

		requireSettledResume(t, scope, identity, script)
		if entry := scope.recordJSON(t).Invocations[invocationID]; entry.Phase !=
			"exhausted" || entry.Attempt != 1 {
			t.Fatalf("invocation record = %+v, want the persisted attempt-1 "+
				"exhausted marker untouched", entry)
		}
		rows := scope.rows(t)
		if len(rows) != 1 {
			t.Fatalf("dead-letter rows = %d, want the single persisted row",
				len(rows))
		}
		if rows[0].ID != row.ID || rows[0].SettledAt == "" {
			t.Fatalf("row = %+v, want the same stable-ID row marked settled "+
				"after the resumed confirmation", rows[0])
		}
		run.stop(t)
	})
}
