//go:build integration && nats

package nats_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
)

// This file pins terminal invocation-state expiry against the REAL JetStream
// key-value bucket: an expired, settled, evidenced record is removed with a
// conditional delete, every record that is not provably eligible is preserved
// byte-for-byte, pending state stays durable indefinitely, and the post-expiry
// behavior matches Redis: stale handles observe an absent record and dead-letter
// reconciliation reports Unknown rather than a stronger post-expiry guarantee.

const traceLineage = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// settleOneDelivery drives one delivery through the production settlement path
// the Consume coordinator uses — acquire, claim, complete, durably authorize,
// confirmed acknowledgment — leaving a settled record with durable evidence and
// one trace lineage for expiry to evaluate.
func (s *consumeScope) settleOneDelivery(
	t *testing.T, ctx context.Context, invocationID string,
) (brokernats.MessageIdentity, brokernats.TransportMessage) {
	t.Helper()
	identity := s.publishEvent(t, `{"cleanup":"settled"}`)
	message := s.acquireDelivery(t, ctx)
	if message.Identity != identity {
		t.Fatalf("acquired identity = %s, want the published delivery %s",
			message.Identity, identity)
	}
	state, err := s.harness.backend.InvocationState(ctx, message, s.harness.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart(invocationID, resilienceHorizon)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" ||
		wait != 0 {
		t.Fatalf("TryStart = (started %v, claim %+v, wait %s, err %v), want a "+
			"fresh attempt-1 claim", started, claim, wait, err)
	}
	state.RecordTrace(invocationID, traceLineage)
	if !state.MarkComplete(invocationID, claim) {
		t.Fatalf("MarkComplete refused the confirmed claim")
	}
	authorized, err := s.harness.backend.AuthorizeSettlement(
		ctx, message, s.harness.log, s.store, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization",
			authorized, err)
	}
	result, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
	if err != nil || !result.Acknowledged ||
		result.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("SettleDelivery = (%+v, %v), want evidenced settlement",
			result, err)
	}
	return identity, message
}

// locateSettledKey finds the settled delivery's record by its durable content
// (settlement authorization plus confirmed evidence), never by key grammar.
func locateSettledKey(t *testing.T, records map[string][]byte) (string, observedStateRecord) {
	t.Helper()
	for key, raw := range records {
		var record observedStateRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			t.Fatalf("decode record %s: %v", key, err)
		}
		if record.SettlementAuthorized && record.AckEvidence != nil {
			return key, record
		}
	}
	t.Fatalf("record keys = %v, want a settled record with durable evidence",
		recordKeysOf(records))
	return "", observedStateRecord{}
}

// TestCleanupInvocationStateTerminalExpiryOverRealKV drives real settlement,
// then one explicit expiry pass over the actual key-value bucket. The expired
// settled record must be removed while claim-protected state stays byte-identical;
// inside the retention window stale transitions fail closed, and after deletion
// the absent record behaves like Redis after terminal TTL expiry.
func TestCleanupInvocationStateTerminalExpiryOverRealKV(t *testing.T) {
	t.Run("expired settled record is deleted while a running record is preserved",
		func(t *testing.T) {
			retention := time.Millisecond
			scope := newConsumeScope(t, func(cfg *brokernats.Config) {
				cfg.InvocationRetention = &retention
			})
			ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
			defer cancel()

			const settledInvocation = "billing/settle.run"
			identity, message := scope.settleOneDelivery(
				t, ctx, settledInvocation)

			// A second delivery stays claim-protected, so the pass must preserve
			// it untouched alongside the settled record.
			runningIdentity := scope.publishEvent(t, `{"cleanup":"running"}`)
			runningState, err := scope.harness.backend.InvocationState(
				ctx, brokernats.TransportMessage{Identity: runningIdentity},
				scope.harness.log)
			if err != nil {
				t.Fatalf("InvocationState (running): %v", err)
			}
			started, claim, wait, err := runningState.TryStart(
				"jobs/report.run", resilienceHorizon)
			if err != nil || !started || claim.Attempt != 1 || wait != 0 {
				t.Fatalf("TryStart (running) = (started %v, claim %+v, wait %s, "+
					"err %v), want an active claim-protected marker",
					started, claim, wait, err)
			}

			before := scope.records(t)
			if len(before) != 2 {
				t.Fatalf("record keys = %v, want the settled and running "+
					"deliveries", recordKeysOf(before))
			}
			settledKey, settledBefore := locateSettledKey(t, before)
			if len(settledBefore.Traces) != 1 {
				t.Fatalf("traces = %v, want the recorded lineage", settledBefore.Traces)
			}
			runningKey := ""
			for key := range before {
				if key != settledKey {
					runningKey = key
				}
			}
			runningBefore := before[runningKey]
			scope.requireDisposition(t, identity, delivery.Settled)

			// Let the millisecond retention window pass; expiry compares the
			// durable evidence time against the real clock.
			time.Sleep(50 * time.Millisecond)

			result, err := scope.harness.backend.CleanupInvocationState(ctx)
			if err != nil {
				t.Fatalf("CleanupInvocationState: %v", err)
			}
			want := brokernats.StateCleanup{
				Scanned: 2, Deleted: 1, Retained: 0, Preserved: 1,
			}
			if result != want {
				t.Fatalf("CleanupInvocationState = %+v, want %+v", result, want)
			}

			after := scope.records(t)
			if len(after) != 1 {
				t.Fatalf("record keys = %v, want only the preserved running "+
					"delivery", recordKeysOf(after))
			}
			if _, exists := after[settledKey]; exists {
				t.Fatalf("expired settled record %q was not deleted", settledKey)
			}
			if !bytes.Equal(after[runningKey], runningBefore) {
				t.Fatal("the running record was rewritten by cleanup")
			}

			// Once terminal state is gone, inspection is Unknown and preserves
			// dead-letter rows, matching an expired bodyless Redis receipt.
			scope.requireDisposition(t, identity, delivery.Unknown)

			// The absent record is the at-least-once boundary shared with Redis
			// post-expiry: a same-generation stale handle can create fresh state
			// at attempt one, overwriting the JetStream deletion tombstone.
			staleState, err := scope.harness.backend.InvocationState(
				ctx, message, scope.harness.log)
			if err != nil {
				t.Fatalf("InvocationState (stale): %v", err)
			}
			started, staleClaim, wait, err := staleState.TryStart(
				settledInvocation, resilienceHorizon)
			if err != nil || !started || staleClaim.Attempt != 1 ||
				staleClaim.Token == "" || wait != 0 {
				t.Fatalf("TryStart after expiry = (started %v, claim %+v, "+
					"wait %s, err %v), want a fresh attempt-1 claim",
					started, staleClaim, wait, err)
			}
		})

	t.Run("stale handle fails closed while the record is retained",
		func(t *testing.T) {
			retention := time.Hour
			scope := newConsumeScope(t, func(cfg *brokernats.Config) {
				cfg.InvocationRetention = &retention
			})
			ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
			defer cancel()

			const settledInvocation = "billing/retain.run"
			identity, message := scope.settleOneDelivery(
				t, ctx, settledInvocation)
			before := scope.records(t)
			if len(before) != 1 {
				t.Fatalf("record keys = %v, want one settled record",
					recordKeysOf(before))
			}
			settledKey, _ := locateSettledKey(t, before)

			result, err := scope.harness.backend.CleanupInvocationState(ctx)
			if err != nil {
				t.Fatalf("CleanupInvocationState: %v", err)
			}
			want := brokernats.StateCleanup{
				Scanned: 1, Deleted: 0, Retained: 1, Preserved: 0,
			}
			if result != want {
				t.Fatalf("CleanupInvocationState = %+v, want %+v", result, want)
			}
			after := scope.records(t)
			if !bytes.Equal(after[settledKey], before[settledKey]) {
				t.Fatal("record inside the retention window was rewritten")
			}

			staleState, err := scope.harness.backend.InvocationState(
				ctx, message, scope.harness.log)
			if err != nil {
				t.Fatalf("InvocationState (stale): %v", err)
			}
			started, staleClaim, wait, err := staleState.TryStart(
				settledInvocation, resilienceHorizon)
			if err != nil || started || wait != 0 {
				t.Fatalf("TryStart inside retention = (started %v, claim %+v, "+
					"wait %s, err %v), want no claim", started, staleClaim,
					wait, err)
			}
			if classified, err := staleState.ClaimClassification(); err != nil ||
				classified {
				t.Fatalf("ClaimClassification inside retention = (%v, %v), want "+
					"a spent claim", classified, err)
			}
			repeat, err := scope.harness.backend.SettleDelivery(
				ctx, message, scope.store)
			if err != nil || !repeat.Acknowledged ||
				repeat.Evidence != brokernats.SettlementEvidenceRecord {
				t.Fatalf("stale SettleDelivery = (%+v, %v), want resolution from "+
					"durable evidence", repeat, err)
			}
			if !bytes.Equal(scope.records(t)[settledKey], before[settledKey]) {
				t.Fatal("the stale handle rewrote the retained record")
			}
			scope.requireDisposition(t, identity, delivery.Settled)
		})

	t.Run("dead-letter reconciliation settles while retained and preserves rows after expiry",
		func(t *testing.T) {
			retention := time.Millisecond
			scope := newConsumeScope(t, func(cfg *brokernats.Config) {
				cfg.InvocationRetention = &retention
			})
			ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
			defer cancel()

			const settledInvocation = "billing/dlq.run"
			identity, _ := scope.settleOneDelivery(t, ctx, settledInvocation)
			row := deliveryRow(t, identity, settledInvocation, 1)
			if _, err := scope.store.SaveDLQEntry(ctx, row); err != nil {
				t.Fatalf("SaveDLQEntry: %v", err)
			}
			// Before expiry the inspector proves settlement, so the worker's
			// reconciliation can mark the row.
			scope.requireDisposition(t, identity, delivery.Settled)

			time.Sleep(50 * time.Millisecond)
			result, err := scope.harness.backend.CleanupInvocationState(ctx)
			if err != nil {
				t.Fatalf("CleanupInvocationState: %v", err)
			}
			if result.Deleted != 1 {
				t.Fatalf("CleanupInvocationState = %+v, want the settled record deleted",
					result)
			}
			scope.requireDisposition(t, identity, delivery.Unknown)

			rows := scope.rows(t)
			if len(rows) != 1 || rows[0].ID != row.ID {
				t.Fatalf("dead-letter rows = %+v, want the single persisted row",
					rows)
			}
			if rows[0].SettledAt != "" {
				t.Fatalf("row %s settled at %q without a retained settlement record",
					row.ID, rows[0].SettledAt)
			}
		})

	t.Run("explicit disable scans nothing", func(t *testing.T) {
		zero := time.Duration(0)
		scope := newConsumeScope(t, func(cfg *brokernats.Config) {
			cfg.InvocationRetention = &zero
		})
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()

		result, err := scope.harness.backend.CleanupInvocationState(ctx)
		if err != nil {
			t.Fatalf("CleanupInvocationState: %v", err)
		}
		if !result.Disabled || result.Scanned != 0 || result.Deleted != 0 {
			t.Fatalf("disabled cleanup = %+v, want an explicit no-scan result",
				result)
		}
	})
}
