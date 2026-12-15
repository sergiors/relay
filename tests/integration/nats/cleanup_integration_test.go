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

// This file pins terminal invocation-state compaction against the REAL
// JetStream key-value bucket: an expired, settled, evidenced record is reduced
// to a durable settlement receipt, every record that is not provably eligible
// is preserved byte-for-byte, no key is ever deleted, and the receipt keeps
// settlement authorization, the inspector, and stale handles failing closed.

const traceLineage = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// settleOneDelivery drives one delivery through the production settlement path
// the Consume coordinator uses — acquire, claim, complete, durably authorize,
// confirmed acknowledgment — leaving a settled record with durable evidence and
// one trace lineage for compaction to evaluate.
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

// TestCleanupInvocationStateTerminalCompactionOverRealKV drives real
// settlement, then one explicit compaction pass over the actual key-value
// bucket. The expired settled record must become a receipt that preserves
// authorization and evidence while dropping retry-only detail; a claim-protected
// record must stay byte-identical; and after compaction every stale transition
// fails closed while the inspector keeps answering Settled from the evidence
// the receipt retained.
func TestCleanupInvocationStateTerminalCompactionOverRealKV(t *testing.T) {
	t.Run("expired settled record compacts while a running record is preserved",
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
			if settledBefore.SettledReceipt {
				t.Fatal("the settled record is a receipt before compaction")
			}
			if len(settledBefore.Traces) != 1 {
				t.Fatalf("traces = %v, want the recorded lineage compaction "+
					"must drop", settledBefore.Traces)
			}

			// Let the millisecond retention window pass; compaction compares the
			// durable evidence time against the real clock.
			time.Sleep(50 * time.Millisecond)

			result, err := scope.harness.backend.CleanupInvocationState(ctx)
			if err != nil {
				t.Fatalf("CleanupInvocationState: %v", err)
			}
			want := brokernats.StateCleanup{
				Scanned: 2, Compacted: 1, Retained: 0, Preserved: 1,
			}
			if result != want {
				t.Fatalf("CleanupInvocationState = %+v, want %+v", result, want)
			}

			after := scope.records(t)
			if len(after) != len(before) {
				t.Fatalf("compaction changed the key set: %v -> %v — Relay "+
					"never deletes these keys", recordKeysOf(before),
					recordKeysOf(after))
			}
			var rewritten []string
			for key, raw := range before {
				if !bytes.Equal(after[key], raw) {
					rewritten = append(rewritten, key)
				}
			}
			if len(rewritten) != 1 || rewritten[0] != settledKey {
				t.Fatalf("compacted records = %v, want exactly the settled "+
					"delivery %q; every other record stays byte-identical",
					rewritten, settledKey)
			}

			receipt, ok := func() (observedStateRecord, bool) {
				var record observedStateRecord
				err := json.Unmarshal(after[settledKey], &record)
				return record, err == nil
			}()
			if !ok {
				t.Fatalf("decode receipt: %s", after[settledKey])
			}
			if !receipt.SettledReceipt || !receipt.SettlementAuthorized ||
				receipt.AckEvidence == nil || receipt.AckIntent == nil {
				t.Fatalf("receipt = %+v, want a settlement-authorized receipt "+
					"that keeps its acknowledgment intent and evidence", receipt)
			}
			if len(receipt.Traces) != 0 {
				t.Fatalf("receipt kept trace lineages: %v", receipt.Traces)
			}
			entry, ok := receipt.Invocations[settledInvocation]
			if !ok || entry.Phase != "complete" || entry.Token != "" ||
				entry.DeadlineMillis != 0 {
				t.Fatalf("terminal marker = %+v (%v), want a compact complete "+
					"marker without claim token or deadline", entry, ok)
			}

			// Stale transitions against the receipt must fail closed.
			staleState, err := scope.harness.backend.InvocationState(
				ctx, message, scope.harness.log)
			if err != nil {
				t.Fatalf("InvocationState (stale): %v", err)
			}
			started, staleClaim, wait, err := staleState.TryStart(
				settledInvocation, resilienceHorizon)
			if err != nil || started || wait != 0 {
				t.Fatalf("TryStart after compaction = (started %v, claim %+v, "+
					"wait %s, err %v), want no claim", started, staleClaim, wait,
					err)
			}
			if classified, err := staleState.ClaimClassification(); err != nil ||
				classified {
				t.Fatalf("ClaimClassification after compaction = (%v, %v), want "+
					"a spent claim", classified, err)
			}
			repeat, err := scope.harness.backend.SettleDelivery(
				ctx, message, scope.store)
			if err != nil || !repeat.Acknowledged ||
				repeat.Evidence != brokernats.SettlementEvidenceRecord {
				t.Fatalf("stale SettleDelivery = (%+v, %v), want resolution from "+
					"the receipt's recorded evidence", repeat, err)
			}
			if !bytes.Equal(scope.records(t)[settledKey], after[settledKey]) {
				t.Fatal("the stale handle rewrote the settlement receipt")
			}

			scope.requireDisposition(t, identity, delivery.Settled)
		})

	t.Run("settled record inside the retention window is retained",
		func(t *testing.T) {
			retention := time.Hour
			scope := newConsumeScope(t, func(cfg *brokernats.Config) {
				cfg.InvocationRetention = &retention
			})
			ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
			defer cancel()

			identity, _ := scope.settleOneDelivery(t, ctx, "billing/retain.run")
			before := scope.records(t)

			result, err := scope.harness.backend.CleanupInvocationState(ctx)
			if err != nil {
				t.Fatalf("CleanupInvocationState: %v", err)
			}
			want := brokernats.StateCleanup{
				Scanned: 1, Compacted: 0, Retained: 1, Preserved: 0,
			}
			if result != want {
				t.Fatalf("CleanupInvocationState = %+v, want %+v", result, want)
			}
			after := scope.records(t)
			if len(after) != len(before) {
				t.Fatal("retention changed the key set")
			}
			for key, raw := range before {
				if !bytes.Equal(after[key], raw) {
					t.Fatalf("record %q was rewritten inside the retention "+
						"window", key)
				}
			}
			scope.requireDisposition(t, identity, delivery.Settled)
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
		if !result.Disabled || result.Scanned != 0 || result.Compacted != 0 {
			t.Fatalf("disabled cleanup = %+v, want an explicit no-scan result",
				result)
		}
	})
}
