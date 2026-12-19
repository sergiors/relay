//go:build integration && nats

package nats_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/testutil"
)

// This file pins terminal invocation-state expiry against the REAL JetStream
// key-value bucket: an expired, settled, evidenced record is removed with a
// conditional delete, every record that is not provably eligible is preserved
// byte-for-byte, pending state stays durable indefinitely, and the post-expiry
// behavior matches Redis: stale handles observe an absent record and dead-letter
// reconciliation reports Unknown rather than a stronger post-expiry guarantee.

const traceLineage = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func cleanupCountsEqual(got, want brokernats.StateCleanup) bool {
	got.EnumerationDuration = 0
	got.RecordReadDuration = 0
	got.RecordDeleteDuration = 0
	got.MarkerPurgeDuration = 0
	want.EnumerationDuration = 0
	want.RecordReadDuration = 0
	want.RecordDeleteDuration = 0
	want.MarkerPurgeDuration = 0
	return got == want
}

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
			if !cleanupCountsEqual(result, want) {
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

			// The next pass reclaims the deletion marker with an exact subject
			// purge while the preserved running record stays byte-identical.
			second, err := scope.harness.backend.CleanupInvocationState(ctx)
			if err != nil {
				t.Fatalf("CleanupInvocationState (marker): %v", err)
			}
			wantSecond := brokernats.StateCleanup{
				Scanned: 1, Deleted: 0, Retained: 0, Preserved: 1, Purged: 1,
			}
			if !cleanupCountsEqual(second, wantSecond) {
				t.Fatalf("CleanupInvocationState (marker) = %+v, want %+v",
					second, wantSecond)
			}
			afterMarker := scope.records(t)
			if len(afterMarker) != 1 ||
				!bytes.Equal(afterMarker[runningKey], runningBefore) {
				t.Fatalf("marker purge changed preserved records: keys=%v",
					recordKeysOf(afterMarker))
			}
			if info := consumeKVStreamInfo(t, scope); info.State.Msgs != 1 {
				t.Fatalf("backing stream msgs after marker purge = %d, want 1 "+
					"(only the preserved record)", info.State.Msgs)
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
			if !cleanupCountsEqual(result, want) {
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

	t.Run("marker purge keeps newer revisions and other subjects on the server",
		func(t *testing.T) {
			retention := time.Millisecond
			scope := newCleanupScopeWithHistory(t, 2, func(cfg *brokernats.Config) {
				cfg.InvocationRetention = &retention
			})
			ctx, cancel := context.WithTimeout(t.Context(), 2*operationTimeout)
			defer cancel()

			const settledInvocation = "billing/newer.run"
			_, settledMessage := scope.settleOneDelivery(t, ctx, settledInvocation)
			runningIdentity := scope.publishEvent(t, `{"cleanup":"running"}`)
			running, err := scope.harness.backend.InvocationState(
				ctx, brokernats.TransportMessage{Identity: runningIdentity},
				scope.harness.log)
			if err != nil {
				t.Fatalf("InvocationState (running): %v", err)
			}
			started, _, _, err := running.TryStart("jobs/report.run", time.Hour)
			if err != nil || !started {
				t.Fatalf("TryStart (running) = (%v, %v), want started",
					started, err)
			}

			legacyKey := "inv.v1." + "6576656e7473" + "." + "72656c6179" + ".1"
			if _, err := scope.kv.Put(ctx, legacyKey, []byte("legacy")); err != nil {
				t.Fatalf("plant legacy record: %v", err)
			}
			if err := scope.kv.Delete(ctx, legacyKey); err != nil {
				t.Fatalf("delete planted legacy record: %v", err)
			}

			before := scope.records(t)
			settledKey, _ := locateSettledKey(t, before)
			runningKey := ""
			for key := range before {
				if key != settledKey {
					runningKey = key
				}
			}
			runningBefore := before[runningKey]
			infoBefore := consumeKVStreamInfo(t, scope)
			legacyHistoryBefore, err := scope.kv.History(ctx, legacyKey)
			if err != nil {
				t.Fatalf("legacy key history before cleanup: %v", err)
			}

			time.Sleep(50 * time.Millisecond)
			first, err := scope.harness.backend.CleanupInvocationState(ctx)
			if err != nil {
				t.Fatalf("CleanupInvocationState (expired): %v", err)
			}
			if first.Deleted != 1 || first.Purged != 0 {
				t.Fatalf("CleanupInvocationState (expired) = %+v, want one "+
					"record deleted and no marker purged in the same snapshot",
					first)
			}

			// A stale handle recreates the delivery at the same key and a newer
			// sequence. The older delete marker and the new revision coexist.
			stale, err := scope.harness.backend.InvocationState(
				ctx, settledMessage, scope.harness.log)
			if err != nil {
				t.Fatalf("InvocationState (stale): %v", err)
			}
			started, _, _, err = stale.TryStart(settledInvocation, time.Hour)
			if err != nil || !started {
				t.Fatalf("TryStart (fresh revision) = (%v, %v), want started",
					started, err)
			}
			withNewer := scope.records(t)
			newerBefore := append([]byte(nil), withNewer[settledKey]...)
			if len(newerBefore) == 0 {
				t.Fatalf("record keys = %v, want the recreated record",
					recordKeysOf(withNewer))
			}
			beforeHistory, err := scope.kv.History(ctx, settledKey)
			if err != nil {
				t.Fatalf("record history before marker purge: %v", err)
			}
			if len(beforeHistory) != 2 ||
				beforeHistory[0].Operation() != jetstream.KeyValueDelete ||
				beforeHistory[1].Operation() != jetstream.KeyValuePut {
				t.Fatalf("record history before marker purge = %+v, want the "+
					"delete marker followed by the newer revision", beforeHistory)
			}

			second, err := scope.harness.backend.CleanupInvocationState(ctx)
			if err != nil {
				t.Fatalf("CleanupInvocationState (marker purge): %v", err)
			}
			if second.Purged != 1 || second.Deleted != 0 {
				t.Fatalf("CleanupInvocationState (marker purge) = %+v, want only "+
					"the deletion marker purged", second)
			}
			after := scope.records(t)
			if !bytes.Equal(after[settledKey], newerBefore) {
				t.Fatal("marker purge removed or rewrote the newer revision")
			}
			if !bytes.Equal(after[runningKey], runningBefore) {
				t.Fatal("marker purge rewrote the other live record")
			}
			afterHistory, err := scope.kv.History(ctx, settledKey)
			if err != nil {
				t.Fatalf("record history after marker purge: %v", err)
			}
			if len(afterHistory) != 1 ||
				afterHistory[0].Operation() != jetstream.KeyValuePut ||
				!bytes.Equal(afterHistory[0].Value(), newerBefore) {
				t.Fatalf("record history after marker purge = %+v, want only the "+
					"newer revision", afterHistory)
			}
			legacyHistoryAfter, err := scope.kv.History(ctx, legacyKey)
			if err != nil {
				t.Fatalf("legacy key history after cleanup: %v", err)
			}
			if len(legacyHistoryAfter) != len(legacyHistoryBefore) {
				t.Fatalf("legacy key history length = %d after cleanup, want "+
					"untouched %d", len(legacyHistoryAfter),
					len(legacyHistoryBefore))
			}
			for i := range legacyHistoryAfter {
				if legacyHistoryAfter[i].Revision() !=
					legacyHistoryBefore[i].Revision() ||
					legacyHistoryAfter[i].Operation() !=
						legacyHistoryBefore[i].Operation() {
					t.Fatalf("legacy key history entry %d changed by cleanup",
						i)
				}
			}
			infoAfter := consumeKVStreamInfo(t, scope)
			if !infoAfter.Created.Equal(infoBefore.Created) ||
				!reflect.DeepEqual(infoAfter.Config, infoBefore.Config) {
				t.Fatal("cleanup mutated the invocation-state stream config")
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

func consumeKVStreamInfo(t *testing.T, scope *consumeScope) *jetstream.StreamInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	stream, err := scope.harness.admin.js.Stream(ctx, "KV_"+scope.bucket)
	if err != nil {
		t.Fatalf("backing stream KV_%s: %v", scope.bucket, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("backing stream KV_%s info: %v", scope.bucket, err)
	}
	return info
}

func newCleanupScopeWithHistory(
	t *testing.T, history uint8, tweak func(*brokernats.Config),
) *consumeScope {
	t.Helper()
	adm := requireAdmin(t)
	bucket := uniqueName(t, "relay_state")
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	kv, err := adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: bucket, Storage: jetstream.FileStorage, History: history,
	})
	if err != nil {
		t.Fatalf("CreateKeyValue %s: %v", bucket, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = adm.js.DeleteKeyValue(ctx, bucket)
	})
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = bucket
		if tweak != nil {
			tweak(cfg)
		}
	})
	h.ensureGroup()
	store := testutil.OpenState(t, testutil.NewStateDSN(t))
	consumer := newTransportConsumer(t, h.backend, broker.ConsumerConfig{
		Log:           h.log,
		MaxEventBytes: 1 << 20,
		DLQStore:      store,
	})
	return &consumeScope{
		harness: h, store: store, bucket: bucket, kv: kv, consumer: consumer,
	}
}

// kvRevisionSnapshot pins one persisted key-value revision — sequence,
// operation, and bytes — so a scenario can prove cleanup left it untouched or
// reclaimed it completely.
type kvRevisionSnapshot struct {
	revision uint64
	op       jetstream.KeyValueOp
	value    []byte
}

// snapshotHistory reads every persisted revision of key, deletion markers
// included, and fails when the key has no persisted history at all.
func snapshotHistory(
	t *testing.T, kv jetstream.KeyValue, key string,
) []kvRevisionSnapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	entries, err := kv.History(ctx, key)
	if err != nil {
		t.Fatalf("history of %s: %v", key, err)
	}
	snapshot := make([]kvRevisionSnapshot, len(entries))
	for i, entry := range entries {
		snapshot[i] = kvRevisionSnapshot{
			revision: entry.Revision(),
			op:       entry.Operation(),
			value:    append([]byte(nil), entry.Value()...),
		}
	}
	return snapshot
}

// requireHistoryUnchanged pins a namespace key byte-for-byte across a cleanup
// pass: the same revisions, operations, and values.
func requireHistoryUnchanged(
	t *testing.T, key string, before, after []kvRevisionSnapshot,
) {
	t.Helper()
	if len(after) != len(before) {
		t.Fatalf("history of %s = %d revisions after cleanup, want the "+
			"untouched %d", key, len(after), len(before))
	}
	for i := range before {
		if after[i].revision != before[i].revision ||
			after[i].op != before[i].op ||
			!bytes.Equal(after[i].value, before[i].value) {
			t.Fatalf("history of %s changed at entry %d: got revision %d "+
				"(%s), want revision %d (%s)", key, i, after[i].revision,
				after[i].op, before[i].revision, before[i].op)
		}
	}
}

// revisionsOf extracts the stream sequences a history snapshot recorded.
func revisionsOf(snapshots []kvRevisionSnapshot) []uint64 {
	revisions := make([]uint64, len(snapshots))
	for i, snapshot := range snapshots {
		revisions[i] = snapshot.revision
	}
	return revisions
}

// plantExpiryMarker deletes a settled record the way an earlier cleanup pass
// or an older Relay version would: a conditional delete that leaves the
// deletion marker persisted behind it. It returns every revision of the key
// that marker reclamation must eventually reclaim.
func plantExpiryMarker(
	t *testing.T, kv jetstream.KeyValue, key string,
) []uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	before := snapshotHistory(t, kv, key)
	latest := before[len(before)-1]
	if err := kv.Delete(ctx, key, jetstream.LastRevision(latest.revision)); err != nil {
		t.Fatalf("plant deletion marker on %s: %v", key, err)
	}
	after := snapshotHistory(t, kv, key)
	if marker := after[len(after)-1]; marker.op != jetstream.KeyValueDelete {
		t.Fatalf("history of %s after the planted delete ends in %s at "+
			"revision %d, want a deletion marker", key, marker.op,
			marker.revision)
	}
	seen := make(map[uint64]struct{}, len(before)+len(after))
	revisions := make([]uint64, 0, len(before)+len(after))
	for _, snapshots := range [][]kvRevisionSnapshot{before, after} {
		for _, snapshot := range snapshots {
			if _, duplicate := seen[snapshot.revision]; duplicate {
				continue
			}
			seen[snapshot.revision] = struct{}{}
			revisions = append(revisions, snapshot.revision)
		}
	}
	return revisions
}

// requireKeySwept pins marker reclamation: the record is absent, the deletion
// marker is gone, and no persisted prior revision of the key is reachable.
func requireKeySwept(
	t *testing.T, kv jetstream.KeyValue, key string, revisions []uint64,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := kv.History(ctx, key); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("history of reclaimed key %s = %v, want no persisted "+
			"revisions", key, err)
	}
	if _, err := kv.Get(ctx, key); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("read of reclaimed key %s = %v, want an absent record",
			key, err)
	}
	for _, revision := range revisions {
		if _, err := kv.GetRevision(ctx, key, revision); !errors.Is(
			err, jetstream.ErrKeyNotFound) {
			t.Fatalf("prior revision %d of reclaimed key %s is reachable "+
				"again: %v", revision, key, err)
		}
	}
}

// requireCleanupQuiescence runs bounded full passes until one reports neither
// a deletion nor a marker purge, so bucket assertions observe the converged
// state regardless of which racing or interrupted pass did the work. A
// deletion made by one pass exposes its marker only to a later pass's stream
// snapshot, so quiescence can legitimately need a few passes.
func requireCleanupQuiescence(
	t *testing.T, backend *brokernats.Backend, ctx context.Context,
) {
	t.Helper()
	last := brokernats.StateCleanup{}
	for pass := 1; pass <= 4; pass++ {
		result, err := backend.CleanupInvocationState(ctx)
		if err != nil {
			t.Fatalf("cleanup pass %d: %v", pass, err)
		}
		last = result
		if result.Deleted == 0 && result.Purged == 0 {
			return
		}
	}
	t.Fatalf("cleanup did not quiesce within four passes, last pass = %+v",
		last)
}

// TestCleanupInvocationStateMarkerReclamationOverRealKV pins marker
// reclamation across passes against the real JetStream backing stream:
// markers that predate the first pass are swept with their persisted prior
// revisions, concurrent cleanup callers over one bucket stay error-free and
// converge, and an interrupted pass never corrupts state and recovers on
// retry. Every scenario runs over a bucket whose per-key history is above
// one, so prior revisions actually persist behind each deletion marker.
func TestCleanupInvocationStateMarkerReclamationOverRealKV(t *testing.T) {
	// Given a bucket with per-key history above one, a foreign-namespace key
	// written before any Relay state, a settled expired record, a
	// claim-protected record, and a deletion marker planted before this
	// process's first cleanup pass ever runs.
	t.Run("markers persisted before the first pass are swept", func(t *testing.T) {
		retention := time.Millisecond
		scope := newCleanupScopeWithHistory(t, 3, func(cfg *brokernats.Config) {
			cfg.InvocationRetention = &retention
		})
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()

		foreignKey := "operator.audit.entry"
		if _, err := scope.kv.Put(ctx, foreignKey,
			[]byte(`{"namespace":"operator"}`)); err != nil {
			t.Fatalf("plant foreign key: %v", err)
		}
		if _, err := scope.kv.Put(ctx, foreignKey,
			[]byte(`{"namespace":"operator","revision":2}`)); err != nil {
			t.Fatalf("update foreign key: %v", err)
		}
		foreignBefore := snapshotHistory(t, scope.kv, foreignKey)

		scope.settleOneDelivery(t, ctx, "billing/preexisting.run")
		runningIdentity := scope.publishEvent(t, `{"cleanup":"running"}`)
		running, err := scope.harness.backend.InvocationState(
			ctx, brokernats.TransportMessage{Identity: runningIdentity},
			scope.harness.log)
		if err != nil {
			t.Fatalf("InvocationState (running): %v", err)
		}
		started, _, _, err := running.TryStart(
			"jobs/report.run", resilienceHorizon)
		if err != nil || !started {
			t.Fatalf("TryStart (running) = (%v, %v), want an active "+
				"claim-protected record", started, err)
		}

		records := scope.records(t)
		settledKey, _ := locateSettledKey(t, records)
		runningKey := ""
		for key := range records {
			if key != settledKey && key != foreignKey {
				runningKey = key
			}
		}
		runningBefore := records[runningKey]
		settledBefore := snapshotHistory(t, scope.kv, settledKey)
		if len(settledBefore) < 2 {
			t.Fatalf("persisted history of %s = %d revisions, want bucket "+
				"history above one", settledKey, len(settledBefore))
		}

		// Let the millisecond retention window pass, then leave exactly the
		// state an earlier pass would: marker plus persisted prior revisions.
		time.Sleep(50 * time.Millisecond)
		markerRevisions := plantExpiryMarker(t, scope.kv, settledKey)

		// When the first cleanup pass this backend ever runs scans the bucket.
		result, err := scope.harness.backend.CleanupInvocationState(ctx)
		if err != nil {
			t.Fatalf("CleanupInvocationState: %v", err)
		}
		want := brokernats.StateCleanup{
			Scanned: 2, Deleted: 0, Retained: 0, Preserved: 2, Purged: 1,
		}
		if !cleanupCountsEqual(result, want) {
			t.Fatalf("CleanupInvocationState = %+v, want %+v", result, want)
		}

		// Then the pre-existing marker and every prior revision are gone,
		// nothing reappears, and every foreign or live record is untouched.
		requireKeySwept(t, scope.kv, settledKey, markerRevisions)
		after := scope.records(t)
		delete(after, foreignKey)
		if len(after) != 1 || !bytes.Equal(after[runningKey], runningBefore) {
			t.Fatalf("marker sweep changed preserved records: keys=%v",
				recordKeysOf(after))
		}
		requireHistoryUnchanged(t, foreignKey, foreignBefore,
			snapshotHistory(t, scope.kv, foreignKey))
		if info := consumeKVStreamInfo(t, scope); info.State.Msgs != 3 {
			t.Fatalf("backing stream msgs after sweep = %d, want 3 (two "+
				"foreign revisions, one preserved record)", info.State.Msgs)
		}
	})

	// Given two settled expired records, a claim-protected record, and a
	// foreign key over one bucket bound by two independent backends.
	t.Run("concurrent cleanup callers converge without errors", func(t *testing.T) {
		retention := time.Millisecond
		scope := newCleanupScopeWithHistory(t, 3, func(cfg *brokernats.Config) {
			cfg.InvocationRetention = &retention
		})
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()

		foreignKey := "operator.audit.entry"
		if _, err := scope.kv.Put(ctx, foreignKey,
			[]byte(`{"namespace":"operator"}`)); err != nil {
			t.Fatalf("plant foreign key: %v", err)
		}
		foreignBefore := snapshotHistory(t, scope.kv, foreignKey)

		scope.settleOneDelivery(t, ctx, "billing/concurrent_a.run")
		firstRecords := scope.records(t)
		firstKey := ""
		for key := range firstRecords {
			if key != foreignKey {
				firstKey = key
			}
		}
		if firstKey == "" {
			t.Fatalf("record keys = %v, want the first settled delivery",
				recordKeysOf(firstRecords))
		}

		scope.settleOneDelivery(t, ctx, "billing/concurrent_b.run")
		secondRecords := scope.records(t)
		secondKey := ""
		for key := range secondRecords {
			if key != foreignKey && key != firstKey {
				secondKey = key
			}
		}
		if secondKey == "" {
			t.Fatalf("record keys = %v, want the second settled delivery",
				recordKeysOf(secondRecords))
		}
		firstRevisions := revisionsOf(snapshotHistory(t, scope.kv, firstKey))
		secondRevisions := revisionsOf(snapshotHistory(t, scope.kv, secondKey))

		runningIdentity := scope.publishEvent(t, `{"cleanup":"running"}`)
		running, err := scope.harness.backend.InvocationState(
			ctx, brokernats.TransportMessage{Identity: runningIdentity},
			scope.harness.log)
		if err != nil {
			t.Fatalf("InvocationState (running): %v", err)
		}
		started, _, _, err := running.TryStart(
			"jobs/report.run", resilienceHorizon)
		if err != nil || !started {
			t.Fatalf("TryStart (running) = (%v, %v), want an active "+
				"claim-protected record", started, err)
		}
		allRecords := scope.records(t)
		runningKey := ""
		for key := range allRecords {
			if key != foreignKey && key != firstKey && key != secondKey {
				runningKey = key
			}
		}
		if runningKey == "" {
			t.Fatalf("record keys = %v, want the claim-protected record",
				recordKeysOf(allRecords))
		}
		runningBefore := allRecords[runningKey]

		time.Sleep(50 * time.Millisecond)

		// When four cleanup callers — two per bound backend — run at once.
		restarted := scope.harness.restart()
		backends := []*brokernats.Backend{
			scope.harness.backend, restarted,
			scope.harness.backend, restarted,
		}
		errs := make([]error, len(backends))
		var wg sync.WaitGroup
		for i := range backends {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, errs[i] = backends[i].CleanupInvocationState(ctx)
			}(i)
		}
		wg.Wait()

		// Then every caller succeeds: conflicts and already-reclaimed markers
		// are absorbed instead of surfacing as failures.
		for i, err := range errs {
			if err != nil {
				t.Errorf("concurrent cleanup caller %d = %v, want success",
					i, err)
			}
		}

		// Later passes converge the bucket no matter which caller won each
		// record or marker.
		requireCleanupQuiescence(t, scope.harness.backend, ctx)
		requireKeySwept(t, scope.kv, firstKey, firstRevisions)
		requireKeySwept(t, scope.kv, secondKey, secondRevisions)
		after := scope.records(t)
		delete(after, foreignKey)
		if len(after) != 1 || !bytes.Equal(after[runningKey], runningBefore) {
			t.Fatalf("concurrent cleanup changed preserved records: keys=%v",
				recordKeysOf(after))
		}
		requireHistoryUnchanged(t, foreignKey, foreignBefore,
			snapshotHistory(t, scope.kv, foreignKey))
		if info := consumeKVStreamInfo(t, scope); info.State.Msgs != 2 {
			t.Fatalf("backing stream msgs after convergence = %d, want 2 "+
				"(one foreign revision, one preserved record)",
				info.State.Msgs)
		}
	})

	// Given a settled expired record, a marker planted before this process,
	// and a claim-protected record; when the first pass is interrupted
	// mid-flight by its context deadline.
	t.Run("an interrupted pass recovers on retry", func(t *testing.T) {
		retention := time.Millisecond
		scope := newCleanupScopeWithHistory(t, 3, func(cfg *brokernats.Config) {
			cfg.InvocationRetention = &retention
		})
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()

		scope.settleOneDelivery(t, ctx, "billing/interrupted.run")
		firstRecords := scope.records(t)
		if len(firstRecords) != 1 {
			t.Fatalf("record keys = %v, want the first settled delivery",
				recordKeysOf(firstRecords))
		}
		expiringKey := recordKeysOf(firstRecords)[0]
		expiringRevisions := revisionsOf(
			snapshotHistory(t, scope.kv, expiringKey))

		scope.settleOneDelivery(t, ctx, "billing/preplanted.run")
		secondRecords := scope.records(t)
		plantedKey := ""
		for key := range secondRecords {
			if key != expiringKey {
				plantedKey = key
			}
		}
		if plantedKey == "" {
			t.Fatalf("record keys = %v, want the second settled delivery",
				recordKeysOf(secondRecords))
		}

		runningIdentity := scope.publishEvent(t, `{"cleanup":"running"}`)
		running, err := scope.harness.backend.InvocationState(
			ctx, brokernats.TransportMessage{Identity: runningIdentity},
			scope.harness.log)
		if err != nil {
			t.Fatalf("InvocationState (running): %v", err)
		}
		started, _, _, err := running.TryStart(
			"jobs/report.run", resilienceHorizon)
		if err != nil || !started {
			t.Fatalf("TryStart (running) = (%v, %v), want an active "+
				"claim-protected record", started, err)
		}
		allRecords := scope.records(t)
		runningKey := ""
		for key := range allRecords {
			if key != expiringKey && key != plantedKey {
				runningKey = key
			}
		}
		if runningKey == "" {
			t.Fatalf("record keys = %v, want the claim-protected record",
				recordKeysOf(allRecords))
		}
		runningBefore := allRecords[runningKey]

		time.Sleep(50 * time.Millisecond)
		plantedRevisions := plantExpiryMarker(t, scope.kv, plantedKey)

		interruptedCtx, interrupt := context.WithTimeout(
			t.Context(), 5*time.Millisecond)
		_, err = scope.harness.backend.CleanupInvocationState(interruptedCtx)
		interrupt()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) &&
			!errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted cleanup = %v, want completion or context "+
				"cancellation", err)
		}

		// Then the interruption preserved live state: the claim-protected
		// record is byte-identical whether or not the pass got further.
		afterInterrupt := scope.records(t)
		if !bytes.Equal(afterInterrupt[runningKey], runningBefore) {
			t.Fatal("the interrupted pass altered the preserved record")
		}

		// Retries converge: both settled records lose every persisted
		// revision, the pre-planted marker is swept, and only the
		// claim-protected record remains.
		requireCleanupQuiescence(t, scope.harness.backend, ctx)
		requireKeySwept(t, scope.kv, expiringKey, expiringRevisions)
		requireKeySwept(t, scope.kv, plantedKey, plantedRevisions)
		after := scope.records(t)
		if len(after) != 1 || !bytes.Equal(after[runningKey], runningBefore) {
			t.Fatalf("recovery changed preserved records: keys=%v",
				recordKeysOf(after))
		}
		if info := consumeKVStreamInfo(t, scope); info.State.Msgs != 1 {
			t.Fatalf("backing stream msgs after recovery = %d, want 1 "+
				"(only the preserved record)", info.State.Msgs)
		}
	})
}
