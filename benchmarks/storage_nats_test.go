//go:build benchmark

package benchmarks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

type natsStorageEnv struct {
	backend    *brokernats.Backend
	js         jetstream.JetStream
	stream     string
	subject    string
	durable    string
	bucket     string
	streamInfo jetstream.Stream
	kvStream   jetstream.Stream
	kv         jetstream.KeyValue
	retention  time.Duration
}

func newNATSStorageEnv(
	t *testing.T, uri string, retention time.Duration,
) *natsStorageEnv {
	t.Helper()
	resources := newNATSTestResources(
		t, uri, "relay-storage-benchmark", &retention, true)
	return &natsStorageEnv{
		backend: resources.backend, js: resources.js,
		stream: resources.stream, subject: resources.subject,
		durable: resources.durable, bucket: resources.bucket,
		streamInfo: resources.streamHandle, kvStream: resources.kvStream,
		kv: resources.kv, retention: retention,
	}
}

func natsStorageScenario(
	t *testing.T, uri string, size int,
) storageScenarioResult {
	t.Helper()
	env := newNATSStorageEnv(t, uri, storageRetention)
	store := newStorageDLQStore()

	res := storageScenarioResult{broker: "nats", size: size}
	res = runStorageCycles(t, res, func(cycle int) storageCycleResult {
		return natsStorageCycle(t, env, store, size, cycle)
	})
	if saves, marks := store.counts(); saves != 0 || marks != 0 {
		t.Fatalf("unmatched storage workload touched the DLQ store: "+
			"saves=%d marks=%d", saves, marks)
	}
	return res
}

func natsStorageCycle(
	t *testing.T,
	env *natsStorageEnv,
	store *storageDLQStore,
	size, cycle int,
) storageCycleResult {
	t.Helper()

	beforeCtx, beforeCancel := context.WithTimeout(
		context.Background(), 5*time.Minute)
	kvBefore := scanNATSKV(t, beforeCtx, env.kv, env.kvStream, false)
	beforeCancel()
	if kvBefore.Live != 0 {
		t.Fatalf("cycle %d started with %d live KV records, want 0",
			cycle, kvBefore.Live)
	}

	pubDur := publishNATSStorageBatch(t, env.js, env.subject, size)

	meters := metrics.New()
	handler := &unmatchedHandler{meters: meters}
	consumer := env.backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          env.durable,
		Log:               testutil.DiscardLogger(),
		Metrics:           meters,
		MaxBufferedEvents: baselineBuffer,
		MaxEventBytes:     maxEventBytes,
		DLQStore:          store,
	})
	handler.prepare(int64(size))
	recvBefore := meters.Counter(metrics.MetricEventsReceived)
	unmatchedBefore := meters.Counter(metrics.MetricEventsUnmatched)

	consumeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Consume(consumeCtx, handler.handle) }()

	settleDur, settledAt, timedOut, info, err := waitNATSStorageSettled(
		t, env, handler, size)
	if timedOut {
		cancel()
		joinConsumer(t, done)
		t.Fatalf("nats settle timeout: calls=%d pending=%v ackPending=%v err=%v",
			handler.calls.Load(), infoPending(info), infoAckPending(info), err)
	}
	cancel()
	joinConsumer(t, done)
	requireCleanDispatch(t, handler, meters, size, recvBefore, unmatchedBefore)

	sourceInfo, err := env.streamInfo.Info(context.Background())
	if err != nil {
		t.Fatalf("source stream info after settlement: %v", err)
	}

	afterCtx, afterCancel := context.WithTimeout(
		context.Background(), 10*time.Minute)
	kvAfterSettle := scanNATSKV(t, afterCtx, env.kv, env.kvStream, false)
	afterCancel()
	wantSettleMsgs := uint64(size)
	if kvAfterSettle.Live != size {
		t.Fatalf("after settle live KV records = %d, want %d",
			kvAfterSettle.Live, size)
	}
	if kvAfterSettle.Terminal != size {
		t.Fatalf("after settle terminal evidenced records = %d, want %d",
			kvAfterSettle.Terminal, size)
	}
	if kvAfterSettle.BackingMsgs != wantSettleMsgs {
		t.Fatalf("after settle backing stream msgs = %d, want %d (cycle %d)",
			kvAfterSettle.BackingMsgs, wantSettleMsgs, cycle)
	}
	if sourceInfo.State.Msgs != 0 {
		t.Fatalf("source stream retains %d messages after settlement, want 0",
			sourceInfo.State.Msgs)
	}

	if err := sleepUntil(context.Background(),
		settledAt.Add(env.retention+200*time.Millisecond)); err != nil {
		t.Fatalf("wait for accelerated retention: %v", err)
	}
	retentionWait := time.Since(settledAt)

	cycleMetrics := &natsCycleMetrics{
		retentionWait:          retentionWait,
		sourceMsgsAfterSettle:  sourceInfo.State.Msgs,
		sourceBytesAfterSettle: sourceInfo.State.Bytes,
		kvBefore:               kvBefore,
		kvAfterSettle:          kvAfterSettle,
		physicalDiskBytes:      -1,
	}
	runNATSCleanup(t, env, size, cycleMetrics)

	postCtx, postCancel := context.WithTimeout(
		context.Background(), 10*time.Minute)
	kvAfterCleanup := scanNATSKV(t, postCtx, env.kv, env.kvStream, false)
	postCancel()
	cycleMetrics.kvAfterCleanup = kvAfterCleanup
	if kvAfterCleanup.Live != 0 {
		t.Fatalf("after cleanup live KV records = %d, want 0; keys=%v",
			kvAfterCleanup.Live, kvAfterCleanup.Records)
	}
	if kvAfterCleanup.BackingMsgs != 0 {
		t.Fatalf("after cleanup backing stream msgs = %d, want 0 "+
			"(records and deletion markers reclaimed)",
			kvAfterCleanup.BackingMsgs)
	}
	if kvAfterCleanup.DerivedDeleteMarkers != 0 {
		t.Fatalf("derived deletion markers = %d, want 0",
			kvAfterCleanup.DerivedDeleteMarkers)
	}
	historyCount, lastOps := natsSampleHistory(t, env.kv, kvAfterSettle.SampleKey)
	cycleMetrics.sampleHistory = historyCount
	cycleMetrics.sampleHistoryLastOps = lastOps

	return storageCycleResult{
		broker: "nats", size: size, cycle: cycle,
		publishDur: pubDur, settleDur: settleDur,
		settleRate: rate(size, settleDur),
		nats:       cycleMetrics,
	}
}

func publishNATSStorageBatch(
	t *testing.T, js jetstream.JetStream, subject string, size int,
) time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout(size))
	defer cancel()
	start := time.Now()
	for i := 0; i < size; i++ {
		if _, err := js.Publish(ctx, subject, []byte(storagePayload)); err != nil {
			t.Fatalf("publish %d/%d: %v", i+1, size, err)
		}
	}
	return time.Since(start)
}

func waitNATSStorageSettled(
	t *testing.T, env *natsStorageEnv, handler *unmatchedHandler, size int,
) (time.Duration, time.Time, bool, *jetstream.ConsumerInfo, error) {
	t.Helper()
	start := time.Now()
	deadline := time.Now().Add(settleTimeout(size))
	for {
		ictx, icancel := context.WithTimeout(context.Background(), 5*time.Second)
		streamHandle, err := env.streamInfo.Consumer(ictx, env.durable)
		var info *jetstream.ConsumerInfo
		if err == nil {
			info, err = streamHandle.Info(ictx)
		}
		icancel()
		if err == nil && info.NumPending == 0 && info.NumAckPending == 0 &&
			handler.calls.Load() == int64(size) {
			return time.Since(start), time.Now(), false, info, nil
		}
		if time.Now().After(deadline) {
			return 0, time.Time{}, true, info, err
		}
		time.Sleep(pollInterval)
	}
}

func runNATSCleanup(
	t *testing.T, env *natsStorageEnv, size int, m *natsCycleMetrics,
) {
	t.Helper()
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(),
		settleTimeout(size)*2)
	defer cleanupCancel()
	cleanupStart := time.Now()
	passes := 0
	var totals brokernats.StateCleanup
	var (
		terminalDur, tombstoneDur, combinedDur, idleDur time.Duration
		terminalPasses, tombstonePasses                 int
		combinedPasses, idlePasses                      int
		terminalEnumerationDur, tombstoneEnumerationDur time.Duration
		combinedEnumerationDur                          time.Duration
	)
	for {
		passes++
		passStart := time.Now()
		result, err := env.backend.CleanupInvocationState(cleanupCtx)
		passDur := time.Since(passStart)
		if err != nil {
			t.Fatalf("CleanupInvocationState pass %d: %v", passes, err)
		}
		totals.Scanned += result.Scanned
		totals.Deleted += result.Deleted
		totals.Retained += result.Retained
		totals.Preserved += result.Preserved
		totals.Purged += result.Purged
		totals.EnumerationDuration += result.EnumerationDuration
		totals.RecordReadDuration += result.RecordReadDuration
		totals.RecordDeleteDuration += result.RecordDeleteDuration
		totals.MarkerPurgeDuration += result.MarkerPurgeDuration
		switch {
		case result.Deleted > 0 && result.Purged > 0:
			combinedDur += passDur
			combinedPasses++
			combinedEnumerationDur += result.EnumerationDuration
		case result.Deleted > 0:
			terminalDur += passDur
			terminalPasses++
			terminalEnumerationDur += result.EnumerationDuration
		case result.Purged > 0:
			tombstoneDur += passDur
			tombstonePasses++
			tombstoneEnumerationDur += result.EnumerationDuration
		default:
			idleDur += passDur
			idlePasses++
		}
		if result.Deleted == 0 && result.Purged == 0 {
			break
		}
		if passes > size+16 {
			t.Fatalf("cleanup did not converge after %d passes", passes)
		}
	}
	cleanupDur := time.Since(cleanupStart)
	cleanupLoopOverhead := cleanupDur - terminalDur - tombstoneDur -
		combinedDur - idleDur
	if terminalPasses+tombstonePasses+combinedPasses+idlePasses != passes {
		t.Fatalf("cleanup pass classes = %d/%d/%d/%d, want %d total",
			terminalPasses, tombstonePasses, combinedPasses, idlePasses, passes)
	}
	if totals.Deleted != size {
		t.Fatalf("cleanup deleted %d records, want %d", totals.Deleted, size)
	}
	if totals.Retained != 0 || totals.Preserved != 0 {
		t.Fatalf("cleanup retained/preserved = %d/%d, want 0/0",
			totals.Retained, totals.Preserved)
	}
	if totals.Purged != size {
		t.Fatalf("cleanup purged %d deletion markers, want %d",
			totals.Purged, size)
	}

	m.cleanupDur = cleanupDur
	m.cleanupPasses = passes
	m.cleanupTerminalDur = terminalDur
	m.cleanupTerminalPasses = terminalPasses
	m.cleanupTombstoneDur = tombstoneDur
	m.cleanupTombstonePasses = tombstonePasses
	m.cleanupCombinedDur = combinedDur
	m.cleanupCombinedPasses = combinedPasses
	m.cleanupIdleDur = idleDur
	m.cleanupIdlePasses = idlePasses
	m.cleanupLoopOverhead = cleanupLoopOverhead
	m.cleanupEnumerationDur = totals.EnumerationDuration
	m.cleanupTerminalEnumerationDur = terminalEnumerationDur
	m.cleanupTombstoneEnumerationDur = tombstoneEnumerationDur
	m.cleanupCombinedEnumerationDur = combinedEnumerationDur
	m.cleanupRecordReadDur = totals.RecordReadDuration
	m.cleanupRecordDeleteDur = totals.RecordDeleteDuration
	m.cleanupMarkerPurgeDur = totals.MarkerPurgeDuration
	m.cleanup = totals
}

func infoPending(info *jetstream.ConsumerInfo) any {
	if info == nil {
		return "unknown"
	}
	return info.NumPending
}

func infoAckPending(info *jetstream.ConsumerInfo) any {
	if info == nil {
		return "unknown"
	}
	return info.NumAckPending
}

func scanNATSKV(
	t *testing.T,
	ctx context.Context,
	kv jetstream.KeyValue,
	kvStream jetstream.Stream,
	keepRecords bool,
) natsKVSample {
	t.Helper()
	var sample natsKVSample
	info, err := kvStream.Info(ctx)
	if err != nil {
		t.Fatalf("invocation-state stream info: %v", err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatalf("invocation-state bucket status: %v", err)
	}
	sample.BackingMsgs = info.State.Msgs
	sample.BackingBytes = info.State.Bytes
	sample.HistoryLimit = status.History()

	keys, err := kv.Keys(ctx)
	if err != nil && !errors.Is(err, jetstream.ErrNoKeysFound) {
		t.Fatalf("list invocation-state KV keys: %v", err)
	}
	if keepRecords {
		sample.Records = make(map[string]natsRecordSnapshot, len(keys))
	}
	if len(keys) > 0 {
		sample.SampleKey = keys[0]
	}
	for _, key := range keys {
		entry, err := kv.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			t.Fatalf("read invocation-state KV key %q: %v", key, err)
		}
		sample.Live++
		raw := append([]byte(nil), entry.Value()...)
		var record storageStateRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			sample.OtherLive++
			if keepRecords {
				sample.Records[key] = natsRecordSnapshot{Raw: raw}
			}
			continue
		}
		switch {
		case record.SettlementAuthorized && record.AckEvidence != nil:
			sample.Terminal++
		case record.SettlementAuthorized:
			sample.AuthorizedNoEvidence++
		case hasInvocationPhase(record, "complete", "exhausted"):
			sample.CompleteUnsettled++
		case hasInvocationPhase(record, "running", "failed"):
			sample.Protected++
		default:
			sample.OtherLive++
		}
		if keepRecords {
			sample.Records[key] = natsRecordSnapshot{Raw: raw, Record: record}
		}
	}
	if sample.BackingMsgs >= uint64(sample.Live) {
		sample.DerivedDeleteMarkers = sample.BackingMsgs - uint64(sample.Live)
	}
	return sample
}

func hasInvocationPhase(record storageStateRecord, phases ...string) bool {
	for _, inv := range record.Invocations {
		for _, phase := range phases {
			if inv.Phase == phase {
				return true
			}
		}
	}
	return false
}

func natsSampleHistory(
	t *testing.T, kv jetstream.KeyValue, key string,
) (int, string) {
	t.Helper()
	if key == "" {
		return 0, ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entries, err := kv.History(ctx, key)
	if err != nil {
		// History after a delete and marker purge is informational for the
		// benchmark; backing-stream counts and subject counts prove cleanup.
		return 0, fmt.Sprintf("history error: %v", err)
	}
	if len(entries) == 0 {
		return 0, ""
	}
	last := entries[len(entries)-1].Operation()
	return len(entries), last.String()
}

// ---------------------------------------------------------------------------
// NATS guard scenario
// ---------------------------------------------------------------------------

type natsStorageTransportConsumer interface {
	Acquire(ctx context.Context, limit int) ([]brokernats.TransportMessage, error)
}

func natsStorageGuard(t *testing.T, uri string) storageGuardResult {
	t.Helper()
	env := newNATSStorageEnv(t, uri, storageRetention)
	store := newStorageDLQStore()
	ctx := context.Background()

	publishOrder := []string{
		"protected", "unsettled", "unconfirmed", "not_expired",
	}
	publishNATSGuardMessages(t, env, publishOrder)
	messages := acquireNATSGuardMessages(t, env, store, len(publishOrder))
	byMode := mapNATSGuardMessagesByMode(t, messages, publishOrder)
	settledAt := prepareNATSGuardState(t, env, store, byMode)

	preCtx, preCancel := context.WithTimeout(context.Background(), 30*time.Second)
	before := scanNATSKV(t, preCtx, env.kv, env.kvStream, true)
	preCancel()
	if before.Live != 4 || before.Terminal != 1 ||
		before.AuthorizedNoEvidence != 1 || before.CompleteUnsettled != 1 ||
		before.Protected != 1 {
		t.Fatalf("guard snapshot before cleanup = %+v, want 4 live with "+
			"1 terminal, 1 authorized-no-evidence, 1 complete-unsettled, 1 protected",
			before)
	}
	keys := locateNATSGuardKeys(t, before)
	requireNATSGuardKeys(t, keys)

	firstCleanup, err := env.backend.CleanupInvocationState(ctx)
	if err != nil {
		t.Fatalf("CleanupInvocationState (immediate): %v", err)
	}
	requireCleanupCounts(t, "cleanup before retention", firstCleanup,
		brokernats.StateCleanup{Scanned: 4, Deleted: 0, Retained: 1, Preserved: 3})

	afterFirstCtx, afterFirstCancel := context.WithTimeout(
		context.Background(), 30*time.Second)
	afterFirst := scanNATSKV(t, afterFirstCtx, env.kv, env.kvStream, true)
	afterFirstCancel()
	for _, key := range natsGuardAllKeys(keys) {
		requireSameRecord(t, before, afterFirst, key, "cleanup before retention")
	}

	if err := sleepUntil(ctx,
		settledAt.Add(env.retention+200*time.Millisecond)); err != nil {
		t.Fatalf("wait for guard retention expiry: %v", err)
	}
	secondCleanup, err := env.backend.CleanupInvocationState(ctx)
	if err != nil {
		t.Fatalf("CleanupInvocationState (expired): %v", err)
	}
	requireCleanupCounts(t, "cleanup after retention", secondCleanup,
		brokernats.StateCleanup{Scanned: 4, Deleted: 1, Retained: 0, Preserved: 3})

	afterSecondCtx, afterSecondCancel := context.WithTimeout(
		context.Background(), 30*time.Second)
	afterSecond := scanNATSKV(t, afterSecondCtx, env.kv, env.kvStream, true)
	afterSecondCancel()
	if afterSecond.Live != 3 || afterSecond.BackingMsgs != 4 ||
		afterSecond.DerivedDeleteMarkers != 1 {
		t.Fatalf("after guard expiry = live %d msgs %d markers %d, want 3/4/1",
			afterSecond.Live, afterSecond.BackingMsgs,
			afterSecond.DerivedDeleteMarkers)
	}

	thirdCleanup, err := env.backend.CleanupInvocationState(ctx)
	if err != nil {
		t.Fatalf("CleanupInvocationState (marker purge): %v", err)
	}
	requireCleanupCounts(t, "cleanup marker pass", thirdCleanup,
		brokernats.StateCleanup{
			Scanned: 3, Deleted: 0, Retained: 0, Preserved: 3, Purged: 1,
		})

	afterThirdCtx, afterThirdCancel := context.WithTimeout(
		context.Background(), 30*time.Second)
	afterThird := scanNATSKV(t, afterThirdCtx, env.kv, env.kvStream, true)
	afterThirdCancel()
	if afterThird.Live != 3 || afterThird.BackingMsgs != 3 ||
		afterThird.DerivedDeleteMarkers != 0 {
		t.Fatalf("after guard marker purge = live %d msgs %d markers %d, "+
			"want 3/3/0", afterThird.Live, afterThird.BackingMsgs,
			afterThird.DerivedDeleteMarkers)
	}
	if _, err := env.kv.Get(ctx, keys["not_expired"]); !errors.Is(
		err, jetstream.ErrKeyNotFound) {
		t.Fatalf("expired guard key Get = %v, want ErrKeyNotFound", err)
	}
	for _, key := range natsGuardRecordKeys(keys) {
		if _, exists := afterSecond.Records[key]; !exists {
			t.Fatalf("preserved guard key %s disappeared", key)
		}
		requireSameRecord(t, before, afterSecond, key, "cleanup after retention")
	}
	for _, key := range natsGuardRecordKeys(keys) {
		if _, exists := afterThird.Records[key]; !exists {
			t.Fatalf("preserved guard key %s disappeared after marker purge", key)
		}
		requireSameRecord(t, before, afterThird, key, "marker purge")
	}

	historyCount, lastOps := natsSampleHistory(t, env.kv, keys["not_expired"])
	return storageGuardResult{
		broker: "nats", retention: storageRetention,
		protected: true, unsettled: true, unconfirmed: true,
		notExpired: true, trimProtected: true,
		notes: fmt.Sprintf(
			"expired record deleted then its deletion marker purged on "+
				"the next pass; backing msgs=3 live=3 markers=0; "+
				"sample history=%d last=%s",
			historyCount, lastOps),
	}
}

func publishNATSGuardMessages(
	t *testing.T, env *natsStorageEnv, modes []string,
) {
	t.Helper()
	ctx := context.Background()
	for _, mode := range modes {
		if _, err := env.js.Publish(ctx, env.subject,
			[]byte(storageGuardPayload(mode))); err != nil {
			t.Fatalf("publish NATS guard %s: %v", mode, err)
		}
	}
}

func acquireNATSGuardMessages(
	t *testing.T, env *natsStorageEnv, store *storageDLQStore, count int,
) []brokernats.TransportMessage {
	t.Helper()
	dynamic := env.backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          env.durable,
		Log:               testutil.DiscardLogger(),
		MaxBufferedEvents: baselineBuffer,
		MaxEventBytes:     maxEventBytes,
		DLQStore:          store,
	})
	transport, ok := dynamic.(natsStorageTransportConsumer)
	if !ok {
		t.Fatalf("NATS consumer %T does not expose Acquire", dynamic)
	}
	var messages []brokernats.TransportMessage
	deadline := time.Now().Add(20 * time.Second)
	for len(messages) < count && time.Now().Before(deadline) {
		batch, err := transport.Acquire(context.Background(), count-len(messages))
		if err != nil {
			t.Fatalf("NATS guard Acquire: %v", err)
		}
		messages = append(messages, batch...)
		if len(messages) < count {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if len(messages) != count {
		t.Fatalf("NATS guard acquired %d/%d messages",
			len(messages), count)
	}
	return messages
}

func mapNATSGuardMessagesByMode(
	t *testing.T, messages []brokernats.TransportMessage, modes []string,
) map[string]brokernats.TransportMessage {
	t.Helper()
	byMode := make(map[string]brokernats.TransportMessage, len(messages))
	for _, message := range messages {
		var payload struct {
			Mode string `json:"relay_storage_guard"`
		}
		if err := json.Unmarshal(message.Payload, &payload); err != nil {
			t.Fatalf("decode guard payload %s: %v", message.Payload, err)
		}
		byMode[payload.Mode] = message
	}
	for _, mode := range modes {
		if _, ok := byMode[mode]; !ok {
			t.Fatalf("NATS guard message for mode %q was not acquired", mode)
		}
	}
	return byMode
}

func prepareNATSGuardState(
	t *testing.T, env *natsStorageEnv, store *storageDLQStore,
	byMode map[string]brokernats.TransportMessage,
) time.Time {
	t.Helper()
	ctx := context.Background()
	const (
		protectedInvocation   = "guard/protected"
		unsettledInvocation   = "guard/unsettled"
		unconfirmedInvocation = "guard/unconfirmed"
	)
	for _, mode := range []string{"protected", "unsettled", "unconfirmed"} {
		message := byMode[mode]
		state, err := env.backend.InvocationState(
			ctx, message, testutil.DiscardLogger())
		if err != nil {
			t.Fatalf("InvocationState (%s): %v", mode, err)
		}
		switch mode {
		case "protected":
			started, _, _, err := state.TryStart(protectedInvocation, time.Hour)
			if err != nil || !started {
				t.Fatalf("TryStart (protected) = (%v, %v), want started",
					started, err)
			}
		case "unsettled":
			started, claim, _, err := state.TryStart(unsettledInvocation, time.Hour)
			if err != nil || !started {
				t.Fatalf("TryStart (unsettled) = (%v, %v), want started",
					started, err)
			}
			if !state.MarkComplete(unsettledInvocation, claim) {
				t.Fatal("MarkComplete (unsettled) refused the confirmed claim")
			}
		case "unconfirmed":
			started, claim, _, err := state.TryStart(unconfirmedInvocation, time.Hour)
			if err != nil || !started {
				t.Fatalf("TryStart (unconfirmed) = (%v, %v), want started",
					started, err)
			}
			if !state.MarkComplete(unconfirmedInvocation, claim) {
				t.Fatal("MarkComplete (unconfirmed) refused the confirmed claim")
			}
			authorized, err := state.AuthorizeSettlement(nil, nil)
			if err != nil || !authorized {
				t.Fatalf("AuthorizeSettlement (unconfirmed) = (%v, %v), want true",
					authorized, err)
			}
		}
	}

	notExpiredMessage := byMode["not_expired"]
	notExpiredState, err := env.backend.InvocationState(
		ctx, notExpiredMessage, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("InvocationState (not_expired): %v", err)
	}
	if claimed, err := notExpiredState.ClaimClassification(); err != nil ||
		!claimed {
		t.Fatalf("ClaimClassification (not_expired) = (%v, %v), want true",
			claimed, err)
	}
	authorized, err := env.backend.AuthorizeSettlement(
		ctx, notExpiredMessage, testutil.DiscardLogger(), store, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement (not_expired) = (%v, %v), want true",
			authorized, err)
	}
	settlement, err := env.backend.SettleDelivery(ctx, notExpiredMessage, store)
	if err != nil || !settlement.Acknowledged ||
		settlement.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("SettleDelivery (not_expired) = (%+v, %v), "+
			"want evidenced settlement", settlement, err)
	}
	return time.Now()
}

func locateNATSGuardKeys(
	t *testing.T, sample natsKVSample,
) map[string]string {
	t.Helper()
	keys := map[string]string{
		"protected": "", "unsettled": "", "unconfirmed": "", "not_expired": "",
	}
	for key, snapshot := range sample.Records {
		record := snapshot.Record
		switch {
		case hasInvocation(record, "guard/protected"):
			keys["protected"] = key
		case hasInvocation(record, "guard/unsettled"):
			keys["unsettled"] = key
		case hasInvocation(record, "guard/unconfirmed"):
			keys["unconfirmed"] = key
		case record.SettlementAuthorized && record.AckEvidence != nil:
			keys["not_expired"] = key
		}
	}
	return keys
}

func hasInvocation(record storageStateRecord, invocationID string) bool {
	_, ok := record.Invocations[invocationID]
	return ok
}

func requireNATSGuardKeys(t *testing.T, keys map[string]string) {
	t.Helper()
	for _, key := range natsGuardAllKeys(keys) {
		if key == "" {
			t.Fatalf("could not locate guard record key: %+v", keys)
		}
	}
}

func natsGuardAllKeys(keys map[string]string) []string {
	return []string{
		keys["protected"], keys["unsettled"],
		keys["unconfirmed"], keys["not_expired"],
	}
}

func natsGuardRecordKeys(keys map[string]string) []string {
	return []string{keys["protected"], keys["unsettled"], keys["unconfirmed"]}
}

func requireCleanupCounts(
	t *testing.T, label string, got, want brokernats.StateCleanup,
) {
	t.Helper()
	if !cleanupCountsEqual(got, want) {
		t.Fatalf("%s = %+v, want %+v", label, got, want)
	}
}

func requireSameRecord(
	t *testing.T, before, after natsKVSample, key, label string,
) {
	t.Helper()
	if !bytes.Equal(after.Records[key].Raw, before.Records[key].Raw) {
		t.Fatalf("%s rewrote preserved record %s", label, key)
	}
}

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
