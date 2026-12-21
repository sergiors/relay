package nats

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"relay/internal/invocation"
	"relay/internal/testutil"
)

// fakeCleanupStore is the state surface plus an in-memory backing-stream
// revision log, conditional delete markers, and exact-subject purge. It
// injects one-shot revision conflicts and scan failures without a NATS client.
type fakeCleanupStore struct {
	*fakeStateStore
	lastErr      error
	purgeErr     error
	conflicts    map[string]int
	beforeDelete func(key string)
	nextStarted  chan struct{}
	nextRelease  <-chan struct{}
	lastFilter   string
	lastSeq      uint64
	messages     map[uint64]fakeCleanupMessage
	purges       []fakeCleanupPurge
	active       int
	maxActive    int
	opDelay      time.Duration
}

type fakeCleanupMessage struct {
	key    string
	marker bool
}

type fakeCleanupPurge struct {
	key      string
	revision uint64
}

func newFakeCleanupStore() *fakeCleanupStore {
	return &fakeCleanupStore{
		fakeStateStore: newFakeStateStore(),
		conflicts:      make(map[string]int),
		messages:       make(map[uint64]fakeCleanupMessage),
	}
}

func (f *fakeCleanupStore) lastRevision(ctx context.Context) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if f.lastErr != nil {
		return 0, f.lastErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastSeq, nil
}

func (f *fakeCleanupStore) sleepOp() {
	if f.opDelay > 0 {
		time.Sleep(f.opDelay)
	}
}

func (f *fakeCleanupStore) get(
	ctx context.Context, key string,
) ([]byte, uint64, error) {
	f.sleepOp()
	return f.fakeStateStore.get(ctx, key)
}

func (f *fakeCleanupStore) nextRevision(
	ctx context.Context, after uint64,
) (cleanupRevision, bool, error) {
	f.sleepOp()
	f.mu.Lock()
	f.active++
	if f.active > f.maxActive {
		f.maxActive = f.active
	}
	f.lastFilter = stateKeyFilter
	started := f.nextStarted
	release := f.nextRelease
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.active--
		f.mu.Unlock()
	}()
	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return cleanupRevision{}, false, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return cleanupRevision{}, false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var bestSeq uint64
	var best fakeCleanupMessage
	for seq, message := range f.messages {
		if seq <= after || !keyMatchesFilter(stateKeyFilter, message.key) {
			continue
		}
		if bestSeq == 0 || seq < bestSeq {
			bestSeq, best = seq, message
		}
	}
	if bestSeq == 0 {
		return cleanupRevision{}, false, nil
	}
	return cleanupRevision{
		Key:          best.key,
		Revision:     bestSeq,
		DeleteMarker: best.marker,
	}, true, nil
}

// keyMatchesFilter emulates the server-side wildcard filter cleanup uses for its
// single supported pattern, so the fake cannot hand back foreign keys.
func keyMatchesFilter(filter, key string) bool {
	prefix, ok := strings.CutSuffix(filter, ".>")
	if !ok {
		return false
	}
	return strings.HasPrefix(key, prefix+".")
}

func (f *fakeCleanupStore) delete(
	ctx context.Context, key string, revision uint64,
) error {
	f.sleepOp()
	if f.conflicts[key] > 0 {
		f.conflicts[key]--
		return errStateConflict
	}
	if hook := f.beforeDelete; hook != nil {
		f.beforeDelete = nil
		hook(key)
	}
	if err := f.fakeStateStore.delete(ctx, key, revision); err != nil {
		return err
	}
	f.mu.Lock()
	f.appendMessageLocked(key, true)
	f.mu.Unlock()
	return nil
}

func (f *fakeCleanupStore) purgeMarker(
	ctx context.Context, key string, revision uint64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.sleepOp()
	if f.purgeErr != nil {
		return f.purgeErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.purges = append(f.purges, fakeCleanupPurge{key: key, revision: revision})
	for seq, message := range f.messages {
		if seq <= revision && message.key == key {
			delete(f.messages, seq)
		}
	}
	return nil
}

func (f *fakeCleanupStore) appendMessageLocked(key string, marker bool) uint64 {
	f.lastSeq++
	f.messages[f.lastSeq] = fakeCleanupMessage{key: key, marker: marker}
	return f.lastSeq
}

func (f *fakeCleanupStore) put(t *testing.T, key string, data []byte) {
	t.Helper()
	if _, err := f.fakeStateStore.create(context.Background(), key, data); err != nil {
		t.Fatalf("seed %q: %v", key, err)
	}
	f.mu.Lock()
	f.appendMessageLocked(key, false)
	f.mu.Unlock()
}

func (f *fakeCleanupStore) putMarker(t *testing.T, key string) uint64 {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.appendMessageLocked(key, true)
}

func (f *fakeCleanupStore) recreate(
	t *testing.T, key string, data []byte,
) {
	t.Helper()
	if _, err := f.fakeStateStore.create(context.Background(), key, data); err != nil {
		t.Fatalf("recreate %q: %v", key, err)
	}
	f.mu.Lock()
	f.appendMessageLocked(key, false)
	f.mu.Unlock()
}

func (f *fakeCleanupStore) bytes(t *testing.T, key string) []byte {
	t.Helper()
	data, _, err := f.fakeStateStore.get(context.Background(), key)
	if err != nil {
		t.Fatalf("read %q: %v", key, err)
	}
	return data
}

func (f *fakeCleanupStore) has(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.records[key]
	return ok
}

func (f *fakeCleanupStore) messageCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.messages)
}

func (f *fakeCleanupStore) purgeCalls() []fakeCleanupPurge {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeCleanupPurge(nil), f.purges...)
}

const cleanupRetention = 48 * time.Hour

func cleanupNow() time.Time {
	return time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
}

func cleanupIdentity(sequence uint64) MessageIdentity {
	return MessageIdentity{
		Stream: "events", Consumer: "relay", Sequence: sequence,
		Generation: testGeneration,
	}
}

// settledRecord builds a valid, settlement-authorized record with confirmed
// evidence ackedAgo before the cleanup clock plus retry-only detail.
func settledRecord(
	t *testing.T, identity MessageIdentity, ackedAgo time.Duration,
) []byte {
	t.Helper()
	record := emptyStateRecord()
	record.Invocations["payments/run"] = stateInvocation{
		Attempt:        2,
		Token:          "claim-token",
		Phase:          phaseComplete,
		DeadlineMillis: cleanupNow().UnixMilli(),
	}
	record.Traces["payments/run"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	record.Descriptor = &stateDescriptor{
		Schedule: "payments.settle", Handler: "payments.run",
		TimeoutMillis: 5000, Retries: 1,
	}
	record.SettlementAuthorized = true
	record.AckIntent = &stateAckIntent{
		Stream:               identity.Stream,
		Consumer:             identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence,
		ConsumerSequence:     7,
	}
	record.AckEvidence = &stateAckEvidence{
		Stream:               identity.Stream,
		Consumer:             identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence,
		ConsumerSequence:     7,
		Proof:                SettlementProofDoubleAck,
		AckedAtMillis:        cleanupNow().Add(-ackedAgo).UnixMilli(),
	}
	return encodeRecord(t, record)
}

func authorizedIntentRecord(t *testing.T, identity MessageIdentity) []byte {
	t.Helper()
	record := emptyStateRecord()
	record.Invocations["payments/run"] = stateInvocation{Phase: phaseComplete}
	record.SettlementAuthorized = true
	record.AckIntent = &stateAckIntent{
		Stream:               identity.Stream,
		Consumer:             identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence,
		ConsumerSequence:     7,
	}
	return encodeRecord(t, record)
}

func runningRecord(t *testing.T, identity MessageIdentity) []byte {
	t.Helper()
	record := emptyStateRecord()
	record.Invocations["payments/run"] = stateInvocation{
		Attempt: 1, Token: "token", Phase: phaseRunning,
		DeadlineMillis: cleanupNow().Add(time.Hour).UnixMilli(),
	}
	return encodeRecord(t, record)
}

func completeUnsettledRecord(t *testing.T, identity MessageIdentity) []byte {
	t.Helper()
	record := emptyStateRecord()
	record.Invocations["payments/run"] = stateInvocation{
		Attempt: 1, Phase: phaseComplete,
	}
	return encodeRecord(t, record)
}

func encodeRecord(t *testing.T, record stateRecord) []byte {
	t.Helper()
	data, err := encodeStateRecord(record)
	if err != nil {
		t.Fatalf("encode record: %v", err)
	}
	return data
}

func runCleanup(store cleanupStore, retention time.Duration) (StateCleanup, error) {
	var cursor uint64
	return runCleanupAt(store, retention, &cursor)
}

func cleanupCountsEqual(got, want StateCleanup) bool {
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

func runCleanupAt(
	store cleanupStore, retention time.Duration, cursor *uint64,
) (StateCleanup, error) {
	cleanup := stateCleanup{
		store:     store,
		retention: retention,
		now:       cleanupNow,
		log:       testutil.DiscardLogger(),
		cursor:    cursor,
	}
	return cleanup.run(context.Background())
}

func TestConfigInvocationRetentionResolution(t *testing.T) {
	base := Config{}
	if got := base.invocationRetention(); got != DefaultInvocationRetention {
		t.Fatalf("nil retention = %s, want %s", got, DefaultInvocationRetention)
	}
	zero := time.Duration(0)
	disabled := base
	disabled.InvocationRetention = &zero
	if got := disabled.invocationRetention(); got != 0 {
		t.Fatalf("explicit zero retention = %s, want 0 (disabled)", got)
	}
	explicit := 12 * time.Hour
	configured := base
	configured.InvocationRetention = &explicit
	if got := configured.invocationRetention(); got != explicit {
		t.Fatalf("explicit retention = %s, want %s", got, explicit)
	}
}

func TestCleanupInvocationStateDisabledRetentionScansNothing(t *testing.T) {
	backend := &Backend{config: Config{}}
	zero := time.Duration(0)
	backend.config.InvocationRetention = &zero

	result, err := backend.CleanupInvocationState(context.Background())
	if err != nil {
		t.Fatalf("CleanupInvocationState = %v", err)
	}
	if !result.Disabled || result.Scanned != 0 ||
		result.EnumerationDuration != 0 || result.RecordReadDuration != 0 ||
		result.RecordDeleteDuration != 0 || result.MarkerPurgeDuration != 0 {
		t.Fatalf("disabled cleanup = %+v, want no scan or timings", result)
	}
}

func TestCleanupInvocationStateDeletesExpiredSettledRecords(t *testing.T) {
	store := newFakeCleanupStore()
	expired := cleanupIdentity(11)
	young := cleanupIdentity(12)
	intentOnly := cleanupIdentity(13)
	running := cleanupIdentity(14)
	completeUnsettled := cleanupIdentity(15)
	corrupt := cleanupIdentity(16)
	expiredKey := invocationStateKey(expired)
	youngKey := invocationStateKey(young)
	store.put(t, expiredKey, settledRecord(t, expired, cleanupRetention+time.Hour))
	youngBytes := settledRecord(t, young, cleanupRetention-time.Hour)
	store.put(t, youngKey, youngBytes)
	store.put(t, invocationStateKey(intentOnly), authorizedIntentRecord(t, intentOnly))
	store.put(t, invocationStateKey(running), runningRecord(t, running))
	store.put(t, invocationStateKey(completeUnsettled),
		completeUnsettledRecord(t, completeUnsettled))
	store.put(t, invocationStateKey(corrupt), []byte(`{"schema":2,"unexpected":true}`))
	store.put(t, "operator.foreign", []byte("not relay state"))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	want := StateCleanup{Scanned: 6, Deleted: 1, Retained: 1, Preserved: 4}
	if !cleanupCountsEqual(result, want) {
		t.Fatalf("cleanup = %+v, want %+v", result, want)
	}

	if store.has(expiredKey) {
		t.Fatal("settled record older than the retention window was not deleted")
	}
	if got := store.bytes(t, youngKey); string(got) != string(youngBytes) {
		t.Fatal("a settled record inside the retention window was rewritten")
	}
	for _, key := range []string{
		invocationStateKey(intentOnly),
		invocationStateKey(running),
		invocationStateKey(completeUnsettled),
		invocationStateKey(corrupt),
		"operator.foreign",
	} {
		if !store.has(key) {
			t.Fatalf("preserved key %q was removed", key)
		}
	}
}

// TestCleanupInvocationStateStaleHandleFailsClosedInsideRetention proves that
// while terminal state is retained, a stale handle for the same delivery cannot
// claim a new attempt, spend classification, link a trace, re-admit a schedule,
// or rewrite the terminal record.
func TestCleanupInvocationStateStaleHandleFailsClosedInsideRetention(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(41)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention-time.Hour))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Retained != 1 || result.Deleted != 0 {
		t.Fatalf("cleanup = %+v, want the settled record retained", result)
	}
	kept := store.bytes(t, key)

	ctx := context.Background()
	state := newInvocationStateForIdentity(ctx, store, identity, testutil.DiscardLogger(),
		WithClock(cleanupNow))

	for _, invocationID := range []string{"payments/run", "other/unrecorded"} {
		started, claim, wait, err := state.TryStart(invocationID, time.Hour)
		if err != nil || started || wait != 0 ||
			claim != (invocation.Claim{}) {
			t.Fatalf("TryStart(%q) inside retention = (started %v, claim %+v, "+
				"wait %s, err %v), want no claim", invocationID, started,
				claim, wait, err)
		}
	}
	if claimed, err := state.ClaimClassification(); err != nil || claimed {
		t.Fatalf("ClaimClassification inside retention = (%v, %v), want a "+
			"spent claim", claimed, err)
	}
	state.RecordTrace("payments/run", "00-stale")
	if got := state.TraceReference("payments/run"); got == "" {
		t.Fatal("TraceReference inside retention lost the recorded lineage")
	}
	admission, err := state.TryStartScheduled(
		invocation.ScheduleDescriptor{
			Schedule: "payments.settle", Handler: "payments.run",
			Timeout: 5 * time.Second, Retries: 1,
		},
		0,
		invocation.ScheduleRejectionNone,
		func(invocation.ScheduleDescriptor) string { return "payments/run" },
	)
	if err != nil || admission.Started || admission.Claim.Valid() ||
		admission.Descriptor.Schedule != "payments.settle" {
		t.Fatalf("TryStartScheduled inside retention = (%+v, %v), want the "+
			"terminal admission without a claim", admission, err)
	}
	admission, err = state.ReserveScheduleRejection(
		invocation.ScheduleRejectionInvalid)
	if err != nil || admission.Rejected {
		t.Fatalf("ReserveScheduleRejection inside retention = (%+v, %v), want "+
			"no reservation", admission, err)
	}
	if authorized, err := state.AuthorizeSettlement(nil, nil); err != nil ||
		!authorized {
		t.Fatalf("AuthorizeSettlement inside retention = (%v, %v), want the "+
			"idempotent authorization", authorized, err)
	}
	if !state.IsComplete("payments/run") || !state.IsTerminal("payments/run") {
		t.Fatal("the terminal marker was not visible inside retention")
	}
	if got := store.bytes(t, key); !bytes.Equal(got, kept) {
		t.Fatal("a stale handle rewrote the retained terminal record")
	}
}

// TestCleanupInvocationStateExpiredRecordStartsFreshLikeRedis pins the
// post-expiry contract shared with Redis: once the terminal record is gone, a
// same-generation stale handle observes an absent record and can claim a fresh
// attempt one, because no terminal state remains.
func TestCleanupInvocationStateExpiredRecordStartsFreshLikeRedis(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(42)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Deleted != 1 || store.has(key) {
		t.Fatalf("cleanup = %+v, want the expired record deleted", result)
	}

	ctx := context.Background()
	state := newInvocationStateForIdentity(ctx, store, identity, testutil.DiscardLogger(),
		WithClock(cleanupNow))
	started, claim, wait, err := state.TryStart("payments/run", time.Hour)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" ||
		wait != 0 {
		t.Fatalf("TryStart after expiry = (started %v, claim %+v, wait %s, "+
			"err %v), want a fresh attempt-1 claim", started, claim, wait, err)
	}
	if state.SettlementAuthorized() || state.IsComplete("payments/run") ||
		state.IsTerminal("payments/run") {
		t.Fatal("expired terminal state survived into the fresh record")
	}
	if claimed, err := state.ClaimClassification(); err != nil || !claimed {
		t.Fatalf("ClaimClassification after expiry = (%v, %v), want a fresh "+
			"classification claim", claimed, err)
	}
}

func TestCleanupInvocationStateRetriesRevisionConflicts(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(51)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))
	store.conflicts[key] = 2

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Deleted != 1 || result.Preserved != 0 {
		t.Fatalf("cleanup = %+v, want the record deleted after conflicts", result)
	}
	if store.has(key) {
		t.Fatal("the record survived a conflict retry")
	}
}

// TestCleanupInvocationStateReevaluatesChangedRecord drives a concurrent write
// between the cleanup read and conditional delete: the delete conflicts, the
// pass re-reads, and the changed non-settled record is preserved.
func TestCleanupInvocationStateReevaluatesChangedRecord(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(52)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))
	changed := runningRecord(t, identity)
	store.beforeDelete = func(key string) {
		_, revision, err := store.get(context.Background(), key)
		if err != nil {
			t.Fatalf("read before concurrent write: %v", err)
		}
		if _, err := store.fakeStateStore.update(
			context.Background(), key, changed, revision); err != nil {
			t.Fatalf("concurrent update: %v", err)
		}
	}

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Deleted != 0 || result.Preserved != 1 {
		t.Fatalf("cleanup = %+v, want the changed record preserved", result)
	}
	if !store.has(key) {
		t.Fatal("cleanup deleted a record that changed before the conditional delete")
	}
	record, err := decodeStateRecord(store.bytes(t, key))
	if err != nil {
		t.Fatalf("decode changed record: %v", err)
	}
	if record.Invocations["payments/run"].Phase != phaseRunning {
		t.Fatalf("record = %+v, want the concurrent running state preserved", record)
	}
}

func TestCleanupInvocationStateDeletesAtRetentionBoundary(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(17)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Deleted != 1 || result.Retained != 0 {
		t.Fatalf("cleanup = %+v, want record deleted at retention boundary",
			result)
	}
	if store.has(key) {
		t.Fatal("record at retention boundary was not deleted")
	}
}

func TestCleanupInvocationStatePreservesMismatchedKeyBinding(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(61)
	other := cleanupIdentity(62)
	otherKey := invocationStateKey(other)
	original := settledRecord(t, identity, cleanupRetention+time.Hour)
	store.put(t, otherKey, original)

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Deleted != 0 || result.Preserved != 1 {
		t.Fatalf("cleanup = %+v, want the mismatched record preserved", result)
	}
	if got := store.bytes(t, otherKey); !bytes.Equal(got, original) {
		t.Fatal("the mismatched record was rewritten")
	}
}

// TestCleanupInvocationStatePreservesEvidenceFromAnotherGeneration pins that a
// record whose evidence belongs to a different resource generation is not
// removed under this generation's key: expiry never rewards state that crosses a
// replacement boundary.
func TestCleanupInvocationStatePreservesEvidenceFromAnotherGeneration(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(63)
	earlier := identity
	earlier.Generation.ConsumerCreatedNanos--
	key := invocationStateKey(identity)
	original := settledRecord(t, earlier, cleanupRetention+time.Hour)
	store.put(t, key, original)

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Deleted != 0 || result.Preserved != 1 {
		t.Fatalf("cleanup = %+v, want the foreign-generation record preserved",
			result)
	}
	if got := store.bytes(t, key); !bytes.Equal(got, original) {
		t.Fatal("the foreign-generation record was rewritten")
	}
}

// TestCleanupInvocationStateRecordsOperationDurations pins that each operation
// surface contributes its own duration without changing the behavioral counts.
func TestCleanupInvocationStateRecordsOperationDurations(t *testing.T) {
	t.Run("read and delete", func(t *testing.T) {
		store := newFakeCleanupStore()
		store.opDelay = 5 * time.Millisecond
		identity := cleanupIdentity(18)
		store.put(t, invocationStateKey(identity),
			settledRecord(t, identity, cleanupRetention+time.Hour))

		result, err := runCleanup(store, cleanupRetention)
		if err != nil {
			t.Fatalf("cleanup = %v", err)
		}
		if result.Deleted != 1 || result.Scanned != 1 {
			t.Fatalf("cleanup = %+v, want one expired record deleted", result)
		}
		if result.EnumerationDuration < store.opDelay ||
			result.RecordReadDuration < store.opDelay ||
			result.RecordDeleteDuration < store.opDelay {
			t.Fatalf("cleanup durations = enumeration %s, read %s, delete %s; "+
				"want each at least %s", result.EnumerationDuration,
				result.RecordReadDuration, result.RecordDeleteDuration,
				store.opDelay)
		}
	})

	t.Run("marker purge", func(t *testing.T) {
		store := newFakeCleanupStore()
		store.opDelay = 5 * time.Millisecond
		store.putMarker(t, invocationStateKey(cleanupIdentity(19)))

		result, err := runCleanup(store, cleanupRetention)
		if err != nil {
			t.Fatalf("cleanup = %v", err)
		}
		if result.Purged != 1 || result.Deleted != 0 {
			t.Fatalf("cleanup = %+v, want one marker purged", result)
		}
		if result.EnumerationDuration < store.opDelay ||
			result.MarkerPurgeDuration < store.opDelay {
			t.Fatalf("cleanup durations = enumeration %s, purge %s; "+
				"want each at least %s", result.EnumerationDuration,
				result.MarkerPurgeDuration, store.opDelay)
		}
	})
}

func TestCleanupInvocationStateListingFailureIsReported(t *testing.T) {
	store := newFakeCleanupStore()
	store.lastErr = errors.New("simulated listing failure")
	if _, err := runCleanup(store, cleanupRetention); err == nil {
		t.Fatal("cleanup succeeded despite the listing failure")
	}
}

func TestCleanupInvocationStateCancellationStops(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(71)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cleanup := stateCleanup{
		store: store, retention: cleanupRetention, now: cleanupNow,
		log: testutil.DiscardLogger(),
	}
	if _, err := cleanup.run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cleanup error = %v, want cancellation", err)
	}
	if !store.has(key) {
		t.Fatal("cancelled cleanup deleted the record")
	}
}

func TestCleanupInvocationStateStopsAtKeyBudget(t *testing.T) {
	store := newFakeCleanupStore()
	total := maxCleanupKeysPerPass + 2
	for sequence := uint64(1); sequence <= uint64(total); sequence++ {
		identity := cleanupIdentity(sequence)
		store.put(t, invocationStateKey(identity),
			settledRecord(t, identity, cleanupRetention+time.Hour))
	}
	var cursor uint64
	result, err := runCleanupAt(store, cleanupRetention, &cursor)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Scanned != maxCleanupKeysPerPass ||
		result.Deleted != maxCleanupKeysPerPass {
		t.Fatalf("cleanup = %+v, want exactly %d records deleted",
			result, maxCleanupKeysPerPass)
	}
	if cursor != maxCleanupKeysPerPass {
		t.Fatalf("cursor = %d, want the last scanned revision %d",
			cursor, maxCleanupKeysPerPass)
	}
	for _, sequence := range []uint64{1, maxCleanupKeysPerPass} {
		if store.has(invocationStateKey(cleanupIdentity(sequence))) {
			t.Fatalf("scanned record %d was not deleted", sequence)
		}
	}
	for _, sequence := range []uint64{
		maxCleanupKeysPerPass + 1, maxCleanupKeysPerPass + 2,
	} {
		if !store.has(invocationStateKey(cleanupIdentity(sequence))) {
			t.Fatalf("record %d beyond the pass budget was deleted", sequence)
		}
	}
}

func TestCleanupInvocationStateExcludesForeignKeysFromScan(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(maxCleanupKeysPerPass + 1)
	key := invocationStateKey(identity)

	foreign := make([]string, maxCleanupKeysPerPass)
	for i := 0; i < maxCleanupKeysPerPass; i++ {
		foreign[i] = "operator.foreign." + strconv.Itoa(i)
		store.put(t, foreign[i], []byte("not relay state"))
	}
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if store.lastFilter != stateKeyFilter {
		t.Fatalf("server filter = %q, want %q", store.lastFilter, stateKeyFilter)
	}
	if result.Scanned != 1 || result.Deleted != 1 || result.Preserved != 0 {
		t.Fatalf("cleanup = %+v, want only the Relay record listed and deleted",
			result)
	}
	if store.has(key) {
		t.Fatal("the expired Relay record was not deleted")
	}
	for _, key := range foreign {
		if !store.has(key) {
			t.Fatalf("foreign key %q was removed", key)
		}
	}
}

// TestCleanupInvocationStateIncrementalCursorSweepsAndReclaims proves repeated
// passes advance through a bucket larger than one pass, wrap at the end, and
// reclaim every deletion marker with an exact subject and marker revision.
func TestCleanupInvocationStateIncrementalCursorSweepsAndReclaims(t *testing.T) {
	store := newFakeCleanupStore()
	total := maxCleanupKeysPerPass + 2
	keys := make(map[string]struct{}, total)
	for sequence := uint64(1); sequence <= uint64(total); sequence++ {
		identity := cleanupIdentity(sequence)
		key := invocationStateKey(identity)
		keys[key] = struct{}{}
		store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))
	}

	var cursor uint64
	deleted, purged := 0, 0
	for pass := 0; pass < 10; pass++ {
		result, err := runCleanupAt(store, cleanupRetention, &cursor)
		if err != nil {
			t.Fatalf("cleanup pass %d: %v", pass+1, err)
		}
		deleted += result.Deleted
		purged += result.Purged
		if result.Deleted == 0 && result.Purged == 0 {
			break
		}
	}
	if deleted != total || purged != total {
		t.Fatalf("deleted/purged = %d/%d, want %d/%d",
			deleted, purged, total, total)
	}
	if cursor != 0 {
		t.Fatalf("cursor = %d after a completed cycle, want 0", cursor)
	}
	if store.messageCount() != 0 {
		t.Fatalf("backing stream messages = %d, want all markers reclaimed",
			store.messageCount())
	}
	for key := range keys {
		if store.has(key) {
			t.Fatalf("record %q survived cleanup", key)
		}
	}
	purges := store.purgeCalls()
	if len(purges) != total {
		t.Fatalf("purge calls = %d, want %d", len(purges), total)
	}
	for _, purge := range purges {
		if _, known := keys[purge.key]; !known {
			t.Fatalf("purged unexpected key %q", purge.key)
		}
		if purge.revision == 0 {
			t.Fatalf("purged %q with zero marker revision", purge.key)
		}
	}
}

// TestCleanupInvocationStatePurgeKeepsNewerRevision pins the exclusive sequence
// boundary: a marker purge removes that key's marker and older revisions but
// leaves a newer revision for the same key untouched.
func TestCleanupInvocationStatePurgeKeepsNewerRevision(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(81)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))

	var cursor uint64
	first, err := runCleanupAt(store, cleanupRetention, &cursor)
	if err != nil {
		t.Fatalf("first cleanup = %v", err)
	}
	if first.Deleted != 1 || first.Purged != 0 || store.has(key) {
		t.Fatalf("first cleanup = %+v, want only the expired record deleted",
			first)
	}

	fresh := runningRecord(t, identity)
	store.recreate(t, key, fresh)
	markerRevision := uint64(2)
	if purges := store.purgeCalls(); len(purges) != 0 {
		t.Fatalf("unexpected purge before marker sweep: %+v", purges)
	}

	second, err := runCleanupAt(store, cleanupRetention, &cursor)
	if err != nil {
		t.Fatalf("second cleanup = %v", err)
	}
	if second.Purged != 1 || second.Deleted != 0 || second.Preserved != 1 {
		t.Fatalf("second cleanup = %+v, want the marker purged and newer "+
			"revision preserved", second)
	}
	if !store.has(key) || !bytes.Equal(store.bytes(t, key), fresh) {
		t.Fatal("marker purge removed or rewrote the newer live record")
	}
	purges := store.purgeCalls()
	if len(purges) != 1 || purges[0].key != key ||
		purges[0].revision != markerRevision {
		t.Fatalf("purges = %+v, want exact key %q at marker revision %d",
			purges, key, markerRevision)
	}
}

func TestCleanupInvocationStatePreservesGenerationlessMarker(t *testing.T) {
	store := newFakeCleanupStore()
	generationless := stateKeyPrefix + "." +
		encodeStateKeyPart("events") + "." +
		encodeStateKeyPart("relay") + ".0.0.1"
	store.putMarker(t, generationless)
	legacy := "inv.v1." + encodeStateKeyPart("events") + "." +
		encodeStateKeyPart("relay") + ".1"
	store.putMarker(t, legacy)

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if !cleanupCountsEqual(result, StateCleanup{}) {
		t.Fatalf("cleanup = %+v, want no expired records or purged markers",
			result)
	}
	if purges := store.purgeCalls(); len(purges) != 0 {
		t.Fatalf("purges = %+v, want unknown-generation and previous-grammar "+
			"markers preserved", purges)
	}
	if store.messageCount() != 2 {
		t.Fatalf("backing stream messages = %d, want both markers preserved",
			store.messageCount())
	}
}

func TestCleanupInvocationStateSerializesPasses(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(91)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))
	store.nextStarted = make(chan struct{}, 1)
	release := make(chan struct{})
	store.nextRelease = release

	backend := &Backend{log: testutil.DiscardLogger()}
	first := make(chan error, 1)
	go func() {
		_, err := backend.cleanupPass(context.Background(), store, cleanupRetention)
		first <- err
	}()
	select {
	case <-store.nextStarted:
	case <-time.After(time.Second):
		t.Fatal("first cleanup pass never reached the store")
	}

	second := make(chan error, 1)
	go func() {
		_, err := backend.cleanupPass(context.Background(), store, cleanupRetention)
		second <- err
	}()
	select {
	case err := <-second:
		t.Fatalf("second cleanup pass completed while first was active: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	for name, done := range map[string]<-chan error{
		"first": first, "second": second,
	} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s cleanup pass: %v", name, err)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s cleanup pass did not finish", name)
		}
	}
	store.mu.Lock()
	maxActive := store.maxActive
	store.mu.Unlock()
	if maxActive != 1 {
		t.Fatalf("concurrent cleanup store entries = %d, want 1", maxActive)
	}
}

func TestParseInvocationStateKey(t *testing.T) {
	cases := []MessageIdentity{
		cleanupIdentity(1),
		{
			Stream: "events.v2", Consumer: "relay-work", Sequence: 42,
			Generation: testGeneration,
		},
		{
			Stream: "événement", Consumer: "wörker", Sequence: 9,
			Generation: ResourceGeneration{
				StreamCreatedNanos: 1700000000000000003, ConsumerCreatedNanos: 4,
			},
		},
	}
	for _, identity := range cases {
		key := invocationStateKey(identity)
		parsed, err := parseInvocationStateKey(key)
		if err != nil {
			t.Fatalf("parse %q: %v", key, err)
		}
		if parsed != identity {
			t.Fatalf("parse %q = %+v, want %+v", key, parsed, identity)
		}
	}
	for _, key := range []string{
		"",
		stateKeyPrefix,
		stateKeyPrefix + ".",
		stateKeyPrefix + ".65.65",
		stateKeyPrefix + ".65.65.1",
		stateKeyPrefix + ".65.65.1.1",
		stateKeyPrefix + ".65.65.0.1.1",
		stateKeyPrefix + ".65.65.1.0.1",
		stateKeyPrefix + ".65.65.1.1.0",
		stateKeyPrefix + ".65.65.1.1.1.extra",
		stateKeyPrefix + ".-.65.1.1.1",
		stateKeyPrefix + ".-.-.1.1.1",
		stateKeyPrefix + ".zz.65.1.1.1",
		stateKeyPrefix + ".7A7A.65.1.1.1",
		stateKeyPrefix + ".65.65.01.1.1",
		stateKeyPrefix + ".65.65.1.1.01",
		"inv.v1.65.65.1",
	} {
		if _, err := parseInvocationStateKey(key); err == nil {
			t.Fatalf("parse %q succeeded, want a failure", key)
		}
	}
}

func TestInvocationStateKeySeparatesResourceGenerations(t *testing.T) {
	first := settlementTestIdentity(7)
	second := first
	second.Generation.ConsumerCreatedNanos++
	if invocationStateKey(first) == invocationStateKey(second) {
		t.Fatal("a recreated consumer's sequence addresses the same state record")
	}
	third := first
	third.Generation.StreamCreatedNanos++
	if invocationStateKey(first) == invocationStateKey(third) {
		t.Fatal("a recreated stream's sequence addresses the same state record")
	}
}

// TestCleanupPreservesPreviousGrammarAndGenerationlessKeys pins that cleanup
// only ever binds a record to one delivery of one known resource generation: keys
// written under the previous key grammar, and keys without a generation, are
// never read as eligible records.
func TestCleanupPreservesPreviousGrammarAndGenerationlessKeys(t *testing.T) {
	store := newFakeCleanupStore()
	legacy := "inv.v1." + "6576656e7473" + "." + "72656c6179" + ".1"
	legacyRecord := settledRecord(t, cleanupIdentity(1), cleanupRetention+time.Hour)
	store.put(t, legacy, legacyRecord)

	generationless := stateKeyPrefix + "." +
		encodeStateKeyPart("events") + "." +
		encodeStateKeyPart("relay") + ".0.0.1"
	generationlessRecord := settledRecord(
		t, cleanupIdentity(2), cleanupRetention+time.Hour)
	store.put(t, generationless, generationlessRecord)

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Scanned != 1 || result.Deleted != 0 || result.Preserved != 1 {
		t.Fatalf("cleanup = %+v, want only the generationless key listed and preserved",
			result)
	}
	if !store.has(legacy) {
		t.Fatal("the previous key grammar was removed")
	}
	if got := store.bytes(t, legacy); string(got) != string(legacyRecord) {
		t.Fatal("the previous key grammar was rewritten")
	}
	if !store.has(generationless) {
		t.Fatal("a generationless record was removed")
	}
	if got := store.bytes(t, generationless); string(got) != string(generationlessRecord) {
		t.Fatal("a generationless record was rewritten")
	}
}
