package nats

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"relay/internal/invocation"
	"relay/internal/testutil"
)

// fakeCleanupStore is the state surface plus a streamed key lister for terminal
// compaction. It injects one-shot revision conflicts and list failures without a
// NATS client, and records whether the lister was stopped at the pass budget.
type fakeCleanupStore struct {
	*fakeStateStore
	listErr    error
	listOrder  []string
	conflicts  map[string]int
	lastLister *fakeKeyLister
	lastFilter string
}

func newFakeCleanupStore() *fakeCleanupStore {
	return &fakeCleanupStore{
		fakeStateStore: newFakeStateStore(),
		conflicts:      make(map[string]int),
	}
}

func (f *fakeCleanupStore) list(
	_ context.Context, filter string,
) (cleanupKeyLister, error) {
	f.lastFilter = filter
	if f.listErr != nil {
		return nil, f.listErr
	}
	f.mu.Lock()
	keys := append([]string(nil), f.listOrder...)
	if keys == nil {
		keys = make([]string, 0, len(f.records))
		for key := range f.records {
			keys = append(keys, key)
		}
	}
	f.mu.Unlock()
	filtered := keys[:0]
	for _, key := range keys {
		if keyMatchesFilter(filter, key) {
			filtered = append(filtered, key)
		}
	}
	lister := &fakeKeyLister{ch: make(chan string, len(filtered))}
	for _, key := range filtered {
		lister.ch <- key
	}
	close(lister.ch)
	f.lastLister = lister
	return lister, nil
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

func (f *fakeCleanupStore) update(
	ctx context.Context, key string, value []byte, revision uint64,
) (uint64, error) {
	if f.conflicts[key] > 0 {
		f.conflicts[key]--
		return 0, errStateConflict
	}
	return f.fakeStateStore.update(ctx, key, value, revision)
}

func (f *fakeCleanupStore) put(t *testing.T, key string, data []byte) {
	t.Helper()
	if _, err := f.fakeStateStore.create(context.Background(), key, data); err != nil {
		t.Fatalf("seed %q: %v", key, err)
	}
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

type fakeKeyLister struct {
	ch      chan string
	stopped bool
}

func (l *fakeKeyLister) Keys() <-chan string { return l.ch }

func (l *fakeKeyLister) Stop() error {
	l.stopped = true
	return nil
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
// evidence ackedAgo before the cleanup clock plus retry-only detail that
// compaction must drop.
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

func encodeRecord(t *testing.T, record stateRecord) []byte {
	t.Helper()
	data, err := encodeStateRecord(record)
	if err != nil {
		t.Fatalf("encode record: %v", err)
	}
	return data
}

func runCleanup(store cleanupStore, retention time.Duration) (StateCleanup, error) {
	cleanup := stateCleanup{
		store:     store,
		retention: retention,
		now:       cleanupNow,
		log:       testutil.DiscardLogger(),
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
	if !result.Disabled || result.Scanned != 0 {
		t.Fatalf("disabled cleanup = %+v, want no scan", result)
	}
}

func TestCleanupInvocationStateCompactsExpiredSettledRecords(t *testing.T) {
	store := newFakeCleanupStore()
	expired := cleanupIdentity(11)
	young := cleanupIdentity(12)
	intentOnly := cleanupIdentity(13)
	running := cleanupIdentity(14)
	corrupt := cleanupIdentity(15)
	expiredKey := invocationStateKey(expired)
	youngKey := invocationStateKey(young)
	store.put(t, expiredKey, settledRecord(t, expired, cleanupRetention+time.Hour))
	youngBytes := settledRecord(t, young, cleanupRetention-time.Hour)
	store.put(t, youngKey, youngBytes)
	store.put(t, invocationStateKey(intentOnly), authorizedIntentRecord(t, intentOnly))
	store.put(t, invocationStateKey(running), runningRecord(t, running))
	store.put(t, invocationStateKey(corrupt), []byte(`{"schema":2,"unexpected":true}`))
	store.put(t, "operator.foreign", []byte("not relay state"))

	// The representative one-invocation receipt must shrink: capture the exact
	// encoded bytes compaction starts from.
	compactedBefore := store.bytes(t, expiredKey)

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	want := StateCleanup{Scanned: 5, Compacted: 1, Retained: 1, Preserved: 3}
	if result != want {
		t.Fatalf("cleanup = %+v, want %+v", result, want)
	}

	if !store.has(expiredKey) {
		t.Fatal("settled record was deleted instead of compacted")
	}
	record, err := decodeStateRecord(store.bytes(t, expiredKey))
	if err != nil {
		t.Fatalf("decode receipt: %v", err)
	}
	if !record.SettledReceipt || !record.SettlementAuthorized {
		t.Fatalf("receipt = %+v, want a settlement-authorized receipt", record)
	}
	if record.AckIntent == nil || record.AckEvidence == nil {
		t.Fatal("receipt dropped settlement authorization or evidence")
	}
	if len(record.Traces) != 0 {
		t.Fatalf("receipt kept trace lineages: %v", record.Traces)
	}
	entry := record.Invocations["payments/run"]
	if entry.Phase != phaseComplete || entry.Attempt != 2 ||
		entry.Token != "" || entry.DeadlineMillis != 0 {
		t.Fatalf("terminal marker = %+v, want a compact complete marker", entry)
	}
	if record.Descriptor == nil || record.Descriptor.Schedule != "payments.settle" {
		t.Fatal("receipt dropped the pinned schedule descriptor")
	}
	compactedAfter := store.bytes(t, expiredKey)
	if len(compactedAfter) >= len(compactedBefore) {
		t.Fatalf("compaction did not shrink the settled record: %d -> %d bytes",
			len(compactedBefore), len(compactedAfter))
	}
	t.Logf("settled record receipt: %d -> %d bytes (-%d)",
		len(compactedBefore), len(compactedAfter),
		len(compactedBefore)-len(compactedAfter))

	if got := store.bytes(t, youngKey); string(got) != string(youngBytes) {
		t.Fatal("a settled record inside the retention window was rewritten")
	}
	for _, key := range []string{
		invocationStateKey(intentOnly),
		invocationStateKey(running),
		invocationStateKey(corrupt),
		"operator.foreign",
	} {
		if !store.has(key) {
			t.Fatalf("preserved key %q was removed", key)
		}
	}
}

// TestCleanupInvocationStateStaleHandleCannotResurrect proves the regression the
// receipt exists for: after compaction a stale handle for the same settled
// delivery cannot claim a new attempt, spend classification, link a trace,
// re-admit a schedule, or rewrite the receipt.
func TestCleanupInvocationStateStaleHandleCannotResurrect(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(41)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))

	if _, err := runCleanup(store, cleanupRetention); err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	receipt := store.bytes(t, key)

	ctx := context.Background()
	state := newInvocationStateForIdentity(ctx, store, identity, testutil.DiscardLogger(),
		WithClock(cleanupNow))

	for _, invocationID := range []string{"payments/run", "other/unrecorded"} {
		started, claim, wait, err := state.TryStart(invocationID, time.Hour)
		if err != nil || started || wait != 0 ||
			claim != (invocation.Claim{}) {
			t.Fatalf("TryStart(%q) after cleanup = (started %v, claim %+v, "+
				"wait %s, err %v), want no claim", invocationID, started,
				claim, wait, err)
		}
	}
	if claimed, err := state.ClaimClassification(); err != nil || claimed {
		t.Fatalf("ClaimClassification after cleanup = (%v, %v), want a "+
			"spent claim", claimed, err)
	}
	state.RecordTrace("payments/run", "00-stale")
	if got := state.TraceReference("payments/run"); got != "" {
		t.Fatalf("TraceReference after cleanup = %q, want none", got)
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
		t.Fatalf("TryStartScheduled after cleanup = (%+v, %v), want the "+
			"terminal admission without a claim", admission, err)
	}
	admission, err = state.ReserveScheduleRejection(
		invocation.ScheduleRejectionInvalid)
	if err != nil || admission.Rejected {
		t.Fatalf("ReserveScheduleRejection after cleanup = (%+v, %v), want "+
			"no reservation", admission, err)
	}
	if authorized, err := state.AuthorizeSettlement(nil, nil); err != nil ||
		!authorized {
		t.Fatalf("AuthorizeSettlement after cleanup = (%v, %v), want the "+
			"idempotent authorization", authorized, err)
	}
	if !state.IsComplete("payments/run") || !state.IsTerminal("payments/run") {
		t.Fatal("the terminal marker did not survive compaction")
	}
	if got := store.bytes(t, key); string(got) != string(receipt) {
		t.Fatal("a stale handle rewrote the receipt")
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
	if result.Compacted != 1 || result.Preserved != 0 {
		t.Fatalf("cleanup = %+v, want the record compacted after conflicts", result)
	}
	record, err := decodeStateRecord(store.bytes(t, key))
	if err != nil || !record.SettledReceipt {
		t.Fatalf("receipt = (%+v, %v), want a compacted record", record, err)
	}
}

func TestCleanupInvocationStateCompactsAtRetentionBoundary(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(16)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Compacted != 1 || result.Retained != 0 {
		t.Fatalf("cleanup = %+v, want record compacted at retention boundary",
			result)
	}
	record, err := decodeStateRecord(store.bytes(t, key))
	if err != nil {
		t.Fatalf("decode compacted receipt: %v", err)
	}
	if !record.SettledReceipt {
		t.Fatal("record at retention boundary was not compacted")
	}
}

func TestCleanupInvocationStatePreservesMismatchedKeyBinding(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(61)
	other := cleanupIdentity(62)
	store.put(t, invocationStateKey(other),
		settledRecord(t, identity, cleanupRetention+time.Hour))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Compacted != 0 || result.Preserved != 1 {
		t.Fatalf("cleanup = %+v, want the mismatched record preserved", result)
	}
	record, err := decodeStateRecord(store.bytes(t, invocationStateKey(other)))
	if err != nil || record.SettledReceipt {
		t.Fatalf("mismatched record = (%+v, %v), want it untouched", record, err)
	}
}

// TestCleanupInvocationStatePreservesEvidenceFromAnotherGeneration pins that a
// record whose evidence belongs to a different resource generation is not
// compacted under this generation's key: compaction never rewards state that
// crosses a replacement boundary.
func TestCleanupInvocationStatePreservesEvidenceFromAnotherGeneration(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(63)
	earlier := identity
	earlier.Generation.ConsumerCreatedNanos--
	store.put(t, invocationStateKey(identity),
		settledRecord(t, earlier, cleanupRetention+time.Hour))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Compacted != 0 || result.Preserved != 1 {
		t.Fatalf("cleanup = %+v, want the foreign-generation record preserved",
			result)
	}
	record, err := decodeStateRecord(store.bytes(t, invocationStateKey(identity)))
	if err != nil || record.SettledReceipt {
		t.Fatalf("foreign-generation record = (%+v, %v), want it untouched",
			record, err)
	}
}

func TestCleanupInvocationStateListingFailureIsReported(t *testing.T) {
	store := newFakeCleanupStore()
	store.listErr = errors.New("simulated listing failure")
	if _, err := runCleanup(store, cleanupRetention); err == nil {
		t.Fatal("cleanup succeeded despite the listing failure")
	}
}

func TestCleanupInvocationStateCancellationStops(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(71)
	store.put(t, invocationStateKey(identity),
		settledRecord(t, identity, cleanupRetention+time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cleanup := stateCleanup{
		store: store, retention: cleanupRetention, now: cleanupNow,
		log: testutil.DiscardLogger(),
	}
	if _, err := cleanup.run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cleanup error = %v, want cancellation", err)
	}
	record, err := decodeStateRecord(store.bytes(t, invocationStateKey(identity)))
	if err != nil || record.SettledReceipt {
		t.Fatalf("cancelled cleanup rewrote the record: (%+v, %v)", record, err)
	}
}

func TestCleanupInvocationStateStopsAtKeyBudget(t *testing.T) {
	store := newFakeCleanupStore()
	for sequence := uint64(1); sequence <= maxCleanupKeysPerPass+2; sequence++ {
		identity := cleanupIdentity(sequence)
		store.put(t, invocationStateKey(identity),
			settledRecord(t, identity, cleanupRetention+time.Hour))
	}
	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Scanned != maxCleanupKeysPerPass ||
		result.Compacted != maxCleanupKeysPerPass {
		t.Fatalf("cleanup = %+v, want exactly %d records compacted",
			result, maxCleanupKeysPerPass)
	}
	if store.lastLister == nil || !store.lastLister.stopped {
		t.Fatal("the key lister was not stopped at the pass budget")
	}
}

func TestCleanupInvocationStateExcludesForeignKeysFromScan(t *testing.T) {
	store := newFakeCleanupStore()
	identity := cleanupIdentity(maxCleanupKeysPerPass + 1)
	key := invocationStateKey(identity)
	store.put(t, key, settledRecord(t, identity, cleanupRetention+time.Hour))

	foreign := make([]string, maxCleanupKeysPerPass)
	store.listOrder = make([]string, maxCleanupKeysPerPass+1)
	for i := 0; i < maxCleanupKeysPerPass; i++ {
		foreign[i] = "operator.foreign." + strconv.Itoa(i)
		store.put(t, foreign[i], []byte("not relay state"))
		store.listOrder[i] = foreign[i]
	}
	store.listOrder[maxCleanupKeysPerPass] = key

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if store.lastFilter != stateKeyFilter {
		t.Fatalf("list filter = %q, want %q", store.lastFilter, stateKeyFilter)
	}
	if result.Scanned != 1 || result.Compacted != 1 || result.Preserved != 0 {
		t.Fatalf("cleanup = %+v, want only the Relay record listed and compacted",
			result)
	}
	record, err := decodeStateRecord(store.bytes(t, key))
	if err != nil || !record.SettledReceipt {
		t.Fatalf("Relay record = (%+v, %v), want a compacted receipt", record, err)
	}
	for _, key := range foreign {
		if !store.has(key) {
			t.Fatalf("foreign key %q was removed", key)
		}
	}
}

func TestStateRecordValidationOfSettledReceipt(t *testing.T) {
	valid := emptyStateRecord()
	valid.Invocations["payments/run"] = stateInvocation{Phase: phaseComplete}
	valid.SettlementAuthorized = true
	valid.AckIntent = &stateAckIntent{
		Stream: "events", Consumer: "relay",
		StreamCreatedNanos:   testGeneration.StreamCreatedNanos,
		ConsumerCreatedNanos: testGeneration.ConsumerCreatedNanos,
		StreamSequence:       1, ConsumerSequence: 2,
	}
	valid.AckEvidence = &stateAckEvidence{
		Stream: "events", Consumer: "relay",
		StreamCreatedNanos:   testGeneration.StreamCreatedNanos,
		ConsumerCreatedNanos: testGeneration.ConsumerCreatedNanos,
		StreamSequence:       1, ConsumerSequence: 2,
		Proof: SettlementProofDoubleAck, AckedAtMillis: 1,
	}
	valid.SettledReceipt = true
	if err := valid.validate(); err != nil {
		t.Fatalf("valid receipt: %v", err)
	}

	withoutEvidence := valid
	withoutEvidence.AckEvidence = nil
	withoutEvidence.AckIntent = nil
	if err := withoutEvidence.validate(); err == nil {
		t.Fatal("a receipt without evidence was accepted")
	}

	withTrace := valid
	withTrace.Traces = map[string]string{"payments/run": "lineage"}
	if err := withTrace.validate(); err == nil {
		t.Fatal("a receipt with trace lineages was accepted")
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

// TestCleanupPreservesPreviousGrammarAndGenerationlessKeys pins that compaction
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
	store.put(t, generationless, settledRecord(
		t, cleanupIdentity(2), cleanupRetention+time.Hour))

	result, err := runCleanup(store, cleanupRetention)
	if err != nil {
		t.Fatalf("cleanup = %v", err)
	}
	if result.Scanned != 1 || result.Compacted != 0 || result.Preserved != 1 {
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
}
