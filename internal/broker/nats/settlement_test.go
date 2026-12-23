package nats

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/testutil"
)

const settlementInvocation = "fn/index.run"

type testDLQStore struct {
	dlq.Store

	mu      sync.Mutex
	entries map[string]dlq.Entry
	calls   int
	failErr error
}

func newTestDLQStore() *testDLQStore {
	return &testDLQStore{entries: make(map[string]dlq.Entry)}
}

func (s *testDLQStore) SaveDLQEntry(
	_ context.Context, entry dlq.Entry,
) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.failErr != nil {
		return false, s.failErr
	}
	if _, exists := s.entries[entry.ID]; exists {
		return false, nil
	}
	s.entries[entry.ID] = entry
	return true, nil
}

func (s *testDLQStore) failWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failErr = err
}

func (s *testDLQStore) saveCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *testDLQStore) savedEntry(id string) (dlq.Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[id]
	return entry, ok
}

// testGeneration is the fixed resource generation the unit fixtures bind, so
// every durable record those fixtures build is generation-scoped like a real
// delivery.
var testGeneration = ResourceGeneration{
	StreamCreatedNanos:   1700000000000000001,
	ConsumerCreatedNanos: 1700000000000000002,
}

func settlementTestIdentity(sequence uint64) MessageIdentity {
	return MessageIdentity{
		Stream: "events", Consumer: "relay", Sequence: sequence,
		Generation: testGeneration,
	}
}

func settlementDeliveryID(identity MessageIdentity) string {
	return dlq.NewDeliveryID(identity.Stream, identity.Consumer, identity.String())
}

func settlementEntry(
	identity MessageIdentity, invocationID string, attempts int,
) dlq.Entry {
	deliveryID := settlementDeliveryID(identity)
	entry := dlq.Entry{
		ID:              dlq.NewIDForDelivery(deliveryID, invocationID),
		Source:          identity.Stream,
		SourceGroup:     identity.Consumer,
		SourceMessageID: identity.String(),
		DeliveryID:      deliveryID,
		Consumer:        identity.Consumer,
		Event:           "-",
		Reason:          "exhausted",
		App:             dlq.NoHandler,
		Handler:         dlq.NoHandler,
		HandlerAttempts: attempts,
	}
	if invocationID != "" {
		app, handler, ok := strings.Cut(invocationID, "/")
		if !ok {
			panic("invalid test invocation ID")
		}
		entry.App = app
		entry.Handler = handler
	}
	return entry
}

func newSettlementTestState(
	t *testing.T, store *fakeStateStore, identity MessageIdentity,
) *invocationState {
	t.Helper()
	return newInvocationStateForIdentity(
		t.Context(), store, identity, testutil.DiscardLogger())
}

func startTestInvocation(
	t *testing.T, state *invocationState, invocationID string,
) invocation.Claim {
	t.Helper()
	started, claim, _, err := state.TryStart(invocationID, time.Second)
	if err != nil || !started {
		t.Fatalf("TryStart = (%v, %v, %v), want started", started, claim, err)
	}
	return claim
}

func completeTestInvocation(
	t *testing.T, state *invocationState, invocationID string,
) invocation.Claim {
	t.Helper()
	claim := startTestInvocation(t, state, invocationID)
	if !state.MarkComplete(invocationID, claim) {
		t.Fatal("MarkComplete = false, want true")
	}
	return claim
}

func exhaustTestInvocation(
	t *testing.T, state *invocationState, invocationID string,
) invocation.Claim {
	t.Helper()
	claim := startTestInvocation(t, state, invocationID)
	if !state.MarkExhausted(invocationID, claim) {
		t.Fatal("MarkExhausted = false, want true")
	}
	return claim
}

func stateRevision(store *fakeStateStore, identity MessageIdentity) uint64 {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.records[invocationStateKey(identity)].revision
}

func seedStateRecord(
	t *testing.T,
	store *fakeStateStore,
	identity MessageIdentity,
	record stateRecord,
) {
	t.Helper()
	data, err := encodeStateRecord(record)
	if err != nil {
		t.Fatalf("encodeStateRecord: %v", err)
	}
	if _, err := store.create(
		t.Context(), invocationStateKey(identity), data,
	); err != nil {
		t.Fatalf("seed state record: %v", err)
	}
}

func TestAuthorizeSettlementRefusesIncompleteIdentity(t *testing.T) {
	identities := map[string]MessageIdentity{
		"missing stream":   {Consumer: "relay", Sequence: 1},
		"missing consumer": {Stream: "events", Sequence: 1},
		"missing sequence": {Stream: "events", Consumer: "relay"},
	}
	for name, identity := range identities {
		t.Run(name, func(t *testing.T) {
			state := NewInvocationState(
				t.Context(), nil, identity, testutil.DiscardLogger())
			if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want error", authorized, err)
			}
		})
	}

	legacy := newInvocationState(
		t.Context(), newFakeStateStore(), "unit.key", testutil.DiscardLogger())
	if authorized, err := legacy.AuthorizeSettlement(nil, nil); err == nil || authorized {
		t.Fatalf("legacy AuthorizeSettlement = (%v, %v), want error", authorized, err)
	}
}

func TestAuthorizeSettlementBindsEntryIdentity(t *testing.T) {
	identity := settlementTestIdentity(9)
	mutations := []struct {
		name   string
		mutate func(*dlq.Entry)
	}{
		{"source", func(entry *dlq.Entry) { entry.Source = "other" }},
		{"group", func(entry *dlq.Entry) { entry.SourceGroup = "other" }},
		{"message id", func(entry *dlq.Entry) {
			entry.SourceMessageID = "other"
		}},
		{"delivery id", func(entry *dlq.Entry) {
			entry.DeliveryID = dlq.NewDeliveryID("events", "relay", "other")
		}},
		{"stable entry id", func(entry *dlq.Entry) { entry.ID = "not-stable" }},
	}
	for _, tt := range mutations {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStateStore()
			state := newSettlementTestState(t, store, identity)
			exhaustTestInvocation(t, state, settlementInvocation)
			dlqStore := newTestDLQStore()
			entry := settlementEntry(identity, settlementInvocation, 1)
			tt.mutate(&entry)

			authorized, err := state.AuthorizeSettlement(
				dlqStore, []dlq.Entry{entry})
			if err == nil || authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want error", authorized, err)
			}
			if state.SettlementAuthorized() {
				t.Fatal("settlement authorized after identity mismatch")
			}
			if dlqStore.saveCalls() != 0 {
				t.Fatalf("SaveDLQEntry calls = %d, want 0", dlqStore.saveCalls())
			}
		})
	}
}

func TestAuthorizeSettlementRequiresEvidenceForEmptyRecord(t *testing.T) {
	t.Run("missing record", func(t *testing.T) {
		identity := settlementTestIdentity(1)
		store := newFakeStateStore()
		state := newSettlementTestState(t, store, identity)
		if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want error", authorized, err)
		}
		if state.SettlementAuthorized() {
			t.Fatal("missing record became authorized")
		}
	})

	t.Run("unclassified existing record", func(t *testing.T) {
		identity := settlementTestIdentity(2)
		store := newFakeStateStore()
		state := newSettlementTestState(t, store, identity)
		state.RecordTrace(settlementInvocation, "00-trace")
		if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want error", authorized, err)
		}
		if state.SettlementAuthorized() {
			t.Fatal("unclassified record became authorized")
		}
	})

	t.Run("classified empty record", func(t *testing.T) {
		identity := settlementTestIdentity(3)
		store := newFakeStateStore()
		state := newSettlementTestState(t, store, identity)
		if claimed, err := state.ClaimClassification(); err != nil || !claimed {
			t.Fatalf("ClaimClassification = (%v, %v), want true", claimed, err)
		}
		authorized, err := state.AuthorizeSettlement(nil, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
		}
		if !state.SettlementAuthorized() {
			t.Fatal("SettlementAuthorized = false, want true")
		}
	})

	t.Run("pinned descriptor without invocation", func(t *testing.T) {
		identity := settlementTestIdentity(4)
		store := newFakeStateStore()
		seedStateRecord(t, store, identity, stateRecord{
			Classified: true,
			Descriptor: &stateDescriptor{
				Schedule: "nightly", Handler: "index.run",
			},
		})
		state := newSettlementTestState(t, store, identity)
		if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want error", authorized, err)
		}
	})
}

func TestAuthorizeSettlementPlaceholderRules(t *testing.T) {
	t.Run("no handler placeholder accepted", func(t *testing.T) {
		identity := settlementTestIdentity(10)
		store := newFakeStateStore()
		state := newSettlementTestState(t, store, identity)
		if claimed, err := state.ClaimClassification(); err != nil || !claimed {
			t.Fatalf("ClaimClassification = (%v, %v), want true", claimed, err)
		}
		dlqStore := newTestDLQStore()
		entry := settlementEntry(identity, "", 0)
		authorized, err := state.AuthorizeSettlement(dlqStore, []dlq.Entry{entry})
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
		}
		if _, ok := dlqStore.savedEntry(entry.ID); !ok {
			t.Fatal("placeholder row was not persisted")
		}
	})

	t.Run("empty attribution placeholder accepted", func(t *testing.T) {
		identity := settlementTestIdentity(11)
		store := newFakeStateStore()
		state := newSettlementTestState(t, store, identity)
		if claimed, err := state.ClaimClassification(); err != nil || !claimed {
			t.Fatalf("ClaimClassification = (%v, %v), want true", claimed, err)
		}
		entry := settlementEntry(identity, "", 0)
		entry.App = ""
		entry.Handler = ""
		if authorized, err := state.AuthorizeSettlement(
			newTestDLQStore(), []dlq.Entry{entry},
		); err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
		}
	})

	rejections := []struct {
		name    string
		entry   func(MessageIdentity) dlq.Entry
		prepare func(*testing.T, *invocationState)
	}{
		{
			"positive handler attempts",
			func(identity MessageIdentity) dlq.Entry {
				return settlementEntry(identity, "", 1)
			},
			func(t *testing.T, state *invocationState) {
				if claimed, err := state.ClaimClassification(); err != nil || !claimed {
					t.Fatalf("ClaimClassification = (%v, %v), want true", claimed, err)
				}
			},
		},
		{
			"wrong stable placeholder ID",
			func(identity MessageIdentity) dlq.Entry {
				entry := settlementEntry(identity, "", 0)
				entry.ID = dlq.NewIDForDelivery(
					settlementDeliveryID(identity), settlementInvocation)
				return entry
			},
			func(t *testing.T, state *invocationState) {
				if claimed, err := state.ClaimClassification(); err != nil || !claimed {
					t.Fatalf("ClaimClassification = (%v, %v), want true", claimed, err)
				}
			},
		},
		{
			"incomplete attribution",
			func(identity MessageIdentity) dlq.Entry {
				entry := settlementEntry(identity, "", 0)
				entry.App = dlq.NoHandler
				entry.Handler = "index.run"
				return entry
			},
			func(t *testing.T, state *invocationState) {
				if claimed, err := state.ClaimClassification(); err != nil || !claimed {
					t.Fatalf("ClaimClassification = (%v, %v), want true", claimed, err)
				}
			},
		},
		{
			"placeholder for invoked delivery",
			func(identity MessageIdentity) dlq.Entry {
				return settlementEntry(identity, "", 0)
			},
			func(t *testing.T, state *invocationState) {
				completeTestInvocation(t, state, settlementInvocation)
			},
		},
	}
	for _, tt := range rejections {
		t.Run(tt.name, func(t *testing.T) {
			identity := settlementTestIdentity(12)
			store := newFakeStateStore()
			state := newSettlementTestState(t, store, identity)
			tt.prepare(t, state)
			dlqStore := newTestDLQStore()
			entry := tt.entry(identity)
			authorized, err := state.AuthorizeSettlement(
				dlqStore, []dlq.Entry{entry})
			if err == nil || authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want error", authorized, err)
			}
			if dlqStore.saveCalls() != 0 {
				t.Fatalf("SaveDLQEntry calls = %d, want 0", dlqStore.saveCalls())
			}
		})
	}
}

func TestAuthorizeSettlementScheduleRejections(t *testing.T) {
	t.Run("invalid requires placeholder", func(t *testing.T) {
		identity := settlementTestIdentity(20)
		store := newFakeStateStore()
		state := newSettlementTestState(t, store, identity)
		admission, err := state.ReserveScheduleRejection(
			invocation.ScheduleRejectionInvalid)
		if err != nil || !admission.Rejected ||
			admission.Rejection != invocation.ScheduleRejectionInvalid {
			t.Fatalf("ReserveScheduleRejection = (%+v, %v)", admission, err)
		}
		if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
			t.Fatalf("missing placeholder = (%v, %v), want error", authorized, err)
		}
		entry := settlementEntry(identity, "", 0)
		if authorized, err := state.AuthorizeSettlement(
			newTestDLQStore(), []dlq.Entry{entry},
		); err != nil || !authorized {
			t.Fatalf("with placeholder = (%v, %v), want true", authorized, err)
		}
	})

	t.Run("obsolete accepts no rows", func(t *testing.T) {
		identity := settlementTestIdentity(21)
		store := newFakeStateStore()
		state := newSettlementTestState(t, store, identity)
		admission, err := state.ReserveScheduleRejection(
			invocation.ScheduleRejectionObsolete)
		if err != nil || !admission.Rejected ||
			admission.Rejection != invocation.ScheduleRejectionObsolete {
			t.Fatalf("ReserveScheduleRejection = (%+v, %v)", admission, err)
		}
		if authorized, err := state.AuthorizeSettlement(nil, nil); err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
		}

		other := newSettlementTestState(t, newFakeStateStore(), identity)
		if _, err := other.ReserveScheduleRejection(
			invocation.ScheduleRejectionObsolete); err != nil {
			t.Fatalf("ReserveScheduleRejection: %v", err)
		}
		entry := settlementEntry(identity, "", 0)
		authorized, err := other.AuthorizeSettlement(
			newTestDLQStore(), []dlq.Entry{entry})
		if err == nil || authorized {
			t.Fatalf("obsolete with row = (%v, %v), want error", authorized, err)
		}
	})
}

func TestAuthorizeSettlementTerminalAndDLQRequirements(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(*testing.T, *invocationState)
		entries func(MessageIdentity) []dlq.Entry
		wantErr bool
	}{
		{
			"complete without rows",
			func(t *testing.T, state *invocationState) {
				completeTestInvocation(t, state, settlementInvocation)
			},
			func(MessageIdentity) []dlq.Entry { return nil },
			false,
		},
		{
			"complete with real row",
			func(t *testing.T, state *invocationState) {
				completeTestInvocation(t, state, settlementInvocation)
			},
			func(identity MessageIdentity) []dlq.Entry {
				return []dlq.Entry{settlementEntry(identity, settlementInvocation, 1)}
			},
			true,
		},
		{
			"running marker",
			func(t *testing.T, state *invocationState) {
				startTestInvocation(t, state, settlementInvocation)
			},
			func(MessageIdentity) []dlq.Entry { return nil },
			true,
		},
		{
			"failed marker awaiting retry",
			func(t *testing.T, state *invocationState) {
				claim := startTestInvocation(t, state, settlementInvocation)
				if !state.RecordFailure(settlementInvocation, claim, time.Second) {
					t.Fatal("RecordFailure = false, want true")
				}
			},
			func(MessageIdentity) []dlq.Entry { return nil },
			true,
		},
		{
			"exhausted missing row",
			func(t *testing.T, state *invocationState) {
				exhaustTestInvocation(t, state, settlementInvocation)
			},
			func(MessageIdentity) []dlq.Entry { return nil },
			true,
		},
		{
			"exhausted wrong attempts",
			func(t *testing.T, state *invocationState) {
				exhaustTestInvocation(t, state, settlementInvocation)
			},
			func(identity MessageIdentity) []dlq.Entry {
				return []dlq.Entry{settlementEntry(identity, settlementInvocation, 2)}
			},
			true,
		},
		{
			"exhausted mismatched attribution",
			func(t *testing.T, state *invocationState) {
				exhaustTestInvocation(t, state, settlementInvocation)
			},
			func(identity MessageIdentity) []dlq.Entry {
				return []dlq.Entry{settlementEntry(identity, "other/handler", 1)}
			},
			true,
		},
		{
			"exhausted extra row",
			func(t *testing.T, state *invocationState) {
				exhaustTestInvocation(t, state, settlementInvocation)
			},
			func(identity MessageIdentity) []dlq.Entry {
				return []dlq.Entry{
					settlementEntry(identity, settlementInvocation, 1),
					settlementEntry(identity, "other/handler", 1),
				}
			},
			true,
		},
		{
			"exhausted matching row",
			func(t *testing.T, state *invocationState) {
				exhaustTestInvocation(t, state, settlementInvocation)
			},
			func(identity MessageIdentity) []dlq.Entry {
				return []dlq.Entry{settlementEntry(identity, settlementInvocation, 1)}
			},
			false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			identity := settlementTestIdentity(30)
			store := newFakeStateStore()
			state := newSettlementTestState(t, store, identity)
			tt.prepare(t, state)
			dlqStore := newTestDLQStore()
			authorized, err := state.AuthorizeSettlement(
				dlqStore, tt.entries(identity))
			if tt.wantErr {
				if err == nil || authorized {
					t.Fatalf("AuthorizeSettlement = (%v, %v), want error", authorized, err)
				}
				if state.SettlementAuthorized() {
					t.Fatal("failed authorization marked authorized")
				}
				return
			}
			if err != nil || !authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
			}
			if !state.SettlementAuthorized() {
				t.Fatal("SettlementAuthorized = false, want true")
			}
		})
	}
}

func TestAuthorizeSettlementPersistenceRetryAndMonotonicity(t *testing.T) {
	identity := settlementTestIdentity(40)
	store := newFakeStateStore()
	state := newSettlementTestState(t, store, identity)
	exhaustTestInvocation(t, state, settlementInvocation)
	entry := settlementEntry(identity, settlementInvocation, 1)

	if authorized, err := state.AuthorizeSettlement(
		nil, []dlq.Entry{entry},
	); err == nil || authorized {
		t.Fatalf("nil store = (%v, %v), want error", authorized, err)
	}

	dlqStore := newTestDLQStore()
	saveErr := errors.New("dead-letter store unavailable")
	dlqStore.failWith(saveErr)
	authorized, err := state.AuthorizeSettlement(dlqStore, []dlq.Entry{entry})
	if authorized || !errors.Is(err, saveErr) {
		t.Fatalf("failed save = (%v, %v), want wrapped error", authorized, err)
	}
	if state.SettlementAuthorized() {
		t.Fatal("failed save marked settlement authorized")
	}
	revision := stateRevision(store, identity)
	started, claim, _, err := state.TryStart(settlementInvocation, time.Second)
	if err != nil || started || claim.Attempt != 1 {
		t.Fatalf("terminal state after failed save = (%v, %v, %v)",
			started, claim, err)
	}
	if got := stateRevision(store, identity); got != revision {
		t.Fatalf("revision after read-only check = %d, want %d", got, revision)
	}

	dlqStore.failWith(nil)
	authorized, err = state.AuthorizeSettlement(dlqStore, []dlq.Entry{entry})
	if err != nil || !authorized {
		t.Fatalf("retry = (%v, %v), want true", authorized, err)
	}
	if !state.SettlementAuthorized() {
		t.Fatal("SettlementAuthorized = false after retry")
	}
	if _, ok := dlqStore.savedEntry(entry.ID); !ok {
		t.Fatal("retry did not persist the stable DLQ row")
	}
	if got := dlqStore.saveCalls(); got != 2 {
		t.Fatalf("SaveDLQEntry calls = %d, want 2", got)
	}
	revision = stateRevision(store, identity)
	if authorized, err := state.AuthorizeSettlement(nil, nil); err != nil || !authorized {
		t.Fatalf("repeat authorization = (%v, %v), want true", authorized, err)
	}
	if got := stateRevision(store, identity); got != revision {
		t.Fatalf("repeat authorization revised record: %d, want %d", got, revision)
	}
}

func TestAuthorizeSettlementBlocksNewClaimsAndMutations(t *testing.T) {
	identity := settlementTestIdentity(50)
	store := newFakeStateStore()
	state := newSettlementTestState(t, store, identity)
	desc := invocation.ScheduleDescriptor{
		Schedule: "nightly",
		Handler:  "index.run",
		Timeout:  time.Second,
		Retries:  1,
	}
	invocationFor := func(d invocation.ScheduleDescriptor) string {
		return "fn/" + d.Handler
	}
	admission, err := state.TryStartScheduled(
		desc, time.Second, invocation.ScheduleRejectionNone, invocationFor)
	if err != nil || !admission.Started {
		t.Fatalf("TryStartScheduled = (%+v, %v), want started", admission, err)
	}
	if !state.MarkComplete(settlementInvocation, admission.Claim) {
		t.Fatal("MarkComplete = false, want true")
	}
	if authorized, err := state.AuthorizeSettlement(nil, nil); err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
	}
	revision := stateRevision(store, identity)

	started, claim, _, err := state.TryStart(settlementInvocation, time.Second)
	if err != nil || started || claim.Attempt != 0 {
		t.Fatalf("TryStart existing = (%v, %+v, %v), want terminal skip",
			started, claim, err)
	}
	started, claim, _, err = state.TryStart("new/handler", time.Second)
	if err != nil || started || claim.Attempt != 0 {
		t.Fatalf("TryStart new = (%v, %+v, %v), want refused claim",
			started, claim, err)
	}
	admission, err = state.TryStartScheduled(
		desc, time.Second, invocation.ScheduleRejectionNone, invocationFor)
	if err != nil || admission.Started || admission.Rejected ||
		admission.Claim.Attempt != 0 || admission.Descriptor != desc {
		t.Fatalf("TryStartScheduled after auth = (%+v, %v)", admission, err)
	}
	claimed, err := state.ClaimClassification()
	if err != nil || claimed {
		t.Fatalf("ClaimClassification = (%v, %v), want false", claimed, err)
	}
	state.RecordTrace(settlementInvocation, "00-trace")
	if got := state.TraceReference(settlementInvocation); got != "" {
		t.Fatalf("TraceReference = %q, want empty", got)
	}
	if admission, err := state.ReserveScheduleRejection(
		invocation.ScheduleRejectionInvalid,
	); err != nil || admission.Rejected {
		t.Fatalf("ReserveScheduleRejection = (%+v, %v), want no-op", admission, err)
	}
	if got := stateRevision(store, identity); got != revision {
		t.Fatalf("authorized state revised: %d, want %d", got, revision)
	}
}

func TestAuthorizeSettlementExhaustedScheduleAdmission(t *testing.T) {
	identity := settlementTestIdentity(51)
	store := newFakeStateStore()
	state := newSettlementTestState(t, store, identity)
	desc := invocation.ScheduleDescriptor{
		Schedule: "nightly",
		Handler:  "index.run",
		Timeout:  time.Second,
		Retries:  1,
	}
	invocationFor := func(d invocation.ScheduleDescriptor) string {
		return "fn/" + d.Handler
	}
	admission, err := state.TryStartScheduled(
		desc, time.Second, invocation.ScheduleRejectionNone, invocationFor)
	if err != nil || !admission.Started {
		t.Fatalf("TryStartScheduled = (%+v, %v), want started", admission, err)
	}
	if !state.MarkExhausted(settlementInvocation, admission.Claim) {
		t.Fatal("MarkExhausted = false, want true")
	}
	entry := settlementEntry(identity, settlementInvocation, admission.Claim.Attempt)
	if authorized, err := state.AuthorizeSettlement(
		newTestDLQStore(), []dlq.Entry{entry},
	); err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
	}
	revision := stateRevision(store, identity)

	started, claim, _, err := state.TryStart(settlementInvocation, time.Second)
	if err != nil || started || claim.Attempt != admission.Claim.Attempt {
		t.Fatalf("TryStart = (%v, %+v, %v), want exhausted skip",
			started, claim, err)
	}
	next, err := state.TryStartScheduled(
		desc, time.Second, invocation.ScheduleRejectionNone, invocationFor)
	if err != nil || next.Started || next.Rejected ||
		next.Claim.Attempt != admission.Claim.Attempt ||
		next.Descriptor != desc {
		t.Fatalf("TryStartScheduled = (%+v, %v), want exhausted admission", next, err)
	}
	if got := stateRevision(store, identity); got != revision {
		t.Fatalf("authorized state revised: %d, want %d", got, revision)
	}
}

func TestAuthorizedScheduleAdmissionRejectionOutcomes(t *testing.T) {
	tests := []struct {
		name      string
		rejection invocation.ScheduleRejection
		entry     bool
	}{
		{"invalid", invocation.ScheduleRejectionInvalid, true},
		{"obsolete", invocation.ScheduleRejectionObsolete, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			identity := settlementTestIdentity(60)
			store := newFakeStateStore()
			state := newSettlementTestState(t, store, identity)
			if _, err := state.ReserveScheduleRejection(tt.rejection); err != nil {
				t.Fatalf("ReserveScheduleRejection: %v", err)
			}
			dlqStore := newTestDLQStore()
			var entries []dlq.Entry
			if tt.entry {
				entries = []dlq.Entry{settlementEntry(identity, "", 0)}
			}
			if authorized, err := state.AuthorizeSettlement(
				dlqStore, entries,
			); err != nil || !authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
			}
			desc := invocation.ScheduleDescriptor{
				Schedule: "nightly", Handler: "index.run", Timeout: time.Second,
			}
			admission, err := state.TryStartScheduled(
				desc, time.Second, invocation.ScheduleRejectionNone,
				func(d invocation.ScheduleDescriptor) string {
					return "fn/" + d.Handler
				},
			)
			if err != nil || admission.Started || !admission.Rejected ||
				admission.Rejection != tt.rejection {
				t.Fatalf("TryStartScheduled = (%+v, %v), want rejected %v",
					admission, err, tt.rejection)
			}
		})
	}
}

func TestAuthorizedScheduleAdmissionFailsClosed(t *testing.T) {
	invocationFor := func(d invocation.ScheduleDescriptor) string {
		return "fn/" + d.Handler
	}
	tests := []struct {
		name   string
		record stateRecord
	}{
		{
			"non-terminal marker",
			stateRecord{
				SettlementAuthorized: true,
				Invocations: map[string]stateInvocation{
					settlementInvocation: {
						Attempt: 1, Token: "token", Phase: phaseRunning,
						DeadlineMillis: 1,
					},
				},
			},
		},
		{
			"descriptor missing mapped invocation",
			stateRecord{
				SettlementAuthorized: true,
				Descriptor: &stateDescriptor{
					Schedule: "nightly", Handler: "index.run",
				},
				Invocations: map[string]stateInvocation{
					"fn/other.run": {Phase: phaseComplete},
				},
			},
		},
		{
			"no descriptor or marker",
			stateRecord{SettlementAuthorized: true, Classified: true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := authorizedScheduleAdmission(
				tt.record, invocationFor,
			); err == nil {
				t.Fatal("authorizedScheduleAdmission succeeded, want error")
			}
		})
	}
}

func TestStateRecordValidationOfSettlementAuthorization(t *testing.T) {
	invalid := map[string]string{
		"unclassified empty": `{"schema":2,"settlement_authorized":true}`,
		"descriptor without invocation": `{"schema":2,"settlement_authorized":true,` +
			`"descriptor":{"schedule":"nightly","handler":"index.run"}}`,
		"active marker": `{"schema":2,"settlement_authorized":true,` +
			`"classified":true,"invocations":{"fn/index.run":{` +
			`"attempt":1,"token":"token","phase":"running","deadline_ms":1}}}`,
		"unknown dlq persistence": `{"schema":2,"settlement_authorized":true,` +
			`"classified":true,"dlq_persistence":"maybe"}`,
		"dlq persistence without authorization": `{"schema":2,"classified":true,` +
			`"dlq_persistence":"none"}`,
	}
	for name, data := range invalid {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeStateRecord([]byte(data)); err == nil {
				t.Fatal("decodeStateRecord succeeded, want error")
			}
		})
	}

	valid := []string{
		`{"schema":2,"settlement_authorized":true,"classified":true}`,
		`{"schema":2,"settlement_authorized":true,` +
			`"classified":true,"dlq_persistence":"none"}`,
		`{"schema":2,"settlement_authorized":true,` +
			`"classified":true,"invocations":{"fn/index.run":{` +
			`"attempt":0,"phase":"complete","deployment_generation":0}}}`,
	}
	for _, data := range valid {
		if _, err := decodeStateRecord([]byte(data)); err != nil {
			t.Fatalf("decodeStateRecord(%s): %v", data, err)
		}
	}
}
