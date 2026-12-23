package nats

import (
	"context"
	"fmt"
	"regexp"
	"sync"
	"testing"
	"time"

	"relay/internal/invocation"
	"relay/internal/testutil"
	"relay/internal/testutil/brokertest"
)

// fakeStateStore is an in-memory revision CAS store. It keeps the lifecycle
// contract unit-testable without a NATS server; the integration suite runs the
// same conformance scenarios against real JetStream.
type fakeStateStore struct {
	mu      sync.Mutex
	records map[string]fakeStateRecord
}

type fakeStateRecord struct {
	value    []byte
	revision uint64
}

func newFakeStateStore() *fakeStateStore {
	return &fakeStateStore{records: make(map[string]fakeStateRecord)}
}

func (f *fakeStateStore) get(
	ctx context.Context, key string,
) ([]byte, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	record, ok := f.records[key]
	if !ok {
		return nil, 0, errStateKeyNotFound
	}
	return append([]byte(nil), record.value...), record.revision, nil
}

func (f *fakeStateStore) create(
	ctx context.Context, key string, value []byte,
) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.records[key]; ok {
		return 0, errStateConflict
	}
	f.records[key] = fakeStateRecord{value: append([]byte(nil), value...), revision: 1}
	return 1, nil
}

func (f *fakeStateStore) update(
	ctx context.Context, key string, value []byte, revision uint64,
) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	record, ok := f.records[key]
	if !ok {
		return 0, errStateKeyNotFound
	}
	if record.revision != revision {
		return 0, errStateConflict
	}
	next := record.revision + 1
	f.records[key] = fakeStateRecord{value: append([]byte(nil), value...), revision: next}
	return next, nil
}

func (f *fakeStateStore) delete(
	ctx context.Context, key string, revision uint64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	record, ok := f.records[key]
	if !ok {
		return errStateKeyNotFound
	}
	if record.revision != revision {
		return errStateConflict
	}
	delete(f.records, key)
	return nil
}

func TestInvocationStateConformance(t *testing.T) {
	store := newFakeStateStore()
	log := testutil.DiscardLogger()

	var clockMu sync.Mutex
	now := time.Now()
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	var identitiesMu sync.Mutex
	identities := make(map[string]string)
	fixture := brokertest.InvocationStateFixture{
		NewState: func(tb testing.TB, msgID string) invocation.State {
			tb.Helper()
			identitiesMu.Lock()
			key, ok := identities[msgID]
			if !ok {
				key = fmt.Sprintf("unit.%d", len(identities)+1)
				identities[msgID] = key
			}
			identitiesMu.Unlock()
			return newInvocationState(
				context.Background(), store, key, log, WithClock(clock))
		},
		Advance: advance,
	}
	brokertest.RunInvocationStateConformance(t, fixture)
}

func TestInvocationStateKeyIsScopedAndKeySafe(t *testing.T) {
	first := invocationStateKey(MessageIdentity{
		Stream: "events", Consumer: "relay:workers", Sequence: 7,
	})
	second := invocationStateKey(MessageIdentity{
		Stream: "events:relay", Consumer: "workers", Sequence: 7,
	})
	if first == second {
		t.Fatalf("scoped identities collided on %q", first)
	}
	if got := invocationStateKey(MessageIdentity{
		Stream: "events", Consumer: "relay:workers", Sequence: 7,
	}); got != first {
		t.Fatalf("identity key is not deterministic: %q vs %q", got, first)
	}
	safe := regexp.MustCompile(`^[A-Za-z0-9._=-]+$`)
	for _, key := range []string{
		first,
		invocationStateKey(MessageIdentity{}),
		invocationStateKey(MessageIdentity{Stream: "s", Consumer: "c", Sequence: 1}),
	} {
		if !safe.MatchString(key) {
			t.Errorf("key %q contains characters JetStream KV rejects", key)
		}
	}
}

func TestInvocationStateRejectsCorruptRecords(t *testing.T) {
	identity := MessageIdentity{Stream: "events", Consumer: "relay", Sequence: 1}
	key := invocationStateKey(identity)
	tests := []struct {
		name string
		data string
	}{
		{"invalid json", `not json`},
		{"unknown schema", `{"schema":3}`},
		{"negative schema", `{"schema":-1}`},
		{"unknown field", `{"schema":2,"future":true}`},
		{"trailing data", `{"schema":2}{}`},
		{"missing invocation generation", `{"schema":2,"invocations":{"a/b":{"attempt":1,"token":"t","phase":"running","deadline_ms":1}}}`},
		{"null invocation generation", `{"schema":2,"invocations":{"a/b":{"attempt":1,"token":"t","phase":"running","deadline_ms":1,"deployment_generation":null}}}`},
		{"unknown invocation field", `{"schema":2,"invocations":{"a/b":{"attempt":1,"token":"t","phase":"running","deployment_generation":0,"future":true}}}`},
		{"unknown phase", `{"schema":2,"invocations":{"a/b":{"attempt":1,"token":"t","phase":"mystery"}}}`},
		{"zero attempt active", `{"schema":2,"invocations":{"a/b":{"attempt":0,"token":"t","phase":"running"}}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStateStore()
			store.records[key] = fakeStateRecord{value: []byte(tt.data), revision: 1}
			state := newInvocationState(
				t.Context(), store, key, testutil.DiscardLogger())

			if state.IsComplete("a/b") {
				t.Error("corrupt record reads complete")
			}
			if state.IsTerminal("a/b") {
				t.Error("corrupt record reads terminal")
			}
			if got := state.TraceReference("a/b"); got != "" {
				t.Errorf("trace reference = %q, want empty", got)
			}
			if _, ok := state.ScheduleDescriptor(); ok {
				t.Error("corrupt record exposed a schedule descriptor")
			}
			if _, err := state.ClaimClassification(); err == nil {
				t.Error("classification claim succeeded on a corrupt record")
			}
			if _, _, _, err := state.TryStart("a/b", time.Second); err == nil {
				t.Error("TryStart succeeded on a corrupt record")
			}
			store.mu.Lock()
			got := append([]byte(nil), store.records[key].value...)
			store.mu.Unlock()
			if string(got) != tt.data {
				t.Errorf("corrupt record changed to %s", got)
			}
			if _, err := state.ReserveScheduleRejection(
				invocation.ScheduleRejectionInvalid); err == nil {
				t.Error("rejection reservation succeeded on a corrupt record")
			}
		})
	}
}

func TestTryStartScheduledRequiresCurrentDeploymentGeneration(t *testing.T) {
	newState := func(ctx context.Context) (*invocationState, *fakeStateStore, string) {
		store := newFakeStateStore()
		key := "unit.schedule-generation"
		return newInvocationState(ctx, store, key, testutil.DiscardLogger()), store, key
	}
	desc := invocation.ScheduleDescriptor{
		Schedule: "daily", Handler: "run", Timeout: time.Second,
	}
	invoke := func(invocation.ScheduleDescriptor) string { return "app/run" }
	t.Run("coordinated generation required", func(t *testing.T) {
		state, _, _ := newState(invocation.WithMatchingEligibility(
			context.Background(), invocation.MatchingEligibility{
				Complete: true, DeploymentEnabled: true,
			}))
		if _, err := state.TryStartScheduled(
			desc, 0, invocation.ScheduleRejectionNone, invoke); err == nil {
			t.Fatal("TryStartScheduled accepted a coordinated snapshot without generation")
		}
	})
	t.Run("newer existing marker preserved", func(t *testing.T) {
		ctx := invocation.WithMatchingEligibility(context.Background(),
			invocation.MatchingEligibility{
				Complete: true, DeploymentEnabled: true, DeploymentGeneration: 2,
			})
		state, _, _ := newState(ctx)
		if err := state.mutate(ctx, func(record *stateRecord) (bool, error) {
			record.Invocations["app/run"] = stateInvocation{
				Attempt: 1, Phase: phaseComplete, DeploymentGeneration: 3,
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := state.TryStartScheduled(
			desc, 0, invocation.ScheduleRejectionNone, invoke); err == nil {
			t.Fatal("TryStartScheduled accepted a marker from a newer generation")
		}
	})
}

func TestDecodeStateRecordValidatesSchema(t *testing.T) {
	valid, err := encodeStateRecord(stateRecord{
		Invocations: map[string]stateInvocation{
			"app/handler": {
				Attempt: 1, Token: "token", Phase: phaseRunning, DeadlineMillis: 10,
			},
		},
		Traces: map[string]string{"app/handler": "00-trace"},
	})
	if err != nil {
		t.Fatalf("encodeStateRecord: %v", err)
	}
	decoded, err := decodeStateRecord(valid)
	if err != nil {
		t.Fatalf("decodeStateRecord(valid): %v", err)
	}
	if decoded.Schema != stateSchemaVersion {
		t.Fatalf("decoded schema = %d, want %d", decoded.Schema, stateSchemaVersion)
	}
	if got := decoded.Invocations["app/handler"]; got.Phase != phaseRunning {
		t.Fatalf("decoded phase = %q, want running", got.Phase)
	}
}

func TestMarkerOfUnknownPhaseIsProtected(t *testing.T) {
	if got := markerOf(stateInvocation{Phase: statePhase("unknown")}, 100); got != markerProtected {
		t.Fatalf("markerOf unknown phase = %v, want protected", got)
	}
}
