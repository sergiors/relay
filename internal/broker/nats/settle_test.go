package nats

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/dlq"
	"relay/internal/testutil"
)

var settlementTestNow = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

// fakeAckHandle stands in for an acquired jetstream.Msg. It records how many
// acknowledgment requests reached the server boundary and lets a test observe
// the durable record before the request is sent.
type fakeAckHandle struct {
	mu              sync.Mutex
	meta            *jetstream.MsgMetadata
	metaErr         error
	doubleAckErr    error
	inProgressErr   error
	ackCalls        int
	inProgressCalls int
	onDoubleAck     func()
	onInProgress    func()
}

func (h *fakeAckHandle) Metadata() (*jetstream.MsgMetadata, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.metaErr != nil {
		return nil, h.metaErr
	}
	meta := *h.meta
	return &meta, nil
}

func (h *fakeAckHandle) InProgress() error {
	h.mu.Lock()
	h.inProgressCalls++
	err := h.inProgressErr
	hook := h.onInProgress
	h.mu.Unlock()
	if hook != nil {
		hook()
	}
	return err
}

func (h *fakeAckHandle) inProgressCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.inProgressCalls
}

func (h *fakeAckHandle) DoubleAck(ctx context.Context) error {
	h.mu.Lock()
	h.ackCalls++
	err := h.doubleAckErr
	hook := h.onDoubleAck
	h.mu.Unlock()
	if hook != nil {
		hook()
	}
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}
	return err
}

func (h *fakeAckHandle) calls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ackCalls
}

func newTestAckHandle(identity MessageIdentity, consumerSequence uint64) *fakeAckHandle {
	return &fakeAckHandle{meta: &jetstream.MsgMetadata{
		Stream:   identity.Stream,
		Consumer: identity.Consumer,
		Sequence: jetstream.SequencePair{
			Stream:   identity.Sequence,
			Consumer: consumerSequence,
		},
		NumDelivered: 1,
	}}
}

// fakeAckFloor answers the consumer acknowledgment floor from a fixture.
type fakeAckFloor struct {
	mu    sync.Mutex
	floor jetstream.SequencePair
	err   error
	calls int
}

func (f *fakeAckFloor) ackFloor(
	context.Context, MessageIdentity,
) (jetstream.SequencePair, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.floor, f.err
}

func (f *fakeAckFloor) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// markDLQStore records the dead-letter settlement marks settlement performs.
type markDLQStore struct {
	dlq.Store

	mu          sync.Mutex
	calls       int
	failFirst   bool
	deliveryIDs []string
}

var errMarkUnavailable = errors.New("dead-letter settlement mark unavailable")

func (s *markDLQStore) MarkDLQDeliverySettled(
	_ context.Context, deliveryID string, _ time.Time,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.deliveryIDs = append(s.deliveryIDs, deliveryID)
	if s.failFirst && s.calls == 1 {
		return errMarkUnavailable
	}
	return nil
}

func (s *markDLQStore) markCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *markDLQStore) lastDeliveryID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.deliveryIDs) == 0 {
		return ""
	}
	return s.deliveryIDs[len(s.deliveryIDs)-1]
}

// failingUpdateStore fails one numbered update, so a test can distinguish an
// intent write from an evidence write.
type failingUpdateStore struct {
	*fakeStateStore

	mu      sync.Mutex
	updates int
	failAt  int
}

func (s *failingUpdateStore) update(
	ctx context.Context, key string, value []byte, revision uint64,
) (uint64, error) {
	s.mu.Lock()
	s.updates++
	fail := s.failAt != 0 && s.updates == s.failAt
	s.mu.Unlock()
	if fail {
		return 0, errors.New("invocation state update unavailable")
	}
	return s.fakeStateStore.update(ctx, key, value, revision)
}

func testSettlementDeliveryID(identity MessageIdentity) string {
	return dlq.NewDeliveryID(identity.Stream, identity.Consumer, identity.String())
}

func seedAuthorizedRecord(
	t *testing.T, store stateStore, identity MessageIdentity,
) {
	t.Helper()
	data, err := encodeStateRecord(stateRecord{
		Classified:           true,
		SettlementAuthorized: true,
	})
	if err != nil {
		t.Fatalf("encodeStateRecord: %v", err)
	}
	if _, err := store.create(
		context.Background(), invocationStateKey(identity), data,
	); err != nil {
		t.Fatalf("seed authorized record: %v", err)
	}
}

func readSettlementRecord(
	t *testing.T, store stateStore, identity MessageIdentity,
) (stateRecord, bool) {
	t.Helper()
	data, _, err := store.get(
		context.Background(), invocationStateKey(identity))
	if errors.Is(err, errStateKeyNotFound) {
		return stateRecord{}, false
	}
	if err != nil {
		t.Fatalf("read settlement record: %v", err)
	}
	record, err := decodeStateRecord(data)
	if err != nil {
		t.Fatalf("decode settlement record: %v", err)
	}
	return record, true
}

// fakeGeneration answers the pre-ACK resource generation check.
type fakeGeneration struct {
	mu  sync.Mutex
	err error
}

func (f *fakeGeneration) verifyConsumerGeneration(
	context.Context, MessageIdentity,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

func (f *fakeGeneration) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func newTestSettlement(
	store stateStore,
	identity MessageIdentity,
	handle ackHandle,
	floor ackFloorSource,
	storeDLQ dlq.Store,
) *settlement {
	state := newInvocationStateForIdentity(
		context.Background(), store, identity, testutil.DiscardLogger(),
		WithClock(func() time.Time { return settlementTestNow }),
	)
	return &settlement{
		identity:   identity,
		handle:     handle,
		state:      state,
		floor:      floor,
		generation: &fakeGeneration{},
		store:      storeDLQ,
		log:        testutil.DiscardLogger(),
	}
}

func TestSettleDeliveryRequiresScopedIdentityStoreAndHandle(t *testing.T) {
	backend := &Backend{
		config: Config{Stream: "events", Consumer: "relay"},
		log:    testutil.DiscardLogger(),
	}
	valid := TransportMessage{
		Identity: settlementTestIdentity(1),
		ack:      newTestAckHandle(settlementTestIdentity(1), 1),
	}
	for name, message := range map[string]TransportMessage{
		"missing stream": {
			Identity: MessageIdentity{Consumer: "relay", Sequence: 1},
		},
		"missing consumer": {
			Identity: MessageIdentity{Stream: "events", Sequence: 1},
		},
		"missing sequence": {
			Identity: MessageIdentity{Stream: "events", Consumer: "relay"},
		},
		"foreign stream": {
			Identity: MessageIdentity{Stream: "other", Consumer: "relay", Sequence: 1},
		},
		"missing handle": {
			Identity: settlementTestIdentity(1),
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := backend.SettleDelivery(
				t.Context(), message, &markDLQStore{},
			); err == nil {
				t.Fatal("SettleDelivery succeeded, want a refusal")
			}
		})
	}
	if _, err := backend.SettleDelivery(t.Context(), valid, nil); err == nil {
		t.Fatal("SettleDelivery accepted a nil dead-letter store")
	}
}

func TestSettleDeliveryRequiresAuthorization(t *testing.T) {
	identity := settlementTestIdentity(3)
	for name, seed := range map[string]func(*fakeStateStore){
		"missing record": func(*fakeStateStore) {},
		"unauthorized record": func(store *fakeStateStore) {
			data, err := encodeStateRecord(stateRecord{Classified: true})
			if err != nil {
				t.Fatalf("encodeStateRecord: %v", err)
			}
			if _, err := store.create(
				context.Background(), invocationStateKey(identity), data,
			); err != nil {
				t.Fatalf("seed record: %v", err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStateStore()
			seed(store)
			handle := newTestAckHandle(identity, 1)
			marks := &markDLQStore{}
			if _, err := newTestSettlement(
				store, identity, handle, &fakeAckFloor{}, marks,
			).settle(t.Context()); !errors.Is(err, ErrSettlementNotAuthorized) {
				t.Fatalf("settle error = %v, want ErrSettlementNotAuthorized", err)
			}
			if handle.calls() != 0 {
				t.Fatalf("DoubleAck calls = %d, want 0", handle.calls())
			}
			if marks.markCalls() != 0 {
				t.Fatalf("settlement marks = %d, want 0", marks.markCalls())
			}
			if record, ok := readSettlementRecord(t, store, identity); ok &&
				record.AckIntent != nil {
				t.Fatal("unauthorized delivery recorded an acknowledgment intent")
			}
		})
	}
}

func TestSettleDeliveryBindsHandleIdentity(t *testing.T) {
	identity := settlementTestIdentity(4)
	foreign := func(mutate func(*jetstream.MsgMetadata)) *fakeAckHandle {
		handle := newTestAckHandle(identity, 1)
		mutate(handle.meta)
		return handle
	}
	tests := map[string]*fakeAckHandle{
		"metadata failure": &fakeAckHandle{metaErr: errors.New("metadata unavailable")},
		"stream mismatch": foreign(func(meta *jetstream.MsgMetadata) {
			meta.Stream = "other"
		}),
		"consumer mismatch": foreign(func(meta *jetstream.MsgMetadata) {
			meta.Consumer = "other"
		}),
		"stream sequence mismatch": foreign(func(meta *jetstream.MsgMetadata) {
			meta.Sequence.Stream = 99
		}),
		"missing consumer sequence": foreign(func(meta *jetstream.MsgMetadata) {
			meta.Sequence.Consumer = 0
		}),
	}
	for name, handle := range tests {
		t.Run(name, func(t *testing.T) {
			store := newFakeStateStore()
			seedAuthorizedRecord(t, store, identity)
			if _, err := newTestSettlement(
				store, identity, handle, &fakeAckFloor{}, &markDLQStore{},
			).settle(t.Context()); err == nil {
				t.Fatal("settle accepted a handle that does not belong to the delivery")
			}
			if handle.calls() != 0 {
				t.Fatalf("DoubleAck calls = %d, want 0", handle.calls())
			}
			record, ok := readSettlementRecord(t, store, identity)
			if !ok || record.AckIntent != nil {
				t.Fatal("mismatched handle recorded an acknowledgment intent")
			}
		})
	}
}

func TestSettleDeliveryPersistsIntentBeforeConfirmedAck(t *testing.T) {
	identity := settlementTestIdentity(5)
	store := newFakeStateStore()
	seedAuthorizedRecord(t, store, identity)
	handle := newTestAckHandle(identity, 7)
	marks := &markDLQStore{}

	var intentAtAck *stateAckIntent
	handle.onDoubleAck = func() {
		record, ok := readSettlementRecord(t, store, identity)
		if !ok {
			t.Fatal("acknowledgment was sent before any durable record existed")
		}
		intentAtAck = record.AckIntent
	}

	result, err := newTestSettlement(
		store, identity, handle, &fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !result.Acknowledged {
		t.Fatalf("settle = (%+v, %v), want confirmed settlement", result, err)
	}
	if result.Proof != SettlementProofDoubleAck {
		t.Fatalf("proof = %q, want %q", result.Proof, SettlementProofDoubleAck)
	}
	if result.Evidence != SettlementEvidenceRecord {
		t.Fatalf("evidence = %q, want a durable record", result.Evidence)
	}
	if !result.DLQSettled {
		t.Fatal("dead-letter rows were not marked settled")
	}
	if intentAtAck == nil {
		t.Fatal("no acknowledgment intent existed before the ACK request")
	}
	want := stateAckIntent{
		Stream:               identity.Stream,
		Consumer:             identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence,
		ConsumerSequence:     7,
	}
	if *intentAtAck != want {
		t.Fatalf("intent before ACK = %+v, want %+v", *intentAtAck, want)
	}
	if handle.calls() != 1 {
		t.Fatalf("DoubleAck calls = %d, want 1", handle.calls())
	}
	if got := marks.markCalls(); got != 1 {
		t.Fatalf("settlement marks = %d, want 1", got)
	}
	if got := marks.lastDeliveryID(); got != testSettlementDeliveryID(identity) {
		t.Fatalf("settled delivery = %q, want %q", got, testSettlementDeliveryID(identity))
	}

	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence == nil {
		t.Fatal("confirmed settlement was not recorded as evidence")
	}
	if record.AckEvidence.Proof != SettlementProofDoubleAck {
		t.Fatalf("evidence proof = %q, want %q",
			record.AckEvidence.Proof, SettlementProofDoubleAck)
	}
	if record.AckEvidence.ConsumerSequence != 7 {
		t.Fatalf("evidence consumer sequence = %d, want 7",
			record.AckEvidence.ConsumerSequence)
	}
	if record.AckEvidence.AckedAtMillis != settlementTestNow.UnixMilli() {
		t.Fatalf("evidence time = %d, want %d",
			record.AckEvidence.AckedAtMillis, settlementTestNow.UnixMilli())
	}
}

// TestSettleDeliveryRefusesAckWhenResourceReplaced pins the pre-ACK generation
// boundary: once Relay observes that the consumer was recreated, it does not send
// the acknowledgment at all, so a stale handle cannot settle the replacement's
// delivery at the same sequence.
func TestSettleDeliveryRefusesAckWhenResourceReplaced(t *testing.T) {
	identity := settlementTestIdentity(29)
	store := newFakeStateStore()
	seedAuthorizedRecord(t, store, identity)
	handle := newTestAckHandle(identity, 3)
	marks := &markDLQStore{}
	settler := newTestSettlement(store, identity, handle, &fakeAckFloor{}, marks)
	settler.generation.(*fakeGeneration).setErr(ErrResourceReplaced)

	result, err := settler.settle(t.Context())
	if !errors.Is(err, ErrResourceReplaced) {
		t.Fatalf("settle error = %v, want ErrResourceReplaced", err)
	}
	if result.Acknowledged {
		t.Fatal("a replaced resource was reported acknowledged")
	}
	if handle.calls() != 0 {
		t.Fatalf("acknowledgment requests = %d, want none after a replacement",
			handle.calls())
	}
	if marks.markCalls() != 0 {
		t.Fatal("dead-letter rows were marked settled after a replacement")
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence != nil {
		t.Fatal("settlement evidence was recorded after a replacement")
	}
}

func TestSettleDeliveryRepeatedCallUsesRecordedEvidence(t *testing.T) {
	identity := settlementTestIdentity(6)
	store := newFakeStateStore()
	intent := stateAckIntent{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 7,
	}
	evidence := stateAckEvidence{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 7,
		Proof: SettlementProofAckFloor, AckedAtMillis: settlementTestNow.Add(-time.Minute).UnixMilli(),
	}
	if err := store.createRecord(identity, stateRecord{
		Classified:           true,
		SettlementAuthorized: true,
		AckIntent:            &intent,
		AckEvidence:          &evidence,
	}); err != nil {
		t.Fatalf("seed settled record: %v", err)
	}
	handle := newTestAckHandle(identity, 9)
	marks := &markDLQStore{}

	result, err := newTestSettlement(
		store, identity, handle, &fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !result.Acknowledged || result.Proof != SettlementProofAckFloor {
		t.Fatalf("settle = (%+v, %v), want recorded acknowledgment-floor settlement",
			result, err)
	}
	if result.Evidence != SettlementEvidenceRecord {
		t.Fatalf("evidence = %q, want a durable record", result.Evidence)
	}
	if !result.DLQSettled {
		t.Fatal("repeated settlement did not retry the dead-letter mark")
	}
	if handle.calls() != 0 {
		t.Fatalf("DoubleAck calls = %d, want 0 for an already settled delivery",
			handle.calls())
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence == nil || *record.AckEvidence != evidence {
		t.Fatal("repeated settlement overwrote the recorded evidence")
	}
}

// createRecord seeds one encoded record on the fake store.
func (f *fakeStateStore) createRecord(
	identity MessageIdentity, record stateRecord,
) error {
	data, err := encodeStateRecord(record)
	if err != nil {
		return err
	}
	_, err = f.create(context.Background(), invocationStateKey(identity), data)
	return err
}

func TestSettleDeliveryConcurrentAttemptsRecordOneEvidence(t *testing.T) {
	identity := settlementTestIdentity(8)
	store := newFakeStateStore()
	seedAuthorizedRecord(t, store, identity)
	marks := &markDLQStore{}
	floor := &fakeAckFloor{}

	const attempts = 8
	handles := make([]*fakeAckHandle, attempts)
	var wg sync.WaitGroup
	var failures atomic.Int64
	for index := 0; index < attempts; index++ {
		handle := newTestAckHandle(identity, uint64(10+index))
		handles[index] = handle
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := newTestSettlement(
				store, identity, handle, floor, marks,
			).settle(t.Context())
			if err != nil || !result.Acknowledged ||
				result.Evidence != SettlementEvidenceRecord {
				failures.Add(1)
			}
		}()
	}
	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("%d concurrent settlements were not confirmed", failures.Load())
	}

	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckIntent == nil || record.AckEvidence == nil {
		t.Fatal("concurrent settlement did not persist intent and evidence")
	}
	if record.AckEvidence.StreamSequence != identity.Sequence {
		t.Fatalf("evidence stream sequence = %d, want %d",
			record.AckEvidence.StreamSequence, identity.Sequence)
	}
	if record.AckIntent.ConsumerSequence < 10 ||
		record.AckIntent.ConsumerSequence > record.AckEvidence.ConsumerSequence ||
		record.AckEvidence.ConsumerSequence >= 10+attempts {
		t.Fatalf("intent/evidence attempts = %d/%d, want ordered observed attempts 10..%d",
			record.AckIntent.ConsumerSequence,
			record.AckEvidence.ConsumerSequence, 10+attempts-1)
	}
	acks := 0
	for _, handle := range handles {
		acks += handle.calls()
	}
	if acks < 1 {
		t.Fatal("no acknowledgment request reached the server boundary")
	}
	if marks.markCalls() != attempts {
		t.Fatalf("settlement marks = %d, want one per confirmed attempt", marks.markCalls())
	}
}

func TestSettleDeliveryAckFloorProofRequiresContiguousSequences(t *testing.T) {
	identity := settlementTestIdentity(21)
	const consumerSequence = 12

	settled := []struct {
		name  string
		floor jetstream.SequencePair
	}{
		{"exact floor", jetstream.SequencePair{
			Stream: identity.Sequence, Consumer: consumerSequence,
		}},
		{"floor past the delivery", jetstream.SequencePair{
			Stream: identity.Sequence + 5, Consumer: consumerSequence + 5,
		}},
	}
	for _, tt := range settled {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStateStore()
			seedAuthorizedRecord(t, store, identity)
			handle := newTestAckHandle(identity, consumerSequence)
			handle.doubleAckErr = errors.New("acknowledgment reply lost")
			marks := &markDLQStore{}
			result, err := newTestSettlement(
				store, identity, handle, &fakeAckFloor{floor: tt.floor}, marks,
			).settle(t.Context())
			if err != nil || !result.Acknowledged ||
				result.Proof != SettlementProofAckFloor {
				t.Fatalf("settle = (%+v, %v), want acknowledgment-floor settlement",
					result, err)
			}
			if result.Evidence != SettlementEvidenceAckFloor {
				t.Fatalf("evidence = %q, want the acknowledgment floor",
					result.Evidence)
			}
			if !result.DLQSettled {
				t.Fatal("acknowledgment-floor settlement did not mark the rows")
			}
			record, ok := readSettlementRecord(t, store, identity)
			if !ok || record.AckEvidence == nil ||
				record.AckEvidence.Proof != SettlementProofAckFloor {
				t.Fatal("acknowledgment-floor settlement did not persist evidence")
			}
		})
	}

	unproven := []struct {
		name  string
		floor jetstream.SequencePair
	}{
		{"gap below the delivery", jetstream.SequencePair{
			Stream: identity.Sequence - 1, Consumer: consumerSequence - 1,
		}},
		{"stream floor behind", jetstream.SequencePair{
			Stream: identity.Sequence - 1, Consumer: consumerSequence,
		}},
		{"consumer floor behind", jetstream.SequencePair{
			Stream: identity.Sequence, Consumer: consumerSequence - 1,
		}},
		{"empty floor", jetstream.SequencePair{}},
	}
	for _, tt := range unproven {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStateStore()
			seedAuthorizedRecord(t, store, identity)
			handle := newTestAckHandle(identity, consumerSequence)
			handle.doubleAckErr = errors.New("acknowledgment reply lost")
			marks := &markDLQStore{}
			result, err := newTestSettlement(
				store, identity, handle, &fakeAckFloor{floor: tt.floor}, marks,
			).settle(t.Context())
			if !errors.Is(err, ErrSettlementUnknown) {
				t.Fatalf("settle error = %v, want ErrSettlementUnknown", err)
			}
			if result.Acknowledged ||
				result.Evidence != SettlementEvidenceNone {
				t.Fatalf("unproven delivery result = %+v, want no settlement", result)
			}
			if marks.markCalls() != 0 {
				t.Fatalf("settlement marks = %d, want 0", marks.markCalls())
			}
			record, ok := readSettlementRecord(t, store, identity)
			if !ok || record.AckEvidence != nil {
				t.Fatal("unproven delivery recorded acknowledgment evidence")
			}
		})
	}
}

func TestSettleDeliveryAckFloorReadFailureIsUnknown(t *testing.T) {
	identity := settlementTestIdentity(22)
	store := newFakeStateStore()
	seedAuthorizedRecord(t, store, identity)
	handle := newTestAckHandle(identity, 3)
	handle.doubleAckErr = errors.New("acknowledgment reply lost")
	floor := &fakeAckFloor{err: errors.New("consumer info unavailable")}
	marks := &markDLQStore{}

	result, err := newTestSettlement(
		store, identity, handle, floor, marks,
	).settle(t.Context())
	if !errors.Is(err, ErrSettlementUnknown) {
		t.Fatalf("settle error = %v, want ErrSettlementUnknown", err)
	}
	if result.Acknowledged || marks.markCalls() != 0 {
		t.Fatal("an unreadable acknowledgment floor was reported settled")
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence != nil {
		t.Fatal("unreadable acknowledgment floor recorded settlement evidence")
	}
}

// TestEnsureIntentConcurrentAttemptsConvergeOnEarliest pins the compare-and-set
// rule that makes the race safe: concurrent attempts for one delivery converge on
// the earliest observed consumer sequence, regardless of which one wins first,
// and never raise it.
func TestEnsureIntentConcurrentAttemptsConvergeOnEarliest(t *testing.T) {
	identity := settlementTestIdentity(27)
	store := newFakeStateStore()
	intent := stateAckIntent{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 12,
	}
	if err := store.createRecord(identity, stateRecord{
		Classified:           true,
		SettlementAuthorized: true,
		AckIntent:            &intent,
	}); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	settlers := []*settlement{
		newTestSettlement(
			store, identity, newTestAckHandle(identity, 9),
			&fakeAckFloor{}, &markDLQStore{}),
		newTestSettlement(
			store, identity, newTestAckHandle(identity, 5),
			&fakeAckFloor{}, &markDLQStore{}),
	}
	errs := make([]error, len(settlers))
	var wg sync.WaitGroup
	for index, settler := range settlers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scoped, err := settler.scopeIntent()
			if err != nil {
				errs[index] = err
				return
			}
			_, _, _, errs[index] = settler.ensureIntent(t.Context(), scoped)
		}()
	}
	wg.Wait()
	for index, err := range errs {
		if err != nil {
			t.Fatalf("ensureIntent[%d]: %v", index, err)
		}
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckIntent == nil {
		t.Fatal("acknowledgment intent was lost")
	}
	if record.AckIntent.ConsumerSequence != 5 {
		t.Fatalf("recorded intent attempt = %d, want the earliest observed 5",
			record.AckIntent.ConsumerSequence)
	}
	if record.AckEvidence != nil {
		t.Fatal("intent recording produced settlement evidence")
	}
}

// TestSettleDeliveryLaterAttemptWithEarlierIntentRecordsEvidence pins the
// complementary direction: once the earliest attempt is recorded, a later handle
// neither raises the intent nor loses its evidence, so any same-delivery handle
// can establish confirmed evidence regardless of its consumer sequence.
func TestSettleDeliveryLaterAttemptWithEarlierIntentRecordsEvidence(t *testing.T) {
	identity := settlementTestIdentity(28)
	store := newFakeStateStore()
	intent := stateAckIntent{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 5,
	}
	if err := store.createRecord(identity, stateRecord{
		Classified:           true,
		SettlementAuthorized: true,
		AckIntent:            &intent,
	}); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	handle := newTestAckHandle(identity, 7)
	marks := &markDLQStore{}

	result, err := newTestSettlement(
		store, identity, handle, &fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !result.Acknowledged ||
		result.Evidence != SettlementEvidenceRecord || !result.DLQSettled {
		t.Fatalf("settle = (%+v, %v), want confirmed evidenced settlement", result, err)
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckIntent == nil || record.AckEvidence == nil {
		t.Fatal("confirmed settlement did not persist intent and evidence")
	}
	if record.AckIntent.ConsumerSequence != 5 {
		t.Fatalf("recorded intent attempt = %d, want the earliest 5",
			record.AckIntent.ConsumerSequence)
	}
	if record.AckEvidence.ConsumerSequence != 7 {
		t.Fatalf("evidence attempt = %d, want the acknowledging 7",
			record.AckEvidence.ConsumerSequence)
	}
}

// TestSettleDeliveryLowerAttemptLowersIntentBeforeAck pins the concurrent race
// fix: a later attempt may win the first intent CAS, but an older handle for the
// same stream, consumer, and stream sequence lowers the durable earliest attempt
// before its ACK, then establishes evidence from its own confirmed ACK even when
// the acknowledgment floor is still blocked.
func TestSettleDeliveryLowerAttemptLowersIntentBeforeAck(t *testing.T) {
	identity := settlementTestIdentity(26)
	store := newFakeStateStore()
	intent := stateAckIntent{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 7,
	}
	if err := store.createRecord(identity, stateRecord{
		Classified:           true,
		SettlementAuthorized: true,
		AckIntent:            &intent,
	}); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	handle := newTestAckHandle(identity, 5)
	marks := &markDLQStore{}
	blocked := &fakeAckFloor{}

	var intentAtAck *stateAckIntent
	handle.onDoubleAck = func() {
		record, ok := readSettlementRecord(t, store, identity)
		if !ok || record.AckIntent == nil {
			t.Fatal("ACK was sent before the acknowledgment intent existed")
		}
		captured := *record.AckIntent
		intentAtAck = &captured
	}

	result, err := newTestSettlement(
		store, identity, handle, blocked, marks,
	).settle(t.Context())
	if err != nil || !result.Acknowledged {
		t.Fatalf("settle = (%+v, %v), want a confirmed settlement", result, err)
	}
	if intentAtAck == nil || intentAtAck.ConsumerSequence != 5 {
		t.Fatalf("intent before ACK = %+v, want the acknowledging attempt 5",
			intentAtAck)
	}
	if result.Proof != SettlementProofDoubleAck {
		t.Fatalf("proof = %q, want %q", result.Proof, SettlementProofDoubleAck)
	}
	if result.Evidence != SettlementEvidenceRecord {
		t.Fatalf("evidence = %q, want the durable record", result.Evidence)
	}
	if !result.DLQSettled {
		t.Fatal("confirmed settlement did not mark the rows")
	}
	if blocked.callCount() != 0 {
		t.Fatalf("acknowledgment floor read %d times despite confirmed evidence",
			blocked.callCount())
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence == nil || record.AckIntent == nil {
		t.Fatal("confirmed settlement did not persist intent and evidence")
	}
	if record.AckIntent.ConsumerSequence != 5 ||
		record.AckEvidence.ConsumerSequence != 5 ||
		record.AckEvidence.Proof != SettlementProofDoubleAck {
		t.Fatalf("durable intent/evidence = %+v/%+v, want attempt 5",
			record.AckIntent, record.AckEvidence)
	}
}

// TestSettleDeliveryEvidenceFailureLeavesDeadLettersUnsettled pins the required
// ordering: a confirmed DoubleAck whose durable evidence write fails and whose
// acknowledgment floor is blocked by a gap must not mark PostgreSQL dead-letter
// rows. The ACK is still reported as confirmed, but the outcome is conservative
// and reconciliation decides once the floor covers the recorded attempt.
func TestSettleDeliveryEvidenceFailureLeavesDeadLettersUnsettled(t *testing.T) {
	identity := settlementTestIdentity(23)
	store := &failingUpdateStore{
		fakeStateStore: newFakeStateStore(),
		// The first update records the intent; the second would record evidence.
		failAt: 2,
	}
	seedAuthorizedRecord(t, store, identity)
	handle := newTestAckHandle(identity, 4)
	marks := &markDLQStore{}
	blocked := &fakeAckFloor{floor: jetstream.SequencePair{
		Stream: identity.Sequence - 1, Consumer: 3,
	}}

	result, err := newTestSettlement(
		store, identity, handle, blocked, marks,
	).settle(t.Context())
	if !errors.Is(err, ErrSettlementEvidenceUnrecorded) {
		t.Fatalf("settle error = %v, want ErrSettlementEvidenceUnrecorded", err)
	}
	if !result.Acknowledged || result.Proof != SettlementProofDoubleAck {
		t.Fatalf("result = %+v, want the confirmed DoubleAck reported", result)
	}
	if result.Evidence != SettlementEvidenceNone || result.DLQSettled {
		t.Fatalf("result = %+v, want no durable evidence and no DLQ mark", result)
	}
	if marks.markCalls() != 0 {
		t.Fatalf("settlement marks = %d, want the dead-letter rows preserved",
			marks.markCalls())
	}
	if handle.calls() != 1 {
		t.Fatalf("DoubleAck calls = %d, want 1", handle.calls())
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckIntent == nil || record.AckEvidence != nil {
		t.Fatal("unpersisted evidence was recorded or the intent was lost")
	}

	// A later attempt resolves the delivery from the recorded intent and a
	// floor that now covers it, records evidence, and only then marks rows.
	handle.doubleAckErr = errors.New("acknowledgment reply lost")
	floor := &fakeAckFloor{floor: jetstream.SequencePair{
		Stream: identity.Sequence, Consumer: 4,
	}}
	result, err = newTestSettlement(
		store, identity, handle, floor, marks,
	).settle(t.Context())
	if err != nil || !result.Acknowledged ||
		result.Proof != SettlementProofAckFloor ||
		result.Evidence != SettlementEvidenceAckFloor ||
		!result.DLQSettled {
		t.Fatalf("retry settle = (%+v, %v), want acknowledgment-floor settlement",
			result, err)
	}
	record, ok = readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence == nil ||
		record.AckEvidence.Proof != SettlementProofAckFloor {
		t.Fatal("retry did not persist acknowledgment-floor evidence")
	}
}

func TestSettleDeliveryRetriesDeadLetterSettlementMark(t *testing.T) {
	identity := settlementTestIdentity(24)
	store := newFakeStateStore()
	seedAuthorizedRecord(t, store, identity)
	handle := newTestAckHandle(identity, 2)
	marks := &markDLQStore{failFirst: true}

	first, err := newTestSettlement(
		store, identity, handle, &fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !first.Acknowledged ||
		first.Evidence != SettlementEvidenceRecord {
		t.Fatalf("first settle = (%+v, %v), want confirmed settlement", first, err)
	}
	if first.DLQSettled {
		t.Fatal("failed dead-letter mark was reported settled")
	}

	second, err := newTestSettlement(
		store, identity, handle, &fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !second.Acknowledged ||
		second.Evidence != SettlementEvidenceRecord || !second.DLQSettled {
		t.Fatalf("second settle = (%+v, %v), want the mark retried", second, err)
	}
	if handle.calls() != 1 {
		t.Fatalf("DoubleAck calls = %d, want the ACK sent once", handle.calls())
	}
	if marks.markCalls() != 2 {
		t.Fatalf("settlement marks = %d, want a retry", marks.markCalls())
	}
}

func TestRecordAckEvidenceRefusesOlderAttemptThanIntent(t *testing.T) {
	identity := settlementTestIdentity(25)
	store := newFakeStateStore()
	intent := stateAckIntent{
		Stream: identity.Stream, Consumer: identity.Consumer,
		StreamCreatedNanos:   identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       identity.Sequence, ConsumerSequence: 9,
	}
	if err := store.createRecord(identity, stateRecord{
		Classified:           true,
		SettlementAuthorized: true,
		AckIntent:            &intent,
	}); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	state := newInvocationStateForIdentity(
		context.Background(), store, identity, testutil.DiscardLogger())

	older := intent
	older.ConsumerSequence = 8
	if err := recordAckEvidence(
		context.Background(), state, identity, older,
		SettlementProofDoubleAck, settlementTestNow.UnixMilli(),
	); err == nil {
		t.Fatal("recordAckEvidence accepted evidence older than the recorded intent")
	}
	if record, ok := readSettlementRecord(t, store, identity); !ok ||
		record.AckEvidence != nil {
		t.Fatal("inconsistent evidence reached the record")
	}

	current := intent
	if err := recordAckEvidence(
		context.Background(), state, identity, current,
		SettlementProofDoubleAck, settlementTestNow.UnixMilli(),
	); err != nil {
		t.Fatalf("recordAckEvidence(current attempt): %v", err)
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.AckEvidence == nil ||
		record.AckEvidence.ConsumerSequence != 9 {
		t.Fatal("current attempt evidence was not recorded")
	}
}

func TestStateRecordValidationOfAcknowledgmentState(t *testing.T) {
	valid := `{"schema":2,"classified":true,"settlement_authorized":true,` +
		`"ack_intent":{"stream":"events","consumer":"relay",` +
		`"stream_created_nanos":1700000000000000001,` +
		`"consumer_created_nanos":1700000000000000002,` +
		`"stream_sequence":4,"consumer_sequence":2},` +
		`"ack_evidence":{"stream":"events","consumer":"relay",` +
		`"stream_created_nanos":1700000000000000001,` +
		`"consumer_created_nanos":1700000000000000002,` +
		`"stream_sequence":4,"consumer_sequence":2,` +
		`"proof":"double_ack","acked_at_ms":10}}`
	record, err := decodeStateRecord([]byte(valid))
	if err != nil {
		t.Fatalf("decodeStateRecord(valid): %v", err)
	}
	if record.AckIntent == nil || record.AckEvidence == nil {
		t.Fatal("acknowledgment state was not decoded")
	}
	if record.AckIntent.StreamSequence != 4 ||
		record.AckEvidence.ConsumerSequence != 2 ||
		record.AckEvidence.Proof != SettlementProofDoubleAck {
		t.Fatalf("decoded acknowledgment state = %+v", record)
	}
	encoded, err := encodeStateRecord(record)
	if err != nil {
		t.Fatalf("encodeStateRecord: %v", err)
	}
	if _, err := decodeStateRecord(encoded); err != nil {
		t.Fatalf("decodeStateRecord(encoded): %v", err)
	}

	invalid := map[string]string{
		"intent without resource generation": `{"schema":2,"classified":true,` +
			`"settlement_authorized":true,` +
			`"ack_intent":{"stream":"events","consumer":"relay",` +
			`"stream_sequence":4,"consumer_sequence":2}}`,
		"intent without authorization": `{"schema":2,"classified":true,` +
			`"ack_intent":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":2}}`,
		"zero stream sequence": `{"schema":2,"classified":true,` +
			`"settlement_authorized":true,` +
			`"ack_intent":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":0,"consumer_sequence":2}}`,
		"zero consumer sequence": `{"schema":2,"classified":true,` +
			`"settlement_authorized":true,` +
			`"ack_intent":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":0}}`,
		"evidence without intent": `{"schema":2,"classified":true,` +
			`"settlement_authorized":true,` +
			`"ack_evidence":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":2,` +
			`"proof":"double_ack","acked_at_ms":10}}`,
		"evidence proof guessed": `{"schema":2,"classified":true,` +
			`"settlement_authorized":true,` +
			`"ack_intent":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":2},` +
			`"ack_evidence":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":2,` +
			`"proof":"guessed","acked_at_ms":10}}`,
		"evidence for another delivery": `{"schema":2,"classified":true,` +
			`"settlement_authorized":true,` +
			`"ack_intent":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":2},` +
			`"ack_evidence":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":5,"consumer_sequence":2,` +
			`"proof":"ack_floor","acked_at_ms":10}}`,
		"negative evidence time": `{"schema":2,"classified":true,` +
			`"settlement_authorized":true,` +
			`"ack_intent":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":2},` +
			`"ack_evidence":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":2,` +
			`"proof":"ack_floor","acked_at_ms":-1}}`,
		"evidence precedes intent": `{"schema":2,"classified":true,` +
			`"settlement_authorized":true,` +
			`"ack_intent":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":4},` +
			`"ack_evidence":{"stream":"events","consumer":"relay",` +
			`"stream_created_nanos":1700000000000000001,` +
			`"consumer_created_nanos":1700000000000000002,` +
			`"stream_sequence":4,"consumer_sequence":3,` +
			`"proof":"double_ack","acked_at_ms":10}}`,
	}
	for name, data := range invalid {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeStateRecord([]byte(data)); err == nil {
				t.Fatal("decodeStateRecord succeeded, want error")
			}
		})
	}
}

func TestAckFloorRejectsForeignScope(t *testing.T) {
	backend := &Backend{
		config: Config{Stream: "events", Consumer: "relay"},
		log:    testutil.DiscardLogger(),
	}
	for _, scope := range []MessageIdentity{
		{Stream: "other", Consumer: "relay", Sequence: 1, Generation: testGeneration},
		{Stream: "events", Consumer: "other", Sequence: 1, Generation: testGeneration},
		{Stream: "events", Consumer: "relay", Sequence: 1},
	} {
		if _, err := backend.ackFloor(t.Context(), scope); err == nil {
			t.Fatalf("ackFloor(%s) succeeded, want a scope refusal", scope)
		}
	}
}

func TestAckFloorProves(t *testing.T) {
	intent := stateAckIntent{
		Stream: "events", Consumer: "relay",
		StreamSequence: 10, ConsumerSequence: 4,
	}
	tests := []struct {
		name  string
		floor jetstream.SequencePair
		want  bool
	}{
		{"exact", jetstream.SequencePair{Stream: 10, Consumer: 4}, true},
		{"past", jetstream.SequencePair{Stream: 12, Consumer: 6}, true},
		{"stream behind", jetstream.SequencePair{Stream: 9, Consumer: 6}, false},
		{"consumer behind", jetstream.SequencePair{Stream: 12, Consumer: 3}, false},
		{"both behind", jetstream.SequencePair{Stream: 9, Consumer: 3}, false},
		{"empty", jetstream.SequencePair{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ackFloorProves(tt.floor, intent); got != tt.want {
				t.Fatalf("ackFloorProves(%+v) = %v, want %v",
					tt.floor, got, tt.want)
			}
		})
	}
}

func TestSettleDeliverySkipsMarkWhenDurableStateProvesNoDLQRows(t *testing.T) {
	identity := settlementTestIdentity(70)
	store := newFakeStateStore()
	state := newSettlementTestState(t, store, identity)
	if _, err := state.ClaimClassification(); err != nil {
		t.Fatalf("ClaimClassification: %v", err)
	}
	dlqStore := newTestDLQStore()
	if authorized, err := state.AuthorizeSettlement(dlqStore, nil); err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.DLQPersistence != stateDLQNone {
		t.Fatalf("record DLQ persistence = %q, want %q", record.DLQPersistence, stateDLQNone)
	}
	if dlqStore.saveCalls() != 0 {
		t.Fatalf("SaveDLQEntry calls = %d, want 0", dlqStore.saveCalls())
	}

	marks := &markDLQStore{}
	result, err := newTestSettlement(
		store, identity, newTestAckHandle(identity, 1),
		&fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !result.Acknowledged || result.Evidence != SettlementEvidenceRecord {
		t.Fatalf("settle = (%+v, %v), want evidenced settlement", result, err)
	}
	if !result.DLQSettled {
		t.Fatal("DLQSettled = false for a delivery proven to have no rows")
	}
	if marks.markCalls() != 0 {
		t.Fatalf("settlement marks = %d, want 0", marks.markCalls())
	}

	repeat, err := newTestSettlement(
		store, identity, newTestAckHandle(identity, 2),
		&fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !repeat.Acknowledged || !repeat.DLQSettled {
		t.Fatalf("repeated settle = (%+v, %v), want recorded settlement", repeat, err)
	}
	if marks.markCalls() != 0 {
		t.Fatalf("repeated settlement marks = %d, want 0", marks.markCalls())
	}
}

func TestSettleDeliverySuccessfulInvocationPersistsNoDLQRows(t *testing.T) {
	identity := settlementTestIdentity(75)
	store := newFakeStateStore()
	state := newSettlementTestState(t, store, identity)
	if _, err := state.ClaimClassification(); err != nil {
		t.Fatalf("ClaimClassification: %v", err)
	}
	completeTestInvocation(t, state, settlementInvocation)
	dlqStore := newTestDLQStore()
	if authorized, err := state.AuthorizeSettlement(dlqStore, nil); err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
	}

	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.DLQPersistence != stateDLQNone {
		t.Fatalf("record DLQ persistence = %q, want %q", record.DLQPersistence, stateDLQNone)
	}
	if dlqStore.saveCalls() != 0 {
		t.Fatalf("SaveDLQEntry calls = %d, want 0", dlqStore.saveCalls())
	}

	marks := &markDLQStore{}
	for index, sequence := range []uint64{1, 2} {
		result, err := newTestSettlement(
			store, identity, newTestAckHandle(identity, sequence),
			&fakeAckFloor{}, marks,
		).settle(t.Context())
		if err != nil || !result.Acknowledged ||
			result.Evidence != SettlementEvidenceRecord || !result.DLQSettled {
			t.Fatalf("settle[%d] = (%+v, %v), want evidenced settlement with no DLQ rows",
				index, result, err)
		}
		if marks.markCalls() != 0 {
			t.Fatalf("settlement marks after attempt %d = %d, want 0",
				index, marks.markCalls())
		}
	}
}

func TestSettleDeliveryMarksWhenDurableStateRecordsDLQRows(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(*testing.T, *invocationState) []dlq.Entry
	}{
		{
			"malformed placeholder",
			func(t *testing.T, state *invocationState) []dlq.Entry {
				return []dlq.Entry{settlementEntry(settlementTestIdentity(71), "", 0)}
			},
		},
		{
			"exhausted invocation",
			func(t *testing.T, state *invocationState) []dlq.Entry {
				exhaustTestInvocation(t, state, settlementInvocation)
				return []dlq.Entry{settlementEntry(settlementTestIdentity(72), settlementInvocation, 1)}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			identity := settlementTestIdentity(71)
			if tt.name == "exhausted invocation" {
				identity = settlementTestIdentity(72)
			}
			store := newFakeStateStore()
			state := newSettlementTestState(t, store, identity)
			if _, err := state.ClaimClassification(); err != nil {
				t.Fatalf("ClaimClassification: %v", err)
			}
			dlqStore := newTestDLQStore()
			entries := tt.prepare(t, state)
			if authorized, err := state.AuthorizeSettlement(dlqStore, entries); err != nil || !authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
			}
			record, ok := readSettlementRecord(t, store, identity)
			if !ok || record.DLQPersistence != stateDLQRows {
				t.Fatalf("record DLQ persistence = %q, want %q", record.DLQPersistence, stateDLQRows)
			}
			marks := &markDLQStore{}
			result, err := newTestSettlement(
				store, identity, newTestAckHandle(identity, 1),
				&fakeAckFloor{}, marks,
			).settle(t.Context())
			if err != nil || !result.Acknowledged || !result.DLQSettled {
				t.Fatalf("settle = (%+v, %v), want settled with mark", result, err)
			}
			if marks.markCalls() != 1 {
				t.Fatalf("settlement marks = %d, want 1", marks.markCalls())
			}
			if _, err := newTestSettlement(
				store, identity, newTestAckHandle(identity, 2),
				&fakeAckFloor{}, marks,
			).settle(t.Context()); err != nil {
				t.Fatalf("repeated settle: %v", err)
			}
			if marks.markCalls() != 2 {
				t.Fatalf("repeated settlement marks = %d, want 2", marks.markCalls())
			}
		})
	}
}

func TestSettleDeliveryMarksLegacyUnprovenRecordToPreservePriorRows(t *testing.T) {
	identity := settlementTestIdentity(73)
	store := newFakeStateStore()
	seedAuthorizedRecord(t, store, identity)
	marks := &markDLQStore{}
	result, err := newTestSettlement(
		store, identity, newTestAckHandle(identity, 1),
		&fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !result.Acknowledged || !result.DLQSettled {
		t.Fatalf("settle = (%+v, %v), want settled", result, err)
	}
	if marks.markCalls() != 1 {
		t.Fatalf("settlement marks = %d, want 1 without durable no-rows proof", marks.markCalls())
	}
}

func TestSettleDeliveryInterruptedRowsAuthorizationRetriesMark(t *testing.T) {
	identity := settlementTestIdentity(74)
	store := newFakeStateStore()
	state := newSettlementTestState(t, store, identity)
	exhaustTestInvocation(t, state, settlementInvocation)
	entry := settlementEntry(identity, settlementInvocation, 1)
	dlqStore := newTestDLQStore()
	saveErr := errors.New("dead-letter store unavailable")
	dlqStore.failWith(saveErr)
	if authorized, err := state.AuthorizeSettlement(dlqStore, []dlq.Entry{entry}); authorized || err == nil {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want persistence failure", authorized, err)
	}
	record, ok := readSettlementRecord(t, store, identity)
	if !ok || record.DLQPersistence != stateDLQUnproven || record.SettlementAuthorized {
		t.Fatalf("record after failed save = %+v, want unproven and unauthorized", record)
	}
	dlqStore.failWith(nil)
	if authorized, err := state.AuthorizeSettlement(dlqStore, []dlq.Entry{entry}); err != nil || !authorized {
		t.Fatalf("retry AuthorizeSettlement = (%v, %v), want true", authorized, err)
	}
	record, _ = readSettlementRecord(t, store, identity)
	if record.DLQPersistence != stateDLQRows {
		t.Fatalf("record DLQ persistence = %q, want %q", record.DLQPersistence, stateDLQRows)
	}
	marks := &markDLQStore{failFirst: true}
	first, err := newTestSettlement(
		store, identity, newTestAckHandle(identity, 1),
		&fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !first.Acknowledged || first.DLQSettled {
		t.Fatalf("first settle = (%+v, %v), want ACK with failed mark", first, err)
	}
	second, err := newTestSettlement(
		store, identity, newTestAckHandle(identity, 2),
		&fakeAckFloor{}, marks,
	).settle(t.Context())
	if err != nil || !second.DLQSettled {
		t.Fatalf("second settle = (%+v, %v), want mark retried", second, err)
	}
	if marks.markCalls() != 2 {
		t.Fatalf("settlement marks = %d, want 2", marks.markCalls())
	}
}
