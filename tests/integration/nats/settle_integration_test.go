//go:build integration && nats

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/testutil"
)

// settlementMarkStore records the dead-letter settlement marks the NATS
// component performs. The settlement scenarios in this file prove the broker
// acknowledgment path; PostgreSQL persistence of the mark is covered by the
// worker and Redis suites.
type settlementMarkStore struct {
	dlq.Store

	mu          sync.Mutex
	deliveryIDs []string
}

func (s *settlementMarkStore) MarkDLQDeliverySettled(
	_ context.Context, deliveryID string, _ time.Time,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deliveryIDs = append(s.deliveryIDs, deliveryID)
	return nil
}

func (s *settlementMarkStore) marks() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.deliveryIDs...)
}

// settleScope is one provisioned stream/consumer/bucket plus a recording
// dead-letter settlement store.
type settleScope struct {
	*harness
	kv    jetstream.KeyValue
	marks *settlementMarkStore
}

func newSettleScope(
	t *testing.T, tweaks ...func(*brokernats.Config),
) *settleScope {
	t.Helper()
	adm := requireAdmin(t)
	bucket, kv := newStateBucket(t, adm)
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = bucket
		for _, tweak := range tweaks {
			if tweak != nil {
				tweak(cfg)
			}
		}
	})
	h.ensureGroup()
	return &settleScope{
		harness: h,
		kv:      kv,
		marks:   &settlementMarkStore{},
	}
}

func (s *settleScope) acquire(
	t *testing.T, ctx context.Context,
) brokernats.TransportMessage {
	t.Helper()
	consumer := newTransportConsumer(
		t, s.backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(),
		})
	messages, err := consumer.Acquire(ctx, 1)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("Acquire returned %d messages, want 1", len(messages))
	}
	return messages[0]
}

// authorize durably authorizes the delivery through the public state contract.
// A classification claim is the evidence an otherwise empty record requires.
func (s *settleScope) authorize(
	t *testing.T, ctx context.Context, message brokernats.TransportMessage,
) {
	t.Helper()
	state, err := s.backend.InvocationState(ctx, message, s.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	if claimed, err := state.ClaimClassification(); err != nil || !claimed {
		t.Fatalf("ClaimClassification = (%v, %v), want the one-time claim",
			claimed, err)
	}
	authorized, err := state.AuthorizeSettlement(s.marks, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization",
			authorized, err)
	}
}

func (s *settleScope) inspect(
	t *testing.T, ctx context.Context, identity brokernats.MessageIdentity,
) (delivery.Disposition, error) {
	t.Helper()
	return s.backend.NewDeliveryInspector().Inspect(
		ctx, identity.Stream, identity.Consumer, identity.String())
}

// TestSettleDeliveryConfirmsAckRecordsEvidenceAndInspectsSettled pins the
// direct path: an authorized delivery is acknowledged with a server-confirmed
// DoubleAck, the source is no longer pending, durable evidence records the
// exact attempt, the dead-letter mark runs, and the inspector reports Settled
// from that evidence. A repeated settlement does not acknowledge again.
func TestSettleDeliveryConfirmsAckRecordsEvidenceAndInspectsSettled(t *testing.T) {
	s := newSettleScope(t)
	s.publish(`{"settle":"direct"}`)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	message := s.acquire(t, ctx)
	s.authorize(t, ctx, message)

	result, err := s.backend.SettleDelivery(ctx, message, s.marks)
	if err != nil || !result.Acknowledged {
		t.Fatalf("SettleDelivery = (%+v, %v), want confirmed settlement",
			result, err)
	}
	if result.Proof != brokernats.SettlementProofDoubleAck {
		t.Fatalf("settlement proof = %q, want %q",
			result.Proof, brokernats.SettlementProofDoubleAck)
	}
	if result.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("settlement evidence = %q, want a durable record",
			result.Evidence)
	}
	if !result.DLQSettled {
		t.Fatal("dead-letter rows were not marked settled")
	}
	marks := s.marks.marks()
	wantDelivery := dlq.NewDeliveryID(
		message.Identity.Stream, message.Identity.Consumer, message.Identity.String())
	if len(marks) != 1 || marks[0] != wantDelivery {
		t.Fatalf("settlement marks = %v, want [%s]", marks, wantDelivery)
	}

	testutil.WaitFor(t, operationTimeout, "acknowledged delivery to leave the consumer pending set", func() bool {
		return s.consumerInfo().NumAckPending == 0
	})

	disposition, err := s.inspect(t, ctx, message.Identity)
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect = (%v, %v), want Settled from recorded evidence",
			disposition, err)
	}

	again, err := s.backend.SettleDelivery(ctx, message, s.marks)
	if err != nil || !again.Acknowledged {
		t.Fatalf("repeated SettleDelivery = (%+v, %v), want recorded settlement",
			again, err)
	}
	if again.Proof != brokernats.SettlementProofDoubleAck {
		t.Fatalf("repeated settlement proof = %q, want the recorded %q",
			again.Proof, brokernats.SettlementProofDoubleAck)
	}
	if again.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("repeated settlement evidence = %q, want a durable record",
			again.Evidence)
	}
	if got := len(s.marks.marks()); got != 2 {
		t.Fatalf("settlement marks = %d, want the second call to retry the mark", got)
	}
}

// TestSettleDeliveryRefusesUnauthorizedDelivery pins that an acquired delivery
// without durable settlement authorization is never acknowledged.
func TestSettleDeliveryRefusesUnauthorizedDelivery(t *testing.T) {
	s := newSettleScope(t)
	s.publish(`{"settle":"unauthorized"}`)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	message := s.acquire(t, ctx)
	if _, err := s.backend.SettleDelivery(
		ctx, message, s.marks,
	); !errors.Is(err, brokernats.ErrSettlementNotAuthorized) {
		t.Fatalf("SettleDelivery error = %v, want ErrSettlementNotAuthorized", err)
	}
	if marks := s.marks.marks(); len(marks) != 0 {
		t.Fatalf("settlement marks = %v, want none", marks)
	}
	if pending := s.consumerInfo().NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d, want the delivery preserved", pending)
	}
	disposition, err := s.inspect(t, ctx, message.Identity)
	if err != nil || disposition != delivery.Unknown {
		t.Fatalf("Inspect = (%v, %v), want Unknown without an acknowledgment attempt",
			disposition, err)
	}
}

// TestSettleDeliveryStaleHandleUsesRecordedEvidence pins that a handle from an
// earlier redelivery cannot acknowledge a delivery twice: once any attempt is
// settled, the stale handle observes the recorded evidence and only retries the
// idempotent dead-letter mark.
func TestSettleDeliveryStaleHandleUsesRecordedEvidence(t *testing.T) {
	s := newSettleScope(t)
	s.publish(`{"settle":"stale"}`)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	first := s.acquire(t, ctx)
	s.authorize(t, ctx, first)

	consumer := newTransportConsumer(
		t, s.backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(),
		})
	var second brokernats.TransportMessage
	for second.Identity.Sequence == 0 && ctx.Err() == nil {
		messages, err := consumer.Acquire(ctx, 1)
		if err != nil {
			t.Fatalf("redelivery Acquire: %v", err)
		}
		if len(messages) == 1 &&
			messages[0].Identity == first.Identity &&
			messages[0].DeliveryAttempt > first.DeliveryAttempt {
			second = messages[0]
		}
	}
	if second.Identity.Sequence == 0 {
		t.Fatal("message was not redelivered")
	}

	if result, err := s.backend.SettleDelivery(
		ctx, second, s.marks,
	); err != nil || !result.Acknowledged {
		t.Fatalf("SettleDelivery(second delivery) = (%+v, %v), want settlement",
			result, err)
	}
	stale, err := s.backend.SettleDelivery(ctx, first, s.marks)
	if err != nil || !stale.Acknowledged {
		t.Fatalf("SettleDelivery(stale handle) = (%+v, %v), want recorded settlement",
			stale, err)
	}
	if stale.Proof != brokernats.SettlementProofDoubleAck {
		t.Fatalf("stale settlement proof = %q, want the recorded %q",
			stale.Proof, brokernats.SettlementProofDoubleAck)
	}
	if stale.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("stale settlement evidence = %q, want a durable record",
			stale.Evidence)
	}
	if got := len(s.marks.marks()); got != 2 {
		t.Fatalf("settlement marks = %d, want the stale call to retry the mark", got)
	}
}

// TestBackendInspectorRejectsForeignScope pins that stored rows from another
// source are never answered with a disposition from this backend.
func TestBackendInspectorRejectsForeignScope(t *testing.T) {
	s := newSettleScope(t)
	inspector := s.backend.NewDeliveryInspector()
	if _, err := inspector.Inspect(
		t.Context(), "other_stream", s.group, "1",
	); err == nil {
		t.Fatal("Inspect accepted a delivery from another stream")
	}
}

// fetchOne pulls one message through the same durable consumer the backend
// uses and returns its live handle.
func fetchOne(t *testing.T, consumer jetstream.Consumer) jetstream.Msg {
	t.Helper()
	batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(operationTimeout))
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	for msg := range batch.Messages() {
		return msg
	}
	if err := batch.Error(); err != nil {
		t.Fatalf("Fetch batch: %v", err)
	}
	t.Fatal("Fetch returned no message")
	return nil
}

// injectAckIntent extends one authorized record with the acknowledgment intent
// the component persists before sending an ACK. A lost acknowledgment reply
// cannot be produced deterministically through the public API, so the suite
// seeds the intent to exercise the inspector's acknowledgment-floor proof
// against a real consumer. The JSON shape is the same internal shape the
// component writes.
func injectAckIntent(
	t *testing.T,
	ctx context.Context,
	kv jetstream.KeyValue,
	identity brokernats.MessageIdentity,
	consumerSequence uint64,
) {
	t.Helper()
	keys, err := kv.Keys(ctx)
	if err != nil {
		t.Fatalf("list state keys: %v", err)
	}
	if len(keys) != 1 {
		t.Fatalf("state keys = %v, want exactly the authorized delivery", keys)
	}
	entry, err := kv.Get(ctx, keys[0])
	if err != nil {
		t.Fatalf("read state record: %v", err)
	}
	var record map[string]json.RawMessage
	if err := json.Unmarshal(entry.Value(), &record); err != nil {
		t.Fatalf("decode state record: %v", err)
	}
	intent, err := json.Marshal(map[string]any{
		"stream":                 identity.Stream,
		"consumer":               identity.Consumer,
		"stream_created_nanos":   identity.Generation.StreamCreatedNanos,
		"consumer_created_nanos": identity.Generation.ConsumerCreatedNanos,
		"stream_sequence":        identity.Sequence,
		"consumer_sequence":      consumerSequence,
	})
	if err != nil {
		t.Fatalf("encode acknowledgment intent: %v", err)
	}
	record["ack_intent"] = intent
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encode state record: %v", err)
	}
	if _, err := kv.Update(ctx, keys[0], data, entry.Revision()); err != nil {
		t.Fatalf("persist acknowledgment intent: %v", err)
	}
}

// TestDeliveryInspectorAckFloorRequiresContiguousAcknowledgments pins the
// contiguous sequence condition against a real consumer. A later delivery is
// acknowledged while an earlier one stays pending: the acknowledgment floor
// cannot advance over the gap, so the recorded intent is not proof and the
// inspector reports Unknown. Acknowledging the earlier delivery advances the
// floor over both, and only then does the same record become Settled.
func TestDeliveryInspectorAckFloorRequiresContiguousAcknowledgments(t *testing.T) {
	s := newSettleScope(t, func(cfg *brokernats.Config) {
		// Keep the earlier delivery pending while the later one is acknowledged;
		// a redelivery would change the attempt the intent records.
		cfg.AckWait = 30 * time.Second
	})
	s.publish(`{"floor":1}`)
	s.publish(`{"floor":2}`)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	stream, err := s.admin.js.Stream(ctx, s.stream)
	if err != nil {
		t.Fatalf("stream lookup: %v", err)
	}
	consumer, err := stream.Consumer(ctx, s.group)
	if err != nil {
		t.Fatalf("consumer lookup: %v", err)
	}
	first := fetchOne(t, consumer)
	second := fetchOne(t, consumer)
	firstMeta, err := first.Metadata()
	if err != nil {
		t.Fatalf("first metadata: %v", err)
	}
	secondMeta, err := second.Metadata()
	if err != nil {
		t.Fatalf("second metadata: %v", err)
	}
	if firstMeta.Sequence.Stream >= secondMeta.Sequence.Stream {
		t.Fatalf("delivery order = %d then %d, want ascending stream sequences",
			firstMeta.Sequence.Stream, secondMeta.Sequence.Stream)
	}
	identity := s.harness.identity(secondMeta.Sequence.Stream)

	if err := second.DoubleAck(ctx); err != nil {
		t.Fatalf("acknowledge later delivery: %v", err)
	}
	state := brokernats.NewInvocationState(ctx, s.kv, identity, s.log)
	if claimed, err := state.ClaimClassification(); err != nil || !claimed {
		t.Fatalf("ClaimClassification = (%v, %v), want the claim", claimed, err)
	}
	if authorized, err := state.AuthorizeSettlement(
		s.marks, nil,
	); err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization",
			authorized, err)
	}
	injectAckIntent(t, ctx, s.kv, identity, secondMeta.Sequence.Consumer)

	if floor := s.consumerInfo().AckFloor; floor.Stream >= firstMeta.Sequence.Stream {
		t.Fatalf("acknowledgment floor %+v advanced over the pending earlier delivery",
			floor)
	}
	disposition, err := s.inspect(t, ctx, identity)
	if err != nil || disposition != delivery.Unknown {
		t.Fatalf("Inspect with an unacknowledged earlier delivery = (%v, %v), want Unknown",
			disposition, err)
	}

	if err := first.DoubleAck(ctx); err != nil {
		t.Fatalf("acknowledge earlier delivery: %v", err)
	}
	testutil.WaitFor(t, operationTimeout, "acknowledgment floor to cover both deliveries", func() bool {
		floor := s.consumerInfo().AckFloor
		return floor.Stream >= identity.Sequence &&
			floor.Consumer >= secondMeta.Sequence.Consumer
	})

	disposition, err = s.inspect(t, ctx, identity)
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect after the floor advanced = (%v, %v), want Settled",
			disposition, err)
	}
}
