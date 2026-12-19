//go:build integration && nats

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/testutil"
)

// This file pins attempt-ordering safety for ONE delivery under real JetStream:
// the acknowledgment intent/evidence documents are durable state, the rows are
// real PostgreSQL rows, and every assertion below is about observable results
// (settlement outcome, record contents, inspector disposition, pending set),
// never private implementation flow.
//
// Empirically (probed against nats:2.11.8), a redelivered message carries a
// NEW consumer sequence for the same stream sequence, so two acquired handles
// for one delivery genuinely differ in their consumer sequence: the first
// delivery is the earlier (lower) attempt and the redelivery is the later
// (higher) attempt.

// observedAckIntent is the durable acknowledgment intent document.
type observedAckIntent struct {
	Stream           string `json:"stream"`
	Consumer         string `json:"consumer"`
	StreamSequence   uint64 `json:"stream_sequence"`
	ConsumerSequence uint64 `json:"consumer_sequence"`
}

func ackIntentOf(t *testing.T, s *settlementScope) *observedAckIntent {
	t.Helper()
	raw, ok := recordJSON(t, s)["ack_intent"]
	if !ok || string(raw) == "null" {
		return nil
	}
	var intent observedAckIntent
	if err := json.Unmarshal(raw, &intent); err != nil {
		t.Fatalf("decode acknowledgment intent: %v", err)
	}
	return &intent
}

// ackEvidencePresent reports evidence presence without touching *testing.T, so
// it is safe from concurrently settling goroutines. Any read or decode problem
// counts as "no evidence": the caller's ordering assertion then fails closed.
func ackEvidencePresent(ctx context.Context, s *settlementScope) bool {
	keys, err := s.kv.Keys(ctx)
	if err != nil || len(keys) != 1 {
		return false
	}
	entry, err := s.kv.Get(ctx, keys[0])
	if err != nil {
		return false
	}
	var record struct {
		AckEvidence *json.RawMessage `json:"ack_evidence"`
	}
	if err := json.Unmarshal(entry.Value(), &record); err != nil {
		return false
	}
	return record.AckEvidence != nil && string(*record.AckEvidence) != "null"
}

// acquireRedelivery waits out the consumer's acknowledgment window and returns
// a fresh handle for the SAME delivery from a later delivery attempt.
func acquireRedelivery(
	t *testing.T, ctx context.Context,
	s *settlementScope, first brokernats.TransportMessage,
) brokernats.TransportMessage {
	t.Helper()
	consumer := newTransportConsumer(
		t, s.harness.backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(),
		})
	var second brokernats.TransportMessage
	for second.Identity.Sequence == 0 && ctx.Err() == nil {
		messages, err := consumer.Acquire(ctx, 1)
		if err != nil {
			t.Fatalf("redelivery Acquire: %v", err)
		}
		for _, message := range messages {
			if message.Identity == first.Identity &&
				message.DeliveryAttempt > first.DeliveryAttempt {
				second = message
			}
		}
	}
	if second.Identity.Sequence == 0 {
		t.Fatal("the acquired delivery was not redelivered")
	}
	return second
}

// TestSettleDeliveryLaterAttemptIntentNeverStrandsTheEarlierAttempt stages the
// attempt-ordering hazard deterministically: an acknowledgment intent from a
// LATER (higher consumer-sequence) attempt holds the record's compare-and-set
// first — as a racing later attempt would leave it — and then the EARLIER
// (lower consumer-sequence) handle settles with a confirmed DoubleAck.
//
// The settlement must not strand: the intent yields to the earliest observed
// attempt, evidence is recorded for the real attempt that confirmed, the real
// PostgreSQL row is marked from that proof only, and the inspector reports
// Settled. The phantom intent is seeded through the same record shape the
// component writes because the interleaving cannot be scheduled through the
// public API; every assertion below reads observable result or durable state.
func TestSettleDeliveryLaterAttemptIntentNeverStrandsTheEarlierAttempt(
	t *testing.T,
) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	message := acquireOne(t, ctx, s)
	if message.Identity != s.identity {
		t.Fatalf("acquired identity = %s, want the scope delivery %s",
			message.Identity, s.identity)
	}
	state := stateFor(t, ctx, s, message)
	row := authorizeWithRow(t, s, s.identity, state, "billing/later_attempt.run", 1)

	// A later attempt's intent won the CAS: strictly above any attempt this
	// single-message fixture can produce.
	const laterAttempt = 32
	injectAckIntent(t, ctx, s.kv, s.identity, laterAttempt)

	intent := ackIntentOf(t, s)
	if intent == nil || intent.ConsumerSequence != laterAttempt {
		t.Fatalf("seeded intent = %+v, want consumer sequence %d",
			intent, laterAttempt)
	}

	// The phantom intent proves nothing: the floor cannot cover an attempt that
	// never acknowledged, so the delivery stays Unknown and the row unsettled.
	disposition, err := inspectIdentity(t, ctx, s, s.identity)
	if err != nil || disposition != delivery.Unknown {
		t.Fatalf("Inspect with a later-attempt intent = (%v, %v), want Unknown",
			disposition, err)
	}
	requireRowUnsettled(t, s, row)

	ordered := &evidenceOrderStore{
		Store: s.store,
		probe: func() bool { return ackEvidencePresent(ctx, s) },
	}
	result, err := s.harness.backend.SettleDelivery(ctx, message, ordered)
	if err != nil || !result.Acknowledged {
		t.Fatalf("SettleDelivery with a later-attempt intent = (%+v, %v), want a "+
			"confirmed settlement, not a stranded attempt", result, err)
	}
	if result.Proof != brokernats.SettlementProofDoubleAck ||
		result.Evidence != brokernats.SettlementEvidenceRecord ||
		!result.DLQSettled {
		t.Fatalf("Settlement = %+v, want confirmed evidence and the row mark",
			result)
	}

	intent = ackIntentOf(t, s)
	evidence := ackEvidenceOf(t, s)
	if intent == nil || evidence == nil {
		t.Fatalf("record = intent %+v evidence %+v, want both persisted",
			intent, evidence)
	}
	if intent.ConsumerSequence >= laterAttempt || intent.ConsumerSequence == 0 {
		t.Fatalf("intent consumer sequence = %d, want the real earliest attempt "+
			"(0 < n < %d)", intent.ConsumerSequence, laterAttempt)
	}
	if evidence.ConsumerSequence != intent.ConsumerSequence {
		t.Fatalf("evidence consumer sequence = %d, want the recorded intent "+
			"attempt %d", evidence.ConsumerSequence, intent.ConsumerSequence)
	}
	if evidence.Stream != s.identity.Stream ||
		evidence.Consumer != s.identity.Consumer ||
		evidence.StreamSequence != s.identity.Sequence {
		t.Fatalf("evidence = %+v, want the exact delivery", evidence)
	}

	ordered.mu.Lock()
	observed := append([]bool(nil), ordered.observed...)
	ordered.mu.Unlock()
	if len(observed) == 0 {
		t.Fatal("the settlement mark never ran")
	}
	for i, evidenced := range observed {
		if !evidenced {
			t.Fatalf("settlement mark %d ran without durable evidence", i)
		}
	}
	requireRowSettled(t, s, row)

	// Non-regression: further attempts never rewrite the recorded evidence nor
	// move the settled timestamp.
	recordBefore := s.recordBytes(t)
	settledAt := getRow(t, s, row.ID).SettledAt
	for i := 0; i < 2; i++ {
		repeat, err := s.harness.backend.SettleDelivery(ctx, message, ordered)
		if err != nil || !repeat.Acknowledged ||
			repeat.Evidence != brokernats.SettlementEvidenceRecord ||
			!repeat.DLQSettled {
			t.Fatalf("repeat settlement %d = (%+v, %v), want the recorded "+
				"outcome", i, repeat, err)
		}
	}
	if got := string(s.recordBytes(t)); got != string(recordBefore) {
		t.Fatal("a later attempt rewrote the recorded intent or evidence")
	}
	if got := getRow(t, s, row.ID).SettledAt; got != settledAt {
		t.Fatalf("settled timestamp moved from %q to %q", settledAt, got)
	}

	disposition, err = inspectIdentity(t, ctx, s, s.identity)
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect after settlement = (%v, %v), want Settled",
			disposition, err)
	}
}

// TestSettleDeliveryConcurrentAttemptHandlesNeverRegressOrMarkWithoutProof
// races TWO real handles for the SAME delivery — the first delivery attempt and
// its redelivery, which empirically carry different consumer sequences. The
// later (higher) attempt's goroutine is launched first so its intent can win
// the first CAS, but every interleaving must hold:
//
//   - no attempt may mark dead-letter rows without durable proof (the store
//     probe observes the record at each mark);
//   - a tolerated racing failure is only an unproven/unrecorded outcome that
//     preserves the row, never another error and never a mark;
//   - a follow-up attempt must converge on the single durable outcome (no
//     stranding), with evidence at or above the recorded intent;
//   - recorded evidence never regresses across subsequent attempts with either
//     handle, and the settled row's timestamp never moves.
func TestSettleDeliveryConcurrentAttemptHandlesNeverRegressOrMarkWithoutProof(
	t *testing.T,
) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	first := acquireOne(t, ctx, s)
	if first.Identity != s.identity {
		t.Fatalf("acquired identity = %s, want the scope delivery %s",
			first.Identity, s.identity)
	}
	state := stateFor(t, ctx, s, first)
	row := authorizeWithRow(t, s, s.identity, state, "billing/attempt_race.run", 1)
	second := acquireRedelivery(t, ctx, s, first)

	ordered := &evidenceOrderStore{
		Store: s.store,
		probe: func() bool { return ackEvidencePresent(ctx, s) },
	}

	type outcome struct {
		result brokernats.Settlement
		err    error
	}
	results := make([]outcome, 2)
	// The later attempt launches first: its intent can win the opening CAS
	// before the earlier attempt confirms its DoubleAck.
	runs := make([]func(), 2)
	runs[0] = func() {
		results[0].result, results[0].err = s.harness.backend.SettleDelivery(
			ctx, second, ordered)
	}
	runs[1] = func() {
		results[1].result, results[1].err = s.harness.backend.SettleDelivery(
			ctx, first, ordered)
	}
	raceAll(runs)

	unproven := 0
	for i, got := range results {
		if got.err != nil {
			// Only "not provable yet" outcomes are tolerated; both preserve
			// every row and leave no mark behind.
			if !errors.Is(got.err, brokernats.ErrSettlementUnknown) &&
				!errors.Is(got.err, brokernats.ErrSettlementEvidenceUnrecorded) {
				t.Fatalf("racing attempt %d = (%+v, %v), want an unproven or "+
					"unevidenced outcome only", i, got.result, got.err)
			}
			if got.result.DLQSettled {
				t.Fatalf("racing attempt %d marked dead-letter rows without "+
					"durable proof: %+v", i, got.result)
			}
			unproven++
			continue
		}
		if !got.result.Acknowledged ||
			got.result.Evidence == brokernats.SettlementEvidenceNone ||
			!got.result.DLQSettled {
			t.Fatalf("racing attempt %d = %+v, want evidenced settlement with "+
				"the row mark", i, got.result)
		}
	}

	// Convergence: however the race resolved, a follow-up attempt with either
	// handle resolves the delivery from its single durable outcome.
	for i, handle := range []brokernats.TransportMessage{first, second} {
		final, err := s.harness.backend.SettleDelivery(ctx, handle, ordered)
		if err != nil || !final.Acknowledged ||
			final.Evidence == brokernats.SettlementEvidenceNone ||
			!final.DLQSettled {
			t.Fatalf("converging attempt %d = (%+v, %v) after %d unproven racing "+
				"outcomes, want the durable settlement", i, final, err, unproven)
		}
	}

	intent := ackIntentOf(t, s)
	evidence := ackEvidenceOf(t, s)
	if intent == nil || evidence == nil {
		t.Fatalf("record = intent %+v evidence %+v, want both persisted",
			intent, evidence)
	}
	// Anti-strand: the floor target may never exceed the evidenced attempt, so
	// evidence cannot be unreachable from the intent it belongs to.
	if evidence.ConsumerSequence < intent.ConsumerSequence {
		t.Fatalf("evidence consumer sequence %d precedes the recorded intent "+
			"attempt %d", evidence.ConsumerSequence, intent.ConsumerSequence)
	}
	if evidence.Stream != s.identity.Stream ||
		evidence.Consumer != s.identity.Consumer ||
		evidence.StreamSequence != s.identity.Sequence {
		t.Fatalf("evidence = %+v, want the exact delivery", evidence)
	}
	if evidence.Proof != brokernats.SettlementProofDoubleAck &&
		evidence.Proof != brokernats.SettlementProofAckFloor {
		t.Fatalf("evidence proof = %q, want a confirmed proof", evidence.Proof)
	}

	ordered.mu.Lock()
	observed := append([]bool(nil), ordered.observed...)
	ordered.mu.Unlock()
	if len(observed) == 0 {
		t.Fatal("no dead-letter settlement mark ran")
	}
	for i, evidenced := range observed {
		if !evidenced {
			t.Fatalf("settlement mark %d ran without durable evidence", i)
		}
	}
	requireRowSettled(t, s, row)

	// Non-regression across further attempts with BOTH handles.
	recordBefore := s.recordBytes(t)
	settledAt := getRow(t, s, row.ID).SettledAt
	for _, handle := range []brokernats.TransportMessage{first, second} {
		repeat, err := s.harness.backend.SettleDelivery(ctx, handle, ordered)
		if err != nil || !repeat.Acknowledged ||
			repeat.Evidence != brokernats.SettlementEvidenceRecord ||
			!repeat.DLQSettled {
			t.Fatalf("repeat SettleDelivery = (%+v, %v), want the recorded "+
				"outcome", repeat, err)
		}
	}
	if got := string(s.recordBytes(t)); got != string(recordBefore) {
		t.Fatal("a later attempt rewrote the recorded intent or evidence")
	}
	if got := getRow(t, s, row.ID).SettledAt; got != settledAt {
		t.Fatalf("settled timestamp moved from %q to %q", settledAt, got)
	}

	disposition, err := inspectIdentity(t, ctx, s, s.identity)
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect after convergence = (%v, %v), want Settled",
			disposition, err)
	}
	testutil.WaitFor(t, operationTimeout,
		"settled delivery to leave the consumer pending set", func() bool {
			return s.harness.consumerInfo().NumAckPending == 0
		})
}
