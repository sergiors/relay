//go:build integration && nats

package nats_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/testutil"
)

// This file pins the resource-generation identity of a NATS delivery against a
// real JetStream server: an ordinary redelivery and a second node keep the same
// generation-scoped identity and record, a recreated stream or consumer is
// detected at every lifecycle boundary Relay can observe, a reused sequence
// addresses a new record, and neither durable state, acknowledgment evidence,
// dead-letter provenance, nor terminal compaction crosses that boundary.

// acquireFrom pulls exactly one delivery from a fresh consumer over the backend.
func acquireFrom(
	t *testing.T, ctx context.Context, backend *brokernats.Backend,
) brokernats.TransportMessage {
	t.Helper()
	messages, err := newTransportConsumer(
		t, backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(), MaxBufferedEvents: 1,
		}).Acquire(ctx, 1)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("Acquire = %d messages, want 1", len(messages))
	}
	return messages[0]
}

// TestDeliveryIdentityIsGenerationScopedAcrossRedeliveryAndNodes proves the
// ordinary path: one delivery keeps one identity and one durable record across a
// native redelivery and across two independent connections, while a different
// provisioned namespace never shares that record.
func TestDeliveryIdentityIsGenerationScopedAcrossRedeliveryAndNodes(t *testing.T) {
	scope := newSettleScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*operationTimeout)
	defer cancel()

	identity := scope.scopePublish(t, `{"generation":"ordinary"}`)
	first := scope.acquire(t, ctx)
	if first.Identity != identity {
		t.Fatalf("acquired identity = %s, want %s", first.Identity, identity)
	}
	generation := first.Identity.Generation
	if generation != scope.harness.generation() {
		t.Fatalf("delivery generation = %s, want the bound generation %s",
			generation, scope.harness.generation())
	}

	state, err := scope.harness.backend.InvocationState(ctx, first, scope.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart("jobs/ordinary.run", time.Minute)
	if err != nil || !started || claim.Attempt != 1 || wait != 0 {
		t.Fatalf("TryStart = (started %v, claim %+v, wait %s, err %v), want a "+
			"fresh claim", started, claim, wait, err)
	}

	// Redelivery: the unacknowledged delivery returns after the ack window with
	// the same generation-scoped identity and the same durable record.
	deadline := time.Now().Add(10 * time.Second)
	var redelivered brokernats.TransportMessage
	for time.Now().Before(deadline) {
		messages, err := newTransportConsumer(
			t, scope.harness.backend, broker.ConsumerConfig{
				Log: testutil.DiscardLogger(), MaxBufferedEvents: 1,
			}).Acquire(ctx, 1)
		if err != nil {
			t.Fatalf("Acquire (redelivery): %v", err)
		}
		if len(messages) == 0 {
			continue
		}
		redelivered = messages[0]
		break
	}
	if redelivered.Identity != identity {
		t.Fatalf("redelivered identity = %s, want %s",
			redelivered.Identity, identity)
	}
	if redelivered.DeliveryAttempt < 2 {
		t.Fatalf("delivery attempt = %d, want a native redelivery",
			redelivered.DeliveryAttempt)
	}
	redeliveredState, err := scope.harness.backend.InvocationState(
		ctx, redelivered, scope.log)
	if err != nil {
		t.Fatalf("InvocationState (redelivery): %v", err)
	}
	if started, _, wait, err := redeliveredState.TryStart(
		"jobs/ordinary.run", time.Minute); err != nil || started || wait <= 0 {
		t.Fatalf("TryStart (redelivery) = (started %v, wait %s, err %v), want "+
			"the protected claim from the first node", started, wait, err)
	}

	// A second node (independent connection over the same configuration) binds
	// the same generation and observes the same record.
	second := scope.harness.restart()
	if err := second.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup (second node): %v", err)
	}
	secondState, err := second.InvocationState(ctx, first, scope.log)
	if err != nil {
		t.Fatalf("InvocationState (second node): %v", err)
	}
	if started, _, _, err := secondState.TryStart(
		"jobs/ordinary.run", time.Minute); err != nil || started {
		t.Fatalf("TryStart (second node) = (started %v, err %v), want no claim",
			started, err)
	}

	// A distinct provisioned namespace never aliases the sequence.
	other := newHarness(t, nil)
	if other.identity(identity.Sequence).String() == identity.String() {
		t.Fatal("a different provisioned namespace shares one identity")
	}
	if other.generation() == generation {
		t.Fatal("distinct harnesses reported one resource generation")
	}
}

// scopePublish publishes one event through the scope's stream and returns its
// generation-scoped identity.
func (s *settleScope) scopePublish(
	t *testing.T, payload string,
) brokernats.MessageIdentity {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	ack, err := s.harness.admin.js.Publish(ctx, s.harness.subject, []byte(payload))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	return s.harness.identity(ack.Sequence)
}

// TestRecreatedStreamIsRefusedAndKeepsGenerationIsolated drives a delivery
// through settlement in one generation, replaces the stream (and with it the
// consumer) under the same names, and pins that the bound backend refuses to
// continue, a restarted backend binds the new generation, the reused sequence
// starts a fresh record, the old record and evidence stay intact and inspectable,
// and terminal compaction stays per generation.
func TestRecreatedStreamIsRefusedAndKeepsGenerationIsolated(t *testing.T) {
	retention := time.Millisecond
	scope := newConsumeScope(t, func(cfg *brokernats.Config) {
		cfg.InvocationRetention = &retention
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*operationTimeout)
	defer cancel()

	const invocation = "billing/settle.run"
	identity, _ := scope.settleOneDelivery(t, ctx, invocation)
	oldGeneration := identity.Generation
	oldKey := soleRecordKey(t, scope.kv)
	scope.requireDisposition(t, identity, delivery.Settled)

	// A key written by an earlier build of this transport core stays untouched:
	// the previous key grammar is never reinterpreted.
	legacyKey := "inv.v1." + "6576656e7473" + "." + "72656c6179" + ".1"
	legacyValue := []byte(`{"schema":1,"settled_receipt":true}`)
	if _, err := scope.kv.Put(ctx, legacyKey, legacyValue); err != nil {
		t.Fatalf("plant previous-grammar record: %v", err)
	}

	scope.harness.recreateStream()

	if err := scope.harness.backend.EnsureGroup(ctx); !errors.Is(
		err, brokernats.ErrResourceReplaced) {
		t.Fatalf("EnsureGroup after replacement error = %v, want "+
			"ErrResourceReplaced", err)
	}
	if _, err := scope.consumer.Acquire(ctx, 1); !errors.Is(
		err, brokernats.ErrResourceReplaced) {
		t.Fatalf("Acquire after replacement error = %v, want "+
			"ErrResourceReplaced", err)
	}

	restarted := scope.harness.restart()
	if err := restarted.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup (restarted): %v", err)
	}
	newGeneration := scope.harness.generation()
	if newGeneration == oldGeneration {
		t.Fatal("the server did not distinguish the recreated resources")
	}

	scope.harness.publish(`{"generation":"replacement"}`)
	acquired := acquireFrom(t, ctx, restarted)
	if acquired.Identity.Sequence != identity.Sequence {
		t.Fatalf("reused sequence = %d, want %d",
			acquired.Identity.Sequence, identity.Sequence)
	}
	if acquired.Identity.Generation != newGeneration {
		t.Fatalf("new delivery generation = %s, want %s",
			acquired.Identity.Generation, newGeneration)
	}
	if acquired.Identity.String() == identity.String() {
		t.Fatal("a recreated stream reused the previous delivery identity")
	}

	fresh, err := restarted.InvocationState(ctx, acquired, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("InvocationState (new generation): %v", err)
	}
	if fresh.SettlementAuthorized() {
		t.Fatal("a reused sequence observed the previous generation's authorization")
	}
	started, claim, wait, err := fresh.TryStart(invocation, time.Minute)
	if err != nil || !started || claim.Attempt != 1 || wait != 0 {
		t.Fatalf("TryStart (new generation) = (started %v, claim %+v, wait %s, "+
			"err %v), want a fresh attempt-1 claim", started, claim, wait, err)
	}

	// The previous generation's record, authorization, and evidence remain.
	records := scope.records(t)
	if _, ok := records[oldKey]; !ok {
		t.Fatalf("record keys = %v, want the previous generation's record %q",
			recordKeysOf(records), oldKey)
	}
	if got := len(records); got != 3 {
		t.Fatalf("record keys = %v, want the previous record, the new record, "+
			"and the planted previous-grammar key", recordKeysOf(records))
	}
	scope.requireDisposition(t, identity, delivery.Settled)

	newKey := ""
	for key := range records {
		if key != oldKey && key != legacyKey {
			newKey = key
		}
	}
	if newKey == "" {
		t.Fatalf("record keys = %v, want the new generation's record",
			recordKeysOf(records))
	}
	newBefore := append([]byte(nil), records[newKey]...)

	// Compaction stays per generation: only the old settled record becomes a
	// receipt, the in-flight record and the previous key grammar are untouched.
	time.Sleep(50 * time.Millisecond)
	result, err := restarted.CleanupInvocationState(ctx)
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
	if !bytes.Equal(after[newKey], newBefore) {
		t.Fatal("compaction rewrote the new generation's in-flight record")
	}
	if !bytes.Equal(after[legacyKey], legacyValue) {
		t.Fatal("compaction rewrote the previous key grammar")
	}
	var receipt observedStateRecord
	if err := json.Unmarshal(after[oldKey], &receipt); err != nil {
		t.Fatalf("decode previous-generation receipt: %v", err)
	}
	if !receipt.SettledReceipt || !receipt.SettlementAuthorized ||
		receipt.AckEvidence == nil {
		t.Fatalf("previous-generation record = %+v, want a settlement receipt",
			receipt)
	}
	scope.requireDisposition(t, identity, delivery.Settled)
}

// soleRecordKey returns the single delivery record key the bucket holds.
func soleRecordKey(t *testing.T, kv jetstream.KeyValue) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	keys, err := kv.Keys(ctx)
	if err != nil {
		t.Fatalf("list record keys: %v", err)
	}
	if len(keys) != 1 {
		t.Fatalf("record keys = %v, want exactly one delivery record", keys)
	}
	return keys[0]
}

// TestRecreatedConsumerIsDetectedBeforeAcquisition pins the consumer boundary:
// with the stream and its messages untouched, a consumer recreated under the
// same name restarts its own sequence, and Relay refuses to acquire instead of
// stamping a delivery from the generation it still believes it owns. A restarted
// client then observes the reused stream sequence as a new record.
func TestRecreatedConsumerIsDetectedBeforeAcquisition(t *testing.T) {
	scope := newSettleScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*operationTimeout)
	defer cancel()

	identity := scope.scopePublish(t, `{"generation":"consumer"}`)
	first := scope.acquire(t, ctx)
	state, err := scope.harness.backend.InvocationState(ctx, first, scope.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	if started, _, _, err := state.TryStart(
		"jobs/consumer.run", time.Minute); err != nil || !started {
		t.Fatalf("TryStart = (started %v, err %v), want the first claim",
			started, err)
	}
	oldKey := soleRecordKey(t, scope.kv)

	scope.harness.recreateConsumer()
	if _, err := newTransportConsumer(
		t, scope.harness.backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(), MaxBufferedEvents: 1,
		},
	).Acquire(ctx, 1); !errors.Is(err, brokernats.ErrResourceReplaced) {
		t.Fatalf("Acquire after consumer recreation error = %v, want "+
			"ErrResourceReplaced", err)
	}

	restarted := scope.harness.restart()
	if err := restarted.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup (restarted): %v", err)
	}
	redelivered := acquireFrom(t, ctx, restarted)
	if redelivered.Identity.Sequence != identity.Sequence {
		t.Fatalf("reused stream sequence = %d, want the still-pending %d",
			redelivered.Identity.Sequence, identity.Sequence)
	}
	if redelivered.Identity.Generation == identity.Generation {
		t.Fatal("a recreated consumer kept the previous generation")
	}
	stateNew, err := restarted.InvocationState(ctx, redelivered, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("InvocationState (restarted): %v", err)
	}
	if stateNew.IsTerminal("jobs/consumer.run") {
		t.Fatal("the reused sequence observed the previous claim")
	}
	if started, claim, wait, err := stateNew.TryStart(
		"jobs/consumer.run", time.Minute); err != nil || !started ||
		claim.Attempt != 1 || wait != 0 {
		t.Fatalf("TryStart (restarted) = (started %v, claim %+v, wait %s, "+
			"err %v), want a fresh attempt-1 claim", started, claim, wait, err)
	}
	records := recordBytes(t, scope.kv)
	if _, ok := records[oldKey]; !ok {
		t.Fatalf("record keys = %v, want the previous record %q preserved",
			recordKeysOf(records), oldKey)
	}
	if len(records) != 2 {
		t.Fatalf("record keys = %v, want one record per consumer generation",
			recordKeysOf(records))
	}
}

// TestConsumeStopsWhenConsumerIsRecreated pins the component boundary: an
// active Consume loop does not keep serving a replacement it did not bind. It
// returns ErrResourceReplaced so the embedding component restarts it.
func TestConsumeStopsWhenConsumerIsRecreated(t *testing.T) {
	scope := newConsumeScope(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 2*operationTimeout)
	defer cancel()

	// Bind the consumer first, so the replacement happens after Relay owns a
	// generation even if the loop starts late.
	if _, err := scope.consumer.Acquire(ctx, 1); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- scope.consumer.Consume(
			ctx, func(context.Context, string, map[string]any) error {
				return nil
			})
	}()

	scope.harness.recreateConsumer()

	select {
	case err := <-done:
		if !errors.Is(err, brokernats.ErrResourceReplaced) {
			t.Fatalf("Consume error = %v, want ErrResourceReplaced", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Consume kept running after its consumer was replaced")
	}
}

// TestAcknowledgmentFloorRefusesReplacedResource pins the settlement boundary a
// replacement would otherwise break: a recorded intent from one generation is
// never proven by the acknowledgment floor of a recreated resource, even though
// its sequences cover the recorded attempt. The delivery stays Unknown so its
// dead-letter rows are preserved.
func TestAcknowledgmentFloorRefusesReplacedResource(t *testing.T) {
	scope := newSettleScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*operationTimeout)
	defer cancel()

	identity := scope.scopePublish(t, `{"generation":"floor"}`)
	message := scope.acquire(t, ctx)
	if message.Identity != identity {
		t.Fatalf("acquired identity = %s, want %s", message.Identity, identity)
	}
	scope.authorize(t, ctx, message)
	injectAckIntent(t, ctx, scope.kv, identity, 1)

	scope.harness.recreateStream()

	restarted := scope.harness.restart()
	if err := restarted.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup (restarted): %v", err)
	}
	// Advance the new consumer's acknowledgment floor past the recorded attempt.
	for range 3 {
		scope.harness.publish(`{"generation":"replacement-floor"}`)
	}
	consumer, err := func() (jetstream.Consumer, error) {
		stream, err := scope.harness.admin.js.Stream(ctx, scope.harness.stream)
		if err != nil {
			return nil, err
		}
		return stream.Consumer(ctx, scope.harness.group)
	}()
	if err != nil {
		t.Fatalf("consumer lookup: %v", err)
	}
	for range 3 {
		fetched := fetchOne(t, consumer)
		if err := fetched.DoubleAck(ctx); err != nil {
			t.Fatalf("acknowledge replacement delivery: %v", err)
		}
	}
	floor := scope.harness.consumerInfo().AckFloor
	if floor.Stream < identity.Sequence || floor.Consumer < 1 {
		t.Fatalf("replacement floor = %+v, want it to cover the recorded attempt",
			floor)
	}

	disposition, err := restarted.NewDeliveryInspector().Inspect(
		ctx, identity.Stream, identity.Consumer, identity.String())
	if !errors.Is(err, brokernats.ErrResourceReplaced) {
		t.Fatalf("Inspect error = %v, want ErrResourceReplaced", err)
	}
	if disposition != delivery.Unknown {
		t.Fatalf("Inspect disposition = %v, want Unknown", disposition)
	}
	keys, err := scope.kv.Keys(ctx)
	if err != nil {
		t.Fatalf("list record keys: %v", err)
	}
	if len(keys) != 1 {
		t.Fatalf("record keys = %v, want only the previous generation's record",
			keys)
	}
	entry, err := scope.kv.Get(ctx, keys[0])
	if err != nil {
		t.Fatalf("read record: %v", err)
	}
	var observed struct {
		AckEvidence *json.RawMessage `json:"ack_evidence"`
	}
	if err := json.Unmarshal(entry.Value(), &observed); err != nil {
		t.Fatalf("decode record: %v", err)
	}
	if observed.AckEvidence != nil {
		t.Fatal("inspection persisted evidence for a replaced resource")
	}
}

// TestSettleDeliveryRefusesRecreatedConsumerAndPreservesRows drives the real
// settlement path over a real JetStream handle: after durable settlement
// authorization and a required dead-letter row, the durable consumer is
// recreated under the same name. Backend.SettleDelivery must then refuse the
// stale handle with ErrResourceReplaced, send no acknowledgment, record no
// evidence, leave the source message stored, and keep the dead-letter row
// unsettled. The private acknowledgment handle is not injectable from this
// black-box package, so the absence of an ACK request is asserted through its
// observable consequences (the unit test pins the call count with a fake handle).
func TestSettleDeliveryRefusesRecreatedConsumerAndPreservesRows(t *testing.T) {
	scope := newConsumeScope(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 2*operationTimeout)
	defer cancel()

	identity := scope.publishEvent(t, `{"generation":"settle-replacement"}`)
	message := scope.acquireDelivery(t, ctx)
	if message.Identity != identity {
		t.Fatalf("acquired identity = %s, want %s", message.Identity, identity)
	}

	const invocation = "orders/confirm.run"
	state, err := scope.harness.backend.InvocationState(
		ctx, message, scope.harness.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart(invocation, time.Minute)
	if err != nil || !started || claim.Attempt != 1 || wait != 0 {
		t.Fatalf("TryStart = (started %v, claim %+v, wait %s, err %v), want a "+
			"fresh attempt-1 claim", started, claim, wait, err)
	}
	if !state.MarkExhausted(invocation, claim) {
		t.Fatal("MarkExhausted refused the confirmed claim")
	}
	row := deliveryRow(t, identity, invocation, claim.Attempt)
	authorized, err := scope.harness.backend.AuthorizeSettlement(
		ctx, message, scope.harness.log, scope.store, []dlq.Entry{row})
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want durable authorization",
			authorized, err)
	}
	rows := scope.rows(t)
	if len(rows) != 1 || rows[0].SettledAt != "" {
		t.Fatalf("rows = %+v, want the authorized row persisted and unsettled",
			rows)
	}

	scope.harness.recreateConsumer()

	result, err := scope.harness.backend.SettleDelivery(ctx, message, scope.store)
	if !errors.Is(err, brokernats.ErrResourceReplaced) {
		t.Fatalf("SettleDelivery error = %v, want ErrResourceReplaced", err)
	}
	if result.Acknowledged || result.DLQSettled ||
		result.Evidence != brokernats.SettlementEvidenceNone {
		t.Fatalf("Settlement = %+v, want no acknowledgment, evidence, or row "+
			"mark", result)
	}

	// No work loss: the source delivery is still stored, so no acknowledgment
	// reached the server.
	if info := scope.harness.streamInfo(); info.State.Msgs != 1 {
		t.Fatalf("stream messages = %d, want the refused delivery still stored",
			info.State.Msgs)
	}

	if rows := scope.rows(t); len(rows) != 1 || rows[0].SettledAt != "" {
		t.Fatalf("rows = %+v, want the dead-letter row preserved and unsettled",
			rows)
	}
	record := scope.recordJSON(t)
	if record.AckIntent == nil {
		t.Fatal("the refused settlement did not record its acknowledgment intent")
	}
	if record.AckEvidence != nil {
		t.Fatal("a refused settlement recorded acknowledgment evidence")
	}

	// The replacement, once bound by a restarted client, still receives the same
	// stream sequence under its own generation.
	restarted := scope.harness.restart()
	if err := restarted.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup (restarted): %v", err)
	}
	redelivered := acquireFrom(t, ctx, restarted)
	if redelivered.Identity.Sequence != identity.Sequence {
		t.Fatalf("replacement sequence = %d, want the stored %d",
			redelivered.Identity.Sequence, identity.Sequence)
	}
	if redelivered.Identity.Generation == identity.Generation {
		t.Fatal("the replacement kept the previous consumer generation")
	}
}
