//go:build integration && nats

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// This file pins the settlement evidence lifecycle against BOTH real
// boundaries at once: a real JetStream consumer (acknowledgment, acknowledgment
// floor, pending set) and schema-isolated PostgreSQL dead-letter rows. Every
// row assertion below reads the actual persisted row, not a recorder.

// stateFor binds one acquired delivery's durable state through the production
// construction path (the shared backend over the bound bucket).
func stateFor(
	t *testing.T, ctx context.Context,
	s *settlementScope, message brokernats.TransportMessage,
) brokernats.State {
	t.Helper()
	state, err := s.harness.backend.InvocationState(ctx, message, s.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	return state
}

// acquireOne pulls one message through the backend's durable consumer so the
// handle carries the private acknowledgment handle settlement requires.
func acquireOne(
	t *testing.T, ctx context.Context, s *settlementScope,
) brokernats.TransportMessage {
	t.Helper()
	messages, err := newTransportConsumer(
		t, s.harness.backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(),
		}).Acquire(ctx, 1)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("Acquire = %d messages, want 1", len(messages))
	}
	return messages[0]
}

// deliveryRow builds a dead-letter row bound to an arbitrary delivery identity
// (settlementScope.deadLetterEntry is bound to the scope's own identity).
func deliveryRow(
	t *testing.T, identity brokernats.MessageIdentity,
	invocationID string, attempts int,
) dlq.Entry {
	t.Helper()
	messageID := identity.String()
	deliveryID := dlq.NewDeliveryID(identity.Stream, identity.Consumer, messageID)
	entry := dlq.Entry{
		ID:              dlq.NewIDForDelivery(deliveryID, invocationID),
		Source:          identity.Stream,
		SourceGroup:     identity.Consumer,
		SourceMessageID: messageID,
		DeliveryID:      deliveryID,
		Consumer:        identity.Consumer,
		Event:           `{"event_name":"INSERT"}`,
		HandlerAttempts: attempts,
		Reason:          fmt.Sprintf("invocation %q rejected", invocationID),
		Timestamp: time.Date(
			2026, 12, 15, 12, 0, 0, 0, time.UTC,
		).Format(time.RFC3339),
	}
	app, handler, ok := cutInvocation(invocationID)
	if !ok {
		t.Fatalf("invocation %q must be <app>/<handler>", invocationID)
	}
	entry.App, entry.Handler = app, handler
	return entry
}

func cutInvocation(invocationID string) (string, string, bool) {
	for i := 0; i < len(invocationID); i++ {
		if invocationID[i] == '/' {
			return invocationID[:i], invocationID[i+1:], true
		}
	}
	return "", "", false
}

func getRow(t *testing.T, s *settlementScope, id string) dlq.Entry {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	entry, ok, err := s.store.GetDLQEntry(ctx, id)
	if err != nil || !ok {
		t.Fatalf("GetDLQEntry(%s) = (ok %v, err %v), want a persisted row",
			id, ok, err)
	}
	return entry
}

func requireRowUnsettled(t *testing.T, s *settlementScope, want dlq.Entry) {
	t.Helper()
	got := getRow(t, s, want.ID)
	if got.SettledAt != "" {
		t.Fatalf("row %s settled at %q without confirmed settlement evidence",
			want.ID, got.SettledAt)
	}
}

func requireRowSettled(t *testing.T, s *settlementScope, want dlq.Entry) {
	t.Helper()
	got := getRow(t, s, want.ID)
	if got.SettledAt == "" {
		t.Fatalf("row %s is still unsettled", want.ID)
	}
}

// observedAckEvidence is the durable evidence document the component records,
// decoded here from the raw record so assertions pin its exact contents.
type observedAckEvidence struct {
	Stream           string                     `json:"stream"`
	Consumer         string                     `json:"consumer"`
	StreamSequence   uint64                     `json:"stream_sequence"`
	ConsumerSequence uint64                     `json:"consumer_sequence"`
	Proof            brokernats.SettlementProof `json:"proof"`
	AckedAtMillis    int64                      `json:"acked_at_ms"`
}

func recordJSON(t *testing.T, s *settlementScope) map[string]json.RawMessage {
	t.Helper()
	var record map[string]json.RawMessage
	if err := json.Unmarshal(s.recordBytes(t), &record); err != nil {
		t.Fatalf("decode state record: %v", err)
	}
	return record
}

// ackEvidenceOf returns the record's durable acknowledgment evidence, or nil
// when none has been established.
func ackEvidenceOf(t *testing.T, s *settlementScope) *observedAckEvidence {
	t.Helper()
	raw, ok := recordJSON(t, s)["ack_evidence"]
	if !ok || string(raw) == "null" {
		return nil
	}
	var evidence observedAckEvidence
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatalf("decode acknowledgment evidence: %v", err)
	}
	return &evidence
}

// inspectIdentity asks this scope's production inspector for one delivery.
func inspectIdentity(
	t *testing.T, ctx context.Context,
	s *settlementScope, identity brokernats.MessageIdentity,
) (delivery.Disposition, error) {
	t.Helper()
	return s.harness.backend.NewDeliveryInspector().Inspect(
		ctx, identity.Stream, identity.Consumer, identity.String())
}

var errSettlementMarkUnavailable = errors.New("dead-letter settlement mark unavailable")

// evidenceOrderStore observes whether durable acknowledgment evidence exists at
// the exact moment the dead-letter settlement mark runs. A false observation
// fails the ordering requirement: rows may never be marked from an unevidenced
// settlement. It is safe for concurrent settlement attempts.
type evidenceOrderStore struct {
	dlq.Store
	probe func() bool

	mu       sync.Mutex
	observed []bool
}

func (s *evidenceOrderStore) MarkDLQDeliverySettled(
	ctx context.Context, deliveryID string, settledAt time.Time,
) error {
	evidenced := s.probe()
	s.mu.Lock()
	s.observed = append(s.observed, evidenced)
	s.mu.Unlock()
	return s.Store.MarkDLQDeliverySettled(ctx, deliveryID, settledAt)
}

// flakyMarkStore fails the first failRemaining settlement marks and then
// delegates to the real PostgreSQL store, so the failure and the retry both run
// against actual rows.
type flakyMarkStore struct {
	dlq.Store
	failRemaining int
	attempts      int
}

func (s *flakyMarkStore) MarkDLQDeliverySettled(
	ctx context.Context, deliveryID string, settledAt time.Time,
) error {
	s.attempts++
	if s.failRemaining > 0 {
		s.failRemaining--
		return errSettlementMarkUnavailable
	}
	return s.Store.MarkDLQDeliverySettled(ctx, deliveryID, settledAt)
}

// newGapScope provisions an isolated scope with TWO published deliveries and an
// acknowledgment window long enough that the earlier delivery stays pending
// while the later one is acknowledged.
func newGapScope(t *testing.T) *settlementScope {
	return newGapScopeWithRetention(t, jetstream.WorkQueuePolicy)
}

func newGapScopeWithRetention(
	t *testing.T, retention jetstream.RetentionPolicy,
) *settlementScope {
	t.Helper()
	adm := requireAdmin(t)
	bucket, kv := newStateBucket(t, adm)
	h := newHarnessWithRetention(t, retention, func(cfg *brokernats.Config) {
		cfg.KVBucket = bucket
		cfg.AckWait = 30 * time.Second
	})
	h.ensureGroup()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	first, err := adm.js.Publish(ctx, h.subject, []byte(`{"gap":1}`))
	if err != nil {
		t.Fatalf("publish first gap message: %v", err)
	}
	if _, err := adm.js.Publish(ctx, h.subject, []byte(`{"gap":2}`)); err != nil {
		t.Fatalf("publish second gap message: %v", err)
	}
	return &settlementScope{
		stateScope: &stateScope{
			harness:  h,
			adm:      adm,
			bucket:   bucket,
			kv:       kv,
			identity: h.identity(first.Sequence),
			log:      testutil.DiscardLogger(),
		},
		store: testutil.OpenState(t, testutil.NewStateDSN(t)),
	}
}

// authorizeWithRow drives one delivery to an exhausted invocation, persists its
// dead-letter row through the real store, and durably authorizes settlement.
// The row is bound to identity, which must be the delivery state was built
// from.
func authorizeWithRow(
	t *testing.T, s *settlementScope,
	identity brokernats.MessageIdentity, state brokernats.State,
	invocationID string, attempts int,
) dlq.Entry {
	t.Helper()
	row := deliveryRow(t, identity, invocationID, attempts)
	exhaustFirstAttempt(t, state, invocationID)
	authorized, err := state.AuthorizeSettlement(s.store, []dlq.Entry{row})
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization with the row",
			authorized, err)
	}
	requireRowUnsettled(t, s, row)
	s.requireSettlementFlag(t, true)
	return row
}

// TestSettleDeliveryConfirmedAckSettlesPostgresRowsWithRecordedEvidence pins
// the confirmed success path end to end: an authorized delivery with a real
// PostgreSQL dead-letter row is acknowledged with a server-confirmed DoubleAck,
// the exact attempt is recorded as durable evidence BEFORE the row is marked,
// the row becomes settled (and therefore removable), the source leaves the
// consumer's pending set, and the inspector reports Settled from that evidence.
func TestSettleDeliveryConfirmedAckSettlesPostgresRowsWithRecordedEvidence(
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
	row := authorizeWithRow(t, s, s.identity, state, "billing/decline.run", 1)

	// While no settlement evidence exists, the row protects the recoverable
	// delivery: administrative removal must refuse it.
	if _, err := s.store.DeleteDLQEntry(ctx, row.ID); !errors.Is(
		err, dlq.ErrEntryUnsettled) {
		t.Fatalf("DeleteDLQEntry on an unsettled row = %v, want ErrEntryUnsettled",
			err)
	}

	result, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
	if err != nil || !result.Acknowledged {
		t.Fatalf("SettleDelivery = (%+v, %v), want a confirmed acknowledgment",
			result, err)
	}
	if result.Proof != brokernats.SettlementProofDoubleAck {
		t.Fatalf("proof = %q, want %q",
			result.Proof, brokernats.SettlementProofDoubleAck)
	}
	if result.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("evidence = %q, want a durable record", result.Evidence)
	}
	if !result.DLQSettled {
		t.Fatal("dead-letter rows were not marked settled")
	}

	requireRowSettled(t, s, row)

	evidence := ackEvidenceOf(t, s)
	if evidence == nil {
		t.Fatal("the record holds no durable acknowledgment evidence")
	}
	if evidence.Proof != brokernats.SettlementProofDoubleAck ||
		evidence.Stream != s.identity.Stream ||
		evidence.Consumer != s.identity.Consumer ||
		evidence.StreamSequence != s.identity.Sequence ||
		evidence.ConsumerSequence == 0 {
		t.Fatalf("acknowledgment evidence = %+v, want the exact confirmed attempt",
			evidence)
	}

	testutil.WaitFor(t, operationTimeout,
		"acknowledged delivery to leave the consumer pending set", func() bool {
			return s.harness.consumerInfo().NumAckPending == 0
		})

	disposition, err := inspectIdentity(t, ctx, s, s.identity)
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect = (%v, %v), want Settled from recorded evidence",
			disposition, err)
	}

	// Settled rows are exactly the rows administration may remove.
	deleted, err := s.store.DeleteDLQEntry(ctx, row.ID)
	if err != nil || !deleted {
		t.Fatalf("DeleteDLQEntry on a settled row = (%v, %v), want removal",
			deleted, err)
	}
}

// TestSettleDeliveryRefusesUnauthorizedAndRecoverablePreservingPending proves
// an acquired delivery is never acknowledged without durable authorization: an
// untouched record and a record with recoverable running state are both
// refused, the source stays pending, no record is rewritten, and no dead-letter
// row appears. Completing the invocation afterwards lets the same delivery
// settle.
func TestSettleDeliveryRefusesUnauthorizedAndRecoverablePreservingPending(
	t *testing.T,
) {
	t.Run("unauthorized", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()

		message := acquireOne(t, ctx, s)
		result, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
		if !errors.Is(err, brokernats.ErrSettlementNotAuthorized) {
			t.Fatalf("SettleDelivery error = %v, want ErrSettlementNotAuthorized",
				err)
		}
		if result.Acknowledged || result.DLQSettled {
			t.Fatalf("Settlement = %+v, want no acknowledgment or row mark",
				result)
		}
		if keys := s.recordKeys(t); len(keys) != 0 {
			t.Fatalf("record keys = %v, want no record created", keys)
		}
		s.requireRowCount(t, 0)
		if pending := s.harness.consumerInfo().NumAckPending; pending != 1 {
			t.Fatalf("pending acknowledgments = %d, want the delivery preserved",
				pending)
		}
		disposition, err := inspectIdentity(t, ctx, s, s.identity)
		if err != nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect = (%v, %v), want Unknown without an attempt",
				disposition, err)
		}
	})

	t.Run("recoverable state", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()

		message := acquireOne(t, ctx, s)
		state := stateFor(t, ctx, s, message)
		claim := requireClaim(t, state, "orders/pack.run")

		authorized, err := state.AuthorizeSettlement(s.store, nil)
		requireSettlementRefusal(t, authorized, err)
		s.requireSettlementFlag(t, false)

		before := s.recordBytes(t)
		result, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
		if !errors.Is(err, brokernats.ErrSettlementNotAuthorized) {
			t.Fatalf("SettleDelivery with a running claim = %v, want "+
				"ErrSettlementNotAuthorized", err)
		}
		if result.Acknowledged || result.DLQSettled {
			t.Fatalf("Settlement = %+v, want no acknowledgment or row mark",
				result)
		}
		if got := string(s.recordBytes(t)); got != string(before) {
			t.Fatal("a refused settlement rewrote the record")
		}
		s.requireRowCount(t, 0)
		if pending := s.harness.consumerInfo().NumAckPending; pending != 1 {
			t.Fatalf("pending acknowledgments = %d, want the delivery preserved",
				pending)
		}

		if !state.MarkComplete("orders/pack.run", claim) {
			t.Fatalf("MarkComplete refused the confirmed claim")
		}
		authorized, err = state.AuthorizeSettlement(s.store, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement after completion = (%v, %v), want "+
				"authorization", authorized, err)
		}
		result, err = s.harness.backend.SettleDelivery(ctx, message, s.store)
		if err != nil || !result.Acknowledged {
			t.Fatalf("SettleDelivery after authorization = (%+v, %v), want a "+
				"confirmed acknowledgment", result, err)
		}
		testutil.WaitFor(t, operationTimeout,
			"settled delivery to leave the consumer pending set", func() bool {
				return s.harness.consumerInfo().NumAckPending == 0
			})
	})
}

// TestSettleDeliveryMarksDeadLetterRowsOnlyAfterDurableEvidence pins the
// evidence-ordering requirement: the dead-letter settlement mark runs only
// while the record already holds durable acknowledgment evidence. A mark that
// ever observes an unevidenced record is an ordering violation.
func TestSettleDeliveryMarksDeadLetterRowsOnlyAfterDurableEvidence(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	message := acquireOne(t, ctx, s)
	state := stateFor(t, ctx, s, message)
	row := authorizeWithRow(t, s, s.identity, state, "orders/void.run", 1)

	ordered := &evidenceOrderStore{
		Store: s.store,
		probe: func() bool { return ackEvidenceOf(t, s) != nil },
	}
	result, err := s.harness.backend.SettleDelivery(ctx, message, ordered)
	if err != nil || !result.Acknowledged || !result.DLQSettled {
		t.Fatalf("SettleDelivery = (%+v, %v), want confirmed evidenced settlement",
			result, err)
	}
	if len(ordered.observed) == 0 {
		t.Fatal("the settlement mark never ran")
	}
	for i, evidenced := range ordered.observed {
		if !evidenced {
			t.Fatalf("settlement mark %d ran before durable acknowledgment "+
				"evidence existed", i)
		}
	}
	requireRowSettled(t, s, row)
}

// TestSettleDeliveryBoundStateLossPreservesDeadLetterRows is a REAL resource
// fault, not a simulation: the bound invocation-state bucket is deleted before
// settlement. Settlement must fail before acknowledging anything, no row may be
// marked, the persisted row stays unsettled, and the inspector must error
// instead of reporting a disposition from unreadable state.
func TestSettleDeliveryBoundStateLossPreservesDeadLetterRows(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	message := acquireOne(t, ctx, s)
	state := stateFor(t, ctx, s, message)
	row := authorizeWithRow(t, s, s.identity, state, "orders/loss.run", 1)

	if err := s.adm.js.DeleteKeyValue(ctx, s.bucket); err != nil {
		t.Fatalf("delete bound state bucket: %v", err)
	}

	result, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
	if err == nil || result.Acknowledged || result.DLQSettled {
		t.Fatalf("SettleDelivery with lost state = (%+v, %v), want a failure "+
			"that acknowledges nothing and marks nothing", result, err)
	}
	requireRowUnsettled(t, s, row)

	disposition, err := inspectIdentity(t, ctx, s, s.identity)
	if err == nil || disposition == delivery.Settled {
		t.Fatalf("Inspect with unreadable state = (%v, %v), want an error, never "+
			"a settled disposition", disposition, err)
	}
}

// TestSettleDeliveryMarkFailureReconciledThroughInspector pins the split
// between broker settlement and the PostgreSQL mark: when the mark fails, the
// acknowledgment and its durable evidence still stand, the REAL row stays
// unsettled, and the inspector's Settled answer is exactly what the worker's
// reconciliation uses to retry the mark on a later pass.
func TestSettleDeliveryMarkFailureReconciledThroughInspector(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	message := acquireOne(t, ctx, s)
	state := stateFor(t, ctx, s, message)
	row := authorizeWithRow(t, s, s.identity, state, "billing/capture.run", 1)

	flaky := &flakyMarkStore{Store: s.store, failRemaining: 1}
	result, err := s.harness.backend.SettleDelivery(ctx, message, flaky)
	if err != nil || !result.Acknowledged {
		t.Fatalf("SettleDelivery with a failing mark = (%+v, %v), want the "+
			"acknowledgment to stand", result, err)
	}
	if result.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("evidence = %q, want a durable record", result.Evidence)
	}
	if result.DLQSettled {
		t.Fatal("DLQSettled reported true although the mark failed")
	}
	if flaky.attempts != 1 {
		t.Fatalf("settlement mark attempts = %d, want 1", flaky.attempts)
	}
	requireRowUnsettled(t, s, row)

	// The worker's reconciliation loop asks the inspector; a Settled answer is
	// the only license to retry the mark.
	disposition, err := inspectIdentity(t, ctx, s, s.identity)
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect after the mark failure = (%v, %v), want Settled so "+
			"reconciliation can retry", disposition, err)
	}
	deliveryID := dlq.NewDeliveryID(
		s.identity.Stream, s.identity.Consumer, s.identity.String())
	if err := s.store.MarkDLQDeliverySettled(
		ctx, deliveryID, time.Now()); err != nil {
		t.Fatalf("reconciliation mark: %v", err)
	}
	requireRowSettled(t, s, row)
	settledAt := getRow(t, s, row.ID).SettledAt

	// A repeated settlement retries the idempotent mark without moving the
	// settled timestamp of an already-settled row.
	repeat, err := s.harness.backend.SettleDelivery(ctx, message, flaky)
	if err != nil || !repeat.DLQSettled {
		t.Fatalf("repeated SettleDelivery = (%+v, %v), want the mark retried",
			repeat, err)
	}
	if got := getRow(t, s, row.ID).SettledAt; got != settledAt {
		t.Fatalf("settled timestamp moved from %q to %q", settledAt, got)
	}
}

// TestSimulatedLostAckConfirmationStaysUnknownUntilFloorCoversIntent is an
// APPLICATION-LEVEL SIMULATION of a lost acknowledgment confirmation: the
// acknowledgment request is sent with a fire-and-forget Ack whose confirmation
// the application never reads. No network fault, connection failure, or server
// misbehavior is simulated or claimed.
//
// The SIMULATION pins the conservative floor semantics under both supported
// retention policies: with an earlier delivery still pending, the contiguous
// acknowledgment floor cannot reach the recorded intent, so the outcome stays
// Unknown regardless of whether the acknowledged body remains in the stream.
// Only when the gap closes and the floor covers both recorded sequences does
// the inspector report Settled and reconciliation mark the row.
func TestSimulatedLostAckConfirmationStaysUnknownUntilFloorCoversIntent(
	t *testing.T,
) {
	for _, tc := range []struct {
		name      string
		retention jetstream.RetentionPolicy
		wantMsgs  uint64
	}{
		{"work-queue", jetstream.WorkQueuePolicy, 1},
		{"limits", jetstream.LimitsPolicy, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runSimulatedLostAckConfirmation(t, tc.retention, tc.wantMsgs)
		})
	}
}

func runSimulatedLostAckConfirmation(
	t *testing.T,
	retention jetstream.RetentionPolicy,
	wantMsgs uint64,
) {
	s := newGapScopeWithRetention(t, retention)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	streamResource, err := s.adm.js.Stream(ctx, s.harness.stream)
	if err != nil {
		t.Fatalf("stream lookup: %v", err)
	}
	consumer, err := streamResource.Consumer(ctx, s.harness.group)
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
		t.Fatalf("delivery order = %d then %d, want ascending sequences",
			firstMeta.Sequence.Stream, secondMeta.Sequence.Stream)
	}
	firstIdentity := s.harness.identity(firstMeta.Sequence.Stream)
	secondIdentity := s.harness.identity(secondMeta.Sequence.Stream)

	secondState, err := s.harness.backend.InvocationState(
		ctx, brokernats.TransportMessage{Identity: secondIdentity}, s.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	row := authorizeWithRow(t, s, secondIdentity, secondState,
		"jobs/gap.run", 1)

	// Production ordering: the acknowledgment intent is persisted on the record
	// BEFORE the ACK request is sent, so a lost confirmation can later be
	// resolved against the floor. The seeded intent carries this delivery's
	// exact recorded attempt.
	injectAckIntent(t, ctx, s.kv, secondIdentity, secondMeta.Sequence.Consumer)

	// --- SIMULATION START: application-level response-loss simulation. The ACK
	// request is sent fire-and-forget and its confirmation is never read, as a
	// lost DoubleAck reply would leave it. This is not a network fault, connection
	// failure, or server misbehavior. ---
	if err := second.Ack(); err != nil {
		t.Fatalf("fire-and-forget acknowledgment: %v", err)
	}
	// --- SIMULATION END ---

	testutil.WaitFor(t, operationTimeout,
		"the stream state to reflect its retention policy", func() bool {
			return s.harness.streamInfo().State.Msgs == wantMsgs
		})

	floor := s.harness.consumerInfo().AckFloor
	if floor.Stream >= firstIdentity.Sequence {
		t.Fatalf("acknowledgment floor %+v crossed the pending earlier delivery",
			floor)
	}

	// The missing body proves nothing: without contiguous floor evidence the
	// outcome is Unknown and the row stays unsettled.
	disposition, err := inspectIdentity(t, ctx, s, secondIdentity)
	if err != nil || disposition != delivery.Unknown {
		t.Fatalf("Inspect with a gap below the delivery = (%v, %v), want Unknown",
			disposition, err)
	}
	requireRowUnsettled(t, s, row)

	// The untouched earlier delivery has no record and is Unknown too.
	disposition, err = inspectIdentity(t, ctx, s, firstIdentity)
	if err != nil || disposition != delivery.Unknown {
		t.Fatalf("Inspect of the untouched earlier delivery = (%v, %v), want "+
			"Unknown", disposition, err)
	}

	if err := first.DoubleAck(ctx); err != nil {
		t.Fatalf("acknowledge earlier delivery: %v", err)
	}
	testutil.WaitFor(t, operationTimeout,
		"acknowledgment floor to cover both recorded sequences", func() bool {
			floor := s.harness.consumerInfo().AckFloor
			return floor.Stream >= secondIdentity.Sequence &&
				floor.Consumer >= secondMeta.Sequence.Consumer
		})

	disposition, err = inspectIdentity(t, ctx, s, secondIdentity)
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect after the contiguous floor covered the intent = "+
			"(%v, %v), want Settled", disposition, err)
	}
	evidence := ackEvidenceOf(t, s)
	if evidence == nil ||
		evidence.Proof != brokernats.SettlementProofAckFloor ||
		evidence.StreamSequence != secondIdentity.Sequence {
		t.Fatalf("acknowledgment evidence = %+v, want floor proof for the "+
			"recorded attempt", evidence)
	}

	// Reconciliation (Inspect == Settled) licenses the row's settlement mark.
	deliveryID := dlq.NewDeliveryID(
		secondIdentity.Stream, secondIdentity.Consumer,
		secondIdentity.String())
	if err := s.store.MarkDLQDeliverySettled(
		ctx, deliveryID, time.Now()); err != nil {
		t.Fatalf("reconciliation mark: %v", err)
	}
	requireRowSettled(t, s, row)
}

// TestSettleDeliveryRepeatedAndConcurrentAttemptsConverge pins idempotency
// under repetition and same-generation concurrency against real state and real
// rows: every attempt converges on the one durable outcome, the recorded
// evidence never changes once written, and the settled row's timestamp never
// moves.
func TestSettleDeliveryRepeatedAndConcurrentAttemptsConverge(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	message := acquireOne(t, ctx, s)
	state := stateFor(t, ctx, s, message)
	row := authorizeWithRow(t, s, s.identity, state, "billing/refund.run", 1)

	first, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
	if err != nil || !first.Acknowledged ||
		first.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("first SettleDelivery = (%+v, %v), want evidenced settlement",
			first, err)
	}
	requireRowSettled(t, s, row)
	settledAt := getRow(t, s, row.ID).SettledAt
	recorded := ackEvidenceOf(t, s)
	if recorded == nil {
		t.Fatal("no evidence recorded")
	}

	again, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
	if err != nil || !again.Acknowledged ||
		again.Evidence != brokernats.SettlementEvidenceRecord ||
		again.Proof != recorded.Proof {
		t.Fatalf("repeated SettleDelivery = (%+v, %v), want the recorded "+
			"evidence", again, err)
	}

	const attempts = 5
	type outcome struct {
		result brokernats.Settlement
		err    error
	}
	results := make([]outcome, attempts)
	runs := make([]func(), attempts)
	for i := range runs {
		runs[i] = func() {
			results[i].result, results[i].err = s.harness.backend.SettleDelivery(
				ctx, message, s.store)
		}
	}
	raceAll(runs)

	transientUnknown := 0
	for i, got := range results {
		if got.err != nil {
			// The only tolerated racing outcome is an unproven acknowledgment
			// attempt; anything else is a real failure.
			if !errors.Is(got.err, brokernats.ErrSettlementUnknown) {
				t.Fatalf("racing settlement %d = (%+v, %v)", i, got.result, got.err)
			}
			transientUnknown++
			continue
		}
		if !got.result.Acknowledged ||
			got.result.Evidence == brokernats.SettlementEvidenceNone {
			t.Fatalf("racing settlement %d = %+v, want a durable outcome",
				i, got.result)
		}
	}

	// However the race resolved, a follow-up attempt must observe the single
	// durable outcome.
	final, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
	if err != nil || !final.Acknowledged ||
		final.Evidence != brokernats.SettlementEvidenceRecord ||
		!final.DLQSettled {
		t.Fatalf("converging SettleDelivery = (%+v, %v) after %d unknown racing "+
			"attempts, want the recorded durable outcome", final, err,
			transientUnknown)
	}
	if got := ackEvidenceOf(t, s); got == nil || *got != *recorded {
		t.Fatalf("recorded evidence changed across settlements: %+v != %+v",
			got, recorded)
	}
	if got := getRow(t, s, row.ID).SettledAt; got != settledAt {
		t.Fatalf("settled timestamp moved from %q to %q", settledAt, got)
	}
	testutil.WaitFor(t, operationTimeout,
		"settled delivery to leave the consumer pending set", func() bool {
			return s.harness.consumerInfo().NumAckPending == 0
		})
}

// TestSettleDeliveryEvidenceSurvivesClientRestart closes the backend's
// connection and reopens it over the same configuration: the restarted client
// must report the durable evidence through the inspector, and a settle attempt
// with the STALE same-generation handle must resolve from recorded evidence
// without acknowledging again — the settled row's timestamp never moves.
func TestSettleDeliveryEvidenceSurvivesClientRestart(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	message := acquireOne(t, ctx, s)
	state := stateFor(t, ctx, s, message)
	row := authorizeWithRow(t, s, s.identity, state, "billing/restart.run", 1)

	result, err := s.harness.backend.SettleDelivery(ctx, message, s.store)
	if err != nil || !result.Acknowledged || !result.DLQSettled {
		t.Fatalf("SettleDelivery = (%+v, %v), want confirmed settlement",
			result, err)
	}
	requireRowSettled(t, s, row)
	settledAt := getRow(t, s, row.ID).SettledAt
	recorded := ackEvidenceOf(t, s)
	if recorded == nil {
		t.Fatal("no evidence recorded before the restart")
	}

	if err := s.harness.backend.Close(); err != nil {
		t.Fatalf("close backend: %v", err)
	}
	restarted, err := brokernats.Open(s.harness.config, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("reopen backend: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close() })

	disposition, err := restarted.NewDeliveryInspector().Inspect(
		ctx, s.identity.Stream, s.identity.Consumer, s.identity.String())
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect after restart = (%v, %v), want Settled from durable "+
			"evidence", disposition, err)
	}

	// The stale, same-generation handle resolves from recorded evidence: no
	// acknowledgment is sent, and only the idempotent mark runs.
	stale, err := restarted.SettleDelivery(ctx, message, s.store)
	if err != nil || !stale.Acknowledged ||
		stale.Evidence != brokernats.SettlementEvidenceRecord ||
		stale.Proof != recorded.Proof || !stale.DLQSettled {
		t.Fatalf("SettleDelivery with a stale handle after restart = (%+v, %v), "+
			"want resolution from recorded evidence", stale, err)
	}
	if got := getRow(t, s, row.ID).SettledAt; got != settledAt {
		t.Fatalf("settled timestamp moved from %q to %q", settledAt, got)
	}
	if got := ackEvidenceOf(t, s); got == nil || *got != *recorded {
		t.Fatalf("recorded evidence changed across the restart: %+v != %+v",
			got, recorded)
	}
}

// TestDeliveryInspectorFailsClosedOnUnknownAndUnreadableState pins the
// inspector's conservative answers against real resources: a delivery with no
// record is Unknown without error, every foreign or malformed identity is an
// error, and an unreadable state bucket is an error — never a settled answer.
func TestDeliveryInspectorFailsClosedOnUnknownAndUnreadableState(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	inspector := s.harness.backend.NewDeliveryInspector()

	canonical := s.identity.String()

	t.Run("missing record", func(t *testing.T) {
		disposition, err := inspector.Inspect(
			ctx, s.identity.Stream, s.identity.Consumer, canonical)
		if err != nil || disposition != delivery.Unknown {
			t.Fatalf("Inspect without a record = (%v, %v), want Unknown",
				disposition, err)
		}
	})

	t.Run("foreign or malformed identities", func(t *testing.T) {
		cases := []struct {
			name, source, group, messageID string
		}{
			{"empty source", "", s.identity.Consumer, canonical},
			{"empty group", s.identity.Stream, "", canonical},
			{"empty message id", s.identity.Stream, s.identity.Consumer, ""},
			{"foreign stream", "other_stream", s.identity.Consumer, canonical},
			{"foreign group", s.identity.Stream, "other_group", canonical},
			{"not a scoped identity", s.identity.Stream, s.identity.Consumer,
				"bogus"},
			{"zero sequence", s.identity.Stream, s.identity.Consumer,
				fmt.Sprintf("%q:%q:0", s.identity.Stream, s.identity.Consumer)},
			{"non-canonical sequence", s.identity.Stream, s.identity.Consumer,
				fmt.Sprintf("%q:%q:07", s.identity.Stream, s.identity.Consumer)},
			{"embedded foreign stream", s.identity.Stream, s.identity.Consumer,
				fmt.Sprintf("%q:%q:%d", "other_stream", s.identity.Consumer,
					s.identity.Sequence)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				disposition, err := inspector.Inspect(
					ctx, tc.source, tc.group, tc.messageID)
				if err == nil || disposition == delivery.Settled {
					t.Fatalf("Inspect(%q, %q, %q) = (%v, %v), want an error, "+
						"never settled", tc.source, tc.group, tc.messageID,
						disposition, err)
				}
			})
		}
	})

	t.Run("unreadable state", func(t *testing.T) {
		if err := s.adm.js.DeleteKeyValue(ctx, s.bucket); err != nil {
			t.Fatalf("delete state bucket: %v", err)
		}
		disposition, err := inspector.Inspect(
			ctx, s.identity.Stream, s.identity.Consumer, canonical)
		if err == nil || disposition == delivery.Settled {
			t.Fatalf("Inspect with an unreadable bucket = (%v, %v), want an "+
				"error, never settled", disposition, err)
		}
	})
}
