package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/dlq"
)

// SettlementProof records how broker settlement was established. It is stored
// with the durable evidence and never inferred from the absence of a message or
// an aggregate pending count.
type SettlementProof string

const (
	// SettlementProofDoubleAck means JetStream confirmed the acknowledgment in
	// response to this delivery's ACK request.
	SettlementProofDoubleAck SettlementProof = "double_ack"
	// SettlementProofAckFloor means the durable consumer's contiguous
	// acknowledgment floor reached the recorded delivery attempt.
	SettlementProofAckFloor SettlementProof = "ack_floor"
)

func (p SettlementProof) validForEvidence() bool {
	return p == SettlementProofDoubleAck || p == SettlementProofAckFloor
}

// SettlementEvidence reports how durable broker settlement is evidenced. Dead
// letter rows are marked settled only when this is not SettlementEvidenceNone.
type SettlementEvidence uint8

const (
	// SettlementEvidenceNone means no durable evidence exists yet: the
	// invocation-state record holds no confirmed evidence and the consumer's
	// acknowledgment floor does not cover the recorded attempt. The source may
	// still have been acknowledged, so dead-letter rows must stay unsettled.
	SettlementEvidenceNone SettlementEvidence = iota
	// SettlementEvidenceRecord means the invocation-state record durably holds
	// confirmed settlement evidence for this delivery.
	SettlementEvidenceRecord
	// SettlementEvidenceAckFloor means the durable consumer's contiguous
	// acknowledgment floor covers the exact recorded delivery attempt.
	SettlementEvidenceAckFloor
)

// String renders the evidence stage as a fixed, low-cardinality label.
func (e SettlementEvidence) String() string {
	switch e {
	case SettlementEvidenceRecord:
		return "record"
	case SettlementEvidenceAckFloor:
		return "ack_floor"
	default:
		return "none"
	}
}

var (
	// ErrSettlementNotAuthorized reports that a delivery has no durable
	// settlement authorization, so it must not be acknowledged.
	ErrSettlementNotAuthorized = errors.New("nats: settlement is not authorized")
	// ErrSettlementUnknown reports that an acknowledgment attempt could not be
	// proven either by a confirmed ACK or by the consumer's acknowledgment
	// floor. The source may or may not have been acknowledged; the caller must
	// preserve everything that depends on it.
	ErrSettlementUnknown = errors.New("nats: settlement outcome is unknown")
	// ErrSettlementEvidenceUnrecorded reports that JetStream confirmed the
	// acknowledgment but no durable evidence could be established: the evidence
	// record was not written or read back, and the consumer's acknowledgment
	// floor does not cover the recorded attempt. Dead-letter rows are preserved
	// until recorded evidence or a covering floor proves settlement.
	ErrSettlementEvidenceUnrecorded = errors.New(
		"nats: acknowledged settlement has no durable evidence")
)

// resourceGenerationSource reports whether the configured consumer still belongs
// to the resource generation of one delivery. Settlement asks it immediately
// before sending the acknowledgment, so a replacement observed at that boundary
// stops the ACK instead of letting it apply to the replacement's delivery at the
// same sequence.
type resourceGenerationSource interface {
	verifyConsumerGeneration(ctx context.Context, identity MessageIdentity) error
}

// Settlement reports the independent stages of one settlement attempt: the
// broker acknowledgment, its durable evidence, and the PostgreSQL dead-letter
// reconciliation.
//
// An error reports that durable settlement did not complete, but the fields still
// describe the stages that did. ErrSettlementUnknown means no acknowledgment
// could be proven. ErrSettlementEvidenceUnrecorded means the acknowledgment was
// confirmed but durable evidence was not, so dead-letter rows were preserved.
type Settlement struct {
	// Acknowledged reports that JetStream confirmed the delivery's
	// acknowledgment, either directly or through the consumer's floor.
	Acknowledged bool
	// Proof identifies how the acknowledgment was confirmed.
	Proof SettlementProof
	// Evidence reports how durable settlement is evidenced.
	Evidence SettlementEvidence
	// DLQSettled reports that every stored dead-letter row for the delivery is
	// now marked settled. A false value with no error means evidence was
	// established but the PostgreSQL mark failed and reconciliation retries it.
	DLQSettled bool
}

// SettleDelivery acknowledges one delivery from Acquire whose settlement is
// durably authorized, records durable evidence, and marks its dead-letter rows
// settled.
//
// The delivery is acknowledged with DoubleAck so the server confirms the ACK.
// Before that request is sent, an acknowledgment intent is persisted on the
// delivery's single state record and the bound consumer's resource generation is
// confirmed, so a replacement Relay can observe stops the ACK instead of letting
// it reach the replacement's delivery at the same sequence. It binds the exact
// stream, consumer, resource generation, and stream sequence reported by the
// acquired handle, and records the earliest
// consumer sequence observed for the delivery; an older handle lowers that
// sequence before its ACK. A later handle never raises it, and its evidence is
// accepted because its attempt is at or above the earliest recorded one. This
// lets a lost acknowledgment reply be resolved later: when the consumer's
// contiguous acknowledgment floor reaches the recorded earliest attempt,
// settlement is proven without either resending the ACK or inferring it from a
// missing message.
//
// The acknowledgment floor is a high-water mark, not a per-message receipt. A
// delivery whose acknowledgment reply was lost stays Unknown while any earlier
// delivery is still unacknowledged, because the floor cannot advance over a
// gap. It is also Unknown when the source message is absent but the floor does
// not reach it, when the stream or consumer no longer exists, or when the floor
// cannot be read. A gap below the delivery is never interpreted as settlement.
// When the bound consumer no longer reports the delivery's resource generation,
// no acknowledgment request is sent at all and ErrResourceReplaced is returned:
// the delivery stays pending for the replacement to redeliver, and dead-letter
// rows are preserved.
//
// Repeated calls are idempotent: recorded evidence short-circuits a second ACK,
// a concurrent attempt's evidence is honored, and the dead-letter settlement
// mark is retried. A failed mark does not fail settlement itself; the worker's
// reconciliation retries it through the delivery inspector.
//
// Dead-letter rows are marked settled only after confirmed evidence is durably
// recorded and read back, or after the acknowledgment floor itself covers the
// recorded attempt. A successful DoubleAck whose evidence write fails and whose
// floor is still blocked by a gap leaves them unsettled and returns
// ErrSettlementEvidenceUnrecorded; the source may already be acknowledged, so
// reconciliation decides later.
//
// store is required: every delivery is acknowledged through the same operation
// that marks its dead-letter rows, so a missing store cannot silently strand
// rows that settlement authorization already persisted.
//
// An error reports that durable settlement did not complete, but the returned
// Settlement still describes the stages that did (see ErrSettlementUnknown,
// ErrSettlementNotAuthorized, and ErrSettlementEvidenceUnrecorded). When the
// acknowledgment itself is unproven, the source may still have been
// acknowledged, so dead-letter rows must be preserved.
func (b *Backend) SettleDelivery(
	ctx context.Context,
	message TransportMessage,
	store dlq.Store,
) (Settlement, error) {
	identity := message.Identity
	if err := b.validateDeliveryIdentity(identity); err != nil {
		return Settlement{}, err
	}
	if store == nil {
		return Settlement{}, fmt.Errorf(
			"nats: settlement of %s requires a dead-letter store", identity)
	}
	if message.ack == nil {
		return Settlement{}, fmt.Errorf(
			"nats: settlement of %s requires the acquired message handle", identity)
	}
	stateStore, err := b.stateStore(ctx)
	if err != nil {
		return Settlement{}, fmt.Errorf("nats: settle delivery %s: %w", identity, err)
	}
	settler := settlement{
		identity:   identity,
		handle:     message.ack,
		state:      newInvocationStateForIdentity(ctx, stateStore, identity, b.log),
		floor:      b,
		generation: b,
		store:      store,
		log:        b.log,
	}
	return settler.settle(ctx)
}

// settlement performs one delivery's acknowledgment against its durable record.
type settlement struct {
	identity   MessageIdentity
	handle     ackHandle
	state      *invocationState
	floor      ackFloorSource
	generation resourceGenerationSource
	store      dlq.Store
	log        *slog.Logger
}

func (s *settlement) settle(ctx context.Context) (Settlement, error) {
	intent, err := s.scopeIntent()
	if err != nil {
		return Settlement{}, err
	}
	recordedProof, evidenced, dlqPersistence, err := s.ensureIntent(ctx, intent)
	if err != nil {
		return Settlement{}, fmt.Errorf("nats: settle delivery %s: %w", s.identity, err)
	}
	result := Settlement{Acknowledged: evidenced, Proof: recordedProof}
	if evidenced {
		result.Evidence = SettlementEvidenceRecord
		return s.markSettled(ctx, result, dlqPersistence)
	}
	if s.generation == nil {
		return Settlement{}, errors.New(
			"nats: settlement requires a resource generation source")
	}

	// The intent is durable now; confirm the resource was not replaced before
	// the acknowledgment is sent, then decide from the record and the consumer
	// floor what is durably proven.
	if err := s.generation.verifyConsumerGeneration(ctx, s.identity); err != nil {
		return Settlement{}, fmt.Errorf(
			"nats: settle delivery %s: %w", s.identity, err)
	}
	ackErr := s.handle.DoubleAck(ctx)
	var evidenceErr error
	if ackErr == nil {
		result.Acknowledged = true
		result.Proof = SettlementProofDoubleAck
		evidenceErr = s.recordEvidence(ctx, intent, SettlementProofDoubleAck)
	}

	record, _, exists, readErr := s.state.readRecord(ctx)
	if readErr == nil && exists {
		dlqPersistence = record.DLQPersistence
	}
	if readErr == nil && exists && record.AckEvidence != nil {
		if !record.AckEvidence.matchesDelivery(s.identity) {
			return Settlement{}, fmt.Errorf(
				"nats: settle delivery %s: acknowledgment evidence does not belong to it",
				s.identity)
		}
		result.Evidence = SettlementEvidenceRecord
		if !result.Acknowledged {
			result.Acknowledged = true
			result.Proof = record.AckEvidence.Proof
		}
	}

	var floorErr error
	if result.Evidence == SettlementEvidenceNone && readErr == nil && exists &&
		record.AckIntent != nil {
		if !record.AckIntent.matchesDelivery(s.identity) {
			return Settlement{}, fmt.Errorf(
				"nats: settle delivery %s: acknowledgment intent does not belong to it",
				s.identity)
		}
		var proven bool
		proven, floorErr = s.floorCovers(ctx, *record.AckIntent)
		if proven {
			result.Evidence = SettlementEvidenceAckFloor
			if !result.Acknowledged {
				result.Acknowledged = true
				result.Proof = SettlementProofAckFloor
			}
			// The floor is durable server evidence; persisting the record too
			// is best effort and cannot undo the proof.
			evidenceErr = s.recordEvidence(
				ctx, *record.AckIntent, SettlementProofAckFloor)
		}
	}

	if !result.Acknowledged {
		return Settlement{}, fmt.Errorf(
			"nats: settlement of %s is unproven: %w",
			s.identity,
			errors.Join(ErrSettlementUnknown, ackErr, floorErr, readErr),
		)
	}
	if result.Evidence == SettlementEvidenceNone {
		return result, fmt.Errorf(
			"nats: settlement of %s was acknowledged but durable evidence is missing: %w",
			s.identity,
			errors.Join(ErrSettlementEvidenceUnrecorded, evidenceErr, floorErr, readErr),
		)
	}
	return s.markSettled(ctx, result, dlqPersistence)
}

// scopeIntent binds the acknowledgment attempt to the handle's exact transport
// identity and rejects a handle that does not belong to this delivery.
func (s *settlement) scopeIntent() (stateAckIntent, error) {
	meta, err := s.handle.Metadata()
	if err != nil {
		return stateAckIntent{}, fmt.Errorf(
			"nats: settlement handle metadata for %s: %w",
			s.identity, redactedError(err),
		)
	}
	if meta.Stream != s.identity.Stream ||
		meta.Consumer != s.identity.Consumer ||
		meta.Sequence.Stream != s.identity.Sequence {
		return stateAckIntent{}, fmt.Errorf(
			"nats: settlement handle %q:%q:%d does not match delivery %s",
			meta.Stream, meta.Consumer, meta.Sequence.Stream, s.identity,
		)
	}
	intent := stateAckIntent{
		Stream:               meta.Stream,
		Consumer:             meta.Consumer,
		StreamCreatedNanos:   s.identity.Generation.StreamCreatedNanos,
		ConsumerCreatedNanos: s.identity.Generation.ConsumerCreatedNanos,
		StreamSequence:       meta.Sequence.Stream,
		ConsumerSequence:     meta.Sequence.Consumer,
	}
	if err := intent.validateScope(); err != nil {
		return stateAckIntent{}, err
	}
	return intent, nil
}

// ensureIntent durably records this handle's attempt before its ACK request and
// reports recorded evidence from this or a concurrent attempt. The intent tracks
// the earliest observed attempt for the delivery and is lowered, never raised,
// so an older handle that is about to acknowledge is represented exactly before
// that request. Any confirmed attempt from the same stream, consumer, and stream
// sequence is therefore at or above the recorded earliest attempt and can
// establish evidence without regressing it.
//
// The authorization check is repeated inside the compare-and-set, so a record
// can never gain an intent without it.
func (s *settlement) ensureIntent(
	ctx context.Context, intent stateAckIntent,
) (proof SettlementProof, evidenced bool, dlqPersistence stateDLQPersistence, err error) {
	err = s.state.mutate(ctx, func(record *stateRecord) (bool, error) {
		proof, evidenced, dlqPersistence = "", false, record.DLQPersistence
		if record.AckEvidence != nil {
			if !record.AckEvidence.matchesDelivery(s.identity) {
				return false, fmt.Errorf(
					"nats: acknowledgment evidence does not belong to delivery %s",
					s.identity)
			}
			proof, evidenced = record.AckEvidence.Proof, true
			return false, nil
		}
		if !record.SettlementAuthorized {
			return false, ErrSettlementNotAuthorized
		}
		if record.AckIntent != nil {
			if !record.AckIntent.matchesDelivery(s.identity) {
				return false, fmt.Errorf(
					"nats: acknowledgment intent does not belong to delivery %s",
					s.identity)
			}
			if intent.ConsumerSequence >= record.AckIntent.ConsumerSequence {
				return false, nil
			}
			// This handle is older than the attempt recorded so far. Record its
			// exact attempt before its ACK so the floor proof does not depend on
			// a later attempt that may never have been acknowledged.
			record.AckIntent.ConsumerSequence = intent.ConsumerSequence
			return true, nil
		}
		record.AckIntent = &intent
		return true, nil
	})
	return proof, evidenced, dlqPersistence, err
}

// floorCovers reports whether the consumer's contiguous acknowledgment floor
// proves the earliest attempt recorded in intent. The floor is only read for the
// delivery's own resource generation, so a recreated resource cannot prove an
// older delivery.
func (s *settlement) floorCovers(
	ctx context.Context, intent stateAckIntent,
) (bool, error) {
	floor, err := s.floor.ackFloor(ctx, s.identity)
	if err != nil {
		return false, err
	}
	return ackFloorProves(floor, intent), nil
}

// recordEvidence attempts to persist confirmed settlement evidence. The caller
// must confirm durability from the record before marking dead-letter rows: a
// failed write is surfaced so a confirmed ACK with no covering floor stays
// conservatively unsettled.
func (s *settlement) recordEvidence(
	ctx context.Context, intent stateAckIntent, proof SettlementProof,
) error {
	err := recordAckEvidence(
		ctx, s.state, s.identity, intent, proof, s.state.now().UnixMilli(),
	)
	if err != nil {
		s.log.Warn(
			"NATS settlement: settlement evidence was not persisted",
			"delivery", s.identity.String(), "proof", proof, "error", err,
		)
	}
	return err
}

// markSettled marks the delivery's dead-letter rows settled. It is called only
// after durable evidence exists for the delivery. The mark is idempotent and
// never rolls settlement back. The PostgreSQL mark is skipped only when the
// delivery's durable record explicitly proves no rows were persisted; any
// record without that proof and any record with rows still marks.
func (s *settlement) markSettled(
	ctx context.Context, result Settlement, dlqPersistence stateDLQPersistence,
) (Settlement, error) {
	delivery, err := deadLetterIdentityFor(s.identity)
	if err != nil {
		return Settlement{}, fmt.Errorf("nats: settle delivery %s: %w", s.identity, err)
	}
	if dlqPersistence == stateDLQNone {
		result.DLQSettled = true
		return result, nil
	}
	if err := s.store.MarkDLQDeliverySettled(
		ctx, delivery.deliveryID, s.state.now(),
	); err != nil {
		s.log.Warn(
			"NATS settlement: dead-letter rows not marked settled; reconciliation will retry",
			"delivery_id", delivery.deliveryID, "error", err,
		)
		return result, nil
	}
	result.DLQSettled = true
	return result, nil
}

// recordAckEvidence stores confirmed settlement evidence on the delivery's
// single record. Evidence is bound to the recorded intent, can never be written
// before settlement authorization, and may never precede the earliest recorded
// attempt: evidence from an older redelivery than the stored intent is refused
// so the durable evidence never contradicts the intent.
func recordAckEvidence(
	ctx context.Context,
	state *invocationState,
	identity MessageIdentity,
	intent stateAckIntent,
	proof SettlementProof,
	ackedAtMillis int64,
) error {
	evidence := stateAckEvidence{
		Stream:               intent.Stream,
		Consumer:             intent.Consumer,
		StreamCreatedNanos:   intent.StreamCreatedNanos,
		ConsumerCreatedNanos: intent.ConsumerCreatedNanos,
		StreamSequence:       intent.StreamSequence,
		ConsumerSequence:     intent.ConsumerSequence,
		Proof:                proof,
		AckedAtMillis:        ackedAtMillis,
	}
	return state.mutate(ctx, func(record *stateRecord) (bool, error) {
		if record.AckEvidence != nil {
			if !record.AckEvidence.matchesDelivery(identity) {
				return false, fmt.Errorf(
					"nats: acknowledgment evidence does not belong to delivery %s",
					identity)
			}
			return false, nil
		}
		if !record.SettlementAuthorized {
			return false, ErrSettlementNotAuthorized
		}
		if record.AckIntent == nil {
			return false, errors.New("nats: acknowledgment evidence has no recorded intent")
		}
		if !record.AckIntent.matchesDelivery(identity) {
			return false, fmt.Errorf(
				"nats: acknowledgment intent does not belong to delivery %s",
				identity)
		}
		if evidence.ConsumerSequence < record.AckIntent.ConsumerSequence {
			return false, fmt.Errorf(
				"nats: acknowledgment evidence attempt %d precedes recorded intent attempt %d for delivery %s",
				evidence.ConsumerSequence, record.AckIntent.ConsumerSequence, identity)
		}
		record.AckEvidence = &evidence
		return true, nil
	})
}

// ackFloorProves reports whether the consumer's contiguous acknowledgment floor
// proves the delivery for the earliest attempt recorded in intent was
// acknowledged.
//
// Both components are required. The stream sequence places the delivery at or
// below the acknowledged region, and the consumer sequence ties that region to
// the earliest attempt Relay actually observed for the delivery. Because the
// floor only advances over
// contiguous acknowledgments, an outstanding earlier delivery keeps it below
// this message and this function reports false: the outcome then remains
// Unknown instead of being inferred from an aggregate count, a missing message,
// or a partial floor.
//
// The proof assumes the stream never removes a message Relay has not
// acknowledged. WorkQueue retention removes a message only when it is
// acknowledged; Limits retention with DiscardNew and no age expiration rejects
// new publications at capacity instead of evicting stored messages. Streaming
// limits that expire or evict unresolved work are rejected at bind time, because
// they could let the floor advance past a delivery without its ACK. The proof
// also assumes Relay's durable consumer is not reset or recreated behind the
// state record. Relay never administers either resource, so manual stream purge,
// limit changes, or consumer intervention invalidates the high-water mark.
func ackFloorProves(floor jetstream.SequencePair, intent stateAckIntent) bool {
	return floor.Stream >= intent.StreamSequence &&
		floor.Consumer >= intent.ConsumerSequence
}
