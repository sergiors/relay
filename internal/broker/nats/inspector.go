package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/delivery"
)

// invocationStore resolves the bound invocation-state adapter the delivery
// inspector reads. It is a narrow consumer-owned interface so inspection stays
// unit-testable without a NATS client.
type invocationStore interface {
	stateStore(ctx context.Context) (stateStore, error)
}

// ackFloorSource reports a durable consumer's contiguous acknowledgment floor
// for one delivery. The floor is a sequence pair: the last stream sequence
// Relay's consumer has acknowledged contiguously and the corresponding consumer
// sequence. The source must refuse a delivery whose resource generation is no
// longer the observed one.
type ackFloorSource interface {
	ackFloor(ctx context.Context, identity MessageIdentity) (jetstream.SequencePair, error)
}

var (
	_ invocationStore = (*Backend)(nil)
	_ ackFloorSource  = (*Backend)(nil)
)

// DeliveryInspector answers where one logical NATS source delivery stands by
// consulting the delivery's durable acknowledgment evidence. It never infers
// settlement from a missing message, an aggregate pending count, or an
// acknowledgment floor that has not reached the delivery.
//
// It is the NATS implementation of broker.Inspector, so DLQ settlement
// reconciliation stays broker-neutral. Inspection never acknowledges workload.
type DeliveryInspector struct {
	config Config
	log    *slog.Logger
	stores invocationStore
	floors ackFloorSource
	now    func() time.Time
}

func newDeliveryInspector(
	config Config,
	logger *slog.Logger,
	stores invocationStore,
	floors ackFloorSource,
) *DeliveryInspector {
	return &DeliveryInspector{
		config: config,
		log:    logger,
		stores: stores,
		floors: floors,
		now:    time.Now,
	}
}

// Inspect reports the disposition of messageID for the configured stream and
// consumer. Settled requires durable acknowledgment evidence, or a recorded
// acknowledgment intent whose earliest attempt is covered by the consumer's
// contiguous acknowledgment floor. Everything else is Unknown: the
// record may not exist yet, no acknowledgment may have been attempted, or an
// earlier unacknowledged delivery may block the floor. Pending is never
// reported: the acknowledgment floor is a settlement high-water mark, not a
// per-delivery pending check.
//
// Read failures, a foreign or malformed delivery identity, an unreadable
// acknowledgment floor, and corrupt or mismatched evidence are errors so the
// caller preserves every row that depends on the answer. A missing state record
// is not an error, but it is also never settlement.
//
// When the floor proves a recorded intent, Inspect also persists floor-derived
// acknowledgment evidence for later inspections. That write is best effort: a
// failure is logged and the delivery is still reported Settled, because the
// floor already proves the acknowledgment.
func (i *DeliveryInspector) Inspect(
	ctx context.Context,
	source, group, messageID string,
) (delivery.Disposition, error) {
	identity, err := i.deliveryIdentity(source, group, messageID)
	if err != nil {
		return delivery.Unknown, err
	}
	store, err := i.stores.stateStore(ctx)
	if err != nil {
		return delivery.Unknown, fmt.Errorf(
			"delivery inspector: bind invocation state for %s: %w", identity, err)
	}
	state := newInvocationStateForIdentity(ctx, store, identity, i.log)
	record, _, exists, err := state.readRecord(ctx)
	if err != nil {
		return delivery.Unknown, fmt.Errorf(
			"delivery inspector: read delivery %s: %w", identity, err)
	}
	if !exists {
		return delivery.Unknown, nil
	}
	if record.AckEvidence != nil {
		if !record.AckEvidence.matchesDelivery(identity) {
			return delivery.Unknown, fmt.Errorf(
				"delivery inspector: acknowledgment evidence does not belong to delivery %s",
				identity)
		}
		return delivery.Settled, nil
	}
	if record.AckIntent == nil || !record.SettlementAuthorized {
		return delivery.Unknown, nil
	}
	if !record.AckIntent.matchesDelivery(identity) {
		return delivery.Unknown, fmt.Errorf(
			"delivery inspector: acknowledgment intent does not belong to delivery %s",
			identity)
	}
	intent := *record.AckIntent
	floor, err := i.floors.ackFloor(ctx, identity)
	if err != nil {
		return delivery.Unknown, fmt.Errorf(
			"delivery inspector: acknowledgment floor of %s: %w", identity, err)
	}
	if !ackFloorProves(floor, intent) {
		return delivery.Unknown, nil
	}
	if err := recordAckEvidence(
		ctx, state, identity, intent, SettlementProofAckFloor, i.now().UnixMilli(),
	); err != nil {
		i.log.Warn(
			"NATS delivery inspection: acknowledgment-floor evidence was not persisted; settlement is still confirmed",
			"delivery", identity.String(), "error", err,
		)
	}
	return delivery.Settled, nil
}

// deliveryIdentity validates that a stored dead-letter reference belongs to
// this backend's configured source and decodes its transport identity.
func (i *DeliveryInspector) deliveryIdentity(
	source, group, messageID string,
) (MessageIdentity, error) {
	if source == "" || group == "" || messageID == "" {
		return MessageIdentity{}, errors.New(
			"delivery inspector: incomplete source delivery identity")
	}
	if source != i.config.Stream || group != i.config.Consumer {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: delivery %s/%s does not belong to stream %q consumer %q",
			source, group, i.config.Stream, i.config.Consumer,
		)
	}
	return parseMessageIdentity(source, group, messageID)
}

// parseMessageIdentity decodes the opaque message ID stored in dead-letter
// provenance back into the scoped transport identity that produced it. It
// validates the round trip, so a malformed, non-canonical, generation-less,
// legacy, or foreign ID fails closed instead of aliasing another delivery.
func parseMessageIdentity(
	source, group, messageID string,
) (MessageIdentity, error) {
	stream, rest, err := scanQuotedComponent(messageID)
	if err != nil {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q: %w", messageID, err)
	}
	rest, ok := strings.CutPrefix(rest, ":")
	if !ok {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q is not a scoped transport identity",
			messageID)
	}
	consumer, rest, err := scanQuotedComponent(rest)
	if err != nil {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q: %w", messageID, err)
	}
	rest, ok = strings.CutPrefix(rest, ":")
	if !ok {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q is not a scoped transport identity",
			messageID)
	}
	parts := strings.Split(rest, ":")
	if len(parts) != 3 {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q has no resource generation", messageID)
	}
	streamCreated, err := parseIdentityNanos(parts[0])
	if err != nil {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q has an invalid stream generation: %w",
			messageID, err)
	}
	consumerCreated, err := parseIdentityNanos(parts[1])
	if err != nil {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q has an invalid consumer generation: %w",
			messageID, err)
	}
	sequence, err := strconv.ParseUint(parts[2], 10, 64)
	if err != nil || sequence == 0 {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q has an invalid stream sequence",
			messageID)
	}
	identity := MessageIdentity{
		Stream:   stream,
		Consumer: consumer,
		Sequence: sequence,
		Generation: ResourceGeneration{
			StreamCreatedNanos:   streamCreated,
			ConsumerCreatedNanos: consumerCreated,
		},
	}
	if identity.Stream != source || identity.Consumer != group {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q does not belong to source %q group %q",
			messageID, source, group)
	}
	if identity.String() != messageID {
		return MessageIdentity{}, fmt.Errorf(
			"delivery inspector: message ID %q is not canonical", messageID)
	}
	return identity, nil
}

// parseIdentityNanos decodes one positive resource generation component written
// by MessageIdentity.String.
func parseIdentityNanos(value string) (int64, error) {
	nanos, err := strconv.ParseInt(value, 10, 64)
	if err != nil || nanos <= 0 {
		return 0, errors.New("not a positive generation component")
	}
	return nanos, nil
}

// scanQuotedComponent reads one Go-quoted string prefix, matching the encoding
// MessageIdentity.String uses, and returns the decoded value and the remainder.
func scanQuotedComponent(text string) (string, string, error) {
	if len(text) < 2 || text[0] != '"' {
		return "", "", errors.New("quoted component is missing")
	}
	escaped := false
	for index := 1; index < len(text); index++ {
		switch {
		case escaped:
			escaped = false
		case text[index] == '\\':
			escaped = true
		case text[index] == '"':
			value, err := strconv.Unquote(text[:index+1])
			if err != nil {
				return "", "", fmt.Errorf("quoted component is invalid: %w", err)
			}
			return value, text[index+1:], nil
		}
	}
	return "", "", errors.New("quoted component is unterminated")
}
