package processing

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"relay/internal/delivery"
	"relay/internal/envelope"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/schedule"
)

// Handler is the broker-neutral event handoff. msgID is the opaque source
// delivery identity; event is the decoded handler payload.
type Handler = func(ctx context.Context, msgID string, event map[string]any) error

// ScheduleHandler is the broker-neutral schedule handoff. It executes one
// validated occurrence directly, bypassing event matching.
type ScheduleHandler = func(
	ctx context.Context, msgID string, occ schedule.Occurrence, payload []byte) error

// Settlement is a broker adapter's confirmed outcome for one source
// acknowledgement. Settled false means the delivery remains recoverable and
// must be preserved. Disposition is the adapter's diagnostic classification;
// Settled, never Disposition, is the control signal.
//
// UncoveredExhaustions is set only when the adapter's atomic settlement
// boundary refused without writing or acknowledging because canonical
// exhausted obligations were not covered by the caller's attributed set. The
// list is bounded; the shared processing path persists those dead letters and
// performs one revalidated settlement attempt. Unresolved, noncanonical, or
// malformed state never populates this field and leaves the delivery pending.
type Settlement struct {
	Settled              bool
	Disposition          delivery.Disposition
	UncoveredExhaustions []invocation.ExhaustedInvocation
}

// deadLetterOutcome reports the terminal outcome of one dead-letter settlement
// attempt. Only a confirmed settlement with no remaining uncovered obligations
// may claim dlq; otherwise the delivery remains pending with the meaningful
// reason error preserved for the span.
func (p *Processor) deadLetterOutcome(
	msgID string,
	deliveryNum int64,
	reason error,
	settlement Settlement,
) (outcome string, spanErr error) {
	if !settlement.Settled || len(settlement.UncoveredExhaustions) > 0 {
		p.log.Warn("Message: dead-letter settlement not confirmed; leaving pending",
			"message_id", msgID,
			"delivery_attempt", deliveryNum,
			"disposition", settlement.Disposition,
			"uncovered_exhaustions", len(settlement.UncoveredExhaustions),
		)
		return "pending", reason
	}
	return "dlq", reason
}

// Coordinator is the broker-specific half of one delivery's processing. Every
// method is an operation the processor cannot perform without the adapter's
// transport and durable state; the processor owns only their order and the
// disposition decisions around them.
type Coordinator interface {
	// PrepareState makes the delivery's durable invocation state recoverable and
	// returns a context carrying that state plus the delivery attempt for the
	// handler. An error means the state cannot be relied on: the processor
	// leaves the delivery pending and does not dispatch it.
	PrepareState(ctx context.Context, msgID string, deliveryNum int64) (context.Context, error)

	// Dispatch invokes the event handler under the adapter's dispatch telemetry.
	// It returns the handler's error unchanged.
	Dispatch(ctx context.Context, handler Handler, msgID string, event map[string]any) error

	// DispatchSchedule invokes the schedule handler under the adapter's dispatch
	// telemetry. It returns the handler's error unchanged.
	DispatchSchedule(ctx context.Context, handler ScheduleHandler, msgID string, occ schedule.Occurrence, payload []byte) error

	// Acknowledge atomically settles the source delivery and switches its
	// invocation state to terminal retention. An error means the ACK was not
	// confirmed; a non-settled result means the delivery is still recoverable.
	Acknowledge(ctx context.Context, msgID string) (Settlement, error)

	// DeadLetter persists every required dead-letter row BEFORE acknowledging the
	// source delivery, then acknowledges it. A persistence or ACK failure leaves
	// the source pending. The returned Settlement reports the settlement outcome,
	// including bounded uncovered exhausted obligations returned by an atomic
	// no-write/no-ACK refusal that requires one shared recovery pass.
	DeadLetter(ctx context.Context, msg delivery.Message, reason error, deliveries int64, replayPayload []byte) Settlement

	// DeadLetterSchedule is DeadLetter for a schedule occurrence, preserving the
	// occurrence envelope as the diagnostic body.
	DeadLetterSchedule(ctx context.Context, msgID string, occ schedule.Occurrence, rawValue string, reason error, deliveries int64, replayPayload []byte)

	// ClearMissing clears a dangling source reference for a delivery whose body
	// no longer exists. It never fabricates a handler attempt or dead letter.
	ClearMissing(ctx context.Context, msg delivery.Message)
}

// Processor owns the broker-neutral processing path with fixed Relay
// configuration. It is safe for concurrent use: Deliver and DeliverSchedule
// keep no per-delivery state.
type Processor struct {
	log           *slog.Logger
	metrics       *metrics.Registry
	maxEventBytes int
}

// New builds a Processor. maxEventBytes must be positive; the adapter resolves
// its configured default before constructing the Processor.
func New(log *slog.Logger, meters *metrics.Registry, maxEventBytes int) *Processor {
	return &Processor{
		log:           log,
		metrics:       meters,
		maxEventBytes: maxEventBytes,
	}
}

// Deliver processes one source delivery: decode, classify, dispatch, then
// settle. It returns the terminal outcome label for the adapter's message span
// and the error that span should record (nil for an ordinary pending or settled
// delivery). A nil scheduleHandler means schedule occurrence dispatch is not
// configured; such a message is left pending and never falls through to event
// matching.
//
// Panic boundary: a recover is registered before any handler work so a panic in
// the handler handoff is converted into the standard failure path: the delivery
// is left pending (no ACK) and a later recovery retries it (at-least-once).
// This is defense in depth behind the runner's per-invocation boundary. A panic
// AFTER a successful DLQ write but before the ACK repeats the DLQ write on the
// retry cycle; that duplicate row is the normal at-least-once window.
//
// settlementSnapshotIncomplete reports whether the runner recorded a matching
// snapshot for this event delivery that is not an attested, complete view.
// Such a view must neither retire durable markers nor settle fresh deliveries:
// an incomplete or transitional deployment generation may be missing rules
// that exist in the authoritative configuration, so the delivery stays pending
// for a later redelivery. Paths that never run the runner (decode failures,
// tombstones, schedules) carry no recorded snapshot and are unaffected.
func settlementSnapshotIncomplete(ctx context.Context) bool {
	snapshot, ok := invocation.MatchingEligibilityFrom(ctx)
	return ok && !snapshot.RetirementAuthorized()
}

// Historical exhaustion recovery (event deliveries only): the Coordinator's
// mandatory Settlement contract may return bounded uncovered canonical exhausted
// obligations from an atomic no-write/no-ACK settlement refusal. The processor
// performs one recovery pass: it merges those obligations with any attributed
// exhaustion, rejects conflicting attempts or an oversized aggregate, persists
// the required dead letters, and performs one revalidated settlement attempt.
// The first refusal writes nothing and never ACKs; the revalidation uses the
// latest durable state, never the refusal snapshot. Unresolved, noncanonical,
// or malformed state returns no recovery metadata and leaves the delivery
// pending. No handler is re-executed during recovery.
//
// Matching eligibility: the delivery context carries a per-delivery scope the
// runner records its current matching snapshot into. Every later settlement
// call (success, exhaustion, or recovery dead-letter) sees that snapshot so the
// broker adapter can atomically retire markers for invocations no longer
// matched. A path that never runs the runner (decode failure, tombstone,
// schedule, or an early pending return) leaves the scope unrecorded, which the
// adapter treats as incomplete and therefore never retires marker state. A
// recorded snapshot that is incomplete or unattested also keeps the event
// delivery pending without settlement, even with no durable markers.
func (p *Processor) Deliver(
	ctx context.Context,
	msg delivery.Message,
	deliveryNum int64,
	handler Handler,
	scheduleHandler ScheduleHandler,
	coord Coordinator,
) (outcome string, spanErr error) {
	ctx = invocation.WithMatchingScope(ctx)
	outcome = "pending"
	defer func() {
		if pv := recover(); pv != nil {
			outcome = "panic"
			spanErr = fmt.Errorf("panic: %v", pv)
			p.log.Error("Message: panic in handler", "message_id", msg.ID, "error", pv, "stack", string(debug.Stack()))
		}
	}()

	if msg.Body == delivery.BodyMissing {
		outcome = "missing"
		spanErr = fmt.Errorf("message body no longer exists")
		coord.ClearMissing(ctx, msg)
		return
	}

	decoded, err := Decode(msg, p.maxEventBytes)
	if err != nil {
		if oversize, ok := errors.AsType[*EventOversizedError](err); ok {
			p.metrics.Inc(metrics.MetricEventsOversized)
			p.log.Error("Message: event exceeds MAX_EVENT_BYTES; routing to DLQ",
				"message_id", msg.ID,
				"delivery_attempt", deliveryNum,
				"event_bytes", oversize.Bytes,
				"max_event_bytes", oversize.MaxBytes,
				"error", err,
			)
			settlement := coord.DeadLetter(ctx, msg, err, deliveryNum, nil)
			if len(settlement.UncoveredExhaustions) > 0 {
				outcome, spanErr = p.recoverUncoveredExhaustions(
					ctx, coord, msg, deliveryNum, nil,
					err, nil, settlement.UncoveredExhaustions,
				)
				return
			}
			outcome, spanErr = p.deadLetterOutcome(
				msg.ID, deliveryNum, err, settlement)
			return
		}
		p.log.Error("Message: non-retryable failure; routing to DLQ",
			"message_id", msg.ID,
			"delivery_attempt", deliveryNum,
			"error", err,
		)
		settlement := coord.DeadLetter(ctx, msg, err, deliveryNum, nil)
		if len(settlement.UncoveredExhaustions) > 0 {
			outcome, spanErr = p.recoverUncoveredExhaustions(
				ctx, coord, msg, deliveryNum, nil,
				err, nil, settlement.UncoveredExhaustions,
			)
			return
		}
		outcome, spanErr = p.deadLetterOutcome(
			msg.ID, deliveryNum, err, settlement)
		return
	}

	switch decoded.Kind {
	case envelope.KindTombstone:
		p.log.Debug("Message: confirmed tombstone; acknowledging",
			"message_id", msg.ID,
			"delivery_attempt", deliveryNum,
		)
		result, err := coord.Acknowledge(ctx, msg.ID)
		if err != nil {
			if !errors.Is(err, delivery.ErrSuperseded) {
				outcome, spanErr = "pending", err
			}
			return
		}
		if len(result.UncoveredExhaustions) > 0 {
			outcome, spanErr = p.recoverUncoveredExhaustions(
				ctx, coord, msg, deliveryNum, decoded.Payload,
				nil, nil, result.UncoveredExhaustions,
			)
			return
		}
		if !result.Settled {
			p.log.Debug("Message: tombstone delivery not settled; leaving pending",
				"message_id", msg.ID,
				"disposition", result.Disposition)
			return
		}
		outcome = "acked"
		return
	case envelope.KindSchedule:
		if scheduleHandler == nil {
			err := fmt.Errorf(
				"schedule message received but ScheduleRunner is not configured")
			p.log.Error(
				"Message: schedule dispatch is not configured; leaving pending",
				"message_id", msg.ID,
				"delivery_attempt", deliveryNum,
			)
			outcome, spanErr = "pending", err
			return
		}
		return p.DeliverSchedule(
			ctx, msg.ID, deliveryNum, decoded.Occurrence, RawValue(msg),
			scheduleHandler, coord)
	}

	handlerCtx, err := coord.PrepareState(ctx, msg.ID, deliveryNum)
	if err != nil {
		p.log.Warn("Message: make invocation state recoverable failed; leaving pending",
			"message_id", msg.ID,
			"delivery_attempt", deliveryNum,
			"error", err,
		)
		return
	}

	err = coord.Dispatch(handlerCtx, handler, msg.ID, decoded.Event)
	if err != nil {
		if ctx.Err() != nil {
			p.log.Debug(
				"Message: handler canceled during shutdown; leaving pending",
				"message_id", msg.ID,
			)
			return
		}
		if errors.Is(err, invocation.ErrInvocationNotEligible) {
			p.log.Debug(
				"Message: invocation(s) not eligible (running or waiting for retry); leaving pending",
				"message_id", msg.ID,
				"delivery_attempt", deliveryNum,
			)
			return
		}
		if errors.Is(err, invocation.ErrInvocationExhausted) {
			if settlementSnapshotIncomplete(ctx) {
				p.log.Debug(
					"Message: matching snapshot incomplete/unattested; leaving exhausted delivery pending",
					"message_id", msg.ID,
					"delivery_attempt", deliveryNum,
				)
				return
			}
			attributed := attributedExhaustions(err)
			settlement := coord.DeadLetter(ctx, msg, err, deliveryNum, decoded.Payload)
			if len(settlement.UncoveredExhaustions) > 0 {
				outcome, spanErr = p.recoverUncoveredExhaustions(
					ctx, coord, msg, deliveryNum, decoded.Payload,
					err, attributed, settlement.UncoveredExhaustions,
				)
				return
			}
			p.log.Error("Message: invocation(s) exhausted; routing to DLQ",
				"message_id", msg.ID,
				"delivery_attempt", deliveryNum,
				"reason", err,
			)
			outcome, spanErr = p.deadLetterOutcome(
				msg.ID, deliveryNum, err, settlement)
			return
		}
		p.log.Warn("Message: retryable failure; leaving pending for a later reclaim",
			"message_id", msg.ID,
			"delivery_attempt", deliveryNum,
			"reason", err,
		)
		return
	}

	if settlementSnapshotIncomplete(ctx) {
		p.log.Debug(
			"Message: matching snapshot incomplete/unattested; leaving pending without settlement",
			"message_id", msg.ID,
			"delivery_attempt", deliveryNum,
		)
		return
	}
	result, err := coord.Acknowledge(ctx, msg.ID)
	if err != nil {
		return
	}
	if len(result.UncoveredExhaustions) > 0 {
		outcome, spanErr = p.recoverUncoveredExhaustions(
			ctx, coord, msg, deliveryNum, decoded.Payload,
			nil, nil, result.UncoveredExhaustions,
		)
		return
	}
	if !result.Settled {
		p.log.Debug("Message: source delivery not settled; leaving pending",
			"message_id", msg.ID,
			"disposition", result.Disposition,
			"uncovered_exhaustions", len(result.UncoveredExhaustions))
		return
	}
	outcome = "acked"
	return
}

// DeliverSchedule processes one schedule occurrence: prepare state, dispatch
// the schedule handler, then settle. It implements the same delivery contract
// as Deliver: invocation state protects redeliveries, the message is ACKed on
// success, left pending on a retryable failure or protected skip, acknowledged
// when the occurrence is obsolete (removed configuration), and dead-lettered on
// exhaustion or a semantic validation failure.
//
// rawValue is the original transport `value`, preserved into a dead-lettered
// entry's diagnostic body; a direct caller may pass "" to have the occurrence
// envelope reconstructed by the adapter.
func (p *Processor) DeliverSchedule(
	ctx context.Context,
	msgID string,
	deliveryNum int64,
	occ schedule.Occurrence,
	rawValue string,
	scheduleHandler ScheduleHandler,
	coord Coordinator,
) (string, error) {
	p.log.Debug("Schedule: executing occurrence",
		"app", occ.App,
		"schedule", occ.Schedule,
		"handler", occ.Handler,
		"occurrence_id", occ.ID(),
		"scheduled_at", occ.ScheduledAt.UTC().Format(time.RFC3339),
		"message_id", msgID,
		"delivery_attempt", deliveryNum,
	)

	handlerCtx, err := coord.PrepareState(ctx, msgID, deliveryNum)
	if err != nil {
		p.log.Warn("Schedule: make invocation state recoverable failed; leaving pending",
			"message_id", msgID,
			"delivery_attempt", deliveryNum,
			"error", err,
		)
		return "pending", err
	}

	err = coord.DispatchSchedule(handlerCtx, scheduleHandler, msgID, occ, occ.Payload())
	if err != nil {
		if ctx.Err() != nil {
			p.log.Debug(
				"Schedule: message canceled during shutdown; leaving pending",
				"message_id", msgID,
			)
			return "pending", nil
		}
		if errors.Is(err, invocation.ErrInvocationNotEligible) {
			p.log.Debug(
				"Schedule: invocation not eligible (running or waiting for retry); leaving pending",
				"message_id", msgID,
				"delivery_attempt", deliveryNum,
			)
			return "pending", nil
		}
		if errors.Is(err, invocation.ErrInvocationObsolete) {
			p.log.Debug(
				"Schedule: occurrence obsolete (app or schedule removed); acknowledging",
				"message_id", msgID,
				"delivery_attempt", deliveryNum,
				"reason", err,
			)
			result, ackErr := coord.Acknowledge(ctx, msgID)
			if ackErr != nil {
				if errors.Is(ackErr, delivery.ErrSuperseded) {
					return "pending", nil
				}
				return "pending", ackErr
			}
			if !result.Settled {
				p.log.Debug("Schedule: delivery not settled; leaving pending",
					"message_id", msgID,
					"disposition", result.Disposition)
				return "pending", nil
			}
			return "acked", nil
		}
		if errors.Is(err, invocation.ErrScheduleInvalid) {
			p.log.Error("Schedule: invalid occurrence claim; routing to DLQ",
				"message_id", msgID,
				"delivery_attempt", deliveryNum,
				"reason", err,
			)
			coord.DeadLetterSchedule(ctx, msgID, occ, rawValue, err, deliveryNum, nil)
			return "dlq", err
		}
		if errors.Is(err, invocation.ErrInvocationExhausted) {
			p.log.Error("Schedule: invocation exhausted; routing to DLQ",
				"message_id", msgID,
				"delivery_attempt", deliveryNum,
				"reason", err,
			)
			coord.DeadLetterSchedule(
				ctx, msgID, occ, rawValue, err, deliveryNum, occ.Payload())
			return "dlq", err
		}
		p.log.Warn("Schedule: retryable failure; leaving pending for a later reclaim",
			"message_id", msgID,
			"delivery_attempt", deliveryNum,
			"reason", err,
		)
		return "pending", nil
	}

	result, err := coord.Acknowledge(ctx, msgID)
	if err != nil {
		if errors.Is(err, delivery.ErrSuperseded) {
			return "pending", nil
		}
		return "pending", err
	}
	if !result.Settled {
		p.log.Debug("Schedule: delivery not settled; leaving pending",
			"message_id", msgID,
			"disposition", result.Disposition)
		return "pending", nil
	}
	return "acked", nil
}
