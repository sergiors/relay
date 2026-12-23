package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/codes"

	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
	"relay/internal/processing"
	"relay/internal/schedule"
)

// processMessage is the Redis adapter into the shared processing path. The
// XREADGROUP loop and the recovery loop both call it, so they share one path; it
// translates the Redis entry into the broker-neutral delivery.Message consumed
// by processDelivery.
func (c *Consumer) processMessage(
	ctx context.Context,
	msg redis.XMessage,
	deliveryNum int64,
	handler Handler,
) {
	c.processDelivery(ctx, deliveryFromRedis(msg), deliveryNum, handler)
}

// processDelivery is the single shared path used by both the XREADGROUP loop and
// the recovery loop. This adapter owns the Redis delivery identity, ownership
// generation, and atomic settlement; the broker-neutral processing package owns
// decode, dispatch, and disposition ordering. The adapter supplies the
// coordination operations that cannot cross that boundary.
//
// Panic boundary: the processing path registers a recover so a panic anywhere in
// the handler handoff is converted into the standard failure path: the message
// is left pending (no ACK) and a later reclaim retries it (at-least-once). This
// is defense in depth behind the runner's per-invocation boundary. Panics in
// Consume/reclaimLoop are outside message processing (startup or programming)
// and are deliberately NOT recovered: they remain fatal.
func (c *Consumer) processDelivery(
	ctx context.Context,
	msg delivery.Message,
	deliveryNum int64,
	handler Handler,
) {
	// W3C trace context carried as flat message metadata is extracted FIRST, so
	// the message span becomes a child of the publishing span (remote parent).
	if len(msg.TraceCarrier) != 0 {
		ctx = tracing.ExtractStrings(ctx, msg.TraceCarrier)
	}
	spanCtx, span := c.messageSpan(ctx, "stream.message", deliveryNum)
	ctx = spanCtx
	outcome, spanErr := "pending", error(nil)
	defer func() { finishMessageSpan(span, outcome, spanErr) }()

	// The group generation this delivery belongs to is captured by the read or
	// reclaim that produced the message, BEFORE concurrent group recreation. A
	// direct caller has no generation in its context, so it uses the current one.
	deliveryGen, captured := deliveryGeneration(ctx)
	if !captured {
		deliveryGen = c.groupGeneration()
	}

	outcome, spanErr = c.processor.Deliver(
		ctx, msg, deliveryNum, handler, c.scheduleRunner,
		deliveryCoordinator{consumer: c, generation: deliveryGen},
	)
}

// deliveryCoordinator binds the Redis coordination for ONE delivery's ownership
// generation. The processing package decides when each operation runs; this
// adapter performs it against the composite Lua settlement scripts and the
// PostgreSQL dead-letter store.
type deliveryCoordinator struct {
	consumer   *Consumer
	generation uint64
}

// PrepareState makes the invocation-state hash recoverable and injects the
// per-message handle the runner consumes. A failure leaves the delivery pending:
// a legacy hash that could not be made persistent might expire mid-delivery, so
// its state cannot be relied on.
func (d deliveryCoordinator) PrepareState(
	ctx context.Context,
	msgID string,
	deliveryNum int64,
) (context.Context, error) {
	if err := d.consumer.invStateStore.makeRecoverable(
		ctx, d.consumer.stream, d.consumer.group, msgID,
	); err != nil {
		return nil, err
	}
	handlerCtx := WithDeliveryAttempt(ctx, deliveryNum)
	return WithInvocationState(handlerCtx,
		NewInvocationState(ctx, d.consumer.invStateStore,
			d.consumer.stream, d.consumer.group, msgID, d.consumer.log)), nil
}

// Dispatch invokes the event handler under the adapter's dispatch span, keeping
// the Redis bookkeeping visibly separate from invocation execution.
func (d deliveryCoordinator) Dispatch(
	ctx context.Context,
	handler processing.Handler,
	msgID string,
	event map[string]any,
) error {
	dispatchCtx, dispatchSpan := tracing.Start(ctx, "stream.dispatch")
	err := handler(dispatchCtx, msgID, event)
	if err != nil {
		dispatchSpan.RecordError(err)
		dispatchSpan.SetStatus(codes.Error, err.Error())
	}
	dispatchSpan.End()
	return err
}

// DispatchSchedule mirrors Dispatch for a schedule occurrence.
func (d deliveryCoordinator) DispatchSchedule(
	ctx context.Context,
	handler processing.ScheduleHandler,
	msgID string,
	occ schedule.Occurrence,
	payload []byte,
) error {
	dispatchCtx, dispatchSpan := tracing.Start(ctx, "stream.dispatch")
	err := handler(dispatchCtx, msgID, occ, payload)
	if err != nil {
		dispatchSpan.RecordError(err)
		dispatchSpan.SetStatus(codes.Error, err.Error())
	}
	dispatchSpan.End()
	return err
}

// Acknowledge performs the generation-fenced atomic ACK and terminal-state
// retention. A failure feeds health and the shared group-recovery path; the
// delivery is left pending either way. A local generation supersession is not a
// Redis failure and is surfaced as delivery.ErrSuperseded.
func (d deliveryCoordinator) Acknowledge(
	ctx context.Context,
	msgID string,
) (processing.Settlement, error) {
	result, err := d.consumer.acknowledgeMessage(ctx, msgID, d.generation)
	if err != nil {
		d.consumer.handleAckFailure(ctx, d.generation, msgID, err)
		return processing.Settlement{}, err
	}
	return settlementFromAckResult(result), nil
}

// settlementDisposition maps the stream's diagnostic ACK classification onto
// the broker-neutral disposition. Control always keys on Settled; this mapping
// only collapses adapter-specific labels (foreign owner, stale generation) onto
// their neutral recoverability class.
func settlementDisposition(d deliveryDisposition) delivery.Disposition {
	switch d {
	case dispositionSettled:
		return delivery.Settled
	case dispositionUnread:
		return delivery.Unread
	case dispositionForeignOwner, dispositionUnresolvedState,
		dispositionUncoveredExhaustions, dispositionDeploymentSuperseded:
		return delivery.Pending
	default:
		return delivery.Unknown
	}
}

// settlementFromAckResult translates one atomic Redis ACK result into the
// broker-neutral settlement, preserving bounded uncovered obligations for
// shared recovery.
func settlementFromAckResult(result terminalAckResult) processing.Settlement {
	return processing.Settlement{
		Settled:              result.Settled,
		Disposition:          settlementDisposition(result.Disposition),
		UncoveredExhaustions: append([]invocation.ExhaustedInvocation(nil), result.UncoveredExhaustions...),
	}
}

// DeadLetter persists the required dead-letter rows before the source ACK and
// reports the settlement outcome, including bounded uncovered exhausted
// obligations returned by an atomic no-write/no-ACK refusal.
func (d deliveryCoordinator) DeadLetter(
	ctx context.Context,
	msg delivery.Message,
	reason error,
	deliveries int64,
	replayPayload []byte,
) processing.Settlement {
	return d.consumer.routeDeliveryToDLQ(
		ctx, msg, reason, deliveries, d.generation, replayPayload,
	)
}

// DeadLetterSchedule preserves the occurrence envelope as the diagnostic body
// of the dead-lettered entry.
func (d deliveryCoordinator) DeadLetterSchedule(
	ctx context.Context,
	msgID string,
	occ schedule.Occurrence,
	rawValue string,
	reason error,
	deliveries int64,
	replayPayload []byte,
) {
	_ = d.consumer.routeDeliveryToDLQ(
		ctx, scheduleDLQMessage(msgID, occ, rawValue),
		reason, deliveries, d.generation, replayPayload,
	)
}

// ClearMissing clears a dangling PEL reference for a delivery whose body no
// longer exists.
func (d deliveryCoordinator) ClearMissing(ctx context.Context, msg delivery.Message) {
	d.consumer.clearMissingValue(ctx, msg, missingPayloadUnknownDeliveries, true)
}

// acknowledgeMessage performs the single atomic source ACK and terminal
// invocation-state retention for a message whose handler work is already
// settled, such as a confirmed tombstone or a resolved schedule occurrence. It
// applies the same group-generation fence as every other ACK path and records
// the failure on its own redis.ack span.
func (c *Consumer) acknowledgeMessage(
	ctx context.Context, msgID string, deliveryGen uint64,
) (terminalAckResult, error) {
	ackCtx, ackSpan := redisSpan(ctx, "redis.ack")
	result, err := c.ackDelivery(ackCtx, msgID, deliveryGen, false)
	if err != nil && !errors.Is(err, errDeliverySuperseded) {
		ackSpan.RecordError(err)
		ackSpan.SetStatus(codes.Error, err.Error())
	}
	ackSpan.End()
	return result, err
}

// logUnresolvedAckRefusal emits the actionable diagnostic for a status-5 ACK
// refusal. It names only the fixed refusal code and the invocation field; the
// marker value and claim token are never logged.
func (c *Consumer) logUnresolvedAckRefusal(msgID string, result terminalAckResult) {
	c.log.Warn("Message: settlement refused by incomplete invocation state; leaving pending",
		"message_id", msgID,
		"reason", result.RefusalCode,
		"invocation", result.RefusalField,
	)
}

// deliveryGenerationKey carries the consumer-group generation that produced a
// delivery from the read/reclaim site into processMessage. It is bound per
// batch (one shared value) rather than per message, and is never mutated.
type deliveryGenerationKey struct{}
type deliveryGroupGenerationKey struct{}

// withDeliveryGeneration binds gen to ctx for the messages this read produced.
func withDeliveryGeneration(ctx context.Context, gen uint64) context.Context {
	return context.WithValue(ctx, deliveryGenerationKey{}, gen)
}

// deliveryGeneration returns the generation bound by the read or reclaim that
// produced the delivery.
func deliveryGeneration(ctx context.Context) (uint64, bool) {
	gen, ok := ctx.Value(deliveryGenerationKey{}).(uint64)
	return gen, ok
}

func withDeliveryGroupGeneration(ctx context.Context, generation string) context.Context {
	return context.WithValue(ctx, deliveryGroupGenerationKey{}, generation)
}

func deliveryGroupGeneration(ctx context.Context) (string, bool) {
	generation, ok := ctx.Value(deliveryGroupGenerationKey{}).(string)
	return generation, ok && generation != ""
}

// errDeliverySuperseded reports that a delivery began under an older local
// consumer-group generation. It is not a Redis failure: the completion is stale
// because this process recreated the group while the handler ran, so the source
// entry may be unread in the recreated group and must not be acknowledged. It is
// the broker adapter's instance of the neutral delivery.ErrSuperseded sentinel,
// so the shared processing path can apply the same pending/no-error rule.
var errDeliverySuperseded = delivery.ErrSuperseded

// ackDelivery acknowledges a source delivery only when it still belongs to the
// local and shared group generations captured before the delivery started.
//
// The local fence handles recreations this process observes. The shared token
// handles cross-process recreation: both an old and replayed delivery may have
// the same PEL owner, so only the token checked atomically with terminal-state
// writes and XACK can distinguish their group generations.
// Consume and reclaim bind that token before reading. A direct contextless
// caller is passed through to the store, which resolves the current token.
func (c *Consumer) ackDelivery(
	ctx context.Context,
	msgID string,
	deliveryGen uint64,
	trackReceipt bool,
) (terminalAckResult, error) {
	return c.ackDeliveryWithCoverage(ctx, msgID, deliveryGen, trackReceipt, nil)
}

// ackDeliveryWithCoverage binds the complete exhausted-invocation coverage for
// one ACK and performs the generation-fenced atomic settlement. The concrete
// Redis store passes the coverage to the ACK Lua script, which revalidates it
// atomically against the latest invocation hash before any write or XACK. A
// status-5 refusal leaves the delivery pending and logs a bounded diagnostic.
func (c *Consumer) ackDeliveryWithCoverage(
	ctx context.Context,
	msgID string,
	deliveryGen uint64,
	trackReceipt bool,
	covered []ackCoveredInvocation,
) (terminalAckResult, error) {
	if deliveryGen != c.groupGeneration() {
		return terminalAckResult{}, errDeliverySuperseded
	}
	if covered != nil {
		ctx = withAckCoverage(ctx, covered)
	}
	var result terminalAckResult
	commit := func() error {
		var err error
		result, err = c.invStateStore.ackAndRetainTerminal(
			ctx, c.stream, c.group, msgID, c.invocationRetention, trackReceipt,
		)
		return err
	}
	eligibility, hasEligibility, _ := ackEligibility(ctx)
	if c.settlementFence != nil && hasEligibility &&
		(eligibility.DeploymentEnabled || eligibility.DeploymentGeneration > 0) {
		applied, err := c.settlementFence(ctx, eligibility.DeploymentGeneration, commit)
		if err != nil {
			return terminalAckResult{}, err
		}
		if !applied {
			c.log.Debug(
				"Message: deployment desired generation changed; leaving settlement pending",
				"message_id", msgID,
				"snapshot_generation", eligibility.DeploymentGeneration,
			)
			return terminalAckResult{Disposition: dispositionDeploymentSuperseded}, nil
		}
	} else if err := commit(); err != nil {
		return terminalAckResult{}, err
	}
	if !result.Settled && result.Disposition == dispositionUnresolvedState {
		c.logUnresolvedAckRefusal(msgID, result)
	}
	return result, nil
}

// handleAckFailure feeds an ACK-script failure into health and, for a NOGROUP
// error, runs the shared group-recovery path so the group is repaired. The
// message is left pending either way: an ambiguous or missing group is never
// proof that the source delivery resolved. A local generation supersession is
// not a Redis failure and is logged only at debug.
func (c *Consumer) handleAckFailure(
	ctx context.Context,
	deliveryGen uint64,
	msgID string,
	err error,
) {
	if errors.Is(err, errDeliverySuperseded) {
		c.log.Debug(
			"Message: delivery superseded by consumer-group recreation; leaving pending",
			"message_id", msgID,
		)
		return
	}
	c.log.Warn("Message: ack failed", "message_id", msgID, "error", err)
	if isNoGroup(err) {
		wait, _ := c.recoverConsumerGroup(ctx, deliveryGen)
		c.noteOutcome(err, wait)
		return
	}
	c.noteOutcome(err, 0)
}

// processScheduleMessage is the adapter entry for a schedule occurrence when a
// caller already holds the decoded occurrence and its ownership generation. The
// production delivery path routes schedule messages through
// processing.Processor.Deliver; this entry keeps the same contract for direct
// embedders and tests. Invocation state protects redeliveries, the message is
// ACKed on success or an obsolete occurrence, left pending on a retryable
// failure or protected skip, and dead-lettered on exhaustion or a semantic
// validation failure. rawValue is the original transport `value`; "" lets the
// DLQ body be reconstructed from the occurrence envelope.
func (c *Consumer) processScheduleMessage(
	ctx context.Context, msgID string, deliveryNum int64, deliveryGen uint64,
	occ schedule.Occurrence, rawValue string,
) (string, error) {
	return c.processor.DeliverSchedule(
		ctx, msgID, deliveryNum, occ, rawValue, c.scheduleRunner,
		deliveryCoordinator{consumer: c, generation: deliveryGen},
	)
}

// scheduleDLQMessage rebuilds the synthetic delivery message
// routeDeliveryToDLQ records for a failed schedule occurrence. It mirrors the
// transport shape the publisher writes: `value` preserves the original raw
// envelope, so the DLQ `event` stays the dead-lettered body. When the caller has
// no original value (a direct internal call), the occurrence envelope is
// reconstructed; if even that fails, only the source message ID is retained and
// the DLQ `event` falls back to the malformed placeholder. Such a fallback is
// marked BodyUnavailable, never BodyMissing, so a synthetic diagnostic message
// is not mistaken for a source body that was lost. Occurrence.Envelope marshals
// only strings and cannot currently fail, so this branch is defensive.
func scheduleDLQMessage(
	msgID string,
	occ schedule.Occurrence,
	rawValue string,
) delivery.Message {
	value := rawValue
	if value == "" {
		if envelope, err := occ.Envelope(); err == nil {
			value = string(envelope)
		}
	}
	msg := delivery.Message{ID: msgID, Body: delivery.BodyUnavailable}
	if value != "" {
		msg.Body = delivery.BodyPresent
		msg.Value = delivery.Field{State: delivery.FieldString, Text: value}
	}
	return msg
}

// dlqTraceFor reads the compact trace lineage persisted for one exhausted
// invocation, to be written into its DLQ entry. It consults the invocation-state
// hash (the "last failed attempt" reference), which the runner wrote on the
// final attempt and which survives until the state hash is retained/expired
// after the source ACK. It is best-effort: a placeholder invocation (empty ID)
// or a read failure yields "" (an omitted field), never a failed DLQ write. Only
// the compact traceparent[|tracestate] form is stored, so baggage can never
// reach the DLQ.
func (c *Consumer) dlqTraceFor(ctx context.Context, msgID, invocation string) string {
	if invocation == "" {
		return ""
	}
	lineage, err := c.invStateStore.traceReference(ctx, c.stream, c.group, msgID, invocation)
	if err != nil {
		c.log.Debug(
			"Message: DLQ trace reference read failed; writing entry without trace",
			"message_id", msgID,
			"invocation", invocation,
			"error", err,
		)
		return ""
	}
	return lineage
}

// routeDeliveryToDLQ persists one dead-letter entry per exhausted invocation,
// then acknowledges the source delivery. PostgreSQL is the sole DLQ persistence: each
// row is written idempotently by its stable ID BEFORE the source ACK, so a crash
// or an ambiguous ACK can never lose a dead letter.
//
// Claim validation precedes every real-invocation write: the exhausted marker is
// read from Redis and its retained attempt must match the one the runner
// attributed, with a well-formed retained claim token. Exhausted markers are
// terminal and immutable, and each attempt has exactly one claim token, so a
// validated identity cannot be superseded; a missing or mismatched marker
// refuses the write and leaves the source pending rather than creating a row on
// a stale claim's behalf. The placeholder path has no invocation and therefore
// no claim to validate.
//
// Per-invocation entries: reason is the runner's terminal *HandlerExhaustedError
// carrying the exact app/handler and exhausted attempt for every terminal
// invocation, so a message matching several apps or handlers produces one
// precisely-attributed entry each (see dlqEntrySpecs). A reason without that
// typed metadata (a malformed message routed pre-handler) produces a single
// placeholder entry with an explicit handler_attempts of 0, never one invented
// from the delivery count.
//
// Idempotent retry: the stable ID combines the logical source delivery identity
// with the invocation identity, so a redelivery after a failed ACK, a crash, or
// a partially-written multi-entry DLQ inserts only the missing rows. PostgreSQL's
// ON CONFLICT DO NOTHING is the correctness boundary, not a Redis persistence
// marker.
//
// deliveryAttempts is the authoritative source delivery count passed through the
// consumer/reclaim flow (the DLQ `deliveries` field, diagnostic only).
//
// replayPayload is the exact logical handler payload produced by the envelope
// decoder (raw JSON, normalized Debezium event, or Occurrence.Payload for a
// schedule). It is stored separately from the diagnostic `event` body so replay
// never has to re-derive it, and is nil for an entry that can never be replayed.
func (c *Consumer) routeDeliveryToDLQ(
	ctx context.Context,
	msg delivery.Message,
	reason error,
	deliveries int64,
	deliveryGen uint64,
	replayPayload []byte,
) processing.Settlement {
	event := valueString(msg)
	// An oversized-event rejection overrides the DLQ `event` field with a
	// bounded diagnostic summary, so the oversized raw payload is never copied
	// into PostgreSQL. Every other path keeps the original raw value verbatim.
	if errors.Is(reason, ErrEventOversized) {
		if oversize, ok := errors.AsType[*EventOversizedError](reason); ok {
			event = oversizedEventSummary(oversize.Bytes, oversize.MaxBytes)
		}
	}
	// One child span around the whole DLQ write+ack operation. It is a child of
	// the current message span; the payload and reason text are never attached
	// (the reason may quote handler output).
	dlqCtx, dlqSpan := redisSpan(ctx, "dlq.persist")
	defer dlqSpan.End()
	ctx = dlqCtx

	if c.dlqStore == nil {
		// Without a DLQ store the required row cannot be written, so the source
		// must stay pending. This is a wiring error, not a reason to ACK and
		// lose the dead letter.
		err := fmt.Errorf("DLQ store is not configured")
		dlqSpan.RecordError(err)
		dlqSpan.SetStatus(codes.Error, err.Error())
		c.log.Error(
			"Message: DLQ store is not configured; leaving pending",
			"message_id", msg.ID,
			"delivery_attempt", deliveries,
		)
		c.noteOutcome(err, 0)
		return processing.Settlement{Disposition: delivery.Unknown}
	}

	specs := dlqEntrySpecs(reason)
	covered := make([]ackCoveredInvocation, 0, len(specs))
	for _, spec := range specs {
		if spec.invocation == "" || spec.attempts < 1 {
			continue
		}
		covered = append(covered, ackCoveredInvocation{
			invocation: spec.invocation,
			attempt:    spec.attempts,
		})
	}
	deliveryID := dlq.NewDeliveryID(c.stream, c.group, msg.ID)
	for _, spec := range specs {
		if spec.invocation != "" {
			claim, exhausted, err := c.invStateStore.exhaustedClaim(
				ctx, c.stream, c.group, msg.ID, spec.invocation,
			)
			if err != nil {
				dlqSpan.RecordError(err)
				dlqSpan.SetStatus(codes.Error, err.Error())
				c.log.Error(
					"Message: exhausted claim validation failed (leaving pending)",
					"message_id", msg.ID,
					"delivery_attempt", deliveries,
					"invocation", spec.invocation,
					"error", err,
				)
				c.noteOutcome(err, 0)
				return processing.Settlement{Disposition: delivery.Unknown}
			}
			// A real invocation must still hold a well-formed exhausted marker
			// whose retained attempt matches the runner's attribution. The token
			// is validated as part of parsing but never persisted or logged.
			if !exhausted || claim.Attempt != spec.attempts {
				err := fmt.Errorf("exhausted claim not current for invocation %q", spec.invocation)
				dlqSpan.RecordError(err)
				dlqSpan.SetStatus(codes.Error, err.Error())
				c.log.Error(
					"Message: exhausted claim is stale or missing; leaving pending",
					"message_id", msg.ID,
					"delivery_attempt", deliveries,
					"invocation", spec.invocation,
					"attributed_attempt", spec.attempts,
					"state_attempt", claim.Attempt,
					"exhausted", exhausted,
				)
				c.noteOutcome(err, 0)
				return processing.Settlement{Disposition: delivery.Unknown}
			}
		}
		// The compact lineage of the final failed invocation, read from the
		// invocation-state hash just before the row is written (best-effort: no
		// lineage yields an omitted field). It is a sibling field, not part of
		// the lifecycle value.
		spec.trace = c.dlqTraceFor(ctx, msg.ID, spec.invocation)
		entry := dlqEntry(
			deliveryID, c.stream, msg.ID, c.group, c.consumer,
			event, replayPayload, spec, deliveries, time.Now(),
		)
		inserted, err := c.dlqStore.SaveDLQEntry(ctx, entry)
		if err != nil {
			dlqSpan.RecordError(err)
			dlqSpan.SetStatus(codes.Error, err.Error())
			c.log.Error("Message: DLQ persistence failed (leaving pending)",
				"message_id", msg.ID,
				"delivery_attempt", deliveries,
				"invocation", spec.invocation,
				"dlq_id", entry.ID,
				"error", err,
			)
			c.noteOutcome(err, 0)
			return processing.Settlement{Disposition: delivery.Unknown}
		}
		if !inserted {
			// The row was already committed (a redelivery after a failed ACK, or
			// a concurrent replica). No new entry was written, so the DLQ counter
			// is deliberately not incremented.
			c.log.Debug(
				"Message: DLQ entry already persisted; skipping write",
				"message_id", msg.ID,
				"invocation", spec.invocation,
				"dlq_id", entry.ID,
			)
			continue
		}
		c.metrics.Inc(metrics.MetricDLQEntries)
		c.log.Error("Message: invocation routed to DLQ",
			"message_id", msg.ID,
			"dlq_id", entry.ID,
			"app", spec.app,
			"handler", spec.handler,
			"handler_attempts", spec.attempts,
			"delivery_attempt", deliveries,
			"reason", spec.reason,
		)
	}
	result, err := c.ackDeliveryWithCoverage(ctx, msg.ID, deliveryGen, true, covered)
	if err != nil {
		if !errors.Is(err, errDeliverySuperseded) {
			dlqSpan.RecordError(err)
			dlqSpan.SetStatus(codes.Error, err.Error())
		}
		c.handleAckFailure(ctx, deliveryGen, msg.ID, err)
		return processing.Settlement{Disposition: delivery.Unknown}
	}
	if !result.Settled {
		// The committed DLQ rows stay unsettled; reconciliation preserves them
		// until the source delivery is genuinely resolved (the recreated group
		// will replay it, and a duplicate DLQ insert is idempotent).
		c.log.Debug(
			"Message: DLQ source delivery not settled; leaving source pending",
			"message_id", msg.ID,
			"disposition", result.Disposition,
			"refusal", result.RefusalCode,
			"invocation", result.RefusalField,
			"uncovered_exhaustions", len(result.UncoveredExhaustions),
		)
		return settlementFromAckResult(result)
	}
	// Every required row was committed before this call, so a failed or lost ACK
	// can never lose a dead letter: the source stays pending (or the reply is
	// lost after a successful XACK) and a redelivery either re-inserts the same
	// stable rows or observes the already-acked state. The ACK script stages its
	// persistent terminal marker before XACK and applies the retention TTL only
	// after XACK succeeds, so terminal Redis state never expires while the
	// source could still be recovered.
	//
	// Settlement is recorded only AFTER the ACK resolves successfully. If this
	// update is lost (crash between Redis and PostgreSQL), the bounded worker
	// reconciliation asks Redis for the exact disposition and marks the delivery
	// settled only when it proves the group already passed it.
	if err := c.dlqStore.MarkDLQDeliverySettled(ctx, deliveryID, time.Now()); err != nil {
		dlqSpan.RecordError(err)
		dlqSpan.SetStatus(codes.Error, err.Error())
		c.log.Warn(
			"Message: DLQ settlement mark failed; reconciliation will retry",
			"message_id", msg.ID,
			"delivery_id", deliveryID,
			"error", err,
		)
	}
	return settlementFromAckResult(result)
}
