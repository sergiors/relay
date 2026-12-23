package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/codes"

	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
	"relay/internal/processing"
	"relay/internal/schedule"
)

// deliveryBackend is the narrow durable-state and settlement surface one
// delivery's coordinator needs. The shared Backend implements it; tests
// substitute a fake to pin operation ordering without a NATS client.
type deliveryBackend interface {
	InvocationState(ctx context.Context, message TransportMessage, logger *slog.Logger) (State, error)
	AuthorizeSettlement(ctx context.Context, message TransportMessage, logger *slog.Logger, store dlq.Store, entries []dlq.Entry) (bool, error)
	SettleDelivery(ctx context.Context, message TransportMessage, store dlq.Store) (Settlement, error)
}

var _ deliveryBackend = (*Backend)(nil)

// Consume runs the shared delivery lifecycle over the durable consumer until ctx
// is canceled. Acquisition, decode, dispatch ordering, and disposition are the
// broker-neutral processing path; this adapter contributes only the NATS
// transport facts and durable state transitions. Retries use JetStream native
// redelivery: a delivery left pending is redelivered after the consumer's ack
// window, and one extended with InProgress while a handler runs is not.
//
// The whole acquired batch is processed concurrently and joined before the next
// pull, so at most MaxBuffered deliveries are in flight. Nothing is acknowledged
// unless settlement authorization and confirmed durable evidence both hold.
// Cancellation leaves in-flight deliveries pending and returns after joining
// them. Consume returns ErrResourceReplaced instead of continuing when the
// consumer was recreated under it: the generation this process bound no longer
// exists, so the embedding component must stop and restart it.
func (c *Consumer) Consume(ctx context.Context, handler processing.Handler) error {
	if handler == nil {
		return errors.New("nats: consume requires a handler")
	}
	if c.maxEventBytes < 1 {
		return errors.New("nats: consume requires a positive MaxEventBytes")
	}
	if c.dlqStore == nil {
		return errors.New("nats: consume requires a dead-letter store")
	}
	meters := c.metrics
	if meters == nil {
		meters = metrics.New()
	}
	processor := processing.New(c.log, meters, c.maxEventBytes)

	for {
		messages, err := c.Acquire(ctx, 0)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, ErrResourceReplaced) {
				// The generation this process bound is gone. Continuing would
				// serve a replacement with the wrong identity, so the consumer
				// stops instead and the embedding component must restart it.
				c.log.Error("NATS consume stopped: transport resource was replaced",
					"stream", c.backend.config.Stream,
					"consumer", c.backend.config.Consumer,
					"reason", redactedError(err),
				)
				return fmt.Errorf("nats: consume: %w", err)
			}
			// Acquire already marked the consumer unhealthy. Pace the retry so a
			// persistent fetch failure cannot spin; nats.go keeps reconnecting in
			// the background.
			if !sleepContext(ctx, c.backend.config.FetchWait) {
				return nil
			}
			continue
		}
		var batch sync.WaitGroup
		batch.Add(len(messages))
		for _, message := range messages {
			go func(message TransportMessage) {
				defer batch.Done()
				defer func() {
					if pv := recover(); pv != nil {
						c.log.Error("NATS delivery: panic outside the shared processing boundary",
							"delivery", message.Identity.String(), "error", pv)
					}
				}()
				c.consumeMessage(ctx, processor, handler, message)
			}(message)
		}
		batch.Wait()
		if ctx.Err() != nil {
			return nil
		}
	}
}

func (c *Consumer) consumeMessage(
	ctx context.Context,
	processor *processing.Processor,
	handler processing.Handler,
	message TransportMessage,
) {
	outcome, err := processor.Deliver(
		ctx,
		message.DeliveryMessage(),
		attemptNumber(message.DeliveryAttempt),
		handler,
		c.scheduleRunner,
		deliveryCoordinator{consumer: c, backend: c.backend, message: message},
	)
	if err != nil {
		c.log.Debug("NATS delivery: left pending",
			"delivery", message.Identity.String(),
			"outcome", outcome,
			"error", redactedError(err),
		)
	}
}

// effectiveRedeliveryWindow resolves the shortest positive redelivery window the
// bound consumer actually uses. BackOff overrides AckWait after a failed
// acknowledgement, so a shorter BackOff interval is the safe heartbeat bound. The
// configured minimum is only a fallback for a consumer that reports no window.
func effectiveRedeliveryWindow(
	cfg jetstream.ConsumerConfig, configured time.Duration,
) time.Duration {
	window := cfg.AckWait
	for _, backoff := range cfg.BackOff {
		if backoff > 0 && (window <= 0 || backoff < window) {
			window = backoff
		}
	}
	if window <= 0 {
		window = configured
	}
	return window
}

// startAckKeepAlive extends the server-side ack window while one dispatch runs.
// It is scoped to the dispatch call, which is the only window in which this
// delivery's claims are entitled to execute: buffered messages and settlement
// are never keepalived. The interval is derived from the bound consumer's own
// effective window (AckWait, lowered by any shorter BackOff), never from the
// configured minimum alone, so an operator's larger window is honored.
//
// The first extension is sent immediately. The server's timer started when the
// message was pulled, so local decode, state binding, and batch scheduling have
// already consumed part of the window; waiting for the first tick could let a
// short operator BackOff expire first. A failed immediate extension stops the
// keepalive before any ticker starts.
//
// Extension is bounded twice. It stops when InProgress fails, which a stale
// handle does once ownership has moved to another delivery, and it stops at
// DispatchTimeout even if the handler has not returned, so a stuck worker cannot
// hold the delivery forever. The returned stop function is idempotent and joins
// the goroutine, so no keepalive outlives its dispatch or the delivery context.
func (c *Consumer) startAckKeepAlive(
	ctx context.Context, message TransportMessage,
) func() {
	window := c.effectiveAckWindow()
	if message.ack == nil || window <= 0 {
		return func() {}
	}
	interval := window / 2
	if interval <= 0 {
		interval = time.Millisecond
	}
	bound := resolveDispatchTimeout(c.dispatchTimeout)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		if ctx.Err() != nil {
			return
		}
		deadline := time.Now().Add(bound)
		if err := message.ack.InProgress(); err != nil {
			c.log.Debug("NATS delivery: ack keepalive stopped",
				"delivery", message.Identity.String(),
				"error", redactedError(err),
			)
			return
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
				if !time.Now().Before(deadline) {
					c.log.Warn("NATS delivery: ack keepalive reached its dispatch bound; redelivery may occur",
						"delivery", message.Identity.String(),
						"bound", bound,
					)
					return
				}
				if err := message.ack.InProgress(); err != nil {
					c.log.Debug("NATS delivery: ack keepalive stopped",
						"delivery", message.Identity.String(),
						"error", redactedError(err),
					)
					return
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(stop)
			<-done
		})
	}
}

// deliveryCoordinator binds the NATS coordination for ONE acquired delivery.
// The processing package decides when each operation runs; this adapter performs
// it against the durable invocation-state record and JetStream settlement.
type deliveryCoordinator struct {
	consumer *Consumer
	backend  deliveryBackend
	message  TransportMessage
}

func (d deliveryCoordinator) PrepareState(
	ctx context.Context,
	msgID string,
	deliveryNum int64,
) (context.Context, error) {
	if err := d.checkMessageID(msgID); err != nil {
		return nil, err
	}
	state, err := d.backend.InvocationState(ctx, d.message, d.consumer.log)
	if err != nil {
		return nil, err
	}
	handlerCtx := invocation.WithState(delivery.WithAttempt(ctx, deliveryNum), state)
	// A redelivery whose record is already settlement-authorized needs no handler
	// work: every invocation is terminal and the previous ACK was unproven (for
	// example, its reply was lost). Marking the context lets Dispatch skip the
	// handler without claiming a new attempt, so the shared processor proceeds to
	// Acknowledge and retries settlement. A record that is merely terminal but not
	// yet authorized is left to the runner's normal skip semantics.
	if state.SettlementAuthorized() {
		handlerCtx = context.WithValue(handlerCtx, settlementAuthorizedKey{}, true)
	}
	return handlerCtx, nil
}

// settlementAuthorizedKey marks a handler context whose delivery is already
// settlement-authorized, so no handler may run and settlement must be retried.
type settlementAuthorizedKey struct{}

func settlementAuthorized(ctx context.Context) bool {
	authorized, _ := ctx.Value(settlementAuthorizedKey{}).(bool)
	return authorized
}

func (d deliveryCoordinator) Dispatch(
	ctx context.Context,
	handler processing.Handler,
	msgID string,
	event map[string]any,
) error {
	if err := d.checkMessageID(msgID); err != nil {
		return err
	}
	if settlementAuthorized(ctx) {
		d.consumer.log.Debug(
			"NATS delivery: settlement already authorized; skipping handler to retry settlement",
			"delivery", d.message.Identity.String(),
		)
		return nil
	}
	stop := d.consumer.startAckKeepAlive(ctx, d.message)
	defer stop()
	dispatchCtx, dispatchSpan := tracing.Start(ctx, "stream.dispatch")
	err := handler(dispatchCtx, msgID, event)
	if err != nil {
		dispatchSpan.RecordError(err)
		dispatchSpan.SetStatus(codes.Error, err.Error())
	}
	dispatchSpan.End()
	return err
}

func (d deliveryCoordinator) DispatchSchedule(
	ctx context.Context,
	handler processing.ScheduleHandler,
	msgID string,
	occ schedule.Occurrence,
	payload []byte,
) error {
	if err := d.checkMessageID(msgID); err != nil {
		return err
	}
	if settlementAuthorized(ctx) {
		d.consumer.log.Debug(
			"NATS delivery: settlement already authorized; skipping schedule handler to retry settlement",
			"delivery", d.message.Identity.String(),
		)
		return nil
	}
	stop := d.consumer.startAckKeepAlive(ctx, d.message)
	defer stop()
	dispatchCtx, dispatchSpan := tracing.Start(ctx, "stream.dispatch")
	err := handler(dispatchCtx, msgID, occ, payload)
	if err != nil {
		dispatchSpan.RecordError(err)
		dispatchSpan.SetStatus(codes.Error, err.Error())
	}
	dispatchSpan.End()
	return err
}

// Acknowledge records durable settlement authorization for a delivery whose
// invocations are terminal, then acknowledges it and records confirmed evidence.
// The source is never acknowledged without authorization, and an unproven or
// unevidenced acknowledgment is reported as not settled so the delivery stays
// recoverable.
func (d deliveryCoordinator) Acknowledge(
	ctx context.Context, msgID string,
) (processing.Settlement, error) {
	if err := d.checkMessageID(msgID); err != nil {
		return processing.Settlement{}, err
	}
	ctx = withSettlementFence(ctx, d.consumer.settlementFence)
	state, err := d.backend.InvocationState(
		ctx, d.message, d.consumer.log)
	if err != nil {
		return processing.Settlement{}, err
	}
	// A terminal delivery that never reached a handler (a confirmed tombstone) or
	// that matched nothing has no invocation marker. Claiming the one-time
	// classification here records that the logical event was examined exactly
	// once, which is the evidence authorization requires for an otherwise empty
	// record. On a delivery a handler already classified this is an idempotent
	// no-op, and it never makes non-terminal invocation state authorizable.
	if _, err := state.ClaimClassification(); err != nil {
		return processing.Settlement{}, err
	}
	authorized, err := d.backend.AuthorizeSettlement(
		ctx, d.message, d.consumer.log, d.consumer.dlqStore, nil)
	if err != nil {
		if uncovered, ok := asUncoveredExhaustions(err); ok {
			return processing.Settlement{
				Disposition:          delivery.Pending,
				UncoveredExhaustions: uncovered,
			}, nil
		}
		return processing.Settlement{}, err
	}
	if !authorized {
		return processing.Settlement{Disposition: delivery.Unknown}, nil
	}
	result, err := d.backend.SettleDelivery(
		ctx, d.message, d.consumer.dlqStore)
	return settlementResult(result, err)
}

// DeadLetter persists the required dead-letter rows through the same durable
// authorization path that a terminal settlement uses, then acknowledges the
// source. It claims the delivery's one-time classification before building rows:
// a pre-handler failure (a malformed or oversized envelope) has no invocation
// marker, and authorization requires that empty record to carry either
// classification or schedule-rejection evidence. The claim is atomic and
// idempotent, so a failed row write leaves the delivery pending and a redelivery
// retries the same stable-ID rows without double-counting the event. A row that
// cannot be written leaves the source pending. The row identity and the
// delivery ID both include the delivery's resource generation, so a sequence
// reused by a recreated resource can never mark an earlier delivery's rows
// settled. Terminal handler state is never rewritten here.
func (d deliveryCoordinator) DeadLetter(
	ctx context.Context,
	msg delivery.Message,
	reason error,
	deliveries int64,
	replayPayload []byte,
) processing.Settlement {
	state, err := d.backend.InvocationState(ctx, d.message, d.consumer.log)
	if err != nil {
		d.consumer.log.Error(
			"NATS delivery: invocation state unavailable for dead letter; leaving pending",
			"delivery", d.message.Identity.String(),
			"delivery_attempt", deliveries,
			"error", redactedError(err),
		)
		return processing.Settlement{Disposition: delivery.Unknown}
	}
	if _, err := state.ClaimClassification(); err != nil {
		d.consumer.log.Error(
			"NATS delivery: dead-letter classification claim failed; leaving pending",
			"delivery", d.message.Identity.String(),
			"delivery_attempt", deliveries,
			"error", redactedError(err),
		)
		return processing.Settlement{Disposition: delivery.Unknown}
	}
	entries, err := d.deadLetterEntries(state, msg, reason, deliveries, replayPayload)
	if err != nil {
		d.consumer.log.Error(
			"NATS delivery: dead-letter rows not prepared; leaving pending",
			"delivery", d.message.Identity.String(),
			"delivery_attempt", deliveries,
			"error", redactedError(err),
		)
		return processing.Settlement{Disposition: delivery.Unknown}
	}
	return d.settleDeadLetter(ctx, entries, deliveries)
}

func (d deliveryCoordinator) DeadLetterSchedule(
	ctx context.Context,
	msgID string,
	occ schedule.Occurrence,
	rawValue string,
	reason error,
	deliveries int64,
	replayPayload []byte,
) {
	if err := d.checkMessageID(msgID); err != nil {
		d.consumer.log.Error(
			"NATS delivery: schedule dead letter refused",
			"delivery", d.message.Identity.String(),
			"error", err,
		)
		return
	}
	_ = d.DeadLetter(ctx, scheduleDeadLetterMessage(msgID, occ, rawValue),
		reason, deliveries, replayPayload)
}

// ClearMissing is unreachable for this transport: an acquired NATS message
// always carries its body, so the shared path never observes a missing source
// body. It is implemented as an explicit no-op rather than an acknowledgment.
func (d deliveryCoordinator) ClearMissing(
	_ context.Context, msg delivery.Message,
) {
	d.consumer.log.Debug("NATS delivery: bodyless source reference ignored",
		"delivery", msg.ID)
}

func (d deliveryCoordinator) settleDeadLetter(
	ctx context.Context, entries []dlq.Entry, deliveries int64,
) processing.Settlement {
	ctx = withSettlementFence(ctx, d.consumer.settlementFence)
	authorized, err := d.backend.AuthorizeSettlement(
		ctx, d.message, d.consumer.log, d.consumer.dlqStore, entries)
	if err != nil {
		if uncovered, ok := asUncoveredExhaustions(err); ok {
			return processing.Settlement{
				Disposition:          delivery.Pending,
				UncoveredExhaustions: uncovered,
			}
		}
		d.consumer.log.Error(
			"NATS delivery: dead-letter authorization failed; leaving pending",
			"delivery", d.message.Identity.String(),
			"delivery_attempt", deliveries,
			"error", redactedError(err),
		)
		return processing.Settlement{Disposition: delivery.Unknown}
	}
	if !authorized {
		return processing.Settlement{Disposition: delivery.Unknown}
	}
	result, err := d.backend.SettleDelivery(
		ctx, d.message, d.consumer.dlqStore)
	if err != nil {
		d.consumer.log.Error(
			"NATS delivery: dead-letter settlement unproven; leaving pending",
			"delivery", d.message.Identity.String(),
			"delivery_attempt", deliveries,
			"error", redactedError(err),
		)
		return processing.Settlement{Disposition: delivery.Unknown}
	}
	if !result.Acknowledged || result.Evidence == SettlementEvidenceNone {
		d.consumer.log.Warn(
			"NATS delivery: dead-letter settlement is not evidenced",
			"delivery", d.message.Identity.String(),
			"delivery_attempt", deliveries,
		)
	}
	settled, _ := settlementResult(result, nil)
	return settled
}

func (d deliveryCoordinator) checkMessageID(msgID string) error {
	if identity := d.message.Identity.String(); msgID != identity {
		return fmt.Errorf(
			"nats: coordinator message ID %q does not match delivery %s",
			msgID, identity)
	}
	return nil
}

func (d deliveryCoordinator) deadLetterEntries(
	state State,
	msg delivery.Message,
	reason error,
	deliveries int64,
	replayPayload []byte,
) ([]dlq.Entry, error) {
	identity := d.message.Identity
	deliveryID := dlq.NewDeliveryID(identity.Stream, identity.Consumer, identity.String())
	event := processing.RawValue(msg)
	if errors.Is(reason, processing.ErrEventOversized) {
		if oversize, ok := errors.AsType[*processing.EventOversizedError](reason); ok {
			event = processing.OversizedEventSummary(oversize.Bytes, oversize.MaxBytes)
		}
	}
	specs := deadLetterSpecs(reason)
	timestamp := time.Now().UTC().Format(time.RFC3339)
	entries := make([]dlq.Entry, 0, len(specs))
	for _, spec := range specs {
		trace := ""
		if spec.invocation != "" {
			trace = state.TraceReference(spec.invocation)
		}
		entries = append(entries, dlq.Entry{
			ID:              dlq.NewIDForDelivery(deliveryID, spec.invocation),
			Source:          identity.Stream,
			SourceGroup:     identity.Consumer,
			SourceMessageID: identity.String(),
			DeliveryID:      deliveryID,
			Consumer:        identity.Consumer,
			Event:           event,
			ReplayPayload:   replayPayload,
			Reason:          spec.reason,
			App:             spec.app,
			Handler:         spec.handler,
			Deliveries:      deliveries,
			HandlerAttempts: spec.attempts,
			Trace:           trace,
			Timestamp:       timestamp,
		})
	}
	return entries, nil
}

// deadLetterSpec is one dead-letter row to write: exactly one exhausted
// invocation, or the placeholder for a delivery with no handler attribution.
type deadLetterSpec struct {
	app        string
	handler    string
	attempts   int
	reason     string
	invocation string
}

// deadLetterSpecs expands the runner's terminal exhaustion signal into one row
// per exhausted invocation. The placeholder path (a failure with no typed
// invocation metadata) carries dlq.NoHandler and an explicit zero attempt count,
// never a fabricated one from the broker delivery count.
func deadLetterSpecs(reason error) []deadLetterSpec {
	var exhausted *invocation.HandlerExhaustedError
	if errors.As(reason, &exhausted) {
		specs := make([]deadLetterSpec, 0, len(exhausted.Invocations))
		seen := make(map[string]bool, len(exhausted.Invocations))
		for _, iv := range exhausted.Invocations {
			if iv.Attempts < 1 || iv.App == "" || iv.Handler == "" {
				continue
			}
			if seen[iv.Invocation()] {
				continue
			}
			seen[iv.Invocation()] = true
			specs = append(specs, deadLetterSpec{
				app:        iv.App,
				handler:    iv.Handler,
				attempts:   iv.Attempts,
				reason:     invocation.ErrInvocationExhausted.Error() + ": " + iv.Reason(),
				invocation: iv.Invocation(),
			})
		}
		if len(specs) > 0 {
			return specs
		}
	}
	return []deadLetterSpec{{
		app:     dlq.NoHandler,
		handler: dlq.NoHandler,
		reason:  reason.Error(),
	}}
}

func scheduleDeadLetterMessage(
	msgID string, occ schedule.Occurrence, rawValue string,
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

func settlementResult(
	result Settlement, err error,
) (processing.Settlement, error) {
	if err != nil {
		return processing.Settlement{}, err
	}
	if !result.Acknowledged || result.Evidence == SettlementEvidenceNone {
		return processing.Settlement{Disposition: delivery.Unknown}, nil
	}
	return processing.Settlement{
		Settled:     true,
		Disposition: delivery.Settled,
	}, nil
}

func attemptNumber(attempt uint64) int64 {
	if attempt > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(attempt)
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		delay = time.Millisecond
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
