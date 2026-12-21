package nats

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
	"relay/internal/schedule"
)

// SchedulePublisher publishes schedule occurrences to the configured stream,
// using the stable occurrence identity as the JetStream message ID. The server's
// duplicate window makes a repeat publication a clean duplicate instead of a
// second stored occurrence.
type SchedulePublisher struct {
	js      jetstream.JetStream
	subject string
	stream  string
	log     *slog.Logger
	metrics *metrics.Registry
}

// NewPublisherForStream constructs a publisher that verifies JetStream's
// acknowledgment names the configured destination stream.
func NewPublisherForStream(
	js jetstream.JetStream, stream, subject string, logger *slog.Logger, reg *metrics.Registry,
) *SchedulePublisher {
	p := NewPublisher(js, subject, logger, reg)
	p.stream = stream
	return p
}

// NewPublisher constructs a publisher over the backend's shared JetStream
// context. It does not own the connection.
func NewPublisher(
	js jetstream.JetStream,
	subject string,
	logger *slog.Logger,
	reg *metrics.Registry,
) *SchedulePublisher {
	if logger == nil {
		panic("nats: publisher logger is required")
	}
	return &SchedulePublisher{
		js:      js,
		subject: subject,
		log:     logger,
		metrics: reg,
	}
}

func (p *SchedulePublisher) publishOptions(id string) []jetstream.PublishOpt {
	opts := make([]jetstream.PublishOpt, 0, 2)
	if p.stream != "" {
		opts = append(opts, jetstream.WithExpectStream(p.stream))
	}
	return append(opts, jetstream.WithMsgID(id))
}

// PublishOccurrence publishes one occurrence if the configured duplicate window
// no longer holds its message ID. It reports a server-reported duplicate as
// (false, nil), matching the broker-neutral publish-if-new contract.
//
// The window is bounded (DefaultDuplicateWindow unless configured otherwise),
// not permanent: a re-publish after expiry is stored again. This is why the
// package does not claim the Redis backend's 14-day dedup-marker semantics as a
// permanent publish-once guarantee.
func (p *SchedulePublisher) PublishOccurrence(
	ctx context.Context, o schedule.Occurrence,
) (published bool, err error) {
	ctx, span := tracing.Start(ctx, "schedule.publish.attempt",
		trace.WithAttributes(
			attribute.String("relay.app", o.App),
			attribute.String("relay.schedule", o.Schedule),
			attribute.String("relay.handler", o.Handler),
		),
	)
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	id := o.ID()
	envelope, err := o.Envelope()
	if err != nil {
		p.metrics.Inc(metrics.MetricSchedulePublishFailures)
		p.log.Warn("Schedule: publish failed",
			"app", o.App,
			"schedule", o.Schedule,
			"handler", o.Handler,
			"occurrence_id", id,
			"reason", err,
		)
		return false, fmt.Errorf("schedule publish: marshal envelope: %w", err)
	}

	msg := natsio.NewMsg(p.subject)
	msg.Data = envelope
	msg.Header = natsio.Header{}
	carrier := tracing.CarrierFromContext(ctx)
	for _, key := range []string{
		tracing.TraceparentKey, tracing.TracestateKey, tracing.BaggageKey,
	} {
		if value := carrier[key]; value != "" {
			msg.Header.Set(key, value)
		}
	}

	opts := p.publishOptions(id)
	ack, err := p.js.PublishMsg(ctx, msg, opts...)
	if err != nil {
		p.metrics.Inc(metrics.MetricSchedulePublishFailures)
		p.log.Warn("Schedule: publish failed",
			"app", o.App,
			"schedule", o.Schedule,
			"handler", o.Handler,
			"occurrence_id", id,
			"reason", redactedError(err),
		)
		return false, fmt.Errorf("schedule publish: %w", redactedError(err))
	}
	if p.stream != "" && ack.Stream != p.stream {
		err = fmt.Errorf("schedule publish acknowledged by stream %q, expected %q", ack.Stream, p.stream)
		p.metrics.Inc(metrics.MetricSchedulePublishFailures)
		return false, err
	}

	if ack.Duplicate {
		p.metrics.Inc(metrics.MetricScheduleOccurrencesDuplicate)
		p.log.Debug("Schedule: occurrence already published",
			"app", o.App,
			"schedule", o.Schedule,
			"handler", o.Handler,
			"occurrence_id", id,
		)
		return false, nil
	}

	p.metrics.Inc(metrics.MetricScheduleOccurrencesPublished)
	p.log.Debug("Schedule: occurrence published",
		"app", o.App,
		"schedule", o.Schedule,
		"handler", o.Handler,
		"scheduled_at", o.ScheduledAt.UTC().Format(time.RFC3339),
		"occurrence_id", id,
	)
	return true, nil
}
