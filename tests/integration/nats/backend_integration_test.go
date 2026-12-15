//go:build integration && nats

package nats_test

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	brokernats "relay/internal/broker/nats"
	"relay/internal/observability/tracing"
	"relay/internal/testutil"
)

func TestBackendAcquiresWithoutSettlingWorkload(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	payload := `{"hello":"world"}`
	h.publish(payload)

	consumer := h.backend.NewConsumer(brokernats.ConsumerConfig{})
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	messages, err := consumer.Acquire(ctx, 1)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(messages) != 1 || string(messages[0].Payload) != payload {
		t.Fatalf("Acquire = %+v, want one unchanged payload", messages)
	}
	if got := messages[0].Identity; got.Stream != h.stream || got.Consumer != h.group || got.Sequence == 0 {
		t.Fatalf("Identity = %+v, want scoped stream/consumer identity", got)
	}
	if messages[0].DeliveryAttempt != 1 {
		t.Fatalf("DeliveryAttempt = %d, want first delivery", messages[0].DeliveryAttempt)
	}
	if !consumer.Healthy() {
		t.Fatal("consumer is not healthy after acquisition")
	}
	testutil.WaitFor(t, operationTimeout, "workload message to remain pending", func() bool {
		return h.consumerInfo().NumAckPending == 1
	})
}

func TestBackendRedeliveryPreservesIdentityAndIncrementsAttempt(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	h.publish(`{"redeliver":true}`)
	consumer := h.backend.NewConsumer(brokernats.ConsumerConfig{})
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	first, err := consumer.Acquire(ctx, 1)
	if err != nil || len(first) != 1 {
		t.Fatalf("first Acquire = %d messages, %v", len(first), err)
	}
	var redelivered []brokernats.TransportMessage
	for len(redelivered) == 0 && ctx.Err() == nil {
		redelivered, err = consumer.Acquire(ctx, 1)
		if err != nil {
			t.Fatalf("redelivery Acquire: %v", err)
		}
	}
	if len(redelivered) != 1 {
		t.Fatal("message was not redelivered")
	}
	if redelivered[0].Identity != first[0].Identity {
		t.Fatalf("redelivery identity = %+v, first identity = %+v", redelivered[0].Identity, first[0].Identity)
	}
	if redelivered[0].DeliveryAttempt <= first[0].DeliveryAttempt {
		t.Fatalf("redelivery attempt = %d, first attempt = %d", redelivered[0].DeliveryAttempt, first[0].DeliveryAttempt)
	}
	testutil.WaitFor(t, operationTimeout, "redelivery to remain pending", func() bool {
		return h.consumerInfo().NumAckPending == 1
	})
}

func TestBackendEventPublisher(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	payload := []byte(`{"published":"event"}`)
	headers := map[string][]string{"X-Test": {"value"}}
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := h.backend.PublishEvent(ctx, payload, headers); err != nil {
		t.Fatalf("PublishEvent: %v", err)
	}

	consumer := h.backend.NewConsumer(brokernats.ConsumerConfig{})
	messages, err := consumer.Acquire(ctx, 1)
	if err != nil {
		t.Fatalf("Acquire published event: %v", err)
	}
	if len(messages) != 1 || string(messages[0].Payload) != string(payload) {
		t.Fatalf("acquired = %+v, want published payload", messages)
	}
	if got := messages[0].Headers["X-Test"]; len(got) != 1 || got[0] != "value" {
		t.Fatalf("headers = %v, want X-Test: value", messages[0].Headers)
	}
}

func TestBackendEventPublisherPropagatesTraceContextWithoutOverwritingHeaders(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	previousPropagator := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))
	t.Cleanup(func() { otel.SetTextMapPropagator(previousPropagator) })
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled,
	})
	ctx = trace.ContextWithSpanContext(ctx, spanContext)
	headers := map[string][]string{
		"X-Test":              {"value"},
		tracing.TracestateKey: {"provided-state"},
	}
	if err := h.backend.PublishEvent(ctx, []byte(`{"traced":true}`), headers); err != nil {
		t.Fatalf("PublishEvent: %v", err)
	}
	messages, err := h.backend.NewConsumer(brokernats.ConsumerConfig{}).Acquire(ctx, 1)
	if err != nil || len(messages) != 1 {
		t.Fatalf("Acquire = %d messages, %v", len(messages), err)
	}
	got := messages[0].Headers
	wantTraceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if values := got[tracing.TraceparentKey]; len(values) != 1 || values[0] != wantTraceparent {
		t.Fatalf("traceparent = %v, want propagated W3C value", values)
	}
	if values := got[tracing.TracestateKey]; len(values) != 1 || values[0] != "provided-state" {
		t.Fatalf("tracestate = %v, want provided value", values)
	}
}

func TestBackendEnsureGroupValidatesSubject(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	second, err := brokernats.Open(brokernats.Config{
		URI:      h.config.URI,
		NodeID:   uniqueName(t, "node"),
		Stream:   h.stream,
		Subject:  uniqueName(t, "other.subject"),
		Consumer: uniqueName(t, "other_workers"),
	}, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("open second backend: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := second.EnsureGroup(ctx); err == nil {
		t.Fatal("EnsureGroup accepted a stream that does not cover its configured subject")
	}
}

func TestBackendEnsureGroupRejectsIncompatibleStream(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		t.Fatalf("delete provisioned stream: %v", err)
	}
	if _, err := h.admin.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: h.stream, Subjects: []string{h.subject}, Retention: jetstream.WorkQueuePolicy,
		Storage: jetstream.FileStorage, Duplicates: h.config.DuplicateWindow,
		MaxMsgs: 100, MaxBytes: -1, MaxAge: 0, MaxMsgsPerSubject: -1,
		Discard: jetstream.DiscardNew,
	}); err != nil {
		t.Fatalf("create incompatible stream: %v", err)
	}
	if err := h.backend.EnsureGroup(ctx); err == nil {
		t.Fatal("EnsureGroup accepted stream with finite message limit")
	}
}

func TestBackendEnsureGroupRejectsIncompatibleConsumer(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		t.Fatalf("delete provisioned stream: %v", err)
	}
	stream, err := h.admin.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: h.stream, Subjects: []string{h.subject}, Retention: jetstream.WorkQueuePolicy,
		Storage: jetstream.FileStorage, Duplicates: h.config.DuplicateWindow,
		MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, MaxMsgsPerSubject: -1,
		Discard: jetstream.DiscardNew,
	})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	if _, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: h.group, AckPolicy: jetstream.AckExplicitPolicy, AckWait: 2 * h.config.AckWait,
		MaxDeliver: -1, MaxAckPending: brokernats.DefaultMaxAckPending - 1,
		FilterSubject: h.subject, ReplayPolicy: jetstream.ReplayInstantPolicy,
	}); err != nil {
		t.Fatalf("create consumer with incompatible ack wait: %v", err)
	}
	if err := h.backend.EnsureGroup(ctx); err == nil {
		t.Fatal("EnsureGroup accepted consumer with incompatible ack wait")
	}
}

// TestBackendEnsureGroupRefusesMissingStream proves the stream is externally
// provisioned: with no stream present, EnsureGroup fails instead of creating
// one, and the failed call leaves no stream or consumer behind.
func TestBackendEnsureGroupRefusesMissingStream(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	// Removing the provisioned stream also removes its durable consumer.
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		t.Fatalf("delete provisioned stream: %v", err)
	}
	err := h.backend.EnsureGroup(ctx)
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatalf("EnsureGroup error = %v, want ErrStreamNotFound", err)
	}
	if _, err := h.admin.js.Stream(ctx, h.stream); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatalf(
			"stream lookup after the failed EnsureGroup = %v, want "+
				"ErrStreamNotFound: nothing may be created", err)
	}
}

// TestBackendEnsureGroupRefusesMissingConsumer proves the durable consumer is
// externally provisioned too: with the stream present but the consumer absent,
// EnsureGroup fails instead of creating it, the stream stays untouched, and
// the failed call creates nothing.
func TestBackendEnsureGroupRefusesMissingConsumer(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	stream, err := h.admin.js.Stream(ctx, h.stream)
	if err != nil {
		t.Fatalf("stream lookup: %v", err)
	}
	if err := stream.DeleteConsumer(ctx, h.group); err != nil {
		t.Fatalf("delete provisioned consumer: %v", err)
	}
	err = h.backend.EnsureGroup(ctx)
	if !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatalf("EnsureGroup error = %v, want ErrConsumerNotFound", err)
	}
	if _, err := stream.Consumer(ctx, h.group); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatalf(
			"consumer lookup after the failed EnsureGroup = %v, want "+
				"ErrConsumerNotFound: nothing may be created", err)
	}
	if _, err := h.admin.js.Stream(ctx, h.stream); err != nil {
		t.Fatalf("stream must remain after the failed EnsureGroup: %v", err)
	}
}

func TestBackendInspectorFailsClosed(t *testing.T) {
	h := newHarness(t, nil)
	_, err := h.backend.NewDeliveryInspector().Inspect(
		t.Context(), h.stream, h.group, "1",
	)
	if !errors.Is(err, brokernats.ErrSettlementInspectionUnsupported) {
		t.Fatalf("Inspect error = %v, want ErrSettlementInspectionUnsupported", err)
	}
}

func TestBackendReadinessAfterAcquisition(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	h.publish(`{}`)
	consumer := h.backend.NewConsumer(brokernats.ConsumerConfig{})
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := consumer.Acquire(ctx, 1); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if ready, reason := consumer.ReadinessReason(); !ready {
		t.Fatalf("ReadinessReason = false (%q)", reason)
	}
}
