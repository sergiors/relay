//go:build integration && nats

package nats_test

import (
	"context"
	"strings"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/observability/tracing"
	"relay/internal/testutil"
)

func TestBackendAcquiresWithoutSettlingWorkload(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	payload := `{"hello":"world"}`
	h.publish(payload)

	consumer := newTransportConsumer(t, h.backend, broker.ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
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
	consumer := newTransportConsumer(t, h.backend, broker.ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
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

	consumer := newTransportConsumer(t, h.backend, broker.ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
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
	messages, err := newTransportConsumer(
		t, h.backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(),
		}).Acquire(ctx, 1)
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

// TestBackendEnsureGroupRejectsIncompatibleStream proves an existing stream
// whose retention, limits, or discard policy could evict unresolved work is
// rejected and left untouched: only a stream Relay can safely bound passes.
func TestBackendEnsureGroupRejectsIncompatibleStream(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		t.Fatalf("delete provisioned stream: %v", err)
	}
	if _, err := h.admin.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: h.stream, Subjects: []string{h.subject},
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage,
		MaxMsgs: 100, MaxBytes: -1, MaxAge: 0, MaxMsgsPerSubject: -1,
		Discard: jetstream.DiscardOld,
	}); err != nil {
		t.Fatalf("create incompatible stream: %v", err)
	}
	if err := h.backend.EnsureGroup(ctx); err == nil {
		t.Fatal("EnsureGroup accepted an incompatible stream")
	} else if !strings.Contains(err.Error(), "incompatible") {
		t.Fatalf("EnsureGroup error = %v, want an incompatible-stream rejection", err)
	}
	info := h.streamInfo()
	if info.Config.Retention != jetstream.LimitsPolicy ||
		info.Config.MaxMsgs != 100 ||
		info.Config.Discard != jetstream.DiscardOld {
		t.Fatalf("failed EnsureGroup modified the existing stream: %+v", info.Config)
	}
}

// TestBackendEnsureGroupAcceptsExistingStreamWithFiniteLimits proves an
// operator-provisioned WorkQueue/File stream with finite message, byte, and
// per-subject limits is accepted untouched: under DiscardNew a full stream
// refuses new publications instead of evicting unresolved work, so capacity
// limits alone give EnsureGroup no reason to reject the stream.
func TestBackendEnsureGroupAcceptsExistingStreamWithFiniteLimits(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		t.Fatalf("delete provisioned stream: %v", err)
	}
	const (
		maxMsgs           = 1000
		maxBytes          = 8 << 20
		maxMsgsPerSubject = 100
	)
	if _, err := h.admin.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: h.stream, Subjects: []string{h.subject},
		Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
		MaxMsgs: maxMsgs, MaxBytes: maxBytes, MaxAge: 0,
		MaxMsgsPerSubject: maxMsgsPerSubject,
		Discard:           jetstream.DiscardNew,
		Duplicates:        h.config.DuplicateWindow,
	}); err != nil {
		t.Fatalf("create stream with finite limits: %v", err)
	}
	created := h.streamInfo().Created
	if err := h.backend.EnsureGroup(ctx); err != nil {
		t.Fatalf(
			"EnsureGroup rejected existing stream with finite "+
				"DiscardNew limits: %v", err)
	}
	info := h.streamInfo()
	cfg := info.Config
	if cfg.Retention != jetstream.WorkQueuePolicy ||
		cfg.Storage != jetstream.FileStorage ||
		cfg.MaxMsgs != maxMsgs ||
		cfg.MaxBytes != maxBytes ||
		cfg.MaxAge != 0 ||
		cfg.MaxMsgsPerSubject != maxMsgsPerSubject ||
		cfg.Discard != jetstream.DiscardNew {
		t.Fatalf("EnsureGroup modified the existing stream: %+v", cfg)
	}
	if !info.Created.Equal(created) {
		t.Fatalf("EnsureGroup recreated the existing stream: created %v, want %v",
			info.Created, created)
	}
}

func TestBackendEnsureGroupPreservesExistingConsumer(t *testing.T) {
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
	if _, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: h.group, AckPolicy: jetstream.AckExplicitPolicy, AckWait: h.config.AckWait,
		MaxDeliver: -1, MaxAckPending: brokernats.DefaultMaxAckPending - 1,
		FilterSubject: h.subject, ReplayPolicy: jetstream.ReplayInstantPolicy,
	}); err != nil {
		t.Fatalf("create operator-defined consumer: %v", err)
	}
	if err := h.backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup rejected operator-defined consumer: %v", err)
	}
	if got := h.consumerInfo().Config.MaxAckPending; got != brokernats.DefaultMaxAckPending-1 {
		t.Fatalf("EnsureGroup modified MaxAckPending to %d", got)
	}
}

// TestBackendEnsureGroupCreatesMissingStream proves a missing stream and durable
// consumer are created with safe defaults.
func TestBackendEnsureGroupCreatesMissingStream(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		t.Fatalf("delete provisioned stream: %v", err)
	}
	if err := h.backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	info := h.streamInfo()
	if info.Config.Retention != jetstream.WorkQueuePolicy ||
		info.Config.Storage != jetstream.FileStorage ||
		info.Config.MaxMsgs != -1 ||
		info.Config.Discard != jetstream.DiscardNew {
		t.Fatalf("created stream config = %+v, want safe defaults", info.Config)
	}
	consumer := h.consumerInfo().Config
	if consumer.AckPolicy != jetstream.AckExplicitPolicy ||
		consumer.MaxDeliver != -1 ||
		consumer.MaxAckPending != brokernats.DefaultMaxAckPending ||
		consumer.FilterSubject != h.subject {
		t.Fatalf("created consumer config = %+v, want safe defaults", consumer)
	}
}

// TestBackendEnsureGroupCreatesMissingConsumer proves a missing consumer is
// created on an existing stream without modifying the stream.
func TestBackendEnsureGroupCreatesMissingConsumer(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	stream, err := h.admin.js.Stream(ctx, h.stream)
	if err != nil {
		t.Fatalf("stream lookup: %v", err)
	}
	before := h.streamInfo().Config
	if err := stream.DeleteConsumer(ctx, h.group); err != nil {
		t.Fatalf("delete provisioned consumer: %v", err)
	}
	if err := h.backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	if _, err := stream.Consumer(ctx, h.group); err != nil {
		t.Fatalf("consumer was not created: %v", err)
	}
	if after := h.streamInfo().Config; after.MaxMsgs != before.MaxMsgs || after.Retention != before.Retention {
		t.Fatalf("EnsureGroup modified the existing stream: %+v -> %+v", before, after)
	}
}

func TestBackendReadinessAfterAcquisition(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	h.publish(`{}`)
	consumer := newTransportConsumer(t, h.backend, broker.ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := consumer.Acquire(ctx, 1); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if ready, reason := consumer.ReadinessReason(); !ready {
		t.Fatalf("ReadinessReason = false (%q)", reason)
	}
}
