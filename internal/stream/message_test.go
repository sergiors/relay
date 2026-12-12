//go:build !integration && !e2e

package stream

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"relay/internal/delivery"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
)

// neutralPresentMessage is one present body with no extracted payload field.
func neutralPresentMessage(id string) delivery.Message {
	return delivery.Message{ID: id, Body: delivery.BodyPresent}
}

// neutralValueMessage is one present body carrying a string payload.
func neutralValueMessage(id, value string) delivery.Message {
	msg := neutralPresentMessage(id)
	msg.Value = delivery.Field{State: delivery.FieldString, Text: value}
	return msg
}

// neutralFormattedMessage is one present body carrying a string payload and
// optional format.
func neutralFormattedMessage(id, value, format string) delivery.Message {
	msg := neutralValueMessage(id, value)
	msg.Format = delivery.Field{State: delivery.FieldString, Text: format}
	return msg
}

// TestDeliveryFromRedisMapsTypedFields pins the translation boundary: the Redis
// adapter extracts the fields Relay interprets and maps each to an explicit
// present/missing/malformed state. A nil Values map (a PEL entry whose body was
// trimmed or deleted) is a missing body, while an empty but present map is a
// present body whose payload field is missing.
func TestDeliveryFromRedisMapsTypedFields(t *testing.T) {
	missing := deliveryFromRedis(redis.XMessage{ID: "1-0"})
	if missing.ID != "1-0" {
		t.Fatalf("ID = %q, want 1-0", missing.ID)
	}
	if missing.Body != delivery.BodyMissing {
		t.Fatalf("missing body = %v, want BodyMissing", missing.Body)
	}
	if missing.Value.State != delivery.FieldMissing || missing.Format.State != delivery.FieldMissing {
		t.Fatalf("missing body fields = %+v/%+v, want both missing", missing.Value, missing.Format)
	}
	if missing.TraceCarrier != nil {
		t.Fatalf("missing body trace carrier = %v, want nil", missing.TraceCarrier)
	}

	empty := deliveryFromRedis(redis.XMessage{ID: "2-0", Values: map[string]any{}})
	if empty.Body != delivery.BodyPresent {
		t.Fatalf("empty body = %v, want BodyPresent", empty.Body)
	}
	if empty.Value.State != delivery.FieldMissing || empty.Format.State != delivery.FieldMissing {
		t.Fatalf("empty body fields = %+v/%+v, want both missing", empty.Value, empty.Format)
	}

	valued := deliveryFromRedis(redis.XMessage{ID: "3-0", Values: map[string]any{
		"value": `{"a":1}`, "format": "raw",
	}})
	if valued.Body != delivery.BodyPresent {
		t.Fatalf("valued body = %v, want BodyPresent", valued.Body)
	}
	if valued.Value.State != delivery.FieldString || valued.Value.Text != `{"a":1}` {
		t.Fatalf("value field = %+v, want the original payload", valued.Value)
	}
	if valued.Format.State != delivery.FieldString || valued.Format.Text != "raw" {
		t.Fatalf("format field = %+v, want raw", valued.Format)
	}

	malformed := deliveryFromRedis(redis.XMessage{ID: "4-0", Values: map[string]any{
		"value": 42, "format": 7,
	}})
	if malformed.Value.State != delivery.FieldMalformed {
		t.Fatalf("non-string value = %+v, want FieldMalformed", malformed.Value)
	}
	if malformed.Format.State != delivery.FieldMalformed {
		t.Fatalf("non-string format = %+v, want FieldMalformed", malformed.Format)
	}

	traced := deliveryFromRedis(redis.XMessage{ID: "5-0", Values: map[string]any{
		"value":                `{"a":1}`,
		tracing.TraceparentKey: "00-trace-span-01",
		tracing.TracestateKey:  "vendor=x",
		tracing.BaggageKey:     "tenant=acme",
		"unrecognized_header":  "ignored",
	}})
	if traced.TraceCarrier[tracing.TraceparentKey] != "00-trace-span-01" ||
		traced.TraceCarrier[tracing.TracestateKey] != "vendor=x" ||
		traced.TraceCarrier[tracing.BaggageKey] != "tenant=acme" {
		t.Fatalf("trace carrier = %v, want the flat trace headers", traced.TraceCarrier)
	}
	if _, ok := traced.TraceCarrier["unrecognized_header"]; ok {
		t.Fatalf("trace carrier = %v, want only the recognized trace headers", traced.TraceCarrier)
	}
}

// TestProcessDeliveryMissingBodyIsNotMalformed pins the neutral path's handling
// of a body-less delivery: it is surfaced as missing payload and never reaches
// the handler, while an empty but present body falls through to malformed
// handling (and is not counted as missing data).
func TestProcessDeliveryMissingBodyIsNotMalformed(t *testing.T) {
	var calls atomic.Int64
	handler := func(context.Context, string, map[string]any) error {
		calls.Add(1)
		return nil
	}

	t.Run("missing body", func(t *testing.T) {
		m := metrics.New()
		c := newMissingPayloadConsumer(t, m)
		c.processDelivery(context.Background(),
			delivery.Message{ID: "1700000000000-1", Body: delivery.BodyMissing}, 1, handler)
		if got := m.Counter(metrics.MetricMissingPayload); got != 1 {
			t.Fatalf("missing_payload_total = %d, want 1", got)
		}
	})

	t.Run("empty present body is malformed, not missing", func(t *testing.T) {
		m := metrics.New()
		c := newMissingPayloadConsumer(t, m)
		c.processDelivery(context.Background(),
			delivery.Message{ID: "1700000000000-2", Body: delivery.BodyPresent}, 1, handler)
		if got := m.Counter(metrics.MetricMissingPayload); got != 0 {
			t.Fatalf("missing_payload_total = %d, want 0 for an empty present body", got)
		}
	})

	if got := calls.Load(); got != 0 {
		t.Fatalf("handler called %d times, want 0 for missing/malformed deliveries", got)
	}
}
