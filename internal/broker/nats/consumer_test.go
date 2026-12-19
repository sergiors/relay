package nats

import (
	"bytes"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"relay/internal/delivery"
)

func TestBoundedFetchLimit(t *testing.T) {
	for _, tc := range []struct {
		limit, max, want int
	}{
		{0, 4, 4}, {-1, 4, 4}, {2, 4, 2}, {9, 4, 4},
	} {
		if got := boundedFetchLimit(tc.limit, tc.max); got != tc.want {
			t.Errorf("boundedFetchLimit(%d, %d) = %d, want %d", tc.limit, tc.max, got, tc.want)
		}
	}
}

func TestNoteFailureLogsInitialFailureOnceWithRedactedError(t *testing.T) {
	var output bytes.Buffer
	consumer := newConsumer(nil, ConsumerConfig{
		Log: slog.New(slog.NewTextHandler(&output, nil)),
	})
	consumer.noteFailure("nats: fetch failed", errors.New("nats://user:secret@example.test unavailable"))
	consumer.noteFailure("nats: fetch failed", errors.New("repeated failure"))
	if got := strings.Count(output.String(), "NATS consumer readiness lost"); got != 1 {
		t.Fatalf("readiness failure logs = %d, want 1; output: %s", got, output.String())
	}
	if strings.Contains(output.String(), "secret") {
		t.Fatalf("log contains URI credentials: %s", output.String())
	}
}

func TestTransportMessageDeliveryMessage(t *testing.T) {
	generation := ResourceGeneration{
		StreamCreatedNanos: 1700000000000000001, ConsumerCreatedNanos: 2,
	}
	m := TransportMessage{
		Identity: MessageIdentity{
			Stream: "events", Consumer: "workers", Sequence: 5,
			Generation: generation,
		},
		Payload: []byte(`{"ok":true}`),
		Headers: map[string][]string{
			"Format": {"raw"}, "Traceparent": {"trace"}, "Tracestate": {"state"}, "Baggage": {"bag"},
		},
	}
	got := m.DeliveryMessage()
	want := delivery.Message{
		ID:     `"events":"workers":1700000000000000001:2:5`,
		Body:   delivery.BodyPresent,
		Value:  delivery.Field{State: delivery.FieldString, Text: `{"ok":true}`},
		Format: delivery.Field{State: delivery.FieldString, Text: "raw"},
		TraceCarrier: map[string]string{
			"traceparent": "trace", "tracestate": "state", "baggage": "bag",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DeliveryMessage() = %+v, want %+v", got, want)
	}
	if m.Identity.Sequence != 5 {
		t.Fatal("neutral conversion changed transport identity")
	}
}
