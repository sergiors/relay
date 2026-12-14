//go:build integration && nats

package nats_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestDurablePullExplicitAckAndMetadata pins the core pull-consumer contract:
// a durable consumer keeps its progress across a reattached handle, only
// explicit acknowledgements advance the ack floor, and message metadata exposes
// the stream/consumer sequences and delivery count.
func TestDurablePullExplicitAckAndMetadata(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "pull")
	subject := "relay.it." + name + ".events"
	streamName := name + "-stream"
	durable := name + "-durable"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:      streamName,
		Subjects:  []string{subject},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy,
	})
	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       5 * time.Second,
		MaxDeliver:    5,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	firstAck := publish(t, js, subject, []byte("first"))
	secondAck := publish(t, js, subject, []byte("second"))
	if firstAck.Sequence != 1 || secondAck.Sequence != 2 {
		t.Fatalf("publish sequences = %d, %d; want 1, 2", firstAck.Sequence, secondAck.Sequence)
	}

	first := fetchOne(t, consumer, 5*time.Second)
	if got := string(first.Data()); got != "first" {
		t.Fatalf("first payload = %q, want %q", got, "first")
	}
	meta := messageMetadata(t, first)
	if meta.Stream != streamName || meta.Consumer != durable {
		t.Fatalf("metadata stream/consumer = %s/%s, want %s/%s",
			meta.Stream, meta.Consumer, streamName, durable)
	}
	if meta.Sequence.Stream != firstAck.Sequence || meta.Sequence.Consumer != 1 {
		t.Fatalf("first metadata sequence = stream %d consumer %d, want stream %d consumer 1",
			meta.Sequence.Stream, meta.Sequence.Consumer, firstAck.Sequence)
	}
	if meta.NumDelivered != 1 {
		t.Fatalf("first delivery count = %d, want 1", meta.NumDelivered)
	}
	if meta.Timestamp.IsZero() {
		t.Fatal("first metadata timestamp is zero")
	}
	ctx, cancel := operationContext(t)
	if err := first.DoubleAck(ctx); err != nil {
		cancel()
		t.Fatalf("ack first: %v", err)
	}
	cancel()

	// A reattached durable consumer handle must resume after the acknowledged
	// message rather than replaying it.
	reattached := getConsumer(t, stream, durable)
	second := fetchOne(t, reattached, 5*time.Second)
	if got := string(second.Data()); got != "second" {
		t.Fatalf("second payload = %q, want %q", got, "second")
	}
	meta = messageMetadata(t, second)
	if meta.Sequence.Stream != secondAck.Sequence || meta.Sequence.Consumer != 2 {
		t.Fatalf("second metadata sequence = stream %d consumer %d, want stream %d consumer 2",
			meta.Sequence.Stream, meta.Sequence.Consumer, secondAck.Sequence)
	}
	if meta.NumDelivered != 1 {
		t.Fatalf("second delivery count = %d, want 1", meta.NumDelivered)
	}
	ctx, cancel = operationContext(t)
	if err := second.DoubleAck(ctx); err != nil {
		cancel()
		t.Fatalf("ack second: %v", err)
	}
	cancel()

	info := consumerInfo(t, reattached)
	if info.NumPending != 0 || info.NumAckPending != 0 {
		t.Fatalf("consumer pending = %d ack pending = %d, want 0/0",
			info.NumPending, info.NumAckPending)
	}
	if info.AckFloor.Stream != 2 || info.AckFloor.Consumer != 2 {
		t.Fatalf("ack floor = stream %d consumer %d, want 2/2",
			info.AckFloor.Stream, info.AckFloor.Consumer)
	}
	if info.Delivered.Stream != 2 || info.Delivered.Consumer != 2 {
		t.Fatalf("delivered = stream %d consumer %d, want 2/2",
			info.Delivered.Stream, info.Delivered.Consumer)
	}

	if msgs := streamInfo(t, stream).State.Msgs; msgs != 2 {
		t.Fatalf("stream message count = %d, want 2", msgs)
	}
}
