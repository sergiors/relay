//go:build integration && nats

package nats_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestExplicitAckRedeliveryAndLateAck pins deterministic redelivery behavior
// on a single connection: an unacknowledged pull delivery is redelivered after
// AckWait, and acknowledging the original (now late) delivery settles the
// message so no further redelivery occurs.
func TestExplicitAckRedeliveryAndLateAck(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	const ackWait = 400 * time.Millisecond
	name := uniqueName(t, "redeliver")
	subject := "relay.it." + name + ".events"
	streamName := name + "-stream"
	durable := name + "-durable"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{subject},
		Storage:  jetstream.FileStorage,
	})
	cons := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    5,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	ack := publish(t, js, subject, []byte("redeliver-me"))
	if ack.Sequence != 1 {
		t.Fatalf("publish sequence = %d, want 1", ack.Sequence)
	}

	first := fetchOne(t, cons, 2*time.Second)
	firstMeta := messageMetadata(t, first)
	if firstMeta.Sequence.Stream != 1 || firstMeta.Sequence.Consumer != 1 {
		t.Fatalf("first metadata sequence = stream %d consumer %d, want 1/1",
			firstMeta.Sequence.Stream, firstMeta.Sequence.Consumer)
	}
	if firstMeta.NumDelivered != 1 {
		t.Fatalf("first delivery count = %d, want 1", firstMeta.NumDelivered)
	}

	// Do not acknowledge: the next pull request receives the message again
	// once AckWait expires. The stream sequence pins the message identity while
	// the consumer sequence advances with each delivery.
	redelivered := fetchOne(t, cons, 5*time.Second)
	redeliveredMeta := messageMetadata(t, redelivered)
	if redeliveredMeta.Sequence.Stream != firstMeta.Sequence.Stream {
		t.Fatalf("redelivery stream sequence = %d, want %d",
			redeliveredMeta.Sequence.Stream, firstMeta.Sequence.Stream)
	}
	if redeliveredMeta.Sequence.Consumer != firstMeta.Sequence.Consumer+1 {
		t.Fatalf("redelivery consumer sequence = %d, want %d",
			redeliveredMeta.Sequence.Consumer, firstMeta.Sequence.Consumer+1)
	}
	if redeliveredMeta.NumDelivered != 2 {
		t.Fatalf("redelivery count = %d, want 2", redeliveredMeta.NumDelivered)
	}

	pending := consumerInfo(t, cons)
	if pending.NumAckPending != 1 || pending.NumRedelivered != 1 {
		t.Fatalf("before late ack: ack pending = %d redelivered = %d, want 1/1",
			pending.NumAckPending, pending.NumRedelivered)
	}
	if pending.AckFloor.Stream != 0 || pending.AckFloor.Consumer != 0 {
		t.Fatalf("before late ack: ack floor = stream %d consumer %d, want 0/0",
			pending.AckFloor.Stream, pending.AckFloor.Consumer)
	}

	// Acknowledge the original delivery handle. A late ack still settles the
	// message even though the consumer has already redelivered it.
	ctx, cancel := operationContext(t)
	if err := first.DoubleAck(ctx); err != nil {
		cancel()
		t.Fatalf("late ack original delivery: %v", err)
	}
	cancel()
	settled := consumerInfo(t, cons)
	if settled.NumAckPending != 0 || settled.NumPending != 0 {
		t.Fatalf("after late ack: ack pending = %d pending = %d, want 0/0",
			settled.NumAckPending, settled.NumPending)
	}
	if settled.AckFloor.Stream != 1 || settled.AckFloor.Consumer != 2 {
		t.Fatalf("after late ack: ack floor = stream %d consumer %d, want 1/2",
			settled.AckFloor.Stream, settled.AckFloor.Consumer)
	}

	// The settled message must not be redelivered again.
	assertNoDelivery(t, cons, 750*time.Millisecond)
}
