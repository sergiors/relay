//go:build integration && nats

package nats_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestStaleAckAcrossClientsSuppressesPending pins cross-client stale-ack
// behavior on one durable pull consumer. Client A receives the first delivery,
// client B receives the redelivery after AckWait, and A then DoubleAcks its
// original delivery. The test records whether the shared consumer settles the
// message so B's pending redelivery is suppressed.
func TestStaleAckAcrossClientsSuppressesPending(t *testing.T) {
	ncA := requireNATS(t)
	jsA := requireJetStream(t, ncA)
	ncB := requireNATS(t)
	jsB := requireJetStream(t, ncB)

	const ackWait = 400 * time.Millisecond
	name := uniqueName(t, "staleack")
	subject := "relay.it." + name + ".events"
	streamName := name + "-stream"
	durable := name + "-durable"

	streamA := createStream(t, jsA, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{subject},
		Storage:  jetstream.FileStorage,
	})
	consumerA := addConsumer(t, streamA, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    5,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	ack := publish(t, jsA, subject, []byte("stale-ack"))
	if ack.Sequence != 1 {
		t.Fatalf("publish sequence = %d, want 1", ack.Sequence)
	}

	msgA := fetchOne(t, consumerA, 2*time.Second)
	metaA := messageMetadata(t, msgA)
	if metaA.Sequence.Stream != 1 || metaA.Sequence.Consumer != 1 {
		t.Fatalf("A metadata sequence = stream %d consumer %d, want 1/1",
			metaA.Sequence.Stream, metaA.Sequence.Consumer)
	}
	if metaA.NumDelivered != 1 {
		t.Fatalf("A delivery count = %d, want 1", metaA.NumDelivered)
	}

	streamB := getStream(t, jsB, streamName)
	consumerB := getConsumer(t, streamB, durable)
	msgB := fetchOne(t, consumerB, 5*time.Second)
	metaB := messageMetadata(t, msgB)
	if metaB.Sequence.Stream != metaA.Sequence.Stream {
		t.Fatalf("B stream sequence = %d, want %d",
			metaB.Sequence.Stream, metaA.Sequence.Stream)
	}
	if metaB.Sequence.Consumer != metaA.Sequence.Consumer+1 {
		t.Fatalf("B consumer sequence = %d, want %d",
			metaB.Sequence.Consumer, metaA.Sequence.Consumer+1)
	}
	if metaB.NumDelivered != 2 {
		t.Fatalf("B delivery count = %d, want 2", metaB.NumDelivered)
	}

	pending := consumerInfo(t, consumerA)
	if pending.NumAckPending != 1 || pending.NumRedelivered != 1 {
		t.Fatalf("before stale ack: ack pending = %d redelivered = %d, want 1/1",
			pending.NumAckPending, pending.NumRedelivered)
	}
	if pending.AckFloor.Stream != 0 || pending.AckFloor.Consumer != 0 {
		t.Fatalf("before stale ack: ack floor = stream %d consumer %d, want 0/0",
			pending.AckFloor.Stream, pending.AckFloor.Consumer)
	}

	// A acknowledges the original delivery after B already received the
	// redelivery. This is the stale-ack path: the ack names the consumer
	// sequence A originally saw, while B holds a newer pending delivery.
	ctx, cancel := operationContext(t)
	if err := msgA.DoubleAck(ctx); err != nil {
		cancel()
		t.Fatalf("A DoubleAck stale delivery: %v", err)
	}
	cancel()

	settled := consumerInfo(t, consumerB)
	if settled.NumAckPending != 0 || settled.NumPending != 0 {
		t.Fatalf("after stale ack: ack pending = %d pending = %d, want 0/0 (B pending suppressed)",
			settled.NumAckPending, settled.NumPending)
	}
	if settled.AckFloor.Stream != metaA.Sequence.Stream ||
		settled.AckFloor.Consumer != metaB.Sequence.Consumer {
		t.Fatalf("after stale ack: ack floor = stream %d consumer %d, want %d/%d",
			settled.AckFloor.Stream, settled.AckFloor.Consumer,
			metaA.Sequence.Stream, metaB.Sequence.Consumer)
	}
	if settled.NumRedelivered != 0 {
		t.Fatalf("after stale ack: redelivered = %d, want 0 after acknowledgement",
			settled.NumRedelivered)
	}

	// B's already-delivered redelivery must not produce another delivery once
	// A's ack settles the shared consumer sequence.
	assertNoDelivery(t, consumerB, 750*time.Millisecond)

	after := consumerInfo(t, consumerB)
	if after.NumAckPending != 0 || after.NumPending != 0 || after.AckFloor.Stream != metaA.Sequence.Stream {
		t.Fatalf("after bounded pull: ack pending = %d pending = %d ack floor stream = %d, want 0/0/%d",
			after.NumAckPending, after.NumPending, after.AckFloor.Stream, metaA.Sequence.Stream)
	}
}
