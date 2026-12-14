//go:build integration && nats

package nats_test

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestInterestPolicyRetainsMessagesUntilConsumerAcks pins the InterestPolicy
// contract: with an existing consumer, messages are stored while they are
// undelivered or unacknowledged and are removed only as that consumer acks
// them.
func TestInterestPolicyRetainsMessagesUntilConsumerAcks(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-interest-ack")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.InterestPolicy,
		Duplicates: time.Minute,
	})
	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	for i := 1; i <= 2; i++ {
		ack := publish(t, js, subject, []byte{byte('0' + i)})
		if ack.Sequence != uint64(i) {
			t.Fatalf("publish msg-%d sequence = %d, want %d", i, ack.Sequence, i)
		}
	}
	if state := streamInfo(t, stream).State; state.Msgs != 2 {
		t.Fatalf("stream messages with undelivered work = %d, want 2", state.Msgs)
	}

	first := fetchOne(t, consumer, 5*time.Second)
	second := fetchOne(t, consumer, 5*time.Second)
	if state := streamInfo(t, stream).State; state.Msgs != 2 {
		t.Fatalf("stream messages with unacked work = %d, want 2", state.Msgs)
	}

	ackNow(t, first)
	waitForStreamMessages(t, stream, 1, 5*time.Second)
	state := streamInfo(t, stream).State
	if state.Msgs != 1 || state.FirstSeq != 2 || state.LastSeq != 2 {
		t.Fatalf("stream state after first ack = msgs %d first %d last %d, want 1/2/2",
			state.Msgs, state.FirstSeq, state.LastSeq)
	}

	ackNow(t, second)
	waitForStreamMessages(t, stream, 0, 5*time.Second)
	if state := streamInfo(t, stream).State; state.Msgs != 0 {
		t.Fatalf("stream messages after all acks = %d, want 0", state.Msgs)
	}
}

// TestInterestPolicyDropsWorkWhenLastConsumerDeleted pins what happens to
// unacked interest when the only consumer is removed: the stream stops
// retaining messages for a consumer that no longer exists, and later
// publications with no consumer are not stored at all.
func TestInterestPolicyDropsWorkWhenLastConsumerDeleted(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-interest-del")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.InterestPolicy,
		Duplicates: time.Minute,
	})
	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	for i := 1; i <= 2; i++ {
		if ack := publish(t, js, subject, []byte{byte('0' + i)}); ack.Sequence != uint64(i) {
			t.Fatalf("publish msg-%d sequence = %d, want %d", i, ack.Sequence, i)
		}
	}
	fetchOne(t, consumer, 5*time.Second)
	fetchOne(t, consumer, 5*time.Second)
	if state := streamInfo(t, stream).State; state.Msgs != 2 {
		t.Fatalf("stream messages before consumer deletion = %d, want 2", state.Msgs)
	}

	ctx, cancel := operationContext(t)
	defer cancel()
	if err := stream.DeleteConsumer(ctx, durable); err != nil {
		t.Fatalf("delete consumer: %v", err)
	}
	waitForStreamMessages(t, stream, 0, 5*time.Second)
	state := streamInfo(t, stream).State
	if state.Msgs != 0 {
		t.Fatalf("stream messages after deleting the last consumer = %d, want 0 (unacked work has no interest left)",
			state.Msgs)
	}

	// With no consumer there is no interest: the new publication is dropped
	// instead of stored, so this work is never recoverable either.
	ack := publish(t, js, subject, []byte("msg-3"))
	if ack.Sequence != 3 {
		t.Fatalf("publish without consumer sequence = %d, want 3", ack.Sequence)
	}
	if state := streamInfo(t, stream).State; state.Msgs != 0 || state.LastSeq != 3 {
		t.Fatalf("stream state after publishing with no consumer = msgs %d last %d, want 0/3",
			state.Msgs, state.LastSeq)
	}
}

// TestWorkQueuePolicyRemovesMessagesOnAck pins the WorkQueuePolicy ack
// contract: a fetched message stays in the queue until it is acknowledged,
// and the queue is empty (and accepting new work) after every ack.
func TestWorkQueuePolicyRemovesMessagesOnAck(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-wq-ack")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.WorkQueuePolicy,
		Duplicates: time.Minute,
	})
	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	for i := 1; i <= 3; i++ {
		if ack := publish(t, js, subject, []byte{byte('0' + i)}); ack.Sequence != uint64(i) {
			t.Fatalf("publish msg-%d sequence = %d, want %d", i, ack.Sequence, i)
		}
	}
	if state := streamInfo(t, stream).State; state.Msgs != 3 {
		t.Fatalf("queue length before acks = %d, want 3", state.Msgs)
	}

	messages := []jetstream.Msg{
		fetchOne(t, consumer, 5*time.Second),
		fetchOne(t, consumer, 5*time.Second),
		fetchOne(t, consumer, 5*time.Second),
	}
	if state := streamInfo(t, stream).State; state.Msgs != 3 {
		t.Fatalf("queue length with unacked work = %d, want 3", state.Msgs)
	}

	for i, msg := range messages {
		ackNow(t, msg)
		waitForStreamMessages(t, stream, uint64(2-i), 5*time.Second)
	}

	if ack := publish(t, js, subject, []byte("msg-4")); ack.Sequence != 4 {
		t.Fatalf("publish after drain sequence = %d, want 4", ack.Sequence)
	}
	if state := streamInfo(t, stream).State; state.Msgs != 1 || state.LastSeq != 4 {
		t.Fatalf("queue state after republish = msgs %d last %d, want 1/4",
			state.Msgs, state.LastSeq)
	}
}

// TestWorkQueuePolicyConsumerDeletionKeepsUnackedWorkQueued pins the fate of
// unacked queue entries when their consumer is deleted: the entries stay
// queued (deleting a consumer does not ack), and a replacement durable
// inherits them, so the work remains recoverable until someone acks it.
func TestWorkQueuePolicyConsumerDeletionKeepsUnackedWorkQueued(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-wq-del")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.WorkQueuePolicy,
		Duplicates: time.Minute,
	})
	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	for i := 1; i <= 2; i++ {
		if ack := publish(t, js, subject, []byte{byte('0' + i)}); ack.Sequence != uint64(i) {
			t.Fatalf("publish msg-%d sequence = %d, want %d", i, ack.Sequence, i)
		}
	}
	fetchOne(t, consumer, 5*time.Second)
	fetchOne(t, consumer, 5*time.Second)
	if state := streamInfo(t, stream).State; state.Msgs != 2 {
		t.Fatalf("queue length with unacked work = %d, want 2", state.Msgs)
	}

	ctx, cancel := operationContext(t)
	defer cancel()
	if err := stream.DeleteConsumer(ctx, durable); err != nil {
		t.Fatalf("delete consumer: %v", err)
	}
	// Deleting the consumer is not an ack: the queued entries stay in the
	// stream instead of being dropped with the consumer that held them.
	if state := streamInfo(t, stream).State; state.Msgs != 2 || state.LastSeq != 2 {
		t.Fatalf("queue state after consumer deletion = msgs %d last %d, want 2/2 (unacked work stays queued)",
			state.Msgs, state.LastSeq)
	}

	// The work is still recoverable: a replacement durable starts from
	// DeliverAll and receives exactly the messages the deleted consumer left
	// unacknowledged.
	replacement := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       name + "-replacement",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})
	for i := 1; i <= 2; i++ {
		msg := fetchOne(t, replacement, 5*time.Second)
		if got := string(msg.Data()); got != string(rune('0'+i)) {
			t.Fatalf("replacement delivery %d payload = %q, want %q",
				i, got, string(rune('0'+i)))
		}
		ackNow(t, msg)
	}
	waitForStreamMessages(t, stream, 0, 5*time.Second)
	if state := streamInfo(t, stream).State; state.Msgs != 0 {
		t.Fatalf("queue length after replacement acks = %d, want 0", state.Msgs)
	}
	assertNoDelivery(t, replacement, 500*time.Millisecond)
}

// TestWorkQueuePolicyRejectsOverlappingDurableConsumers pins the work-queue
// exclusivity boundary: a second durable whose filter overlaps an existing
// durable is rejected by the pinned server, the existing durable and the
// queued messages stay intact, and a disjoint durable is accepted.
func TestWorkQueuePolicyRejectsOverlappingDurableConsumers(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-wq-overlap")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"
	overlap := name + "-overlap"
	disjoint := name + "-disjoint"
	disjointSubject := subject + ".disjoint"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject, disjointSubject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.WorkQueuePolicy,
		Duplicates: time.Minute,
	})
	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	if ack := publish(t, js, subject, []byte("msg-1")); ack.Sequence != 1 {
		t.Fatalf("publish sequence = %d, want 1", ack.Sequence)
	}

	ctx, cancel := operationContext(t)
	defer cancel()
	_, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       overlap,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})
	if err == nil {
		t.Fatal("overlapping durable creation succeeded, want rejection")
	}
	// The pinned server reports its own work-queue uniqueness code rather
	// than the generic overlapping-filter code.
	var apiErr *jetstream.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("overlapping durable creation error = %v, want a JetStream API error", err)
	}
	if apiErr.Code != 400 || apiErr.ErrorCode != 10100 ||
		apiErr.Description != "filtered consumer not unique on workqueue stream" {
		t.Fatalf("overlap rejection = code %d err_code %d %q, want 400/10100/%q",
			apiErr.Code, apiErr.ErrorCode, apiErr.Description,
			"filtered consumer not unique on workqueue stream")
	}

	if _, err := stream.Consumer(ctx, durable); err != nil {
		t.Fatalf("existing durable after rejected overlap: %v", err)
	}
	if state := streamInfo(t, stream).State; state.Msgs != 1 || state.LastSeq != 1 {
		t.Fatalf("queue state after rejected overlap = msgs %d last %d, want 1/1",
			state.Msgs, state.LastSeq)
	}
	msg := fetchOne(t, consumer, 5*time.Second)
	if got := string(msg.Data()); got != "msg-1" {
		t.Fatalf("delivery after rejected overlap payload = %q, want %q", got, "msg-1")
	}
	ackNow(t, msg)

	if _, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       disjoint,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: disjointSubject,
	}); err != nil {
		t.Fatalf("disjoint durable creation: %v", err)
	}
}
