//go:build integration && nats

package nats_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestPublicationDeduplicatesByMessageID pins the stream-side publication
// dedup contract: within the configured duplicate window, republishing the
// same Nats-Msg-Id is reported as a duplicate and stores one message, while a
// different id (or no id at all) stores another message even with identical
// payload bytes.
func TestPublicationDeduplicatesByMessageID(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "dedup")
	subject := "relay.it." + name + ".events"
	streamName := name + "-stream"
	messageID := uniqueName(t, "msgid")
	payload := []byte(`{"event":"dedup"}`)

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       streamName,
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Duplicates: time.Minute,
	})

	first := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if first.Duplicate {
		t.Fatalf("first publish reported duplicate")
	}
	if first.Sequence != 1 {
		t.Fatalf("first publish sequence = %d, want 1", first.Sequence)
	}

	second := publish(t, js, subject, payload, jetstream.WithMsgID(messageID))
	if !second.Duplicate {
		t.Fatal("second publish with the same message id was not reported as a duplicate")
	}
	if second.Sequence != first.Sequence {
		t.Fatalf("duplicate publish sequence = %d, want original %d",
			second.Sequence, first.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 1 {
		t.Fatalf("stream message count after duplicate publish = %d, want 1", msgs)
	}

	// Dedup is keyed by message id, not payload bytes.
	other := publish(t, js, subject, payload, jetstream.WithMsgID(messageID+"-other"))
	if other.Duplicate {
		t.Fatal("publish with a different message id reported duplicate")
	}
	if other.Sequence != 2 {
		t.Fatalf("other-id publish sequence = %d, want 2", other.Sequence)
	}

	// Without a message id there is nothing to deduplicate against.
	noID1 := publish(t, js, subject, payload)
	noID2 := publish(t, js, subject, payload)
	if noID1.Duplicate || noID2.Duplicate {
		t.Fatal("publish without a message id reported duplicate")
	}
	if noID1.Sequence != 3 || noID2.Sequence != 4 {
		t.Fatalf("publish sequences without id = %d, %d; want 3, 4",
			noID1.Sequence, noID2.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 4 {
		t.Fatalf("stream message count = %d, want 4", msgs)
	}
}

// TestConcurrentPublicationDeduplicatesAcrossClients pins deduplication when
// two independent clients publish the same Nats-Msg-Id concurrently: exactly
// one publication stores the message, the other is reported as a duplicate,
// and both acknowledgements name the same stream sequence.
func TestConcurrentPublicationDeduplicatesAcrossClients(t *testing.T) {
	ncA := requireNATS(t)
	jsA := requireJetStream(t, ncA)
	ncB := requireNATS(t)
	jsB := requireJetStream(t, ncB)

	name := uniqueName(t, "dedup-race")
	subject := "relay.it." + name + ".events"
	streamName := name + "-stream"
	messageID := uniqueName(t, "race-id")
	payload := []byte(`{"event":"dedup-race"}`)

	stream := createStream(t, jsA, jetstream.StreamConfig{
		Name:       streamName,
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Duplicates: time.Minute,
	})

	type pubResult struct {
		client string
		ack    *jetstream.PubAck
		err    error
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	start := make(chan struct{})
	results := make(chan pubResult, 2)
	for _, publisher := range []struct {
		client string
		js     jetstream.JetStream
	}{
		{client: "A", js: jsA},
		{client: "B", js: jsB},
	} {
		go func(client string, js jetstream.JetStream) {
			<-start
			ack, err := js.Publish(ctx, subject, payload, jetstream.WithMsgID(messageID))
			results <- pubResult{client: client, ack: ack, err: err}
		}(publisher.client, publisher.js)
	}
	close(start)

	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("concurrent publish errors: %s: %v; %s: %v",
			first.client, first.err, second.client, second.err)
	}
	if first.ack.Duplicate == second.ack.Duplicate {
		t.Fatalf("concurrent publishes = %+v, %+v; want exactly one stored and one duplicate",
			first.ack, second.ack)
	}
	stored, duplicate := first, second
	if first.ack.Duplicate {
		stored, duplicate = second, first
	}
	if stored.ack.Sequence != duplicate.ack.Sequence {
		t.Fatalf("stored sequence = %d duplicate sequence = %d, want the same sequence",
			stored.ack.Sequence, duplicate.ack.Sequence)
	}
	if msgs := streamInfo(t, stream).State.Msgs; msgs != 1 {
		t.Fatalf("stream message count = %d, want 1", msgs)
	}
}
