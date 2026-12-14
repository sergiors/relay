//go:build integration && nats

package nats_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestLimitsPolicyDiscardOldDropsOldestAtMessageCountLimit pins the bounded
// DiscardOld contract: once MaxMsgs is reached the oldest stored message is
// dropped to make room, so the stream keeps exactly MaxMsgs messages and the
// dropped work can never be delivered to any consumer.
func TestLimitsPolicyDiscardOldDropsOldestAtMessageCountLimit(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-discard-old-msgs")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		MaxMsgs:    3,
		Discard:    jetstream.DiscardOld,
		Duplicates: time.Minute,
	})

	for i := 1; i <= 4; i++ {
		ack := publish(t, js, subject, []byte(fmt.Sprintf("msg-%d", i)))
		if ack.Sequence != uint64(i) {
			t.Fatalf("publish msg-%d sequence = %d, want %d", i, ack.Sequence, i)
		}
	}

	state := streamInfo(t, stream).State
	if state.Msgs != 3 || state.FirstSeq != 2 || state.LastSeq != 4 {
		t.Fatalf("stream state = msgs %d first %d last %d, want 3/2/4",
			state.Msgs, state.FirstSeq, state.LastSeq)
	}

	// The dropped first message is recoverable work that no consumer can ever
	// receive: DiscardOld removed it silently to stay inside MaxMsgs.
	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})
	for i := 2; i <= 4; i++ {
		msg := fetchOne(t, consumer, 5*time.Second)
		if got := string(msg.Data()); got != fmt.Sprintf("msg-%d", i) {
			t.Fatalf("delivery %d payload = %q, want %q",
				i-1, got, fmt.Sprintf("msg-%d", i))
		}
		ackNow(t, msg)
	}
	assertNoDelivery(t, consumer, 500*time.Millisecond)
}

// TestLimitsPolicyDiscardNewRejectsPublicationAtMessageCountLimit pins the
// bounded DiscardNew contract: once MaxMsgs is reached new publications are
// rejected and the already stored messages are left untouched.
func TestLimitsPolicyDiscardNewRejectsPublicationAtMessageCountLimit(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-discard-new-msgs")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		MaxMsgs:    3,
		Discard:    jetstream.DiscardNew,
		Duplicates: time.Minute,
	})

	for i := 1; i <= 3; i++ {
		ack := publish(t, js, subject, []byte(fmt.Sprintf("msg-%d", i)))
		if ack.Sequence != uint64(i) {
			t.Fatalf("publish msg-%d sequence = %d, want %d", i, ack.Sequence, i)
		}
	}

	ctx, cancel := operationContext(t)
	defer cancel()
	_, err := js.Publish(ctx, subject, []byte("msg-4"))
	if err == nil {
		t.Fatal("publish at the message-count limit succeeded, want rejection")
	}
	var apiErr *jetstream.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("publish at the message-count limit error = %v, want a JetStream API error", err)
	}
	if apiErr.Code != 503 || apiErr.ErrorCode != 10077 ||
		apiErr.Description != "maximum messages exceeded" {
		t.Fatalf("count-limit rejection = code %d err_code %d %q, want 503/10077/%q",
			apiErr.Code, apiErr.ErrorCode, apiErr.Description,
			"maximum messages exceeded")
	}

	state := streamInfo(t, stream).State
	if state.Msgs != 3 || state.FirstSeq != 1 || state.LastSeq != 3 {
		t.Fatalf("stream state after rejected publish = msgs %d first %d last %d, want 3/1/3",
			state.Msgs, state.FirstSeq, state.LastSeq)
	}

	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})
	for i := 1; i <= 3; i++ {
		msg := fetchOne(t, consumer, 5*time.Second)
		if got := string(msg.Data()); got != fmt.Sprintf("msg-%d", i) {
			t.Fatalf("delivery %d payload = %q, want %q",
				i, got, fmt.Sprintf("msg-%d", i))
		}
		ackNow(t, msg)
	}
	assertNoDelivery(t, consumer, 500*time.Millisecond)
}

// TestLimitsPolicyDiscardOldDropsOldestAtByteLimit pins the byte-bounded
// DiscardOld contract: when the stored bytes would exceed MaxBytes the oldest
// message is dropped, the stream stays within the byte budget, and the
// dropped message is no longer deliverable.
func TestLimitsPolicyDiscardOldDropsOldestAtByteLimit(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-discard-old-bytes")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"
	payload := make([]byte, 600)
	for i := range payload {
		payload[i] = 'x'
	}
	// Two stored messages fit the budget, three do not; after discarding the
	// oldest, two fit again.
	msgSize := int64(len(subject) + len(payload))
	maxBytes := 2*msgSize + msgSize/2

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		MaxMsgs:    -1,
		MaxBytes:   maxBytes,
		Discard:    jetstream.DiscardOld,
		Duplicates: time.Minute,
	})

	for i := 1; i <= 3; i++ {
		ack := publish(t, js, subject, payload)
		if ack.Sequence != uint64(i) {
			t.Fatalf("publish payload #%d sequence = %d, want %d", i, ack.Sequence, i)
		}
	}

	state := streamInfo(t, stream).State
	if state.Msgs != 2 || state.FirstSeq != 2 || state.LastSeq != 3 {
		t.Fatalf("stream state = msgs %d first %d last %d, want 2/2/3",
			state.Msgs, state.FirstSeq, state.LastSeq)
	}
	if state.Bytes == 0 || state.Bytes > uint64(maxBytes) {
		t.Fatalf("stream bytes = %d, want 0 < bytes <= %d", state.Bytes, maxBytes)
	}

	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})
	first := fetchOne(t, consumer, 5*time.Second)
	if meta := messageMetadata(t, first); meta.Sequence.Stream != 2 {
		t.Fatalf("first delivery stream sequence = %d, want 2 (sequence 1 dropped)",
			meta.Sequence.Stream)
	}
	ackNow(t, first)
	second := fetchOne(t, consumer, 5*time.Second)
	if meta := messageMetadata(t, second); meta.Sequence.Stream != 3 {
		t.Fatalf("second delivery stream sequence = %d, want 3", meta.Sequence.Stream)
	}
	ackNow(t, second)
	assertNoDelivery(t, consumer, 500*time.Millisecond)
}

// TestLimitsPolicyDiscardNewRejectsPublicationAtByteLimit pins the
// byte-bounded DiscardNew contract: a publication that would push the stream
// over MaxBytes is rejected and the stored messages keep their bytes and
// sequences.
func TestLimitsPolicyDiscardNewRejectsPublicationAtByteLimit(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-discard-new-bytes")
	subject := "relay.it." + name + ".events"
	payload := make([]byte, 600)
	for i := range payload {
		payload[i] = 'x'
	}
	msgSize := int64(len(subject) + len(payload))
	maxBytes := 2*msgSize + msgSize/2

	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		MaxMsgs:    -1,
		MaxBytes:   maxBytes,
		Discard:    jetstream.DiscardNew,
		Duplicates: time.Minute,
	})

	for i := 1; i <= 2; i++ {
		ack := publish(t, js, subject, payload)
		if ack.Sequence != uint64(i) {
			t.Fatalf("publish payload #%d sequence = %d, want %d", i, ack.Sequence, i)
		}
	}
	before := streamInfo(t, stream).State

	ctx, cancel := operationContext(t)
	defer cancel()
	_, err := js.Publish(ctx, subject, payload)
	if err == nil {
		t.Fatal("publish at the byte limit succeeded, want rejection")
	}
	var apiErr *jetstream.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("publish at the byte limit error = %v, want a JetStream API error", err)
	}
	if apiErr.Code != 503 || apiErr.ErrorCode != 10077 ||
		apiErr.Description != "maximum bytes exceeded" {
		t.Fatalf("byte-limit rejection = code %d err_code %d %q, want 503/10077/%q",
			apiErr.Code, apiErr.ErrorCode, apiErr.Description,
			"maximum bytes exceeded")
	}

	state := streamInfo(t, stream).State
	if state.Msgs != before.Msgs || state.FirstSeq != before.FirstSeq ||
		state.LastSeq != before.LastSeq || state.Bytes != before.Bytes {
		t.Fatalf("stream state after rejected publish = msgs %d first %d last %d bytes %d, want unchanged %d/%d/%d/%d",
			state.Msgs, state.FirstSeq, state.LastSeq, state.Bytes,
			before.Msgs, before.FirstSeq, before.LastSeq, before.Bytes)
	}
}

// TestLimitsPolicyMaxAgeExpiresUnackedWork pins that MaxAge bounds how long
// unacked work stays recoverable: the message ages out of the stream while
// still unacknowledged, is never redelivered, and the stream records its
// removal.
func TestLimitsPolicyMaxAgeExpiresUnackedWork(t *testing.T) {
	nc := requireNATS(t)
	js := requireJetStream(t, nc)

	name := uniqueName(t, "ret-maxage")
	subject := "relay.it." + name + ".events"
	durable := name + "-durable"

	// The pinned server rejects a duplicate window larger than MaxAge, so the
	// dedup window is pinned to the age bound.
	stream := createStream(t, js, jetstream.StreamConfig{
		Name:       name + "-stream",
		Subjects:   []string{subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		MaxAge:     time.Second,
		Duplicates: time.Second,
	})
	info := streamInfo(t, stream)
	if info.Config.MaxAge != time.Second {
		t.Fatalf("stream max age = %s, want exactly %s", info.Config.MaxAge, time.Second)
	}

	consumer := addConsumer(t, stream, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxDeliver:    3,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	ack := publish(t, js, subject, []byte("msg-1"))
	if ack.Sequence != 1 {
		t.Fatalf("publish sequence = %d, want 1", ack.Sequence)
	}
	delivered := fetchOne(t, consumer, 5*time.Second)
	if got := string(delivered.Data()); got != "msg-1" {
		t.Fatalf("delivered payload = %q, want %q", got, "msg-1")
	}
	if state := streamInfo(t, stream).State; state.Msgs != 1 {
		t.Fatalf("stream messages before expiry = %d, want 1", state.Msgs)
	}

	waitForStreamMessages(t, stream, 0, 15*time.Second)
	expired := streamInfo(t, stream).State
	if expired.Msgs != 0 {
		t.Fatalf("stream messages after MaxAge = %d, want 0", expired.Msgs)
	}

	// The expired message is recoverable work no longer recoverable: nothing
	// is redelivered even though it was never acknowledged.
	assertNoDelivery(t, consumer, time.Second)

	// DoubleAck confirms the settlement against the server before the consumer
	// state assertions below read it back.
	ackNow(t, delivered)
	consumerState := consumerInfo(t, consumer)
	if consumerState.NumAckPending != 0 || consumerState.AckFloor.Stream != 1 {
		t.Fatalf("consumer after acking expired delivery = ack_pending %d floor %d, want 0/1",
			consumerState.NumAckPending, consumerState.AckFloor.Stream)
	}
}
