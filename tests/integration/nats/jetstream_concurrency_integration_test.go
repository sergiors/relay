//go:build integration && nats

package nats_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestTwoClientsShareOneDurablePullConsumerDeliversEachMessageExactlyOnce
// pins shared-consumer acquisition across independent clients: two workers on
// separate connections pull from one durable explicit-ack consumer, every
// published message is acknowledged by exactly one worker (no loss, no
// duplicate delivery), and the consumer ends fully settled. Synchronization is
// bounded: per-fetch windows, capped fetch attempts, and an overall deadline.
func TestTwoClientsShareOneDurablePullConsumerDeliversEachMessageExactlyOnce(t *testing.T) {
	ncA := requireNATS(t)
	jsA := requireJetStream(t, ncA)
	ncB := requireNATS(t)
	jsB := requireJetStream(t, ncB)

	const messageCount = 6
	name := uniqueName(t, "shared")
	subject := "relay.it." + name + ".events"
	streamName := name + "-stream"
	durable := name + "-durable"

	streamA := createStream(t, jsA, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{subject},
		Storage:  jetstream.FileStorage,
	})
	consA := addConsumer(t, streamA, jetstream.ConsumerConfig{
		Durable:       durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxDeliver:    5,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		FilterSubject: subject,
	})

	expected := make(map[string]bool, messageCount)
	for i := 0; i < messageCount; i++ {
		payload := fmt.Sprintf("shared-%d", i)
		expected[payload] = true
		publish(t, jsA, subject, []byte(payload))
	}

	streamB := getStream(t, jsB, streamName)
	consB := getConsumer(t, streamB, durable)

	received := make(chan string, messageCount)
	workerErrs := make(chan error, 2)
	var deliveries atomic.Int64
	var workers sync.WaitGroup
	workers.Add(2)
	worker := func(cons jetstream.Consumer) {
		defer workers.Done()
		for attempt := 0; attempt < 12; attempt++ {
			if deliveries.Load() >= messageCount {
				return
			}
			batch, err := cons.Fetch(1, jetstream.FetchMaxWait(time.Second))
			if err != nil {
				workerErrs <- fmt.Errorf("fetch: %w", err)
				return
			}
			for msg := range batch.Messages() {
				ackCtx, cancel := context.WithTimeout(context.Background(), operationTimeout)
				err := msg.DoubleAck(ackCtx)
				cancel()
				if err != nil {
					workerErrs <- fmt.Errorf("double-ack: %w", err)
					return
				}
				received <- string(msg.Data())
				if deliveries.Add(1) >= messageCount {
					return
				}
			}
			if err := batch.Error(); err != nil {
				workerErrs <- fmt.Errorf("fetch result: %w", err)
				return
			}
		}
		if deliveries.Load() < messageCount {
			workerErrs <- fmt.Errorf("gave up after 12 fetch attempts with %d/%d deliveries",
				deliveries.Load(), messageCount)
		}
	}
	go worker(consA)
	go worker(consB)

	got := make(map[string]int, messageCount)
	total := 0
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for total < messageCount {
		select {
		case payload := <-received:
			got[payload]++
			total++
		case err := <-workerErrs:
			t.Fatalf("shared durable pull worker failed after %d/%d deliveries: %v",
				total, messageCount, err)
		case <-deadline.C:
			t.Fatalf("shared durable pull timed out after %d/%d deliveries", total, messageCount)
		}
	}
	for payload := range expected {
		if got[payload] != 1 {
			t.Fatalf("payload %q delivered %d time(s), want exactly 1; deliveries=%v",
				payload, got[payload], got)
		}
	}
	workers.Wait()

	info := consumerInfo(t, consA)
	if info.NumAckPending != 0 || info.NumPending != 0 {
		t.Fatalf("after shared pull: ack pending = %d pending = %d, want 0/0",
			info.NumAckPending, info.NumPending)
	}
	if info.Delivered.Stream != messageCount || info.Delivered.Consumer != messageCount {
		t.Fatalf("after shared pull: delivered = stream %d consumer %d, want %d/%d",
			info.Delivered.Stream, info.Delivered.Consumer, messageCount, messageCount)
	}
	if info.AckFloor.Stream != messageCount || info.AckFloor.Consumer != messageCount {
		t.Fatalf("after shared pull: ack floor = stream %d consumer %d, want %d/%d",
			info.AckFloor.Stream, info.AckFloor.Consumer, messageCount, messageCount)
	}
}
