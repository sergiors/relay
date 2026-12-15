package nats

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	broker "relay/internal/broker"
	"relay/internal/observability/metrics"
	"relay/internal/schedule"
	"relay/internal/testutil"
)

func TestOpenWorkerValidatesBeforeConnecting(t *testing.T) {
	_, err := OpenWorker(Config{}, testutil.DiscardLogger())
	if err == nil || !strings.Contains(err.Error(), "URI is required") {
		t.Fatalf("OpenWorker(empty config) error = %v, want a missing URI error", err)
	}
}

func TestWorkerBackendReportsConfiguredIdentities(t *testing.T) {
	cfg := Config{
		URI:      "nats://nats:4222",
		NodeID:   "node-a",
		Stream:   "events",
		Subject:  "events",
		Consumer: "relay",
		KVBucket: "relay_state",
	}
	backend := WorkerBackend{Backend: &Backend{config: cfg.withDefaults()}}
	if got := backend.Stream(); got != "events" {
		t.Fatalf("Stream = %q, want %q", got, "events")
	}
	if got := backend.Group(); got != "relay" {
		t.Fatalf("Group = %q, want %q", got, "relay")
	}
}

func TestTransportConsumerConfigMapsWorkerSettings(t *testing.T) {
	registry := metrics.New()
	scheduleRunner := func(context.Context, string, schedule.Occurrence, []byte) error {
		return nil
	}
	store := newTestDLQStore()
	cfg := broker.ConsumerConfig{
		Consumer:          "node-a",
		Log:               discardLogger(),
		Metrics:           registry,
		MaxBufferedEvents: 7,
		MaxEventBytes:     4096,
		DLQStore:          store,
		ScheduleRunner:    scheduleRunner,
	}
	got := transportConsumerConfig(cfg)
	if got.MaxBuffered != 7 {
		t.Fatalf("MaxBuffered = %d, want the buffered-event bound", got.MaxBuffered)
	}
	if got.MaxEventBytes != 4096 {
		t.Fatalf("MaxEventBytes = %d, want the event byte cap", got.MaxEventBytes)
	}
	if got.Metrics != registry {
		t.Fatal("Metrics was not forwarded")
	}
	if got.DLQStore != cfg.DLQStore {
		t.Fatal("DLQStore was not forwarded")
	}
	if got.Log != cfg.Log {
		t.Fatal("Log was not forwarded")
	}
	if got.ScheduleRunner == nil {
		t.Fatal("ScheduleRunner was not forwarded")
	}
}

// TestWorkerConsumerAddGaugeSourceRefreshesOnInterval proves the worker surface
// drives registered gauge sources on its own interval and joins the refresher
// when it stops, matching the Redis consumer's contract.
func TestWorkerConsumerAddGaugeSourceRefreshesOnInterval(t *testing.T) {
	source := &countingGaugeSource{}
	consumer := &WorkerConsumer{
		Consumer: &Consumer{},
		metrics:  metrics.New(),
		interval: time.Millisecond,
	}
	consumer.AddGaugeSource(nil)
	consumer.AddGaugeSource(source)

	stop := consumer.startGaugeRefresher(context.Background())
	testutil.WaitFor(t, 2*time.Second, "the gauge source to be refreshed", func() bool {
		return source.count.Load() > 0
	})
	stop()
	observed := source.count.Load()
	time.Sleep(10 * time.Millisecond)
	if got := source.count.Load(); got != observed {
		t.Fatalf("refresher continued after stop: %d -> %d", observed, got)
	}
}

// TestWorkerConsumerConsumeRequiresHandler proves the broker-neutral handler is
// forwarded into the transport lifecycle: the missing-handler guard is the
// transport consumer's own, reached before any acquisition.
func TestWorkerConsumerConsumeRequiresHandler(t *testing.T) {
	consumer := &WorkerConsumer{Consumer: &Consumer{}}
	err := consumer.Consume(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "requires a handler") {
		t.Fatalf("Consume(nil handler) error = %v, want the transport handler guard", err)
	}
}

// TestWorkerConsumerConsumeJoinsGaugeRefresherBeforeReturning proves the public
// Consume path starts the gauge refresher for registered sources and joins it
// before returning, so no source can keep sampling after the consumer stopped.
// The transport's missing-handler guard ends Consume immediately.
func TestWorkerConsumerConsumeJoinsGaugeRefresherBeforeReturning(t *testing.T) {
	source := &countingGaugeSource{}
	consumer := &WorkerConsumer{
		Consumer: &Consumer{},
		metrics:  metrics.New(),
		interval: time.Millisecond,
	}
	consumer.AddGaugeSource(source)

	if err := consumer.Consume(context.Background(), nil); err == nil {
		t.Fatal("Consume(nil handler) = nil error, want the transport handler guard")
	}

	before := source.count.Load()
	deadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := source.count.Load(); got != before {
			t.Fatalf("refresher outlived Consume: %d -> %d", before, got)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type countingGaugeSource struct {
	count atomic.Int64
}

func (s *countingGaugeSource) Refresh(context.Context) {
	s.count.Add(1)
}
