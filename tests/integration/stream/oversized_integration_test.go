//go:build integration

// This file exercises the raw-event byte cap (MAX_EVENT_BYTES) against a real
// Redis server: an oversized message is rejected before decode/match/handler and
// routed to the durable PostgreSQL DLQ with a bounded diagnostic summary (never
// the payload), the original is acked only after that write, and a failed write
// leaves the message pending across reclaim cycles. It is excluded from the
// default suite by the integration build tag and REQUIRES Redis at
// REDIS_TEST_ADDR (default localhost:6379) and PostgreSQL at TEST_DATABASE_URL.
package stream_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/dlq"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

// TestIntegrationOversizedEventRoutesToDLQImmediately pins the end-to-end
// oversize disposition: a message whose raw event value exceeds the configured
// cap is routed straight to the DLQ (acked without ever reaching the handler),
// the DLQ `event` field is a bounded diagnostic summary rather than the
// oversized payload, and the entry is non-replayable through the read model.
func TestIntegrationOversizedEventRoutesToDLQImmediately(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, brokerredis.ConsumerConfig{MaxEventBytes: 64})
	// A deterministic payload larger than the cap. It is valid JSON, so only the
	// byte cap can reject it.
	payload := `{"event_name":"INSERT","blob":"` + strings.Repeat("a", 256) + `"}`
	id := e.xadd(t, payload)

	var handlerRan atomic.Bool
	e.start(func(ctx context.Context, msgID string, ev map[string]any) error {
		handlerRan.Store(true) // must not be reached: oversize routes to DLQ pre-handler
		return nil
	})

	testutil.WaitFor(t, 8*time.Second, "oversized message routed to DLQ", func() bool {
		_, ok := e.dlqEntry(id)
		return ok
	})
	testutil.WaitFor(t, 8*time.Second, "oversized message acked", func() bool {
		_, ok := e.pending()[id]
		return !ok
	})
	testutil.WaitFor(t, 8*time.Second, "oversized DLQ entry settled", func() bool {
		entry, ok := e.dlqEntry(id)
		return ok && entry.SettledAt != ""
	})
	e.stop(t)

	if handlerRan.Load() {
		t.Fatal("handler should not be invoked for an oversized message")
	}
	m, ok := e.dlqEntry(id)
	if !ok {
		t.Fatalf("expected DLQ entry for oversized message %s", id)
	}
	// The DLQ never stores the oversized payload.
	if strings.Contains(m.Event, strings.Repeat("a", 32)) {
		t.Fatalf("DLQ event must not contain the oversized payload: %q", m.Event)
	}
	if len(m.Event) > 256 {
		t.Fatalf("DLQ event summary is not bounded: %d bytes", len(m.Event))
	}
	if !strings.Contains(m.Event, "event_oversized") || !strings.Contains(m.Event, "event_bytes") {
		t.Fatalf("DLQ event is not the bounded summary: %q", m.Event)
	}
	if !strings.Contains(m.Reason, "event oversized") {
		t.Fatalf("DLQ reason = %q, want the stable oversize reason", m.Reason)
	}
	// No handler invocation to attribute: placeholder app/handler, 0 attempts.
	if m.App != dlq.NoHandler || m.Handler != dlq.NoHandler {
		t.Errorf("oversized DLQ app/handler = %q/%q, want %q placeholder",
			m.App, m.Handler, dlq.NoHandler)
	}
	// An oversized message was never decoded, so it has no handler payload to
	// replay: the row stores none and the read model reports it non-replayable.
	if m.ReplayPayload != nil {
		t.Errorf("oversized DLQ ReplayPayload = %q, want nil", m.ReplayPayload)
	}
	if m.HandlerAttempts != 0 {
		t.Errorf("oversized DLQ HandlerAttempts = %d, want 0", m.HandlerAttempts)
	}
	if m.Deliveries != 1 {
		t.Errorf("oversized DLQ Deliveries = %d, want 1", m.Deliveries)
	}
	// The read model parses the entry and reports it non-replayable, so
	// `relay dlq replay` refuses it before dialing.
	if m.Replayable() {
		t.Fatalf("oversized summary entry must not be replayable: %+v", m)
	}
	// The entry became durable before the ACK, so the confirmed ACK settled it.
	if m.SettledAt == "" {
		t.Fatalf("oversized entry must be settled after the confirmed ACK")
	}
}

// TestIntegrationOversizedCounterIncrementsOnce pins the unlabeled oversize
// counter: a single oversized delivery increments it exactly once.
func TestIntegrationOversizedCounterIncrementsOnce(t *testing.T) {
	testutil.RequireRedis(t)
	m := metrics.New()
	e := newEnv(t, brokerredis.ConsumerConfig{MaxEventBytes: 32, Metrics: m})
	id := e.xadd(t, `{"blob":"`+strings.Repeat("a", 128)+`"}`)
	e.start(func(ctx context.Context, msgID string, ev map[string]any) error {
		return nil
	})
	// Wait for the DLQ entry (which requires the oversize branch to have run)
	// before asserting the counter, so the assertion cannot race processing.
	testutil.WaitFor(t, 8*time.Second, "oversized message routed to DLQ", func() bool {
		_, ok := e.dlqEntry(id)
		return ok
	})
	testutil.WaitFor(t, 8*time.Second, "oversized message acked", func() bool {
		_, ok := e.pending()[id]
		return !ok
	})
	e.stop(t)
	if got := m.Counter(metrics.MetricEventsOversized); got != 1 {
		t.Fatalf("events_oversized_total = %d, want 1", got)
	}
}

// TestIntegrationOversizedDLQWriteFailureLeavesPending pins the required
// DLQ-before-XACK ordering on the oversize path against the live consumer
// loop: while the PostgreSQL DLQ insert fails, every (re)delivery of the
// oversized message stays pending with zero rows; once the store recovers, a
// redelivery writes the row once and only then acks the source. The failing
// seam is the exported DLQStore config (a decorator over the production
// store), so no private consumer state is touched.
func TestIntegrationOversizedDLQWriteFailureLeavesPending(t *testing.T) {
	testutil.RequireRedis(t)
	outage := &failSaveDLQStore{Store: testutil.NewState(t)}
	e := newEnv(t, brokerredis.ConsumerConfig{MaxEventBytes: 32, DLQStore: outage})
	id := e.xadd(t, `{"blob":"`+strings.Repeat("a", 128)+`"}`)

	var handlerRan atomic.Bool
	e.start(func(ctx context.Context, msgID string, ev map[string]any) error {
		handlerRan.Store(true) // must not be reached: oversize routes to DLQ pre-handler
		return nil
	})

	// Read the message into the PEL (proven delivered), then hold the invariant
	// across reclaim cycles while the DLQ write fails: pending, zero rows.
	e.waitDelivered(t, id)
	waitSustained(t, "oversized message pending with zero rows while the DLQ write fails",
		600*time.Millisecond, func() bool {
			_, stillPending := e.pending()[id]
			return stillPending && len(e.dlqFor(id)) == 0
		})

	// The store recovers: a redelivery commits the row and only then ACKs.
	outage.allow()
	testutil.WaitFor(t, 8*time.Second, "oversized message acked after the DLQ write succeeds", func() bool {
		_, ok := e.pending()[id]
		return !ok && len(e.dlqFor(id)) == 1
	})
	e.stop(t)

	if handlerRan.Load() {
		t.Fatal("handler should not be invoked for an oversized message")
	}
	m, ok := e.dlqEntry(id)
	if !ok {
		t.Fatal("expected DLQ entry after the successful write")
	}
	if !strings.Contains(m.Event, "event_oversized") {
		t.Fatalf("DLQ event = %q, want the bounded oversize summary", m.Event)
	}
}
