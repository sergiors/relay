//go:build integration

// This file exercises schedule-occurrence messages end to end through the stream
// consumer against a real Redis server: the ScheduleRunner seam routes them
// directly to the runner (bypassing event matching), normal events and schedule
// messages coexist, and the full delivery contract (ACK / pending / reclaim /
// DLQ / invocation-state protection) applies to schedule messages exactly like
// normal events.
package stream_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/schedule"
	"relay/internal/testutil"
)

// schOcc returns a schedule occurrence used by the schedule integration tests.
func schOcc() schedule.Occurrence {
	return schedule.Occurrence{
		App:         "courses",
		Schedule:    "cleanup",
		Handler:     "jobs.cleanup.handler",
		ScheduledAt: time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC),
	}
}

// scriptedRunner records each schedule invocation it receives and fails the
// first N calls with a configurable retryable error.
type scriptedRunner struct {
	mu      sync.Mutex
	calls   []scheduleOccCall
	failErr error
}

type scheduleOccCall struct {
	fn       string
	schedule string
	handler  string
	payload  []byte
}

func (r *scriptedRunner) Run(ctx context.Context, msgID string, occ schedule.Occurrence, payload []byte) error {
	r.mu.Lock()
	r.calls = append(r.calls, scheduleOccCall{fn: occ.App, schedule: occ.Schedule, handler: occ.Handler, payload: append([]byte(nil), payload...)})
	failErr := r.failErr
	r.mu.Unlock()
	return failErr
}

func (r *scriptedRunner) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func (r *scriptedRunner) last() scheduleOccCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.calls) == 0 {
		return scheduleOccCall{}
	}
	return r.calls[len(r.calls)-1]
}

// TestIntegrationScheduleRoutedToRunnerAndAcked verifies a schedule message
// routed through a ScheduleRunner is executed directly with the exact
// app/handler and payload, then ACKed (gone from the PEL), while the
// normal-event handler is never invoked for it (bypass confirmed).
func TestIntegrationScheduleRoutedToRunnerAndAcked(t *testing.T) {
	testutil.RequireRedis(t)
	rec := withSpanRecorder(t)
	rr := &scriptedRunner{}
	e := newEnv(t, brokerredis.ConsumerConfig{ScheduleRunner: rr.Run})
	o := schOcc()

	id := e.xaddSchedule(t, o)
	normalCalls := &atomic.Int64{}
	e.start(func(ctx context.Context, msgID string, ev map[string]any) error {
		normalCalls.Add(1)
		return nil
	})

	testutil.WaitFor(t, 8*time.Second, "schedule runner invoked", func() bool {
		return rr.count() >= 1
	})
	call := rr.last()
	if call.fn != o.App {
		t.Fatalf("function = %q, want %q", call.fn, o.App)
	}
	if call.handler != o.Handler {
		t.Fatalf("handler = %q, want %q", call.handler, o.Handler)
	}
	// The payload is the handler payload (source + scheduled_at only), never the
	// envelope (no app/handler/occurrence_id leaks).
	var p map[string]any
	if err := json.Unmarshal(call.payload, &p); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if len(p) != 2 || p["source"] != "relay.schedule" || p["scheduled_at"] != "2026-07-01T08:00:00Z" {
		t.Fatalf("unexpected schedule payload: %v", p)
	}

	testutil.WaitFor(t, 8*time.Second, "schedule message acked (gone from PEL)", func() bool {
		_, ok := e.pending()[id]
		return !ok
	})
	e.stop(t)
	if got := normalCalls.Load(); got != 0 {
		t.Fatalf("normal handler invoked %d times for a schedule message; want 0 (bypass)", got)
	}

	// The REAL Redis ACK path emits the same span shape the unit tests pin:
	// one UNSET brokerredis.dispatch child for the runner dispatch and one UNSET
	// redis.ack child of brokerredis.message for the confirmed source ACK. The ack
	// span is polled because the PEL removal can be observed a hair before the
	// ended span reaches the exporter.
	testutil.WaitFor(t, 2*time.Second, "redis.ack span exported", func() bool {
		for _, span := range rec.spans(t) {
			if span.Name == "redis.ack" {
				return true
			}
		}
		return false
	})
	streamSpan := spanByName(t, rec, "stream.message")
	dispatch := spanByName(t, rec, "stream.dispatch")
	if dispatch.Status.Code != codes.Unset {
		t.Errorf("brokerredis.dispatch status = %v, want UNSET for a successful dispatch",
			dispatch.Status.Code)
	}
	if dispatch.Parent.SpanID() != streamSpan.SpanContext.SpanID() {
		t.Errorf("dispatch parent = %s, want brokerredis.message %s",
			dispatch.Parent.SpanID(), streamSpan.SpanContext.SpanID())
	}
	ack := spanByName(t, rec, "redis.ack")
	if ack.Status.Code != codes.Unset {
		t.Errorf("redis.ack status = %v, want UNSET after a confirmed ACK", ack.Status.Code)
	}
	if ack.Parent.SpanID() != streamSpan.SpanContext.SpanID() {
		t.Errorf("redis.ack parent = %s, want brokerredis.message %s",
			ack.Parent.SpanID(), streamSpan.SpanContext.SpanID())
	}
}

// After a ScheduleRunner is wired, a normal (non-schedule) event still flows
// through the matcher handler and never touches the schedule runner.
func TestIntegrationNormalEventUnchangedWithScheduleRunner(t *testing.T) {
	testutil.RequireRedis(t)
	rr := &scriptedRunner{}
	e := newEnv(t, brokerredis.ConsumerConfig{ScheduleRunner: rr.Run})
	id := e.xadd(t, `{"a":1}`)

	acked := make(chan struct{})
	e.start(func(ctx context.Context, msgID string, ev map[string]any) error {
		if msgID == id {
			close(acked)
		}
		return nil
	})
	<-acked
	testutil.WaitFor(t, 8*time.Second, "normal event acked (gone from PEL)", func() bool {
		_, ok := e.pending()[id]
		return !ok
	})
	e.stop(t)
	if rr.count() != 0 {
		t.Fatalf("schedule runner invoked %d times for a normal event; want 0", rr.count())
	}
}

// A failing ScheduleRunner leaves the message pending; a reclaim (fast timings)
// redelivers it with a higher attempt count, and the second attempt succeeds and
// is acked. Invocation-state protection still applies to schedule messages.
func TestIntegrationScheduleReclaimRetriesThenAcks(t *testing.T) {
	testutil.RequireRedis(t)
	rr := &scriptedRunner{failErr: fmt.Errorf("boom")}
	// The runner fails only its first invocation.
	var attempts atomic.Int64
	runner := func(ctx context.Context, msgID string, occ schedule.Occurrence, payload []byte) error {
		n := attempts.Add(1)
		_ = n
		return rr.Run(ctx, msgID, occ, payload)
	}
	e := newEnv(t, brokerredis.ConsumerConfig{
		ScheduleRunner:  runner,
		MinPendingIdle:  300 * time.Millisecond,
		ReclaimInterval: 200 * time.Millisecond,
	})
	o := schOcc()
	id := e.xaddSchedule(t, o)

	e.start(func(ctx context.Context, msgID string, ev map[string]any) error { return nil })

	// First delivery: the runner fails (attempt 1), leaving the message pending.
	testutil.WaitFor(t, 8*time.Second, "schedule runner invoked (attempt 1 fails)", func() bool {
		return rr.count() >= 1
	})
	// Flip the runner to success so a reclaim retry succeeds.
	rr.mu.Lock()
	rr.failErr = nil
	rr.mu.Unlock()

	testutil.WaitFor(t, 8*time.Second, "schedule message acked (gone from PEL)", func() bool {
		_, ok := e.pending()[id]
		return !ok
	})
	e.stop(t)
	if got := attempts.Load(); got < 2 {
		t.Fatalf("expected >= 2 delivery attempts (fail then reclaim retry), got %d", got)
	}
}

// A schedule message whose ScheduleRunner reports exhaustion exactly as the
// production runner does — the typed error, attributed to the occurrence's
// invocation, with the exhausted marker written to the invocation state — routes
// to the DLQ and is acked, exactly like a normal exhausted event. The DLQ row
// then carries the raw envelope (diagnostic) beside the live handler payload
// (replay payload).
func TestIntegrationScheduleExhaustionRoutesToDLQ(t *testing.T) {
	testutil.RequireRedis(t)
	o := schOcc()
	e := newEnv(t, brokerredis.ConsumerConfig{
		ScheduleRunner: func(ctx context.Context, msgID string, occ schedule.Occurrence, payload []byte) error {
			if occ.ID() != o.ID() {
				return nil
			}
			if string(payload) != string(o.Payload()) {
				t.Errorf("runner payload = %q, want the live handler payload", payload)
			}
			p, ok := invocationStateFromCtx(t, ctx)
			if !ok {
				return fmt.Errorf("no invocation state in ctx")
			}
			started, claim, _, _ := p.TryStart(o.App+"/"+o.Handler, time.Hour)
			if !started {
				return brokerredis.ErrInvocationNotEligible
			}
			// The production runner marks the invocation exhausted in the
			// invocation state before returning the typed error, so DLQ claim
			// validation sees a current exhausted marker.
			p.MarkExhausted(o.App+"/"+o.Handler, claim)
			return &brokerredis.HandlerExhaustedError{Invocations: []brokerredis.ExhaustedInvocation{
				{App: occ.App, Handler: occ.Handler, Attempts: claim.Attempt, Err: brokerredis.ErrInvocationExhausted},
			}}
		},
	})
	id := e.xaddSchedule(t, o)
	e.start(func(ctx context.Context, msgID string, ev map[string]any) error {
		return nil
	})
	// The invocation is exhausted, so the message routes to the DLQ (and is acked).
	testutil.WaitFor(t, 8*time.Second, "schedule message routed to DLQ", func() bool {
		_, ok := e.dlqEntry(id)
		return ok
	})
	testutil.WaitFor(t, 8*time.Second, "schedule message acked (gone from PEL)", func() bool {
		_, ok := e.pending()[id]
		return !ok
	})
	e.stop(t)

	m, ok := e.dlqEntry(id)
	if !ok {
		t.Fatalf("expected DLQ entry for %s", id)
	}
	// The DLQ entry must carry the schedule envelope in its `event` (diagnostic)
	// field and the exact live handler payload as its replay payload.
	if !strings.Contains(m.Event, "relay.schedule") {
		t.Fatalf("DLQ event missing the schedule envelope: %q", m.Event)
	}
	if string(m.ReplayPayload) != string(o.Payload()) {
		t.Fatalf("DLQ ReplayPayload = %q, want Occurrence.Payload() %q",
			m.ReplayPayload, o.Payload())
	}
	if m.App != o.App || m.Handler != o.Handler {
		t.Fatalf("DLQ attribution = %q/%q, want %q/%q", m.App, m.Handler, o.App, o.Handler)
	}
	if m.HandlerAttempts != 1 {
		t.Fatalf("DLQ HandlerAttempts = %d, want the exhausted attempt 1", m.HandlerAttempts)
	}
	if !m.Replayable() {
		t.Fatalf("an exhausted schedule entry must be replayable: %+v", m)
	}
}

// A schedule message whose ScheduleRunner reports ErrInvocationNotEligible (a protected
// invocation, e.g. running on another replica or waiting out a retry backoff) is
// left pending, never acked and never DLQ'd.
func TestIntegrationScheduleNotEligibleLeavesPending(t *testing.T) {
	testutil.RequireRedis(t)
	neo := schOcc()
	env := newEnv(t, brokerredis.ConsumerConfig{
		ScheduleRunner: func(ctx context.Context, msgID string, occ schedule.Occurrence, payload []byte) error {
			return brokerredis.ErrInvocationNotEligible
		},
		MinPendingIdle:  300 * time.Millisecond,
		ReclaimInterval: 200 * time.Millisecond,
	})
	id := env.xaddSchedule(t, neo)
	env.start(func(ctx context.Context, msgID string, ev map[string]any) error { return nil })

	// The message must stay pending across the reclaim grace window (never acked,
	// never DLQ'd): the runner reports the invocation not eligible, so the message
	// is left pending for a later delivery.
	testutil.WaitFor(t, 8*time.Second, "not-eligible schedule message delivered into PEL", func() bool {
		_, ok := env.pending()[id]
		return ok
	})
	waitSustained(t, "not-eligible schedule message stays pending", 500*time.Millisecond, func() bool {
		_, ok := env.pending()[id]
		return ok
	})
	env.stop(t)
}

// A schedule message whose ScheduleRunner reports ErrInvocationObsolete (the
// app or its schedule entry/handler was removed while the message was
// pending) is terminal but must be ACKed — never left pending, never routed to
// the DLQ. This is the intentional-removal case: retrying or dead-lettering an
// obsolete occurrence would be wrong, so the stream acknowledges it instead.
func TestIntegrationScheduleObsoleteIsAckedNotDLQed(t *testing.T) {
	testutil.RequireRedis(t)
	env := newEnv(t, brokerredis.ConsumerConfig{
		ScheduleRunner: func(ctx context.Context, msgID string, occ schedule.Occurrence, payload []byte) error {
			return fmt.Errorf("%w: removed", brokerredis.ErrInvocationObsolete)
		},
		MinPendingIdle:  300 * time.Millisecond,
		ReclaimInterval: 200 * time.Millisecond,
	})
	id := env.xaddSchedule(t, schOcc())
	env.start(func(ctx context.Context, msgID string, ev map[string]any) error { return nil })

	// The obsolete occurrence is acknowledged: it disappears from the PEL.
	testutil.WaitFor(t, 8*time.Second, "obsolete schedule message acked (gone from PEL)", func() bool {
		_, ok := env.pending()[id]
		return !ok
	})
	// It must NOT be dead-lettered, and it must stay acked — no reclaim brings it
	// back into the PEL.
	waitSustained(t, "obsolete schedule message stays acked and un-DLQed", 500*time.Millisecond, func() bool {
		if _, ok := env.pending()[id]; ok {
			return false
		}
		_, dlqed := env.dlqEntry(id)
		return !dlqed
	})
	env.stop(t)
}

// A structurally INVALID schedule claim (source==relay.schedule but a missing
// required field) must never fall through to event matching and be ACKed as
// unmatched: it is dead-lettered as a non-retryable failure, even though a
// normal-event handler is wired. The handler is never invoked.
func TestIntegrationInvalidScheduleEnvelopeDLQedNotMatched(t *testing.T) {
	testutil.RequireRedis(t)
	rr := &scriptedRunner{}
	env := newEnv(t, brokerredis.ConsumerConfig{ScheduleRunner: rr.Run})
	// Marker present, but occurrence_id missing: an invalid claim.
	id := env.xadd(t, `{"source":"relay.schedule","app":"courses","schedule":"cleanup","handler":"jobs.cleanup.handler","scheduled_at":"2026-07-01T08:00:00Z"}`)

	var matched atomic.Int64
	env.start(func(ctx context.Context, msgID string, ev map[string]any) error {
		matched.Add(1)
		return nil
	})

	// The invalid claim is routed to the DLQ...
	testutil.WaitFor(t, 8*time.Second, "invalid schedule claim DLQ'd", func() bool {
		_, ok := env.dlqEntry(id)
		return ok
	})
	// ...and ACKed (gone from the PEL).
	testutil.WaitFor(t, 8*time.Second, "invalid schedule claim acked (gone from PEL)", func() bool {
		_, ok := env.pending()[id]
		return !ok
	})
	env.stop(t)

	if got := matched.Load(); got != 0 {
		t.Fatalf("normal handler invoked %d times for an invalid schedule claim; want 0 (no fall-through)", got)
	}
	if rr.count() != 0 {
		t.Fatalf("schedule runner invoked %d times for an invalid schedule claim; want 0", rr.count())
	}
}
