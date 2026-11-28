//go:build !integration && !e2e

package stream

import (
	"context"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"

	"relay/internal/schedule"
)

// TestProcessMessageMakeRecoverableFailureLeavesPending pins the fail-closed
// contract for a legacy-TTL invocation-state hash that cannot be made
// persistent: the state may expire mid-delivery, so the handler must NOT be
// dispatched and the message must NOT be ACKed (retainTerminal only ever runs
// after a successful ACK) nor dead-lettered. It stays pending for a later
// reclaim, preserving at-least-once while a transient Redis fault self-heals.
func TestProcessMessageMakeRecoverableFailureLeavesPending(t *testing.T) {
	rec := withSpanRecorder(t)
	// A pre-existing non-terminal hash: exactly the legacy/pre-persistence shape
	// makeRecoverable is meant to migrate. The fake now fails the migration.
	store := newFakeInvocationStore(map[string]string{"fn/h": "ok"})
	store.recoverableErr = errors.New("redis down")
	c := processMessageConsumer(store)

	dispatched := false
	handler := func(context.Context, string, map[string]any) error {
		dispatched = true
		return nil
	}
	msg := redis.XMessage{ID: "1-0", Values: map[string]any{"value": `{"event_name":"X"}`}}
	c.processMessage(context.Background(), msg, 1, handler)

	if dispatched {
		t.Fatal("handler was dispatched despite a makeRecoverable failure")
	}
	if store.retainCalls != 0 {
		t.Fatalf("retainTerminal called %d times; the message must not be ACKed", store.retainCalls)
	}
	if store.ackRetainCalls != 0 {
		t.Fatalf("ackAndRetainTerminal called %d times; the message must not be ACKed", store.ackRetainCalls)
	}
	if got := attrString(spanByName(t, rec, "stream.message"), "relay.outcome"); got != "pending" {
		t.Fatalf("relay.outcome = %q, want pending (no dispatch, no ACK)", got)
	}
}

// TestProcessScheduleMessageMakeRecoverableFailureLeavesPending proves the
// schedule path shares the same fail-closed contract: a makeRecoverable failure
// returns a "pending" outcome and an error from processScheduleMessage (so the
// caller neither ACKs nor DLQs), the ScheduleRunner is never invoked, and the
// state is not retained. processMessage is driven too, to prove the schedule
// branch threads that pending outcome through to the message span.
func TestProcessScheduleMessageMakeRecoverableFailureLeavesPending(t *testing.T) {
	rec := withSpanRecorder(t)
	occ := validScheduleOccurrence()

	store := newFakeInvocationStore(map[string]string{"courses/jobs.cleanup.handler": "ok"})
	store.recoverableErr = errors.New("redis down")
	c := processMessageConsumer(store)

	calls := 0
	c.scheduleRunner = func(context.Context, string, schedule.Occurrence, []byte) error {
		calls++
		return nil
	}

	// Direct call: the pending outcome and non-nil error are what stop the
	// caller from ACKing or dead-lettering. rawValue is the transport value a
	// live delivery passes; a direct caller may pass "".
	outcome, err := c.processScheduleMessage(context.Background(), "9-0", 1, c.groupGeneration(), occ, "")
	if outcome != "pending" {
		t.Fatalf("processScheduleMessage outcome = %q, want pending", outcome)
	}
	if err == nil {
		t.Fatal("processScheduleMessage error = nil, want a Redis-state error")
	}
	if calls != 0 {
		t.Fatalf("schedule runner calls = %d, want 0", calls)
	}

	// Through processMessage: the schedule branch records the pending outcome on
	// the message span and never ACKs (no retainTerminal).
	msg := redis.XMessage{ID: "9-0", Values: scheduleMessageValues(t, occ)}
	c.processMessage(context.Background(), msg, 1, func(context.Context, string, map[string]any) error { return nil })
	if calls != 0 {
		t.Fatalf("schedule runner calls after processMessage = %d, want 0", calls)
	}
	if store.retainCalls != 0 {
		t.Fatalf("retainTerminal called %d times; the schedule message must not be ACKed", store.retainCalls)
	}
	if store.ackRetainCalls != 0 {
		t.Fatalf("ackAndRetainTerminal called %d times; the schedule message must not be ACKed", store.ackRetainCalls)
	}
	if got := attrString(spanByName(t, rec, "stream.message"), "relay.outcome"); got != "pending" {
		t.Fatalf("relay.outcome = %q, want pending", got)
	}
}

// TestProcessMessageMakeRecoverableCalledExactlyOnce pins the migration-once
// split introduced with the schedule dispatch ordering: a valid schedule
// occurrence with a wired ScheduleRunner is dispatched to the schedule path,
// which performs its OWN makeRecoverable exactly once — the generic
// preparation in processMessage must not run on top of it (a double migration
// or a wasted event-handler context). Every other classified message keeps the
// generic preparation exactly once; a valid schedule claim without a runner
// stays pending unprepared (a wiring fallback, not a matching fallback), and an
// invalid claim is dead-lettered unprepared.
func TestProcessMessageMakeRecoverableCalledExactlyOnce(t *testing.T) {
	validOcc := validScheduleOccurrence()
	storeFields := map[string]string{"courses/jobs.cleanup.handler": "ok", "fn/h": "ok"}

	tests := []struct {
		name         string
		values       func(t *testing.T) map[string]any
		runner       bool
		migrations   int
		handlerCalls int
		schedCalls   int
		outcome      string
	}{
		{
			name:         "routed valid schedule with runner migrates once on the schedule path",
			values:       func(t *testing.T) map[string]any { return scheduleMessageValues(t, validOcc) },
			runner:       true,
			migrations:   1,
			handlerCalls: 0,
			schedCalls:   1,
			outcome:      "pending",
		},
		{
			name:         "ordinary event migrates once on the generic path even with a runner",
			values:       func(*testing.T) map[string]any { return map[string]any{"value": `{"event_name":"X"}`} },
			runner:       true,
			migrations:   1,
			handlerCalls: 1,
			schedCalls:   0,
			outcome:      "pending",
		},
		{
			// The wiring fallback: without a ScheduleRunner the message stays
			// pending and is never prepared for (or matched to) event handling.
			name:         "valid schedule without runner stays pending unprepared",
			values:       func(t *testing.T) map[string]any { return scheduleMessageValues(t, validOcc) },
			runner:       false,
			migrations:   0,
			handlerCalls: 0,
			schedCalls:   0,
			outcome:      "pending",
		},
		{
			name: "invalid schedule claim is never prepared",
			values: func(t *testing.T) map[string]any {
				invalid := cloneMap(validEnvelope(t))
				delete(invalid, "occurrence_id") // structurally invalid
				return map[string]any{"value": envelopeBody(t, invalid)}
			},
			runner:       true,
			migrations:   0,
			handlerCalls: 0,
			schedCalls:   0,
			outcome:      "dlq",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := withSpanRecorder(t)
			// The handler field lets the fake count real migrations; a run of
			// the generic path on top of the schedule path would be visible as
			// recoverableCalls == 2.
			store := newFakeInvocationStore(storeFields)
			c := processMessageConsumer(store)

			handlerCalls, schedCalls := 0, 0
			retryable := func(context.Context, string, map[string]any) error {
				handlerCalls++
				return errors.New("retryable")
			}
			if tt.runner {
				c.scheduleRunner = func(context.Context, string, schedule.Occurrence, []byte) error {
					schedCalls++
					return errRetryableClaimTest
				}
			}
			msg := redis.XMessage{ID: "1-0", Values: tt.values(t)}
			c.processMessage(context.Background(), msg, 1, retryable)

			if store.recoverableCalls != tt.migrations {
				t.Fatalf("makeRecoverable calls = %d, want %d", store.recoverableCalls, tt.migrations)
			}
			if handlerCalls != tt.handlerCalls {
				t.Fatalf("ordinary handler calls = %d, want %d", handlerCalls, tt.handlerCalls)
			}
			if schedCalls != tt.schedCalls {
				t.Fatalf("schedule runner calls = %d, want %d", schedCalls, tt.schedCalls)
			}
			if got := attrString(spanByName(t, rec, "stream.message"), "relay.outcome"); got != tt.outcome {
				t.Fatalf("relay.outcome = %q, want %q", got, tt.outcome)
			}
		})
	}
}
