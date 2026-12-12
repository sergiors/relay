//go:build integration

// Real-runner schedule aggregates, end to end through the exported
// ScheduleRunner wiring (newScheduleEventEnv wires r.InvokeOccurrence exactly
// as the worker does — the stream package cannot import runner, which is why
// these aggregates live in this suite): the invocation-state lifecycle across a
// failing attempt and its reclaim, per-occurrence state isolation, and the
// unavailable-app pending contract. Occurrences travel in the publisher's
// exact transport shape (xaddSchedule).
//
// The persisted invocation markers are read with the production value grammar
// retained verbatim (running:/next_attempt_at:/exhausted: shapes and the
// <app>/<handler> hash field): that grammar IS the claim wire format these
// guarantees are stated in terms of, so the tests pin it against the real
// server — a grammar change fails them instead of silently passing. The
// package-local suite keeps the admission-descriptor and legacy/pinned-marker
// cases (a private descriptor wire format) plus the cases whose observable
// behavior the physical stream schedule suite already owns with a scripted
// runner.
package runner_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/schedule"
	"relay/internal/testutil"
)

const (
	scheduleFnName          = "courses"
	scheduleHandler         = "jobs.cleanup.handler"
	scheduleInvocationField = scheduleFnName + "/" + scheduleHandler
)

// markerAttempt extracts the attempt number from a well-formed active/exhausted
// marker:
//
//	"running:<deadline_ms>:<attempt>:<token>"
//	"next_attempt_at:<deadline_ms>:<attempt>:<token>"
//	"exhausted:<attempt>:<token>"
//
// It returns 0 for a marker it cannot parse, so a test can assert the exact
// attempt in the value grammar.
func markerAttempt(v string) int {
	var rest string
	switch {
	case strings.HasPrefix(v, "running:"):
		rest = strings.TrimPrefix(v, "running:")
		// <deadline>:<attempt>:<token>
		_, rest, _ = strings.Cut(rest, ":")
	case strings.HasPrefix(v, "next_attempt_at:"):
		rest = strings.TrimPrefix(v, "next_attempt_at:")
		_, rest, _ = strings.Cut(rest, ":")
	case strings.HasPrefix(v, "exhausted:"):
		// <attempt>:<token>
		rest = strings.TrimPrefix(v, "exhausted:")
		attempt, _, _ := strings.Cut(rest, ":")
		n, err := strconv.Atoi(attempt)
		if err != nil {
			return 0
		}
		return n
	default:
		return 0
	}
	attempt, _, found := strings.Cut(rest, ":")
	if !found {
		return 0
	}
	n, err := strconv.Atoi(attempt)
	if err != nil {
		return 0
	}
	return n
}

// scheduleOcc builds a schedule occurrence under the fixed app/handler the
// suite's schedule app registers.
func scheduleOcc(scheduledAt time.Time) schedule.Occurrence {
	return schedule.Occurrence{
		App:         scheduleFnName,
		Schedule:    scheduleHandler,
		Handler:     scheduleHandler,
		ScheduledAt: scheduledAt,
	}
}

// stateAwareExecutor records each execution, can fail the first failN
// executions, and can block the (failN+1)-th execution on a channel so tests can
// hold the running marker observable. InvokeHandler's invocation-state lifecycle
// is what decides retry/exhaustion; this executor only reports success/failure.
type stateAwareExecutor struct {
	mu          sync.Mutex
	calls       int
	fail        int
	releaseCall <-chan struct{} // when non-nil, the (fail+1)-th call blocks until released
}

func (e *stateAwareExecutor) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	n := e.calls
	e.calls++
	failN := e.fail
	releaseCall := e.releaseCall
	e.mu.Unlock()
	if n < failN {
		return runtime.ExecutionResult{}, fmt.Errorf("injected failure")
	}
	// The first successful (non-failing) call blocks until the test releases it,
	// holding the running marker observable in Redis.
	if releaseCall != nil && n == failN {
		<-releaseCall
	}
	return runtime.ExecutionResult{}, nil
}

func (e *stateAwareExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

// registerScheduleFn builds a runner with a single schedule app whose handler
// is scheduleHandler carrying the given retry count.
func registerScheduleFn(t *testing.T, exec runner.Executor, retries int) *runner.Runner {
	t.Helper()
	return runner.NewWithMetrics([]*runner.PreparedApp{scheduleFnForHandler(t, exec, retries)},
		testutil.DiscardLogger(), nil)
}

// scheduleFnForHandler builds a prepared app with a single schedule entry
// routed to scheduleHandler (the handler the stream's schedule messages target),
// so InvokeHandler resolves the schedule entry's timeout AND retry count.
func scheduleFnForHandler(t *testing.T, exec runner.Executor, retries int) *runner.PreparedApp {
	t.Helper()
	return buildFn(fnSpec{
		name:  scheduleFnName,
		rules: []app.EventRule{alwaysMatchRule(time.Second)},
		schedules: []app.Schedule{{
			Name:     scheduleHandler,
			Handler:  scheduleHandler,
			Cron:     "* * * * *",
			Location: time.UTC,
			Timeout:  time.Second,
			Retries:  retries,
		}},
	}, exec)
}

// hdelState removes the schedule invocation's marker field so a reclaim
// redelivers now (the real backoff is 1m+; the tests bypass it deterministically).
func hdelState(t *testing.T, e *eventEnv, msgID string) {
	t.Helper()
	if err := e.client.HDel(context.Background(), e.invocationKey(msgID), scheduleInvocationField).Err(); err != nil {
		t.Fatalf("hdel: %v", err)
	}
}

// noopHandler is the fallback never invoked for a schedule message (schedule
// messages bypass the normal handler); it exists so Consume's non-schedule path
// has a callable handler if a stray non-schedule message is ever read.
func noopHandler(_ context.Context, _ string, _ map[string]any) error { return nil }

// TestIntegrationScheduleInvocationStateLifecycle drives a schedule message whose
// first execution fails and the second succeeds. It asserts the lifecycle
// deterministically: the failure records a next_attempt_at marker at attempt 1;
// the redelivery's running marker is made observable by blocking the executor
// inside the second attempt; and once released, the message is ACKed and its
// invocation-state key terminal-retained (the clear only runs after a
// successful ACK).
func TestIntegrationScheduleInvocationStateLifecycle(t *testing.T) {
	release := make(chan struct{})
	exec := &stateAwareExecutor{fail: 1, releaseCall: release}
	r := registerScheduleFn(t, exec, 1)
	e := newScheduleEventEnv(t, r)
	o := scheduleOcc(time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC))
	id := e.xaddSchedule(o)
	e.start(noopHandler)

	// Delivery 1 fails (attempt 1); the failure is recorded as a next_attempt_at
	// marker carrying attempt number 1.
	e.eventually("failure recorded (next_attempt_at marker at attempt 1)", func() bool {
		v, err := e.stateField(id, scheduleInvocationField)
		return err == nil && strings.HasPrefix(v, "next_attempt_at:") && markerAttempt(v) == 1
	})

	// Force eligibility by removing the backoff marker so a reclaim redelivers
	// now (the real backoff is 1m+; we bypass it deterministically).
	hdelState(t, e, id)

	// Delivery 2 starts: the second execution blocks inside the executor, so a
	// persisted running marker is observable in Redis BEFORE the attempt
	// completes or the message is acked. (Note: the HDEL above reset the Redis
	// store's attempt counter, so the marker is `running:<deadline>:1:<token>`,
	// not attempt 2 — the exhaustion decision is what matters, and it is pinned
	// by the unit tests; here we assert the marker's `running:` shape.)
	e.eventually("running marker persisted while attempt in flight", func() bool {
		v, err := e.stateField(id, scheduleInvocationField)
		return err == nil && strings.HasPrefix(v, "running:")
	})
	// The message is still pending while the running attempt is protected.
	if _, ok := e.pending(id); !ok {
		t.Fatalf("message must be pending while the running attempt is in flight")
	}

	// Release the second attempt: it succeeds, the message is ACKed (gone from
	// the PEL), and the invocation-state key is terminal-retained after the ACK.
	close(release)
	e.eventually("schedule message acked and invocation-state key terminal-retained", func() bool {
		if _, ok := e.pending(id); ok {
			return false
		}
		return e.isRetained(id)
	})

	if got := exec.count(); got != 2 {
		t.Fatalf("executor calls = %d, want 2 (fail once, retry succeeds after reclaim)", got)
	}
}

// TestIntegrationScheduleOccurrencesDoNotShareState publishes TWO schedule
// occurrences of the same app/handler at different seconds (→ distinct
// msgIDs → distinct invocation-state keys) and verifies each occurrence keeps
// its own lifecycle state: each failing occurrence records an independent
// next_attempt_at marker under its own key, and neither's marker (or lifecycle)
// leaks into the other's hash.
func TestIntegrationScheduleOccurrencesDoNotShareState(t *testing.T) {
	exec := &stateAwareExecutor{fail: 1000} // always fails → never ACKs, backoff markers persist
	r := registerScheduleFn(t, exec, 100)
	e := newScheduleEventEnv(t, r)
	// Two occurrences, one minute apart → different msgIDs and different keys.
	o1 := scheduleOcc(time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC))
	o2 := scheduleOcc(time.Date(2026, 8, 1, 10, 1, 0, 0, time.UTC))
	id1 := e.xaddSchedule(o1)
	id2 := e.xaddSchedule(o2)
	e.start(noopHandler)

	if id1 == id2 {
		t.Fatalf("occurrences share a msgID (%s); cannot test isolation", id1)
	}

	// Both occurrences see their first delivery fail: each records its OWN
	// next_attempt_at marker under its own (distinct) invocation-state key.
	e.eventually("occurrence 1 failure recorded under its own key", func() bool {
		v, err := e.stateField(id1, scheduleInvocationField)
		return err == nil && strings.HasPrefix(v, "next_attempt_at:")
	})
	e.eventually("occurrence 2 failure recorded under its own key", func() bool {
		v, err := e.stateField(id2, scheduleInvocationField)
		return err == nil && strings.HasPrefix(v, "next_attempt_at:")
	})

	// The two hashes must be physically distinct keys, so neither lifecycle can
	// leak into the other.
	if e.invocationKey(id1) == e.invocationKey(id2) {
		t.Fatalf("occurrences resolved to the same invocation-state key")
	}

	// Each occurrence is pending (never acked, never DLQ'd) with its own marker —
	// the two states coexist independently under separate keys.
	for _, id := range []string{id1, id2} {
		if _, ok := e.pending(id); !ok {
			t.Fatalf("occurrence %s must be pending (independent failure state)", id)
		}
		if v, _ := e.stateField(id, scheduleInvocationField); !strings.HasPrefix(v, "next_attempt_at:") {
			t.Fatalf("occurrence %s field = %q, want its own next_attempt_at marker", id, v)
		}
	}
}

// TestIntegrationScheduleUnavailableStaysPending pins the unavailable-app
// disposition for schedule messages through the real runner: an UNAVAILABLE
// prepared app is matched-but-unrunnable, so the delivered occurrence stays
// pending (unavailable = retryable) across the reclaim grace window — never
// ACKed and never dead-lettered.
func TestIntegrationScheduleUnavailableStaysPending(t *testing.T) {
	r := runner.NewWithMetrics(
		[]*runner.PreparedApp{runner.NewUnavailable(app.App{Name: scheduleFnName, Template: &app.Template{Runtime: "nodejs24.x"}})},
		testutil.DiscardLogger(), nil)
	e := newScheduleEventEnv(t, r)
	o := scheduleOcc(time.Date(2026, 8, 3, 14, 0, 0, 0, time.UTC))
	id := e.xaddSchedule(o)
	e.start(noopHandler)

	// The message is delivered into the PEL and stays pending (unavailable =
	// retryable) across the reclaim grace window, never ACKed and never DLQ'd.
	e.eventually("unavailable schedule message delivered into PEL", func() bool {
		_, ok := e.pending(id)
		return ok
	})
	deadline := time.Now().Add(1200 * time.Millisecond)
	wasPending := true
	for time.Now().Before(deadline) {
		_, ok := e.pending(id)
		if !ok {
			wasPending = false
			break
		}
		if len(e.dlqEntries(id)) != 0 {
			t.Fatalf("unavailable schedule message must not be DLQ'd")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !wasPending {
		t.Fatalf("message must stay pending (never acked) while the function is temporarily unavailable")
	}
}
