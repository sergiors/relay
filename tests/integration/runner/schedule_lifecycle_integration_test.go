//go:build integration

// Real-runner schedule aggregates, end to end through the exported
// ScheduleRunner wiring (newScheduleEventEnv wires r.InvokeOccurrence exactly
// as the worker does — the Redis adapter cannot import runner, which is why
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
// package-local suite keeps the admission-descriptor and descriptor-less/pinned-marker
// cases (a private descriptor wire format) plus the cases whose observable
// behavior the physical stream schedule suite already owns with a scripted
// runner.
package runner_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/dlq"
	"relay/internal/invocation"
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

func (e *stateAwareExecutor) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string) error {
	e.mu.Lock()
	n := e.calls
	e.calls++
	failN := e.fail
	releaseCall := e.releaseCall
	e.mu.Unlock()
	if n < failN {
		return fmt.Errorf("injected failure")
	}
	// The first successful (non-failing) call blocks until the test releases it,
	// holding the running marker observable in Redis.
	if releaseCall != nil && n == failN {
		<-releaseCall
	}
	return nil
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

// --- Persisted schedule-rejection preflight disposition ---

// preflightGateMode selects the controlled image-preflight outcome a
// preflightGateExecutor reports: a confirmed missing image, or a bounded
// inspection timeout (reported directly, without waiting out the production
// bound).
type preflightGateMode int

const (
	preflightGateMissing preflightGateMode = iota
	preflightGateTimeout
)

// preflightGateExecutor models the runner's optional image checker: it counts
// inspections and executions and reports the configured preflight outcome.
type preflightGateExecutor struct {
	mu     sync.Mutex
	mode   preflightGateMode
	checks int
	calls  int
}

func (e *preflightGateExecutor) CheckExecutionImage(
	_ context.Context, prepared *runtime.Prepared,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.checks++
	switch e.mode {
	case preflightGateMissing:
		return fmt.Errorf("inspect image %q: %w",
			prepared.Image, runtime.ErrImageNotFound)
	case preflightGateTimeout:
		return fmt.Errorf("inspect image %q: %w",
			prepared.Image, context.DeadlineExceeded)
	default:
		return nil
	}
}

func (e *preflightGateExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	return nil
}

func (e *preflightGateExecutor) counts() (checks, calls int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.checks, e.calls
}

// imageNoticeRecorder counts image-not-found hints delivered to the runner.
type imageNoticeRecorder struct {
	mu    sync.Mutex
	names []string
}

func (r *imageNoticeRecorder) record(name string, _ *runtime.Prepared) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.names = append(r.names, name)
}

func (r *imageNoticeRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.names)
}

// scheduleDeliveryCapture wraps the runner's InvokeOccurrence as the
// consumer's ScheduleRunner, recording the fresh per-delivery invocation
// state handle and the runner outcome of every delivery.
type scheduleDeliveryCapture struct {
	mu      sync.Mutex
	handles []invocation.State
	errs    []error
}

func (c *scheduleDeliveryCapture) wrap(
	next func(context.Context, string, schedule.Occurrence, []byte) error,
) func(context.Context, string, schedule.Occurrence, []byte) error {
	return func(
		ctx context.Context, msgID string,
		occ schedule.Occurrence, payload []byte,
	) error {
		state, _ := invocation.StateFrom(ctx)
		err := next(ctx, msgID, occ, payload)
		c.mu.Lock()
		c.handles = append(c.handles, state)
		c.errs = append(c.errs, err)
		c.mu.Unlock()
		return err
	}
}

func (c *scheduleDeliveryCapture) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.errs)
}

// requireAllErrs asserts at least one delivery ran and every delivery
// returned an error matching want.
func (c *scheduleDeliveryCapture) requireAllErrs(t *testing.T, want error) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.errs) == 0 {
		t.Fatalf("no schedule delivery ran, want at least one")
	}
	for i, err := range c.errs {
		if !errors.Is(err, want) {
			t.Fatalf("delivery %d error = %v, want %v", i, err, want)
		}
	}
}

// distinctHandles counts distinct non-nil delivery handles observed.
func (c *scheduleDeliveryCapture) distinctHandles() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var seen []invocation.State
	for _, h := range c.handles {
		if h == nil {
			continue
		}
		found := false
		for _, s := range seen {
			if s == h {
				found = true
				break
			}
		}
		if !found {
			seen = append(seen, h)
		}
	}
	return len(seen)
}

// lastHandle returns the most recently captured delivery handle.
func (c *scheduleDeliveryCapture) lastHandle(t *testing.T) invocation.State {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := len(c.handles) - 1; i >= 0; i-- {
		if c.handles[i] != nil {
			return c.handles[i]
		}
	}
	t.Fatal("no delivery handle captured")
	return nil
}

// seedScheduleRejection persists a terminal schedule rejection in the
// message's invocation-state hash, in the production field grammar the
// consumer's handle reads back (the same grammar this suite pins for
// markers): "__schedule_rejected" holding "obsolete" or "invalid".
func seedScheduleRejection(t *testing.T, e *eventEnv, msgID, value string) {
	t.Helper()
	err := e.client.HSet(context.Background(),
		e.invocationKey(msgID), "__schedule_rejected", value).Err()
	if err != nil {
		t.Fatalf("seed schedule rejection: %v", err)
	}
}

// requirePersistedRejectionState asserts the persisted rejection field is
// exactly wantRejection (absent when empty), no descriptor or invocation
// claim (or its generation sibling) exists, and the terminal-retention
// marker matches wantTerminal.
func requirePersistedRejectionState(
	t *testing.T, e *eventEnv, msgID, wantRejection string, wantTerminal bool,
) {
	t.Helper()
	fields, err := e.client.HGetAll(
		context.Background(), e.invocationKey(msgID)).Result()
	if err != nil {
		t.Fatalf("read invocation state: %v", err)
	}
	if wantRejection == "" {
		if v, ok := fields["__schedule_rejected"]; ok {
			t.Fatalf("rejection field = %q, want absent", v)
		}
	} else if v, ok := fields["__schedule_rejected"]; !ok || v != wantRejection {
		t.Fatalf("rejection field = (%q, present %v), want %q",
			v, ok, wantRejection)
	}
	if v, ok := fields["__schedule"]; ok {
		t.Fatalf("descriptor field = %q, want absent (no admission)", v)
	}
	if v, ok := fields[scheduleInvocationField]; ok {
		t.Fatalf("invocation field = %q, want absent (no claim)", v)
	}
	genField := "__generation:" + scheduleInvocationField
	if v, ok := fields[genField]; ok {
		t.Fatalf("generation field = %q, want absent (no claim)", v)
	}
	if wantTerminal {
		if v, ok := fields["__terminal"]; !ok || v != "1" {
			t.Fatalf("terminal field = (%q, present %v), want \"1\"",
				v, ok)
		}
	} else if v, ok := fields["__terminal"]; ok {
		t.Fatalf("terminal field = %q, want absent (still pending)", v)
	}
}

// TestIntegrationSchedulePersistedRejectionPreflightDisposition pins the
// persisted-rejection contract against real Redis through the real consumer
// and runner: a rejection persisted by an earlier delivery stays
// authoritative when the occurrence is redelivered under a currently valid
// template while image preflight reports the image missing or times out.
// The seeded obsolete occurrence is ACKed and never dead-lettered; the
// seeded invalid occurrence takes the existing placeholder DLQ path exactly
// once; an occurrence with no persisted rejection stays pending across
// redeliveries. No delivery runs the handler, claims an attempt, pins a
// descriptor, or mutates the persisted rejection, and a repeated delivery
// of the same message retains the same disposition.
func TestIntegrationSchedulePersistedRejectionPreflightDisposition(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rejection brokerredis.ScheduleRejection
		seeded    string
		mode      preflightGateMode
		wantErr   error
	}{
		{
			name:      "obsolete/missing image",
			rejection: brokerredis.ScheduleRejectionObsolete,
			seeded:    "obsolete",
			mode:      preflightGateMissing,
			wantErr:   brokerredis.ErrInvocationObsolete,
		},
		{
			name:      "obsolete/preflight timeout",
			rejection: brokerredis.ScheduleRejectionObsolete,
			seeded:    "obsolete",
			mode:      preflightGateTimeout,
			wantErr:   brokerredis.ErrInvocationObsolete,
		},
		{
			name:      "invalid/missing image",
			rejection: brokerredis.ScheduleRejectionInvalid,
			seeded:    "invalid",
			mode:      preflightGateMissing,
			wantErr:   brokerredis.ErrScheduleInvalid,
		},
		{
			name:      "invalid/preflight timeout",
			rejection: brokerredis.ScheduleRejectionInvalid,
			seeded:    "invalid",
			mode:      preflightGateTimeout,
			wantErr:   brokerredis.ErrScheduleInvalid,
		},
		{
			name:      "absent/missing image",
			rejection: brokerredis.ScheduleRejectionNone,
			seeded:    "",
			mode:      preflightGateMissing,
			wantErr:   brokerredis.ErrInvocationNotEligible,
		},
		{
			name:      "absent/preflight timeout",
			rejection: brokerredis.ScheduleRejectionNone,
			seeded:    "",
			mode:      preflightGateTimeout,
			wantErr:   brokerredis.ErrInvocationNotEligible,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &preflightGateExecutor{mode: tc.mode}
			r := registerScheduleFn(t, exec, 0)
			notices := &imageNoticeRecorder{}
			r.SetImageNotFoundNotifier(notices.record)
			capture := &scheduleDeliveryCapture{}
			e := newEventEnvConfigured(t, 0, nil, nil,
				func(cfg *brokerredis.ConsumerConfig) {
					cfg.ScheduleRunner = capture.wrap(r.InvokeOccurrence)
				})
			occ := scheduleOcc(time.Date(2026, 9, 1, 8, 0, 0, 0, time.UTC))
			id := e.xaddSchedule(occ)

			// Given: the persisted rejection (when seeded) is already in
			// broker state before the consumer creates its delivery
			// handle, and the current template validly proposes this
			// occurrence.
			if tc.seeded != "" {
				seedScheduleRejection(t, e, id, tc.seeded)
			}
			requirePersistedRejectionState(t, e, id, tc.seeded, false)
			e.start(noopHandler)

			if tc.rejection == brokerredis.ScheduleRejectionNone {
				// Then: with no persisted rejection, the missing-image
				// and timeout paths leave the occurrence pending across
				// genuine reclaim redeliveries, each on a fresh handle.
				e.eventually("absent rejection redelivered and pending",
					func() bool {
						if _, ok := e.pending(id); !ok {
							return false
						}
						checks, _ := exec.counts()
						return checks >= 2 && capture.count() >= 2
					})
				if _, ok := e.pending(id); !ok {
					t.Fatalf("message must stay pending with no " +
						"persisted rejection")
				}
				capture.requireAllErrs(t, tc.wantErr)
				if got := capture.distinctHandles(); got < 2 {
					t.Fatalf("distinct delivery handles = %d, want "+
						">= 2 (fresh handle per redelivery)", got)
				}
				if checks, calls := exec.counts(); checks < 2 || calls != 0 {
					t.Fatalf("checks=%d calls=%d, want >=2/0", checks, calls)
				}
				if tc.mode == preflightGateMissing &&
					notices.count() == 0 {
					t.Fatal("missing image on the pending path must " +
						"signal image loss at least once")
				}
				if tc.mode == preflightGateTimeout &&
					notices.count() != 0 {
					t.Fatalf("notices = %d, want 0 for a preflight "+
						"timeout", notices.count())
				}
				requirePersistedRejectionState(t, e, id, "", false)
				if rows := e.dlqEntries(id); len(rows) != 0 {
					t.Fatalf("DLQ rows = %d, want 0 for a pending "+
						"occurrence", len(rows))
				}

				// Stop and join the consumer before the manual
				// redelivery so a concurrent reclaim cannot race
				// the exact check counts below (the message
				// stays pending and reclaimable).
				e.cancel()
				select {
				case <-e.done:
				case <-time.After(5 * time.Second):
					t.Fatal("consumer did not stop on cancellation")
				}
				if err := <-e.errCh; err != nil {
					t.Fatalf("consume returned error: %v", err)
				}

				// When: the same message is delivered again.
				checksBefore, _ := exec.counts()
				err := r.InvokeOccurrence(invocation.WithState(
					context.Background(), capture.lastHandle(t)),
					id, occ, occ.Payload())
				if !errors.Is(err, tc.wantErr) ||
					errors.Is(err, brokerredis.ErrInvocationObsolete) ||
					errors.Is(err, brokerredis.ErrScheduleInvalid) {
					t.Fatalf("redelivery error = %v, want pending "+
						"(%v) only", err, tc.wantErr)
				}
				if checks, calls := exec.counts(); checks != checksBefore+1 ||
					calls != 0 {
					t.Fatalf("after redelivery checks=%d calls=%d, "+
						"want %d/0", checks, calls, checksBefore+1)
				}
				requirePersistedRejectionState(t, e, id, "", false)
				if rows := e.dlqEntries(id); len(rows) != 0 {
					t.Fatalf("DLQ rows after redelivery = %d, want 0",
						len(rows))
				}
				return
			}

			// Then: the persisted rejection wins over the preflight
			// outcome — the delivery settles terminally on the first
			// pass, without running the handler or claiming.
			e.eventually("persisted rejection disposition settled",
				func() bool {
					if _, ok := e.pending(id); ok {
						return false
					}
					if !e.isRetained(id) {
						return false
					}
					if tc.rejection ==
						brokerredis.ScheduleRejectionInvalid {
						entries := e.dlqEntries(id)
						return len(entries) == 1 &&
							entries[0].SettledAt != ""
					}
					return len(e.dlqEntries(id)) == 0
				})
			capture.requireAllErrs(t, tc.wantErr)
			if checks, calls := exec.counts(); checks < 1 || calls != 0 {
				t.Fatalf("checks=%d calls=%d, want >=1/0", checks, calls)
			}
			if got := notices.count(); got != 0 {
				t.Fatalf("notices = %d, want 0 for a terminal persisted "+
					"rejection", got)
			}
			requirePersistedRejectionState(t, e, id, tc.seeded, true)
			if tc.rejection == brokerredis.ScheduleRejectionInvalid {
				entries := e.dlqEntries(id)
				if len(entries) != 1 {
					t.Fatalf("DLQ rows = %d, want exactly 1", len(entries))
				}
				row := entries[0]
				if row.App != dlq.NoHandler ||
					row.Handler != dlq.NoHandler ||
					row.HandlerAttempts != 0 ||
					len(row.ReplayPayload) != 0 || row.Replayable() ||
					row.SettledAt == "" {
					t.Fatalf("invalid DLQ row = %+v, want a settled "+
						"zero-attempt non-replayable placeholder", row)
				}
			} else if rows := e.dlqEntries(id); len(rows) != 0 {
				t.Fatalf("DLQ rows = %d, want 0 (obsolete is ACKed, "+
					"never dead-lettered)", len(rows))
			}

			// When: the same message is delivered again on a fresh
			// context over the broker handle.
			checksBefore, _ := exec.counts()
			err := r.InvokeOccurrence(invocation.WithState(
				context.Background(), capture.lastHandle(t)),
				id, occ, occ.Payload())
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("redelivery error = %v, want %v (disposition "+
					"retained)", err, tc.wantErr)
			}
			if checks, calls := exec.counts(); checks != checksBefore+1 ||
				calls != 0 {
				t.Fatalf("after redelivery checks=%d calls=%d, want "+
					"%d/0", checks, calls, checksBefore+1)
			}
			if got := notices.count(); got != 0 {
				t.Fatalf("notices after redelivery = %d, want 0", got)
			}
			requirePersistedRejectionState(t, e, id, tc.seeded, true)
			wantRows := 0
			if tc.rejection == brokerredis.ScheduleRejectionInvalid {
				wantRows = 1
			}
			if rows := e.dlqEntries(id); len(rows) != wantRows {
				t.Fatalf("DLQ rows after redelivery = %d, want %d "+
					"(exactly once)", len(rows), wantRows)
			}
		})
	}
}
