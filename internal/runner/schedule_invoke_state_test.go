//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/retry"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// stateProbeExecutor records whether the invocation was protected by an active
// running marker at the moment it executed, and how many times it ran. It lets
// tests assert that TryStart persisted the running deadline BEFORE execution.
type stateProbeExecutor struct {
	mu        sync.Mutex
	calls     int
	runningAt bool
	probe     func() (bool, bool) // returns (running, ok) for the invocation
}

func (e *stateProbeExecutor) Execute(ctx context.Context, prepared *runtime.Prepared, handler string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	if e.probe != nil {
		running, ok := e.probe()
		if ok {
			e.runningAt = running
		}
	}
	return runtime.ExecutionResult{}, nil
}

func (e *stateProbeExecutor) got() (int, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls, e.runningAt
}

// TestInvokeHandlerTryStartWritesRunningBeforeExecution verifies that with
// invocation state present, TryStart persists a running marker (attempt 1) for
// the "<app>/<handler>" invocation BEFORE the executor runs.
func TestInvokeHandlerTryStartWritesRunningBeforeExecution(t *testing.T) {
	prog := newFakeInvocationState()
	exec := &stateProbeExecutor{probe: func() (bool, bool) {
		_, ok := prog.runningDeadline("fn/index.run")
		return ok, ok
	}}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`)); err != nil {
		t.Fatalf("InvokeHandler: %v", err)
	}
	calls, runningAt := exec.got()
	if calls != 1 {
		t.Fatalf("executor calls = %d, want 1", calls)
	}
	if !runningAt {
		t.Fatalf("running marker was not persisted before the executor ran")
	}
	// Attempt 1 was started.
	if got := prog.attempts["fn/index.run"]; got != 1 {
		t.Fatalf("attempt = %d, want 1", got)
	}
	if !prog.IsComplete("fn/index.run") {
		t.Fatalf("invocation should be marked complete after success")
	}
}

// TestInvokeHandlerSuccessMarksComplete verifies a successful execution marks
// the invocation complete and returns nil.
func TestInvokeHandlerSuccessMarksComplete(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`)); err != nil {
		t.Fatalf("InvokeHandler: %v", err)
	}
	if !prog.IsComplete("fn/index.run") {
		t.Fatalf("invocation should be marked complete after success")
	}
	if len(prog.marks) != 1 || prog.marks[0] != "fn/index.run" {
		t.Fatalf("marks = %v, want [fn/index.run]", prog.marks)
	}
	if exec.count() != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.count())
	}
}

// TestInvokeHandlerFailureRecordsRetryBackoff verifies a failed attempt (with a
// retryable budget left) records the attempt-1 backoff (1m) and returns a plain
// retryable error, not an exhausted or not-eligible one.
func TestInvokeHandlerFailureRecordsRetryBackoff(t *testing.T) {
	exec := &countingExecutor{fail: true}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if err == nil {
		t.Fatal("expected InvokeHandler to fail")
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("err = %v, must NOT be ErrInvocationExhausted", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("err = %v, must NOT be ErrInvocationNotEligible", err)
	}
	if len(prog.failures) != 1 {
		t.Fatalf("failures = %v, want one RecordFailure", prog.failures)
	}
	if prog.failures[0] != time.Minute {
		t.Fatalf("failure backoff = %s, want 1m", prog.failures[0])
	}
	if prog.IsComplete("fn/index.run") {
		t.Fatalf("invocation must not be marked after failure")
	}
	if prog.IsTerminal("fn/index.run") {
		t.Fatalf("invocation must not be terminal (retryable) after attempt 1")
	}
}

// TestInvokeHandlerExhaustedAfterRetries verifies that a failure at attempt >=
// 1+retries marks the invocation exhausted and returns an error wrapping
// brokerredis.ErrInvocationExhausted (the stream routes the schedule message to the
// DLQ).
func TestInvokeHandlerExhaustedAfterRetries(t *testing.T) {
	exec := &countingExecutor{fail: true}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, 0)}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("err = %v, want ErrInvocationExhausted", err)
	}
	if !prog.IsTerminal("fn/index.run") {
		t.Fatalf("invocation should be terminal (exhausted) after retries:0 failure")
	}
	if len(prog.failures) != 0 {
		t.Fatalf("failures = %v, want none (exhausted, not retried)", prog.failures)
	}
	if got := prog.exhausted["fn/index.run"]; got != 1 {
		t.Fatalf("exhausted attempts = %d, want 1", got)
	}
}

// TestInvokeHandlerSkipsCompletedOnRedelivery verifies a pre-marked "ok"
// invocation is not executed and InvokeHandler returns nil (the stream ACKs and
// clears state).
func TestInvokeHandlerSkipsCompletedOnRedelivery(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	prog.done["fn/index.run"] = true
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`)); err != nil {
		t.Fatalf("InvokeHandler: %v (want nil so the stream ACKs)", err)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (skipped)", exec.count())
	}
}

// TestInvokeHandlerProtectedRunningNotEligible verifies that when TryStart
// reports a protected invocation (wait > 0), the executor is not called and the
// returned error wraps brokerredis.ErrInvocationNotEligible (the stream leaves the
// message pending).
func TestInvokeHandlerProtectedRunningNotEligible(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	now := time.Now()
	prog.setClock(func() time.Time { return now })
	// Mark the invocation protected by a future retry backoff so TryStart reports
	// not started with wait > 0.
	prog.nextAt["fn/index.run"] = now.Add(time.Hour)
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("err = %v, want ErrInvocationNotEligible", err)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (protected invocation skipped)", exec.count())
	}
}

// TestInvokeHandlerSlotTimeoutLeavesPending verifies that when the per-app
// concurrency slot is held and no slot frees within the (test-overridden)
// slotWait, InvokeHandler returns ErrInvocationNotEligible and writes NO state
// (no TryStart, no RecordFailure, no MarkComplete) — a slot timeout is never an
// attempt.
func TestInvokeHandlerSlotTimeoutLeavesPending(t *testing.T) {
	release := make(chan struct{})
	holding := newBlockingExecutor(release)
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", holding, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.slotWait = 50 * time.Millisecond

	// First invocation acquires the single per-app slot and blocks.
	firstDone := make(chan struct{})
	go func() {
		_ = r.InvokeHandler(context.Background(), "1-0", "fn", "sched", "index.run", []byte(`{}`))
		close(firstDone)
	}()
	holding.waitEntered()

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("err = %v, want ErrInvocationNotEligible (slot timeout)", err)
	}
	// No state written: no attempts started, no marks, no failures.
	if len(prog.attempts) != 0 {
		t.Fatalf("attempts = %v, want none (slot timeout is not an attempt)", prog.attempts)
	}
	if len(prog.marks) != 0 || len(prog.failures) != 0 {
		t.Fatalf("marks=%v failures=%v, want none after slot timeout", prog.marks, prog.failures)
	}

	close(release)
	<-firstDone
}

// TestInvokeHandlerObsoleteAppRemoved verifies that on the production
// (state-carrying) path, an occurrence for an app NO LONGER in the registry
// RESERVES a terminal OBSOLETE rejection (so a concurrent admission by another
// replica cannot be raced into an ACK/DLQ) and returns a wrapped
// brokerredis.ErrInvocationObsolete — the stream ACKs the message instead of retrying
// it forever or dead-lettering it. No handler attempt is claimed and no
// descriptor is pinned.
func TestInvokeHandlerObsoleteAppRemoved(t *testing.T) {
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	// Registry WITHOUT the app: NewWithMetrics with an empty set.
	r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)

	err := r.InvokeHandler(ctx, "1-0", "ghost", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationObsolete) {
		t.Fatalf("err = %v, want wrapped ErrInvocationObsolete", err)
	}
	if prog.rejection != brokerredis.ScheduleRejectionObsolete {
		t.Fatalf("reserved rejection = %v, want obsolete (the rejection must be reserved before the ACK)", prog.rejection)
	}
	if len(prog.attempts) != 0 || len(prog.marks) != 0 || len(prog.failures) != 0 || len(prog.exhausted) != 0 {
		t.Fatalf("invocation state was touched: attempts=%v marks=%v failures=%v exhausted=%v",
			prog.attempts, prog.marks, prog.failures, prog.exhausted)
	}
}

// TestInvokeHandlerObsoleteScheduleRemoved verifies that on the production path,
// an occurrence whose app is present and available but whose SCHEDULE NAME
// is no longer in the current template's Schedules is obsolete: returns wrapped
// brokerredis.ErrInvocationObsolete, no TryStart, and the executor is never called.
func TestInvokeHandlerObsoleteScheduleRemoved(t *testing.T) {
	exec := &countingExecutor{}
	// Build a prepared app whose template has NO schedule entries at all.
	pf := NewPrepared(
		app.App{
			Name: "fn",
			Template: &app.Template{
				Runtime: "nodejs24.x",
				Events:  []app.EventRule{{Handler: "index.run", Pattern: app.Pattern{}}},
			},
		},
		&runtime.Prepared{Name: "fn", Image: "x"},
		exec,
	)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationObsolete) {
		t.Fatalf("err = %v, want wrapped ErrInvocationObsolete", err)
	}
	if len(prog.attempts) != 0 {
		t.Fatalf("TryStart was called (attempts=%v); obsolete occurrence must not claim", prog.attempts)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (obsolete schedule must not execute)", exec.count())
	}
}

// TestInvokeHandlerHandlerChangeRunsCurrentHandler pins the name-based behavior on
// a handler change: the occurrence's recorded handler is stale (jobs.old), but its
// SCHEDULE NAME still exists in the current template with a NEW handler
// (jobs.new). The occurrence is NOT obsolete; the schedule's current handler runs,
// at the schedule's current timeout/retries.
func TestInvokeHandlerHandlerChangeRunsCurrentHandler(t *testing.T) {
	exec := &captureExecutor{}
	pf := NewPrepared(
		app.App{
			Name: "fn",
			Template: &app.Template{
				Runtime: "nodejs24.x",
				Schedules: []app.Schedule{
					{Name: "cleanup", Handler: "jobs.new", Cron: "0 3 * * *", Location: time.UTC, Timeout: app.DefaultTimeout, Retries: 0},
				},
			},
		},
		&runtime.Prepared{Name: "fn", Image: "x"},
		exec,
	)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// The occurrence records the OLD handler under the SAME schedule name.
	if err := r.InvokeHandler(ctx, "1-0", "fn", "cleanup", "jobs.old", []byte(`{}`)); err != nil {
		t.Fatalf("InvokeHandler: %v", err)
	}
	handler, _ := exec.got()
	if handler != "jobs.new" {
		t.Fatalf("executed handler = %q, want the schedule's current handler jobs.new", handler)
	}
	if !prog.IsComplete("fn/jobs.new") {
		t.Fatalf("the current handler invocation should be complete")
	}
}

// TestInvokeHandlerRemovingOneSharedHandlerScheduleDoesNotObsoleteAnother pins the
// shared-handler case: two schedules share handler jobs.shared under names "a"
// and "b". Removing name "b" leaves name "a" valid; an occurrence for "a" is not
// obsolete and runs. (Also: an occurrence for the removed name "b" IS obsolete.)
func TestInvokeHandlerRemovingOneSharedHandlerScheduleDoesNotObsoleteAnother(t *testing.T) {
	exec := &captureExecutor{}
	pf := NewPrepared(
		app.App{
			Name: "fn",
			Template: &app.Template{
				Runtime: "nodejs24.x",
				Schedules: []app.Schedule{
					{Name: "a", Handler: "jobs.shared", Cron: "0 3 * * *", Location: time.UTC, Timeout: app.DefaultTimeout},
				},
			},
		},
		&runtime.Prepared{Name: "fn", Image: "x"},
		exec,
	)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.InvokeHandler(ctx, "1-0", "fn", "a", "jobs.shared", []byte(`{}`)); err != nil {
		t.Fatalf("surviving schedule must run: %v", err)
	}
	if !prog.IsComplete("fn/jobs.shared") {
		t.Fatal("occurrence for the surviving name should complete")
	}

	// The removed name "b" is obsolete, even though its handler still exists under
	// name "a".
	prog2 := newFakeInvocationState()
	ctx2 := brokerredis.WithInvocationState(context.Background(), prog2)
	err := r.InvokeHandler(ctx2, "1-1", "fn", "b", "jobs.shared", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationObsolete) {
		t.Fatalf("err = %v, want ErrInvocationObsolete for the removed schedule name", err)
	}
}

// TestInvokeHandlerUnavailableAppStillRetryable is the regression for the
// conflation bug: an app that IS still in the registry but is temporarily
// unavailable (image build failed at startup/reconcile) must NOT be treated as
// obsolete — it returns a plain retryable error, NOT ErrInvocationObsolete (and
// not NotEligible/Exhausted), so the stream leaves the message pending. No
// TryStart (the unavailable branch returns before claiming).
func TestInvokeHandlerUnavailableAppStillRetryable(t *testing.T) {
	r := NewWithMetrics(
		[]*PreparedApp{NewUnavailable(app.App{Name: "broken", Template: &app.Template{Runtime: "nodejs24.x"}})},
		testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "broken", "sched", "index.run", []byte(`{}`))
	if err == nil {
		t.Fatal("expected InvokeHandler to fail for an unavailable function")
	}
	if errors.Is(err, brokerredis.ErrInvocationObsolete) {
		t.Fatalf("err = %v, must NOT be ErrInvocationObsolete (function still configured, just unavailable)", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) || errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("err = %v, must NOT be NotEligible/Exhausted (unavailable is a plain retryable error)", err)
	}
	if len(prog.attempts) != 0 || len(prog.marks) != 0 || len(prog.failures) != 0 {
		t.Fatalf("invocation state was touched for an unavailable function: attempts=%v marks=%v failures=%v",
			prog.attempts, prog.marks, prog.failures)
	}
}

// TestInvokeHandlerClaimErrorLeavesPendingAndSkipsHandler pins the schedule
// path's ambiguous-claim contract: a TryStart error returns
// ErrInvocationNotEligible (the stream leaves the message pending) and never
// executes the handler, with no retry/exhaustion accounting.
func TestInvokeHandlerClaimErrorLeavesPendingAndSkipsHandler(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	prog.startErr = errors.New("redis down")
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("err = %v, want ErrInvocationNotEligible (pending, no ACK/DLQ)", err)
	}
	if !errors.Is(err, brokerredis.ErrInvocationClaimUnconfirmed) {
		t.Fatalf("err = %v, want a distinguishable ErrInvocationClaimUnconfirmed", err)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (ambiguous claim must not execute)", exec.count())
	}
	if len(prog.marks) != 0 || len(prog.failures) != 0 || len(prog.exhausted) != 0 {
		t.Fatalf("no handler attempt was confirmed, so state must be untouched: marks=%v failures=%v exhausted=%v",
			prog.marks, prog.failures, prog.exhausted)
	}
}

// TestInvokeHandlerWithoutStateStillExecutes verifies that with no invocation
// state in ctx, the legacy behavior is preserved: the executor runs, a success
// returns nil, and no state methods are touched.
func TestInvokeHandlerWithoutStateStillExecutes(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)

	if err := r.InvokeHandler(context.Background(), "1-0", "fn", "sched", "index.run", []byte(`{}`)); err != nil {
		t.Fatalf("InvokeHandler: %v", err)
	}
	if exec.count() != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.count())
	}

	// A failing no-state invocation returns a plain error.
	rfail := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", &countingExecutor{fail: true}, app.DefaultTimeout, retry.DefaultRetries)}, testutil.DiscardLogger(), nil)
	err := rfail.InvokeHandler(context.Background(), "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if err == nil {
		t.Fatal("expected no-state failure to return an error")
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) || errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("no-state failure err = %v, want plain", err)
	}
}

// TestInvokeHandlerRespectsScheduleRetries pins that the exhaustion decision
// comes from the template's schedule Retries: a schedule with retries:0 fails
// once and exhausts on attempt 1 (no RecordFailure), while a schedule with
// retries:4 marks the first failure retryable (RecordFailure).
func TestInvokeHandlerRespectsScheduleRetries(t *testing.T) {
	// retries: 0 → a single failure exhausts immediately.
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	r0 := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", &countingExecutor{fail: true}, app.DefaultTimeout, 0)}, testutil.DiscardLogger(), nil)
	if err := r0.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`)); !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("retries:0 err = %v, want ErrInvocationExhausted", err)
	}
	if len(prog.failures) != 0 || !prog.IsTerminal("fn/index.run") {
		t.Fatalf("retries:0 should exhaust (failures=%v terminal=%v)", prog.failures, prog.IsTerminal("fn/index.run"))
	}

	// retries: 4 → a single failure is retryable (recorded backoff), not terminal.
	prog2 := newFakeInvocationState()
	ctx2 := brokerredis.WithInvocationState(context.Background(), prog2)
	r4 := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", &countingExecutor{fail: true}, app.DefaultTimeout, 4)}, testutil.DiscardLogger(), nil)
	if err := r4.InvokeHandler(ctx2, "1-0", "fn", "sched", "index.run", []byte(`{}`)); err == nil || errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("retries:4 first-failure err = %v, want plain retryable", err)
	}
	if len(prog2.failures) != 1 || prog2.IsTerminal("fn/index.run") {
		t.Fatalf("retries:4 should be retryable (failures=%v terminal=%v)", prog2.failures, prog2.IsTerminal("fn/index.run"))
	}
}

// TestInvokeHandlerExhaustionCarriesHandlerAttempts pins that the schedule path's
// terminal exhaustion error is a *brokerredis.HandlerExhaustedError carrying the
// exhausted handler attempt, so the stream can attribute the DLQ
// handler_attempts from the handler retry state. With retries:0 the single failed
// attempt exhausts and the typed error reports attempt 1.
func TestInvokeHandlerExhaustionCarriesHandlerAttempts(t *testing.T) {
	exec := &countingExecutor{fail: true}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, 0)}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	var exhausted *brokerredis.HandlerExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("err = %v (%T), want *brokerredis.HandlerExhaustedError", err, err)
	}
	if len(exhausted.Invocations) != 1 || exhausted.Invocations[0].Attempts != 1 {
		t.Fatalf("Invocations = %+v, want one with attempts 1 (retries:0 → exhaustion on attempt 1)", exhausted.Invocations)
	}
	if exhausted.Invocations[0].App != "fn" || exhausted.Invocations[0].Handler != "index.run" {
		t.Fatalf("exhausted invocation = %+v, want fn/index.run", exhausted.Invocations[0])
	}
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("err = %v, want it to wrap brokerredis.ErrInvocationExhausted", err)
	}
}

// TestInvokeHandlerTerminalSkipCarriesExhaustedAttempts pins the redelivery
// terminal-skip path: when the invocation already carries an exhausted marker
// (exhausted:5), a redelivery must not re-run it and must return a typed
// *brokerredis.HandlerExhaustedError reporting the persisted exhausted attempt count
// (5), read back from TryStart.
func TestInvokeHandlerTerminalSkipCarriesExhaustedAttempts(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, app.DefaultTimeout, 0)}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	prog.exhausted["fn/index.run"] = 5
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	var exhausted *brokerredis.HandlerExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("err = %v (%T), want *brokerredis.HandlerExhaustedError", err, err)
	}
	if len(exhausted.Invocations) != 1 || exhausted.Invocations[0].Attempts != 5 {
		t.Fatalf("Invocations = %+v, want one with attempts 5 (persisted exhausted attempt)", exhausted.Invocations)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (terminal skip)", exec.count())
	}
}
