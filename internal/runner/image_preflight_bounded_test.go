//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// boundedPreflightExec models a preflight gate whose Docker inspection blocks
// until its context ends, recording the bounded deadline it was given. Toggling
// block lets one test prove both the timeout path and later recovery using the
// same runner/state.
type boundedPreflightExec struct {
	mu       sync.Mutex
	block    bool
	checks   int
	calls    int
	deadline time.Duration
	entered  chan struct{}
	once     sync.Once
}

func (e *boundedPreflightExec) CheckExecutionImage(
	ctx context.Context, _ *runtime.Prepared,
) error {
	e.mu.Lock()
	e.checks++
	block := e.block
	entered := e.entered
	if dl, ok := ctx.Deadline(); ok {
		e.deadline = time.Until(dl)
	}
	e.mu.Unlock()
	if entered != nil {
		e.once.Do(func() { close(entered) })
	}
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (e *boundedPreflightExec) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.mu.Lock()
	e.calls++
	e.mu.Unlock()
	return nil
}

func (e *boundedPreflightExec) setBlock(block bool) {
	e.mu.Lock()
	e.block = block
	e.mu.Unlock()
}

func (e *boundedPreflightExec) counts() (checks, calls int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.checks, e.calls
}

func (e *boundedPreflightExec) observedDeadline() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.deadline
}

// TestEventImagePreflightTimeoutLeavesPendingWithoutClaimOrImageLoss pins F1:
// the pre-claim inspection is bounded by InfrastructurePreparationTimeout; on
// timeout the delivery stays pending without claiming an attempt, without ever
// reporting image loss, and releases its concurrency slots so later work runs.
// The later recovery executes as attempt 1 (zero-retry budget untouched).
func TestEventImagePreflightTimeoutLeavesPendingWithoutClaimOrImageLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := &boundedPreflightExec{block: true}
		pf := fnWithRetries(t, "orders", 0, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		r.SetMaxConcurrentInvocations(1)
		rec := &noticeRecorder{}
		r.SetImageNotFoundNotifier(rec.record)
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(t.Context(), prog)

		err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})
		if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("Handle error = %v, want ErrInvocationNotEligible", err)
		}
		if errors.Is(err, brokerredis.ErrInvocationExhausted) || errors.Is(err, runtime.ErrImageNotFound) {
			t.Fatalf("preflight timeout = %v, must be pending and never image loss", err)
		}
		if got := rec.all(); len(got) != 0 {
			t.Fatalf("notices = %v, want none for a preflight timeout", got)
		}
		prog.mu.Lock()
		attempts := prog.attempts["orders/index.run"]
		failures := len(prog.failures)
		prog.mu.Unlock()
		if attempts != 0 || failures != 0 {
			t.Fatalf("attempts=%d failures=%d, want 0/0 (pre-claim timeout spends nothing)", attempts, failures)
		}
		checks, calls := exec.counts()
		if checks != 1 || calls != 0 {
			t.Fatalf("checks=%d calls=%d, want 1/0", checks, calls)
		}
		if dl := exec.observedDeadline(); dl <= 0 || dl > runtime.InfrastructurePreparationTimeout {
			t.Fatalf("preflight deadline = %v, want bounded by %v", dl, runtime.InfrastructurePreparationTimeout)
		}

		// Slots were released by the timeout path: with the sole global slot
		// free and the image available, the same delivery now runs as attempt 1.
		exec.setBlock(false)
		if err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"}); err != nil {
			t.Fatalf("Handle after preflight timeout: %v", err)
		}
		if !prog.IsComplete("orders/index.run") {
			t.Fatal("recovered invocation must complete")
		}
		if got := prog.attempts["orders/index.run"]; got != 1 {
			t.Fatalf("attempt after recovery = %d, want 1", got)
		}
		checks, calls = exec.counts()
		if checks != 2 || calls != 1 {
			t.Fatalf("checks=%d calls=%d after recovery, want 2/1", checks, calls)
		}
	})
}

// TestImagePreflightHonorsParentCancellation pins F1 cancellation handling: a
// parent/lifecycle cancellation during the bounded inspection leaves the work
// pending without claiming, never reports image loss, and releases slots so
// subsequent work can run.
func TestImagePreflightHonorsParentCancellation(t *testing.T) {
	exec := &boundedPreflightExec{block: true, entered: make(chan struct{})}
	pf := fnWithRetries(t, "orders", 0, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()

	cancelCtx, cancel := context.WithCancel(context.Background())
	ctx := brokerredis.WithInvocationState(cancelCtx, prog)
	done := make(chan error, 1)
	go func() {
		done <- r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})
	}()
	<-exec.entered
	cancel()
	err := <-done
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("canceled Handle error = %v, want ErrInvocationNotEligible", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) || errors.Is(err, runtime.ErrImageNotFound) {
		t.Fatalf("canceled preflight = %v, must be pending and never image loss", err)
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %v, want none for cancellation", got)
	}
	prog.mu.Lock()
	attempts := prog.attempts["orders/index.run"]
	failures := len(prog.failures)
	prog.mu.Unlock()
	if attempts != 0 || failures != 0 {
		t.Fatalf("attempts=%d failures=%d, want 0/0", attempts, failures)
	}
	checks, calls := exec.counts()
	if checks != 1 || calls != 0 {
		t.Fatalf("checks=%d calls=%d, want 1/0", checks, calls)
	}
	// The canceled delivery released its slot; a live context can now complete.
	exec.setBlock(false)
	liveCtx := brokerredis.WithInvocationState(context.Background(), prog)
	if err := r.Handle(liveCtx, "msg-1", map[string]any{"event_name": "INSERT"}); err != nil {
		t.Fatalf("Handle after cancellation: %v", err)
	}
	if !prog.IsComplete("orders/index.run") {
		t.Fatal("live delivery must complete after canceled preflight released its slot")
	}
}

// TestScheduleLocalRejectionWithPinnedActiveDescriptorUsesReserveOnly pins F3 on
// the local-rejection path: an unadmitted local template proposes a terminal
// obsolete rejection, but another replica already pinned an active descriptor.
// The runner must use the reserve-only boundary (never TryStartScheduled), so it
// observes the in-flight admission, leaves the occurrence pending, reserves no
// rejection, never inspects (preflight is irrelevant to a reserve-only path),
// and claims no attempt even while the image is missing.
func TestScheduleLocalRejectionWithPinnedActiveDescriptorUsesReserveOnly(t *testing.T) {
	exec := &imageGateExec{missing: true}
	// Local template has no schedule named cleanup, so it proposes obsolete.
	pf := schedTmplFn(t, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newReserveTrackingState()
	pinScheduleDescriptor(prog, "cleanup", "jobs.new")
	prog.hideScheduleDescOnce = true
	prog.running["fn/jobs.new"] = time.Now().Add(time.Hour)
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "m-0", "fn", "cleanup", "jobs.old", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("InvokeHandler error = %v, want ErrInvocationNotEligible", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationObsolete) || errors.Is(err, brokerredis.ErrScheduleInvalid) {
		t.Fatalf("stale rejection over an admitted occurrence = %v, must not be terminal", err)
	}
	if prog.reserveCalls != 1 || prog.tryStartScheduledCall != 0 {
		t.Fatalf("reserveCalls=%d tryStartScheduledCalls=%d, want 1/0 (never claim on reserve-only path)",
			prog.reserveCalls, prog.tryStartScheduledCall)
	}
	checks, calls := exec.counts()
	if checks != 0 || calls != 0 {
		t.Fatalf("checks=%d calls=%d, want 0/0", checks, calls)
	}
	prog.mu.Lock()
	attempts := len(prog.attempts)
	rejection := prog.rejection
	prog.mu.Unlock()
	if attempts != 0 {
		t.Fatalf("claimed attempts = %d, want 0 (no claim on reserve-only result)", attempts)
	}
	if rejection != brokerredis.ScheduleRejectionNone {
		t.Fatalf("reserved rejection = %v, want none for an admitted occurrence", rejection)
	}
	if prog.IsComplete("fn/jobs.new") || prog.IsTerminal("fn/jobs.new") {
		t.Fatal("missing image must not complete or terminalize the adopted invocation")
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %v, want none for a reserve-only pending result", got)
	}
}

// TestScheduleAdoptedDescriptorAfterTerminalBypassStillPassesPreflight pins the
// ordinary (non-rejection) post-admission gate: a proposed descriptor is
// terminal so the missing-image pre-admission gate is bypassed, but the atomic
// admission adopts a different pinned descriptor and starts it. The started
// path must pass preflight before execution and leave the occurrence pending
// (claim preserved) when the image is missing.
func TestScheduleAdoptedDescriptorAfterTerminalBypassStillPassesPreflight(t *testing.T) {
	exec := &imageGateExec{missing: true}
	pf := schedTmplFn(t, exec, sched("cleanup", "jobs.old", time.Minute, 0))
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newReserveTrackingState()
	pinScheduleDescriptor(prog, "cleanup", "jobs.new")
	prog.hideScheduleDescOnce = true
	prog.done["fn/jobs.old"] = true
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "m-0", "fn", "cleanup", "jobs.old", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("InvokeHandler error = %v, want ErrInvocationNotEligible", err)
	}
	checks, calls := exec.counts()
	if checks != 2 || calls != 0 {
		t.Fatalf("checks=%d calls=%d, want 2 (pre-admission bypass check + post-admission preflight) and 0 executions", checks, calls)
	}
	prog.mu.Lock()
	attempts := prog.attempts["fn/jobs.new"]
	prog.mu.Unlock()
	if attempts != 1 {
		t.Fatalf("adopted claim attempt = %d, want 1 (confirmed claim preserved)", attempts)
	}
	if got := rec.all(); len(got) != 1 || got[0].name != "fn" {
		t.Fatalf("notices = %v, want one image-loss hint for fn", got)
	}
}

// TestScheduleMissingImagePreservesReservedTerminalRejections pins F3's other
// half: an unadmitted local terminal rejection (obsolete/invalid) must still be
// reserved and dispositioned even when the image is missing; the gate is never
// preempted into leaving it pending.
func TestScheduleMissingImagePreservesReservedTerminalRejections(t *testing.T) {
	t.Run("obsolete", func(t *testing.T) {
		exec := &imageGateExec{missing: true}
		pf := schedTmplFn(t, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.InvokeHandler(ctx, "m-0", "fn", "cleanup", "jobs.old", []byte(`{}`))
		if !errors.Is(err, brokerredis.ErrInvocationObsolete) {
			t.Fatalf("InvokeHandler error = %v, want ErrInvocationObsolete", err)
		}
		if prog.rejection != brokerredis.ScheduleRejectionObsolete {
			t.Fatalf("reserved rejection = %v, want obsolete", prog.rejection)
		}
		checks, calls := exec.counts()
		if checks != 0 || calls != 0 {
			t.Fatalf("checks=%d calls=%d, want 0/0 (terminal rejection preserves no preflight)", checks, calls)
		}
	})
	t.Run("invalid", func(t *testing.T) {
		exec := &imageGateExec{missing: true}
		pf := occApp(t, "fn", "cleanup", "jobs.run", "0 3 * * *", time.UTC, exec)
		r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		at := time.Date(2026, 7, 1, 3, 30, 0, 0, time.UTC)
		err := r.InvokeOccurrence(ctx, "m-0", occOcc("fn", "cleanup", "jobs.run", at), []byte(`{}`))
		if !errors.Is(err, brokerredis.ErrScheduleInvalid) {
			t.Fatalf("InvokeOccurrence error = %v, want ErrScheduleInvalid", err)
		}
		if prog.rejection != brokerredis.ScheduleRejectionInvalid {
			t.Fatalf("reserved rejection = %v, want invalid", prog.rejection)
		}
		checks, calls := exec.counts()
		if checks != 0 || calls != 0 {
			t.Fatalf("checks=%d calls=%d, want 0/0", checks, calls)
		}
	})
}

func runtimeConfirmedMissingExecutionError(image string) error {
	return fmt.Errorf("%w: %w",
		runtime.ErrImageAbsentBeforeExecution, imageMissingExecutionError(image))
}

// TestPhaseStartImageNotFoundIsAmbiguousNotConfirmed pins the F4 phase boundary:
// a PhaseStart infrastructure failure that mentions a missing image does not
// prove user code never started, so it stays an ordinary failed attempt (zero
// retries exhausts) and forwards no image-loss hint.
func TestPhaseStartImageNotFoundIsAmbiguousNotConfirmed(t *testing.T) {
	runErr := &runtime.InfrastructureError{
		Phase: runtime.PhaseStart,
		Err:   fmt.Errorf("start: %w", runtime.ErrImageNotFound),
	}
	exec := &imageLossExec{err: runErr}
	pf := fnWithRetries(t, "orders", 0, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, want ordinary exhaustion for an ambiguous start failure", err)
	}
	if errors.Is(err, runtime.ErrImageAbsentBeforeExecution) {
		t.Fatalf("Handle error = %v, PhaseStart must not become confirmed pre-execution absence", err)
	}
	if !prog.IsTerminal("orders/index.run") {
		t.Fatal("ambiguous start failure must still follow normal retry/exhaustion accounting")
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("notices = %v, want none for a post-dispatch start failure", got)
	}
}

// TestEventConfirmedPostClaimMissingImagePreservesClaimAndLeavesPending pins
// F4 on the event path: positively confirmed image absence before user code
// starts is availability backpressure, not a handler failure. With zero retries
// the invocation must NOT exhaust/DLQ or record a failure backoff; the claim
// already confirmed by TryStart is preserved (attempt 1, not rolled back) and
// the delivery stays pending with one image-loss hint.
func TestEventConfirmedPostClaimMissingImagePreservesClaimAndLeavesPending(t *testing.T) {
	exec := &imageLossExec{err: runtimeConfirmedMissingExecutionError("orders:v1")}
	pf := fnWithRetries(t, "orders", 0, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "msg-1", map[string]any{"event_name": "INSERT"})
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle error = %v, want ErrInvocationNotEligible", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, must not exhaust on confirmed pre-execution absence", err)
	}
	prog.mu.Lock()
	attempts := prog.attempts["orders/index.run"]
	failures := len(prog.failures)
	prog.mu.Unlock()
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1 (confirmed claim preserved)", attempts)
	}
	if failures != 0 {
		t.Fatalf("failures = %d, want 0 (no retry backoff charged)", failures)
	}
	if prog.IsTerminal("orders/index.run") {
		t.Fatal("confirmed pre-execution absence must not terminalize the invocation")
	}
	if got := exec.callCount(); got != 1 {
		t.Fatalf("executor calls = %d, want 1", got)
	}
	if got := rec.all(); len(got) != 1 || got[0].published != pf.Prepared() {
		t.Fatalf("notices = %v, want one for the exact published generation", got)
	}
}

// TestScheduleConfirmedPostClaimMissingImagePreservesClaimAndLeavesPending pins
// F4 on the schedule path with zero retries: the admitted descriptor and claim
// are preserved, no retry/exhaustion/DLQ is charged, and the occurrence stays
// pending with one image-loss hint.
func TestScheduleConfirmedPostClaimMissingImagePreservesClaimAndLeavesPending(t *testing.T) {
	exec := &imageLossExec{err: runtimeConfirmedMissingExecutionError("fn:v1")}
	pf := schedFnRetries(t, "fn", exec, app.DefaultTimeout, 0)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	rec := &noticeRecorder{}
	r.SetImageNotFoundNotifier(rec.record)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("InvokeHandler error = %v, want ErrInvocationNotEligible", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("InvokeHandler error = %v, must not exhaust on confirmed pre-execution absence", err)
	}
	prog.mu.Lock()
	attempts := prog.attempts["fn/index.run"]
	failures := len(prog.failures)
	prog.mu.Unlock()
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1 (confirmed claim preserved)", attempts)
	}
	if failures != 0 {
		t.Fatalf("failures = %d, want 0 (no retry backoff charged)", failures)
	}
	if prog.IsTerminal("fn/index.run") {
		t.Fatal("confirmed pre-execution absence must not terminalize the invocation")
	}
	if _, ok := prog.ScheduleDescriptor(); !ok {
		t.Fatal("the admitted schedule descriptor must remain pinned")
	}
	if got := exec.callCount(); got != 1 {
		t.Fatalf("executor calls = %d, want 1", got)
	}
	if got := rec.all(); len(got) != 1 || got[0].published != pf.Prepared() {
		t.Fatalf("notices = %v, want one for the exact published generation", got)
	}
}
