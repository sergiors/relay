//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/retry"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// horizonCaptureExecutor records the wall deadline and the handler timeout its
// invocation context carries, so a test can pin the split-context contract on
// every runner entry path: a wall horizon strictly longer than the handler
// timeout, plus the handler timeout carried for dispatch-time derivation.
type horizonCaptureExecutor struct {
	mu          sync.Mutex
	wall        time.Time
	hasWall     bool
	timeout     time.Duration
	hasTimeout  bool
	invocations int
}

func (e *horizonCaptureExecutor) Execute(ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	wall, hasWall := ctx.Deadline()
	timeout, hasTimeout := runtime.ExecutionTimeoutFrom(ctx)
	e.mu.Lock()
	e.wall, e.hasWall = wall, hasWall
	e.timeout, e.hasTimeout = timeout, hasTimeout
	e.invocations++
	e.mu.Unlock()
	return conformingCapture(captureResult), nil
}

// observed returns what the LAST dispatch carried.
func (e *horizonCaptureExecutor) observed() (wall time.Time, hasWall bool, timeout time.Duration, hasTimeout bool, invocations int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.wall, e.hasWall, e.timeout, e.hasTimeout, e.invocations
}

// assertHorizonContext pins the split-context contract on one observed
// dispatch: the handler timeout arrives intact for dispatch-time derivation,
// and the executor's own deadline is the invocation WALL horizon — strictly
// longer than the handler timeout (so preparation/teardown cannot consume it)
// and bounded to that exact horizon (no unbounded context leaks through).
func assertHorizonContext(t *testing.T, exec *horizonCaptureExecutor, handlerTimeout time.Duration) {
	t.Helper()
	wall, hasWall, timeout, hasTimeout, invocations := exec.observed()
	if invocations != 1 {
		t.Fatalf("executor invocations = %d, want 1", invocations)
	}
	if !hasTimeout || timeout != handlerTimeout {
		t.Fatalf("execution timeout = %s (present=%v), want %s carried for dispatch", timeout, hasTimeout, handlerTimeout)
	}
	if !hasWall {
		t.Fatal("executor context has no deadline (the wall horizon is missing)")
	}
	remaining := time.Until(wall)
	want := runtime.InvocationWallTimeout(handlerTimeout)
	if remaining <= handlerTimeout {
		t.Fatalf("wall deadline %s out does not exceed the handler timeout %s (preparation would consume handler time)",
			remaining, handlerTimeout)
	}
	// Generous slack around the exact horizon: the deadline was built moments
	// before the executor read it, but the assertions must not flake under -race.
	if remaining > want+2*time.Second {
		t.Fatalf("wall deadline %s out exceeds the invocation wall horizon %s", remaining, want)
	}
	if remaining < want-5*time.Second {
		t.Fatalf("wall deadline %s out is shorter than the invocation wall horizon %s", remaining, want)
	}
}

// TestExecutorContextCarriesWallHorizonAndHandlerTimeoutOnEveryPath pins the
// shared execution-context contract across ALL runner entry paths — the event
// path (Handle), the schedule path (InvokeHandler), and manual invocation
// (InvokeApp): each derives the same split context, so a regression on any one
// path (for example falling back to a bare handler-timeout context, which
// would let preparation eat handler wall time) fails here. Every path runs at
// BOTH a short rule timeout and MaxTimeout: the max case proves no path clamps
// the handler timeout below MaxTimeout, so the executor observes the full 15m
// carried for dispatch and the 17m10s wall horizon derived from it.
func TestExecutorContextCarriesWallHorizonAndHandlerTimeoutOnEveryPath(t *testing.T) {
	timeouts := []struct {
		name    string
		timeout time.Duration
	}{
		{"short rule timeout", 2 * time.Second},
		{"max rule timeout", app.MaxTimeout},
	}
	for _, tc := range timeouts {
		handlerTimeout := tc.timeout
		t.Run(tc.name, func(t *testing.T) {
			t.Run("event", func(t *testing.T) {
				exec := &horizonCaptureExecutor{}
				r := NewWithMetrics([]*PreparedApp{fnWithTimeout(t, "fn", handlerTimeout, exec)},
					testutil.DiscardLogger(), nil)
				if err := r.Handle(context.Background(), "m-1", map[string]any{"status": "ok"}); err != nil {
					t.Fatalf("Handle: %v", err)
				}
				assertHorizonContext(t, exec, handlerTimeout)
			})

			t.Run("schedule", func(t *testing.T) {
				exec := &horizonCaptureExecutor{}
				r := NewWithMetrics([]*PreparedApp{schedFnRetries(t, "fn", exec, handlerTimeout, 1)},
					testutil.DiscardLogger(), nil)
				prog := newFakeInvocationState()
				ctx := brokerredis.WithInvocationState(context.Background(), prog)
				if err := r.InvokeHandler(ctx, "m-1", "fn", "sched", "index.run", []byte(`{}`)); err != nil {
					t.Fatalf("InvokeHandler: %v", err)
				}
				assertHorizonContext(t, exec, handlerTimeout)
			})

			t.Run("manual", func(t *testing.T) {
				exec := &horizonCaptureExecutor{}
				r := NewWithMetrics([]*PreparedApp{fnWithTimeout(t, "fn", handlerTimeout, exec)},
					testutil.DiscardLogger(), nil)
				invoked, _, err := r.InvokeApp(context.Background(), "fn", map[string]any{"status": "ok"})
				if err != nil {
					t.Fatalf("InvokeApp: %v", err)
				}
				if invoked != 1 {
					t.Fatalf("invoked = %d, want 1", invoked)
				}
				assertHorizonContext(t, exec, handlerTimeout)
			})
		})
	}
}

// TestScheduleClaimHorizonOutlivesHandlerTimeout is the schedule path's claim
// fencing counterpart to the event path's TestClaimProtectionHorizonOutlivesHandlerTimeout:
// the schedule admission persists the claim-protection horizon (handler timeout
// plus Relay's bounded preparation/teardown), so a redelivery after the handler
// timeout but before the horizon must still be treated as protected and must
// not start a duplicate execution while the container may still be preparing.
func TestScheduleClaimHorizonOutlivesHandlerTimeout(t *testing.T) {
	const handlerTimeout = 50 * time.Millisecond
	base := time.Now()
	prog := newFakeInvocationState()
	prog.setClock(func() time.Time { return base })

	release := make(chan struct{})
	exec := newBlockingExecutor(release)
	r := NewWithMetrics([]*PreparedApp{
		schedFnRetries(t, "fn", exec, handlerTimeout, retry.DefaultRetries),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(2) // the protected redelivery must reach the claim gate
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- r.InvokeHandler(ctx, "m-1", "fn", "sched", "index.run", []byte(`{}`))
	}()
	exec.waitEntered() // the claim is confirmed and the handler is running

	deadline, ok := prog.runningDeadline("fn/index.run")
	if !ok {
		t.Fatal("schedule claim did not persist a running deadline")
	}
	want := claimProtectionHorizon(handlerTimeout)
	if got := deadline.Sub(base); got != want {
		t.Fatalf("persisted running deadline = %s out, want the claim protection horizon %s (handler timeout plus bounded preparation/teardown)",
			got, want)
	}

	// Past the handler timeout but well inside the horizon: a redelivery must
	// remain protected, because the invocation may still be preparing its
	// container (or executing). It must not execute again.
	prog.advance(handlerTimeout + time.Second)
	if err := r.InvokeHandler(ctx, "m-1", "fn", "sched", "index.run", []byte(`{}`)); !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("redelivery inside the horizon = %v, want ErrInvocationNotEligible", err)
	}
	if got := exec.callCount(); got != 1 {
		t.Fatalf("executor calls = %d, want 1 (protected reclaim must not execute)", got)
	}

	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first invocation: %v", err)
	}
	assertNoRunnerLeak(t, r)
}

// TestMaxManualAdmissionWaitPinsBoundedAdmission pins the pre-claim admission
// budget the control socket adds to its manual-invocation deadline: the two
// sequential 30s concurrency-slot waits plus the 5s warm-budget wait.
func TestMaxManualAdmissionWaitPinsBoundedAdmission(t *testing.T) {
	if got, want := MaxManualAdmissionWait, 65*time.Second; got != want {
		t.Fatalf("MaxManualAdmissionWait = %s, want %s", got, want)
	}
}

// TestClaimProtectionHorizonSupportsMaxHandlerTimeout pins the persisted claim
// horizon for the largest allowed handler timeout: exactly the handler timeout
// plus Relay's fixed preparation/teardown allowance (17m10s), not a saturated
// value. Shorter rule timeouts keep the same fixed allowance.
func TestClaimProtectionHorizonSupportsMaxHandlerTimeout(t *testing.T) {
	if got, want := claimProtectionHorizon(app.MaxTimeout), 17*time.Minute+10*time.Second; got != want {
		t.Fatalf("claimProtectionHorizon(MaxTimeout=%s) = %s, want %s", app.MaxTimeout, got, want)
	}
	if got, want := claimProtectionHorizon(6*time.Second), 2*time.Minute+16*time.Second; got != want {
		t.Fatalf("claimProtectionHorizon(6s) = %s, want %s", got, want)
	}
}

// fixedErrorExecutor returns a canned error on every execution.
type fixedErrorExecutor struct {
	mu    sync.Mutex
	err   error
	calls int
}

func (e *fixedErrorExecutor) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	return runtime.ExecutionResult{}, e.err
}

func (e *fixedErrorExecutor) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

// TestInfrastructureTimeoutErrorFollowsRetryRules pins the settlement contract
// for a preparation failure: the typed infrastructure error reaching the runner
// is a NORMAL failed attempt, not a cancellation and not backpressure. Its
// identity (ErrInfrastructureTimeout wrapping context.DeadlineExceeded)
// survives the runner's error wrap, the claimed attempt is charged with the
// standard retry backoff when retries remain, and with no retries left it
// exhausts into the typed DLQ-driving error.
func TestInfrastructureTimeoutErrorFollowsRetryRules(t *testing.T) {
	infraErr := &runtime.InfrastructureError{
		Phase: runtime.PhaseAcquire,
		Err:   fmt.Errorf("%w: %w", runtime.ErrInfrastructureTimeout, context.DeadlineExceeded),
	}

	t.Run("retryable", func(t *testing.T) {
		exec := &fixedErrorExecutor{err: infraErr}
		r := NewWithMetrics([]*PreparedApp{fnWithTimeout(t, "fn", time.Second, exec)},
			testutil.DiscardLogger(), nil)
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})
		if err == nil {
			t.Fatal("Handle after a preparation timeout = nil, want a retryable error")
		}
		if errors.Is(err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("Handle = %v, want a recorded retry (a preparation timeout is not a protected skip)", err)
		}
		if !errors.Is(err, runtime.ErrInfrastructureTimeout) {
			t.Fatalf("Handle = %v, want the ErrInfrastructureTimeout identity to survive the wrap", err)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Handle = %v, want to unwrap to context.DeadlineExceeded", err)
		}
		if got := exec.callCount(); got != 1 {
			t.Fatalf("executor calls = %d, want 1", got)
		}
		prog.mu.Lock()
		attempts, failures, exhausted := prog.attempts["fn/index.run"], len(prog.failures), len(prog.exhausted)
		prog.mu.Unlock()
		if attempts != 1 {
			t.Fatalf("claimed attempt = %d, want 1 (the preparation failure spends it)", attempts)
		}
		if failures != 1 {
			t.Fatalf("recorded failures = %d, want exactly one retry backoff", failures)
		}
		if exhausted != 0 {
			t.Fatalf("exhausted markers = %d, want none while retries remain", exhausted)
		}
	})

	t.Run("exhausted", func(t *testing.T) {
		exec := &fixedErrorExecutor{err: infraErr}
		r := NewWithMetrics([]*PreparedApp{fnWithRetries(t, "fn", 0, exec)},
			testutil.DiscardLogger(), nil)
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})
		if err == nil {
			t.Fatal("Handle after a preparation timeout with no retries = nil, want exhaustion")
		}
		var exhausted *brokerredis.HandlerExhaustedError
		if !errors.As(err, &exhausted) {
			t.Fatalf("Handle = %v (%T), want *brokerredis.HandlerExhaustedError", err, err)
		}
		if len(exhausted.Invocations) != 1 || exhausted.Invocations[0].Attempts != 1 {
			t.Fatalf("exhausted invocations = %+v, want one at attempt 1", exhausted.Invocations)
		}
		prog.mu.Lock()
		attempts, failures := prog.attempts["fn/index.run"], len(prog.failures)
		marker, hasExhausted := prog.exhausted["fn/index.run"]
		prog.mu.Unlock()
		if attempts != 1 {
			t.Fatalf("claimed attempt = %d, want 1", attempts)
		}
		if failures != 0 {
			t.Fatalf("recorded failures = %d, want none (the final attempt exhausts instead of retrying)", failures)
		}
		if !hasExhausted || marker != 1 {
			t.Fatalf("exhausted marker = %d (present=%v), want attempt 1", marker, hasExhausted)
		}
	})
}
