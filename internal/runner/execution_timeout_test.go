//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/observability/metrics"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// blockingInvokeExecutor models an invocation that is still occupying its container:
// it signals entry once and blocks until released or canceled.
type blockingInvokeExecutor struct {
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (e *blockingInvokeExecutor) Execute(ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	e.calls.Add(1)
	select {
	case e.entered <- struct{}{}:
	default:
	}
	select {
	case <-e.release:
		return runtime.ExecutionResult{}, nil
	case <-ctx.Done():
		return runtime.ExecutionResult{}, ctx.Err()
	}
}

// TestInvocationExecutionContextCarriesWallAndHandlerTimeout pins the split
// context: the executor context is bounded by the invocation WALL horizon
// (handler timeout plus Relay's preparation/teardown allowance) and carries the
// handler timeout the runtime applies at dispatch.
func TestInvocationExecutionContextCarriesWallAndHandlerTimeout(t *testing.T) {
	const handlerTimeout = 2 * time.Second
	ctx, cancel := invocationExecutionContext(context.Background(), handlerTimeout)
	defer cancel()

	got, ok := runtime.ExecutionTimeoutFrom(ctx)
	if !ok || got != handlerTimeout {
		t.Fatalf("execution timeout = %s (present=%v), want %s", got, ok, handlerTimeout)
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("executor context has no deadline")
	}
	wall := time.Until(deadline)
	if wall <= handlerTimeout {
		t.Fatalf("wall deadline %s out is not longer than the handler timeout %s", wall, handlerTimeout)
	}
	if want := runtime.InvocationWallTimeout(handlerTimeout); wall > want+time.Second {
		t.Fatalf("wall deadline %s out exceeds the expected horizon %s", wall, want)
	}
}

// TestClaimProtectionHorizonOutlivesHandlerTimeout pins that the persisted
// running marker protects infrastructure preparation as well as handler
// execution: a reclaim after the handler timeout but before the horizon must
// still be treated as protected, so it cannot start a duplicate.
func TestClaimProtectionHorizonOutlivesHandlerTimeout(t *testing.T) {
	const handlerTimeout = 50 * time.Millisecond
	base := time.Now()
	prog := newFakeInvocationState()
	prog.setClock(func() time.Time { return base })
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	exec := &blockingInvokeExecutor{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	r := NewWithMetrics(
		[]*PreparedApp{fnWithTimeout(t, "fn", handlerTimeout, exec)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(2)
	event := map[string]any{"status": "ok"}

	firstDone := make(chan error, 1)
	go func() { firstDone <- r.Handle(ctx, "m-1", event) }()
	select {
	case <-exec.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first invocation never reached the executor")
	}

	deadline, ok := prog.runningDeadline("fn/index.run")
	if !ok {
		t.Fatal("claim did not persist a running deadline")
	}
	want := claimProtectionHorizon(handlerTimeout)
	if got := deadline.Sub(base); got != want {
		t.Fatalf("persisted running deadline = %s out, want the claim protection horizon %s", got, want)
	}

	// Past the handler timeout but well inside the horizon: a redelivery must
	// remain protected, because the invocation may still be preparing its
	// container (or executing). It must not execute again.
	prog.advance(handlerTimeout + time.Second)
	if err := r.Handle(ctx, "m-1", event); !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("redelivery inside the horizon = %v, want ErrInvocationNotEligible", err)
	}
	if calls := exec.calls.Load(); calls != 1 {
		t.Fatalf("executor calls = %d, want 1 (protected reclaim must not execute)", calls)
	}

	close(exec.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first invocation: %v", err)
	}
}

// gatedSecretProvider blocks every Resolve until the test releases it or the
// resolution context ends, signaling entry so the test can drive expiry and
// cancellation deterministically instead of sleeping.
type gatedSecretProvider struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	calls   atomic.Int32

	deadline    time.Time
	hasDeadline bool
}

func (p *gatedSecretProvider) Resolve(ctx context.Context, _ string) (string, error) {
	p.calls.Add(1)
	p.deadline, p.hasDeadline = ctx.Deadline()
	select {
	case p.entered <- struct{}{}:
	default:
	}
	select {
	case <-p.release:
		return "resolved", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (p *gatedSecretProvider) unblock() { p.once.Do(func() { close(p.release) }) }

// wallProbeExecutor records the wall deadline and handler timeout it observes
// at dispatch, so a test can prove the invocation scope created before secret
// resolution is the same one handed to Execute.
type wallProbeExecutor struct {
	calls          atomic.Int32
	deadline       time.Time
	hasDeadline    bool
	handlerTimeout time.Duration
}

func (e *wallProbeExecutor) Execute(
	ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string,
	captureResult bool) (runtime.ExecutionResult, error) {
	e.calls.Add(1)
	e.deadline, e.hasDeadline = ctx.Deadline()
	e.handlerTimeout, _ = runtime.ExecutionTimeoutFrom(ctx)
	return runtime.ExecutionResult{}, nil
}

// secretFn builds a prepared app with a secret reference and the given handler
// timeout.
func secretFn(t *testing.T, executor Executor, timeout time.Duration) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{
		name:    "user-events",
		rules:   []app.EventRule{alwaysMatchRule(timeout)},
		secrets: map[string]app.SecretRef{"TOKEN": "tok"},
	}, executor)
}

// TestHandleBoundsSecretResolutionByInvocationPreparation pins the claim/executor
// horizon across Relay's secret resolution: the wall scope starts at the
// confirmed claim, a stalled provider is bounded and cancelled inside it, and a
// failed preparation dispatches nothing. A successful slow resolution still
// carries the SAME wall scope into Execute, so the budget is never restarted or
// double-counted.
func TestHandleBoundsSecretResolutionByInvocationPreparation(t *testing.T) {
	const (
		handlerTimeout = time.Second
		invocation     = "user-events/index.run"
		eventMessage   = "1-0"
	)

	t.Run("stalled provider expires as infrastructure failure without dispatch", func(t *testing.T) {
		exec := &countingExecutor{}
		prov := &gatedSecretProvider{
			entered: make(chan struct{}, 1),
			release: make(chan struct{}),
		}
		defer prov.unblock()
		m := metrics.New()
		r := NewWithMetrics(
			[]*PreparedApp{secretFn(t, exec, handlerTimeout)},
			testutil.DiscardLogger(), m)
		r.SetSecretProvider(prov)
		r.secretWait = 20 * time.Millisecond
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		err := r.Handle(ctx, eventMessage, map[string]any{"status": "ok"})
		if err == nil {
			t.Fatal("Handle succeeded while the secret provider was stalled")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want a deadline", err)
		}
		if !errors.Is(err, runtime.ErrInfrastructureTimeout) {
			t.Fatalf("error = %v, want ErrInfrastructureTimeout (preparation, not the handler clock)", err)
		}
		if prov.calls.Load() != 1 {
			t.Fatalf("secret resolutions = %d, want 1", prov.calls.Load())
		}
		if exec.count() != 0 {
			t.Fatalf("executor calls = %d, want 0 (preparation failure must not dispatch)", exec.count())
		}
		if got := prog.attempts[invocation]; got != 1 {
			t.Fatalf("claimed attempt = %d, want 1 (the confirmed claim was spent)", got)
		}
		if len(prog.failures) != 1 {
			t.Fatalf("failures = %v, want one retry transition for the infrastructure timeout",
				prog.failures)
		}
		if got := m.Counter(metrics.MetricHandlerFailure); got != 1 {
			t.Fatalf("handler_failure_total = %d, want 1", got)
		}
	})

	t.Run("delivery cancellation leaves pending without dispatch", func(t *testing.T) {
		exec := &countingExecutor{}
		prov := &gatedSecretProvider{
			entered: make(chan struct{}, 1),
			release: make(chan struct{}),
		}
		defer prov.unblock()
		r := NewWithMetrics(
			[]*PreparedApp{secretFn(t, exec, handlerTimeout)},
			testutil.DiscardLogger(), nil)
		r.SetSecretProvider(prov)
		r.secretWait = time.Minute
		prog := newFakeInvocationState()
		deliveryCtx, cancelDelivery := context.WithCancel(
			brokerredis.WithInvocationState(context.Background(), prog))
		defer cancelDelivery()

		done := make(chan error, 1)
		go func() { done <- r.Handle(deliveryCtx, eventMessage, map[string]any{"status": "ok"}) }()
		select {
		case <-prov.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("secret resolution never started")
		}
		cancelDelivery()
		var err error
		select {
		case err = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Handle did not return after the delivery was canceled")
		}

		if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("Handle = %v, want ErrInvocationNotEligible (message stays pending)", err)
		}
		if prov.calls.Load() != 1 {
			t.Fatalf("secret resolutions = %d, want 1", prov.calls.Load())
		}
		if exec.count() != 0 {
			t.Fatalf("executor calls = %d, want 0", exec.count())
		}
		if got := prog.attempts[invocation]; got != 1 {
			t.Fatalf("claimed attempt = %d, want 1", got)
		}
		if len(prog.failures) != 0 {
			t.Fatalf("failures = %v, want none (a shutdown cancellation charges no retry)", prog.failures)
		}
		if prog.IsTerminal(invocation) {
			t.Fatalf("invocation is terminal after a shutdown cancellation")
		}
	})

	t.Run("slow resolution reuses the claim wall scope for dispatch", func(t *testing.T) {
		exec := &wallProbeExecutor{}
		prov := &gatedSecretProvider{
			entered: make(chan struct{}, 1),
			release: make(chan struct{}),
		}
		defer prov.unblock()
		r := NewWithMetrics(
			[]*PreparedApp{secretFn(t, exec, handlerTimeout)},
			testutil.DiscardLogger(), nil)
		r.SetSecretProvider(prov)
		// Longer than the wall horizon: both the provider and the executor must
		// observe the wall scope's deadline, not a fresh post-resolution one.
		r.secretWait = time.Hour
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		done := make(chan error, 1)
		go func() { done <- r.Handle(ctx, eventMessage, map[string]any{"status": "ok"}) }()
		select {
		case <-prov.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("secret resolution never started")
		}
		prov.unblock()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Handle: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Handle did not return after the provider resolved")
		}

		if exec.calls.Load() != 1 {
			t.Fatalf("executor calls = %d, want 1", exec.calls.Load())
		}
		if !prov.hasDeadline {
			t.Fatal("secret resolution ran without the invocation wall deadline")
		}
		if !exec.hasDeadline {
			t.Fatal("dispatch ran without the invocation wall deadline")
		}
		if !exec.deadline.Equal(prov.deadline) {
			t.Fatalf("dispatch wall deadline %s != resolution wall deadline %s (the wall budget restarted)",
				exec.deadline, prov.deadline)
		}
		if exec.handlerTimeout != handlerTimeout {
			t.Fatalf("dispatch handler timeout = %s, want the full %s",
				exec.handlerTimeout, handlerTimeout)
		}
	})
}
