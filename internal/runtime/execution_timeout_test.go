package runtime

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// deadlineRecordingContainer records the context deadline it observes at the
// dispatch boundary, so a test can prove preparation did not consume the
// handler's timeout.
type deadlineRecordingContainer struct {
	mu        sync.Mutex
	invokeAt  time.Time
	deadline  time.Time
	has       bool
	discarded bool
}

func (c *deadlineRecordingContainer) Invoke(ctx context.Context, _ string, _ []byte, _ map[string]string, captureResult bool) (ExecutionResult, error) {
	deadline, ok := ctx.Deadline()
	c.mu.Lock()
	c.invokeAt, c.deadline, c.has = time.Now(), deadline, ok
	c.mu.Unlock()
	return ExecutionResult{}, nil
}

func (c *deadlineRecordingContainer) discard(string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.discarded = true
	return true
}

func (c *deadlineRecordingContainer) discardReason() string { return "" }
func (c *deadlineRecordingContainer) dead() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.discarded
}

func (c *deadlineRecordingContainer) observed() (invokeAt, deadline time.Time, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.invokeAt, c.deadline, c.has
}

// TestInvocationWallTimeoutSupportsMaxHandlerTimeout pins the wall formula at
// the largest configurable handler timeout: exactly 15m plus the fixed 2m
// preparation and 10s teardown allowance (17m10s), not a saturated value. A
// shorter rule timeout keeps the same fixed allowance.
func TestInvocationWallTimeoutSupportsMaxHandlerTimeout(t *testing.T) {
	if got, want := InvocationProtectionMargin(), 2*time.Minute+10*time.Second; got != want {
		t.Fatalf("InvocationProtectionMargin() = %s, want %s", got, want)
	}
	if got, want := InvocationWallTimeout(15*time.Minute), 17*time.Minute+10*time.Second; got != want {
		t.Fatalf("InvocationWallTimeout(15m) = %s, want %s", got, want)
	}
	if got, want := InvocationWallTimeout(6*time.Second), 2*time.Minute+16*time.Second; got != want {
		t.Fatalf("InvocationWallTimeout(6s) = %s, want %s", got, want)
	}
}

// TestExecuteVersionSlowPreparationKeepsHandlerTimeout proves Relay-owned
// preparation (capacity acquire plus container create/start) can outlast the
// configured handler timeout without shortening the handler's own deadline: the
// handler deadline is derived at the dispatch boundary, after preparation.
func TestExecuteVersionSlowPreparationKeepsHandlerTimeout(t *testing.T) {
	cc := newContainerCache()
	const handlerTimeout = 50 * time.Millisecond

	infraCtx, infraCancel := context.WithTimeout(
		context.Background(), InfrastructurePreparationTimeout)
	defer infraCancel()
	invokeParent, wallCancel := context.WithTimeout(
		context.Background(), InvocationWallTimeout(handlerTimeout))
	defer wallCancel()

	c := &deadlineRecordingContainer{}
	const prepare = 120 * time.Millisecond
	start := func() (reusableContainer, error) {
		time.Sleep(prepare)
		return c, nil
	}

	startAt := time.Now()
	if _, err := cc.executeVersion(
		infraCtx, invokeParent, handlerTimeout,
		"fn", "img", "cfg", 1, start, "handler", []byte(`{}`), nil, false); err != nil {
		t.Fatalf("executeVersion: %v", err)
	}

	invokeAt, deadline, ok := c.observed()
	if !ok {
		t.Fatal("handler was dispatched without a deadline")
	}
	if elapsed := invokeAt.Sub(startAt); elapsed < prepare {
		t.Fatalf("preparation took %s, want at least %s", elapsed, prepare)
	}
	if remaining := deadline.Sub(invokeAt); remaining < handlerTimeout/2 {
		t.Fatalf("handler deadline was %s out at dispatch, want the full ~%s (preparation must not consume it)",
			remaining, handlerTimeout)
	}
}

// TestExecuteVersionPreparationDeadlineIsInfrastructureTimeout proves a
// preparation deadline is attributed to the acquire phase as an infrastructure
// timeout while still unwrapping to context.DeadlineExceeded.
func TestExecuteVersionPreparationDeadlineIsInfrastructureTimeout(t *testing.T) {
	cc := newContainerCache()
	infraCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := func() (reusableContainer, error) {
		<-infraCtx.Done()
		return nil, infraCtx.Err()
	}
	_, err := cc.executeVersion(
		infraCtx, context.Background(), time.Second,
		"fn", "img", "cfg", 1, start, "handler", []byte(`{}`), nil, false)
	if !errors.Is(err, ErrInfrastructureTimeout) {
		t.Fatalf("error = %v, want ErrInfrastructureTimeout", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want to unwrap to context.DeadlineExceeded", err)
	}
	var infraErr *InfrastructureError
	if !errors.As(err, &infraErr) {
		t.Fatalf("error = %v, want *InfrastructureError", err)
	}
	if infraErr.Phase != PhaseAcquire {
		t.Fatalf("phase = %q, want %q", infraErr.Phase, PhaseAcquire)
	}
	if !strings.HasPrefix(err.Error(), "container acquisition:") {
		t.Fatalf("error = %q, want the acquisition phase in the message", err)
	}
}
