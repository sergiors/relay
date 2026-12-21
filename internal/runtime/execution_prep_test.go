//go:build !integration && !e2e

package runtime

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/observability/metrics"
)

// holdThenRecordContainer holds its FIRST invocation until release closes and
// records the context deadline observed at every dispatch. It lets a test hold
// the pool's only slot, drive a second invocation into the capacity wait, and
// then assert exactly how much handler time the dispatch that follows the wait
// actually received.
type holdThenRecordContainer struct {
	entered chan struct{}
	release chan struct{}

	mu       sync.Mutex
	invokeAt time.Time
	deadline time.Time
	has      bool
	calls    int
}

func (c *holdThenRecordContainer) Invoke(ctx context.Context, _ string, _ []byte, _ map[string]string, captureResult bool) (ExecutionResult, error) {
	deadline, ok := ctx.Deadline()
	c.mu.Lock()
	c.calls++
	first := c.calls == 1
	c.invokeAt, c.deadline, c.has = time.Now(), deadline, ok
	c.mu.Unlock()
	if first {
		c.entered <- struct{}{}
		<-c.release
	}
	return ExecutionResult{}, nil
}

func (c *holdThenRecordContainer) discard(string) bool   { return true }
func (c *holdThenRecordContainer) discardReason() string { return "" }
func (c *holdThenRecordContainer) dead() bool            { return false }

// observed returns the deadline recorded by the LAST dispatch.
func (c *holdThenRecordContainer) observed() (invokeAt, deadline time.Time, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.invokeAt, c.deadline, c.has
}

func (c *holdThenRecordContainer) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

// deadlineWaitingContainer records the deadline observed at dispatch, then
// blocks until that context is done and returns its error, so a test can watch
// the handler deadline itself fire.
type deadlineWaitingContainer struct {
	mu       sync.Mutex
	invokeAt time.Time
	deadline time.Time
	has      bool
}

func (c *deadlineWaitingContainer) Invoke(ctx context.Context, _ string, _ []byte, _ map[string]string, captureResult bool) (ExecutionResult, error) {
	deadline, ok := ctx.Deadline()
	c.mu.Lock()
	c.invokeAt, c.deadline, c.has = time.Now(), deadline, ok
	c.mu.Unlock()
	<-ctx.Done()
	return ExecutionResult{}, ctx.Err()
}

func (c *deadlineWaitingContainer) discard(string) bool   { return true }
func (c *deadlineWaitingContainer) discardReason() string { return "" }
func (c *deadlineWaitingContainer) dead() bool            { return false }

func (c *deadlineWaitingContainer) observed() (invokeAt, deadline time.Time, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.invokeAt, c.deadline, c.has
}

// waits is the recorded acquire-waits counter for an app, the deterministic
// signal that an acquire blocked at the pool bound.
func waits(reg *metrics.Registry, app string) int64 {
	return reg.CounterLabels(metrics.MetricRuntimeContainerWaits, fnLabels(app))
}

// TestExecuteVersionCapacityWaitKeepsHandlerTimeout proves a capacity wait is
// Relay-owned preparation: with the pool at its bound, the second invocation
// blocks until the first releases its lease, and that wait — demonstrably
// longer than the handler timeout — does not shorten the handler's own
// deadline, which is derived at the dispatch that follows the wait. The waiter
// also leases the released container instead of starting a new one.
func TestExecuteVersionCapacityWaitKeepsHandlerTimeout(t *testing.T) {
	cc := newContainerCache()
	reg := metrics.New()
	cc.metrics = reg

	const handlerTimeout = 50 * time.Millisecond
	c := &holdThenRecordContainer{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	var starts atomic.Int32
	start := func() (reusableContainer, error) {
		starts.Add(1)
		return c, nil
	}

	firstDone := make(chan error, 1)
	go func() {
		_, err := cc.executeVersion(context.Background(), context.Background(), 0,
			"fn-a", "img-1", "cfg", 1, start, "h", []byte(`{}`), nil, false)
		firstDone <- err
	}()
	<-c.entered // the sole slot is now held by the first invocation

	secondStart := time.Now()
	invokeParent, wallCancel := context.WithTimeout(
		context.Background(), InvocationWallTimeout(handlerTimeout))
	defer wallCancel()
	secondDone := make(chan error, 1)
	go func() {
		_, err := cc.executeVersion(context.Background(), invokeParent, handlerTimeout,
			"fn-a", "img-1", "cfg", 1, start, "h", []byte(`{}`), nil, false)
		secondDone <- err
	}()

	// The waits counter ticks exactly when the second acquire blocks at the
	// pool bound: synchronization without a fixed sleep.
	if !pollUntil(nil, 5*time.Second, func() bool { return waits(reg, "fn-a") == 1 }) {
		t.Fatal("second acquire never blocked at the pool bound")
	}
	// The capacity wait must outlast the handler timeout before the lease is
	// freed, so any surviving handler deadline cannot have been carried over
	// from before the wait.
	if remaining := handlerTimeout - time.Since(secondStart); remaining > 0 {
		time.Sleep(remaining)
	}
	close(c.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first execute: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second execute: %v", err)
	}

	if got := starts.Load(); got != 1 {
		t.Fatalf("container starts = %d, want 1 (the waiter leases the released container, never creates)", got)
	}
	if got := waits(reg, "fn-a"); got != 1 {
		t.Fatalf("acquire waits = %d, want 1", got)
	}
	invokeAt, deadline, ok := c.observed()
	if !ok {
		t.Fatal("handler was dispatched without a deadline")
	}
	if elapsed := invokeAt.Sub(secondStart); elapsed <= handlerTimeout {
		t.Fatalf("dispatch happened %s after the wait began, want more than the handler timeout %s (the wait must outlast it)",
			elapsed, handlerTimeout)
	}
	if remaining := deadline.Sub(invokeAt); remaining < handlerTimeout/2 {
		t.Fatalf("handler deadline was %s out at dispatch, want the full ~%s (the capacity wait must not consume it)",
			remaining, handlerTimeout)
	}
}

// TestExecuteVersionCapacityWaitDeadlineIsInfrastructureTimeout proves a
// preparation deadline raised while an acquire is blocked at the pool bound is
// attributed to the acquire phase as an infrastructure timeout: the handler is
// never dispatched, the waiter never starts a container, and the error still
// unwraps to context.DeadlineExceeded.
func TestExecuteVersionCapacityWaitDeadlineIsInfrastructureTimeout(t *testing.T) {
	cc := newContainerCache()
	reg := metrics.New()
	cc.metrics = reg

	c := &holdThenRecordContainer{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	var starts atomic.Int32
	start := func() (reusableContainer, error) {
		starts.Add(1)
		return c, nil
	}

	firstDone := make(chan error, 1)
	go func() {
		_, err := cc.executeVersion(context.Background(), context.Background(), 0,
			"fn-a", "img-1", "cfg", 1, start, "h", []byte(`{}`), nil, false)
		firstDone <- err
	}()
	<-c.entered

	infraCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	secondDone := make(chan error, 1)
	go func() {
		_, err := cc.executeVersion(infraCtx, context.Background(), time.Second,
			"fn-a", "img-1", "cfg", 1, start, "h", []byte(`{}`), nil, false)
		secondDone <- err
	}()

	// The failure can only originate inside the capacity wait, so observing the
	// waits counter attributes it to that phase deterministically.
	if !pollUntil(nil, 5*time.Second, func() bool { return waits(reg, "fn-a") == 1 }) {
		t.Fatal("second acquire never blocked at the pool bound")
	}
	select {
	case err := <-secondDone:
		if !errors.Is(err, ErrInfrastructureTimeout) {
			t.Fatalf("capacity-wait deadline error = %v, want ErrInfrastructureTimeout", err)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("capacity-wait deadline error = %v, want to unwrap to context.DeadlineExceeded", err)
		}
		var infraErr *InfrastructureError
		if !errors.As(err, &infraErr) {
			t.Fatalf("capacity-wait deadline error = %v, want *InfrastructureError", err)
		}
		if infraErr.Phase != PhaseAcquire {
			t.Fatalf("phase = %q, want %q", infraErr.Phase, PhaseAcquire)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second execute never returned after its preparation deadline")
	}
	if got := starts.Load(); got != 1 {
		t.Fatalf("container starts = %d, want 1 (a timed-out waiter never starts a container)", got)
	}
	if got := c.callCount(); got != 1 {
		t.Fatalf("handler dispatches = %d, want 1 (preparation timed out before the handler ran)", got)
	}

	close(c.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first execute: %v", err)
	}
}

// TestExecuteVersionPreparationCancellationIsNotInfrastructureTimeout pins the
// classification boundary on the cancellation side: cancelling preparation (for
// example a worker shutdown) while an acquire waits for capacity reports
// context.Canceled with the acquire phase attributed, but is never marked as an
// infrastructure TIMEOUT — shutdown is not an infrastructure failure.
func TestExecuteVersionPreparationCancellationIsNotInfrastructureTimeout(t *testing.T) {
	cc := newContainerCache()
	reg := metrics.New()
	cc.metrics = reg

	c := &holdThenRecordContainer{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	var starts atomic.Int32
	start := func() (reusableContainer, error) {
		starts.Add(1)
		return c, nil
	}

	firstDone := make(chan error, 1)
	go func() {
		_, err := cc.executeVersion(context.Background(), context.Background(), 0,
			"fn-a", "img-1", "cfg", 1, start, "h", []byte(`{}`), nil, false)
		firstDone <- err
	}()
	<-c.entered

	infraCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	secondDone := make(chan error, 1)
	go func() {
		_, err := cc.executeVersion(infraCtx, context.Background(), time.Second,
			"fn-a", "img-1", "cfg", 1, start, "h", []byte(`{}`), nil, false)
		secondDone <- err
	}()

	// Cancel only once the acquire is demonstrably blocked in the capacity wait.
	if !pollUntil(nil, 5*time.Second, func() bool { return waits(reg, "fn-a") == 1 }) {
		t.Fatal("second acquire never blocked at the pool bound")
	}
	cancel()

	select {
	case err := <-secondDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled preparation error = %v, want context.Canceled", err)
		}
		if errors.Is(err, ErrInfrastructureTimeout) {
			t.Fatalf("canceled preparation error = %v, must not be marked ErrInfrastructureTimeout", err)
		}
		var infraErr *InfrastructureError
		if !errors.As(err, &infraErr) {
			t.Fatalf("canceled preparation error = %v, want *InfrastructureError", err)
		}
		if infraErr.Phase != PhaseAcquire {
			t.Fatalf("phase = %q, want %q", infraErr.Phase, PhaseAcquire)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second execute never returned after cancellation")
	}
	if got := starts.Load(); got != 1 {
		t.Fatalf("container starts = %d, want 1", got)
	}
	if got := c.callCount(); got != 1 {
		t.Fatalf("handler dispatches = %d, want 1 (cancellation landed before the handler ran)", got)
	}

	close(c.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first execute: %v", err)
	}
}

// TestExecuteVersionHandlerTimeoutIsNotInfrastructureTimeout pins the other
// half of the classification split against the real dispatch path: the handler
// deadline is derived from the carried handler timeout immediately before the
// request frame, it fires while preparation succeeded, and the resulting
// context.DeadlineExceeded is a HANDLER timeout — never an
// ErrInfrastructureTimeout and never attributed to a preparation phase.
func TestExecuteVersionHandlerTimeoutIsNotInfrastructureTimeout(t *testing.T) {
	cc := newContainerCache()
	const handlerTimeout = 40 * time.Millisecond

	c := &deadlineWaitingContainer{}
	start := func() (reusableContainer, error) { return c, nil }

	// The wall scope outlives the handler timeout by the preparation/teardown
	// margin, so the deadline the container observes can only be the handler's.
	invokeParent, wallCancel := context.WithTimeout(
		context.Background(), InvocationWallTimeout(handlerTimeout))
	defer wallCancel()

	_, err := cc.executeVersion(context.Background(), invokeParent, handlerTimeout,
		"fn-a", "img-1", "cfg", 1, start, "h", []byte(`{}`), nil, false)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("execute error = %v, want context.DeadlineExceeded (the handler timed out)", err)
	}
	if errors.Is(err, ErrInfrastructureTimeout) {
		t.Fatalf("execute error = %v, must not be classified as an infrastructure timeout", err)
	}
	var infraErr *InfrastructureError
	if errors.As(err, &infraErr) {
		t.Fatalf("execute error = %v, must not carry an infrastructure phase (the handler ran)", err)
	}

	invokeAt, deadline, ok := c.observed()
	if !ok {
		t.Fatal("handler was dispatched without a deadline")
	}
	if remaining := deadline.Sub(invokeAt); remaining < handlerTimeout/2 || remaining > handlerTimeout {
		t.Fatalf("handler deadline was %s out at dispatch, want the full ~%s (the wall scope must not leak into it)",
			remaining, handlerTimeout)
	}
}
