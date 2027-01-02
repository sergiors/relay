//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// These regression tests pin the DESIRED warm-reservation ordering contract:
// a delivery resolves its execution image first, acquires its warm
// reservation only AFTER that preflight succeeded, claims its attempt, then
// executes. A reservation taken earlier can hold another app's idle container
// hostage for the whole (potentially failing) preflight window.

// regressionEventLog records the observable ordering between image preflight,
// warm reservation, attempt claim, and execution.
type regressionEventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *regressionEventLog) record(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *regressionEventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// regressionResolveGate holds one image's preflight inside
// ResolveExecutionImage until the test releases it. entered closes on entry so
// the test can sample reservation state while the preflight is in flight.
type regressionResolveGate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

// regressionWarmExec is one executor exercising all three runner seams at
// once: Execute, the image-preflight resolver, and the request-aware warm
// admitter. It records every seam call in the shared event log and counts
// acquisitions per app so a test can assert WHEN capacity is reserved.
type regressionWarmExec struct {
	log *regressionEventLog

	mu          sync.Mutex
	acquires    map[string]int
	resolves    map[string]int
	executeN    int
	gates       map[string]*regressionResolveGate
	resolveErrs map[string]error
}

func newRegressionWarmExec(log *regressionEventLog) *regressionWarmExec {
	return &regressionWarmExec{
		log:         log,
		acquires:    map[string]int{},
		resolves:    map[string]int{},
		gates:       map[string]*regressionResolveGate{},
		resolveErrs: map[string]error{},
	}
}

func (e *regressionWarmExec) addGate(image string) *regressionResolveGate {
	g := &regressionResolveGate{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	e.mu.Lock()
	e.gates[image] = g
	e.mu.Unlock()
	return g
}

func (e *regressionWarmExec) setResolveErr(image string, err error) {
	e.mu.Lock()
	e.resolveErrs[image] = err
	e.mu.Unlock()
}

func (e *regressionWarmExec) acquireCount(app string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.acquires[app]
}

func (e *regressionWarmExec) totalAcquires() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	total := 0
	for _, n := range e.acquires {
		total += n
	}
	return total
}

func (e *regressionWarmExec) resolveCount(app string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.resolves[app]
}

func (e *regressionWarmExec) executeCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.executeN
}

func (e *regressionWarmExec) AcquireWarmPermit(
	ctx context.Context,
) (*runtime.WarmPermit, error) {
	return e.AcquireWarmPermitFor(ctx, runtime.WarmRequest{})
}

func (e *regressionWarmExec) AcquireWarmPermitFor(
	_ context.Context, req runtime.WarmRequest,
) (*runtime.WarmPermit, error) {
	e.mu.Lock()
	e.acquires[req.App]++
	e.mu.Unlock()
	e.log.record("admit:" + req.App)
	return nil, nil
}

func (e *regressionWarmExec) ResolveExecutionImage(
	ctx context.Context, prepared *runtime.Prepared,
) (runtime.ExecutionImageResolution, error) {
	e.log.record("resolve:" + prepared.Name)
	e.mu.Lock()
	e.resolves[prepared.Name]++
	gate := e.gates[prepared.Image]
	err := e.resolveErrs[prepared.Image]
	e.mu.Unlock()
	if gate != nil {
		gate.once.Do(func() { close(gate.entered) })
		select {
		case <-gate.release:
		case <-ctx.Done():
			return runtime.ExecutionImageResolution{}, ctx.Err()
		}
	}
	if err != nil {
		return runtime.ExecutionImageResolution{}, err
	}
	return runtime.ExecutionImageResolution{}, nil
}

func (e *regressionWarmExec) Execute(
	_ context.Context, prepared *runtime.Prepared,
	_ string, _ []byte, _ []string,
) error {
	e.mu.Lock()
	e.executeN++
	e.mu.Unlock()
	e.log.record("execute:" + prepared.Name)
	return nil
}

// orderingInvocationState overlays the claim event on the shared log so the
// reservation's position relative to TryStart is observable.
type orderingInvocationState struct {
	*fakeInvocationState
	log *regressionEventLog
}

func (o *orderingInvocationState) TryStart(
	invocation string, timeout time.Duration,
) (bool, brokerredis.InvocationClaim, time.Duration, error) {
	o.log.record("claim")
	return o.fakeInvocationState.TryStart(invocation, timeout)
}

// regressionGuardLimit bounds a barrier wait at 30 seconds, trimmed to the
// test deadline. It is a deadlock guard, never a scheduling mechanism: every
// scenario step is driven by an explicit channel.
func regressionGuardLimit(t *testing.T) time.Duration {
	t.Helper()
	limit := 30 * time.Second
	if deadline, ok := t.Deadline(); ok {
		if remaining := time.Until(deadline) - 2*time.Second; remaining < limit {
			limit = remaining
		}
	}
	if limit < time.Second {
		limit = time.Second
	}
	return limit
}

func waitRegressionSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(regressionGuardLimit(t)):
		t.Fatalf("deadlock guard: timed out waiting for %s", what)
	}
}

func waitRegressionHandle(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(regressionGuardLimit(t)):
		t.Fatalf("deadlock guard: timed out waiting for Handle to return")
		return nil
	}
}

// kindRule matches only events whose "kind" field equals value, so two
// registered apps never both match one delivery.
func kindRule(value string) app.EventRule {
	lit := &app.Literal{Value: value}
	return app.EventRule{
		Handler: "index.run",
		Pattern: app.Pattern{
			"kind": {Alternatives: []app.Alternative{{Literal: lit}}},
		},
		Timeout: time.Second,
		Retries: app.DefaultRetries,
	}
}

// TestRegressionWarmReservationFollowsSuccessfulImagePreflight pins the
// desired admission order for an event delivery: image preflight FIRST, warm
// reservation SECOND (only after the preflight succeeded), attempt claim
// THIRD, execution LAST. While the preflight is still in flight no
// reservation may exist, so a slow or failing preflight can never hide
// another app's idle container.
func TestRegressionWarmReservationFollowsSuccessfulImagePreflight(t *testing.T) {
	log := &regressionEventLog{}
	exec := newRegressionWarmExec(log)
	gate := exec.addGate("img-fn")

	pf := buildFn(fnSpec{
		name: "fn", image: "img-fn",
		rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)
	r.warmWait = time.Minute

	state := &orderingInvocationState{
		fakeInvocationState: newFakeInvocationState(),
		log:                 log,
	}
	ctx := brokerredis.WithInvocationState(context.Background(), state)

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Handle(
			ctx, "msg-reserve-after-preflight", map[string]any{"status": "ok"},
		)
	}()

	waitRegressionSignal(t, gate.entered, "image preflight to start")
	if n := exec.acquireCount("fn"); n != 0 {
		t.Errorf("warm reservations acquired while image preflight is still "+
			"in flight = %d, want 0 (the reservation must follow a successful "+
			"preflight)", n)
	}
	close(gate.release)

	if err := waitRegressionHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if n := exec.resolveCount("fn"); n != 1 {
		t.Errorf("image preflight resolutions = %d, want 1", n)
	}
	if n := exec.executeCount(); n != 1 {
		t.Errorf("executions = %d, want 1", n)
	}
	if !state.IsComplete("fn/index.run") {
		t.Error("invocation was not marked complete")
	}
	want := []string{"resolve:fn", "admit:fn", "claim", "execute:fn"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Errorf("event order = %v, want %v (preflight, then reservation, "+
			"then claim, then execute)", got, want)
	}
}

// TestRegressionFailedImagePreflightNeverAcquiresWarmReservation pins the
// other half of the late-reservation contract: when image preflight fails
// (bounded timeout here), the delivery stays pending with no attempt and NO
// warm reservation was ever acquired. A failed preflight must not touch
// capacity, not even transiently.
func TestRegressionFailedImagePreflightNeverAcquiresWarmReservation(t *testing.T) {
	log := &regressionEventLog{}
	exec := newRegressionWarmExec(log)
	exec.setResolveErr("img-fn",
		fmt.Errorf("image preflight timeout: %w", context.DeadlineExceeded))

	pf := buildFn(fnSpec{
		name: "fn", image: "img-fn",
		rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)
	r.warmWait = time.Minute

	state := &orderingInvocationState{
		fakeInvocationState: newFakeInvocationState(),
		log:                 log,
	}
	ctx := brokerredis.WithInvocationState(context.Background(), state)

	err := r.Handle(ctx, "msg-failed-preflight", map[string]any{"status": "ok"})
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle with failed preflight = %v, want ErrInvocationNotEligible",
			err)
	}
	if n := exec.resolveCount("fn"); n != 1 {
		t.Errorf("image preflight resolutions = %d, want 1", n)
	}
	if n := exec.executeCount(); n != 0 {
		t.Errorf("executions = %d, want 0", n)
	}
	state.mu.Lock()
	attempts := len(state.attempts)
	failures := len(state.failures)
	exhausted := len(state.exhausted)
	state.mu.Unlock()
	if attempts != 0 || failures != 0 || exhausted != 0 {
		t.Errorf("attempts=%d failures=%d exhausted=%d, want none "+
			"(pending without a claim)", attempts, failures, exhausted)
	}
	if n := exec.totalAcquires(); n != 0 {
		t.Errorf("warm reservations acquired although image preflight failed "+
			"= %d, want 0 (only a successful preflight may reserve capacity)", n)
	}
	want := []string{"resolve:fn"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Errorf("event order = %v, want %v (a failed preflight reserves "+
			"nothing)", got, want)
	}
}

// TestRegressionA2PreflightHoldsNoReservationWhileBRuns pins the cascade
// constraint: while delivery A2 is held inside its image preflight it holds
// NO warm reservation, so delivery B can still reach its own app's idle
// capacity and completes untouched. An admission-time reservation by A2 would
// hide B's compatible idle container and force B to displace a third app's
// container instead (the cascade where C does not survive).
func TestRegressionA2PreflightHoldsNoReservationWhileBRuns(t *testing.T) {
	log := &regressionEventLog{}
	exec := newRegressionWarmExec(log)
	alphaGate := exec.addGate("img-alpha")

	alpha := buildFn(fnSpec{
		name: "alpha", image: "img-alpha",
		rules: []app.EventRule{kindRule("alpha")},
	}, exec)
	beta := buildFn(fnSpec{
		name: "beta", image: "img-beta",
		rules: []app.EventRule{kindRule("beta")},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{alpha, beta}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)
	r.warmWait = time.Minute

	state := &orderingInvocationState{
		fakeInvocationState: newFakeInvocationState(),
		log:                 log,
	}
	ctx := brokerredis.WithInvocationState(context.Background(), state)

	alphaErr := make(chan error, 1)
	go func() {
		alphaErr <- r.Handle(ctx, "msg-alpha", map[string]any{"kind": "alpha"})
	}()

	waitRegressionSignal(t, alphaGate.entered,
		"alpha image preflight to start")
	if n := exec.acquireCount("alpha"); n != 0 {
		t.Errorf("A2 warm reservations while its image preflight is in "+
			"flight = %d, want 0 (an in-flight preflight must not hide B's "+
			"idle capacity)", n)
	}

	// B runs to completion while A2's preflight is still held.
	if err := r.Handle(ctx, "msg-beta", map[string]any{"kind": "beta"}); err != nil {
		t.Fatalf("beta Handle while A2 preflight in flight = %v, want nil", err)
	}
	if n := exec.executeCount(); n != 1 {
		t.Errorf("executions after beta = %d, want 1", n)
	}
	if n := exec.acquireCount("beta"); n != 1 {
		t.Errorf("beta warm reservations = %d, want 1", n)
	}
	if n := exec.acquireCount("alpha"); n != 0 {
		t.Errorf("A2 warm reservations after B completed = %d, want 0 "+
			"(A2 holds nothing while preflighting)", n)
	}

	close(alphaGate.release)
	if err := waitRegressionHandle(t, alphaErr); err != nil {
		t.Fatalf("alpha Handle = %v, want nil", err)
	}
	if n := exec.acquireCount("alpha"); n != 1 {
		t.Errorf("alpha warm reservations after successful preflight = %d, "+
			"want 1", n)
	}
	if n := exec.executeCount(); n != 2 {
		t.Errorf("total executions = %d, want 2", n)
	}
}
