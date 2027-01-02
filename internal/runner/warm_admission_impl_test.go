//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

type scheduleOrderingInvocationState struct {
	*fakeInvocationState
	log *regressionEventLog
}

type demandObservingExecutor struct {
	captureExecutor
	demanded chan runtime.WarmRequest
	admitted chan struct{}
	released chan struct{}
}

type demandTryExecutor struct {
	captureExecutor
	registrations chan runtime.WarmDemandRegistration
	requests      chan runtime.WarmRequest
	observed      chan runtime.WarmDemandRegistration
	notify        chan struct{}
	attempts      atomic.Int32
	admitted      chan struct{}
	released      chan struct{}
}

type mixedAdmissionState struct {
	mu       sync.Mutex
	pending  int
	running  int
	begins   int
	releases int
	probes   int
	executes int
	maxRun   int
}

type mixedAdmissionRegistration struct {
	state    *mixedAdmissionState
	pending  bool
	released bool
}

type mixedAdmissionExecutor struct {
	state   *mixedAdmissionState
	entered chan struct{}
	release chan struct{}
}

type protectedCapacityWaitExecutor struct {
	entered   chan struct{}
	notify    chan struct{}
	available atomic.Bool
	attempts  atomic.Int32
	executed  atomic.Int32
}

func (e *protectedCapacityWaitExecutor) AcquireWarmPermit(context.Context) (*runtime.WarmPermit, error) {
	return nil, nil
}

func (e *protectedCapacityWaitExecutor) TryAcquireWarmPermitFor(
	context.Context, runtime.WarmRequest,
) (*runtime.WarmPermit, <-chan struct{}, error) {
	if e.attempts.Add(1) == 1 {
		close(e.entered)
	}
	if !e.available.Load() {
		return nil, e.notify, nil
	}
	return nil, nil, nil
}

func (e *protectedCapacityWaitExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.executed.Add(1)
	return nil
}

type panicDemandExecutor struct {
	*demandObservingExecutor
}

func (*panicDemandExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	panic("injected executor panic")
}

func (e *demandObservingExecutor) AcquireWarmPermit(
	context.Context,
) (*runtime.WarmPermit, error) {
	return nil, nil
}

func (e *demandObservingExecutor) BeginWarmDemand(
	req runtime.WarmRequest,
) runtime.WarmDemandRegistration {
	e.demanded <- req
	return &testWarmDemandRegistration{
		admitted: e.admitted,
		released: e.released,
	}
}

func (e *demandTryExecutor) AcquireWarmPermit(
	context.Context,
) (*runtime.WarmPermit, error) {
	return nil, nil
}

func (e *demandTryExecutor) BeginWarmDemand(
	req runtime.WarmRequest,
) runtime.WarmDemandRegistration {
	registration := &testWarmDemandRegistration{
		admitted: e.admitted,
		released: e.released,
	}
	e.requests <- req
	e.registrations <- registration
	return registration
}

func (e *demandTryExecutor) TryAcquireWarmPermitFor(
	ctx context.Context,
	req runtime.WarmRequest,
) (*runtime.WarmPermit, <-chan struct{}, error) {
	e.requests <- req
	e.observed <- runtime.WarmDemandRegistrationFrom(ctx)
	if e.attempts.Add(1) == 1 {
		return nil, e.notify, nil
	}
	return nil, nil, nil
}

func (e *demandTryExecutor) Execute(
	ctx context.Context,
	prepared *runtime.Prepared,
	handler string,
	payload []byte,
	extraEnv []string,
) error {
	if demand := runtime.WarmDemandRegistrationFrom(ctx); demand != nil {
		demand.Admit()
	}
	return e.captureExecutor.Execute(ctx, prepared, handler, payload, extraEnv)
}

func (e *mixedAdmissionExecutor) AcquireWarmPermit(
	context.Context,
) (*runtime.WarmPermit, error) {
	return nil, nil
}

func (e *mixedAdmissionExecutor) BeginWarmDemand(
	runtime.WarmRequest,
) runtime.WarmDemandRegistration {
	e.state.mu.Lock()
	e.state.pending++
	e.state.begins++
	e.state.mu.Unlock()
	return &mixedAdmissionRegistration{state: e.state, pending: true}
}

func (e *mixedAdmissionExecutor) TryAcquireWarmPermitFor(
	ctx context.Context,
	_ runtime.WarmRequest,
) (*runtime.WarmPermit, <-chan struct{}, error) {
	if runtime.WarmDemandRegistrationFrom(ctx) == nil {
		return nil, nil, errors.New("warm probe missing demand registration")
	}
	e.state.mu.Lock()
	e.state.probes++
	e.state.mu.Unlock()
	return nil, nil, nil
}

func (e *mixedAdmissionExecutor) Execute(
	ctx context.Context,
	_ *runtime.Prepared,
	_ string,
	_ []byte,
	_ []string,
) error {
	registration := runtime.WarmDemandRegistrationFrom(ctx)
	demand, ok := registration.(*mixedAdmissionRegistration)
	if !ok {
		return errors.New("execution missing warm demand registration")
	}
	demand.Admit()
	e.state.mu.Lock()
	e.state.running++
	e.state.executes++
	if e.state.running > e.state.maxRun {
		e.state.maxRun = e.state.running
	}
	e.state.mu.Unlock()
	e.entered <- struct{}{}
	<-e.release
	e.state.mu.Lock()
	e.state.running--
	e.state.mu.Unlock()
	return nil
}

func (d *mixedAdmissionRegistration) Admit() {
	d.state.mu.Lock()
	defer d.state.mu.Unlock()
	if d.released || !d.pending {
		return
	}
	d.pending = false
	d.state.pending--
}

func (d *mixedAdmissionRegistration) Release() {
	d.state.mu.Lock()
	defer d.state.mu.Unlock()
	if d.released {
		return
	}
	d.released = true
	if d.pending {
		d.state.pending--
	}
	d.state.releases++
}

type testWarmDemandRegistration struct {
	admitted    chan struct{}
	released    chan struct{}
	admitOnce   sync.Once
	releaseOnce sync.Once
}

func (r *testWarmDemandRegistration) Admit() {
	r.admitOnce.Do(func() { close(r.admitted) })
}

func (r *testWarmDemandRegistration) Release() {
	r.releaseOnce.Do(func() { close(r.released) })
}

func (s *scheduleOrderingInvocationState) TryStartScheduled(
	desc brokerredis.ScheduleDescriptor,
	protectionMargin time.Duration,
	rejection brokerredis.ScheduleRejection,
	invocationFor func(brokerredis.ScheduleDescriptor) string,
) (brokerredis.ScheduleAdmission, error) {
	s.log.record("claim")
	return s.fakeInvocationState.TryStartScheduled(
		desc, protectionMargin, rejection, invocationFor)
}

func TestProtectedWarmCapacityWaitDoesNotClaimBeforeNotification(t *testing.T) {
	exec := &protectedCapacityWaitExecutor{
		entered: make(chan struct{}),
		notify:  make(chan struct{}),
	}
	pf := buildFn(fnSpec{
		name: "fn", rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = time.Minute
	state := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), state)

	done := make(chan error, 1)
	go func() {
		done <- r.Handle(ctx, "m-protected-capacity", map[string]any{"status": "ok"})
	}()
	waitRegressionSignal(t, exec.entered, "protected warm admission")
	state.mu.Lock()
	claimsBeforeWake := len(state.attempts)
	state.mu.Unlock()
	if claimsBeforeWake != 0 {
		t.Fatalf("claims before warm notification = %d, want 0", claimsBeforeWake)
	}
	if got := exec.executed.Load(); got != 0 {
		t.Fatalf("executions before warm notification = %d, want 0", got)
	}

	exec.available.Store(true)
	close(exec.notify)
	if err := waitRegressionHandle(t, done); err != nil {
		t.Fatalf("Handle after warm notification: %v", err)
	}
	state.mu.Lock()
	claimsAfterWake := len(state.attempts)
	state.mu.Unlock()
	if claimsAfterWake != 1 {
		t.Errorf("claims after warm notification = %d, want 1", claimsAfterWake)
	}
	if got := exec.executed.Load(); got != 1 {
		t.Errorf("executions after warm notification = %d, want 1", got)
	}
}

func TestProtectedWarmCapacityWaitDoesNotClaimScheduleBeforeNotification(t *testing.T) {
	exec := &protectedCapacityWaitExecutor{
		entered: make(chan struct{}),
		notify:  make(chan struct{}),
	}
	pf := occApp(
		t, "fn", "cleanup", "index.run", "0 3 * * *", time.UTC, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = time.Minute
	state := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), state)
	occurrence := occOcc(
		"fn", "cleanup", "jobs.envelope",
		time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC))

	done := make(chan error, 1)
	go func() {
		done <- r.InvokeOccurrence(ctx, "m-schedule-capacity", occurrence, []byte(`{}`))
	}()
	waitRegressionSignal(t, exec.entered, "schedule protected warm admission")
	state.mu.Lock()
	descriptorPinned := state.scheduleDesc != nil
	attemptsBeforeWake := len(state.attempts)
	state.mu.Unlock()
	if descriptorPinned || attemptsBeforeWake != 0 {
		t.Fatalf("schedule admission before warm notification pinned=%t attempts=%d, want false and zero",
			descriptorPinned, attemptsBeforeWake)
	}
	if got := exec.executed.Load(); got != 0 {
		t.Fatalf("schedule executions before warm notification = %d, want 0", got)
	}

	exec.available.Store(true)
	close(exec.notify)
	if err := waitRegressionHandle(t, done); err != nil {
		t.Fatalf("InvokeOccurrence after warm notification: %v", err)
	}
	state.mu.Lock()
	descriptor := state.scheduleDesc
	attempt := state.attempts["fn/index.run"]
	state.mu.Unlock()
	if descriptor == nil || descriptor.Handler != "index.run" || attempt != 1 {
		t.Errorf("schedule admission after warm notification descriptor=%+v attempt=%d, want pinned handler and one attempt",
			descriptor, attempt)
	}
	if got := exec.executed.Load(); got != 1 {
		t.Errorf("schedule executions after warm notification = %d, want 1", got)
	}
}

func TestImplScheduleWarmAdmissionFollowsSuccessfulPreflight(t *testing.T) {
	log := &regressionEventLog{}
	exec := newRegressionWarmExec(log)
	gate := exec.addGate("img-fn")

	pf := schedFn(t, "fn", exec, time.Second)
	pf.prepared.Image = "img-fn"
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)
	r.warmWait = time.Minute

	state := &scheduleOrderingInvocationState{
		fakeInvocationState: newFakeInvocationState(),
		log:                 log,
	}
	ctx := brokerredis.WithInvocationState(context.Background(), state)

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.InvokeHandler(ctx, "m-sched", "fn", "sched", "index.run", []byte(`{}`))
	}()
	waitRegressionSignal(t, gate.entered, "schedule image preflight to start")
	if n := exec.acquireCount("fn"); n != 0 {
		t.Errorf("schedule warm reservations while preflight is in flight = %d, want 0", n)
	}
	close(gate.release)
	if err := waitRegressionHandle(t, errCh); err != nil {
		t.Fatalf("InvokeHandler = %v, want nil", err)
	}
	want := []string{"resolve:fn", "admit:fn", "claim", "execute:fn"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Errorf("schedule event order = %v, want %v", got, want)
	}
}

func TestImplScheduleFailedPreflightNeverAcquiresWarmReservation(t *testing.T) {
	log := &regressionEventLog{}
	exec := newRegressionWarmExec(log)
	exec.setResolveErr("img-fn",
		fmt.Errorf("image preflight timeout: %w", context.DeadlineExceeded))

	pf := schedFn(t, "fn", exec, time.Second)
	pf.prepared.Image = "img-fn"
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)
	r.warmWait = time.Minute

	state := &scheduleOrderingInvocationState{
		fakeInvocationState: newFakeInvocationState(),
		log:                 log,
	}
	ctx := brokerredis.WithInvocationState(context.Background(), state)
	err := r.InvokeHandler(ctx, "m-sched", "fn", "sched", "index.run", []byte(`{}`))
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("InvokeHandler failed preflight = %v, want ErrInvocationNotEligible", err)
	}
	if n := exec.totalAcquires(); n != 0 {
		t.Errorf("schedule warm reservations after failed preflight = %d, want 0", n)
	}
	if got := log.snapshot(); !slices.Equal(got, []string{"resolve:fn"}) {
		t.Errorf("schedule event log = %v, want [resolve:fn]", got)
	}
}

func TestImplManualWarmAdmissionFollowsSuccessfulPreflight(t *testing.T) {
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

	done := make(chan error, 1)
	go func() {
		_, err := r.InvokeApp(context.Background(), "fn", map[string]any{"status": "ok"})
		done <- err
	}()
	waitRegressionSignal(t, gate.entered, "manual image preflight to start")
	if n := exec.acquireCount("fn"); n != 0 {
		t.Errorf("manual warm reservations while preflight is in flight = %d, want 0", n)
	}
	close(gate.release)
	if err := waitRegressionHandle(t, done); err != nil {
		t.Fatalf("InvokeApp = %v, want nil", err)
	}
	want := []string{"resolve:fn", "admit:fn", "execute:fn"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Errorf("manual event order = %v, want %v", got, want)
	}
}

type alphaWarmWaitExecutor struct {
	mu          sync.Mutex
	calls       map[string]int
	alphaEnter  chan struct{}
	alphaOnce   sync.Once
	alphaResume chan struct{}
}

func (e *alphaWarmWaitExecutor) AcquireWarmPermit(
	ctx context.Context,
) (*runtime.WarmPermit, error) {
	return e.AcquireWarmPermitFor(ctx, runtime.WarmRequest{})
}

func (e *alphaWarmWaitExecutor) AcquireWarmPermitFor(
	ctx context.Context, req runtime.WarmRequest,
) (*runtime.WarmPermit, error) {
	if req.App == "alpha" {
		e.alphaOnce.Do(func() { close(e.alphaEnter) })
		select {
		case <-e.alphaResume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, nil
}

func (e *alphaWarmWaitExecutor) Execute(
	_ context.Context, prepared *runtime.Prepared,
	_ string, _ []byte, _ []string,
) error {
	e.mu.Lock()
	e.calls[prepared.Name]++
	e.mu.Unlock()
	return nil
}

func (e *alphaWarmWaitExecutor) callCount(app string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls[app]
}

func TestImplEventWarmWaitHoldsNoRunnerInvocationSlot(t *testing.T) {
	exec := &alphaWarmWaitExecutor{
		calls:       map[string]int{},
		alphaEnter:  make(chan struct{}),
		alphaResume: make(chan struct{}),
	}
	alpha := buildFn(fnSpec{
		name: "alpha", rules: []app.EventRule{kindRule("alpha")},
	}, exec)
	beta := buildFn(fnSpec{
		name: "beta", rules: []app.EventRule{kindRule("beta")},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{alpha, beta}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = 10 * time.Second

	alphaDone := make(chan error, 1)
	go func() {
		alphaDone <- r.Handle(context.Background(), "m-alpha",
			map[string]any{"kind": "alpha"})
	}()
	waitRegressionSignal(t, exec.alphaEnter,
		"alpha to block in warm admission (holding no slot)")

	// With the single global slot free, beta must complete while alpha waits.
	betaDone := make(chan error, 1)
	go func() {
		betaDone <- r.Handle(context.Background(), "m-beta",
			map[string]any{"kind": "beta"})
	}()
	if err := waitRegressionHandle(t, betaDone); err != nil {
		t.Fatalf("beta Handle while alpha waits warm = %v, want nil", err)
	}
	if got := exec.callCount("beta"); got != 1 {
		t.Errorf("beta executions while alpha waits warm = %d, want 1", got)
	}
	if got := exec.callCount("alpha"); got != 0 {
		t.Errorf("alpha executions while blocked = %d, want 0", got)
	}
	close(exec.alphaResume)
	if err := waitRegressionHandle(t, alphaDone); err != nil {
		t.Fatalf("alpha Handle = %v, want nil", err)
	}
	if got := exec.callCount("alpha"); got != 1 {
		t.Errorf("alpha executions after admission = %d, want 1", got)
	}
}

func TestImplWarmDemandIsVisibleBeforeInvocationSlotWait(t *testing.T) {
	exec := &demandObservingExecutor{
		demanded: make(chan runtime.WarmRequest, 1),
		admitted: make(chan struct{}),
		released: make(chan struct{}),
	}
	pf := schedFn(t, "fn", exec, time.Second)
	pf.fn.Template.Concurrency = 2
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	holdGlobalSlot(r)
	defer releaseGlobalSlot(r)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan bool, 1)
	go func() {
		_, releaseSlots, demand, admitted, _ := r.reserveExecutionResources(ctx, pf)
		if releaseSlots != nil {
			releaseSlots()
		}
		if demand != nil {
			demand.Release()
		}
		done <- admitted
	}()

	select {
	case req := <-exec.demanded:
		if req.App != "fn" || req.Concurrency != pf.fn.Template.Concurrency {
			t.Fatalf("demand request = %+v, want fn with concurrency %d",
				req, pf.fn.Template.Concurrency)
		}
	case <-time.After(regressionGuardLimit(t)):
		t.Fatal("warm demand was not reported before slot wait")
	}
	select {
	case <-exec.admitted:
		t.Fatal("demand left pending before invocation slots were acquired")
	default:
	}
	cancel()
	select {
	case admitted := <-done:
		if admitted {
			t.Fatal("canceled slot wait unexpectedly admitted")
		}
	case <-time.After(regressionGuardLimit(t)):
		t.Fatal("slot wait did not honor cancellation")
	}
	select {
	case <-exec.released:
	case <-time.After(regressionGuardLimit(t)):
		t.Fatal("demand registration leaked after canceled slot wait")
	}
	_, local := r.concurrencySems("fn", 1)
	if got := len(local.slots); got != 0 {
		t.Errorf("per-app slots after cancellation = %d, want 0", got)
	}
}

func TestImplTryAdmissionReceivesDemandRegistration(t *testing.T) {
	exec := &demandTryExecutor{
		registrations: make(chan runtime.WarmDemandRegistration, 1),
		requests:      make(chan runtime.WarmRequest, 2),
		observed:      make(chan runtime.WarmDemandRegistration, 1),
		notify:        make(chan struct{}),
		admitted:      make(chan struct{}),
		released:      make(chan struct{}),
	}
	pf := alwaysMatchFn(t, "fn", exec)
	pf.fn.Template.Concurrency = 2
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)

	done := make(chan error, 1)
	go func() {
		done <- r.Handle(context.Background(), "m-demand-context",
			map[string]any{"status": "ok"})
	}()
	registration := <-exec.registrations
	beginRequest := <-exec.requests
	firstProbeRequest := <-exec.requests
	firstProbeRegistration := <-exec.observed

	if beginRequest.App != "fn" || beginRequest.Concurrency != 2 {
		t.Errorf("registered demand = %+v, want fn concurrency 2", beginRequest)
	}
	if firstProbeRequest.App != "fn" || firstProbeRequest.Concurrency != 2 {
		t.Errorf("first warm request = %+v, want fn concurrency 2",
			firstProbeRequest)
	}
	if firstProbeRegistration != registration {
		t.Errorf("first warm probe registration = %p, want runner-owned %p",
			firstProbeRegistration, registration)
	}

	close(exec.notify)
	secondProbeRequest := <-exec.requests
	secondProbeRegistration := <-exec.observed
	if secondProbeRequest.App != "fn" || secondProbeRequest.Concurrency != 2 {
		t.Errorf("second warm request = %+v, want fn concurrency 2",
			secondProbeRequest)
	}
	if secondProbeRegistration != registration {
		t.Errorf("second warm probe registration = %p, want runner-owned %p",
			secondProbeRegistration, registration)
	}
	if err := waitRegressionHandle(t, done); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	select {
	case <-exec.admitted:
	default:
		t.Fatal("demand registration was not marked admitted before execution")
	}
	select {
	case <-exec.released:
	default:
		t.Fatal("demand registration was not released after execution")
	}
}

func TestMixedExecutionPathsShareDemandAdmission(t *testing.T) {
	state := &mixedAdmissionState{}
	exec := &mixedAdmissionExecutor{
		state:   state,
		entered: make(chan struct{}, 4),
		release: make(chan struct{}),
	}
	pf := buildFn(fnSpec{
		name: "fn",
		rules: []app.EventRule{
			alwaysMatchRule(time.Second),
		},
		schedules: []app.Schedule{{
			Name:     "cleanup",
			Handler:  "index.run",
			Cron:     "0 3 * * *",
			Location: time.UTC,
			Timeout:  time.Second,
		}},
	}, exec)
	pf.fn.Template.Concurrency = 4
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)

	eventCtx := brokerredis.WithInvocationState(
		context.Background(), newFakeInvocationState())
	scheduleCtx := brokerredis.WithInvocationState(
		context.Background(), newFakeInvocationState())
	occurrence := occOcc(
		"fn", "cleanup", "index.run",
		time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC))
	start := make(chan struct{})
	done := make(chan error, 4)
	go func() {
		<-start
		done <- r.Handle(eventCtx, "m-mixed-event",
			map[string]any{"status": "ok"})
	}()
	go func() {
		<-start
		done <- r.InvokeOccurrence(scheduleCtx, "m-mixed-schedule",
			occurrence, []byte(`{}`))
	}()
	go func() {
		<-start
		_, err := r.InvokeApp(context.Background(), "fn",
			map[string]any{"status": "ok"})
		done <- err
	}()
	go func() {
		<-start
		done <- r.ReplayDLQ(context.Background(), "fn", "index.run",
			[]byte(`{"status":"ok"}`), "", "dlq-origin")
	}()
	close(start)

	for i := 0; i < cap(exec.entered); i++ {
		waitRegressionSignal(t, exec.entered,
			"mixed execution path to enter the executor")
	}
	state.mu.Lock()
	pending, running, probes, executes, maximum := state.pending,
		state.running, state.probes, state.executes, state.maxRun
	state.mu.Unlock()
	if pending != 0 || running != 4 || probes != 4 || executes != 4 ||
		maximum != 4 {
		t.Fatalf("mixed paths pending=%d running=%d probes=%d executes=%d max=%d, want 0/4/4/4/4",
			pending, running, probes, executes, maximum)
	}

	close(exec.release)
	for range cap(done) {
		if err := waitRegressionHandle(t, done); err != nil {
			t.Errorf("mixed execution path: %v", err)
		}
	}
	state.mu.Lock()
	pending, running, releases := state.pending, state.running, state.releases
	state.mu.Unlock()
	if pending != 0 || running != 0 || releases != 4 {
		t.Errorf("mixed path cleanup pending=%d running=%d releases=%d, want 0/0/4",
			pending, running, releases)
	}
}

func TestImplWarmDemandReleasedAfterAmbiguousClaim(t *testing.T) {
	exec := &demandObservingExecutor{
		demanded: make(chan runtime.WarmRequest, 1),
		admitted: make(chan struct{}),
		released: make(chan struct{}),
	}
	r := NewWithMetrics([]*PreparedApp{alwaysMatchFn(t, "fn", exec)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	state := newFakeInvocationState()
	state.startErr = errors.New("claim outcome unknown")
	ctx := brokerredis.WithInvocationState(context.Background(), state)

	err := r.Handle(ctx, "m-claim", map[string]any{"status": "ok"})
	if !errors.Is(err, brokerredis.ErrInvocationClaimUnconfirmed) {
		t.Fatalf("Handle error = %v, want ambiguous claim error", err)
	}
	select {
	case <-exec.released:
	case <-time.After(regressionGuardLimit(t)):
		t.Fatal("demand registration leaked after ambiguous claim")
	}
	select {
	case <-exec.admitted:
		t.Fatal("ambiguous claim incorrectly moved demand to served phase")
	default:
	}
	if handler, _ := exec.got(); handler != "" {
		t.Fatalf("ambiguous claim executed handler %q", handler)
	}
}

func TestImplWarmDemandReleasedAfterExecutionPanic(t *testing.T) {
	demandExec := &demandObservingExecutor{
		demanded: make(chan runtime.WarmRequest, 1),
		admitted: make(chan struct{}),
		released: make(chan struct{}),
	}
	exec := &panicDemandExecutor{demandObservingExecutor: demandExec}
	pf := buildFn(fnSpec{
		name: "fn", rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)

	_, err := r.InvokeApp(context.Background(), "fn", map[string]any{"status": "ok"})
	if err == nil {
		t.Fatal("InvokeApp succeeded after injected executor panic")
	}
	select {
	case <-demandExec.released:
	case <-time.After(regressionGuardLimit(t)):
		t.Fatal("demand registration leaked after executor panic")
	}
	select {
	case <-demandExec.admitted:
		t.Fatal("fake executor admitted capacity before its injected panic")
	default:
	}
}

func TestImplManualFailedPreflightNeverAcquiresWarmReservation(t *testing.T) {
	log := &regressionEventLog{}
	exec := newRegressionWarmExec(log)
	exec.setResolveErr("img-fn", fmt.Errorf("image preflight timeout: %w", context.DeadlineExceeded))

	pf := buildFn(fnSpec{
		name: "fn", image: "img-fn",
		rules: []app.EventRule{alwaysMatchRule(time.Second)},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)
	r.warmWait = time.Minute

	count, err := r.InvokeApp(context.Background(), "fn", map[string]any{"status": "ok"})
	if err == nil {
		t.Fatal("InvokeApp with failed preflight = nil, want error")
	}
	if count != 0 {
		t.Errorf("manual invoked count = %d, want 0", count)
	}
	if n := exec.totalAcquires(); n != 0 {
		t.Errorf("manual warm reservations after failed preflight = %d, want 0", n)
	}
	if got := log.snapshot(); !slices.Equal(got, []string{"resolve:fn"}) {
		t.Errorf("manual event log = %v, want [resolve:fn]", got)
	}
}
