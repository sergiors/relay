//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// --- fake execution reservation admitter ---

// scriptedReserver is a fake executionReservationAdmitter: it answers the
// production admission scheduler's runtime queries from a test-supplied
// decision function, so the real admissionScheduler drives combined
// slot/runtime admission without a Docker daemon. Reserved outcomes carry a
// zero runtime.ExecutionReservation whose Release is an idempotent no-op.
// inner, when set, receives Execute (so execution can be gated); otherwise
// Execute succeeds immediately.
type scriptedReserver struct {
	mu          sync.Mutex
	calls       int
	resolves    int
	allowCalls  []bool
	resolveHook func()
	decide      func(allowReplacement bool, call int) runtime.ExecutionTryResult
	inner       Executor
}

func (f *scriptedReserver) Execute(
	ctx context.Context, prepared *runtime.Prepared, handler string,
	payload []byte, env []string,
) error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.inner != nil {
		return f.inner.Execute(ctx, prepared, handler, payload, env)
	}
	return nil
}

func (f *scriptedReserver) ResolveExecutionRequest(
	_ context.Context, _ *runtime.Prepared, _ []string, allow bool,
) runtime.ExecutionReservationRequest {
	f.mu.Lock()
	f.resolves++
	hook := f.resolveHook
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return runtime.ExecutionReservationRequest{AllowReplacement: allow}
}

func (f *scriptedReserver) TryReserveExecution(
	req runtime.ExecutionReservationRequest,
) runtime.ExecutionTryResult {
	f.mu.Lock()
	f.allowCalls = append(f.allowCalls, req.AllowReplacement)
	call := len(f.allowCalls)
	decide := f.decide
	f.mu.Unlock()
	return decide(req.AllowReplacement, call)
}

func (f *scriptedReserver) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *scriptedReserver) resolveCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resolves
}

func (f *scriptedReserver) tryCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.allowCalls)
}

// allowHistory returns every AllowReplacement flag TryReserveExecution saw, in
// call order, so a test can pin the replacement-authorization sequence.
func (f *scriptedReserver) allowHistory() []bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]bool(nil), f.allowCalls...)
}

func execReserved() runtime.ExecutionTryResult {
	return runtime.ExecutionTryResult{
		Outcome:     runtime.ExecutionReservedReuse,
		Reservation: &runtime.ExecutionReservation{},
	}
}

func execUnavailable() runtime.ExecutionTryResult {
	return runtime.ExecutionTryResult{
		Outcome: runtime.ExecutionTemporarilyUnavailable,
	}
}

// reserverApp builds an always-matching app whose executor is the given
// reservation admitter, one rule, per-app concurrency 1.
func reserverApp(t *testing.T, name string, res *scriptedReserver) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{
		name:        name,
		image:       "img-" + name,
		concurrency: 1,
		rules:       []app.EventRule{alwaysMatchRule(parallelRuleTimeout)},
	}, res)
}

// --- scheduler introspection (same-package, read under the scheduler lock) ---

// schedPending counts the coordinator's tasks awaiting admission.
func schedPending(r *Runner) int {
	r.sched.mu.Lock()
	defer r.sched.mu.Unlock()
	return len(r.sched.pending)
}

// schedTaskCount counts every task registered to a live batch. The value
// stays at the delivered task count until the batch joins, so it proves the
// coordinator's input is the COMPLETE matched-task set.
func schedTaskCount(r *Runner) int {
	r.sched.mu.Lock()
	defer r.sched.mu.Unlock()
	total := 0
	for _, batch := range r.sched.batches {
		total += len(batch.tasks)
	}
	return total
}

// waitSettledAdmission waits for exactly wantPending tasks to sit in
// admission with no concurrency slot held, reading under the scheduler lock
// so a pump's transient slot reservation cannot race the observation.
func waitSettledAdmission(t *testing.T, r *Runner, wantPending int) {
	t.Helper()
	waitFor(t, func() bool {
		r.sched.mu.Lock()
		defer r.sched.mu.Unlock()
		return len(r.sched.pending) == wantPending && r.inFlight.Load() == 0
	})
}

// assertAdmissionNoLeak asserts that no concurrency slot is held once
// admission settles. Runtime/slot reservations now happen OUTSIDE the
// scheduler lock, so the check polls briefly: a settled state must reach
// zero held slots, while a real leak never does (and fails with the
// observed occupancy).
func assertAdmissionNoLeak(t *testing.T, r *Runner) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		inFlight := r.inFlight.Load()
		appHeld := 0
		r.fnSemsMu.Lock()
		for _, s := range r.fnSems {
			appHeld += len(s.slots)
		}
		r.fnSemsMu.Unlock()
		globalHeld := 0
		if g := r.globalSem.Load(); g != nil {
			globalHeld = len(g.slots)
		}
		if inFlight == 0 && appHeld == 0 && globalHeld == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("admission slots still held after settle: in_flight=%d "+
				"app=%d global=%d (slot leaked)", inFlight, appHeld, globalHeld)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// wakeScheduler delivers a capacity wake through the coordinator's notify
// seam, exactly the way a slot release, a runtime wake token, or a capacity
// resize reaches it: every production wake source funnels into the same
// select. A test fake cannot fabricate a wakeable
// runtime.ExecutionWakeToken (its channels are runtime-private to the
// runtime package), so capacity flips after an initial refusal are delivered
// through this seam.
func wakeScheduler(r *Runner) {
	r.sched.signal()
}

func invocationAttempts(prog *fakeInvocationState, invocation string) int {
	prog.mu.Lock()
	defer prog.mu.Unlock()
	return prog.attempts[invocation]
}

// assertNoRetryTelemetry asserts the fake recorded no retry backoff and no
// exhaustion marker: capacity backpressure and admission refusals must never
// charge failure telemetry.
func assertNoRetryTelemetry(t *testing.T, prog *fakeInvocationState) {
	t.Helper()
	prog.mu.Lock()
	defer prog.mu.Unlock()
	if got := len(prog.failures); got != 0 {
		t.Fatalf("recorded failures = %d, want 0", got)
	}
	if got := len(prog.exhausted); got != 0 {
		t.Fatalf("exhausted markers = %d, want 0", got)
	}
}

// --- complete-batch visibility: ten descriptors, eight workers ---

// Given one delivery matching ten apps under an eight-worker cap — eight
// cold apps whose runtime capacity is temporarily unavailable and two
// warm-compatible apps — when the delivery enters the shared admission
// scheduler, then the coordinator sees the COMPLETE ten-task batch, admits
// exactly the two warm-compatible tasks, and holds the eight cold tasks
// pending with no executor call, no claimed attempt, and no held slot; a
// later capacity wake admits every cold task exactly once and the joined
// delivery settles with no leaks.
func TestAdmissionSchedulerSeesAllTenTasksWarmFirstColdDeferred(t *testing.T) {
	flip := &atomic.Bool{}
	coldDecide := func(bool, int) runtime.ExecutionTryResult {
		if flip.Load() {
			return execReserved()
		}
		return execUnavailable()
	}
	apps := make([]*PreparedApp, 0, 10)
	colds := make([]*scriptedReserver, 0, 8)
	warms := make([]*scriptedReserver, 0, 2)
	for i := 0; i < 8; i++ {
		res := &scriptedReserver{decide: coldDecide}
		colds = append(colds, res)
		apps = append(apps, reserverApp(t, fmt.Sprintf("cold%d", i), res))
	}
	for i := 0; i < 2; i++ {
		res := &scriptedReserver{
			decide: func(bool, int) runtime.ExecutionTryResult { return execReserved() },
		}
		warms = append(warms, res)
		apps = append(apps, reserverApp(t, fmt.Sprintf("warm%d", i), res))
	}
	r := NewWithMetrics(apps, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(8)
	r.warmWait = 30 * time.Second

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-ten")

	// The complete delivery registers as ONE batch of ten tasks...
	waitFor(t, func() bool { return schedTaskCount(r) == 10 })
	// ...and settles with only the two warm-compatible tasks executed:
	// eight cold tasks remain pending in admission, holding no slot.
	waitSettledAdmission(t, r, 8)
	waitFor(t, func() bool {
		return warms[0].count() == 1 && warms[1].count() == 1 &&
			prog.IsComplete("warm0/index.run") &&
			prog.IsComplete("warm1/index.run")
	})
	waitSettledAdmission(t, r, 8)
	assertHandlePending(t, errCh)
	assertAdmissionNoLeak(t, r)
	for i := 0; i < 2; i++ {
		if got := warms[i].count(); got != 1 {
			t.Fatalf("warm%d executor calls = %d, want exactly 1", i, got)
		}
		if got := invocationAttempts(prog, fmt.Sprintf("warm%d/index.run", i)); got != 1 {
			t.Fatalf("warm%d attempts = %d, want exactly 1", i, got)
		}
	}
	for i, res := range colds {
		invocation := fmt.Sprintf("cold%d/index.run", i)
		if got := res.count(); got != 0 {
			t.Fatalf("cold%d executor calls = %d, want 0 (unavailable never executes)",
				i, got)
		}
		if got := invocationAttempts(prog, invocation); got != 0 {
			t.Fatalf("%s attempts = %d, want 0 (refusal claims nothing)",
				invocation, got)
		}
		if prog.IsComplete(invocation) {
			t.Fatalf("%s must not be complete while unavailable", invocation)
		}
	}
	assertNoRetryTelemetry(t, prog)

	// When capacity appears for every cold task, the composed wake admits
	// them all: each cold invocation executes exactly once...
	flip.Store(true)
	wakeScheduler(r)
	waitFor(t, func() bool {
		for i := range colds {
			if colds[i].count() != 1 {
				return false
			}
		}
		return true
	})
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil once every invocation resolved", err)
	}

	// ...and the joined delivery ACKs with every invocation complete, each
	// charged exactly once, no retry telemetry, and no leaked resource.
	if got := schedTaskCount(r); got != 0 {
		t.Fatalf("registered tasks after join = %d, want 0", got)
	}
	for i := 0; i < 8; i++ {
		invocation := fmt.Sprintf("cold%d/index.run", i)
		if !prog.IsComplete(invocation) {
			t.Fatalf("%s not marked complete", invocation)
		}
		if got := invocationAttempts(prog, invocation); got != 1 {
			t.Fatalf("%s attempts = %d, want exactly 1", invocation, got)
		}
	}
	assertNoRetryTelemetry(t, prog)
	assertNoRunnerLeak(t, r)
}

// --- cross-delivery sharing and fairness ---

// Given a saturated single-worker runner already executing one delivery's
// first rule, when a second delivery arrives (matching only the OTHER app),
// then the later delivery is visible to the running coordinator and is
// served BEFORE the first delivery's remaining rules once a worker frees —
// one delivery's fan-out can never reserve every scheduling turn.
func TestAdmissionSchedulerFairAcrossConcurrentDeliveries(t *testing.T) {
	exec := newBarrierExecutor()
	scopedRule := func(handler, value string) app.EventRule {
		rule := alwaysMatchRule(parallelRuleTimeout)
		rule.Handler = handler
		rule.Pattern = app.Pattern{"kind": {Alternatives: []app.Alternative{
			{Literal: &app.Literal{Value: value}},
		}}}
		return rule
	}
	alphaRules := make([]app.EventRule, 3)
	for i, handler := range []string{"r0.run", "r1.run", "r2.run"} {
		alphaRules[i] = scopedRule(handler, "A")
		exec.gate("alpha/" + handler)
	}
	exec.gate("beta/index.run")
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		buildFn(fnSpec{
			name: "alpha", image: "img-alpha", concurrency: 3,
			rules: alphaRules,
		}, exec),
		buildFn(fnSpec{
			name: "beta", image: "img-beta", concurrency: 1,
			rules: []app.EventRule{scopedRule("index.run", "B")},
		}, exec),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)

	progA := newFakeInvocationState()
	progB := newFakeInvocationState()
	errA := make(chan error, 1)
	go func() {
		errA <- r.Handle(
			brokerredis.WithInvocationState(context.Background(), progA),
			"event-a", map[string]any{"kind": "A"})
	}()
	exec.waitEntered(t, "alpha/r0.run")
	// The sole worker is occupied; the fan-out's later rules wait.
	if got := exec.enteredCount("alpha/r1.run") + exec.enteredCount("alpha/r2.run"); got != 0 {
		t.Fatalf("later alpha rules entered %d times under one worker, want 0", got)
	}

	// The second delivery registers with the ALREADY-BLOCKED coordinator;
	// wait for its complete batch to appear before releasing the running
	// rule, so the fairness question is asked of a coordinator that can see
	// BOTH deliveries.
	errB := make(chan error, 1)
	go func() {
		errB <- r.Handle(
			brokerredis.WithInvocationState(context.Background(), progB),
			"event-b", map[string]any{"kind": "B"})
	}()
	waitFor(t, func() bool { return schedTaskCount(r) == 4 })
	assertHandlePending(t, errA)
	assertHandlePending(t, errB)

	// ...and when the first delivery's running rule finishes, the freed
	// worker serves the second delivery before the first delivery's next
	// rule: cross-delivery fairness, not first-registered-wins.
	exec.release("alpha/r0.run")
	waitFor(t, func() bool { return finishedContains(exec, "alpha/r0.run") })
	exec.waitEntered(t, "beta/index.run")
	if got := exec.enteredCount("alpha/r1.run"); got != 0 {
		t.Fatalf("alpha/r1.run entered %d times before beta was served, want 0", got)
	}
	assertHandlePending(t, errA)
	assertHandlePending(t, errB)

	exec.release("beta/index.run")
	waitFor(t, func() bool { return finishedContains(exec, "beta/index.run") })
	if err := awaitHandle(t, errB); err != nil {
		t.Fatalf("second delivery Handle = %v, want nil", err)
	}
	// With the second delivery settled, the first resumes its own queue,
	// strictly one rule at a time under the single worker.
	exec.waitEntered(t, "alpha/r1.run")
	exec.release("alpha/r1.run")
	waitFor(t, func() bool { return finishedContains(exec, "alpha/r1.run") })
	exec.waitEntered(t, "alpha/r2.run")
	exec.release("alpha/r2.run")
	if err := awaitHandle(t, errA); err != nil {
		t.Fatalf("first delivery Handle = %v, want nil", err)
	}

	wantOrder := []string{
		"alpha/r0.run", "beta/index.run", "alpha/r1.run", "alpha/r2.run",
	}
	got := exec.finishedOrder()
	if len(got) != len(wantOrder) {
		t.Fatalf("finished order = %v, want %v", got, wantOrder)
	}
	for i := range wantOrder {
		if got[i] != wantOrder[i] {
			t.Fatalf("finished order = %v, want %v (round-robin across deliveries)",
				got, wantOrder)
		}
	}
	for _, invocation := range wantOrder {
		if invocation == "beta/index.run" {
			if !progB.IsComplete(invocation) {
				t.Fatalf("%s not complete", invocation)
			}
			continue
		}
		if !progA.IsComplete(invocation) {
			t.Fatalf("%s not complete", invocation)
		}
	}
	assertNoRunnerLeak(t, r)
}

// --- warm reuse before replacement ---

// Given a one-worker runner with a cold task that can only be admitted by
// REPLACING an idle container and a warm-compatible task that reuses
// capacity, when both are pending in one batch, then the warm-compatible
// task is admitted first, the replacement task runs only after the worker
// frees, and its admitting reservation attempt — never an earlier one —
// carries AllowReplacement.
func TestAdmissionSchedulerAdmitsWarmReuseBeforeReplacement(t *testing.T) {
	// Cold preparation is held until warm execution owns the sole worker
	// and slot, so warm-first admission is decided by capacity, not by
	// which app's preparation happens to finish first.
	coldPrepRelease := make(chan struct{})
	var releaseColdPrepOnce sync.Once
	releaseColdPrep := func() {
		releaseColdPrepOnce.Do(func() { close(coldPrepRelease) })
	}
	t.Cleanup(releaseColdPrep)
	cold := &scriptedReserver{
		resolveHook: func() { <-coldPrepRelease },
		decide: func(allow bool, _ int) runtime.ExecutionTryResult {
			if allow {
				return runtime.ExecutionTryResult{
					Outcome:     runtime.ExecutionReservedReplace,
					Reservation: &runtime.ExecutionReservation{},
				}
			}
			return runtime.ExecutionTryResult{
				Outcome: runtime.ExecutionReplacementRequired,
			}
		},
	}
	warmGate := newBarrierExecutor()
	warmGate.gate("warmapp/index.run")
	t.Cleanup(warmGate.releaseAll)
	warm := &scriptedReserver{
		inner: warmGate,
		decide: func(bool, int) runtime.ExecutionTryResult {
			return execReserved()
		},
	}
	r := NewWithMetrics([]*PreparedApp{
		reserverApp(t, "coldapp", cold),
		reserverApp(t, "warmapp", warm),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = 30 * time.Second

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-warm-first")

	// The warm-compatible task holds the sole worker and the only
	// invocation slot; only then does cold preparation proceed, so the
	// cold task settles into capacity wait without consulting the runtime
	// or executing.
	warmGate.waitEntered(t, "warmapp/index.run")
	releaseColdPrep()
	waitFor(t, func() bool {
		return cold.resolveCount() >= 1 && schedPending(r) == 1
	})
	if got := cold.count(); got != 0 {
		t.Fatalf("cold executor calls = %d while warm reuse held the worker, want 0", got)
	}
	if got := cold.tryCount(); got != 0 {
		t.Fatalf("cold runtime attempts = %d while warm held the only slot, "+
			"want 0 (capacity wait never consults the runtime)", got)
	}
	assertHandlePending(t, errCh)

	// Once the warm task finishes, the replacement task is admitted and
	// the delivery joins; the FULL attempt history — read only after the
	// join, so it cannot race an in-flight pass — proves the first attempt
	// was unauthorized and the admitting attempt carried the authorization.
	warmGate.release("warmapp/index.run")
	waitFor(t, func() bool { return cold.count() == 1 })
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	history := cold.allowHistory()
	if len(history) == 0 || history[0] {
		t.Fatalf("replacement attempts = %v, want an unauthorized first attempt",
			history)
	}
	if history[len(history)-1] != true {
		t.Fatalf("replacement attempts = %v, want the admitting attempt authorized",
			history)
	}
	if !prog.IsComplete("warmapp/index.run") || !prog.IsComplete("coldapp/index.run") {
		t.Fatal("both invocations must be complete")
	}
	for _, invocation := range []string{"warmapp/index.run", "coldapp/index.run"} {
		if got := invocationAttempts(prog, invocation); got != 1 {
			t.Fatalf("%s attempts = %d, want exactly 1", invocation, got)
		}
	}
	assertNoRetryTelemetry(t, prog)
	assertNoRunnerLeak(t, r)
}

// --- combined slot + runtime admission, rollback, no claim ---

// Given a per-app slot held elsewhere so the task must wait on a real
// SlotWakeToken, when the slot is released, then the scheduler acquires the
// slot, the runtime reservation refuses it, and the admission slot is
// ROLLED BACK: no executor call, no claimed attempt, no held slot; a later
// capacity wake admits the task and it executes exactly once.
func TestAdmissionSchedulerRollsBackSlotAfterRuntimeRefusalWithoutClaim(t *testing.T) {
	flip := &atomic.Bool{}
	res := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult {
			if flip.Load() {
				return execReserved()
			}
			return execUnavailable()
		},
	}
	r := NewWithMetrics([]*PreparedApp{reserverApp(t, "dup", res)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = 30 * time.Second

	// Hold dup's slot pair through the production reservation path from
	// outside the delivery, modeling an already-running invocation of the
	// same app. Release returns both slots and fires the real wake the
	// waiting task is blocked on.
	held := r.TryReserveSlots("dup", 1)
	if held.Outcome != SlotAcquired || held.Reservation == nil {
		t.Fatalf("external slot reservation outcome = %v, want SlotAcquired",
			held.Outcome)
	}
	heldSlot := held.Reservation
	t.Cleanup(heldSlot.Release)

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-slot-wait")

	// The task prepares, then waits on the real slot wake: the runtime is
	// never consulted, no executor runs, nothing is claimed.
	waitFor(t, func() bool {
		return res.resolveCount() >= 1 && schedPending(r) == 1
	})
	if got := res.tryCount(); got != 0 {
		t.Fatalf("runtime reservation attempts = %d while the app slot is held, want 0",
			got)
	}
	if got := res.count(); got != 0 {
		t.Fatalf("executor calls = %d while waiting for the slot, want 0", got)
	}
	assertHandlePending(t, errCh)

	// Releasing the reservation returns both slots and fires the real slot
	// wake: the task acquires the slot, the runtime refuses, and the slot
	// is rolled back — settled with no held slot.
	heldSlot.Release()
	waitFor(t, func() bool { return res.tryCount() >= 1 })
	waitSettledAdmission(t, r, 1)
	assertAdmissionNoLeak(t, r)
	if got := res.count(); got != 0 {
		t.Fatalf("executor calls after runtime refusal = %d, want 0", got)
	}
	if got := invocationAttempts(prog, "dup/index.run"); got != 0 {
		t.Fatalf("attempts after runtime refusal = %d, want 0 (refusal claims nothing)", got)
	}
	assertNoRetryTelemetry(t, prog)
	assertHandlePending(t, errCh)

	// A capacity wake now admits the task: it executes exactly once and the
	// delivery ACKs with no leaks.
	flip.Store(true)
	wakeScheduler(r)
	waitFor(t, func() bool { return res.count() == 1 })
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if got := invocationAttempts(prog, "dup/index.run"); got != 1 {
		t.Fatalf("attempts = %d, want exactly 1", got)
	}
	if !prog.IsComplete("dup/index.run") {
		t.Fatal("dup/index.run not marked complete")
	}
	assertNoRetryTelemetry(t, prog)
	assertNoRunnerLeak(t, r)
}

// --- wake liveness without self-spin ---

// Given a task refused by the runtime with every wake source open and no
// deadline near, when the coordinator settles, then reservation attempts
// stop completely — the coordinator blocks on its composed wake select
// instead of polling (a bounded spin detector window would otherwise see
// unbounded attempts) — and one capacity wake then admits the task.
func TestAdmissionSchedulerBlocksOnWakeInsteadOfSpinning(t *testing.T) {
	flip := &atomic.Bool{}
	res := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult {
			if flip.Load() {
				return execReserved()
			}
			return execUnavailable()
		},
	}
	r := NewWithMetrics([]*PreparedApp{reserverApp(t, "fn", res)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = 30 * time.Second

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-spin")

	waitSettledAdmission(t, r, 1)
	waitFor(t, func() bool { return res.tryCount() >= 1 })

	// Spin detector (never a sequencing wait for progress): with every wake
	// source open, a coordinator that polled instead of blocking would issue
	// hundreds of refusals inside this window; only already-queued wake
	// replays (a small constant) are tolerated.
	before := res.tryCount()
	select {
	case <-time.After(200 * time.Millisecond):
	}
	if delta := res.tryCount() - before; delta > 8 {
		t.Fatalf("reservation attempts grew by %d while every wake source "+
			"was open, want only a few queued-wake replays (coordinator must "+
			"block, not spin)", delta)
	}
	if got := res.count(); got != 0 {
		t.Fatalf("executor calls while refused = %d, want 0", got)
	}
	assertHandlePending(t, errCh)

	// One capacity wake is sufficient for liveness.
	flip.Store(true)
	wakeScheduler(r)
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if got := res.count(); got != 1 {
		t.Fatalf("executor calls = %d, want exactly 1", got)
	}
	if got := invocationAttempts(prog, "fn/index.run"); got != 1 {
		t.Fatalf("attempts = %d, want exactly 1", got)
	}
	assertNoRunnerLeak(t, r)
}

// --- admission deadline ---

// Given a task whose runtime admission deadline elapses while the runtime
// keeps refusing it, when the deadline fires, then the task ends as a
// pending skip — no executor call, no claimed attempt, no failure
// telemetry — and the delivery settles pending with the scheduler drained.
func TestAdmissionSchedulerDeadlineExpiryClaimsNothing(t *testing.T) {
	res := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult { return execUnavailable() },
	}
	r := NewWithMetrics([]*PreparedApp{reserverApp(t, "fn", res)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	// The admission deadline starts at the first slot acquisition, so this
	// bound is what expires while the wake never fires.
	r.warmWait = 60 * time.Millisecond

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-deadline")

	err := awaitHandle(t, errCh)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle after admission deadline = %v, want ErrInvocationNotEligible "+
			"(delivery stays pending)", err)
	}
	if got := res.count(); got != 0 {
		t.Fatalf("executor calls = %d, want 0 (expiry never executes)", got)
	}
	if got := invocationAttempts(prog, "fn/index.run"); got != 0 {
		t.Fatalf("attempts = %d, want 0 (expiry claims nothing)", got)
	}
	assertNoRetryTelemetry(t, prog)
	if got := schedPending(r); got != 0 {
		t.Fatalf("pending tasks after join = %d, want 0", got)
	}
	if got := schedTaskCount(r); got != 0 {
		t.Fatalf("registered tasks after join = %d, want 0", got)
	}
	assertNoRunnerLeak(t, r)
}

// --- delivery and lifecycle cancellation ---

// Given a task waiting on a refused runtime reservation, when the delivery
// context is canceled, then the coordinator observes the cancellation
// through its composed select without any capacity wake, the task ends
// canceled with no executor call and no claimed attempt, and the delivery
// settles pending with the scheduler drained.
func TestAdmissionSchedulerDeliveryCancellationClaimsNothing(t *testing.T) {
	res := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult { return execUnavailable() },
	}
	r := NewWithMetrics([]*PreparedApp{reserverApp(t, "fn", res)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = 30 * time.Second

	prog := newFakeInvocationState()
	ctx, cancel := context.WithCancel(context.Background())
	ctx = brokerredis.WithInvocationState(ctx, prog)
	errCh := handleAsync(r, ctx, "m-cancel")

	waitSettledAdmission(t, r, 1)
	waitFor(t, func() bool { return res.tryCount() >= 1 })
	assertHandlePending(t, errCh)

	cancel()
	err := awaitHandle(t, errCh)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle after cancellation = %v, want ErrInvocationNotEligible", err)
	}
	if got := res.count(); got != 0 {
		t.Fatalf("executor calls after cancellation = %d, want 0", got)
	}
	if got := invocationAttempts(prog, "fn/index.run"); got != 0 {
		t.Fatalf("attempts after cancellation = %d, want 0", got)
	}
	assertNoRetryTelemetry(t, prog)
	if got := schedPending(r); got != 0 {
		t.Fatalf("pending tasks after join = %d, want 0", got)
	}
	assertNoRunnerLeak(t, r)
}

// --- lifecycle close ---

// Given a batch waiting in admission, when the Runner is closed, then the
// pending task is finalized without executing or claiming (the delivery
// settles pending, never ACKed from a pre-initialized zero-value result),
// the close fully joins the coordinator, and a delivery arriving AFTER the
// close still settles pending with the runtime now able to reserve —
// closing blocks execution, not merely capacity.
func TestAdmissionSchedulerCloseFinalizesPendingAndRejectsPostCloseDelivery(
	t *testing.T,
) {
	flip := &atomic.Bool{}
	res := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult {
			if flip.Load() {
				return execReserved()
			}
			return execUnavailable()
		},
	}
	r := NewWithMetrics([]*PreparedApp{reserverApp(t, "fn", res)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = 30 * time.Second

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-close")
	waitSettledAdmission(t, r, 1)
	waitFor(t, func() bool { return res.tryCount() >= 1 })
	assertHandlePending(t, errCh)

	r.Close()
	err := awaitHandle(t, errCh)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle after Close = %v, want ErrInvocationNotEligible "+
			"(a finalized pending task never aggregates as executed)", err)
	}
	if got := res.count(); got != 0 {
		t.Fatalf("executor calls before close = %d, want 0", got)
	}
	if got := invocationAttempts(prog, "fn/index.run"); got != 0 {
		t.Fatalf("attempts before close = %d, want 0", got)
	}
	assertNoRetryTelemetry(t, prog)
	if !r.isClosed() {
		t.Fatal("Runner not marked closed after Close returned")
	}
	select {
	case <-r.sched.closed:
	default:
		t.Fatal("Close returned before the scheduler coordinator was joined")
	}

	// A delivery arriving after the close must settle pending even though
	// capacity would now admit it: the closing guard, not the refusal,
	// blocks execution.
	flip.Store(true)
	postCtx := brokerredis.WithInvocationState(
		context.Background(), newFakeInvocationState())
	if err := r.Handle(postCtx, "m-after-close",
		map[string]any{"status": "ok"}); !errors.Is(
		err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("post-close Handle = %v, want ErrInvocationNotEligible", err)
	}
	if got := res.count(); got != 0 {
		t.Fatalf("post-close executor calls = %d, want 0 (closing blocks execution)", got)
	}
	if err := r.CloseContext(context.Background()); err != nil {
		t.Fatalf("idempotent CloseContext = %v, want nil", err)
	}
	assertNoRunnerLeak(t, r)
}

// Given an in-flight invocation inside the scheduler when CloseContext's
// bound has already expired, then the bounded call reports the expired
// bound WITHOUT abandoning the in-flight work, and the unbounded join
// returns only after the running invocation completes and the coordinator,
// workers, and slots are fully released.
func TestRunnerCloseContextBoundsThenJoinsInFlightSchedulerWork(t *testing.T) {
	exec := newBarrierExecutor()
	exec.gate("alpha/index.run")
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "alpha", 1, exec, "index.run"),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-join")
	exec.waitEntered(t, "alpha/index.run")

	// The batch's task is running, so the coordinator cannot be joined
	// inside this bound: CloseContext must report the expired bound...
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.CloseContext(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("CloseContext under an expired bound = %v, want context.Canceled", err)
	}
	if !r.isClosed() {
		t.Fatal("Runner not marked closed when the bounded join gave up")
	}
	// ...without abandoning the in-flight delivery.
	assertHandlePending(t, errCh)

	// Releasing the invocation lets the full join complete: the running
	// task still finishes normally (its result predates the close), and the
	// unbounded join returns only once everything is released.
	exec.release("alpha/index.run")
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil (in-flight work completes on close)", err)
	}
	if err := r.CloseContext(context.Background()); err != nil {
		t.Fatalf("CloseContext after join = %v, want nil", err)
	}
	if !prog.IsComplete("alpha/index.run") {
		t.Fatal("in-flight invocation not complete after the joined close")
	}
	assertNoRunnerLeak(t, r)
}

// --- generation retirement / closed runtime ---

// Given a runtime that reports the target generation retired or the pool
// closed, when the admission attempt observes it, then the task is
// finalized as a pending skip after a single evaluation — no executor call,
// no claimed attempt, no retry telemetry, and no spin — so candidate
// removal and generation swaps leave the delivery pending, never executed.
func TestAdmissionSchedulerRetiredOrClosedRuntimeLeavesDeliveryPending(
	t *testing.T,
) {
	cases := []struct {
		name    string
		outcome runtime.ExecutionTryOutcome
	}{
		{"generation retired", runtime.ExecutionInvalidated},
		{"pool closed", runtime.ExecutionClosed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := &scriptedReserver{
				decide: func(bool, int) runtime.ExecutionTryResult {
					return runtime.ExecutionTryResult{Outcome: tc.outcome}
				},
			}
			r := NewWithMetrics([]*PreparedApp{reserverApp(t, "fn", res)},
				testutil.DiscardLogger(), nil)
			r.SetMaxConcurrentInvocations(1)

			prog := newFakeInvocationState()
			ctx := brokerredis.WithInvocationState(context.Background(), prog)
			errCh := handleAsync(r, ctx, "m-retired")

			err := awaitHandle(t, errCh)
			if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
				t.Fatalf("Handle on %v = %v, want ErrInvocationNotEligible",
					tc.outcome, err)
			}
			if got := res.tryCount(); got != 1 {
				t.Fatalf("runtime attempts = %d, want 1 (terminal outcome "+
					"finalizes on its first evaluation, never spinning)", got)
			}
			if got := res.count(); got != 0 {
				t.Fatalf("executor calls = %d, want 0", got)
			}
			if got := invocationAttempts(prog, "fn/index.run"); got != 0 {
				t.Fatalf("attempts = %d, want 0", got)
			}
			assertNoRetryTelemetry(t, prog)
			if got := schedPending(r); got != 0 {
				t.Fatalf("pending tasks after join = %d, want 0", got)
			}
			assertNoRunnerLeak(t, r)
		})
	}
}

// --- durable aggregation regression ---

// Given one sibling that succeeds and one sibling left pending in admission,
// when the delivery cancels, then the aggregate reports the pending skip —
// a delivery with unresolved matched work must never settle as ACK (a
// zero-value pre-initialization gap would aggregate as outcomeExecuted and
// return nil here) — while the successful sibling's completion and exact
// claim count stay durable.
func TestAdmissionSchedulerPendingSkipBeatsSuccessSibling(t *testing.T) {
	okExec := &countingExecutor{}
	cold := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult { return execUnavailable() },
	}
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "okapp", 1, okExec, "index.run"),
		reserverApp(t, "coldapp", cold),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(2)
	r.warmWait = 30 * time.Second

	prog := newFakeInvocationState()
	ctx, cancel := context.WithCancel(context.Background())
	ctx = brokerredis.WithInvocationState(ctx, prog)
	errCh := handleAsync(r, ctx, "m-mixed")

	waitFor(t, func() bool {
		return okExec.count() == 1 && prog.IsComplete("okapp/index.run")
	})
	waitSettledAdmission(t, r, 1)
	assertHandlePending(t, errCh)

	cancel()
	err := awaitHandle(t, errCh)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle with a pending sibling = %v, want ErrInvocationNotEligible "+
			"(pending beats the success sibling; nil would ACK unstarted work)",
			err)
	}
	if !prog.IsComplete("okapp/index.run") {
		t.Fatal("successful sibling's completion was not preserved")
	}
	if got := invocationAttempts(prog, "okapp/index.run"); got != 1 {
		t.Fatalf("successful sibling attempts = %d, want exactly 1", got)
	}
	if got := invocationAttempts(prog, "coldapp/index.run"); got != 0 {
		t.Fatalf("pending sibling attempts = %d, want 0", got)
	}
	if got := cold.count(); got != 0 {
		t.Fatalf("pending sibling executor calls = %d, want 0", got)
	}
	assertNoRetryTelemetry(t, prog)
	assertNoRunnerLeak(t, r)
}

// --- panic: join every sibling before re-raising ---

// Given a batch whose preparation panics while a gated sibling executes,
// when the panic reaches the scheduler, then the panic is captured (never
// escaping a worker goroutine), the Handle call stays joined on the still
// running sibling, and only after every sibling has terminated is the
// original panic value re-raised on the Handle goroutine with its worker
// stack logged — the panicking task itself claims nothing.
func TestAdmissionSchedulerPreparationPanicJoinedBeforeReraised(t *testing.T) {
	type admissionPanicValue struct{}

	panicValue := &admissionPanicValue{}
	panicked := make(chan struct{})
	var hookOnce sync.Once
	res := &scriptedReserver{
		resolveHook: func() {
			hookOnce.Do(func() { close(panicked) })
			panic(panicValue)
		},
		decide: func(bool, int) runtime.ExecutionTryResult { return execReserved() },
	}
	siblingGate := newBarrierExecutor()
	siblingGate.gate("siblingapp/index.run")
	t.Cleanup(siblingGate.releaseAll)
	logger, logs := debugBufferLogger()
	r := NewWithMetrics([]*PreparedApp{
		reserverApp(t, "panicapp", res),
		parallelApp(t, "siblingapp", 1, siblingGate, "index.run"),
	}, logger, nil)
	r.SetMaxConcurrentInvocations(2)

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	recovered := make(chan any, 1)
	go func() {
		defer func() { recovered <- recover() }()
		_ = r.Handle(ctx, "m-panic", map[string]any{"status": "ok"})
	}()

	select {
	case <-panicked:
	case <-time.After(5 * time.Second):
		t.Fatal("preparation never panicked")
	}
	siblingGate.waitEntered(t, "siblingapp/index.run")
	// The panic must not surface while a sibling is still running: the
	// Handle goroutine is still joined on the batch (it has neither
	// returned normally nor re-raised).
	select {
	case got := <-recovered:
		t.Fatalf("Handle terminated (%#v) while a sibling was still gated", got)
	default:
	}
	siblingGate.release("siblingapp/index.run")

	select {
	case got := <-recovered:
		if got != panicValue {
			t.Fatalf("recovered panic = %#v, want the identical value %#v",
				got, panicValue)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Handle did not re-raise the panic after joining siblings")
	}
	if !prog.IsComplete("siblingapp/index.run") {
		t.Fatal("sibling must complete before the panic is re-raised")
	}
	if got := invocationAttempts(prog, "siblingapp/index.run"); got != 1 {
		t.Fatalf("sibling attempts = %d, want exactly 1", got)
	}
	if got := invocationAttempts(prog, "panicapp/index.run"); got != 0 {
		t.Fatalf("panicking task attempts = %d, want 0 (panic claimed nothing)", got)
	}
	assertNoRetryTelemetry(t, prog)
	out := logs.String()
	if !strings.Contains(out, "Event rule worker panicked") ||
		!strings.Contains(out, "panic_value") ||
		!strings.Contains(out, "goroutine") {
		t.Fatalf("panic log lacks the captured worker stack:\n%s", out)
	}
	assertNoRunnerLeak(t, r)
}
