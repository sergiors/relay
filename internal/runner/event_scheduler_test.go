//go:build !integration && !e2e

package runner

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// resizeGateExecutor is a deterministic gate executor for scheduler resize
// tests: each invocation blocks until its gate is released or ctx is done.
type resizeGateExecutor struct {
	mu      sync.Mutex
	gates   map[string]chan struct{}
	entered map[string]int
	done    map[string]int
}

func newResizeGateExecutor() *resizeGateExecutor {
	return &resizeGateExecutor{
		gates:   map[string]chan struct{}{},
		entered: map[string]int{},
		done:    map[string]int{},
	}
}

func (e *resizeGateExecutor) gate(invocation string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.gates[invocation]; !ok {
		e.gates[invocation] = make(chan struct{})
	}
}

func (e *resizeGateExecutor) release(invocation string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if ch, ok := e.gates[invocation]; ok {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
}

func (e *resizeGateExecutor) releaseAll() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, ch := range e.gates {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
}

func (e *resizeGateExecutor) Execute(
	ctx context.Context, prepared *runtime.Prepared, handler string,
	_ []byte, _ []string,
) error {
	invocation := prepared.Name + "/" + handler
	e.mu.Lock()
	e.entered[invocation]++
	gate := e.gates[invocation]
	e.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			e.mu.Lock()
			e.done[invocation]++
			e.mu.Unlock()
			return ctx.Err()
		}
	}
	e.mu.Lock()
	e.done[invocation]++
	e.mu.Unlock()
	return nil
}

func (e *resizeGateExecutor) waitEntered(t *testing.T, invocation string) {
	t.Helper()
	waitFor(t, func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.entered[invocation] > 0
	})
}

func (e *resizeGateExecutor) enteredTotal() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	total := 0
	for _, n := range e.entered {
		total += n
	}
	return total
}

// TestSchedulerResizesRunningWorkerPool deterministically verifies that
// increasing MAX_CONCURRENT_INVOCATIONS while a delivery is saturated grows the
// shared execution pool: a 1->3 resize admits two more waiting tasks while one
// is already running, and the remaining work completes after release.
func TestSchedulerResizesRunningWorkerPool(t *testing.T) {
	exec := newResizeGateExecutor()
	handlers := []string{"r0.run", "r1.run", "r2.run", "r3.run"}
	rules := make([]app.EventRule, len(handlers))
	for i, h := range handlers {
		exec.gate("alpha/" + h)
		rule := alwaysMatchRule(30 * time.Second)
		rule.Handler = h
		rules[i] = rule
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		buildFn(fnSpec{
			name: "alpha", image: "img-alpha", concurrency: 8, rules: rules,
		}, exec),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-1")

	waitFor(t, func() bool { return exec.enteredTotal() == 1 })
	if got := exec.enteredTotal(); got != 1 {
		t.Fatalf("entered with global cap 1 = %d, want 1", got)
	}

	r.SetMaxConcurrentInvocations(3)
	waitFor(t, func() bool { return exec.enteredTotal() == 3 })
	if got := exec.enteredTotal(); got != 3 {
		t.Fatalf("entered after resize to 3 = %d, want 3", got)
	}
	assertHandlePending(t, errCh)

	exec.releaseAll()
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	for _, h := range handlers {
		if !prog.IsComplete("alpha/" + h) {
			t.Fatalf("alpha/%s not complete", h)
		}
	}
	if got := exec.enteredTotal(); got != len(handlers) {
		t.Fatalf("total entered = %d, want %d (%v)", got, len(handlers), fmt.Sprint(handlers))
	}
	assertNoRunnerLeak(t, r)
}

// reservationModeRecorder is a fake reservation-capable executor that records
// each runtime admission mode/app attempt and simulates one warm-compatible app
// and one cold app with free capacity available.
type reservationModeRecorder struct {
	mu           sync.Mutex
	calls        []string
	execs        []string
	warmPrepared chan struct{}
	once         sync.Once
}

func (e *reservationModeRecorder) ResolveExecutionRequest(
	_ context.Context, prepared *runtime.Prepared, _ []string, _ bool,
) runtime.ExecutionReservationRequest {
	if prepared.Name == "warm" {
		e.once.Do(func() {
			if e.warmPrepared != nil {
				close(e.warmPrepared)
			}
		})
	} else if e.warmPrepared != nil {
		// Make prep completion deterministic: cold preparation waits until the
		// warm task is ready, so the reuse-first pass sees both runnable tasks.
		<-e.warmPrepared
	}
	return runtime.ExecutionReservationRequest{
		App:            prepared.Name,
		Image:          prepared.Image,
		MaxConcurrency: 2,
	}
}

func (e *reservationModeRecorder) TryReserveExecution(
	req runtime.ExecutionReservationRequest,
) runtime.ExecutionTryResult {
	mode := "reuseOrCreate"
	switch req.Mode {
	case runtime.ExecutionAdmitReuseOnly:
		mode = "reuseOnly"
	case runtime.ExecutionAdmitAllowReplacement:
		mode = "allowReplace"
	}
	e.mu.Lock()
	e.calls = append(e.calls, mode+":"+req.App)
	e.mu.Unlock()
	switch req.Mode {
	case runtime.ExecutionAdmitReuseOnly:
		if req.App == "warm" {
			return runtime.ExecutionTryResult{
				Outcome:     runtime.ExecutionReservedReuse,
				Reservation: &runtime.ExecutionReservation{},
			}
		}
		return runtime.ExecutionTryResult{Outcome: runtime.ExecutionReuseUnavailable}
	case runtime.ExecutionAdmitReuseOrCreate:
		return runtime.ExecutionTryResult{
			Outcome:     runtime.ExecutionReservedCreate,
			Reservation: &runtime.ExecutionReservation{},
		}
	default:
		return runtime.ExecutionTryResult{Outcome: runtime.ExecutionTemporarilyUnavailable}
	}
}

func (e *reservationModeRecorder) Execute(
	_ context.Context, prepared *runtime.Prepared, _ string, _ []byte, _ []string,
) error {
	e.mu.Lock()
	e.execs = append(e.execs, prepared.Name)
	e.mu.Unlock()
	return nil
}

// TestSchedulerReusePassPrecedesCreateWithFreeCapacity verifies strict
// priority: even with free warm capacity, a later warm-compatible task is
// offered an actual reuse-only reservation before any earlier cold task is
// allowed to reserve a create.
func TestSchedulerReusePassPrecedesCreateWithFreeCapacity(t *testing.T) {
	exec := &reservationModeRecorder{warmPrepared: make(chan struct{})}
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "cold", 2, exec, "index.run"),
		parallelApp(t, "warm", 2, exec, "index.run"),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(2)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"}); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	exec.mu.Lock()
	calls := append([]string(nil), exec.calls...)
	exec.mu.Unlock()

	warmReuse := -1
	firstCreate := -1
	for i, call := range calls {
		if call == "reuseOnly:warm" && warmReuse < 0 {
			warmReuse = i
		}
		if call == "reuseOrCreate:cold" && firstCreate < 0 {
			firstCreate = i
		}
	}
	if warmReuse < 0 {
		t.Fatalf("calls = %v, want a reuse-only warm attempt", calls)
	}
	if firstCreate < 0 {
		t.Fatalf("calls = %v, want a reuse-or-create cold attempt", calls)
	}
	if warmReuse > firstCreate {
		t.Fatalf("calls = %v, want warm reuse-only attempt (%d) before cold create (%d)",
			calls, warmReuse, firstCreate)
	}
	if !prog.IsComplete("warm/index.run") || !prog.IsComplete("cold/index.run") {
		t.Fatal("both invocations should complete")
	}
	assertNoRunnerLeak(t, r)
}

func handleEventAsync(r *Runner, ctx context.Context, msgID string, event map[string]any) chan error {
	errCh := make(chan error, 1)
	go func() { errCh <- r.Handle(ctx, msgID, event) }()
	return errCh
}

func schedulerPumpCount(r *Runner) uint64 {
	r.sched.mu.Lock()
	defer r.sched.mu.Unlock()
	return r.sched.pumpCount
}

// TestSchedulerClearsFiredWakeTokenWhileWorkersBusy reproduces the stale
// closed-wake hot spin: two pending tasks hold open slot wake tokens while both
// execution workers are busy, then the slot wake fires. The coordinator must
// clear/ignore the consumed tokens instead of re-selecting the closed channels
// in a tight loop until a worker frees.
func TestSchedulerClearsFiredWakeTokenWhileWorkersBusy(t *testing.T) {
	exec := newResizeGateExecutor()
	pattern := func(kind string) app.Pattern {
		return app.Pattern{"kind": {Alternatives: []app.Alternative{
			{Literal: &app.Literal{Value: kind}},
		}}}
	}
	ruleB := func(handler string) app.EventRule {
		rule := alwaysMatchRule(30 * time.Second)
		rule.Handler = handler
		rule.Pattern = pattern("B")
		return rule
	}
	ruleC := alwaysMatchRule(30 * time.Second)
	ruleC.Handler = "c1.run"
	ruleC.Pattern = pattern("C")

	for _, invocation := range []string{"appB/b1.run", "appC/c1.run"} {
		exec.gate(invocation)
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		buildFn(fnSpec{
			name: "appB", image: "img-appB", concurrency: 1,
			rules: []app.EventRule{ruleB("b1.run"), ruleB("b2.run"), ruleB("b3.run")},
		}, exec),
		buildFn(fnSpec{
			name: "appC", image: "img-appC", concurrency: 1,
			rules: []app.EventRule{ruleC},
		}, exec),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(2)

	progA := newFakeInvocationState()
	progB := newFakeInvocationState()
	errA := handleEventAsync(r,
		brokerredis.WithInvocationState(context.Background(), progA), "event-b",
		map[string]any{"kind": "B"})
	exec.waitEntered(t, "appB/b1.run")
	waitFor(t, func() bool {
		r.sched.mu.Lock()
		defer r.sched.mu.Unlock()
		if len(r.sched.pending) != 2 {
			return false
		}
		for task := range r.sched.pending {
			if !task.slotWaiting {
				return false
			}
		}
		return true
	})

	errB := handleEventAsync(r,
		brokerredis.WithInvocationState(context.Background(), progB), "event-c",
		map[string]any{"kind": "C"})
	exec.waitEntered(t, "appC/c1.run")
	// Both execution workers are now gated busy; the two pending appB rules
	// are waiting for the app slot. Firing the slot wake while no worker is
	// ready must not turn a consumed/closed token into a coordinator hot spin.
	settled := schedulerPumpCount(r)
	r.RemoveAppSemaphore("appB")
	select {
	case <-time.After(100 * time.Millisecond):
	}
	if delta := schedulerPumpCount(r) - settled; delta > 4 {
		t.Fatalf("scheduler pumped %d extra times after a stale wake fired while "+
			"all workers were busy, want blocked (hot spin)", delta)
	}

	exec.releaseAll()
	if err := awaitHandle(t, errA); err != nil {
		t.Fatalf("delivery B Handle = %v, want nil", err)
	}
	if err := awaitHandle(t, errB); err != nil {
		t.Fatalf("delivery C Handle = %v, want nil", err)
	}
	for _, invocation := range []string{
		"appB/b1.run", "appB/b2.run", "appB/b3.run",
	} {
		if !progA.IsComplete(invocation) {
			t.Fatalf("%s not complete", invocation)
		}
	}
	if !progB.IsComplete("appC/c1.run") {
		t.Fatal("appC/c1.run not complete")
	}
	assertNoRunnerLeak(t, r)
}

// --- bounded cold progress under sustained warm arrivals ---

// Given a one-worker runner where a replacement-only cold task waits while
// fresh warm-reuse deliveries arrive one at a time (each new delivery starts
// with a zero bypass count), when the cold task has been passed over
// eventWarmBypassLimit dispatch rounds, then it is promoted ahead of the next
// warm arrival: only its final (admitting) reservation attempt carries
// AllowReplacement, it executes before that arrival, and the whole wait stays
// bounded by the bypass limit instead of starving behind sustained warm traffic.
func TestAdmissionSchedulerPromotesColdWorkAfterBoundedWarmBypasses(t *testing.T) {
	// eventWarmBypassLimit warm deliveries dispatch before promotion; one
	// further arrival observes the cold task jumping the queue.
	const preLimitWarms = eventWarmBypassLimit + 1
	const totalWarms = preLimitWarms + 1

	scopedRule := func(handler, value string) app.EventRule {
		rule := alwaysMatchRule(parallelRuleTimeout)
		rule.Handler = handler
		rule.Pattern = app.Pattern{"kind": {Alternatives: []app.Alternative{
			{Literal: &app.Literal{Value: value}},
		}}}
		return rule
	}
	coldGate := newBarrierExecutor()
	coldGate.gate("coldapp/index.run")
	t.Cleanup(coldGate.releaseAll)
	warmGate := newBarrierExecutor()
	warmRules := make([]app.EventRule, totalWarms)
	for k := 0; k < totalWarms; k++ {
		warmRules[k] = scopedRule(fmt.Sprintf("r%d.run", k), fmt.Sprintf("w%d", k))
		warmGate.gate(fmt.Sprintf("warmapp/r%d.run", k))
	}
	t.Cleanup(warmGate.releaseAll)

	// Cold preparation is held until warm owns the sole worker, so every
	// later dispatch round — not preparation timing — decides admission
	// order.
	coldPrepRelease := make(chan struct{})
	var releaseColdPrepOnce sync.Once
	releaseColdPrep := func() {
		releaseColdPrepOnce.Do(func() { close(coldPrepRelease) })
	}
	t.Cleanup(releaseColdPrep)
	cold := &scriptedReserver{
		inner:       coldGate,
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
	warm := &scriptedReserver{
		inner:  warmGate,
		decide: func(bool, int) runtime.ExecutionTryResult { return execReserved() },
	}
	r := NewWithMetrics([]*PreparedApp{
		buildFn(fnSpec{
			name: "coldapp", image: "img-coldapp", concurrency: 1,
			rules: []app.EventRule{scopedRule("index.run", "cold")},
		}, cold),
		buildFn(fnSpec{
			name: "warmapp", image: "img-warmapp", concurrency: 1,
			rules: warmRules,
		}, warm),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	r.warmWait = 30 * time.Second

	deliver := func(kind string, prog *fakeInvocationState) chan error {
		return handleEventAsync(r,
			brokerredis.WithInvocationState(context.Background(), prog),
			"m-"+kind, map[string]any{"kind": kind})
	}

	// Given the cold delivery registered and the first warm delivery
	// executing on the sole worker, when cold preparation completes, then
	// the cold task merely waits.
	coldProg := newFakeInvocationState()
	errCold := deliver("cold", coldProg)
	waitFor(t, func() bool { return schedTaskCount(r) == 1 })
	warmProgs := make([]*fakeInvocationState, totalWarms)
	warmErrs := make([]chan error, totalWarms)
	warmProgs[0] = newFakeInvocationState()
	warmErrs[0] = deliver("w0", warmProgs[0])
	waitFor(t, func() bool { return schedTaskCount(r) == 2 })
	warmGate.waitEntered(t, "warmapp/r0.run")
	releaseColdPrep()
	waitFor(t, func() bool {
		return cold.resolveCount() >= 1 && schedPending(r) == 1
	})
	if got := coldGate.enteredCount("coldapp/index.run"); got != 0 {
		t.Fatalf("cold entered %d times while warm held the worker, want 0", got)
	}

	// When each further warm delivery registers BEFORE the previous one is
	// released, then every dispatch round passes the waiting cold task over
	// exactly once: below the bound the cold task must neither execute nor
	// ever be offered a replacement authorization.
	for k := 1; k <= eventWarmBypassLimit; k++ {
		warmProgs[k] = newFakeInvocationState()
		warmErrs[k] = deliver(fmt.Sprintf("w%d", k), warmProgs[k])
		waitFor(t, func() bool { return schedTaskCount(r) == 3 })
		warmGate.release(fmt.Sprintf("warmapp/r%d.run", k-1))
		waitFor(t, func() bool {
			return finishedContains(warmGate, fmt.Sprintf("warmapp/r%d.run", k-1))
		})
		waitFor(t, func() bool {
			return warmGate.enteredCount(fmt.Sprintf("warmapp/r%d.run", k)) == 1
		})
		if got := coldGate.enteredCount("coldapp/index.run"); got != 0 {
			t.Fatalf("cold admitted at bypass round %d, before the "+
				"eventWarmBypassLimit bound of %d", k, eventWarmBypassLimit)
		}
	}
	// Every attempt observed below the bound is a reuse-only probe: none
	// may carry the replacement authorization.
	for i, allow := range cold.allowHistory() {
		if allow {
			t.Fatalf("cold attempt %d carried AllowReplacement below the "+
				"eventWarmBypassLimit bound (history %v)", i, cold.allowHistory())
		}
	}

	// Then the bound is reached: the next arrival registers while the last
	// warm round is still executing, and when that worker frees the
	// promotion runs BEFORE reuse — the cold task takes it, not the fresh
	// warm task.
	warmProgs[preLimitWarms] = newFakeInvocationState()
	warmErrs[preLimitWarms] = deliver(
		fmt.Sprintf("w%d", preLimitWarms), warmProgs[preLimitWarms])
	waitFor(t, func() bool { return schedTaskCount(r) == 3 })
	warmGate.release(fmt.Sprintf("warmapp/r%d.run", preLimitWarms-1))
	waitFor(t, func() bool {
		return coldGate.enteredCount("coldapp/index.run") == 1
	})
	if got := warmGate.enteredCount(
		fmt.Sprintf("warmapp/r%d.run", preLimitWarms)); got != 0 {
		t.Fatalf("fresh warm delivery entered %d times before the promoted "+
			"cold task, want 0", got)
	}
	if got := warmGate.enteredTotal(); got != preLimitWarms {
		t.Fatalf("warm admissions before promotion = %d, want %d (bounded by "+
			"eventWarmBypassLimit)", got, preLimitWarms)
	}
	assertHandlePending(t, errCold)
	assertHandlePending(t, warmErrs[preLimitWarms])

	// When the cold task is released, then it finishes on that worker, the
	// observed warm arrival runs strictly afterwards, and every delivery
	// joins cleanly with each invocation charged exactly once.
	coldGate.release("coldapp/index.run")
	waitFor(t, func() bool {
		return finishedContains(coldGate, "coldapp/index.run")
	})
	waitFor(t, func() bool {
		return warmGate.enteredCount(
			fmt.Sprintf("warmapp/r%d.run", preLimitWarms)) == 1
	})
	warmGate.releaseAll()

	if err := awaitHandle(t, errCold); err != nil {
		t.Fatalf("cold delivery Handle = %v, want nil", err)
	}
	for k, errCh := range warmErrs {
		if err := awaitHandle(t, errCh); err != nil {
			t.Fatalf("warm delivery w%d Handle = %v, want nil", k, err)
		}
	}
	wantWarmOrder := make([]string, totalWarms)
	for k := range wantWarmOrder {
		wantWarmOrder[k] = fmt.Sprintf("warmapp/r%d.run", k)
	}
	gotOrder := warmGate.finishedOrder()
	if len(gotOrder) != totalWarms {
		t.Fatalf("warm finish order = %v, want %d entries", gotOrder, totalWarms)
	}
	for k := range wantWarmOrder {
		if gotOrder[k] != wantWarmOrder[k] {
			t.Fatalf("warm finish order = %v, want %v", gotOrder, wantWarmOrder)
		}
	}
	if got := warmGate.enteredTotal(); got != totalWarms {
		t.Fatalf("warm executions = %d, want %d", got, totalWarms)
	}
	history := cold.allowHistory()
	if len(history) == 0 || history[0] {
		t.Fatalf("cold reservation attempts = %v, want an unauthorized first "+
			"attempt", history)
	}
	for i, allow := range history {
		if allow && i != len(history)-1 {
			t.Fatalf("cold reservation attempts = %v, want AllowReplacement "+
				"only on the final (admitting) attempt", history)
		}
	}
	if !history[len(history)-1] {
		t.Fatalf("cold reservation attempts = %v, want the final attempt "+
			"authorized by the promotion", history)
	}
	if !finishedContains(coldGate, "coldapp/index.run") {
		t.Fatal("cold invocation never finished")
	}
	if !coldProg.IsComplete("coldapp/index.run") ||
		invocationAttempts(coldProg, "coldapp/index.run") != 1 {
		t.Fatalf("cold invocation complete=%v attempts=%d, want true/1",
			coldProg.IsComplete("coldapp/index.run"),
			invocationAttempts(coldProg, "coldapp/index.run"))
	}
	assertNoRetryTelemetry(t, coldProg)
	for k, prog := range warmProgs {
		invocation := fmt.Sprintf("warmapp/r%d.run", k)
		if !prog.IsComplete(invocation) || invocationAttempts(prog, invocation) != 1 {
			t.Fatalf("%s complete=%v attempts=%d, want true/1",
				invocation, prog.IsComplete(invocation),
				invocationAttempts(prog, invocation))
		}
		assertNoRetryTelemetry(t, prog)
	}
	assertNoRunnerLeak(t, r)
}

// --- preparation-pool isolation ---

// Given a one-worker runner whose cold task needs a slow preparation (still
// inside ResolveExecutionRequest) while a warm-ready task that needs no
// preparation is already matched, when the delivery is handled, then the warm
// task executes to completion while preparation is provably still in
// progress — the preparation pool never occupies or hides the execution
// worker — and releasing preparation admits the cold task and joins the
// delivery with both invocations complete and no leaks.
func TestAdmissionSchedulerSlowPreparationDoesNotHideWarmReadyWork(t *testing.T) {
	prepRelease := make(chan struct{})
	var releasePrepOnce sync.Once
	releasePrep := func() {
		releasePrepOnce.Do(func() { close(prepRelease) })
	}
	t.Cleanup(releasePrep)
	cold := &scriptedReserver{
		resolveHook: func() { <-prepRelease },
		decide:      func(bool, int) runtime.ExecutionTryResult { return execReserved() },
	}
	warm := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		reserverApp(t, "coldapp", cold),
		parallelApp(t, "warmapp", 2, warm, "index.run"),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-prep-isolation")

	// Preparation has provably started (its resolve cannot return before
	// the test releases it) exactly when the warm-ready invocation has
	// already completed.
	waitFor(t, func() bool {
		return cold.resolveCount() >= 1 &&
			prog.IsComplete("warmapp/index.run")
	})
	if got := cold.count(); got != 0 {
		t.Fatalf("cold executor calls = %d while preparation was blocked, want 0",
			got)
	}
	if got := schedPending(r); got != 0 {
		t.Fatalf("pending tasks = %d while cold prepares and warm finished, "+
			"want 0 (the cold task is still preparing)", got)
	}
	if prog.IsComplete("coldapp/index.run") {
		t.Fatal("cold invocation must not complete before its preparation is released")
	}
	assertHandlePending(t, errCh)

	// Releasing preparation admits the cold task and joins the delivery
	// with each invocation charged exactly once.
	releasePrep()
	waitFor(t, func() bool { return cold.count() == 1 })
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if got := cold.resolveCount(); got != 1 {
		t.Fatalf("cold preparations = %d, want exactly 1 (no re-preparation)", got)
	}
	for _, invocation := range []string{"coldapp/index.run", "warmapp/index.run"} {
		if !prog.IsComplete(invocation) ||
			invocationAttempts(prog, invocation) != 1 {
			t.Fatalf("%s complete=%v attempts=%d, want true/1",
				invocation, prog.IsComplete(invocation),
				invocationAttempts(prog, invocation))
		}
	}
	assertNoRetryTelemetry(t, prog)
	assertNoRunnerLeak(t, r)
}

// --- preparation-pool boundedness ---

// Given one delivery matching eventPrepWorkerLimit+1 apps whose preparations
// all block inside the shared resolve, when the coordinator scales
// preparation, then concurrent preparations never exceed the bound — exactly
// eventPrepWorkerLimit run and the extra task waits with no goroutine of its
// own — and releasing the resolves lets every app prepare, execute once, and
// join.
func TestAdmissionSchedulerPreparationPoolStaysBounded(t *testing.T) {
	const extraTasks = eventPrepWorkerLimit + 1
	prepRelease := make(chan struct{})
	var releasePrepOnce sync.Once
	releasePrep := func() {
		releasePrepOnce.Do(func() { close(prepRelease) })
	}
	t.Cleanup(releasePrep)
	var active, started, maxActive atomic.Int32
	res := &scriptedReserver{
		resolveHook: func() {
			cur := active.Add(1)
			started.Add(1)
			for {
				previous := maxActive.Load()
				if cur <= previous || maxActive.CompareAndSwap(previous, cur) {
					break
				}
			}
			<-prepRelease
			active.Add(-1)
		},
		decide: func(bool, int) runtime.ExecutionTryResult { return execReserved() },
	}
	apps := make([]*PreparedApp, 0, extraTasks)
	for i := 0; i < extraTasks; i++ {
		apps = append(apps, reserverApp(t, fmt.Sprintf("prep%d", i), res))
	}
	r := NewWithMetrics(apps, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(extraTasks)

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	errCh := handleAsync(r, ctx, "m-prep-bound")

	// Exactly the bound saturates the pool and the extra task stays
	// pending without its own preparation...
	waitFor(t, func() bool {
		return active.Load() == eventPrepWorkerLimit
	})
	waitFor(t, func() bool { return schedPending(r) == 1 })

	// ...and it stays that way: with every preparation blocked, a pool
	// that spawned one goroutine per task would start a 9th preparation
	// inside this observation window (never a sequencing wait for progress).
	select {
	case <-time.After(200 * time.Millisecond):
	}
	if got := active.Load(); got != eventPrepWorkerLimit {
		t.Fatalf("concurrent preparations = %d, want exactly the bound %d",
			got, eventPrepWorkerLimit)
	}
	if got := started.Load(); got != eventPrepWorkerLimit {
		t.Fatalf("started preparations = %d, want exactly the bound %d "+
			"(the extra task waits its turn)", got, eventPrepWorkerLimit)
	}
	if got := schedPending(r); got != 1 {
		t.Fatalf("pending tasks during saturation = %d, want 1", got)
	}

	releasePrep()
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if got := res.resolveCount(); got != extraTasks {
		t.Fatalf("preparations = %d, want %d", got, extraTasks)
	}
	if got := res.count(); got != extraTasks {
		t.Fatalf("executor calls = %d, want %d", got, extraTasks)
	}
	if got := maxActive.Load(); got > eventPrepWorkerLimit {
		t.Fatalf("peak concurrent preparations = %d, want at most %d",
			got, eventPrepWorkerLimit)
	}
	for i := 0; i < extraTasks; i++ {
		invocation := fmt.Sprintf("prep%d/index.run", i)
		if !prog.IsComplete(invocation) ||
			invocationAttempts(prog, invocation) != 1 {
			t.Fatalf("%s complete=%v attempts=%d, want true/1",
				invocation, prog.IsComplete(invocation),
				invocationAttempts(prog, invocation))
		}
	}
	assertNoRetryTelemetry(t, prog)
	assertNoRunnerLeak(t, r)
}
