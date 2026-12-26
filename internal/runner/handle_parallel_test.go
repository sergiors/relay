//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	invstate "relay/internal/invocation"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

type dispatcherPanicValue struct{}

type dispatcherPanicAdmitter struct {
	panicValue  any
	panicked    chan struct{}
	succeeded   chan struct{}
	panicOnce   sync.Once
	successOnce sync.Once
}

func (*dispatcherPanicAdmitter) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	return nil
}

func (a *dispatcherPanicAdmitter) AcquireWarmPermit(
	ctx context.Context,
) (*runtime.WarmPermit, error) {
	return a.AcquireWarmPermitFor(ctx, runtime.WarmRequest{})
}

func (a *dispatcherPanicAdmitter) AcquireWarmPermitFor(
	_ context.Context, req runtime.WarmRequest,
) (*runtime.WarmPermit, error) {
	if req.App == "alpha" {
		a.panicOnce.Do(func() { close(a.panicked) })
		panic(a.panicValue)
	}
	a.successOnce.Do(func() { close(a.succeeded) })
	return nil, nil
}

// Deterministic barrier/channel coverage for the bounded per-event parallel
// dispatcher (with invocation state). Overlap is proven by executions being
// simultaneously inside the barrier executor with none released — never by
// sleeps or peak-only timing. The no-state path keeps its sequential
// fail-fast semantics and is pinned separately below.

const parallelRuleTimeout = 30 * time.Second

// barrierExecutor gates named invocations on per-invocation release channels
// so a test can hold executions mid-flight and observe overlap, caps, and
// dispatch order deterministically (channel synchronization, never sleeps).
// An invocation with no installed gate returns immediately. Gates are
// installed with gate() before Handle starts; respectCtx additionally
// unblocks a gated execution on context cancellation, returning ctx.Err().
type barrierExecutor struct {
	mu            sync.Mutex
	gates         map[string]chan struct{}
	released      map[string]bool
	errs          map[string]error
	respectCtx    bool
	entered       map[string]int
	running       int
	peak          int
	perAppRunning map[string]int
	perAppPeaks   map[string]int
	finished      []string
}

func newBarrierExecutor() *barrierExecutor {
	return &barrierExecutor{
		gates:         map[string]chan struct{}{},
		released:      map[string]bool{},
		errs:          map[string]error{},
		entered:       map[string]int{},
		perAppRunning: map[string]int{},
		perAppPeaks:   map[string]int{},
	}
}

// gate installs (once) the release channel for one invocation.
func (e *barrierExecutor) gate(invocation string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.gates[invocation]; !ok {
		e.gates[invocation] = make(chan struct{})
	}
}

// failWith makes the named invocation return err after its gate opens.
func (e *barrierExecutor) failWith(invocation string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.errs[invocation] = err
}

// release opens one invocation's gate. It is idempotent.
func (e *barrierExecutor) release(invocation string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ch, ok := e.gates[invocation]
	if !ok || e.released[invocation] {
		return
	}
	e.released[invocation] = true
	close(ch)
}

// releaseAll opens every installed gate. Idempotent; safe for t.Cleanup.
func (e *barrierExecutor) releaseAll() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for inv, ch := range e.gates {
		if !e.released[inv] {
			e.released[inv] = true
			close(ch)
		}
	}
}

func (e *barrierExecutor) Execute(
	ctx context.Context, prepared *runtime.Prepared, handler string,
	_ []byte, _ []string,
) error {
	// Apply the dispatch-time handler deadline like the real engine: the
	// executor context only carries the wider wall horizon, so a gated wait
	// must observe ExecutionTimeout itself. Without it a per-rule timeout
	// could never end a gated execution.
	if bounded, cancel := handlerDeadlineContext(ctx); cancel != nil {
		defer cancel()
		ctx = bounded
	}
	name := ""
	if prepared != nil {
		name = prepared.Name
	}
	invocation := name + "/" + handler
	e.mu.Lock()
	e.entered[invocation]++
	e.running++
	if e.running > e.peak {
		e.peak = e.running
	}
	e.perAppRunning[name]++
	if e.perAppRunning[name] > e.perAppPeaks[name] {
		e.perAppPeaks[name] = e.perAppRunning[name]
	}
	gate := e.gates[invocation]
	err := e.errs[invocation]
	respectCtx := e.respectCtx
	e.mu.Unlock()

	defer func() {
		e.mu.Lock()
		e.running--
		e.perAppRunning[name]--
		e.finished = append(e.finished, invocation)
		e.mu.Unlock()
	}()
	if gate == nil {
		return err
	}
	if respectCtx {
		select {
		case <-gate:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	<-gate
	return err
}

func (e *barrierExecutor) enteredCount(invocation string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.entered[invocation]
}

func (e *barrierExecutor) enteredTotal() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	total := 0
	for _, n := range e.entered {
		total += n
	}
	return total
}

func (e *barrierExecutor) runningCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.running
}

func (e *barrierExecutor) peakConcurrency() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.peak
}

func (e *barrierExecutor) perAppPeak(name string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.perAppPeaks[name]
}

func (e *barrierExecutor) finishedOrder() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.finished...)
}

func (e *barrierExecutor) waitEntered(t *testing.T, invocation string) {
	t.Helper()
	waitFor(t, func() bool { return e.enteredCount(invocation) > 0 })
}

func parallelRules(handlers ...string) []app.EventRule {
	rules := make([]app.EventRule, len(handlers))
	for i, h := range handlers {
		rule := alwaysMatchRule(parallelRuleTimeout)
		rule.Handler = h
		rules[i] = rule
	}
	return rules
}

func parallelApp(
	t *testing.T, name string, concurrency int,
	exec Executor, handlers ...string,
) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{
		name:        name,
		image:       "img-" + name,
		concurrency: concurrency,
		rules:       parallelRules(handlers...),
	}, exec)
}

func handleAsync(r *Runner, ctx context.Context, msgID string) chan error {
	errCh := make(chan error, 1)
	go func() { errCh <- r.Handle(ctx, msgID, map[string]any{"status": "ok"}) }()
	return errCh
}

func awaitHandle(t *testing.T, errCh chan error) error {
	t.Helper()
	select {
	case err := <-errCh:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Handle did not return within 5s (dispatcher did not join)")
		return nil
	}
}

func assertHandlePending(t *testing.T, errCh chan error) {
	t.Helper()
	select {
	case err := <-errCh:
		t.Fatalf("Handle returned %v while a gated sibling was "+
			"still running (premature settlement)", err)
	default:
	}
}

func finishedContains(e *barrierExecutor, invocation string) bool {
	return slices.Contains(e.finishedOrder(), invocation)
}

// TestHandleParallelOverlapsAcrossApps proves three matched apps execute
// simultaneously: all three are inside Execute with none released.
func TestHandleParallelOverlapsAcrossApps(t *testing.T) {
	// Given three gated always-matching apps.
	exec := newBarrierExecutor()
	for _, inv := range []string{
		"alpha/index.run", "beta/index.run", "gamma/index.run",
	} {
		exec.gate(inv)
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "beta", 2, exec, "index.run"),
		parallelApp(t, "gamma", 2, exec, "index.run"),
		parallelApp(t, "alpha", 2, exec, "index.run"),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled and all three enter Execute.
	errCh := handleAsync(r, ctx, "m-1")
	for _, inv := range []string{
		"alpha/index.run", "beta/index.run", "gamma/index.run",
	} {
		exec.waitEntered(t, inv)
	}

	// Then all three are simultaneously in flight and Handle has not
	// returned; releasing two still leaves Handle pending on the third.
	if got := exec.runningCount(); got != 3 {
		t.Fatalf("running = %d, want 3 simultaneous executions", got)
	}
	assertHandlePending(t, errCh)
	exec.release("beta/index.run")
	exec.release("gamma/index.run")
	waitFor(t, func() bool { return exec.runningCount() == 1 })
	assertHandlePending(t, errCh)

	// When the last sibling is released, Handle completes cleanly.
	exec.release("alpha/index.run")
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if got := exec.peakConcurrency(); got != 3 {
		t.Fatalf("peak concurrency = %d, want 3", got)
	}
	for _, inv := range []string{
		"alpha/index.run", "beta/index.run", "gamma/index.run",
	} {
		if !prog.IsComplete(inv) {
			t.Fatalf("%s not marked complete", inv)
		}
	}
	assertNoRunnerLeak(t, r)
	for _, img := range []string{"img-alpha", "img-beta", "img-gamma"} {
		if r.ImageInUse(img) {
			t.Fatalf("image %s still in use after Handle returned", img)
		}
	}
}

// TestHandleParallelOverlapsWithinOneApp proves two rules of one app overlap
// when its template concurrency admits both, and serialize when it is 1.
func TestHandleParallelOverlapsWithinOneApp(t *testing.T) {
	t.Run("concurrency admits both rules", func(t *testing.T) {
		exec := newBarrierExecutor()
		exec.gate("multi/a.run")
		exec.gate("multi/b.run")
		t.Cleanup(exec.releaseAll)
		r := NewWithMetrics([]*PreparedApp{
			parallelApp(t, "multi", 2, exec, "a.run", "b.run"),
		}, testutil.DiscardLogger(), nil)
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		errCh := handleAsync(r, ctx, "m-1")
		exec.waitEntered(t, "multi/a.run")
		exec.waitEntered(t, "multi/b.run")
		if got := exec.runningCount(); got != 2 {
			t.Fatalf("running = %d, want both rules of one app "+
				"in flight simultaneously", got)
		}

		exec.releaseAll()
		if err := awaitHandle(t, errCh); err != nil {
			t.Fatalf("Handle = %v, want nil", err)
		}
		if got := exec.perAppPeak("multi"); got != 2 {
			t.Fatalf("per-app peak = %d, want 2", got)
		}
		assertNoRunnerLeak(t, r)
	})

	t.Run("concurrency limits one app to one rule", func(t *testing.T) {
		exec := newBarrierExecutor()
		exec.gate("multi/a.run")
		exec.gate("multi/b.run")
		t.Cleanup(exec.releaseAll)
		r := NewWithMetrics([]*PreparedApp{
			parallelApp(t, "multi", 1, exec, "a.run", "b.run"),
			alwaysMatchFn(t, "beta", exec),
		}, testutil.DiscardLogger(), nil)
		r.SetMaxConcurrentInvocations(4)
		r.slotWait = 10 * time.Second
		prog := newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(context.Background(), prog)

		errCh := handleAsync(r, ctx, "m-1")
		waitFor(t, func() bool {
			return exec.enteredCount("multi/a.run")+
				exec.enteredCount("multi/b.run") > 0
		})
		exec.waitEntered(t, "beta/index.run")

		// Worker scheduling decides which rule acquires the only app slot
		// first. Whichever enters must exclude the other until its gate opens.
		first, second := "multi/a.run", "multi/b.run"
		if exec.enteredCount(first) == 0 {
			first, second = second, first
		}
		if got := exec.enteredCount(first); got != 1 {
			t.Fatalf("%s entered %d times before release, want 1",
				first, got)
		}
		if got := exec.enteredCount(second); got != 0 {
			t.Fatalf("%s entered %d times while %s held the per-app slot, want 0",
				second, got, first)
		}

		exec.release(first)
		exec.waitEntered(t, second)
		exec.release(second)
		if err := awaitHandle(t, errCh); err != nil {
			t.Fatalf("Handle = %v, want nil", err)
		}
		if got := exec.perAppPeak("multi"); got != 1 {
			t.Fatalf("per-app peak = %d, want exactly 1", got)
		}
		assertNoRunnerLeak(t, r)
	})
}

// TestHandleParallelGlobalLimitCapsFanout proves the worker-global cap binds
// a multi-app fan-out even when every per-app limit is high.
func TestHandleParallelGlobalLimitCapsFanout(t *testing.T) {
	// Given four apps with per-app concurrency 8 and a global cap of 2.
	exec := newBarrierExecutor()
	names := []string{"alpha", "beta", "gamma", "delta"}
	apps := make([]*PreparedApp, 0, len(names))
	for _, name := range names {
		exec.gate(name + "/index.run")
		apps = append(apps, parallelApp(t, name, 8, exec, "index.run"))
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics(apps, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(2)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	errCh := handleAsync(r, ctx, "m-1")
	waitFor(t, func() bool { return exec.enteredTotal() == 2 })

	// The dispatcher is capped at the global bound: exactly two in flight.
	if got := exec.runningCount(); got != 2 {
		t.Fatalf("running = %d, want exactly the global cap 2", got)
	}
	assertHandlePending(t, errCh)

	exec.releaseAll()
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if got := exec.peakConcurrency(); got != 2 {
		t.Fatalf("peak concurrency = %d, want <= global cap 2", got)
	}
	for _, name := range names {
		if !prog.IsComplete(name + "/index.run") {
			t.Fatalf("%s/index.run not complete", name)
		}
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleParallelFairnessLaterAppStillRuns gives app A ten rules at
// concurrency 2 plus one rule for a later app B: B must be entered while A's
// two slots are saturated, and A's queued rules must not occupy B's capacity.
func TestHandleParallelFairnessLaterAppStillRuns(t *testing.T) {
	// Given A (10 rules, concurrency 2), then B by name order.
	exec := newBarrierExecutor()
	aHandlers := make([]string, 10)
	for i := range aHandlers {
		aHandlers[i] = fmt.Sprintf("r%d.run", i)
		exec.gate("alpha/" + aHandlers[i])
	}
	exec.gate("beta/index.run")
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "alpha", 2, exec, aHandlers...),
		parallelApp(t, "beta", 2, exec, "index.run"),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(3)
	r.slotWait = 10 * time.Second
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	errCh := handleAsync(r, ctx, "m-1")

	// Saturation sync point: A's two per-app slots are held by r0/r1 and
	// B has entered anyway (fair round-robin dispatch + per-app-first
	// slot acquisition, so A's queued rules hold no global capacity).
	exec.waitEntered(t, "alpha/r0.run")
	exec.waitEntered(t, "alpha/r1.run")
	exec.waitEntered(t, "beta/index.run")
	if got := exec.enteredCount("alpha/r2.run"); got != 0 {
		t.Fatalf("alpha/r2.run entered %d times while alpha's "+
			"slots were saturated, want 0", got)
	}
	if got := exec.perAppPeak("alpha"); got != 2 {
		t.Fatalf("alpha per-app peak = %d, want 2", got)
	}

	// Releasing B frees its worker, which must now wait on alpha's
	// per-app slot for r2 — still without entering it.
	exec.release("beta/index.run")
	waitFor(t, func() bool {
		return finishedContains(exec, "beta/index.run")
	})
	if got := exec.enteredCount("alpha/r2.run"); got != 0 {
		t.Fatalf("alpha/r2.run entered after beta finished while " +
			"alpha was still saturated, want 0")
	}

	// Freeing one alpha slot admits exactly the next alpha rule.
	exec.release("alpha/r0.run")
	exec.waitEntered(t, "alpha/r2.run")

	exec.releaseAll()
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if got := exec.peakConcurrency(); got != 3 {
		t.Fatalf("peak concurrency = %d, want 3 (A×2 + B)", got)
	}
	if got := exec.perAppPeak("alpha"); got != 2 {
		t.Fatalf("alpha per-app peak = %d, want 2", got)
	}
	for _, h := range aHandlers {
		if !prog.IsComplete("alpha/" + h) {
			t.Fatalf("alpha/%s not complete", h)
		}
	}
	if !prog.IsComplete("beta/index.run") {
		t.Fatal("beta/index.run not complete")
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleParallelFairnessAcrossDeliveries proves a saturated fan-out from
// one delivery does not reserve the worker-global capacity needed by another.
func TestHandleParallelFairnessAcrossDeliveries(t *testing.T) {
	exec := newBarrierExecutor()
	aHandlers := make([]string, 10)
	aRules := make([]app.EventRule, len(aHandlers))
	for i := range aHandlers {
		aHandlers[i] = fmt.Sprintf("r%d.run", i)
		exec.gate("alpha/" + aHandlers[i])
		rule := alwaysMatchRule(parallelRuleTimeout)
		rule.Handler = aHandlers[i]
		rule.Pattern = app.Pattern{"kind": {Alternatives: []app.Alternative{
			{Literal: &app.Literal{Value: "A"}},
		}}}
		aRules[i] = rule
	}
	bRule := alwaysMatchRule(parallelRuleTimeout)
	bRule.Pattern = app.Pattern{"kind": {Alternatives: []app.Alternative{
		{Literal: &app.Literal{Value: "B"}},
	}}}
	t.Cleanup(exec.releaseAll)
	appA := buildFn(fnSpec{
		name: "alpha", image: "img-alpha", concurrency: 2, rules: aRules,
	}, exec)
	appB := buildFn(fnSpec{
		name: "beta", image: "img-beta", concurrency: 2,
		rules: []app.EventRule{bRule},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{appA, appB}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(8)
	progA, progB := newFakeInvocationState(), newFakeInvocationState()
	errA := make(chan error, 1)
	go func() {
		errA <- r.Handle(brokerredis.WithInvocationState(
			context.Background(), progA), "event-a", map[string]any{"kind": "A"})
	}()
	waitFor(t, func() bool { return exec.runningCount() == 2 })
	if got := exec.perAppPeak("alpha"); got != 2 {
		t.Fatalf("alpha per-app peak = %d, want 2", got)
	}
	enteredA := 0
	for _, handler := range aHandlers {
		if exec.enteredCount("alpha/"+handler) > 0 {
			enteredA++
		}
	}
	if enteredA != 2 {
		t.Fatalf("alpha handlers entered = %d, want exactly 2 while both slots are held", enteredA)
	}

	errB := make(chan error, 1)
	go func() {
		errB <- r.Handle(brokerredis.WithInvocationState(
			context.Background(), progB), "event-b", map[string]any{"kind": "B"})
	}()
	waitFor(t, func() bool { return finishedContains(exec, "beta/index.run") })
	if exec.perAppPeak("alpha") > 2 {
		t.Fatalf("alpha exceeded per-app concurrency: peak %d", exec.perAppPeak("alpha"))
	}
	if !progB.IsComplete("beta/index.run") {
		t.Fatal("event B did not complete while event A remained saturated")
	}
	if err := awaitHandle(t, errB); err != nil {
		t.Fatalf("event B Handle = %v, want nil", err)
	}
	assertHandlePending(t, errA)

	exec.releaseAll()
	if err := awaitHandle(t, errA); err != nil {
		t.Fatalf("event A Handle = %v, want nil", err)
	}
	if got := exec.perAppPeak("alpha"); got != 2 {
		t.Fatalf("alpha per-app peak = %d, want exactly 2", got)
	}
	for _, handler := range aHandlers {
		if !progA.IsComplete("alpha/" + handler) {
			t.Fatalf("event A alpha/%s not complete", handler)
		}
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleParallelHighFanoutCompletes proves a 1,000-invocation event
// completes through the dispatcher. Worker and app concurrency caps are
// covered by the focused cap tests.
func TestHandleParallelHighFanoutCompletes(t *testing.T) {
	const matches = 1000
	exec := newBarrierExecutor()
	handlers := make([]string, matches)
	for i := range handlers {
		handlers[i] = fmt.Sprintf("r%d.run", i)
	}
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "single", 2, exec, handlers...),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(8)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	errCh := handleAsync(r, ctx, "m-1")
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	if got := exec.enteredTotal(); got != matches {
		t.Fatalf("entered total = %d, want %d", got, matches)
	}
	prog.mu.Lock()
	marks := len(prog.marks)
	prog.mu.Unlock()
	if marks != matches {
		t.Fatalf("completions = %d, want %d (every invocation once)",
			marks, matches)
	}
	for _, handler := range handlers {
		if !prog.IsComplete("single/" + handler) {
			t.Fatalf("single/%s not marked complete", handler)
		}
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleParallelConcurrentEventsBounded proves concurrent deliveries
// share one global execution bound through the semaphores at the requested
// scale: sixteen deliveries matching ten siblings each (160 executions),
// all held to the global cap by barriers rather than timing.
func TestHandleParallelConcurrentEventsBounded(t *testing.T) {
	// Given two gated apps with five rules each (10 matches per event)
	// and sixteen concurrent deliveries (own state each).
	exec := newBarrierExecutor()
	handlers := []string{"r0.run", "r1.run", "r2.run", "r3.run", "r4.run"}
	for _, appName := range []string{"alpha", "beta"} {
		for _, h := range handlers {
			exec.gate(appName + "/" + h)
		}
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "alpha", 4, exec, handlers...),
		parallelApp(t, "beta", 4, exec, handlers...),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(3)

	const events = 16
	const matchesPerEvent = 10
	progs := make([]*fakeInvocationState, events)
	errChs := make([]chan error, events)
	for i := 0; i < events; i++ {
		progs[i] = newFakeInvocationState()
		ctx := brokerredis.WithInvocationState(
			context.Background(), progs[i])
		errChs[i] = handleAsync(r, ctx, fmt.Sprintf("m-%d", i))
	}

	// Saturation: global cap 3 in flight across all sixteen deliveries.
	// Nothing can finish before releaseAll, so cumulative entries equal
	// the running count and can never overshoot the cap.
	waitFor(t, func() bool { return exec.enteredTotal() == 3 })
	if got := exec.runningCount(); got != 3 {
		t.Fatalf("running = %d, want exactly global cap 3", got)
	}

	exec.releaseAll()
	for i, errCh := range errChs {
		if err := awaitHandle(t, errCh); err != nil {
			t.Fatalf("event %d Handle = %v, want nil", i, err)
		}
	}
	if got := exec.peakConcurrency(); got != 3 {
		t.Fatalf("peak concurrency = %d, want 3", got)
	}
	if got := exec.enteredTotal(); got != events*matchesPerEvent {
		t.Fatalf("entered total = %d, want %d (every match of every "+
			"event executed exactly once)",
			got, events*matchesPerEvent)
	}
	for i, prog := range progs {
		for _, appName := range []string{"alpha", "beta"} {
			for _, h := range handlers {
				if !prog.IsComplete(appName + "/" + h) {
					t.Fatalf("event %d: %s/%s not complete",
						i, appName, h)
				}
			}
		}
		prog.mu.Lock()
		marks := len(prog.marks)
		prog.mu.Unlock()
		if marks != matchesPerEvent {
			t.Fatalf("event %d completions = %d, want %d",
				i, marks, matchesPerEvent)
		}
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleParallelReversedCompletionStableAggregation forces completion
// in reverse match order and pins that the returned retryable error is
// still the first failure in original match order.
func TestHandleParallelReversedCompletionStableAggregation(t *testing.T) {
	// Given alpha (errA) and beta (errB) failing, gamma succeeding, all gated.
	errAlpha := errors.New("alpha boom")
	errBeta := errors.New("beta boom")
	exec := newBarrierExecutor()
	exec.gate("alpha/index.run")
	exec.gate("beta/index.run")
	exec.gate("gamma/index.run")
	exec.failWith("alpha/index.run", errAlpha)
	exec.failWith("beta/index.run", errBeta)
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "gamma", 2, exec, "index.run"),
		parallelApp(t, "alpha", 2, exec, "index.run"),
		parallelApp(t, "beta", 2, exec, "index.run"),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	errCh := handleAsync(r, ctx, "m-1")
	for _, inv := range []string{
		"alpha/index.run", "beta/index.run", "gamma/index.run",
	} {
		exec.waitEntered(t, inv)
	}
	// Complete in exact reverse: gamma, beta, alpha.
	exec.release("gamma/index.run")
	waitFor(t, func() bool {
		return finishedContains(exec, "gamma/index.run")
	})
	assertHandlePending(t, errCh)
	exec.release("beta/index.run")
	waitFor(t, func() bool {
		return finishedContains(exec, "beta/index.run")
	})
	assertHandlePending(t, errCh)
	exec.release("alpha/index.run")

	err := awaitHandle(t, errCh)
	if !errors.Is(err, errAlpha) {
		t.Fatalf("Handle = %v, want alpha's sentinel (first in "+
			"match order despite completing last)", err)
	}
	if errors.Is(err, errBeta) {
		t.Fatalf("Handle = %v, must not carry beta's sentinel", err)
	}
	if !prog.IsComplete("gamma/index.run") {
		t.Fatal("gamma should be complete")
	}
	// Default retries: both failures are retryable (one backoff each),
	// neither exhausts, and only alpha's error is surfaced.
	if got := len(prog.failures); got != 2 {
		t.Fatalf("recorded retry failures = %d, want 2 (alpha+beta)", got)
	}
	if len(prog.exhausted) != 0 {
		t.Fatalf("exhausted = %v, want none (retryable has precedence)", prog.exhausted)
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleParallelReversedCompletionExhaustionOrder forces reverse
// completion of three exhausting siblings and pins the typed aggregate's
// match-order listing.
func TestHandleParallelReversedCompletionExhaustionOrder(t *testing.T) {
	exec := newBarrierExecutor()
	for _, name := range []string{"alpha", "beta", "gamma"} {
		exec.gate(name + "/index.run")
		exec.failWith(name+"/index.run", errors.New(name+" boom"))
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		exhaustingParallelApp(t, "gamma", exec),
		exhaustingParallelApp(t, "alpha", exec),
		exhaustingParallelApp(t, "beta", exec),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	errCh := handleAsync(r, ctx, "m-1")
	for _, inv := range []string{
		"alpha/index.run", "beta/index.run", "gamma/index.run",
	} {
		exec.waitEntered(t, inv)
	}
	exec.release("gamma/index.run")
	waitFor(t, func() bool {
		return finishedContains(exec, "gamma/index.run")
	})
	exec.release("beta/index.run")
	waitFor(t, func() bool {
		return finishedContains(exec, "beta/index.run")
	})
	exec.release("alpha/index.run")

	err := awaitHandle(t, errCh)
	if !errors.Is(err, invstate.ErrInvocationExhausted) {
		t.Fatalf("Handle = %v (%T), want ErrInvocationExhausted", err, err)
	}
	assertExhaustedOrder(t, err, []string{"alpha", "beta", "gamma"})
	assertNoRunnerLeak(t, r)
}

func exhaustingParallelApp(t *testing.T, name string, exec Executor) *PreparedApp {
	t.Helper()
	rule := alwaysMatchRule(parallelRuleTimeout)
	rule.Retries = 0
	return buildFn(fnSpec{
		name:  name,
		image: "img-" + name,
		rules: []app.EventRule{rule},
	}, exec)
}

func assertExhaustedOrder(t *testing.T, err error, wantApps []string) {
	t.Helper()
	var typed *invstate.HandlerExhaustedError
	if !errors.As(err, &typed) {
		t.Fatalf("Handle error = %v (%T), want *HandlerExhaustedError",
			err, err)
	}
	if len(typed.Invocations) != len(wantApps) {
		t.Fatalf("exhausted invocations = %+v, want %d entries",
			typed.Invocations, len(wantApps))
	}
	for i, want := range wantApps {
		got := typed.Invocations[i]
		if got.App != want || got.Handler != "index.run" || got.Attempts != 1 {
			t.Fatalf("invocation %d = %+v, want %s/index.run "+
				"attempt 1 (match order, not completion order)",
				i, got, want)
		}
	}
}

// TestHandleParallelCancellationJoinsRunningAndSkipsQueued cancels a
// delivery with two siblings in flight and two queued: Handle joins the
// running pair, queued siblings never enter, charge nothing, and are
// never reported as successes.
func TestHandleParallelCancellationJoinsRunningAndSkipsQueued(t *testing.T) {
	exec := newBarrierExecutor()
	exec.respectCtx = true
	for _, inv := range []string{
		"alpha/a.run", "alpha/b.run",
		"beta/index.run", "gamma/index.run",
	} {
		exec.gate(inv)
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "alpha", 4, exec, "a.run", "b.run"),
		parallelApp(t, "beta", 4, exec, "index.run"),
		parallelApp(t, "gamma", 4, exec, "index.run"),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(2)
	prog := newFakeInvocationState()
	ctx, cancel := context.WithCancel(context.Background())
	ctx = brokerredis.WithInvocationState(ctx, prog)

	errCh := handleAsync(r, ctx, "m-1")
	// Dispatch order is A.r0, B, G, A.r1 (round-robin); two workers hold
	// the first two. Identify the entered pair from the executor itself.
	waitFor(t, func() bool { return exec.enteredTotal() == 2 })
	entered := enteredInvocations(exec, []string{
		"alpha/a.run", "alpha/b.run", "beta/index.run", "gamma/index.run",
	})
	if len(entered) != 2 {
		t.Fatalf("entered = %v, want exactly the 2 running siblings",
			entered)
	}
	cancel()

	err := awaitHandle(t, errCh)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle = %v, want ErrInvocationNotEligible "+
			"(canceled delivery stays pending)", err)
	}
	// Join proof: nothing is still executing after Handle returned.
	if got := exec.runningCount(); got != 0 {
		t.Fatalf("running = %d after Handle returned, want 0 (joined)", got)
	}
	for _, inv := range []string{
		"alpha/a.run", "alpha/b.run", "beta/index.run", "gamma/index.run",
	} {
		if !slices.Contains(entered, inv) {
			if got := exec.enteredCount(inv); got != 0 {
				t.Fatalf("queued %s entered %d times after "+
					"cancellation, want 0", inv, got)
			}
			if got := prog.attempts[inv]; got != 0 {
				t.Fatalf("queued %s attempts = %d, want 0 "+
					"(unstarted spends no attempt)", inv, got)
			}
		}
	}
	prog.mu.Lock()
	failures := len(prog.failures)
	exhausted := len(prog.exhausted)
	prog.mu.Unlock()
	if failures != 0 || exhausted != 0 {
		t.Fatalf("failures=%d exhausted=%d, want 0/0 (lifecycle "+
			"cancellation persists no retry/exhaustion)", failures, exhausted)
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleParallelCancelAfterSiblingSuccessStaysPending pins the
// no-unstarted-as-success contract on the parallel path: running siblings
// that succeed despite cancellation complete, but queued siblings left
// unstarted keep the whole delivery pending (never a nil ACK).
func TestHandleParallelCancelAfterSiblingSuccessStaysPending(t *testing.T) {
	exec := newBarrierExecutor() // gates ignore ctx: siblings succeed out.
	for _, inv := range []string{
		"alpha/a.run", "alpha/b.run",
		"beta/index.run", "gamma/index.run",
	} {
		exec.gate(inv)
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "alpha", 4, exec, "a.run", "b.run"),
		parallelApp(t, "beta", 4, exec, "index.run"),
		parallelApp(t, "gamma", 4, exec, "index.run"),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(2)
	prog := newFakeInvocationState()
	ctx, cancel := context.WithCancel(context.Background())
	ctx = brokerredis.WithInvocationState(ctx, prog)

	errCh := handleAsync(r, ctx, "m-1")
	waitFor(t, func() bool { return exec.enteredTotal() == 2 })
	entered := enteredInvocations(exec, []string{
		"alpha/a.run", "alpha/b.run", "beta/index.run", "gamma/index.run",
	})

	cancel()
	exec.releaseAll()

	err := awaitHandle(t, errCh)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle = %v, want ErrInvocationNotEligible: "+
			"unstarted siblings must keep the delivery pending", err)
	}
	for _, inv := range entered {
		if !prog.IsComplete(inv) {
			t.Fatalf("running sibling %s should have completed", inv)
		}
	}
	for _, inv := range []string{
		"alpha/a.run", "alpha/b.run", "beta/index.run", "gamma/index.run",
	} {
		if slices.Contains(entered, inv) {
			continue
		}
		if got := exec.enteredCount(inv); got != 0 {
			t.Fatalf("queued %s entered %d times, want 0", inv, got)
		}
		if prog.IsComplete(inv) || prog.IsTerminal(inv) {
			t.Fatalf("queued %s must be neither complete nor "+
				"terminal (never started)", inv)
		}
	}
	assertNoRunnerLeak(t, r)
}

func enteredInvocations(e *barrierExecutor, candidates []string) []string {
	var out []string
	for _, inv := range candidates {
		if e.enteredCount(inv) > 0 {
			out = append(out, inv)
		}
	}
	return out
}

// TestHandleParallelPanicSiblingCompletesAndResourcesReleased proves a
// panicking sibling is converted to a failed attempt in its own worker
// while gated siblings still complete and every resource is released.
func TestHandleParallelPanicSiblingCompletesAndResourcesReleased(t *testing.T) {
	beta := newBarrierExecutor()
	beta.gate("beta/index.run")
	t.Cleanup(beta.releaseAll)
	gamma := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		exhaustingParallelApp(t, "alpha", panicExecutor{}),
		parallelApp(t, "beta", 2, beta, "index.run"),
		alwaysMatchFn(t, "gamma", gamma),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	errCh := handleAsync(r, ctx, "m-1")
	beta.waitEntered(t, "beta/index.run")
	waitFor(t, func() bool {
		prog.mu.Lock()
		defer prog.mu.Unlock()
		return prog.exhausted["alpha/index.run"] == 1
	})
	// Alpha's panic/exhaustion is settled but beta is still gated:
	// Handle must be joined on beta, not returned early.
	assertHandlePending(t, errCh)

	beta.release("beta/index.run")
	err := awaitHandle(t, errCh)
	var typed *invstate.HandlerExhaustedError
	if !errors.As(err, &typed) {
		t.Fatalf("Handle = %v (%T), want typed exhaustion for the "+
			"panicking sibling", err, err)
	}
	if len(typed.Invocations) != 1 ||
		typed.Invocations[0].App != "alpha" ||
		typed.Invocations[0].Attempts != 1 {
		t.Fatalf("exhausted = %+v, want only alpha attempt 1",
			typed.Invocations)
	}
	if !prog.IsComplete("beta/index.run") || !prog.IsComplete("gamma/index.run") {
		t.Fatal("beta and gamma should complete despite alpha's panic")
	}
	if gamma.count() != 1 {
		t.Fatalf("gamma calls = %d, want 1", gamma.count())
	}
	if got := beta.runningCount(); got != 0 {
		t.Fatalf("beta running = %d after return, want 0", got)
	}
	assertNoRunnerLeak(t, r)
	if r.ImageInUse("img-alpha") {
		t.Fatal("alpha image still in use after panic-path return")
	}
}

func TestHandleParallelDispatcherPanicJoinsSiblingAndPreservesStack(t *testing.T) {
	panicValue := &dispatcherPanicValue{}
	admitter := &dispatcherPanicAdmitter{
		panicValue: panicValue,
		panicked:   make(chan struct{}),
		succeeded:  make(chan struct{}),
	}
	sibling := &countingExecutor{}
	logger, logs := debugBufferLogger()
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "alpha", 2, admitter, "index.run"),
		parallelApp(t, "beta", 2, sibling, "index.run"),
	}, logger, nil)
	r.SetMaxConcurrentInvocations(2)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	recovered := make(chan any, 1)
	go func() {
		defer func() { recovered <- recover() }()
		_ = r.Handle(ctx, "m-1", map[string]any{"status": "ok"})
	}()

	select {
	case <-admitter.panicked:
	case <-time.After(5 * time.Second):
		t.Fatal("warm admission did not panic")
	}
	select {
	case <-admitter.succeeded:
	case <-time.After(5 * time.Second):
		t.Fatal("sibling did not complete warm admission")
	}
	select {
	case got := <-recovered:
		if got != panicValue {
			t.Fatalf("recovered panic = %#v, want identical value %#v", got, panicValue)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Handle did not return after joining dispatcher workers")
	}

	if sibling.count() != 1 || !prog.IsComplete("beta/index.run") {
		t.Fatalf("sibling calls=%d complete=%v, want 1/true",
			sibling.count(), prog.IsComplete("beta/index.run"))
	}
	if got := logs.String(); !strings.Contains(got, "Event rule worker panicked") ||
		!strings.Contains(got, "panic_value") ||
		!strings.Contains(got, "AcquireWarmPermitFor") ||
		!strings.Contains(got, "executeEventTasks") ||
		!strings.Contains(got, "goroutine") {
		t.Fatalf("dispatcher panic log lacks original worker stack:\n%s", got)
	}
	stackStart := strings.Index(logs.String(), "stack=")
	if stackStart < 0 || !strings.Contains(logs.String()[stackStart:], "goroutine") {
		t.Fatalf("dispatcher panic log has no captured stack:\n%s", logs.String())
	}
	assertNoRunnerLeak(t, r)
	for _, image := range []string{"img-alpha", "img-beta"} {
		if r.ImageInUse(image) {
			t.Fatalf("image %s still in use after dispatcher panic", image)
		}
	}
}

// TestHandleParallelSlotTimeoutSiblingStillCompletes proves a sibling
// rejected pre-claim for a saturated per-app slot spends no attempt while
// its parallel sibling completes, and the delivery stays pending.
func TestHandleParallelSlotTimeoutSiblingStillCompletes(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "alpha", alpha),
		alwaysMatchFn(t, "beta", beta),
	}, testutil.DiscardLogger(), nil)
	r.slotWait = 50 * time.Millisecond
	_, betaSem := r.concurrencySems("beta", 0)
	for i := 0; i < cap(betaSem.slots); i++ {
		betaSem.slots <- struct{}{}
	}
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})
	for i := 0; i < cap(betaSem.slots); i++ {
		<-betaSem.slots
	}

	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle = %v, want ErrInvocationNotEligible "+
			"(with-state pending beats sibling success)", err)
	}
	if alpha.count() != 1 || beta.count() != 0 {
		t.Fatalf("calls alpha=%d beta=%d, want 1/0", alpha.count(), beta.count())
	}
	if got := prog.attempts["beta/index.run"]; got != 0 {
		t.Fatalf("beta attempts = %d, want 0 (pre-claim rejection)", got)
	}
	if !prog.IsComplete("alpha/index.run") {
		t.Fatal("alpha should be complete")
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleNoStateRemainsSequentialFailFast pins that direct no-state
// callers never enter the parallel dispatcher: while the first handler is
// in flight, later handlers have not started, and the first failure
// returns plainly with later handlers never run.
func TestHandleNoStateRemainsSequentialFailFast(t *testing.T) {
	errAlpha := errors.New("alpha boom")
	exec := newBarrierExecutor()
	exec.gate("alpha/index.run")
	exec.failWith("alpha/index.run", errAlpha)
	t.Cleanup(exec.releaseAll)
	beta := &countingExecutor{}
	gamma := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "alpha", 2, exec, "index.run"),
		parallelApp(t, "beta", 2, beta, "index.run"),
		parallelApp(t, "gamma", 2, gamma, "index.run"),
	}, testutil.DiscardLogger(), nil)

	// No invocation state in ctx: sequential fail-fast path.
	errCh := handleAsync(r, context.Background(), "m-1")
	exec.waitEntered(t, "alpha/index.run")

	// While alpha is in flight, beta/gamma cannot have started.
	if beta.count() != 0 || gamma.count() != 0 {
		t.Fatalf("later handlers started before alpha returned: "+
			"beta=%d gamma=%d, want 0/0 (sequential no-state path)",
			beta.count(), gamma.count())
	}
	assertHandlePending(t, errCh)

	exec.release("alpha/index.run")
	err := awaitHandle(t, errCh)
	if !errors.Is(err, errAlpha) {
		t.Fatalf("Handle = %v, want alpha's plain sentinel", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) ||
		errors.Is(err, invstate.ErrInvocationExhausted) ||
		errors.Is(err, ErrAppUnavailable) {
		t.Fatalf("Handle = %v, want the plain sentinel unwrapped", err)
	}
	if beta.count() != 0 || gamma.count() != 0 {
		t.Fatalf("calls beta=%d gamma=%d, want 0/0 after fail-fast",
			beta.count(), gamma.count())
	}
	assertNoRunnerLeak(t, r)
	if r.ImageInUse("img-alpha") {
		t.Fatal("alpha image still in use after fail-fast return")
	}
}

// TestHandleParallelGlobalConcurrencyOneStaysSequential pins the effective
// global concurrency of one: with durable state and three matched siblings,
// the dispatcher collapses to a single worker, so executions run strictly one
// at a time in match order no matter that every app's own concurrency admits
// more.
func TestHandleParallelGlobalConcurrencyOneStaysSequential(t *testing.T) {
	// Given three matched apps whose own concurrency (2 each) would admit
	// overlap, under a worker-global cap of one.
	exec := newBarrierExecutor()
	for _, inv := range []string{
		"alpha/index.run", "beta/index.run", "gamma/index.run",
	} {
		exec.gate(inv)
	}
	t.Cleanup(exec.releaseAll)
	r := NewWithMetrics([]*PreparedApp{
		parallelApp(t, "alpha", 2, exec, "index.run"),
		parallelApp(t, "beta", 2, exec, "index.run"),
		parallelApp(t, "gamma", 2, exec, "index.run"),
	}, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled, only the first sibling may enter.
	errCh := handleAsync(r, ctx, "m-1")
	exec.waitEntered(t, "alpha/index.run")
	if got := exec.enteredTotal(); got != 1 {
		t.Fatalf("entered = %d, want 1 (global concurrency 1 runs one "+
			"sibling at a time)", got)
	}
	if exec.enteredCount("beta/index.run") != 0 ||
		exec.enteredCount("gamma/index.run") != 0 {
		t.Fatal("a later sibling started while the first was in flight")
	}
	assertHandlePending(t, errCh)

	// Each release admits exactly the next sibling in match order, and
	// never two at once.
	exec.release("alpha/index.run")
	exec.waitEntered(t, "beta/index.run")
	if got := exec.enteredTotal(); got != 2 {
		t.Fatalf("entered = %d, want 2 (beta admitted after alpha "+
			"finished, gamma still waiting)", got)
	}
	assertHandlePending(t, errCh)

	exec.release("beta/index.run")
	exec.waitEntered(t, "gamma/index.run")
	if got := exec.runningCount(); got != 1 {
		t.Fatalf("running = %d, want 1 (still a single active sibling)",
			got)
	}
	assertHandlePending(t, errCh)

	// When the last sibling is released, Handle completes cleanly.
	exec.release("gamma/index.run")
	if err := awaitHandle(t, errCh); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}

	// Then the observed concurrency never exceeded one, executions
	// happened in match order, and every sibling completed exactly once.
	if got := exec.peakConcurrency(); got != 1 {
		t.Fatalf("peak concurrency = %d, want 1", got)
	}
	wantOrder := []string{
		"alpha/index.run", "beta/index.run", "gamma/index.run",
	}
	if got := exec.finishedOrder(); !slices.Equal(got, wantOrder) {
		t.Fatalf("finished order = %v, want %v (match order under a "+
			"single worker)", got, wantOrder)
	}
	for _, inv := range wantOrder {
		if !prog.IsComplete(inv) {
			t.Fatalf("%s not marked complete", inv)
		}
		if got := exec.enteredCount(inv); got != 1 {
			t.Fatalf("%s entered %d times, want exactly once", inv, got)
		}
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleParallelRuleTimeoutFailsOnlyThatSibling proves a per-invocation
// rule timeout is scoped to its own sibling: alpha's gated handler ends at
// its own deadline with a retryable failure while beta's parallel sibling —
// untouched by that deadline — still runs to a successful completion.
func TestHandleParallelRuleTimeoutFailsOnlyThatSibling(t *testing.T) {
	// Given alpha's rule times out quickly while its handler waits on a
	// gate that only the deadline can end, and a beta sibling gated on a
	// plain release channel under the default long rule timeout.
	alpha := newBarrierExecutor()
	alpha.respectCtx = true
	alpha.gate("alpha/index.run")
	t.Cleanup(alpha.releaseAll)
	beta := newBarrierExecutor()
	beta.gate("beta/index.run")
	t.Cleanup(beta.releaseAll)
	timeoutRule := alwaysMatchRule(250 * time.Millisecond)
	r := NewWithMetrics([]*PreparedApp{
		buildFn(fnSpec{
			name:  "alpha",
			image: "img-alpha",
			rules: []app.EventRule{timeoutRule},
		}, alpha),
		parallelApp(t, "beta", 2, beta, "index.run"),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled, both siblings enter in parallel.
	errCh := handleAsync(r, ctx, "m-1")
	alpha.waitEntered(t, "alpha/index.run")
	beta.waitEntered(t, "beta/index.run")

	// When alpha's own deadline fires (its gated handler observes the
	// canceled handler context) — awaited through the recorded failure,
	// never a sleep...
	waitFor(t, func() bool {
		prog.mu.Lock()
		defer prog.mu.Unlock()
		return len(prog.failures) == 1
	})

	// Then only alpha's attempt failed: beta is still mid-flight and
	// complete-free, and Handle is joined on it rather than returned.
	if got := beta.runningCount(); got != 1 {
		t.Fatalf("beta running = %d, want 1 (a sibling's timeout must "+
			"not end other executions)", got)
	}
	if prog.IsComplete("beta/index.run") {
		t.Fatal("beta must not be complete while still gated")
	}
	if got := alpha.enteredCount("alpha/index.run"); got != 1 {
		t.Fatalf("alpha entered %d times, want exactly 1", got)
	}
	if !finishedContains(alpha, "alpha/index.run") {
		t.Fatal("alpha's execution should have ended at its deadline")
	}
	prog.mu.Lock()
	attemptsAlpha := prog.attempts["alpha/index.run"]
	attemptsBeta := prog.attempts["beta/index.run"]
	failures := len(prog.failures)
	exhausted := len(prog.exhausted)
	prog.mu.Unlock()
	if attemptsAlpha != 1 || attemptsBeta != 1 {
		t.Fatalf("attempts alpha=%d beta=%d, want 1/1 (the timeout "+
			"charges exactly alpha's one claimed attempt)",
			attemptsAlpha, attemptsBeta)
	}
	if failures != 1 || exhausted != 0 {
		t.Fatalf("failures=%d exhausted=%d, want 1/0 (one retry "+
			"scheduled, nothing terminal)", failures, exhausted)
	}
	assertHandlePending(t, errCh)

	// When beta completes, Handle returns alpha's timeout as a retryable
	// failure: the deadline is surfaced, no exhaustion is reported, and
	// beta's success is durable.
	beta.release("beta/index.run")
	err := awaitHandle(t, errCh)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Handle = %v, want the timed-out sibling's "+
			"context.DeadlineExceeded", err)
	}
	if errors.Is(err, invstate.ErrInvocationExhausted) {
		t.Fatalf("Handle = %v, must not report exhaustion (the rule "+
			"still has retry budget)", err)
	}
	if !prog.IsComplete("beta/index.run") {
		t.Fatal("beta should be complete after its release")
	}
	if prog.IsComplete("alpha/index.run") || prog.IsTerminal("alpha/index.run") {
		t.Fatal("alpha must be neither complete nor terminal after its " +
			"timed-out attempt (retry backoff owns it)")
	}
	prog.mu.Lock()
	failures = len(prog.failures)
	prog.mu.Unlock()
	if failures != 1 {
		t.Fatalf("recorded failures = %d, want exactly 1", failures)
	}
	assertNoRunnerLeak(t, r)
	for _, img := range []string{"img-alpha", "img-beta"} {
		if r.ImageInUse(img) {
			t.Fatalf("image %s still in use after Handle returned", img)
		}
	}
}
