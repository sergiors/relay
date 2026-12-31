//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// twoTaskRefusalFixture drives the mixed slot/runtime refusal INTERACTION
// between two distinct pending tasks under two global slots:
//
//   - a held real alpha invocation occupies alpha's app slot (concurrency 1)
//     plus one of the two global slots, through the production reservation
//     path;
//   - task A2 (alpha) is refused at the app slot and waits on its captured
//     SlotWakeToken;
//   - task B (beta) acquires the one remaining global slot, is refused by
//     the runtime every time, and rolls those slots back — with an
//     established execution worker idle throughout.
type twoTaskRefusalFixture struct {
	r      *Runner
	aRes   *scriptedReserver
	bRes   *scriptedReserver
	flip   *atomic.Bool
	held   *SlotReservation
	progA2 *fakeInvocationState
	progB  *fakeInvocationState
	errA2  chan error
	errB   chan error
}

// alphaSlotWakeClosed reports whether a slot-waiting task currently stores an
// already-closed wake token — the smoking gun that another task's admission
// rollback closed the token after it was captured.
func alphaSlotWakeClosed(r *Runner) (closed, waiting bool) {
	r.sched.mu.Lock()
	defer r.sched.mu.Unlock()
	for task := range r.sched.pending {
		if task.phase == taskPending && task.slotWaiting {
			waiting = true
			if task.slotWake != nil {
				select {
				case <-task.slotWake.Done():
					closed = true
				default:
				}
			}
		}
	}
	return closed, waiting
}

// settleTwoTaskMixedRefusals builds the fixture and waits until both refusal
// states are established: A2 slot-waiting on alpha's held app token, and B
// having consumed at least one runtime reservation attempt (which it then
// rolls back). The caller owns base (kept alive for resume, canceled for the
// cancellation scenario) and must release/close the fixture via cleanup.
func settleTwoTaskMixedRefusals(t *testing.T, base context.Context) *twoTaskRefusalFixture {
	t.Helper()
	flip := &atomic.Bool{}
	// alpha's runtime always grants: A2 can only ever be stopped by alpha's
	// held app slot, and admits the moment that capacity is released.
	aRes := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult { return execReserved() },
	}
	// beta's runtime refuses until the capacity flip.
	bRes := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult {
			if flip.Load() {
				return execReserved()
			}
			return execUnavailable()
		},
	}
	scoped := func(handler, kind string) app.EventRule {
		rule := alwaysMatchRule(parallelRuleTimeout)
		rule.Handler = handler
		rule.Pattern = app.Pattern{"kind": {Alternatives: []app.Alternative{
			{Literal: &app.Literal{Value: kind}},
		}}}
		return rule
	}
	r := NewWithMetrics([]*PreparedApp{
		buildFn(fnSpec{
			name: "alpha", image: "img-alpha", concurrency: 1,
			rules: []app.EventRule{scoped("index.run", "A")},
		}, aRes),
		buildFn(fnSpec{
			name: "beta", image: "img-beta", concurrency: 1,
			rules: []app.EventRule{scoped("index.run", "B")},
		}, bRes),
	}, testutil.DiscardLogger(), nil)
	// Two global slots and two workers: the held invocation consumes one
	// global slot, B acquires the remaining one, and two established workers
	// stay idle between rounds.
	r.SetMaxConcurrentInvocations(2)
	r.slotWait = 30 * time.Second
	r.warmWait = 30 * time.Second

	// The held real alpha invocation: production reservation path, occupying
	// alpha's app slot plus one global slot for the whole scenario.
	held := r.TryReserveSlots("alpha", 1)
	if held.Outcome != SlotAcquired || held.Reservation == nil {
		t.Fatalf("external alpha slot reservation outcome = %v, want SlotAcquired",
			held.Outcome)
	}
	heldSlot := held.Reservation

	progA2 := newFakeInvocationState()
	progB := newFakeInvocationState()
	errA2 := handleEventAsync(r,
		brokerredis.WithInvocationState(base, progA2), "m-a2",
		map[string]any{"kind": "A"})
	// A2 must register first so the fair order serves it before B each round.
	waitFor(t, func() bool {
		r.sched.mu.Lock()
		defer r.sched.mu.Unlock()
		for task := range r.sched.pending {
			if task.phase == taskPending && task.slotWaiting {
				return true
			}
		}
		return false
	})
	errB := handleEventAsync(r,
		brokerredis.WithInvocationState(base, progB), "m-b",
		map[string]any{"kind": "B"})
	waitFor(t, func() bool { return bRes.tryCount() >= 1 && schedPending(r) == 2 })
	assertHandlePending(t, errA2)
	assertHandlePending(t, errB)

	t.Cleanup(func() {
		heldSlot.Release()
		_ = r.CloseContext(context.Background())
	})

	return &twoTaskRefusalFixture{
		r: r, aRes: aRes, bRes: bRes, flip: flip,
		held: heldSlot, progA2: progA2, progB: progB,
		errA2: errA2, errB: errB,
	}
}

// assertMixedRefusalSettled observes a window in which the settled mixed
// refusal state must not move at all: no pump rounds, no beta reservation
// attempts, and alpha's stored slot wake still open. When beta's rollback
// closes alpha's freshly captured wake token every round, the coordinator
// re-selects the closed token immediately instead of parking: pumpCount and
// beta's reservation attempts grow without bound (a hot spin), and alpha's
// stored token reads closed — all reported together as reproduction evidence.
func assertMixedRefusalSettled(t *testing.T, r *Runner, bRes *scriptedReserver) {
	t.Helper()
	pumps := schedulerPumpCount(r)
	tries := bRes.tryCount()
	time.Sleep(300 * time.Millisecond)
	pumpDelta := schedulerPumpCount(r) - pumps
	tryDelta := bRes.tryCount() - tries
	wakeClosed, waiting := alphaSlotWakeClosed(r)
	if pumpDelta > 4 || tryDelta > 4 || wakeClosed {
		t.Fatalf("mixed slot/runtime refusal did not settle with an idle "+
			"worker: pumpCount +%d over 300ms, beta reservation attempts +%d, "+
			"alpha slot-waiting=%v stored wake closed=%v — beta's rollback is "+
			"closing alpha's captured wake token each round, so the "+
			"coordinator re-wakes instead of parking (%s)",
			pumpDelta, tryDelta, waiting, wakeClosed, schedulerStateString(r))
	}
	if !waiting {
		t.Fatalf("alpha task is no longer slot-waiting (%s)",
			schedulerStateString(r))
	}
}

// Given the two-task mixed refusal state (A2 slot-waiting on the held alpha
// capacity, B runtime-refused with its slots rolled back, both workers idle),
// then the coordinator must PARK: pump rounds and reservation attempts stop,
// alpha's wake token stays open, nothing claims an attempt, and no slot is
// leaked beyond the held invocation's own reservation. When alpha's genuine
// capacity is then released, A2 admits through its real SlotWakeToken and
// executes exactly once while B stays refused; when runtime capacity later
// appears (flip plus the composed wake, the seam carrying a genuine runtime
// wake a fake cannot fabricate), B completes exactly once. The joined state
// has no retry telemetry and no leaked resource.
func TestSchedulerMixedRefusalsSettleWithoutChurnThenResume(t *testing.T) {
	fx := settleTwoTaskMixedRefusals(t, context.Background())

	// Settle contract: parked coordinator, no attempt churn, open token.
	assertMixedRefusalSettled(t, fx.r, fx.bRes)

	// Workers idle, only the held invocation's slots occupied: the refusals
	// rolled everything back (no leak) and claimed nothing.
	fx.r.sched.mu.Lock()
	run := fx.r.sched.run
	workers, idle := 0, -1
	if run != nil {
		workers, idle = run.workers, len(run.idle)
	}
	fx.r.sched.mu.Unlock()
	if workers != 2 || idle != 2 {
		t.Fatalf("workers=%d idle=%d, want two established idle workers (%s)",
			workers, idle, schedulerStateString(fx.r))
	}
	if got := fx.aRes.count(); got != 0 {
		t.Fatalf("alpha executor calls while slot-refused = %d, want 0", got)
	}
	if got := fx.bRes.count(); got != 0 {
		t.Fatalf("beta executor calls while runtime-refused = %d, want 0", got)
	}
	for invocation, prog := range map[string]*fakeInvocationState{
		"alpha/index.run": fx.progA2,
		"beta/index.run":  fx.progB,
	} {
		if got := invocationAttempts(prog, invocation); got != 0 {
			t.Fatalf("%s claimed attempts while refused = %d, want 0", invocation, got)
		}
		assertNoRetryTelemetry(t, prog)
	}
	// Exactly the held invocation's occupancy remains: inFlight 1, alpha's
	// app semaphore 1, global 1, beta's semaphore empty (fully rolled back).
	assertMixedRefusalOccupancy(t, fx.r, 1, 1, 1, 0)

	// Genuine release of alpha's capacity: A2 resumes through its real
	// SlotWakeToken and admits without any scheduler seam.
	fx.held.Release()
	if err := awaitHandle(t, fx.errA2); err != nil {
		t.Fatalf("A2 Handle after alpha capacity release = %v, want nil", err)
	}
	if got := fx.aRes.count(); got != 1 {
		t.Fatalf("alpha executor calls = %d, want exactly 1", got)
	}
	if !fx.progA2.IsComplete("alpha/index.run") {
		t.Fatal("alpha/index.run not marked complete")
	}
	if got := invocationAttempts(fx.progA2, "alpha/index.run"); got != 1 {
		t.Fatalf("alpha attempts = %d, want exactly 1", got)
	}
	assertNoRetryTelemetry(t, fx.progA2)
	assertHandlePending(t, fx.errB)
	if got := fx.bRes.count(); got != 0 {
		t.Fatalf("beta executor calls before its capacity = %d, want 0", got)
	}

	// Runtime capacity flip plus the composed wake resumes B.
	fx.flip.Store(true)
	wakeScheduler(fx.r)
	if err := awaitHandle(t, fx.errB); err != nil {
		t.Fatalf("B Handle after runtime capacity = %v, want nil", err)
	}
	if got := fx.bRes.count(); got != 1 {
		t.Fatalf("beta executor calls = %d, want exactly 1", got)
	}
	if !fx.progB.IsComplete("beta/index.run") {
		t.Fatal("beta/index.run not marked complete")
	}
	if got := invocationAttempts(fx.progB, "beta/index.run"); got != 1 {
		t.Fatalf("beta attempts = %d, want exactly 1", got)
	}
	assertNoRetryTelemetry(t, fx.progB)
	if got := schedTaskCount(fx.r); got != 0 {
		t.Fatalf("registered tasks after join = %d, want 0", got)
	}
	// After both invocations completed and the held reservation was released,
	// every slot must be free — the 1/1/1/0 mid-test state is over.
	assertMixedRefusalOccupancy(t, fx.r, 0, 0, 0, 0)
	assertNoRunnerLeak(t, fx.r)
}

// assertMixedRefusalOccupancy asserts the exact expected slot occupancy of
// the fixture's states: the held invocation's reservation (inFlight 1, alpha
// app 1, global 1) while beta is fully rolled back — or, after both
// invocations completed and the held reservation was released, every slot
// free (0/0/0/0).
func assertMixedRefusalOccupancy(
	t *testing.T, r *Runner,
	wantInFlight, wantGlobal, wantAlpha, wantBeta int,
) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		inFlight := r.inFlight.Load()
		globalHeld := 0
		if g := r.globalSem.Load(); g != nil {
			globalHeld = len(g.slots)
		}
		r.fnSemsMu.Lock()
		alphaHeld, betaHeld := -1, -1
		if s, ok := r.fnSems["alpha"]; ok {
			alphaHeld = len(s.slots)
		}
		if s, ok := r.fnSems["beta"]; ok {
			betaHeld = len(s.slots)
		}
		r.fnSemsMu.Unlock()
		if int(inFlight) == wantInFlight && globalHeld == wantGlobal &&
			alphaHeld == wantAlpha && betaHeld == wantBeta {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("mixed refusal occupancy never settled: in_flight=%d "+
				"global=%d alpha=%d beta=%d, want %d/%d/%d/%d (refusals must "+
				"roll back completely and completion must free every slot)",
				inFlight, globalHeld, alphaHeld, betaHeld,
				wantInFlight, wantGlobal, wantAlpha, wantBeta)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// Given the same two-task mixed refusal state (arrived at with or without
// coordinator churn), when the shared delivery context is canceled with no
// capacity event at all, then BOTH tasks finalize promptly — slot-waiting A2
// and runtime-refused B — with no executor call, no claimed attempt, no
// retry telemetry, and no leaked slot beyond the held invocation.
func TestSchedulerMixedRefusalsRespondPromptlyToCancellation(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	fx := settleTwoTaskMixedRefusals(t, base)

	cancel()
	for name, errCh := range map[string]chan error{
		"A2": fx.errA2, "B": fx.errB,
	} {
		if err := awaitHandle(t, errCh); !errors.Is(
			err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("%s Handle after cancellation = %v, want "+
				"ErrInvocationNotEligible", name, err)
		}
	}
	if got := fx.aRes.count() + fx.bRes.count(); got != 0 {
		t.Fatalf("executor calls after cancellation = %d, want 0", got)
	}
	for invocation, prog := range map[string]*fakeInvocationState{
		"alpha/index.run": fx.progA2,
		"beta/index.run":  fx.progB,
	} {
		if got := invocationAttempts(prog, invocation); got != 0 {
			t.Fatalf("%s claimed attempts after cancellation = %d, want 0",
				invocation, got)
		}
		assertNoRetryTelemetry(t, prog)
	}
	if got := schedPending(fx.r); got != 0 {
		t.Fatalf("pending tasks after cancellation = %d, want 0", got)
	}
	fx.held.Release()
	assertNoRunnerLeak(t, fx.r)
}

// Given the same two-task mixed refusal state, when the Runner is closed with
// no capacity event at all, then BOTH tasks finalize promptly, nothing
// executes or claims, the coordinator joins, and releasing the held
// reservation leaves every slot free.
func TestSchedulerMixedRefusalsRespondPromptlyToShutdown(t *testing.T) {
	fx := settleTwoTaskMixedRefusals(t, context.Background())

	fx.r.Close()
	for name, errCh := range map[string]chan error{
		"A2": fx.errA2, "B": fx.errB,
	} {
		if err := awaitHandle(t, errCh); !errors.Is(
			err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("%s Handle after Close = %v, want ErrInvocationNotEligible",
				name, err)
		}
	}
	if got := fx.aRes.count() + fx.bRes.count(); got != 0 {
		t.Fatalf("executor calls before close = %d, want 0", got)
	}
	for invocation, prog := range map[string]*fakeInvocationState{
		"alpha/index.run": fx.progA2,
		"beta/index.run":  fx.progB,
	} {
		if got := invocationAttempts(prog, invocation); got != 0 {
			t.Fatalf("%s claimed attempts before close = %d, want 0",
				invocation, got)
		}
		assertNoRetryTelemetry(t, prog)
	}
	if !fx.r.isClosed() {
		t.Fatal("Runner not marked closed after Close returned")
	}
	select {
	case <-fx.r.sched.closed:
	default:
		t.Fatal("Close returned before the scheduler coordinator was joined")
	}
	if got := schedPending(fx.r); got != 0 {
		t.Fatalf("pending tasks after close = %d, want 0", got)
	}
	fx.held.Release()
	assertNoRunnerLeak(t, fx.r)
}

// Given A2 slot-waiting with a wake token captured before beta's admission
// transiently holds and rolls back the remaining global slot, when that
// transient hold completes, then the settled coordinator leaves A2 with an
// OPEN stored wake token — never permanently closed by the rollback — and the
// genuine alpha capacity release delivered through that exact token admits A2
// while beta stays resident and unclaimed: a concurrent capture during a
// transient hold can neither lose the eventual wake nor spin the coordinator.
func TestSchedulerRollbackKeepsConcurrentObserverWakeLive(t *testing.T) {
	fx := settleTwoTaskMixedRefusals(t, context.Background())

	// Settled: beta's transient hold has rolled back every round without
	// churn, and A2's stored token — captured across those holds — is open.
	assertMixedRefusalSettled(t, fx.r, fx.bRes)
	closed, waiting := alphaSlotWakeClosed(fx.r)
	if !waiting {
		t.Fatalf("alpha task is no longer slot-waiting (%s)",
			schedulerStateString(fx.r))
	}
	if closed {
		t.Fatalf("alpha's stored wake token was closed by a transient hold "+
			"rollback and not refreshed (%s)", schedulerStateString(fx.r))
	}

	// The genuine release reaches A2 through that stored token.
	fx.held.Release()
	if err := awaitHandle(t, fx.errA2); err != nil {
		t.Fatalf("A2 Handle after genuine release = %v, want nil", err)
	}
	if got := fx.aRes.count(); got != 1 {
		t.Fatalf("alpha executor calls = %d, want exactly 1", got)
	}
	if got := invocationAttempts(fx.progA2, "alpha/index.run"); got != 1 {
		t.Fatalf("alpha attempts = %d, want exactly 1", got)
	}

	// beta stayed resident and unadmitted throughout: no execution, no claim.
	assertHandlePending(t, fx.errB)
	if got := fx.bRes.count(); got != 0 {
		t.Fatalf("beta executor calls = %d, want 0 (still resident-unadmitted)", got)
	}
	if got := invocationAttempts(fx.progB, "beta/index.run"); got != 0 {
		t.Fatalf("beta attempts = %d, want 0", got)
	}
	assertNoRetryTelemetry(t, fx.progB)
}
