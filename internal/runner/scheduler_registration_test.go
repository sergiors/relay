//go:build !integration && !e2e

package runner

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// waitForSchedulerQuiescence waits until the coordinator has drained every
// pending wake (pumpAgain false) and pumpCount stays unchanged for stable, so
// a scenario that must observe a PARKED coordinator is not racing a leftover
// worker/preparation startup event. It is a stability observation of an idle
// system, never a sequencing wait for progress: it fails rather than hangs.
func waitForSchedulerQuiescence(t *testing.T, r *Runner, stable time.Duration) {
	t.Helper()
	limit := time.Now().Add(5 * time.Second)
	lastPump := uint64(0)
	lastChange := time.Now()
	for time.Now().Before(limit) {
		r.sched.mu.Lock()
		pump := r.sched.pumpCount
		again := r.sched.pumpAgain
		r.sched.mu.Unlock()
		if again || pump != lastPump {
			lastPump = pump
			lastChange = time.Now()
		} else if time.Since(lastChange) >= stable {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("scheduler never quiesced: %s", schedulerStateString(r))
}

// schedulerStateString renders the coordinator's observable state for failure
// diagnostics.
func schedulerStateString(r *Runner) string {
	r.sched.mu.Lock()
	defer r.sched.mu.Unlock()
	var b strings.Builder
	fmt.Fprintf(&b, "pumpCount=%d pumpAgain=%v pending=%d batches=%d",
		r.sched.pumpCount, r.sched.pumpAgain,
		len(r.sched.pending), len(r.sched.batches))
	if run := r.sched.run; run != nil {
		fmt.Fprintf(&b, " workers=%d idle=%d", run.workers, len(run.idle))
	}
	for task := range r.sched.pending {
		fmt.Fprintf(&b, " task=%s phase=%d slotWaiting=%v runtimeWaiting=%v deadlineIn=%s",
			task.invocation, task.phase, task.slotWaiting, task.runtimeWaiting,
			time.Until(task.currentDeadline()).Round(time.Millisecond))
	}
	return b.String()
}

// Given a one-worker runner whose established worker is idle and whose
// coordinator is parked, with a reservation-capable delivery currently blocked
// INSIDE an external runtime admission attempt (the fake's
// TryReserveExecution does not return until the test releases it), when a
// second delivery registers while that external admission is still in
// progress, then the registration yields processing once the admission
// returns — without any unrelated wake (no worker completion, no capacity
// flip, no extra signal) and without waiting for either task's admission
// deadline (both are 30s+ away while the observation window is 2s).
func TestSchedulerRegistrationDuringExternalAdmissionYieldsProcessing(t *testing.T) {
	// The deterministic blocking reservation fake: every
	// TryReserveExecution call blocks until the test releases it, so the
	// coordinator provably sits in performAdmission (external work, outside
	// s.mu) for the whole registration window.
	fakeRelease := make(chan struct{})
	var releaseFakeOnce sync.Once
	releaseFake := func() { releaseFakeOnce.Do(func() { close(fakeRelease) }) }
	t.Cleanup(releaseFake)
	entered := make(chan struct{})
	var enteredOnce sync.Once
	res := &scriptedReserver{
		decide: func(bool, int) runtime.ExecutionTryResult {
			enteredOnce.Do(func() { close(entered) })
			<-fakeRelease
			return execUnavailable()
		},
	}
	// beta is a plain legacy executor (no reservation capability) so once it
	// is admitted it executes and joins without further capacity waits.
	betaExec := &countingExecutor{}

	kindRule := func(handler, kind string) app.EventRule {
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
			rules: []app.EventRule{kindRule("a1.run", "A")},
		}, res),
		buildFn(fnSpec{
			name: "beta", image: "img-beta", concurrency: 1,
			rules: []app.EventRule{kindRule("index.run", "B")},
		}, betaExec),
	}, testutil.DiscardLogger(), nil)
	// One established worker: the global cap forbids the coordinator from
	// spawning a second worker whose startup event would re-pump as an
	// unrelated wake.
	r.SetMaxConcurrentInvocations(1)
	// Both admission deadlines stay far outside the observation window, so a
	// successful registration can never be explained by a deadline firing.
	r.slotWait = 30 * time.Second
	r.warmWait = 30 * time.Second

	// Hold alpha's slot pair so the first attempt stops at the real slot
	// check (the runtime fake is never consulted) and the coordinator parks
	// on the genuine SlotWakeToken with the worker idle.
	held := r.TryReserveSlots("alpha", 1)
	if held.Outcome != SlotAcquired || held.Reservation == nil {
		t.Fatalf("external slot reservation outcome = %v, want SlotAcquired", held.Outcome)
	}
	heldSlot := held.Reservation

	ctxA, cancelA := context.WithCancel(context.Background())
	ctxA = brokerredis.WithInvocationState(ctxA, newFakeInvocationState())
	ctxB, cancelB := context.WithCancel(context.Background())
	progB := newFakeInvocationState()
	ctxB = brokerredis.WithInvocationState(ctxB, progB)
	t.Cleanup(func() {
		cancelA()
		cancelB()
		releaseFake()
		_ = r.CloseContext(context.Background())
	})

	errA := handleEventAsync(r, ctxA, "m-a", map[string]any{"kind": "A"})

	// alpha prepares, then waits on the held slot; the runtime fake is never
	// consulted while the slot is unavailable.
	waitFor(t, func() bool {
		if res.resolveCount() < 1 || schedPending(r) != 1 {
			return false
		}
		r.sched.mu.Lock()
		defer r.sched.mu.Unlock()
		for task := range r.sched.pending {
			if task.phase == taskPending && task.slotWaiting {
				return true
			}
		}
		return false
	})
	if got := res.tryCount(); got != 0 {
		t.Fatalf("runtime reservation attempts while the app slot is held = %d, want 0", got)
	}
	// Exactly one established worker, parked idle in its loop.
	r.sched.mu.Lock()
	run := r.sched.run
	workers, idle := 0, -1
	if run != nil {
		workers, idle = run.workers, len(run.idle)
	}
	r.sched.mu.Unlock()
	if workers != 1 || idle != 1 {
		t.Fatalf("scheduler workers=%d idle=%d, want one established idle worker (%s)",
			workers, idle, schedulerStateString(r))
	}
	waitForSchedulerQuiescence(t, r, 200*time.Millisecond)

	// Genuine slot release resumes alpha through its SlotWakeToken: the
	// coordinator enters the EXTERNAL runtime admission and blocks inside the
	// fake — outside s.mu, with no other pump in flight.
	heldSlot.Release()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("coordinator never entered the external admission: %s",
			schedulerStateString(r))
	}
	r.sched.mu.Lock()
	workers, idle = run.workers, len(run.idle)
	r.sched.mu.Unlock()
	if workers != 1 || idle != 0 {
		t.Fatalf("during external admission: workers=%d idle=%d, want the single "+
			"worker reserved by the admitting task (%s)",
			workers, idle, schedulerStateString(r))
	}

	// Registration DURINg the external admission: beta's complete batch must
	// appear while the fake is still blocked.
	errB := handleEventAsync(r, ctxB, "m-b", map[string]any{"kind": "B"})
	waitFor(t, func() bool { return schedTaskCount(r) == 2 })
	assertHandlePending(t, errB)
	assertHandlePending(t, errA)

	// The admission now returns (a refusal). Afterwards no unrelated wake
	// exists: no worker completes work, no capacity flips, no further signal
	// fires, and both admission deadlines are 30s away.
	releaseFake()

	select {
	case err := <-errB:
		if err != nil {
			t.Fatalf("registered delivery Handle = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("delivery registered during an external admission was never "+
			"processed without an unrelated wake or deadline: beta never "+
			"executed within 2s while both deadlines are >= 30s away (%s)",
			schedulerStateString(r))
	}

	// The registration was processed: beta executed exactly once and joined;
	// alpha is still a refused waiter (proving no unrelated wake carried the
	// registration), and nothing leaked.
	if got := betaExec.count(); got != 1 {
		t.Fatalf("beta executor calls = %d, want exactly 1", got)
	}
	if !progB.IsComplete("beta/index.run") {
		t.Fatal("beta/index.run not marked complete")
	}
	if got := invocationAttempts(progB, "beta/index.run"); got != 1 {
		t.Fatalf("beta attempts = %d, want exactly 1", got)
	}
	assertNoRetryTelemetry(t, progB)
	assertHandlePending(t, errA)
	if got := res.count(); got != 0 {
		t.Fatalf("alpha executor calls = %d, want 0 (alpha stays a refused waiter)", got)
	}
	assertAdmissionNoLeak(t, r)
}
