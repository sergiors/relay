//go:build !integration && !e2e

package runner

import (
	"context"
	"testing"
	"time"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/testutil"
)

// Given a legacy (non-reservation) executor driven through the admission
// SCHEDULER with invocation state — the path executeEventTasks guards with
// "legacy/fake executors receive the original blocking warm-budget admission
// bounded by the task's real admission deadline" — when warm admission is
// given a short budget (warmWait) while the rule's handler timeout is long,
// then the pre-claim admission deadline bounds warm admission ONLY: the
// post-claim invocation context the executor observes derives its wall horizon
// from the delivery (dispatch) parent plus the handler timeout, so the wall
// deadline strictly exceeds the handler timeout and the handler timeout
// itself arrives intact for dispatch-time derivation.
//
// This is the scheduler-path counterpart of
// TestExecutorContextCarriesWallHorizonAndHandlerTimeoutOnEveryPath, whose
// "event" case runs the NO-STATE sequential path. Passing the warm-admission
// deadline context as the post-claim invokeParent would truncate the executor
// wall horizon to warmWait (here 3s) even though the handler timeout is 30s.
func TestSchedulerLegacyWarmAdmissionDoesNotTruncateHandlerWall(t *testing.T) {
	const handlerTimeout = 30 * time.Second

	exec := &horizonCaptureExecutor{}
	r := NewWithMetrics([]*PreparedApp{fnWithTimeout(t, "fn", handlerTimeout, exec)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(1)
	// Short warm-admission budget: if the admission deadline leaked into the
	// post-claim context, the executor would observe ~3s of wall instead of
	// the ~handlerTimeout+allowance horizon derived from the dispatch parent.
	r.warmWait = 3 * time.Second

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	if err := r.Handle(ctx, "m-legacy-wall", map[string]any{"status": "ok"}); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}

	assertHorizonContext(t, exec, handlerTimeout)
	if !prog.IsComplete("fn/index.run") {
		t.Fatal("fn/index.run not marked complete")
	}
	if got := invocationAttempts(prog, "fn/index.run"); got != 1 {
		t.Fatalf("claimed attempts = %d, want exactly 1", got)
	}
	assertNoRetryTelemetry(t, prog)
	assertNoRunnerLeak(t, r)
}
