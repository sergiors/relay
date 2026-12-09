//go:build integration

// The claim-protection horizon end to end through the REAL stream store: the
// runner hands TryStart a horizon (handler timeout plus Relay's bounded
// preparation/teardown), the real Redis script persists it, and the value must
// be observed on the wire as running:<ms>. Existing sibling cases seed or
// assert the marker grammar; this one pins the HORIZON VALUE the runner and the
// real store agree on, so a regression to the plain handler timeout (which
// would let a reclaim duplicate an invocation whose container is still being
// prepared) fails here. Drives exported API only: InvocationWallTimeout is the
// documented horizon the runner persists.
package runner_test

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// fnWithHandlerTimeout builds a prepared app whose single rule matches any
// event and carries the given handler timeout (the shared builders only offer
// fixed timeouts).
func fnWithHandlerTimeout(t *testing.T, name string, timeout time.Duration, exec runner.Executor) *runner.PreparedApp {
	t.Helper()
	return buildFn(fnSpec{name: name, rules: []app.EventRule{alwaysMatchRule(timeout)}}, exec)
}

// runningMarkerDeadlineMs parses the absolute deadline out of a persisted
// running:<deadline_ms>:<attempt>:<token> marker, returning 0 for any other
// shape.
func runningMarkerDeadlineMs(v string) int64 {
	rest, ok := strings.CutPrefix(v, "running:")
	if !ok {
		return 0
	}
	msStr, _, _ := strings.Cut(rest, ":")
	ms, err := strconv.ParseInt(msStr, 10, 64)
	if err != nil {
		return 0
	}
	return ms
}

// TestIntegrationEventClaimHorizonOutlivesHandlerTimeout drives the event path
// against real Redis and asserts the persisted running marker's deadline is the
// claim-protection horizon — the handler timeout PLUS Relay's bounded
// preparation/teardown windows — anchored between this delivery's start and the
// moment the marker was observed. While that horizon holds, redeliveries leave
// the message pending without a duplicate execution; the handler then completes
// exactly once and the message is ACKed.
func TestIntegrationEventClaimHorizonOutlivesHandlerTimeout(t *testing.T) {
	const handlerTimeout = 100 * time.Millisecond
	horizon := runtime.InvocationWallTimeout(handlerTimeout)

	release := make(chan struct{})
	exec := newBlockingExecutor(release)
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		fnWithHandlerTimeout(t, "horizon-app", handlerTimeout, exec),
	}, testutil.DiscardLogger(), nil)
	e := newEventEnv(t)

	t0 := time.Now()
	id := e.xadd(`{"a":1}`)
	e.start(r.Handle)

	var deadlineMs int64
	e.eventually("running marker persisted with the claim protection horizon", func() bool {
		v, err := e.stateField(id, "horizon-app/index.run")
		if err != nil {
			return false
		}
		deadlineMs = runningMarkerDeadlineMs(v)
		return deadlineMs != 0
	})
	t1 := time.Now()

	// The claim happened somewhere in [t0, marker observed], and the persisted
	// deadline is claim time + horizon on the same clock.
	// 1ms of slack absorbs UnixMilli truncation of the stored value.
	if lower := t0.Add(horizon).UnixMilli() - 1; deadlineMs < lower {
		t.Fatalf("persisted deadline %d is below %d: the claim horizon is shorter than handler timeout %s plus the preparation/teardown margin",
			deadlineMs, lower, handlerTimeout)
	}
	if upper := t1.Add(horizon).UnixMilli(); deadlineMs > upper {
		t.Fatalf("persisted deadline %d exceeds %d: the claim horizon must be exactly the bounded invocation wall horizon",
			deadlineMs, upper)
	}

	// The claim is confirmed and the handler is executing; redeliveries inside
	// the horizon must not run a duplicate (the reclaim gate reads this very
	// marker). Release only after the handler was observed running.
	exec.waitEntered()

	close(release)
	e.eventually("message acked after the single execution", func() bool {
		_, ok := e.pending(id)
		return !ok
	})
	if got := exec.callCount(); got != 1 {
		t.Fatalf("handler executions = %d, want 1 (the horizon must fence every in-flight redelivery)", got)
	}
}
