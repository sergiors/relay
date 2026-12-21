//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/observability/metrics"
	"relay/internal/retry"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// supersedingExecutor models a competing replica reclaiming the invocation
// while this attempt is still executing: during Execute it advances the fake
// store's clock past the claimed running deadline and claims the invocation
// again, so the in-flight claim's token no longer owns the active marker.
// Every settlement transition of the stale claim (MarkComplete, RecordFailure,
// MarkExhausted) must then be refused by the claim's token CAS, exactly like
// the real store refuses a stale owner — the superseding claim's outcome must
// decide the invocation, never the abandoned delivery's.
type supersedingExecutor struct {
	prog       *fakeInvocationState
	invocation string
	execErr    error

	calls          int
	reclaimStarted bool
	reclaimErr     error
}

func (e *supersedingExecutor) Execute(
	_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string,
	_ bool) (runtime.ExecutionResult, error) {
	e.calls++
	e.prog.advance(2 * time.Hour)
	started, _, _, err := e.prog.TryStart(e.invocation, time.Hour)
	e.reclaimStarted = started
	e.reclaimErr = err
	return runtime.ExecutionResult{}, e.execErr
}

// assertSupersedingClaim pins the test's own precondition: the mid-execution
// reclaim won a fresh claim, which is what makes the settling delivery stale.
func assertSupersedingClaim(t *testing.T, exec *supersedingExecutor) {
	t.Helper()
	if !exec.reclaimStarted || exec.reclaimErr != nil {
		t.Fatalf("superseding claim: started=%v err=%v, want a confirmed reclaim",
			exec.reclaimStarted, exec.reclaimErr)
	}
}

// TestHandleStaleClaimCompletionSupersededLeavesPending pins the event path's
// completion CAS: when the claim's token no longer owns the active marker at
// MarkComplete, the delivery does not own the invocation's resolution — the
// handler ran but the message must stay pending (never ACKed), the invocation
// must not be marked complete, and neither success nor failure/retry/DLQ
// telemetry may move. The superseding claim is persisted as attempt 2.
func TestHandleStaleClaimCompletionSupersededLeavesPending(t *testing.T) {
	// given a delivery whose claim is superseded mid-execution
	m := metrics.New()
	prog := newFakeInvocationState()
	exec := &supersedingExecutor{prog: prog, invocation: "fn/index.run"}
	r := NewWithMetrics([]*PreparedApp{alwaysMatchFn(t, "fn", exec)}, testutil.DiscardLogger(), m)
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// when the handler succeeds after the supersession
	err := r.Handle(ctx, "1-0", map[string]any{"status": "ok"})

	// then the stale completion is refused: the message stays pending
	assertSupersedingClaim(t, exec)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle = %v, want ErrInvocationNotEligible (never ACK a superseded claim)", err)
	}
	if exec.calls != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.calls)
	}
	if prog.IsComplete("fn/index.run") || prog.IsTerminal("fn/index.run") {
		t.Fatalf("a refused completion must not mark the invocation complete")
	}
	if got := prog.attempts["fn/index.run"]; got != 2 {
		t.Fatalf("persisted attempt = %d, want 2 (the superseding claim)", got)
	}
	// ...and charges nothing: no success attribution, no failure telemetry,
	// no retry or DLQ entry.
	appLabel := []metrics.Label{{Name: "app", Value: "fn"}}
	if got := m.Counter(metrics.MetricHandlerSuccess); got != 0 {
		t.Fatalf("handler_success_total = %d, want 0 (superseded outcome not recorded)", got)
	}
	assertNoHandlerFailureTelemetry(t, m, "fn", "index.run")
	if got := m.CounterLabels(metrics.MetricFunctionRetries, appLabel); got != 0 {
		t.Fatalf("retries_total = %d, want 0", got)
	}
	if got := m.CounterLabels(metrics.MetricFunctionDLQ, appLabel); got != 0 {
		t.Fatalf("dlq_total = %d, want 0", got)
	}
}

// TestHandleStaleClaimRetryTransitionSupersededChargesNoRetry pins the retry
// transition CAS: a failed attempt whose claim was superseded must not schedule
// a retry backoff on the stale claim's behalf. The message stays pending (the
// aggregate reports the pending skip, not a retryable failure), no backoff is
// persisted, and function_retries_total stays untouched — while the dispatch
// failure telemetry, charged before the settlement gate, still counts once.
func TestHandleStaleClaimRetryTransitionSupersededChargesNoRetry(t *testing.T) {
	// given a failing delivery whose claim is superseded mid-execution
	m := metrics.New()
	prog := newFakeInvocationState()
	exec := &supersedingExecutor{
		prog: prog, invocation: "fn/index.run", execErr: errors.New("handler failed"),
	}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "fn", retry.DefaultRetries, exec),
	}, testutil.DiscardLogger(), m)
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// when the attempt fails after the supersession
	err := r.Handle(ctx, "1-0", map[string]any{"status": "ok"})

	// then no retry transition is issued and the message stays pending
	assertSupersedingClaim(t, exec)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle = %v, want ErrInvocationNotEligible (retry refused for a stale claim)", err)
	}
	var exhausted *brokerredis.HandlerExhaustedError
	if errors.As(err, &exhausted) {
		t.Fatalf("Handle = %+v, want no exhaustion from a refused retry", err)
	}
	if len(prog.failures) != 0 {
		t.Fatalf("recorded backoffs = %v, want none (stale RecordFailure refused)", prog.failures)
	}
	if len(prog.nextAt) != 0 {
		t.Fatalf("scheduled retries = %v, want none", prog.nextAt)
	}
	appLabel := []metrics.Label{{Name: "app", Value: "fn"}}
	if got := m.CounterLabels(metrics.MetricFunctionRetries, appLabel); got != 0 {
		t.Fatalf("retries_total = %d, want 0 (stale retry transition refused)", got)
	}
	if got := m.CounterLabels(metrics.MetricFunctionDLQ, appLabel); got != 0 {
		t.Fatalf("dlq_total = %d, want 0", got)
	}
	// The failed dispatch itself is still visible in failure telemetry: only
	// the persisted transition is suppressed by the stale claim.
	outcomeLabels := []metrics.Label{
		{Name: "outcome", Value: "failure"},
		{Name: "app", Value: "fn"},
		{Name: "handler", Value: "index.run"},
	}
	if got := m.CounterLabels(metrics.MetricHandlerInvocations, outcomeLabels); got != 1 {
		t.Fatalf("handler_invocations{outcome=failure} = %d, want 1 (telemetry precedes the gate)", got)
	}
	if got := prog.attempts["fn/index.run"]; got != 2 {
		t.Fatalf("persisted attempt = %d, want 2 (the superseding claim)", got)
	}
}

// TestHandleStaleClaimExhaustionSupersededNeverDeadLetters pins the exhaustion
// CAS: when the terminal marker write is refused for a stale claim, the
// delivery must NOT report exhaustion (which would DLQ a message whose
// superseding claim may still resolve it). The invocation stays non-terminal
// with no exhausted marker, function_dlq_total and last_dlq_at stay untouched,
// and the aggregate leaves the message pending instead of DLQ-routing it.
func TestHandleStaleClaimExhaustionSupersededNeverDeadLetters(t *testing.T) {
	// given a final-attempt failure (retries:0) whose claim is superseded
	m := metrics.New()
	prog := newFakeInvocationState()
	exec := &supersedingExecutor{
		prog: prog, invocation: "fn/index.run", execErr: errors.New("handler failed"),
	}
	r := NewWithMetrics([]*PreparedApp{fnWithRetries(t, "fn", 0, exec)}, testutil.DiscardLogger(), m)
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// when the attempt fails after the supersession
	err := r.Handle(ctx, "1-0", map[string]any{"status": "ok"})

	// then the terminal marker is refused: pending, never dead-lettered
	assertSupersedingClaim(t, exec)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle = %v, want ErrInvocationNotEligible (exhaustion refused)", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle = %v, a stale claim must never DLQ-route the message", err)
	}
	if len(prog.exhausted) != 0 || prog.IsTerminal("fn/index.run") {
		t.Fatalf("exhausted=%v, want no terminal marker from a stale claim", prog.exhausted)
	}
	appLabel := []metrics.Label{{Name: "app", Value: "fn"}}
	if got := m.CounterLabels(metrics.MetricFunctionDLQ, appLabel); got != 0 {
		t.Fatalf("dlq_total = %d, want 0 (stale exhaustion refused before the DLQ charge)", got)
	}
	for _, s := range m.AppStatsSnapshot() {
		if s.App == "fn" && (s.DLQTotal != 0 || s.LastDLQ != 0) {
			t.Fatalf("app stats = %+v, want zero DLQ attribution", s)
		}
	}
	if got := m.CounterLabels(metrics.MetricFunctionRetries, appLabel); got != 0 {
		t.Fatalf("retries_total = %d, want 0", got)
	}
	// Failure telemetry still records the dispatch that happened.
	outcomeLabels := []metrics.Label{
		{Name: "outcome", Value: "failure"},
		{Name: "app", Value: "fn"},
		{Name: "handler", Value: "index.run"},
	}
	if got := m.CounterLabels(metrics.MetricHandlerInvocations, outcomeLabels); got != 1 {
		t.Fatalf("handler_invocations{outcome=failure} = %d, want 1 (telemetry precedes the gate)", got)
	}
	if got := prog.attempts["fn/index.run"]; got != 2 {
		t.Fatalf("persisted attempt = %d, want 2 (the superseding claim)", got)
	}
}

// TestInvokeHandlerStaleClaimCompletionSupersededLeavesPending pins the same
// completion CAS on the schedule path: a successful execution whose claim was
// superseded mid-attempt is reported as a not-eligible pending error carrying
// the "completion superseded" cause — never an ACK, never a completion marker,
// and with no execution telemetry moved.
func TestInvokeHandlerStaleClaimCompletionSupersededLeavesPending(t *testing.T) {
	// given a schedule admission whose claim is superseded mid-execution
	m := metrics.New()
	prog := newFakeInvocationState()
	exec := &supersedingExecutor{prog: prog, invocation: "fn/index.run"}
	r := NewWithMetrics([]*PreparedApp{schedFn(t, "fn", exec, time.Second)}, testutil.DiscardLogger(), m)
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// when the handler succeeds after the supersession
	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))

	// then the stale completion is refused and the occurrence stays pending
	assertSupersedingClaim(t, exec)
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("InvokeHandler = %v, want ErrInvocationNotEligible (superseded claim)", err)
	}
	if !strings.Contains(err.Error(), "completion superseded") {
		t.Fatalf("error = %v, want the completion-superseded cause", err)
	}
	if exec.calls != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.calls)
	}
	if prog.IsComplete("fn/index.run") || prog.IsTerminal("fn/index.run") {
		t.Fatalf("a refused completion must not mark the invocation complete")
	}
	if got := prog.attempts["fn/index.run"]; got != 2 {
		t.Fatalf("persisted attempt = %d, want 2 (the superseding claim)", got)
	}
	appLabel := []metrics.Label{{Name: "app", Value: "fn"}}
	if got := m.Counter(metrics.MetricHandlerSuccess); got != 0 {
		t.Fatalf("handler_success_total = %d, want 0 (superseded outcome not recorded)", got)
	}
	assertNoHandlerFailureTelemetry(t, m, "fn", "index.run")
	if got := m.CounterLabels(metrics.MetricFunctionRetries, appLabel); got != 0 {
		t.Fatalf("retries_total = %d, want 0", got)
	}
	if got := m.CounterLabels(metrics.MetricFunctionDLQ, appLabel); got != 0 {
		t.Fatalf("dlq_total = %d, want 0", got)
	}
}
