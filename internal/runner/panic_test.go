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

// panicExecutor panics inside Execute to exercise the release-on-panic and
// panic-boundary paths.
type panicExecutor struct{}

func (panicExecutor) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	panic("executor boom")
}

// TestHandleExecutorPanicTreatedAsFailedAttempt verifies that an executor panic
// is converted into a normal failed attempt: with retries:0 the invocation is
// exhausted after the single panicking attempt (IsTerminal), the failure metrics
// are counted, and Handle returns an error wrapping the panic instead of letting
// it escape. This mirrors TestHandleRetriesZeroExhaustsAfterOneAttempt but with
// a panicking executor.
func TestHandleExecutorPanicTreatedAsFailedAttempt(t *testing.T) {
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{fnWithRetries(t, "user-events", 0, panicExecutor{})}, testutil.DiscardLogger(), m)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("handle error = %v, want ErrInvocationExhausted", err)
	}
	if !strings.Contains(err.Error(), "executor panic") {
		t.Fatalf("error = %v, want it to mention the executor panic", err)
	}
	if !prog.IsTerminal("user-events/index.run") {
		t.Fatalf("invocation should be terminal (exhausted) after a panicking attempt")
	}
	if len(prog.failures) != 0 {
		t.Fatalf("failures = %v, want none (exhausted, not retried)", prog.failures)
	}
	// The panic must be counted as a failed invocation, not a success.
	got := m.Snapshot()
	if !strings.Contains(got, "handler_invocations_total{app=user-events,handler=index.run,outcome=failure} count=1") {
		t.Errorf("expected one failure invocation; got:\n%s", got)
	}
	if strings.Contains(got, "outcome=success") {
		t.Errorf("unexpected success metric; got:\n%s", got)
	}
}

// TestHandleExecutorPanicSchedulesRetry verifies that a panicking execution is
// retryable: with the default retry count, the first panic records a retry
// backoff (RecordFailure with retry.Backoff(1)=1m) and Handle returns a plain
// (non-exhausted) error; after advancing the clock, a second panicking attempt
// records the 2m backoff. This proves a panic flows through the same
// retry/exhaustion machinery as any other failure.
func TestHandleExecutorPanicSchedulesRetry(t *testing.T) {
	r := NewWithMetrics([]*PreparedApp{fnWithRetries(t, "user-events", retry.DefaultRetries, panicExecutor{})}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// Attempt 1: panics → retryable, records a 1m backoff.
	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})
	if err == nil || errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("attempt 1 error = %v, want a plain (retryable) error", err)
	}
	if len(prog.failures) != 1 || prog.failures[0] != time.Minute {
		t.Fatalf("failures after attempt 1 = %v, want [1m]", prog.failures)
	}
	if prog.IsTerminal("user-events/index.run") {
		t.Fatalf("invocation should NOT be terminal after a retryable panic")
	}

	// Advance past the 1m backoff; attempt 2 panics → 2m backoff.
	prog.advance(retry.Backoff(1))
	err = r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})
	if err == nil || errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("attempt 2 error = %v, want a plain (retryable) error", err)
	}
	if len(prog.failures) != 2 || prog.failures[1] != 2*time.Minute {
		t.Fatalf("failures after attempt 2 = %v, want [1m 2m]", prog.failures)
	}
}

// TestHandlePanicLogsStack verifies that a panicking execution emits a dedicated
// panic log line containing the panic value and a stack frame marker, so the
// bug is visible and attributable.
func TestHandlePanicLogsStack(t *testing.T) {
	logger, buf := bufferLogger()
	r := NewWithMetrics([]*PreparedApp{fnWithRetries(t, "user-events", 0, panicExecutor{})}, logger, nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	if err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"}); err == nil {
		t.Fatal("expected Handle to return an error for the panicking execution")
	}
	out := buf.String()
	if !strings.Contains(out, "PANICKED") {
		t.Fatalf("log does not contain the PANICKED marker:\n%s", out)
	}
	if !strings.Contains(out, "executor boom") {
		t.Fatalf("log does not contain the panic value:\n%s", out)
	}
	// The stack must be present (a goroutine/panic frame marker).
	if !strings.Contains(out, "goroutine") && !strings.Contains(out, "runtime/panic") {
		t.Fatalf("log does not contain a stack frame marker:\n%s", out)
	}
}

// TestInvokeHandlerExecutorPanicIsFailedAttempt pins the schedule path's panic
// boundary: a panicking executor is recovered into a failed attempt — never an
// escaped panic and never a backpressure/pending skip. It charges exactly one
// failure outcome observation with no success attribution, logs the dedicated
// schedule PANICKED line with the panic value, and with retries:0 the single
// panicking attempt exhausts the occurrence: the terminal marker is persisted,
// the DLQ attribution is charged once, and the typed exhaustion error (not a
// pending error) is what the stream receives.
func TestInvokeHandlerExecutorPanicIsFailedAttempt(t *testing.T) {
	// given a schedule whose executor panics on its only allowed attempt
	m := metrics.New()
	logger, buf := bufferLogger()
	r := NewWithMetrics([]*PreparedApp{
		schedFnRetries(t, "fn", panicExecutor{}, time.Second, 0),
	}, logger, m)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// when the schedule path executes the handler
	err := r.InvokeHandler(ctx, "1-0", "fn", "sched", "index.run", []byte(`{}`))

	// then the panic is a failed attempt that exhausts the occurrence
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("InvokeHandler = %v, want ErrInvocationExhausted (a panic is a failed attempt)", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("InvokeHandler = %v, a panic must not classify as a pending/backpressure skip", err)
	}
	if !strings.Contains(err.Error(), "executor panic") {
		t.Fatalf("error = %v, want it to mention the executor panic", err)
	}
	if got := prog.exhausted["fn/index.run"]; got != 1 {
		t.Fatalf("exhausted attempts = %d, want 1 (the panicking attempt)", got)
	}
	if len(prog.failures) != 0 {
		t.Fatalf("failures = %v, want none (exhausted, not retried)", prog.failures)
	}
	// Exactly one failure observation, no success, and the DLQ attribution is
	// charged at the exhaustion commit.
	failureLabels := []metrics.Label{
		{Name: "outcome", Value: "failure"},
		{Name: "app", Value: "fn"},
		{Name: "handler", Value: "index.run"},
	}
	if got := m.CounterLabels(metrics.MetricHandlerInvocations, failureLabels); got != 1 {
		t.Fatalf("handler_invocations{outcome=failure} = %d, want 1", got)
	}
	successLabels := []metrics.Label{
		{Name: "outcome", Value: "success"},
		{Name: "app", Value: "fn"},
		{Name: "handler", Value: "index.run"},
	}
	if got := m.CounterLabels(metrics.MetricHandlerInvocations, successLabels); got != 0 {
		t.Fatalf("handler_invocations{outcome=success} = %d, want 0", got)
	}
	appLabel := []metrics.Label{{Name: "app", Value: "fn"}}
	if got := m.CounterLabels(metrics.MetricFunctionDLQ, appLabel); got != 1 {
		t.Fatalf("dlq_total = %d, want 1 (the real exhaustion charges it)", got)
	}
	if got := m.CounterLabels(metrics.MetricFunctionRetries, appLabel); got != 0 {
		t.Fatalf("retries_total = %d, want 0 (retries:0 exhausts, never retries)", got)
	}
	// The dedicated schedule panic log carries the marker, the panic value,
	// and a stack frame marker for attribution.
	out := buf.String()
	if !strings.Contains(out, "PANICKED for schedule") {
		t.Fatalf("log does not contain the schedule PANICKED marker:\n%s", out)
	}
	if !strings.Contains(out, "executor boom") {
		t.Fatalf("log does not contain the panic value:\n%s", out)
	}
	if !strings.Contains(out, "goroutine") && !strings.Contains(out, "runtime/panic") {
		t.Fatalf("log does not contain a stack frame marker:\n%s", out)
	}
}
