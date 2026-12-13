//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/observability/metrics"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// invokeFn builds a prepared app from a parsed YAML template, so the
// manual-invocation tests exercise the real matcher (parsed patterns), not a
// hand-built any-event rule. It fails the test on a parse error.
func invokeFn(t *testing.T, name, tmplYAML string, exec Executor) *PreparedApp {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(tmplYAML))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return NewPrepared(
		app.App{Name: name, Template: tmpl},
		&runtime.Prepared{Name: name, Image: "x"},
		exec,
	)
}

// TestInvokeAppExecutesMatchingHandler verifies the successful single-rule
// case: the matching handler runs on the executor with the marshalled event and
// a RunMeta classified as an event invocation, and the handler-execution metrics
// are recorded.
func TestInvokeAppExecutesMatchingHandler(t *testing.T) {
	exec := &captureExecutor{}
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{invokeFn(t, "fn", `runtime: nodejs24.x
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
`, exec)}, testutil.DiscardLogger(), m)

	event := map[string]any{"event_name": "INSERT", "id": 7}
	invoked, err := r.InvokeApp(context.Background(), "fn", event)
	if err != nil {
		t.Fatalf("InvokeApp: %v", err)
	}
	if invoked != 1 {
		t.Fatalf("invoked = %d, want 1", invoked)
	}

	handler, payload := exec.got()
	if handler != "events.created.handler" {
		t.Fatalf("handler = %q, want events.created.handler", handler)
	}
	if !strings.Contains(string(payload), `"event_name":"INSERT"`) {
		t.Fatalf("payload = %q, want the marshalled event", payload)
	}
	meta := exec.gotMeta()
	if meta.Type != runtime.ContainerTypeEvent {
		t.Fatalf("RunMeta.Type = %q, want %q", meta.Type, runtime.ContainerTypeEvent)
	}
	if meta.App != "fn" || meta.Handler != "events.created.handler" {
		t.Fatalf("RunMeta function/handler = %q/%q", meta.App, meta.Handler)
	}
	if meta.MessageID != "" {
		t.Fatalf("RunMeta.MessageID = %q, want empty (no stream message)", meta.MessageID)
	}

	got := m.Snapshot()
	if !strings.Contains(got, "handler_success_total count=1") {
		t.Fatalf("expected handler_success_total; got:\n%s", got)
	}
	if !strings.Contains(got, "function_handler_success_total{app=fn} count=1") {
		t.Fatalf("expected per-function success; got:\n%s", got)
	}
}

// TestInvokeAppMultipleMatchingRules verifies every matching rule runs, in
// declaration order, and the returned count reflects all of them.
func TestInvokeAppMultipleMatchingRules(t *testing.T) {
	exec := &captureExecutor{}
	r := New([]*PreparedApp{invokeFn(t, "fn", `runtime: nodejs24.x
events:
  - handler: first.run
    pattern:
      event_name: [INSERT]
  - handler: second.run
    pattern:
      event_name: [INSERT]
  - handler: skipped.run
    pattern:
      event_name: [MODIFY]
`, exec)}, testutil.DiscardLogger())

	invoked, err := r.InvokeApp(context.Background(), "fn", map[string]any{"event_name": "INSERT"})
	if err != nil {
		t.Fatalf("InvokeApp: %v", err)
	}
	if invoked != 2 {
		t.Fatalf("invoked = %d, want 2 (only matching rules)", invoked)
	}
	// captureExecutor records the last invocation only; the count plus a
	// successful run is the assertion here (the order is anchored by the
	// single-rule and failure tests, which observe the handler identity).
	if _, payload := exec.got(); len(payload) == 0 {
		t.Fatal("executor was not invoked")
	}
}

// TestInvokeAppNoMatchingRules verifies a non-matching event is a
// successful no-op: zero handlers, no error, no execution, and no metrics.
func TestInvokeAppNoMatchingRules(t *testing.T) {
	exec := &countingExecutor{}
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{invokeFn(t, "fn", `runtime: nodejs24.x
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
`, exec)}, testutil.DiscardLogger(), m)

	invoked, err := r.InvokeApp(context.Background(), "fn", map[string]any{"event_name": "DELETE"})
	if err != nil {
		t.Fatalf("InvokeApp: %v", err)
	}
	if invoked != 0 {
		t.Fatalf("invoked = %d, want 0", invoked)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0", exec.count())
	}
	if fs := m.AppStatsSnapshot(); len(fs) != 0 {
		t.Fatalf("function stats = %+v, want none for a no-match invocation", fs)
	}
}

// TestInvokeAppFailureRunsLaterHandlers verifies a failure in one matching
// handler does not prevent later matching handlers from running, and the first
// failure is returned after all handlers were attempted.
func TestInvokeAppFailureRunsLaterHandlers(t *testing.T) {
	failing := &countingExecutor{fail: true}
	// Two rules sharing one executor: the executor fails for the first rule, but
	// the second rule must still be attempted.
	r := New([]*PreparedApp{invokeFn(t, "fn", `runtime: nodejs24.x
events:
  - handler: first.run
    pattern:
      event_name: [INSERT]
  - handler: second.run
    pattern:
      event_name: [INSERT]
`, failing)}, testutil.DiscardLogger())

	invoked, err := r.InvokeApp(context.Background(), "fn", map[string]any{"event_name": "INSERT"})
	if err == nil {
		t.Fatal("expected a failure error")
	}
	if invoked != 2 {
		t.Fatalf("invoked = %d, want 2 (both handlers attempted)", invoked)
	}
	if failing.count() != 2 {
		t.Fatalf("executor calls = %d, want 2 (failure must not stop later handlers)", failing.count())
	}
	if !strings.Contains(err.Error(), `handler "first.run"`) {
		t.Fatalf("error = %v, want it to name the first failing handler", err)
	}
}

// TestInvokeAppUnknownApp verifies an absent app is reported with
// the stable not-found sentinel and nothing executes.
func TestInvokeAppUnknownApp(t *testing.T) {
	exec := &countingExecutor{}
	r := New([]*PreparedApp{invokeFn(t, "present", `runtime: nodejs24.x
events:
  - handler: index.run
    pattern: {}
`, exec)}, testutil.DiscardLogger())

	invoked, err := r.InvokeApp(context.Background(), "ghost", map[string]any{"x": 1})
	if !errors.Is(err, ErrAppNotFound) {
		t.Fatalf("err = %v, want ErrAppNotFound", err)
	}
	if invoked != 0 {
		t.Fatalf("invoked = %d, want 0", invoked)
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0", exec.count())
	}
}

// TestInvokeAppUnavailableApp verifies a registered but unrunnable
// app is reported with the stable unavailable sentinel.
func TestInvokeAppUnavailableApp(t *testing.T) {
	r := New([]*PreparedApp{
		NewUnavailable(app.App{Name: "broken", Template: &app.Template{Runtime: "nodejs24.x"}}),
	}, testutil.DiscardLogger())

	invoked, err := r.InvokeApp(context.Background(), "broken", map[string]any{"x": 1})
	if !errors.Is(err, ErrAppUnavailable) {
		t.Fatalf("err = %v, want ErrAppUnavailable", err)
	}
	if invoked != 0 {
		t.Fatalf("invoked = %d, want 0", invoked)
	}
}

// TestInvokeAppWritesNoBrokerState verifies manual invocation never touches
// stream invocation state, even when one is present in the context: no
// classification claim, no per-invocation marks, no retry backoffs, no
// exhaustion.
func TestInvokeAppWritesNoBrokerState(t *testing.T) {
	exec := &countingExecutor{}
	r := New([]*PreparedApp{invokeFn(t, "fn", `runtime: nodejs24.x
events:
  - handler: index.run
    pattern: {}
`, exec)}, testutil.DiscardLogger())

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	invoked, err := r.InvokeApp(ctx, "fn", map[string]any{"event_name": "INSERT"})
	if err != nil {
		t.Fatalf("InvokeApp: %v", err)
	}
	if invoked != 1 {
		t.Fatalf("invoked = %d, want 1", invoked)
	}
	if len(prog.marks) != 0 {
		t.Fatalf("marks = %v, want none (manual invocation writes no invocation state)", prog.marks)
	}
	if prog.classified {
		t.Fatal("manual invocation must not claim the stream event classification")
	}
	if len(prog.failures) != 0 {
		t.Fatalf("failures = %v, want none", prog.failures)
	}
	if len(prog.exhausted) != 0 {
		t.Fatalf("exhausted = %v, want none", prog.exhausted)
	}
}

// TestInvokeAppNoEventClassificationCounters verifies manual invocation
// never increments the events_received/matched/unmatched partition or the
// per-app events-matched counter, even though handler execution metrics
// (which reflect a real execution) are recorded.
func TestInvokeAppNoEventClassificationCounters(t *testing.T) {
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{invokeFn(t, "fn", `runtime: nodejs24.x
events:
  - handler: index.run
    pattern: {}
`, &countingExecutor{})}, testutil.DiscardLogger(), m)

	if _, err := r.InvokeApp(context.Background(), "fn", map[string]any{"event_name": "INSERT"}); err != nil {
		t.Fatalf("InvokeApp: %v", err)
	}

	got := m.Snapshot()
	for _, forbidden := range []string{
		"events_received_total",
		"events_matched_total",
		"events_unmatched_total",
		"app_events_matched_total",
		"retries_total",
		"dlq_entries_total",
	} {
		if strings.Contains(got, forbidden) {
			t.Errorf("manual invocation must not increment %s:\n%s", forbidden, got)
		}
	}
	// A real execution still records the handler execution counters.
	if !strings.Contains(got, "handler_success_total count=1") {
		t.Errorf("expected handler_success_total for the real execution:\n%s", got)
	}
}

// TestInvokeAppNoRetryOrDLQOnFailure verifies a manual-invocation failure
// records the handler-failure execution metrics (it is a real failed execution)
// but never a retry or DLQ counter: there is no broker retry lifecycle.
func TestInvokeAppNoRetryOrDLQOnFailure(t *testing.T) {
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{invokeFn(t, "fn", `runtime: nodejs24.x
events:
  - handler: index.run
    pattern: {}
`, &countingExecutor{fail: true})}, testutil.DiscardLogger(), m)

	if _, err := r.InvokeApp(context.Background(), "fn", map[string]any{"event_name": "INSERT"}); err == nil {
		t.Fatal("expected failure")
	}
	got := m.Snapshot()
	if !strings.Contains(got, "handler_failure_total count=1") {
		t.Errorf("expected handler_failure_total:\n%s", got)
	}
	if strings.Contains(got, "retries_total") || strings.Contains(got, "dlq_entries_total") {
		t.Errorf("manual failure must not count retries/DLQ:\n%s", got)
	}
}

// TestInvokeAppResolvesEnvAndSecrets verifies manual invocation reuses the
// per-invocation env/secret resolution, exactly like the event and schedule
// paths.
func TestInvokeAppResolvesEnvAndSecrets(t *testing.T) {
	exec := &captureExecutor{}
	pf := fnWithEnv(t, "fn", exec,
		map[string]string{"API_URL": "https://api.example.com"},
		map[string]app.SecretRef{"DATABASE_URL": "db-url"})
	r := New([]*PreparedApp{pf}, testutil.DiscardLogger())
	r.SetSecretProvider(&fakeProvider{vals: map[string]string{"db-url": "postgres://secret"}})

	if _, err := r.InvokeApp(context.Background(), "fn", map[string]any{"x": 1}); err != nil {
		t.Fatalf("InvokeApp: %v", err)
	}
	joined := strings.Join(exec.gotEnv(), " ")
	for _, want := range []string{"API_URL=https://api.example.com", "DATABASE_URL=postgres://secret"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("extra env missing %q: %v", want, exec.gotEnv())
		}
	}
}

// TestInvokeAppTimeoutCap verifies the per-rule timeout is capped at the
// configured maximum exactly like Handle: the executor observes the cap, not the
// larger rule timeout. The app is built directly (not parsed) so the rule
// can carry a timeout above the template-validation cap, isolating the runner's
// runtime cap as the thing under test.
func TestInvokeAppTimeoutCap(t *testing.T) {
	r := New([]*PreparedApp{fnWithTimeout(t, "fn", time.Hour, ctxAwareExecutor{})}, testutil.DiscardLogger())
	r.SetMaxHandlerTimeout(50 * time.Millisecond)

	start := time.Now()
	_, err := r.InvokeApp(context.Background(), "fn", map[string]any{"x": 1})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected a deadline error from the capped handler")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("handler ran %s, expected it to be capped near 50ms", elapsed)
	}
}

// TestInvokeAppMixedOutcomesAttributeMetrics verifies a mixed multi-rule
// run records one per-app success and one per-handler failure for the same
// app, with the last_success/last_failure timestamps advanced and no event
// classification.
func TestInvokeAppMixedOutcomesAttributeMetrics(t *testing.T) {
	// The first rule fails, the second succeeds. Both share one executor that
	// fails only its first call.
	exec := &flipExecutor{}
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{invokeFn(t, "fn", `runtime: nodejs24.x
events:
  - handler: first.run
    pattern:
      event_name: [INSERT]
  - handler: second.run
    pattern:
      event_name: [INSERT]
`, exec)}, testutil.DiscardLogger(), m)

	invoked, err := r.InvokeApp(context.Background(), "fn", map[string]any{"event_name": "INSERT"})
	if err == nil {
		t.Fatal("expected the first handler to fail")
	}
	if invoked != 2 {
		t.Fatalf("invoked = %d, want 2", invoked)
	}

	success := m.CounterLabels(metrics.MetricFunctionHandlerSuccess, []metrics.Label{{Name: "app", Value: "fn"}})
	failure := m.CounterLabels(metrics.MetricFunctionHandlerFailure, []metrics.Label{{Name: "app", Value: "fn"}})
	if success != 1 || failure != 1 {
		t.Fatalf("per-function success/failure = %d/%d, want 1/1", success, failure)
	}
	fs := m.AppStatsSnapshot()
	if len(fs) != 1 {
		t.Fatalf("function stats = %+v, want one entry", fs)
	}
	if fs[0].LastSuccess == 0 || fs[0].LastFailure == 0 || fs[0].LastExecution == 0 {
		t.Fatalf("expected execution/success/failure timestamps, got %+v", fs[0])
	}
	if fs[0].EventsMatchedTotal != 0 {
		t.Fatalf("events matched = %d, want 0 (manual invocation classifies no event)", fs[0].EventsMatchedTotal)
	}
}

// flipExecutor fails its first invocation and succeeds thereafter, so a
// multi-rule manual invocation exercises both outcome branches with one
// executor.
type flipExecutor struct {
	calls int
}

func (f *flipExecutor) Execute(context.Context, *runtime.Prepared, string, []byte, []string) error {
	f.calls++
	if f.calls == 1 {
		return errors.New("first fails")
	}
	return nil
}
