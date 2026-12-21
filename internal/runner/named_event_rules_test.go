//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// failFirstExecutor fails only its first execution and succeeds afterwards.
// Two rules sharing one handler execute sequentially within a delivery, so it
// settles exactly the second-declared rule on the first delivery — the
// asymmetry that proves the rules' invocation states settle independently.
type failFirstExecutor struct {
	mu    sync.Mutex
	calls int
}

// alwaysFailExecutor fails every execution and counts its dispatches, so a
// terminal redelivery can prove no handler re-runs after both named rules
// exhausted.
type alwaysFailExecutor struct {
	mu    sync.Mutex
	calls int
}

func (e *alwaysFailExecutor) Execute(
	context.Context,
	*runtime.Prepared,
	string,
	[]byte,
	[]string,
	bool,
) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	e.calls++
	e.mu.Unlock()
	return runtime.ExecutionResult{}, errors.New("boom")
}

func (e *alwaysFailExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func (e *failFirstExecutor) Execute(
	_ context.Context,
	_ *runtime.Prepared,
	_ string,
	_ []byte,
	_ []string,
	captureResult bool,
) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	e.calls++
	first := e.calls == 1
	e.mu.Unlock()
	if first {
		return runtime.ExecutionResult{}, errors.New("boom")
	}
	return conformingCapture(captureResult), nil
}

func (e *failFirstExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

// Two DISTINCT NAMED event rules target the same handler and both patterns
// match one event. Each rule is its own configured invocation: they claim
// separate attempts, record failures and completions under separate state
// keys, and the message is ACKed only after BOTH settle. A redelivery after
// one rule already completed re-runs only the unsettled rule.
func TestHandleNamedRulesSameHandlerTrackIndependentInvocations(t *testing.T) {
	exec := &failFirstExecutor{}
	pf := parsedFn(t, "named-app", `runtime: nodejs24.x
events:
  - name: user-changes
    handler: index.track
    pattern:
      status: [INSERT, UPDATE]
  - name: user-removals
    handler: index.track
    pattern:
      type: [user]
`, exec)
	events := pf.fn.Template.Events
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if events[0].Identity() != "user-changes" || events[1].Identity() != "user-removals" {
		t.Fatalf("effective names = %q, %q, want the configured rule names",
			events[0].Identity(), events[1].Identity())
	}
	changes := "named-app/" + events[0].InvocationIdentity()
	removals := "named-app/" + events[1].InvocationIdentity()
	if changes == removals {
		t.Fatalf("both named rules share invocation identity %q", changes)
	}

	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	event := map[string]any{"status": "INSERT", "type": "user"}

	// Delivery 1: both patterns match, so both named invocations dispatch the
	// shared handler (two executor calls). The first-declared rule fails, the
	// second succeeds: one settled, one not.
	err := r.Handle(ctx, "named-1", event)
	if err == nil {
		t.Fatal("delivery 1 must not ACK while one named rule is unresolved")
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("delivery 1 = %v, want a retryable failure (not a DLQ route)", err)
	}
	if exec.count() != 2 {
		t.Fatalf("delivery 1 calls = %d, want 2 (one per distinct named rule)", exec.count())
	}
	if prog.attempts[changes] != 1 || prog.attempts[removals] != 1 {
		t.Fatalf("attempts = %v, want one claim per named invocation", prog.attempts)
	}
	if len(prog.failures) != 1 {
		t.Fatalf("failures = %v, want exactly one (only the failed rule records a backoff)", prog.failures)
	}
	if !prog.IsComplete(removals) || prog.IsComplete(changes) {
		t.Fatalf("completions: changes=%v removals=%v, want only the succeeding rule complete",
			prog.IsComplete(changes), prog.IsComplete(removals))
	}
	if !prog.IsTerminal(removals) || prog.IsTerminal(changes) {
		t.Fatalf("terminals: changes=%v removals=%v, want one settled and one unresolved",
			prog.IsTerminal(changes), prog.IsTerminal(removals))
	}
	if len(prog.marks) != 1 || prog.marks[0] != removals {
		t.Fatalf("marks = %v, want only %q", prog.marks, removals)
	}

	// Delivery 2 (redelivery past the failed rule's backoff): only the
	// unsettled named rule executes again — the settled one must not re-run —
	// and the message is ACKed only now that BOTH invocations are complete.
	prog.advance(2 * time.Minute)
	if err := r.Handle(ctx, "named-1", event); err != nil {
		t.Fatalf("delivery 2: %v", err)
	}
	if exec.count() != 3 {
		t.Fatalf("delivery 2 calls = %d, want 3 (only the unsettled rule re-runs)", exec.count())
	}
	if !prog.IsComplete(changes) || !prog.IsComplete(removals) {
		t.Fatalf("both named invocations must be complete before ACK: changes=%v removals=%v",
			prog.IsComplete(changes), prog.IsComplete(removals))
	}
	if len(prog.marks) != 2 {
		t.Fatalf("marks = %v, want both named invocations marked independently", prog.marks)
	}

	// Delivery 3: everything settled → nil again with no further executions.
	if err := r.Handle(ctx, "named-1", event); err != nil {
		t.Fatalf("delivery 3: %v", err)
	}
	if exec.count() != 3 {
		t.Fatalf("delivery 3 calls = %d, want 3 (nothing left to run)", exec.count())
	}
}

// An event rule without an explicit `name` resolves its EFFECTIVE name to the
// handler reference, so its invocation state keeps the historical
// "<app>/<handler>" key (existing persisted state stays valid). An explicitly
// named rule on the SAME handler is a separate invocation with its own key,
// attempt, and settlement: settling one never settles or blocks the other.
func TestHandleEffectiveNameRuleKeepsHandlerInvocationKey(t *testing.T) {
	exec := &failFirstExecutor{}
	pf := parsedFn(t, "named-app", `runtime: nodejs24.x
events:
  - name: audit-trail
    handler: index.track
    pattern:
      status: [INSERT, UPDATE]
  - handler: index.track
    pattern:
      type: [user]
`, exec)
	events := pf.fn.Template.Events
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	named := "named-app/" + events[0].InvocationIdentity()
	effective := "named-app/" + events[1].InvocationIdentity()
	if effective != "named-app/index.track" {
		t.Fatalf("unnamed rule invocation = %q, want the historical app/handler key", effective)
	}
	if named == effective {
		t.Fatalf("explicit name must be a distinct invocation, both are %q", named)
	}

	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	event := map[string]any{"status": "INSERT", "type": "user"}

	// Delivery 1: the explicitly named rule (declared first) fails while the
	// effective-name rule succeeds and settles under the historical key.
	if err := r.Handle(ctx, "named-2", event); err == nil {
		t.Fatal("delivery 1 must not ACK while the named rule is unresolved")
	}
	if exec.count() != 2 {
		t.Fatalf("delivery 1 calls = %d, want 2 (both rules matched)", exec.count())
	}
	if !prog.IsComplete(effective) {
		t.Fatal("effective-name rule must settle under the historical app/handler key")
	}
	if prog.IsComplete(named) {
		t.Fatal("explicitly named rule must not settle when only the effective-name rule succeeded")
	}

	// Delivery 2: only the named rule re-runs; the historical-key invocation is
	// already complete and must not execute again; ACK once both have settled.
	prog.advance(2 * time.Minute)
	if err := r.Handle(ctx, "named-2", event); err != nil {
		t.Fatalf("delivery 2: %v", err)
	}
	if exec.count() != 3 {
		t.Fatalf("delivery 2 calls = %d, want 3 (historical-key rule skipped)", exec.count())
	}
	if !prog.IsComplete(named) || !prog.IsComplete(effective) {
		t.Fatalf("both invocations must be complete before ACK: named=%v effective=%v",
			prog.IsComplete(named), prog.IsComplete(effective))
	}
}

func TestHandleNamedRulesSameHandlerBothExhaustIndependently(t *testing.T) {
	exec := &alwaysFailExecutor{}
	pf := parsedFn(t, "named-app", `runtime: nodejs24.x
events:
  - name: first
    handler: index.track
    retries: 0
    pattern: {type: [user]}
  - name: second
    handler: index.track
    retries: 0
    pattern: {type: [user]}
`, exec)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	err := r.Handle(ctx, "named-3", map[string]any{"type": "user"})
	var exhausted *brokerredis.HandlerExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("Handle error = %v, want exhaustion", err)
	}
	if len(exhausted.Invocations) != 2 {
		t.Fatalf("exhausted invocations = %d, want 2", len(exhausted.Invocations))
	}
	want := map[string]bool{
		"named-app/" + pf.fn.Template.Events[0].InvocationIdentity(): false,
		"named-app/" + pf.fn.Template.Events[1].InvocationIdentity(): false,
	}
	for _, invocation := range exhausted.Invocations {
		if _, ok := want[invocation.Invocation()]; !ok {
			t.Errorf("unexpected invocation %q", invocation.Invocation())
		}
		want[invocation.Invocation()] = invocation.Handler == "index.track" && invocation.Attempts == 1
		// The coordinated identity field must be recorded: settlement derives
		// the durable dead-letter key from it, and an empty value would fall
		// back to the shared app/handler and merge the two rules' rows.
		if invocation.InvocationKey == "" {
			t.Errorf("exhausted invocation %q carries no InvocationKey (settlement would lose the named identity)",
				invocation.Invocation())
		}
	}
	for invocation, found := range want {
		if !found {
			t.Errorf("missing correctly attributed exhaustion %q", invocation)
		}
	}

	// A redelivery after both named invocations exhausted (a failed DLQ write
	// or XACK replaying the message) re-reports the SAME per-rule identities
	// from their terminal markers, and neither handler runs again: settlement
	// rows stay idempotent per named rule.
	redelivered := r.Handle(ctx, "named-3", map[string]any{"type": "user"})
	var again *brokerredis.HandlerExhaustedError
	if !errors.As(redelivered, &again) {
		t.Fatalf("redelivery = %v, want exhaustion reported again", redelivered)
	}
	if exec.count() != 2 {
		t.Fatalf("redelivery calls = %d, want 2 (terminal named invocations must not re-run)",
			exec.count())
	}
	if len(again.Invocations) != 2 {
		t.Fatalf("redelivery invocations = %d, want 2", len(again.Invocations))
	}
	seen := make(map[string]bool, len(again.Invocations))
	for _, invocation := range again.Invocations {
		seen[invocation.InvocationKey] = true
	}
	for key := range want {
		if !seen[key] {
			t.Errorf("redelivery lost the named-rule identity %q", key)
		}
	}
}

// Two DISTINCT NAMED workflow destinations both match one event. Workflow
// execution is not implemented, so the runner path is FAIL CLOSED for each:
// neither workflow name is dispatched as a handler, neither claims an attempt
// or settles any state, and every delivery leaves the message pending — no
// ACK and no DLQ — while workflow execution remains unavailable.
func TestHandleDistinctNamedWorkflowDestinationsFailClosed(t *testing.T) {
	exec := &countingExecutor{}
	pf := parsedFn(t, "flow-app", `runtime: nodejs24.x
events:
  - name: start-alpha
    workflow: flow-alpha
    pattern:
      type: [shared, alpha]
  - name: start-beta
    workflow: flow-beta
    pattern:
      type: [shared, beta]
workflows:
  - name: flow-alpha
    start: done
    steps:
      - name: done
        succeed: true
  - name: flow-beta
    start: done
    steps:
      - name: done
        succeed: true
`, exec)
	events := pf.fn.Template.Events
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if events[0].Identity() != "start-alpha" || events[1].Identity() != "start-beta" {
		t.Fatalf("effective names = %q, %q, want the configured rule names",
			events[0].Identity(), events[1].Identity())
	}
	alpha := "flow-app/" + events[0].InvocationIdentity()
	beta := "flow-app/" + events[1].InvocationIdentity()
	if alpha == beta {
		t.Fatalf("both named workflow rules share invocation identity %q", alpha)
	}

	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	event := map[string]any{"type": "shared"}

	for delivery := 1; delivery <= 2; delivery++ {
		err := r.Handle(ctx, "flow-1", event)
		if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("delivery %d: handle = %v, want ErrInvocationNotEligible (pending, no ACK)",
				delivery, err)
		}
		if errors.Is(err, brokerredis.ErrInvocationExhausted) {
			t.Fatalf("delivery %d: handle = %v, must not DLQ a workflow destination", delivery, err)
		}
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (workflow names must never dispatch as handlers)",
			exec.count())
	}
	if len(prog.attempts) != 0 {
		t.Fatalf("claimed attempts = %v, want none for workflow destinations", prog.attempts)
	}
	for _, inv := range []string{alpha, beta} {
		if prog.IsComplete(inv) || prog.IsTerminal(inv) {
			t.Fatalf("%s must not settle while workflow execution is unavailable", inv)
		}
	}
	if len(prog.marks) != 0 || len(prog.exhausted) != 0 {
		t.Fatalf("marks = %v exhausted = %v, want neither (fail closed leaves no settlement)",
			prog.marks, prog.exhausted)
	}
}
