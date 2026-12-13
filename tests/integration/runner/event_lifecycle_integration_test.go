//go:build integration

// These tests drive the full event path against real Redis end to end: a real
// brokerredis.Consumer is wired with runner.Handle, and the real runner executes
// (fake) handlers and drives the invocation-state lifecycle while the stream
// ACKs, leaves pending, and routes exhausted messages to the DLQ. They live in
// the runner test tree (rather than the broker test tree) because the Redis
// adapter cannot import the runner (an import cycle), and because the
// semantics under test are the runner's message-level aggregate: a single
// message matching TWO invocations where one succeeds and the other exhausts
// after its configured retries. That aggregate decides whether the message is
// ACKed (all complete) or DLQ'd (all terminal, one exhausted), and it is what
// the stream layer acts on.
//
// The three sibling cases that seed and assert the package-private
// invocation-marker grammar (next_attempt_at/running) stay same-package in
// internal/runner/event_lifecycle_marker_integration_test.go: their private
// Redis layout must not be recreated here.
package runner_test

import (
	"errors"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/dlq"
	"relay/internal/runner"
	"relay/internal/testutil"
)

// TestIntegrationMultipleExhaustionsProducePerInvocationDLQEntries pins the
// per-invocation DLQ contract end to end: one message matching a successful
// handler A and TWO always-failing handlers B and C (retries:0, so each exhausts
// on attempt 1) must produce exactly TWO DLQ entries — one per exhausted
// invocation — each carrying its own exact app/handler and
// handler_attempts, while the successful A is never dead-lettered.
func TestIntegrationMultipleExhaustionsProducePerInvocationDLQEntries(t *testing.T) {
	aExec := &countingExecutor{}           // A: succeeds, must never be DLQ'd
	bExec := &countingExecutor{fail: true} // B: exhausts attempt 1
	cExec := &countingExecutor{fail: true} // C: exhausts attempt 1
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		fnWithRetries(t, "alpha", 0, aExec),
		fnWithRetries(t, "beta", 0, bExec),
		fnWithRetries(t, "gamma", 0, cExec),
	}, testutil.DiscardLogger(), nil)
	e := newEventEnv(t)
	id := e.xadd(`{"a":1}`)
	e.start(r.Handle)

	// The message is terminal on delivery 1: A completes, B and C each exhaust.
	// The whole lifecycle (including the state clear) can finish in one delivery,
	// so wait on the durable outcomes (the two DLQ entries and the ACK) rather
	// than transient intermediate state.
	e.eventually("two DLQ entries written", func() bool {
		return len(e.dlqEntries(id)) == 2
	})
	e.eventually("message acked (gone from PEL)", func() bool {
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("invocation-state key terminal-retained after DLQ", func() bool {
		return e.isRetained(id)
	})

	// Each handler executed exactly once and was never re-run after exhaustion.
	if aExec.count() != 1 || bExec.count() != 1 || cExec.count() != 1 {
		t.Fatalf("executions alpha=%d beta=%d gamma=%d, want 1/1/1", aExec.count(), bExec.count(), cExec.count())
	}

	byInv := map[string]dlq.Entry{}
	for _, m := range e.dlqEntries(id) {
		byInv[m.App+"/"+m.Handler] = m
	}
	if _, ok := byInv["alpha/index.run"]; ok {
		t.Fatalf("successful alpha must never be dead-lettered: %v", byInv)
	}
	for _, inv := range []string{"beta/index.run", "gamma/index.run"} {
		m, ok := byInv[inv]
		if !ok {
			t.Fatalf("missing DLQ entry for exhausted %s (got %v)", inv, byInv)
		}
		if m.HandlerAttempts != 1 {
			t.Errorf("%s HandlerAttempts = %d, want 1 (retries:0 exhausts on attempt 1)", inv, m.HandlerAttempts)
		}
		if m.SourceMessageID != id {
			t.Errorf("%s SourceMessageID = %q, want %s", inv, m.SourceMessageID, id)
		}
		if m.Reason == "" {
			t.Errorf("%s reason missing", inv)
		}
	}
}

// TestIntegrationDLQWriteFailureRecoveryReRoutesAfterExhaustion is the regression
// test for the redelivery-after-exhaustion path. Delivery 1 exhausts B (A
// completes) while the DLQ stream name is a wrong-type key, so the DLQ XADD
// fails: the message must stay pending with its invocation state retained (A
// complete, B exhausted). Once the DLQ write can succeed, a reclaim redelivery
// must re-report exhaustion and route the message to the DLQ — NOT return nil
// and ACK a message with no DLQ entry, which would silently lose it.
func TestIntegrationDLQWriteFailureRecoveryReRoutesAfterExhaustion(t *testing.T) {
	aExec := &countingExecutor{}           // A: succeeds
	bExec := &countingExecutor{fail: true} // B: exhausts on its first failure (retries:0)
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		fnWithRetries(t, "alpha", 0, aExec),
		fnWithRetries(t, "beta", 0, bExec),
	}, testutil.DiscardLogger(), nil)
	// Make the PostgreSQL DLQ insert fail by wiring in a failing store wrapper
	// BEFORE the message is processed (the production transport, so the row
	// write and the ACK ordering are exercised for real).
	failing := &failDLQStore{err: errors.New("injected postgres outage")}
	e := newEventEnvWithDLQ(t, 0, nil, func(store dlq.Store) dlq.Store {
		failing.Store = store
		return failing
	})

	id := e.xadd(`{"a":1}`)
	e.start(r.Handle)

	// Delivery 1: A completes, B exhausts; the DLQ write fails, so the message
	// stays pending and the invocation state is retained.
	e.eventually("A complete and B exhausted in retained state", func() bool {
		av, aerr := e.stateField(id, "alpha/index.run")
		bv, berr := e.stateField(id, "beta/index.run")
		return aerr == nil && av == "ok" && berr == nil && len(bv) > len("exhausted:") && bv[:len("exhausted:")] == "exhausted:"
	})
	if _, ok := e.pending(id); !ok {
		t.Fatalf("message must stay pending when the DLQ write fails")
	}
	if _, ok := e.dlqEntry(id); ok {
		t.Fatalf("no DLQ entry can exist while the DLQ write is failing")
	}

	// Now let the DLQ write succeed: unblock the wrapper. The reclaim loop
	// redelivers the still-pending message; the redelivery must re-report
	// exhaustion and route it to the DLQ (the regression).
	failing.ok.Store(true)
	e.eventually("message re-routed to DLQ on reclaim", func() bool {
		_, ok := e.dlqEntry(id)
		return ok
	})
	e.eventually("message acked after successful DLQ write", func() bool {
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("invocation-state key terminal-retained after DLQ", func() bool {
		return e.isRetained(id)
	})

	// Neither handler re-ran: A completed once, B exhausted once.
	if got := aExec.count(); got != 1 {
		t.Fatalf("A executions = %d, want 1 (must not re-run a completed invocation)", got)
	}
	if got := bExec.count(); got != 1 {
		t.Fatalf("B executions = %d, want 1 (exhausted, must not re-run)", got)
	}
	m, ok := e.dlqEntry(id)
	if !ok {
		t.Fatalf("expected a DLQ entry for %s after recovery", id)
	}
	if m.HandlerAttempts != 1 {
		t.Errorf("HandlerAttempts = %d, want 1 (persisted exhausted attempt)", m.HandlerAttempts)
	}
	// The settlement write follows the ACK on the wire, so it is observed by
	// polling rather than immediately after the ACK becomes observable.
	e.eventually("the recovered ACK settled the delivery", func() bool {
		entry, ok := e.dlqEntry(id)
		return ok && entry.SettledAt != ""
	})
}

// TestIntegrationMatchedButUnavailableStaysPendingThenCompletes is the end-to-end
// regression for the matched-but-unavailable fix. A message matching ONLY a
// configured-but-unavailable app must:
//
//   - be delivered into the PEL and STAY pending across reclaim cycles (never
//     ACKed and never DLQ'd) while the app is unavailable — unavailability
//     alone must not dead-letter, and it must not be treated as unmatched (which
//     would ACK it);
//   - once the app is rebuilt and becomes available (the registry entry is
//     swapped for a runnable one under the SAME name, preserving invocation-state
//     identity), a reclaim redelivery must run the handler, ACK the message, and
//     clear the invocation-state key.
func TestIntegrationMatchedButUnavailableStaysPendingThenCompletes(t *testing.T) {
	recovered := &countingExecutor{}
	// Start with the app registered but unavailable (image not built).
	r := runner.NewWithMetrics([]*runner.PreparedApp{unavailableMatchFn(t, "broken")}, testutil.DiscardLogger(), nil)
	e := newEventEnv(t)
	id := e.xadd(`{"a":1}`)
	e.start(r.Handle)

	// The message is delivered into the PEL and stays pending across the reclaim
	// grace window, never ACKed and never DLQ'd (matched but temporarily
	// unavailable).
	e.eventually("unavailable event delivered into PEL", func() bool {
		_, ok := e.pending(id)
		return ok
	})
	deadline := time.Now().Add(1200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, ok := e.pending(id); !ok {
			t.Fatalf("matched-but-unavailable event must stay pending, not be acked")
		}
		if _, ok := e.dlqEntry(id); ok {
			t.Fatalf("matched-but-unavailable event must not be DLQ'd for unavailability alone")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if recovered.count() != 0 {
		t.Fatalf("unavailable function must not execute: calls = %d, want 0", recovered.count())
	}

	// The app is rebuilt and becomes available under the SAME name, so the
	// invocation identity is preserved. A reclaim redelivery runs the handler,
	// ACKs the message, and clears the invocation-state key.
	r.Registry().Replace("broken", alwaysMatchFn(t, "broken", recovered))
	e.eventually("recovered function executed", func() bool {
		return recovered.count() == 1
	})
	e.eventually("message acked (gone from PEL)", func() bool {
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("invocation-state key terminal-retained after ack", func() bool {
		return e.isRetained(id)
	})
	if _, ok := e.dlqEntry(id); ok {
		t.Fatalf("recovered event must never be DLQ'd")
	}
}

// TestIntegrationMixedFanOutAvailableCompletesUnavailableStaysPending pins the
// mixed fan-out contract end to end: one message matching an AVAILABLE app
// (which succeeds and is marked complete) and an UNAVAILABLE app (which
// cannot run) stays pending across reclaims. The available invocation runs
// exactly once — it is NOT re-run by the reclaims — while the unavailable
// invocation remains unresolved, so the message is never ACKed and never DLQ'd.
func TestIntegrationMixedFanOutAvailableCompletesUnavailableStaysPending(t *testing.T) {
	availableExec := &countingExecutor{}
	r := runner.NewWithMetrics([]*runner.PreparedApp{
		alwaysMatchFn(t, "available", availableExec),
		unavailableMatchFn(t, "broken"),
	}, testutil.DiscardLogger(), nil)
	e := newEventEnv(t)
	id := e.xadd(`{"a":1}`)
	e.start(r.Handle)

	// The available invocation completes; the unavailable sibling keeps the
	// message pending.
	e.eventually("available invocation marked complete", func() bool {
		v, err := e.stateField(id, "available/index.run")
		return err == nil && v == "ok"
	})
	if got := availableExec.count(); got != 1 {
		t.Fatalf("available executions = %d, want 1", got)
	}

	// Across the reclaim grace window the message stays pending (unavailable
	// sibling unresolved) and the completed invocation is never re-run.
	deadline := time.Now().Add(1200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, ok := e.pending(id); !ok {
			t.Fatalf("mixed message must stay pending while the unavailable sibling is unresolved")
		}
		if _, ok := e.dlqEntry(id); ok {
			t.Fatalf("mixed message must not be DLQ'd for an unavailable sibling")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got := availableExec.count(); got != 1 {
		t.Fatalf("completed available invocation must not re-run: calls = %d, want 1", got)
	}
}

// TestIntegrationPendingDesiredRuleStaysPendingThenRuns is the end-to-end
// regression for the new-app / new-rule event-loss fix. A brand-new app is
// represented in the registry ONLY by its PENDING desired template (no active,
// runnable generation) — exactly the state during its first image build. A
// message matching a pending rule must:
//
//   - be delivered into the PEL and STAY pending across reclaim cycles (never
//     ACKed as unmatched, never DLQ'd) while the generation is pending;
//   - not execute any handler while pending;
//   - once the generation becomes ACTIVE (the pending entry is replaced by a
//     runnable app with the SAME name under the SAME invocation identity), a
//     reclaim redelivery must run the handler, ACK the message, and clear the
//     invocation-state key.
func TestIntegrationPendingDesiredRuleStaysPendingThenRuns(t *testing.T) {
	recovered := &countingExecutor{}
	r := runner.NewWithMetrics(nil, testutil.DiscardLogger(), nil)
	// Represent the app as pending-only: the desired rules are matchable but not
	// runnable.
	r.Registry().SetPending("pending-app", app.App{
		Name:     "pending-app",
		Template: mustTemplateForIntegration(t, pendingIntegrationTemplate),
	})
	e := newEventEnv(t)
	id := e.xadd(`{"event_name":"created"}`)
	e.start(r.Handle)

	// The message is delivered into the PEL and stays pending across the reclaim
	// grace window, never ACKed (matched-but-unavailable, not unmatched) and
	// never DLQ'd; no handler runs.
	e.eventually("pending event delivered into PEL", func() bool {
		_, ok := e.pending(id)
		return ok
	})
	deadline := time.Now().Add(1200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, ok := e.pending(id); !ok {
			t.Fatalf("pending-desired event must stay pending, not be acked as unmatched")
		}
		if _, ok := e.dlqEntry(id); ok {
			t.Fatalf("pending-desired event must not be DLQ'd")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if recovered.count() != 0 {
		t.Fatalf("pending generation must not execute: calls = %d, want 0", recovered.count())
	}

	// Preparation succeeds: publish the runnable generation under the SAME name
	// (Replace clears the pending entry atomically). A reclaim redelivery runs the
	// handler, ACKs the message, and clears the invocation-state key.
	r.Registry().Replace("pending-app", alwaysMatchFn(t, "pending-app", recovered))
	if r.Registry().HasPending("pending-app") {
		t.Fatal("Replace must clear the pending entry")
	}
	e.eventually("activated handler executed", func() bool {
		return recovered.count() == 1
	})
	e.eventually("message acked (gone from PEL)", func() bool {
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("invocation-state key terminal-retained after ack", func() bool {
		return e.isRetained(id)
	})
	if _, ok := e.dlqEntry(id); ok {
		t.Fatalf("activated event must never be DLQ'd")
	}
}

// pendingIntegrationTemplate is a single-rule template matching the integration
// event used above.
const pendingIntegrationTemplate = `runtime: nodejs24.x
events:
  - handler: handler.created
    pattern:
      event_name: [created]
`

// mustTemplateForIntegration parses a template for the pending integration test.
func mustTemplateForIntegration(t *testing.T, yaml string) *app.Template {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(yaml))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return tmpl
}
