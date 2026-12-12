//go:build integration

// Dispatch-time handler timeout against a real Docker daemon: the runner's
// split contract (a carried handler timeout, no parent deadline) must still
// bound a real handler, classify the failure as a HANDLER timeout rather than
// an infrastructure preparation error, and discard the container exactly like
// the historical one-context timeout path. It complements
// TestIntegrationTimeoutDiscardsContainer, which pins the historical direct
// caller that supplies only one context.
package runtime_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"relay/internal/app"
	relayruntime "relay/internal/runtime"
	"relay/internal/testutil"
)

// TestIntegrationHandlerTimeoutAppliedAtDispatchDiscardsContainer supplies ONLY
// the handler timeout (WithExecutionTimeout) on a context with no deadline —
// exactly what the runner hands the executor. Without the carried timeout this
// invocation would run the full 5s handler and succeed; the runtime must derive
// the handler deadline itself at dispatch, kill the invocation at the handler
// timeout, report context.DeadlineExceeded (never ErrInfrastructureTimeout —
// the handler ran, preparation succeeded), discard the container, and let the
// next invocation start fresh and succeed under its own carried timeout.
func TestIntegrationHandlerTimeoutAppliedAtDispatchDiscardsContainer(t *testing.T) {
	cli := testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.sleeper
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js", `
export async function sleeper(event, context) {
  // 5s is ample for the 1s handler timeout applied at dispatch; the handler
  // never needs to reach its end.
  await new Promise(r => setTimeout(r, 5000));
  console.log("done");
}
export function quick(event, context) {
  console.log("quick done");
}
`)
	fn := app.App{Name: "dispatch-timeout-e2e", Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	meta := RunMeta{NodeID: "test-host", App: "dispatch-timeout-e2e", Handler: "index.sleeper", Image: prepared.Image}
	invokeCtx := relayruntime.WithExecutionTimeout(
		WithRunMeta(context.Background(), meta), 1*time.Second)

	start := time.Now()
	_, err = m.Execute(invokeCtx, prepared, "index.sleeper", []byte(`{"event_name":"INSERT"}`), nil, false)
	if err == nil {
		t.Fatal("expected the carried handler timeout to fail the invocation")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("execute error = %v, want context.DeadlineExceeded", err)
	}
	if errors.Is(err, relayruntime.ErrInfrastructureTimeout) {
		t.Fatalf("execute error = %v, must not be classified as an infrastructure timeout", err)
	}
	var infraErr *relayruntime.InfrastructureError
	if errors.As(err, &infraErr) {
		t.Fatalf("execute error = %v, must not carry an infrastructure phase (the handler ran)", err)
	}
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Fatalf("invocation ran %s: the handler timeout was not applied at dispatch", elapsed)
	}
	if !waitForContainerGone(ctx, cli, labelApp, "dispatch-timeout-e2e") {
		t.Error("timed-out container should have been killed and removed (discarded)")
	}

	// The pool dropped the discarded container: the next invocation is cold,
	// runs under its own carried handler timeout, and succeeds.
	execCtx := relayruntime.WithExecutionTimeout(
		WithRunMeta(context.Background(),
			RunMeta{NodeID: "test-host", App: "dispatch-timeout-e2e", Handler: "index.quick", Image: prepared.Image}),
		10*time.Second)
	if _, err := m.Execute(execCtx, prepared, "index.quick", []byte(`{"event_name":"INSERT"}`), nil, false); err != nil {
		t.Fatalf("execute after timeout: %v", err)
	}
	if id := waitForContainerByLabel(ctx, cli, labelApp, "dispatch-timeout-e2e"); id == "" {
		t.Error("expected a fresh container after the timeout discard")
	}
}
