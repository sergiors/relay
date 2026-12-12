//go:build integration

// App-removal lifecycle coverage against a real Docker daemon through the
// exported Manager API: RemoveApp discards the idle warm container, a later
// Execute for the removed app is refused without starting a container, and a
// successful re-prepare reactivates it. The refusal is asserted as the exported
// behavior (non-nil error + no container), not by the package's internal
// sentinel; that sentinel transition stays covered by the package-local unit
// tests.
package runtime_test

import (
	"context"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

func TestIntegrationRemoveAppDiscardsContainers(t *testing.T) {
	cli := testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.run
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js",
		"export function run(e, context){ console.log('ok'); }\n")
	fn := app.App{
		Name:     "remove-fn-e2e",
		Dir:      dir,
		Template: &app.Template{Runtime: "nodejs24.x"},
	}
	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	execCtx := WithRunMeta(context.Background(), RunMeta{
		NodeID: "test-host", App: "remove-fn-e2e", Image: prepared.Image,
	})
	if _, err := m.Execute(execCtx, prepared, "index.run",
		[]byte(`{"event_name":"INSERT"}`), nil, false); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if id := waitForContainerByLabel(ctx, cli, labelApp, "remove-fn-e2e"); id == "" {
		t.Fatal("expected a warm container")
	}

	m.RemoveApp("remove-fn-e2e")
	if !waitForContainerGone(ctx, cli, labelApp, "remove-fn-e2e") {
		t.Fatal("idle container should have been discarded on RemoveApp")
	}

	// A new execute for the removed app must fail without running a throwaway
	// container (the invocation stays pending for replay).
	_, err = m.Execute(execCtx, prepared, "index.run",
		[]byte(`{"event_name":"INSERT"}`), nil, false)
	if err == nil {
		t.Fatal("execute after RemoveApp succeeded; want a refusal for a removed app")
	}
	if countContainersByLabel(ctx, cli, labelApp, "remove-fn-e2e") != 0 {
		t.Fatal("a removed function must not start new warm containers")
	}

	// Re-preparing (reactivation) warms it again.
	if _, err := m.Prepare(ctx, fn); err != nil {
		t.Fatalf("re-prepare: %v", err)
	}
	if _, err := m.Execute(execCtx, prepared, "index.run",
		[]byte(`{"event_name":"INSERT"}`), nil, false); err != nil {
		t.Fatalf("execute after reactivation: %v", err)
	}
	if id := waitForContainerByLabel(ctx, cli, labelApp, "remove-fn-e2e"); id == "" {
		t.Fatal("expected a warm container after reactivation")
	}
}
