//go:build e2e && !relayincontainer

package runtime

import (
	"context"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

// TestIntegrationSuccessfulRunKeepsContainer verifies the reused-container
// contract: the FIRST successful invocation starts a container (no explicit
// remove beyond AutoRemove-on-exit), it is NOT removed while healthy, and a
// second invocation REUSES the same container id. Manager.Close discards it
// (reason "shutdown"), the daemon removes it, and no leftover remains.
func TestIntegrationSuccessfulRunKeepsContainer(t *testing.T) {
	testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.ok
    pattern:
      event_name: [INSERT]
`)
	// The handler proves /tmp state survives warm-container reuse: the first
	// invocation writes a marker into Relay's anonymous /tmp volume, the second
	// invocation (same container) must read it back.
	writeFile(t, dir, "index.js", `
import { existsSync, readFileSync, writeFileSync } from "node:fs";

const marker = "/tmp/relay-warm-marker";

export function ok(event, context) {
  if (event.event_id === "evt_1") {
    writeFileSync(marker, "persisted");
    console.log("tmp-wrote");
  } else {
    const seen = existsSync(marker) ? readFileSync(marker, "utf8") : "missing";
    console.log("tmp-seen " + seen);
  }
  console.log("ok " + event.event_id);
}
`)
	fn := app.App{Name: "no-remove-e2e", Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	execCtx := context.WithValue(context.Background(), runMetaKey{},
		RunMeta{NodeID: "test-host", App: "no-remove-e2e", Handler: "index.ok", Image: prepared.Image})
	event1 := []byte(`{"event_id":"evt_1","event_name":"INSERT"}`)
	if err := m.Execute(execCtx, prepared, "index.ok", event1, nil); err != nil {
		t.Fatalf("execute 1: %v", err)
	}

	// The reuse container is still running (Polled by its app label; the
	// per-invocation labels are empty at creation time by design).
	id1 := waitForContainerByLabel(ctx, m.cli, labelApp, "no-remove-e2e")
	if id1 == "" {
		t.Fatal("reused execution container not found while healthy")
	}
	_ = awaitAppLogsFor(t, ctx, m.cli, fn.Name, "ok evt_1")

	// The behavioral evidence of reuse is the container-id equality below (and
	// Close removing it at the end); the id is the real contract, not the log
	// wording. No log-line coupling here: a "remove container" DEBUG line on a
	// healthy reuse would not change the container's existence, which the id
	// equality already proves.

	event2 := []byte(`{"event_id":"evt_2","event_name":"INSERT"}`)
	if err := m.Execute(execCtx, prepared, "index.ok", event2, nil); err != nil {
		t.Fatalf("execute 2: %v", err)
	}
	id2 := waitForContainerByLabel(ctx, m.cli, labelApp, "no-remove-e2e")
	if id2 != id1 {
		t.Errorf("second invocation must REUSE the same container: id1=%s id2=%s", id1, id2)
	}
	// The reused container's anonymous /tmp volume persisted between
	// invocations: the marker written by the first invocation is still there.
	// awaitAppLogsFor fails the test if the readback never appears.
	_ = awaitAppLogsFor(t, ctx, m.cli, fn.Name, "ok evt_2", "tmp-seen persisted")

	// Close discards (reason "shutdown"); the container must then vanish.
	if err := m.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !waitForContainerGone(ctx, m.cli, labelApp, "no-remove-e2e") {
		t.Error("container should have been removed on Manager.Close (shutdown)")
	}
}

// TestIntegrationHandlerErrorKeepsContainer verifies the new invocation
// protocol's handler-failure semantics: an erroring handler surfaces as an
// Execute error carrying the handler's message, the container is RETAINED, the
// NEXT invocation succeeds on the SAME container, and Close removes it.
func TestIntegrationHandlerErrorKeepsContainer(t *testing.T) {
	testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.fail
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js", `
export function fail(event, context) {
  console.error("boom");
  throw new Error("kaboom");
}
export function ok(event, context) {
  console.log("recovered " + event.n);
}
`)
	fn := app.App{Name: "fail-e2e", Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	execCtx := context.WithValue(context.Background(), runMetaKey{},
		RunMeta{NodeID: "test-host", App: "fail-e2e", Handler: "index.fail", Image: prepared.Image})
	err = m.Execute(execCtx, prepared, "index.fail", []byte(`{"event_name":"INSERT"}`), nil)
	if err == nil {
		t.Fatal("expected execute to fail for the erroring handler")
	}
	if !strings.Contains(err.Error(), `handler "index.fail" failed`) {
		t.Errorf("expected handler-failure error, got: %v", err)
	}
	// console.error output belongs to the container's NATIVE stderr stream
	// (Relay never forwards app output), so this asserts the stream contract.
	_, errStream := awaitAppStreamsFor(t, ctx, m.cli, fn.Name, "boom")
	if !strings.Contains(errStream, "boom") {
		t.Errorf("console.error output must arrive on the native stderr stream, stderr: %q", errStream)
	}
	// The container is healthy and RETAINED after a handler error.
	id1 := waitForContainerByLabel(ctx, m.cli, labelApp, "fail-e2e")
	if id1 == "" {
		t.Fatal("container should be retained after a handler error")
	}

	// The next invocation succeeds on the SAME container.
	okCtx := context.WithValue(context.Background(), runMetaKey{},
		RunMeta{NodeID: "test-host", App: "fail-e2e", Handler: "index.ok", Image: prepared.Image})
	if err := m.Execute(okCtx, prepared, "index.ok", []byte(`{"n":1}`), nil); err != nil {
		t.Fatalf("execute after failure: %v", err)
	}
	id2 := waitForContainerByLabel(ctx, m.cli, labelApp, "fail-e2e")
	if id2 != id1 {
		t.Errorf("post-error invocation must reuse the same container: id1=%s id2=%s", id1, id2)
	}
	_ = awaitAppLogsFor(t, ctx, m.cli, fn.Name, "recovered 1")
	// Protocol frames must never appear in native container logs.
	recOut, recErr := appLogsSnapshot(ctx, m.cli, fn.Name)
	assertNoProtocolFramesInLogs(t, recOut, recErr)
}
