//go:build integration

// Package-local source-mount metadata tests: both cases assert the recorded
// SourceMount's mask set through Manager.sourceMountFor, which has no exported
// equivalent (ServiceSourceMounted only reports presence). The live
// HOT_RELOAD behavior they accompany is covered black-box in
// tests/integration/runtime.
package runtime

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	node "relay/internal/runtime/node"
	"relay/internal/testutil"
)

// TestIntegrationSourceMountNodeLateHostNodeModulesDoesNotShadow is the
// end-to-end proof that the bootstrap's ESM resolve hook keeps the dependency
// image authoritative even when a host node_modules appears AFTER preparation.
// Preparation sees no host node_modules, so the plan emits no /app/src/node_modules
// mask (Docker cannot create one inside the read-only source bind). The test then
// creates a conflicting top-level node_modules package that .gitignore excludes
// from the selected source, so the source fingerprint is unchanged and no
// reconcile occurs. Without the hook Node would find the host stub at
// /app/src/node_modules BEFORE the dependency image; the hook re-anchors the bare
// import to /app/node_modules, so the real dependency package wins.
func TestIntegrationSourceMountNodeLateHostNodeModulesDoesNotShadow(t *testing.T) {
	cli := testutil.RequireDocker(t)

	dir := t.TempDir()
	// node_modules is excluded from the selected source, so creating it after
	// preparation must not move the fingerprint.
	writeFile(t, dir, ".gitignore", "node_modules/\n")
	writeFile(t, dir, "package.json", `{
  "type": "module",
  "dependencies": {"picocolors": "^1.0.0"}
}`)
	writeFile(t, dir, "pnpm-lock.yaml", nodePnpmLockPicocolors)
	writeFile(t, dir, "index.js", `
import colors from "picocolors";
export function handler(event, context) {
  console.log("late=" + colors.red("V1") + " id=" + event.event_id);
}
`)

	fn := app.App{Name: "src-mount-late-it", Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	fpBefore, err := app.FingerprintApp(dir, fn.Template)
	if err != nil {
		t.Fatalf("fingerprint before prepare: %v", err)
	}

	m, err := newCoordinatedRealManager(t, testutil.DiscardLogger(), nil, WithSourceMount(true))
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = m.Close() }()

	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer cleanupImage(cli, ctx, prepared.Image)
	if prepared.Dependency == "" {
		t.Fatal("expected the Node app to build FROM a dependency image")
	}
	if prepared.Fingerprint != fpBefore {
		t.Fatalf("prepared fingerprint = %q, want the selected-source fingerprint %q", prepared.Fingerprint, fpBefore)
	}
	// Preparation saw no host node_modules, so no mask was emitted: the scenario
	// under test is exactly the unmasked seed.
	if sm, ok := m.sourceMountFor(fn.Name); !ok || len(sm.Masks) != 0 {
		t.Fatalf("recorded mount = %+v (present=%v), want no masks before node_modules exists", sm, ok)
	}

	// Create the conflicting host package AFTER preparation. .gitignore excludes
	// it, so the selected-source fingerprint is unchanged and no reconcile runs;
	// the container is created later against the unmasked mount.
	if err := os.MkdirAll(filepath.Join(dir, "node_modules", "picocolors"), 0o755); err != nil {
		t.Fatalf("mkdir late host node_modules: %v", err)
	}
	writeFile(t, dir, "node_modules/picocolors/package.json", `{"name":"picocolors","version":"9.9.9","main":"index.cjs"}`)
	writeFile(t, dir, "node_modules/picocolors/index.cjs", `module.exports = { red: function () { return "LATE_HOST_MODULE_SHADOW"; } };`)

	fpAfter, err := app.FingerprintApp(dir, fn.Template)
	if err != nil {
		t.Fatalf("fingerprint after late node_modules: %v", err)
	}
	if fpAfter != fpBefore {
		t.Fatalf("creating an ignored node_modules moved the source fingerprint: %q -> %q", fpBefore, fpAfter)
	}

	if _, err := m.Execute(ctx, prepared, "index.handler", []byte(`{"event_id":"1"}`), nil, false); err != nil {
		t.Fatalf("execute: %v", err)
	}
	logs := awaitAppLogsFor(t, ctx, m.cli, fn.Name, "late=", "V1")
	if strings.Contains(logs, "LATE_HOST_MODULE_SHADOW") {
		t.Fatalf("late host node_modules shadowed the dependency image:\n%s", logs)
	}
}

// TestIntegrationSourceMountNodeServiceLateHostNodeModulesDoesNotShadow is the
// end-to-end proof that a mounted Node entrypoint service keeps the dependency
// image authoritative even when a conflicting host node_modules appears AFTER
// preparation. Preparation sees no host node_modules, so the plan emits no
// /app/src/node_modules mask (Docker cannot create one inside the read-only
// source bind). The test then creates a conflicting host package excluded by
// .gitignore, so the source fingerprint is unchanged and no reconcile occurs.
// The service process runs via `node --import /relay/resolve-hook.mjs
// /app/src/app/service.js` (it never runs the invocation bootstrap), and the
// preloaded shared hook re-anchors its bare import to /app/node_modules, so the
// real dependency package wins over the host stub.
func TestIntegrationSourceMountNodeServiceLateHostNodeModulesDoesNotShadow(t *testing.T) {
	cli := testutil.RequireDocker(t)

	dir := t.TempDir()
	// node_modules is excluded from the selected source, so creating it after
	// preparation must not move the fingerprint.
	writeFile(t, dir, ".gitignore", "node_modules/\n")
	writeFile(t, dir, "package.json", `{
  "type": "module",
  "dependencies": {"picocolors": "^1.0.0"}
}`)
	writeFile(t, dir, "pnpm-lock.yaml", nodePnpmLockPicocolors)
	if err := os.MkdirAll(filepath.Join(dir, "app"), 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	writeFile(t, dir, "app/service.js", `
import colors from "picocolors";
process.on("SIGTERM", () => process.exit(0));
console.log("svc-shadow=" + colors.red("V1"));
setInterval(() => {}, 1 << 30);
`)

	appName := "src-mount-svc-shadow-it"
	fn := app.App{Name: appName, Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Fixed app name: start from a clean slate so a container a prior run leaked
	// cannot accumulate.
	isolateAppServiceContainers(t, ctx, cli, appName)

	fpBefore, err := app.FingerprintApp(dir, fn.Template)
	if err != nil {
		t.Fatalf("fingerprint before prepare: %v", err)
	}

	m, err := newCoordinatedRealManager(t, testutil.DiscardLogger(), nil, WithSourceMount(true))
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	// Manager.Close is registered BEFORE the service cleanup so, under t.Cleanup's
	// LIFO order, the app's service containers are stopped/removed while the
	// manager is still open (a closed manager refuses service work) and its
	// images are removed only after no container references them.
	t.Cleanup(func() { _ = m.Close() })
	t.Cleanup(func() { cleanupImagePrefixes(cli, "relay-app-"+appName+":")() })
	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		_, _ = m.RemoveAppServiceContainers(cc, appName)
		if removed, rerr := removeAppServiceContainers(cc, cli, appName); rerr != nil {
			t.Logf("raw service container cleanup for %s: %v (removed %v)", appName, rerr, removed)
		}
	})

	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if prepared.Dependency == "" {
		t.Fatal("expected the Node app to build FROM a dependency image")
	}
	// Preparation saw no host node_modules, so no mask was emitted: the scenario
	// under test is exactly the unmasked seed, which only the preloaded hook can
	// defend.
	if sm, ok := m.sourceMountFor(fn.Name); !ok || len(sm.Masks) != 0 {
		t.Fatalf("recorded mount = %+v (present=%v), want no masks before node_modules exists", sm, ok)
	}

	// Create the conflicting host package AFTER preparation. .gitignore excludes
	// it, so the selected-source fingerprint is unchanged and no reconcile runs.
	if err := os.MkdirAll(filepath.Join(dir, "node_modules", "picocolors"), 0o755); err != nil {
		t.Fatalf("mkdir late host node_modules: %v", err)
	}
	writeFile(t, dir, "node_modules/picocolors/package.json", `{"name":"picocolors","version":"9.9.9","main":"index.cjs"}`)
	writeFile(t, dir, "node_modules/picocolors/index.cjs", `module.exports = { red: function () { return "SVC_HOST_MODULE_SHADOW"; } };`)

	fpAfter, err := app.FingerprintApp(dir, fn.Template)
	if err != nil {
		t.Fatalf("fingerprint after late node_modules: %v", err)
	}
	if fpAfter != fpBefore {
		t.Fatalf("creating an ignored node_modules moved the source fingerprint: %q -> %q", fpBefore, fpAfter)
	}

	tmpl := &app.Template{Runtime: "nodejs24.x"}
	svc := app.Service{Name: "svc", Entrypoint: "app/service.js", Port: 3000}
	resolved, err := m.ResolveServiceImage(ctx, fn.Name, tmpl, svc, prepared.Image)
	if err != nil {
		t.Fatalf("resolve service image: %v", err)
	}
	if resolved.Mount == nil || resolved.Mount.WorkDir != "/app/src" {
		t.Fatalf("resolved mount = %+v, want a /app/src mount with work dir /app/src", resolved.Mount)
	}
	if len(resolved.Entry) != 4 || resolved.Entry[0] != "node" ||
		resolved.Entry[1] != "--import" || resolved.Entry[2] != node.ResolveHookPath ||
		resolved.Entry[3] != "/app/src/app/service.js" {
		t.Fatalf("service entry = %v, want [node --import %s /app/src/app/service.js]", resolved.Entry, node.ResolveHookPath)
	}

	id, err := m.StartService(ctx, ServiceSpec{
		App: appName, Name: svc.Name, SourceRef: svc.Entrypoint,
		Port: svc.Port, Image: resolved.Ref, ImageID: resolved.ID,
		Entry: resolved.Entry, Env: []string{"PORT=3000"},
		SourceMount: resolved.Mount,
	}, 0)
	if err != nil {
		t.Fatalf("start service: %v", err)
	}
	waitForContainerRunning(t, ctx, cli, id)

	const proof = "svc-shadow="
	var logs string
	if !pollUntil(ctx, 30*time.Second, func() bool {
		rc, lerr := cli.ContainerLogs(ctx, id, client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true})
		if lerr != nil {
			t.Fatalf("logs: %v", lerr)
		}
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, rc)
		rc.Close()
		logs = buf.String()
		return strings.Contains(logs, proof)
	}) {
		t.Fatalf("service logs do not show the dependency-resolved output within 30s, got:\n%s", logs)
	}
	if strings.Contains(logs, "SVC_HOST_MODULE_SHADOW") {
		t.Fatalf("late host node_modules shadowed the dependency image in the service:\n%s", logs)
	}
}
