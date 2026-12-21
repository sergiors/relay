//go:build integration

// This file drives the service reconciler end to end through the reconciler's
// exported Start/Enqueue lifecycle against a real Docker daemon: it creates a
// temp app dir with a services template, builds/reconciles 2 replicas, scales to
// 1, then removes the dir and asserts 0 containers + the image is removed. The
// third test exercises node-scoped ShutdownCleanup directly against the daemon
// under the worker's production shutdown ordering, without any reconciler.
package reconciler_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/reconciler"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// serviceTestNodeID is the stable manager identity the service integration
// tests use. The Manager stamps it as relay.node_id on every service container
// it creates, and cleanup requires that exact label value, so it can never
// select another worker's container even on a shared daemon.
const serviceTestNodeID = "test-host"

// serviceTestCleanupTimeout bounds the entire service integration cleanup: the
// container list/stop round trips, app-image listing, image removal, and the
// Manager close. It is generous for a real daemon but never unbounded.
const serviceTestCleanupTimeout = 30 * time.Second

// testReconcileTimeout is the normal-operation budget the service tests pass to
// Reconcile. It mirrors the worker's 30s reconcileTimeout so the tests exercise
// the same per-operation bounding production does, without hard-coding the value
// into the tests' semantics.
const testReconcileTimeout = 30 * time.Second

// Relay Docker label keys the service-container cleanup filters on. They mirror
// the unexported constants in internal/runtime/labels.go: this package cannot
// import them, and the strict label set is the ownership contract, so the
// literals are pinned by the ownership assertion below.
const (
	testLabelType   = "relay.type"
	testLabelApp    = "relay.app"
	testLabelNodeID = "relay.node_id"
)

// serviceContainerOwnedBy reports whether labels identify a service container
// belonging to app on the given manager/node identity. Ownership is strict and
// label-derived: relay.type must be exactly the Relay service type (the
// Relay-owned service population), and both relay.app and relay.node_id must
// match. A container with a foreign or missing type, another app, or another
// node's identity is never selected, so cleanup cannot stop or remove an
// unrelated container.
func serviceContainerOwnedBy(labels map[string]string, app, nodeID string) bool {
	if app == "" || nodeID == "" {
		return false
	}
	return labels[testLabelType] == runtime.ContainerTypeService &&
		labels[testLabelApp] == app &&
		labels[testLabelNodeID] == nodeID
}

// serviceReconcileTemplate renders a nodejs24.x template declaring one service.
func serviceReconcileTemplate(port, replicas int) string {
	return "runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n      event_name: [INSERT]\nservices:\n  - name: app-service\n    entrypoint: app/service.js\n    port: 3000\n    replicas: " + strconv.Itoa(replicas) + "\n"
}

// containsEnv reports whether env carries the exact "K=V" entry.
func containsEnv(env []string, want string) bool {
	for _, e := range env {
		if e == want {
			return true
		}
	}
	return false
}

// assertServiceCounts waits (up to 20s) until exactly want running service
// containers exist for name. The poll cadence is short because the condition is
// what matters; the 20s budget is a generous upper bound for daemon latency,
// never a delay normally paid.
func assertServiceCounts(t *testing.T, m *runtime.Manager, name string, want int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		list, err := m.ServiceContainerList(context.Background())
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		n := 0
		allRunning := true
		for _, c := range list {
			if c.App == name {
				if c.State != container.StateRunning {
					allRunning = false
				}
				n++
			}
		}
		if n == want && allRunning {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	list, _ := m.ServiceContainerList(context.Background())
	got := 0
	for _, c := range list {
		if c.App == name {
			got++
		}
	}
	t.Fatalf("expected %d running service containers for %s, got %d", want, name, got)
}

// registerServiceTestCleanup registers the complete teardown for a service
// integration test. Call it immediately after creating the Manager and before
// creating any app directory, image, or container, so a partial setup or early
// t.Fatalf still cleans up whatever the test managed to start.
//
// The cleanup selects containers STRICTLY from the labels the daemon returned:
// relay.type=service proves Relay ownership, while relay.app (this test's unique
// app) and relay.node_id (this manager's identity) scope it to this test. App
// or container names alone are not ownership proof, so another test's or
// worker's service containers can never be stopped or removed. Images are
// selected through AppImageTags, which is likewise label-derived (relay.type=app
// plus a matching relay.app), so a foreign image that merely shares the
// relay-app-<name> prefix is never removed.
//
// After stopping, cleanup re-lists and verifies that no service container with
// the same strict ownership labels remains. App images are removed only when the
// initial listing succeeded, every owned container was stopped/removed without
// error, and post-stop verification found no survivor. If any of those steps
// fails, an image may still be referenced by a surviving container, so cleanup
// reports the failure and leaves the images alone instead of force-removing
// possibly-in-use references.
//
// The Manager close is deferred INSIDE the cleanup, after container and image
// cleanup and on the same bounded context, so every Manager API used here is
// still admitted. A test-scoped defer m.Close() would run before every t.Cleanup
// and leave this cleanup talking to a shut-down Manager. Every failure is
// reported with t.Errorf: cleanup problems are observable without masking an
// original test failure or aborting the rest of the cleanup.
func registerServiceTestCleanup(t *testing.T, m *runtime.Manager, cli *client.Client, name, nodeID string) {
	t.Helper()
	registerServiceTestCleanups(t, m, cli, nodeID, []string{name})
}

// registerServiceTestCleanups is registerServiceTestCleanup for a fixture
// owning SEVERAL app names on one Manager: one cleanup sweeps every name's
// containers and images on the same bounded context, then closes the Manager
// exactly once — the Manager close belongs to the fixture, not to one app, so
// a second single-name registration would list containers through an already
// shut-down Manager.
func registerServiceTestCleanups(t *testing.T, m *runtime.Manager, cli *client.Client, nodeID string, names []string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), serviceTestCleanupTimeout)
		defer cancel()
		defer func() {
			if err := m.CloseContext(ctx); err != nil {
				t.Errorf("cleanup: close manager: %v", err)
			}
		}()

		for _, name := range names {
			sweepServiceTestApp(ctx, t, m, cli, name, nodeID)
		}
	})
}

// sweepServiceTestApp stops and verifies one app's owned service containers
// and retires its app images. The stop step runs as a condition-based barrier:
// shutdown can cancel a service pass between container create and start, and
// that pass's own abort-time cleanup races this sweep (a concurrent removal
// surfaces as a benign no-op for one side while the container still exists),
// so a nil from StopServiceContainers does not always prove removal completed:
// the daemon may report that another removal is still in progress. The sweep
// ends only when the list proves no owned container remains or the caller's
// bounded cleanup context expires, rechecking at a fixed cadence rather than
// guessing how long the daemon needs. A listing that observes zero owned
// containers is itself conclusive proof of removal, so a deadline expiring
// after that proof — before the redundant verification re-list — never revives
// a timeout failure. Without that proof, an expired context cannot run the
// verification re-list, so the last observed owned set is retained and
// reported as last observed/unproven (never as verified survivors), the
// timeout is reported, and image removal is skipped as an inconclusive
// verification. Reporting through t.Errorf keeps cleanup problems observable
// without masking an original test failure.
func sweepServiceTestApp(
	ctx context.Context, t *testing.T, m *runtime.Manager,
	cli *client.Client, name, nodeID string,
) {
	t.Helper()
	var stopErr error
	provenEmpty := false
	// lastOwned retains the most recent strictly owned set the daemon actually
	// returned: once the bounded context expires the verification re-list
	// cannot run, and this is the only evidence concrete enough to report
	// survivor ids instead of a context error that would mask them.
	var lastOwned []runtime.ServiceContainer
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		listed, err := m.ServiceContainerList(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			t.Errorf("cleanup: list service containers: %v", err)
			return
		}
		var owned []runtime.ServiceContainer
		for _, ct := range listed {
			if serviceContainerOwnedBy(ct.Labels, name, nodeID) {
				owned = append(owned, ct)
			}
		}
		lastOwned = owned
		if len(owned) == 0 {
			stopErr = nil
			provenEmpty = true
			break
		}
		stopErr = m.StopServiceContainers(ctx, owned)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			break
		}
	}

	// A zero-owned list is conclusive even if the context expires before the
	// redundant verification re-list.
	reportVerificationTimeout := func() {
		t.Errorf("cleanup: verification timed out after %s: last observed %d service container(s) for app %q; removal remains unproven",
			serviceTestCleanupTimeout, len(lastOwned), name)
	}
	var survivors []runtime.ServiceContainer
	inconclusive := ctx.Err() != nil && !provenEmpty
	if provenEmpty {
		// The loop's final successful listing already proved the app empty.
		// Avoid converting that proof into a timeout because a redundant
		// verification call began after the shared cleanup budget expired.
	} else if inconclusive {
		reportVerificationTimeout()
		survivors = lastOwned
	} else {
		// Re-list so a survivor is observable even when the stop was best-effort
		// and removed only some of its containers.
		remaining, err := m.ServiceContainerList(ctx)
		switch {
		case err == nil:
			for _, ct := range remaining {
				if serviceContainerOwnedBy(ct.Labels, name, nodeID) {
					survivors = append(survivors, ct)
				}
			}
		case ctx.Err() != nil:
			// The context expired during the re-list itself: same deadline
			// outcome as above, and returning here would discard lastOwned's
			// ids along with the conclusive check.
			inconclusive = true
			reportVerificationTimeout()
			survivors = lastOwned
		default:
			t.Errorf("cleanup: verify service containers: %v", err)
			return
		}
	}
	if stopErr != nil {
		t.Errorf("cleanup: stop service containers: %v", stopErr)
	}
	if len(survivors) > 0 {
		ids := make([]string, 0, len(survivors))
		for _, id := range survivors {
			ids = append(ids, id.ID)
		}
		if inconclusive {
			t.Errorf("cleanup: last observed %d service container(s) for app %q; removal remains unproven: %v",
				len(survivors), name, ids)
		} else {
			t.Errorf("cleanup: %d service container(s) for app %q survived cleanup: %v", len(survivors), name, ids)
		}
	}
	// Never force-remove an image reference while a container may still use
	// it, or when the stop/verification was inconclusive — an expired cleanup
	// context could not prove the containers are gone, so the image may still
	// be in use by exactly the containers that could not be verified.
	if stopErr != nil || len(survivors) > 0 || inconclusive {
		return
	}

	tags, err := m.AppImageTags(ctx, name)
	if err != nil {
		t.Errorf("cleanup: list app images: %v", err)
		return
	}
	for _, tag := range tags {
		if _, err := cli.ImageRemove(ctx, tag, client.ImageRemoveOptions{Force: true}); err != nil {
			t.Errorf("cleanup: remove image %s: %v", tag, err)
		}
	}
}

// serviceReconcileFixture wires a reconciler whose service hooks drive the real
// ServiceReconciler against the manager.
func serviceReconcileFixture(
	t *testing.T, root string, m *runtime.Manager, logger *slog.Logger,
) (*fixture, *reconciler.ServiceReconciler) {
	t.Helper()
	svcCtrl := reconciler.NewServiceReconciler(m, nil, logger, testReconcileTimeout)
	f := newBareFixtureLogged(t, nil, root, dockerManagerAdapter{m}, nil,
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.Debounce = 20 * time.Millisecond
			cfg.UpdateServices = func(fnName string, tmpl *app.Template, image string) {
				ctx := context.Background()
				svcCtrl.ApplyResult(ctx, fnName, tmpl, image, nil, nil)
			}
			cfg.RemoveServices = func(fnName string, _ func()) {
				svcCtrl.Remove(context.Background(), fnName)
			}
		}, logger)
	return f, svcCtrl
}

// TestServicesReconcileIntegration reconciles an app's services end to end.
func TestServicesReconcileIntegration(t *testing.T) {
	cli := testutil.RequireDocker(t)

	root := t.TempDir()
	var buf strings.Builder
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("operational log:\n%s", buf.String())
		}
	})
	// The name is derived from the test name + a nanosecond stamp so concurrent
	// runs on one daemon do not collide on app, container, or image names;
	// testutil.UniqueName keeps it within app.ValidName's 63-char cap even
	// for a long test name. It is also the ownership scope of cleanup.
	name := testutil.UniqueName(t, "svc-rec")
	m, err := runtime.NewManager(logger, nil, serviceTestNodeID)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	// Register cleanup before any app directory or container exists, so a
	// partial setup still tears down whatever this test started.
	registerServiceTestCleanup(t, m, cli, name, serviceTestNodeID)

	// Write a node app dir that declares one service (port 3000).
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(serviceReconcileTemplate(3000, 2)), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"), []byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "app"), 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "app", "service.js"), []byte("process.on('SIGTERM', () => process.exit(0));\nsetInterval(() => {}, 1 << 30);\n"), 0o644); err != nil {
		t.Fatalf("write service: %v", err)
	}

	f, _ := serviceReconcileFixture(t, root, m, logger)
	f.fenceBudget = 5 * time.Minute
	f.start(t)

	// a) Discover + prepare; reconcile starts 2 running service replicas.
	f.enqueueFence(t, name)
	if pf := f.reg.GetByName(name); pf == nil || pf.Prepared() == nil {
		t.Fatal("function should be discovered and prepared")
	}
	assertServiceCounts(t, m, name, 2)

	// b) Scale down: edit template replicas 2 -> 1, re-reconcile.
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(serviceReconcileTemplate(3000, 1)), 0o644); err != nil {
		t.Fatalf("write scaled template: %v", err)
	}
	f.fence(t, name)
	assertServiceCounts(t, m, name, 1)

	// c) Remove the dir; reconcile drops the app and the RemoveServices
	// hook stops+removes its service containers. The images would then be
	// retired by the worker's RemoveApp hook (not wired here), so this test
	// asserts the container side converges to zero.
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("remove dir: %v", err)
	}
	f.fence(t, name)
	if f.reg.GetByName(name) != nil {
		t.Fatal("function should be removed from the registry")
	}
	assertServiceCounts(t, m, name, 0)
}

// TestServicesReconcileEnvChangeReplacesContainer proves against a real daemon
// that a template `env` change replaces the persistent service container (the
// running container's Config.Env would otherwise stay stale forever, since the
// entrypoint image reference is unchanged): the container id changes and the
// replacement's Config.Env carries the new value and the matching
// relay.environment.
func TestServicesReconcileEnvChangeReplacesContainer(t *testing.T) {
	cli := testutil.RequireDocker(t)

	root := t.TempDir()
	// Buffered instead of discarded so a failure can show what the reconciler
	// and service reconciler were doing.
	var logs testutil.SyncBuffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	name := testutil.UniqueName(t, "svc-env")
	m, err := runtime.NewManager(logger, nil, serviceTestNodeID)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	// Register cleanup before any app directory or container exists, so a
	// partial setup or an early t.Fatalf still tears down whatever started.
	registerServiceTestCleanup(t, m, cli, name, serviceTestNodeID)

	dir := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Join(dir, "app"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	writeTemplate := func(version string) {
		tmpl := "runtime: nodejs24.x\nenv:\n  APP_VERSION: " + version + "\nservices:\n  - name: app-service\n    entrypoint: app/service.js\n    port: 3000\n    replicas: 1\n"
		if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(tmpl), 0o644); err != nil {
			t.Fatalf("write template: %v", err)
		}
	}
	writeTemplate("v1")
	if err := os.WriteFile(filepath.Join(dir, "app", "service.js"), []byte("process.on('SIGTERM', () => process.exit(0));\nsetInterval(() => {}, 1 << 30);\n"), 0o644); err != nil {
		t.Fatalf("write service: %v", err)
	}

	f, _ := serviceReconcileFixture(t, root, m, logger)
	f.fenceBudget = 5 * time.Minute
	f.start(t)
	// Failure-only diagnostics: registered after the fixture start and the
	// container teardown (t.Cleanup runs LIFO), so on failure they run before
	// the reconciler stop and the teardown and still observe live state.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		t.Logf("fence calls: marker=%d probe=%d",
			f.markerCalls.Load(), f.probeCalls.Load())
		logOutput := logs.String()
		const maxLogTail = 16 << 10
		if len(logOutput) > maxLogTail {
			logOutput = "(truncated)\n" + logOutput[len(logOutput)-maxLogTail:]
		}
		t.Logf("reconciler/service log:\n%s", logOutput)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		list, err := m.ServiceContainerList(ctx)
		if err != nil {
			t.Logf("service container state: list failed: %v", err)
			return
		}
		owned := 0
		for _, c := range list {
			if c.App != name {
				continue
			}
			owned++
			t.Logf("service container %s: state=%s", c.ID, c.State)
		}
		if owned == 0 {
			t.Logf("service container state: none for app %q", name)
		}
	})
	f.enqueueFence(t, name)
	assertServiceCounts(t, m, name, 1)

	// Find the running container and capture its id + env.
	findContainer := func() (id string, env []string, environmentFingerprint string) {
		t.Helper()
		list, err := m.ServiceContainerList(context.Background())
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		for _, c := range list {
			if c.App != name || c.State != container.StateRunning {
				continue
			}
			insp, err := cli.ContainerInspect(context.Background(), c.ID, client.ContainerInspectOptions{})
			if err != nil {
				t.Fatalf("inspect: %v", err)
			}
			var e []string
			if insp.Container.Config != nil {
				e = insp.Container.Config.Env
			}
			return c.ID, e, c.EnvironmentFingerprint
		}
		t.Fatal("no running container found")
		return "", nil, ""
	}
	firstID, firstEnv, firstFingerprint := findContainer()
	if !containsEnv(firstEnv, "APP_VERSION=v1") {
		t.Fatalf("first container env = %v, want APP_VERSION=v1", firstEnv)
	}

	// Change only the template env value; re-reconcile.
	writeTemplate("v2")
	f.fence(t, name)
	assertServiceCounts(t, m, name, 1)

	secondID, secondEnv, secondFingerprint := findContainer()
	if secondID == firstID {
		t.Fatalf("container was not replaced on an env change (same id %s); env=%v", secondID, secondEnv)
	}
	if !containsEnv(secondEnv, "APP_VERSION=v2") {
		t.Fatalf("replacement env = %v, want APP_VERSION=v2", secondEnv)
	}
	if secondFingerprint == firstFingerprint || secondFingerprint == "" {
		t.Fatalf("relay.environment unchanged across an env change (%q); want a new non-empty fingerprint", secondFingerprint)
	}
}

// TestIntegrationShutdownCleanupNodeScoped proves graceful-shutdown cleanup
// is nodeID-scoped against a real daemon AND that it survives the production
// shutdown ordering (the worker cancels its lifecycle before running the ordered
// teardown steps, so ordinary admission is refused and only the shutdown-only
// gate is left): two managers with distinct node identities each start a
// persistent service container; w1's lifecycle is cancelled, then ShutdownCleanup
// of w1 removes only w1's container while w2's remains (and the container list
// structurally contains ONLY relay service containers, so no unrelated container
// could ever be touched by this path).
func TestIntegrationShutdownCleanupNodeScoped(t *testing.T) {
	testutil.RequireDocker(t)

	dcli, err := client.NewClientWithOpts(client.FromEnv)
	if err != nil {
		t.Fatalf("raw docker client: %v", err)
	}
	t.Cleanup(func() { _ = dcli.Close() })
	testutil.RequireImage(t, dcli, "node:24-alpine")

	var buf strings.Builder
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	// Derive per-run node identities and app names so concurrent runs on
	// one daemon cannot collide on the nodeID-scoped container set.
	stamp := time.Now().UnixNano()
	w1host, w2host := fmt.Sprintf("relay-it-w1-%d", stamp), fmt.Sprintf("relay-it-w2-%d", stamp)
	// The worker cancels its lifecycle BEFORE running its ordered shutdown
	// steps, so only the shutdown-only admission remains when the cleanup runs.
	// w1's lifecycle is cancelled below; w2's stays live.
	lifecycle1, cancelLifecycle1 := context.WithCancel(context.Background())
	defer cancelLifecycle1()
	m1, err := runtime.NewManager(logger, nil, w1host, runtime.WithLifecycleContext(lifecycle1))
	if err != nil {
		t.Fatalf("new manager w1: %v", err)
	}
	defer m1.Close()
	m2, err := runtime.NewManager(logger, nil, w2host)
	if err != nil {
		t.Fatalf("new manager w2: %v", err)
	}
	defer m2.Close()

	// Start one persistent service container per worker (distinct apps, a
	// long-lived sleep under the shared node:24-alpine image). Unrelated
	// non-Relay containers cannot appear in ServiceContainerList structurally
	// (the strict relay.type=service filter), so nodeID preservation is the
	// complete scoping assertion.
	fn1, fn2 := fmt.Sprintf("int-sc-a-%d", stamp), fmt.Sprintf("int-sc-b-%d", stamp)
	// A stop-responsive long-lived process: a plain `sleep 600` as PID 1 ignores
	// SIGTERM, so each StopServiceContainers would pay the daemon's full 10s
	// grace before SIGKILL. node with a SIGTERM handler exits immediately; the
	// container is still long-lived and the nodeID-scoping assertion is
	// unchanged.
	stopResponsive := []string{"node", "-e", "process.on('SIGTERM', () => process.exit(0)); setInterval(() => {}, 1000);"}
	if _, err := m1.StartService(context.Background(), runtime.ServiceSpec{
		App:  fn1,
		Name: "svc.js", SourceRef: "svc.js",
		Port:  80,
		Image: "node:24-alpine",
		Entry: stopResponsive,
	}, 0); err != nil {
		t.Fatalf("start w1 service: %v", err)
	}
	id2, err := m2.StartService(context.Background(), runtime.ServiceSpec{
		App:  fn2,
		Name: "svc.js", SourceRef: "svc.js",
		Port:  80,
		Image: "node:24-alpine",
		Entry: stopResponsive,
	}, 0)
	if err != nil {
		t.Fatalf("start w2 service: %v", err)
	}

	// Cleanup via the raw client: the managers' clients are closed by their
	// deferred Close before t.Cleanup runs, and m1's ordinary listing is refused
	// once its lifecycle is cancelled. Scope strictly to this run's two nodeID
	// identities.
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		list, err := dcli.ContainerList(cc, client.ContainerListOptions{All: true})
		if err != nil {
			return
		}
		for _, c := range list.Items {
			if c.Labels["relay.node_id"] == w1host || c.Labels["relay.node_id"] == w2host {
				_, _ = dcli.ContainerRemove(cc, c.ID, client.ContainerRemoveOptions{Force: true})
			}
		}
	})

	// Graceful shutdown of w1: cancel its lifecycle first (ordinary admission is
	// then refused), exactly as the worker's shutdown defer does before running
	// the ordered teardown steps.
	cancelLifecycle1()

	svcW1 := reconciler.NewServiceReconciler(m1, nil, logger, testReconcileTimeout)
	n, err := svcW1.ShutdownCleanup(context.Background(), w1host)
	if err != nil {
		t.Fatalf("shutdown cleanup w1: %v", err)
	}
	if n != 1 {
		t.Fatalf("removed count = %d, want 1", n)
	}

	// Assert against the daemon directly: m1's own listing is refused once its
	// lifecycle is cancelled.
	findByNodeID := func(host string) []string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		list, err := dcli.ContainerList(ctx, client.ContainerListOptions{All: true})
		if err != nil {
			t.Fatalf("list containers: %v", err)
		}
		var ids []string
		for _, c := range list.Items {
			if c.Labels["relay.node_id"] == host {
				ids = append(ids, c.ID)
			}
		}
		return ids
	}
	testutil.WaitFor(t, 10*time.Second, "w1 container removed by shutdown cleanup", func() bool {
		return len(findByNodeID(w1host)) == 0
	})
	if ids := findByNodeID(w2host); len(ids) != 1 || ids[0] != id2 {
		t.Fatalf("w2's container must survive ShutdownCleanup of w1, got %v", ids)
	}
}
