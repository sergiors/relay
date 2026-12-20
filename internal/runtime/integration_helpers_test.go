//go:build integration || e2e

// Shared helpers for the Docker integration suite (client/manager construction,
// image/container listing, cleanup, bounded polling, hardened HostConfig
// assertions). They require a real daemon reachable via client.FromEnv.
package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"relay/internal/state"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// newTestExecutionNetwork creates a DEDICATED user-defined bridge network for
// one integration manager and returns its name. Tests act as the operator that
// owns the worker-global NETWORKS set in production: NETWORKS is OPTIONAL
// application connectivity, separate from the always-present internal control
// network (relay-control-<NODE_ID>, provisioned by EnsureControlNetwork in the
// helpers below — never by this function). The network carries a relay.test
// label (never the execution-control role, which the workload guard rejects)
// and no ports are published.
//
// Each network belongs to exactly one test: its removal is registered FIRST so
// it runs LAST (t.Cleanup is LIFO) — after the manager cleanup that discards
// attached containers — and parallel tests can never remove a network still in
// use because they never share one. A removal failure is logged, not fatal:
// cleanup must not fail a passing test, and an orphaned empty bridge network is
// reported for the operator instead.
func newTestExecutionNetwork(t *testing.T) string {
	t.Helper()
	cli, err := client.NewClientWithOpts(client.FromEnv)
	if err != nil {
		t.Fatalf("docker client for test network: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	name := fmt.Sprintf("relay-test-exec-%08x", rand.Uint32())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := cli.NetworkCreate(ctx, name, client.NetworkCreateOptions{
		Driver: "bridge",
		Labels: map[string]string{"relay.test": "execution"},
	}); err != nil {
		t.Fatalf("create test execution network %s: %v", name, err)
	}
	// Registered after the client cleanup above, so LIFO runs this FIRST while
	// the client is still open; the manager cleanup (registered by the caller
	// after this function returns) runs before both, removing attached
	// containers before the network.
	t.Cleanup(func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer rcancel()
		if _, err := cli.NetworkRemove(rctx, name, client.NetworkRemoveOptions{}); err != nil {
			t.Logf("cleanup: remove test execution network %s: %v", name, err)
		}
	})
	return name
}

// newManager returns a Manager wired to a logger that writes into the returned
// buffer, capturing Relay operational logs for assertions. The manager owns
// nodeID "test-host" so container-ownership tests are deterministic. Close is
// registered as cleanup: Manager.Close discards the per-app reused
// execution containers it may have started.
//
// The manager is constructed with an explicit State-backed dependency-image
// coordinator over a fresh schema on TEST_DATABASE_URI, mirroring production
// wiring: real integration tests share one Docker daemon with other tests,
// other packages, and possibly a live worker, so their dep-bearing Prepare and
// dependency GC must coordinate through the SAME database those processes use.
// A Postgres at TEST_DATABASE_URI is therefore required like the state
// integration suite; a missing database fails here rather than silently
// running an uncoordinated manager.
//
// The manager also joins a dedicated per-test execution network via
// WithNetworks (see newTestExecutionNetwork) for OPTIONAL application
// connectivity, and provisions this node's persistent internal control network
// through EnsureControlNetwork — the same call the worker startup preflight
// makes, before which no execution container may be created. The control
// network (relay-control-test-host) is shared and persistent across tests and
// runs, exactly like production; it is never removed here. On a host-run Linux
// test process the direct-route proof holds (the Docker bridge lives in this
// namespace); on Docker Desktop the bridge lives in the VM, so provisioning —
// and therefore every execution test — fails closed with the documented
// guidance. Handler stdout/stderr are native Docker logs (never
// Relay-forwarded), so handler-output assertions read the container's logs, not
// this operational log buffer. The logger level is nevertheless kept at DEBUG
// here so the operational-line assertions these tests make are unaffected.
func newManager(t *testing.T) (*Manager, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	l := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	dsn := testutil.NewStateDSN(t)
	coord := stateDepCoordinator{st: testutil.OpenState(t, dsn)}
	network := newTestExecutionNetwork(t)
	m, err := NewManager(l, nil, "test-host",
		WithNetworks([]string{network}),
		WithDependencyImageCoordinator(coord),
	)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	ensureControlNetwork(t, m)
	// Registered after the network/client cleanups, so it runs BEFORE them:
	// Close discards attached containers first, then the network is removable.
	t.Cleanup(func() { _ = m.Close() })
	return m, &buf
}

// ensureControlNetwork provisions (or reuses) the manager's node control
// network exactly like the worker preflight does, failing the test with the
// actionable error when the topology cannot prove a route (see the host-run
// constraint documented on newManager).
func ensureControlNetwork(t *testing.T, m *Manager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := m.EnsureControlNetwork(ctx); err != nil {
		t.Fatalf("ensure control network: %v", err)
	}
}

// cleanupImage removes an image, best-effort.
func cleanupImage(cli *client.Client, ctx context.Context, ref string) {
	_, _ = cli.ImageRemove(ctx, ref, client.ImageRemoveOptions{Force: true})
}

// findContainerByLabel scans All containers for one carrying the exact
// relay.<key>=<value> label, returning its ID or "". It is a client-side filter
// matching the sweep's own ownership predicate.
func findContainerByLabel(ctx context.Context, cli *client.Client, key, value string) string {
	list, err := cli.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return ""
	}
	for _, c := range list.Items {
		if c.Labels[key] == value {
			return c.ID
		}
	}
	return ""
}

// countContainersByLabel counts All containers carrying the exact
// relay.<key>=<value> label. It complements findContainerByLabel for
// pool-size assertions (at most one container per app before Phase 2,
// up to the app's concurrency now).
func countContainersByLabel(ctx context.Context, cli *client.Client, key, value string) int {
	list, err := cli.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return 0
	}
	n := 0
	for _, c := range list.Items {
		if c.Labels[key] == value {
			n++
		}
	}
	return n
}

// waitForContainersCount polls until exactly want running-or-exited containers
// carry the given label pair, or the deadline passes.
func waitForContainersCount(ctx context.Context, cli *client.Client, key, value string, want int) bool {
	return pollUntil(ctx, 15*time.Second, func() bool {
		return countContainersByLabel(ctx, cli, key, value) == want
	})
}

// listAppServiceContainers returns every persistent Relay service container
// (relay.type=service) whose relay.app label is exactly appName, read straight
// from the RAW Docker client. It deliberately does not go through
// Manager.ServiceContainerList: a container leaked by a prior run outlives its
// Manager, and a closed Manager refuses service work, which is exactly the state
// a leaked container's owner is left in. The summaries carry the id, image,
// state, and full label set used by the scoped cleanup and the failure
// diagnostics below. A container-list failure is RETURNED, never flattened into
// an empty result: "no matching container" is a meaningful assertion outcome
// here, so an unreadable daemon must not masquerade as one.
func listAppServiceContainers(ctx context.Context, cli *client.Client, appName string) ([]container.Summary, error) {
	list, err := cli.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return nil, fmt.Errorf("list containers for %s: %w", appName, err)
	}
	var out []container.Summary
	for _, c := range list.Items {
		if isServiceContainer(c.Labels) && c.Labels[labelApp] == appName {
			out = append(out, c)
		}
	}
	return out, nil
}

// describeAppServiceContainers renders every service container for the named app
// as a leading-newline-prefixed multi-line diagnostic (id, image, image id,
// state, and the full label set), " (none)" when there are none, or the
// container-list error when the daemon could not be read. It lists ALL of the
// app's service containers, not merely the service identity an assertion filters
// on, so an unexpected extra service name is still visible in the failure
// output.
func describeAppServiceContainers(ctx context.Context, cli *client.Client, appName string) string {
	containers, err := listAppServiceContainers(ctx, cli, appName)
	if err != nil {
		return fmt.Sprintf(" (list error: %v)", err)
	}
	if len(containers) == 0 {
		return " (none)"
	}
	var b strings.Builder
	for _, c := range containers {
		fmt.Fprintf(&b, "\n  id=%s image=%s image_id=%s state=%s labels=%v",
			c.ID, c.Image, c.ImageID, c.State, c.Labels)
	}
	return b.String()
}

// countAppServiceContainers counts the service containers for one service
// identity: relay.type=service AND relay.app=appName AND relay.service=name. It
// reports a container-list failure as an error so a caller never mistakes an
// unreadable daemon for a zero count. Scoping to the service population (rather
// than every container carrying relay.app) is what makes a rerun deterministic,
// while still counting a leaked OR genuinely duplicated container for THIS
// identity: an assertion still fails on a third replica of the same service, it
// just ignores unrelated event/schedule containers that share the app label.
func countAppServiceContainers(ctx context.Context, cli *client.Client, appName, serviceName string) (int, error) {
	containers, err := listAppServiceContainers(ctx, cli, appName)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, c := range containers {
		if c.Labels[labelService] == serviceName {
			n++
		}
	}
	return n, nil
}

// waitForAppServiceContainersCount polls until exactly want service containers
// for the given app/service identity exist, or the deadline passes. A
// container-list failure never satisfies the wait — not even want == 0 — so a
// broken daemon cannot make an "expect none" assertion pass.
func waitForAppServiceContainersCount(ctx context.Context, cli *client.Client, appName, serviceName string, want int) bool {
	return pollUntil(ctx, 15*time.Second, func() bool {
		n, err := countAppServiceContainers(ctx, cli, appName, serviceName)
		return err == nil && n == want
	})
}

// appServiceContainersDiagnostic renders the current service-container state for
// an assertion failure message: the count for the given service identity plus a
// per-container listing, or the container-list error (never a bare zero) when
// the daemon could not be read.
func appServiceContainersDiagnostic(ctx context.Context, cli *client.Client, appName, serviceName string) string {
	n, err := countAppServiceContainers(ctx, cli, appName, serviceName)
	if err != nil {
		return fmt.Sprintf("unknown (list error: %v)", err)
	}
	return fmt.Sprintf("%d%s", n, describeAppServiceContainers(ctx, cli, appName))
}

// removeAppServiceContainers force-removes every service container for the named
// app through the RAW Docker client, returning the ids it removed and the first
// failure (if any). It is manager-independent, so it is safe BOTH before a
// scenario (isolating a fixed app name from containers a prior run leaked) and
// from t.Cleanup, including after Manager.Close. Removals are best-effort: a
// failure on one container does not stop the others, and because cleanup must
// never fail a test the caller logs the returned error rather than calling
// t.Fatal. A container-list failure removes nothing and is returned, so a
// cleanup can report that it could not even discover the containers.
func removeAppServiceContainers(ctx context.Context, cli *client.Client, appName string) ([]string, error) {
	containers, err := listAppServiceContainers(ctx, cli, appName)
	if err != nil {
		return nil, err
	}
	var removed []string
	var firstErr error
	for _, c := range containers {
		if c.State == container.StateRunning {
			timeout := 10
			if _, err := cli.ContainerStop(ctx, c.ID, client.ContainerStopOptions{Timeout: &timeout}); err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("stop service container %s: %w", c.ID, err)
				}
				continue
			}
		}
		if err := removeContainerContext(ctx, cli, c.ID); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("remove service container %s: %w", c.ID, err)
			}
			continue
		}
		removed = append(removed, c.ID)
	}
	return removed, firstErr
}

// isolateAppServiceContainers removes this test app's stale service containers
// before a scenario, failing the test when they cannot be listed or removed. A
// fixed app name plus whole-daemon container queries makes a leak from a killed
// prior run (cleanup never ran) or from a run whose cleanup raced Manager.Close
// (a closed Manager refuses service work) visible as a phantom extra container;
// this makes every run start clean.
func isolateAppServiceContainers(t *testing.T, ctx context.Context, cli *client.Client, appName string) {
	t.Helper()
	removed, err := removeAppServiceContainers(ctx, cli, appName)
	if err != nil {
		t.Fatalf("remove stale service containers before scenario: %v", err)
	}
	if len(removed) > 0 {
		t.Logf("removed %d stale service container(s) for %s before scenario: %v", len(removed), appName, removed)
	}
}

// waitForContainerGone polls until no running-or-exited container carries the
// given label pair, or the deadline passes. AutoRemove removes the container on
// exit asynchronously: ContainerWait delivers the exit code the moment the
// process stops, but the daemon's removal completes a beat later, so callers
// must await removal rather than assert it at the instant Execute returns.
// It returns true once the container is gone.
func waitForContainerGone(ctx context.Context, cli *client.Client, key, value string) bool {
	return pollUntil(ctx, 10*time.Second, func() bool {
		return findContainerByLabel(ctx, cli, key, value) == ""
	})
}

// waitForContainerByLabel polls until a (running) container carries the exact
// relay.<key>=<value> label, returning its ID or "". The reuse container stays
// running between invocations, so polling is only needed to bridge the start
// gap.
func waitForContainerByLabel(ctx context.Context, cli *client.Client, key, value string) string {
	var id string
	pollUntil(ctx, 15*time.Second, func() bool {
		id = findContainerByLabel(ctx, cli, key, value)
		return id != ""
	})
	return id
}

// waitForContainerRunning polls until the container with the given id reports
// State.Running, or fails the test after a bounded wait.
func waitForContainerRunning(t *testing.T, ctx context.Context, cli *client.Client, id string) {
	t.Helper()
	if !pollUntil(ctx, 30*time.Second, func() bool {
		insp, err := cli.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
		return err == nil && insp.Container.State != nil && insp.Container.State.Running
	}) {
		t.Fatalf("container %s did not reach State.Running within 30s", id)
	}
}

// assertHardenedHostConfig checks the daemon-applied HostConfig against the
// hardenedHostConfig security baseline. It is the shared assertion for the
// invocation-container hardening test and the service-container lifecycle test.
func assertHardenedHostConfig(t *testing.T, hc *container.HostConfig) {
	t.Helper()
	if hc == nil {
		t.Fatal("inspect returned nil HostConfig")
	}
	if hc.Memory != 128<<20 {
		t.Errorf("memory limit = %d, want %d", hc.Memory, 128<<20)
	}
	if hc.NanoCPUs != 1_000_000_000 {
		t.Errorf("nano cpus = %d, want %d", hc.NanoCPUs, 1_000_000_000)
	}
	if hc.PidsLimit == nil || *hc.PidsLimit != 128 {
		t.Errorf("pids limit = %v, want 128", hc.PidsLimit)
	}
	if len(hc.CapDrop) != 1 || hc.CapDrop[0] != "ALL" {
		t.Errorf("cap drop = %v, want [ALL]", hc.CapDrop)
	}
	if !hc.ReadonlyRootfs {
		t.Error("expected read-only rootfs")
	}
	assertBaselineTmpVolume(t, hc.Mounts)
	if len(hc.Tmpfs) != 0 {
		t.Errorf("HostConfig.Tmpfs = %v, want none", hc.Tmpfs)
	}
	// A service may add only NET_BIND_SERVICE for a privileged declared port.
	// Docker's inspect normalizes the capability to its CAP_ form.
	for _, capability := range hc.CapAdd {
		if !isLowPortCapability(capability) {
			t.Errorf("unexpected added capability %q", capability)
		}
	}
	if hc.Privileged {
		t.Error("expected Privileged false")
	}
	if hc.PidMode != "" && hc.PidMode != "private" {
		t.Errorf("pid mode = %q, want the private default", hc.PidMode)
	}
	if hc.IpcMode != "" && hc.IpcMode != "private" {
		t.Errorf("ipc mode = %q, want the private default", hc.IpcMode)
	}
	if hc.NetworkMode == "host" || strings.HasPrefix(string(hc.NetworkMode), "container:") {
		t.Errorf("network mode = %q, want an isolated workload network", hc.NetworkMode)
	}
	if !hasSecurityOpt(hc.SecurityOpt, noNewPrivileges) {
		t.Errorf("security opts = %v, want %s", hc.SecurityOpt, noNewPrivileges)
	}
	for _, opt := range hc.SecurityOpt {
		if opt != noNewPrivileges {
			t.Errorf("unexpected security opt %q (the default seccomp profile must be preserved)", opt)
		}
	}
	if len(hc.Binds) != 0 {
		t.Errorf("expected no host binds, got %v", hc.Binds)
	}
	if len(hc.VolumesFrom) != 0 {
		t.Errorf("expected no volumes-from, got %v", hc.VolumesFrom)
	}
	if len(hc.Devices) != 0 || len(hc.DeviceRequests) != 0 {
		t.Errorf("expected no device access, got devices=%v requests=%v", hc.Devices, hc.DeviceRequests)
	}
	for _, m := range hc.Mounts {
		if m.Type == mount.TypeBind && !m.ReadOnly {
			t.Errorf("bind mount %q at %q is writable", m.Source, m.Target)
		}
		if m.Type == mount.TypeBind && isContainerRuntimeSocket(m.Source) {
			t.Errorf("container runtime socket %q is mounted into the workload", m.Source)
		}
	}
	if len(hc.PortBindings) != 0 {
		t.Errorf("expected no host port bindings, got %v", hc.PortBindings)
	}
}

// --- Native Docker log observation -----------------------------------------
//
// App stdout/stderr belong to the container's native Docker logs (the channel
// contract): Relay never forwards them, so integration tests observe them with
// the Docker SDK's ContainerLogs + stdcopy — never a Relay-side sink.
// Observation is APP-wide (every container carrying the app's label, resolved
// freshly on each poll), because a warm pool runs several containers and their
// output is spread across them.

// containerIDsForApp returns the ids of every running-or-exited container
// carrying relay.app=appName, resolved fresh on every call.
func containerIDsForApp(ctx context.Context, cli *client.Client, appName string) []string {
	list, err := cli.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return nil
	}
	var ids []string
	for _, c := range list.Items {
		if c.Labels[labelApp] == appName {
			ids = append(ids, c.ID)
		}
	}
	return ids
}

// appLogsSnapshot returns the app's combined native stdout and stderr across
// all its containers (fresh container resolution; empty on a list failure).
func appLogsSnapshot(ctx context.Context, cli *client.Client, appName string) (stdout, stderr string) {
	for _, id := range containerIDsForApp(ctx, cli, appName) {
		out, errOut, err := fetchAppLogs(ctx, cli, id)
		if err != nil {
			continue
		}
		stdout += out
		stderr += errOut
	}
	return stdout, stderr
}

// fetchAppLogs returns one container's full native stdout and stderr streams
// (non-following snapshot), demultiplexed exactly like the daemon emits them.
func fetchAppLogs(ctx context.Context, cli *client.Client, id string) (stdout, stderr string, err error) {
	res, err := cli.ContainerLogs(ctx, id, client.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
	})
	if err != nil {
		return "", "", err
	}
	defer res.Close()
	var outBuf, errBuf bytes.Buffer
	if _, err := stdcopy.StdCopy(&outBuf, &errBuf, res); err != nil {
		return outBuf.String(), errBuf.String(), err
	}
	return outBuf.String(), errBuf.String(), nil
}

// execInContainer runs cmd inside the running container as the image's own
// configured user and returns the demultiplexed combined output plus the
// exec's exit code. It is how integration tests observe in-container state the
// daemon does not report: file contents inside a volume, or an HTTP response
// served only on a container-local address.
func execInContainer(
	t *testing.T, ctx context.Context,
	cli *client.Client, id string, cmd ...string,
) (string, int) {
	t.Helper()
	created, err := cli.ExecCreate(ctx, id, client.ExecCreateOptions{
		AttachStdout: true, AttachStderr: true, Cmd: cmd,
	})
	if err != nil {
		t.Fatalf("exec create on %s: %v", id, err)
	}
	attached, err := cli.ExecAttach(ctx, created.ID, client.ExecAttachOptions{})
	if err != nil {
		t.Fatalf("exec attach on %s: %v", id, err)
	}
	var stdout, stderr bytes.Buffer
	_, copyErr := stdcopy.StdCopy(&stdout, &stderr, attached.Reader)
	attached.Close()
	if copyErr != nil {
		t.Fatalf("read exec output on %s: %v", id, copyErr)
	}
	var exitCode int
	if !pollUntil(ctx, 15*time.Second, func() bool {
		inspected, inspectErr := cli.ExecInspect(
			ctx, created.ID, client.ExecInspectOptions{})
		if inspectErr != nil || inspected.Running {
			return false
		}
		exitCode = inspected.ExitCode
		return true
	}) {
		t.Fatalf("exec %v on %s did not finish", cmd, id)
	}
	return stdout.String() + stderr.String(), exitCode
}

// imageSaveCountingClient returns a second real-daemon client (the same env
// resolution testutil.RequireDocker already proved reachable) with a response
// hook counting ImageSave responses (GET .../images/get). It lets an
// integration test prove that a cache-only path never streams an image archive
// against the real daemon.
func imageSaveCountingClient(t *testing.T, saves *atomic.Int32) *client.Client {
	t.Helper()
	cli, err := client.New(client.FromEnv, client.WithResponseHook(
		func(resp *http.Response) {
			if resp.Request != nil && resp.Request.Method == http.MethodGet &&
				strings.Contains(resp.Request.URL.Path, "/images/get") {
				saves.Add(1)
			}
		}))
	if err != nil {
		t.Fatalf("docker client with ImageSave counter: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// awaitAppLogsFor polls the app's native logs until every wanted substring
// appears on either stream of any of its containers, then returns the combined
// text. Handler output trails the invocation asynchronously, so presence is
// polled (never asserted on the first snapshot). It fails the test with the
// full log dump after 10s.
func awaitAppLogsFor(t *testing.T, ctx context.Context, cli *client.Client, appName string, wants ...string) string {
	t.Helper()
	stdout, stderr := awaitAppStreamsFor(t, ctx, cli, appName, wants...)
	return stdout + stderr
}

// awaitAppStreamsFor is awaitAppLogsFor split by native stream, for assertions
// that care which stream carried the output (console.error vs console.log).
func awaitAppStreamsFor(t *testing.T, ctx context.Context, cli *client.Client, appName string, wants ...string) (stdout, stderr string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		stdout, stderr = appLogsSnapshot(ctx, cli, appName)
		combined := stdout + stderr
		all := true
		for _, want := range wants {
			if !strings.Contains(combined, want) {
				all = false
				break
			}
		}
		if all {
			return stdout, stderr
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("app logs for %q missing %v within 10s; stdout:\n%s\nstderr:\n%s",
		appName, wants, stdout, stderr)
	return "", ""
}

// awaitAppLogOccurrences polls until want appears at least min times across the
// app's native logs. The count is the freshness proof when a reused container
// already logged the same marker in an earlier stage: re-execution must ADD an
// occurrence rather than satisfy the assertion from stale logs.
func awaitAppLogOccurrences(t *testing.T, ctx context.Context, cli *client.Client, appName, want string, min int) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	combined := ""
	for time.Now().Before(deadline) {
		stdout, stderr := appLogsSnapshot(ctx, cli, appName)
		combined = stdout + stderr
		if strings.Count(combined, want) >= min {
			return combined
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("marker %q occurred %d time(s), want >= %d; logs:\n%s",
		want, strings.Count(combined, want), min, combined)
	return ""
}

// appLogsContain reports whether the app's native logs currently contain sub —
// for ABSENCE-window assertions (assert "not yet present") that cannot block
// on a helper.
func appLogsContain(ctx context.Context, cli *client.Client, appName, sub string) (bool, error) {
	stdout, stderr := appLogsSnapshot(ctx, cli, appName)
	if stdout == "" && stderr == "" && len(containerIDsForApp(ctx, cli, appName)) == 0 {
		return false, ctx.Err()
	}
	return strings.Contains(stdout+stderr, sub), nil
}

// assertNoProtocolFramesInLogs pins the channel/log separation: native Docker
// logs carry application output ONLY — no framed protocol JSON (invoke/result/
// hello/auth/ready), no legacy sentinel — while the same responses travel
// exclusively on the TCP control channel.
func assertNoProtocolFramesInLogs(t *testing.T, stdout, stderr string) {
	t.Helper()
	combined := stdout + stderr
	for _, forbidden := range []string{
		`"type":"invoke"`,
		`"type":"result"`,
		`"type":"hello"`,
		`"type":"auth"`,
		`"type":"ready"`,
		"@@RELAY@@",
	} {
		if strings.Contains(combined, forbidden) {
			t.Errorf("protocol frame data %q leaked into native container logs:\n%s", forbidden, combined)
		}
	}
}

// isLowPortCapability reports whether a daemon-normalized capability string is
// the single service low-port capability. Create requests use the unprefixed
// name; inspect responses use CAP_ prefixed names.
func isLowPortCapability(capability string) bool {
	return capability == lowPortCapability || capability == "CAP_"+lowPortCapability
}

// imageExistsInDaemon reports whether a local image carries exactly ref.
func imageExistsInDaemon(cli *client.Client, ctx context.Context, ref string) bool {
	_, err := cli.ImageInspect(ctx, ref)
	return err == nil
}

// mPrepare builds an app via a fresh Manager wired to a discard logger and an
// explicit State-backed dependency-image coordinator (per-test schema on
// TEST_DATABASE_URI), so dep-bearing prepares coordinate like production.
func mPrepare(ctx context.Context, t *testing.T, fn app.App) (*Prepared, error) {
	t.Helper()
	m, err := newCoordinatedRealManager(t, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer m.Close()
	return m.Prepare(ctx, fn)
}

// newCoordinatedRealManager constructs a real-daemon Manager with the
// State-backed dependency-image coordinator over its own schema on the shared
// TEST_DATABASE_URI database, plus the supplied options. It mirrors production
// wiring (the worker always injects the State-backed coordinator). The test
// binary must have a reachable Postgres, exactly like the state integration
// suite: a missing database fails rather than skipping.
//
// The manager joins a dedicated per-test execution network (see
// newTestExecutionNetwork) for optional application connectivity and
// provisions this node's internal control network via EnsureControlNetwork,
// mirroring production preflight wiring (the worker always injects the
// State-backed coordinator and ensures the control network before any
// execution). The test binary must have a reachable Postgres, exactly like the
// state integration suite: a missing database fails rather than skipping, and
// an unprovable control-network route fails with the documented host-run
// guidance.
func newCoordinatedRealManager(
	t *testing.T,
	logger *slog.Logger,
	registry *metrics.Registry,
	opts ...ManagerOption,
) (*Manager, error) {
	t.Helper()
	dsn := testutil.NewStateDSN(t)
	coord := stateDepCoordinator{st: testutil.OpenState(t, dsn)}
	network := newTestExecutionNetwork(t)
	m, err := NewManager(
		logger, registry, "test-host",
		append([]ManagerOption{
			WithNetworks([]string{network}),
			WithDependencyImageCoordinator(coord),
		}, opts...)...,
	)
	if err != nil {
		return nil, err
	}
	ensureControlNetwork(t, m)
	return m, nil
}

// buildTestImage builds a tiny image with the given tag and an inline Dockerfile
// via the Engine API, used to create a non-relay-owned image to prove the sweep
// never touches it.
//
// Remove is true, like production (buildImageOptions): the moby client emits
// rm=0 when Remove is false, suppressing the daemon's default cleanup, so
// every cache-missing fixture build (relay-dep-evil:1, relay-unrelated-guard)
// would leave its classic-builder "#(nop) CMD" metadata step behind as a
// Created container on the shared daemon. ForceRemove stays unset, mirroring
// production: an intermittent fixture-build failure keeps its intermediates
// visible for debugging while the test fails.
func buildTestImage(ctx context.Context, t *testing.T, ref, dockerfile string) string {
	t.Helper()
	cli, err := client.NewClientWithOpts(client.FromEnv)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cli.Close()
	ctxDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(ctxDir, "Dockerfile"), []byte(dockerfile), 0o644); err != nil {
		t.Fatalf("write dockerfile: %v", err)
	}
	reader, writer := io.Pipe()
	go func() {
		_ = writer.CloseWithError(writeContextTar(ctx, ctxDir, writer))
	}()
	resp, err := cli.ImageBuild(ctx, reader, client.ImageBuildOptions{
		Tags:       []string{ref},
		Dockerfile: "Dockerfile",
		Remove:     true,
	})
	if err != nil {
		t.Fatalf("build unrelated image: %v", err)
	}
	defer resp.Body.Close()
	if _, _, err := drainBuildResponse(resp.Body); err != nil {
		t.Fatalf("build unrelated image output: %v", err)
	}
	return ref
}

// cleanupImagePrefixes removes the images a test created, scoped EXACTLY to what
// the test owns, with no whole-daemon unfiltered ImageList. Each argument picks
// a scope in one of two forms:
//
//   - an app-image prefix "relay-app-<name>" or "relay-app-<name>:": cleanup
//     lists ONLY images the daemon-side label filter reports as that app's
//     managed images (relay.type=app AND relay.app=<name>), then re-checks each
//     listed image through the production ownership predicate
//     managedAppImageName (repository exactly relay-app-<name> plus the same
//     label pair) before removing its tags. An unlabeled, mislabeled, or foreign
//     image is never matched and never removed — the same strict classification
//     the dependency GC reads, minus the whole-daemon enumeration.
//   - an exact tracked reference (any other argument, e.g. this run's
//     content-addressed "relay-dep-<fp>" layer or a named unmanaged fixture such
//     as "relay-dep-evil:1"): only that reference is removed, plus the
//     daemon-normalized "<repo>:latest" form when the argument is a bare repo.
//
// It is t.Cleanup glue so dependency-layer tests never leak relay-dep-* /
// relay-app-* images onto a shared daemon. Cleanup is preserved on partial
// failures: every removal is best-effort, so one failed removal never skips the
// remaining scopes (a list failure yields nothing to remove, as before).
func cleanupImagePrefixes(cli *client.Client, scopes ...string) func() {
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, scope := range scopes {
			if name, ok := appImageCleanupName(scope); ok {
				for _, tag := range managedAppImageTags(cli, ctx, name) {
					cleanupImage(cli, ctx, tag)
				}
				continue
			}
			cleanupImage(cli, ctx, scope)
			if _, _, hasTag := strings.Cut(scope, ":"); !hasTag {
				// A bare repository reference is daemon-normalized to
				// "<repo>:latest"; cover both spellings of the exact ref.
				cleanupImage(cli, ctx, scope+":latest")
			}
		}
	}
}

// appImageCleanupName reports whether a cleanup scope is the app-image prefix
// form — repo "relay-app-<name>", with the ":<tag>" suffix optional — and
// returns the owning app's name for the label-filtered cleanup.
func appImageCleanupName(scope string) (string, bool) {
	repo, _, _ := strings.Cut(scope, ":")
	return strings.CutPrefix(repo, relayRepoPrefix)
}

// managedAppImageTags lists the full tags of the named app's managed app images.
// The daemon-side label filter (relay.type=app AND relay.app=<name>) keeps the
// scan from enumerating every image on the shared daemon; each listed image is
// then re-checked with the production ownership predicate managedAppImageName,
// so a removed tag always satisfies the exact repository+label rule. A listing
// failure returns nothing to remove: cleanup stays best-effort.
func managedAppImageTags(cli *client.Client, ctx context.Context, name string) []string {
	filters := make(client.Filters).
		Add("label", labelType+"="+ImageTypeApp, labelApp+"="+name)
	list, err := cli.ImageList(ctx, client.ImageListOptions{Filters: filters})
	if err != nil {
		return nil
	}
	var tags []string
	for _, img := range list.Items {
		for _, tag := range img.RepoTags {
			repo, _, ok := strings.Cut(tag, ":")
			if !ok {
				continue
			}
			if got, ok := managedAppImageName(repo, img.Labels); ok && got == name {
				tags = append(tags, tag)
			}
		}
	}
	return tags
}

// depTags lists every local relay-dep-* image tag currently present on the
// daemon.
func depTags(ctx context.Context, cli *client.Client) []string {
	list, err := cli.ImageList(ctx, client.ImageListOptions{})
	if err != nil {
		return nil
	}
	var out []string
	for _, img := range list.Items {
		for _, tag := range img.RepoTags {
			if strings.HasPrefix(tag, depRepoPrefix) {
				out = append(out, tag)
			}
		}
	}
	return out
}

// depTagSet snapshots the CURRENT set of relay-dep-* tags on the daemon. The
// relay-dep-* namespace is content-addressed and shared across every test and
// worker process on a daemon, so this snapshot is a daemon-wide observation and
// never proof of ownership: tags present since a baseline may have been built
// concurrently by another test or worker. Snapshots are therefore used only for
// non-destructive assertions; they must never drive image deletion.
func depTagSet(ctx context.Context, cli *client.Client) map[string]bool {
	before := make(map[string]bool)
	for _, d := range depTags(ctx, cli) {
		before[d] = true
	}
	return before
}

// newDepTagsSince returns the relay-dep-* tags present NOW but NOT present in
// the given baseline snapshot. It is a non-destructive observation for
// assertions (for example, proving a source-only edit did not add a layer), not
// an ownership claim: another test or worker may have concurrently built and
// tagged a layer since the snapshot. Its result must never be used to delete
// images; shared content-addressed layers are intentionally retained.
func newDepTagsSince(
	ctx context.Context, cli *client.Client, before map[string]bool,
) []string {
	var out []string
	for _, d := range depTags(ctx, cli) {
		if !before[d] {
			out = append(out, d)
		}
	}
	return out
}

// expectedDependencyRef computes the dependency image reference an app's
// current manifest set must resolve to, using the exact production helpers
// Prepare uses (lookup -> engine Plan -> DependencyFingerprint -> depImageRef).
// Integration tests use it to name the shared, content-addressed dependency
// image deterministically, instead of inferring it from a before/after tag
// delta that is racy when the image already exists on a shared daemon. It fails
// the test if the app declares no dependency layer.
func expectedDependencyRef(t *testing.T, fn app.App) string {
	t.Helper()
	if fn.Template == nil {
		t.Fatalf("function %q has no template", fn.Name)
	}
	spec, err := lookup(fn.Template.Runtime)
	if err != nil {
		t.Fatalf("lookup %q: %v", fn.Template.Runtime, err)
	}
	eng, err := engineFor(spec)
	if err != nil {
		t.Fatalf("engine for %q: %v", fn.Template.Runtime, err)
	}
	p, err := eng.Plan(spec, fn.Dir, templateHandlers(fn))
	if err != nil {
		t.Fatalf("plan %q: %v", fn.Name, err)
	}
	if p.Deps.IsZero() {
		t.Fatalf("function %q declares no dependency layer", fn.Name)
	}
	fp, err := DependencyFingerprint(arch, platform, spec, fn.Dir, p.Deps)
	if err != nil {
		t.Fatalf("dependency fingerprint %q: %v", fn.Name, err)
	}
	return depImageRef(fp)
}

// depRepoName normalizes a dependency image reference or daemon tag to its
// repository name (tag stripped), so an untagged depImageRef such as
// "relay-dep-<fp>" compares equal to the daemon's RepoTag
// "relay-dep-<fp>:latest".
func depRepoName(ref string) string {
	repo, _, _ := strings.Cut(ref, ":")
	return repo
}

// buildServiceHost builds a tiny nodejs24.x app directory containing a
// long-lived service.js (keeps node alive with an interval) alongside a trivial
// invocation handler, then m.Prepare-builds its image and returns the app
// handle plus the prepared image ref.
func buildServiceHost(t *testing.T, ctx context.Context, fnName string) (app.App, string) {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js", "export function hi(e, context){ console.log('hi'); }\n")
	// Long-lived service entrypoint in a nested subdirectory: an interval keeps
	// node alive indefinitely. The file lives at <dir>/app/service.js, which the
	// image COPYies to /app/app/service.js (the app dir is the /app root).
	//
	// The handler stops on SIGTERM (Docker's stop signal). Without it node as PID
	// 1 ignores SIGTERM (the kernel reserves default signal actions for PID 1),
	// so every StopServiceContainers call would pay the daemon's full 10s
	// SIGKILL grace period — 10s of dead time per container per test that proves
	// nothing about Relay's lifecycle. A real long-lived service handles SIGTERM;
	// the container-state transitions under test are identical either way.
	if err := os.MkdirAll(filepath.Join(dir, "app"), 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	writeFile(t, dir, "app/service.js", `
process.on("SIGTERM", () => process.exit(0));
console.log("started");
setInterval(() => {}, 1 << 30);
`)
	fn := app.App{Name: fnName, Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	prepared, err := mPrepare(ctx, t, fn)
	if err != nil {
		t.Fatalf("prepare %s: %v", fnName, err)
	}
	return fn, prepared.Image
}

// retireAppImages retires fn's superseded images through the production
// primitives the runner's app-removal path drives: AppImageTags lists
// the app's own Relay-owned tags, and each is handed to RemoveImageNow
// (whose container-reference guard refuses an image a service container still
// references). Transitional refusals (ErrImageInUse / ErrImageRetiring /
// ErrManagerShuttingDown) are the normal skip state, mirroring
// RemoveImagesExcept and the runner's cleanup retry path, and are not counted.
// It returns how many images were actually removed.
func retireAppImages(t *testing.T, ctx context.Context, m *Manager, fn string) int {
	t.Helper()
	tags, err := m.AppImageTags(ctx, fn)
	if err != nil {
		t.Fatalf("AppImageTags(%s): %v", fn, err)
	}
	removed := 0
	for _, tag := range tags {
		err := m.RemoveImageNow(ctx, tag)
		if err == nil {
			removed++
			continue
		}
		if errors.Is(err, ErrImageInUse) || errors.Is(err, ErrImageRetiring) || errors.Is(err, ErrManagerShuttingDown) {
			t.Logf("retire %s: transitional skip: %v", tag, err)
			continue
		}
		t.Fatalf("RemoveImageNow(%s): %v", tag, err)
	}
	return removed
}

// waitForServiceRunning polls until at least one of fn's service containers is
// running.
func waitForServiceRunning(t *testing.T, ctx context.Context, m *Manager, fn string) {
	t.Helper()
	if !pollUntil(ctx, 30*time.Second, func() bool {
		list, err := m.ServiceContainerList(ctx)
		if err != nil {
			return false
		}
		for _, c := range list {
			if c.App == fn && c.State == container.StateRunning {
				return true
			}
		}
		return false
	}) {
		t.Fatalf("no running service container for %s", fn)
	}
}

// countServiceContainers returns how many service containers belong to fn.
func countServiceContainers(t *testing.T, ctx context.Context, m *Manager, fn string) int {
	t.Helper()
	list, err := m.ServiceContainerList(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	n := 0
	for _, c := range list {
		if c.App == fn {
			n++
		}
	}
	return n
}

// assertBuiltPlatform pins the explicit build target on a REAL image: Linux at
// the architecture the worker resolves (on this suite's linux/arm64 daemon that
// is exactly linux/arm64).
func assertBuiltPlatform(t *testing.T, osName, architecture string) {
	t.Helper()
	if osName != "linux" || architecture != runtime.GOARCH {
		t.Fatalf("built image platform = %s/%s, want linux/%s (the explicit build target)",
			osName, architecture, runtime.GOARCH)
	}
}

// runImageCommand runs a one-off container from image (overriding its
// ENTRYPOINT) and returns the combined stdout+stderr. It is used to probe the
// built image's filesystem (e.g. that the uv binary is present) without going
// through the execution-container protocol. The container is force-removed via
// t.Cleanup even on failure.
func runImageCommand(ctx context.Context, t *testing.T, image string, argv []string) (string, error) {
	t.Helper()
	cli, err := client.NewClientWithOpts(client.FromEnv)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cli.Close()

	createResp, err := cli.ContainerCreate(ctx, client.ContainerCreateOptions{
		Config: &container.Config{
			Image:      image,
			Entrypoint: argv,
			Labels:     map[string]string{"relay.test": "uv-probe"},
		},
	})
	if err != nil {
		t.Fatalf("create probe container: %v", err)
	}
	id := createResp.ID
	t.Cleanup(func() { _ = removeContainer(cli, id) })

	if _, err := cli.ContainerStart(ctx, id, client.ContainerStartOptions{}); err != nil {
		t.Fatalf("start probe container: %v", err)
	}
	wait := cli.ContainerWait(ctx, id, client.ContainerWaitOptions{Condition: container.WaitConditionNotRunning})
	select {
	case res := <-wait.Result:
		logs, _ := readContainerLogs(ctx, cli, id)
		if res.Error != nil {
			return logs, fmt.Errorf("probe wait: %s: %s", res.Error.Message, logs)
		}
		if res.StatusCode != 0 {
			return logs, fmt.Errorf("probe exited %d: %s", res.StatusCode, logs)
		}
		return logs, nil
	case err := <-wait.Error:
		return "", err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// stateDepCoordinator adapts state.State's dependency-image lease API to
// runtime.DependencyImageCoordinator, so the managers below coordinate through
// REAL cross-process PostgreSQL state rather than a process-local fake. This
// is the small adapter the contract allows for packages outside runtime.
type stateDepCoordinator struct {
	st *state.State
}

func (c stateDepCoordinator) AcquireUse(
	ctx context.Context, depRef string,
) (DependencyImageLease, error) {
	inner, err := c.st.AcquireDependencyImageUse(ctx, depRef)
	if err != nil {
		return nil, err
	}
	return stateDepLease{inner: inner}, nil
}

func (c stateDepCoordinator) TryAcquireGC(
	ctx context.Context, depRef string,
) (DependencyImageLease, bool, error) {
	inner, ok, err := c.st.TryAcquireDependencyImageGC(ctx, depRef)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	return stateDepLease{inner: inner}, true, nil
}

// newAppFromTemplate writes templateYAML into dir, parses it, and returns the
// app handle carrying the PARSED template. Prepare derives the build's handler
// modules from fn.Template.Events (template.yaml is Relay configuration, never
// baked), so a hand-stamped runtime-only template would declare NO handlers:
// the Node engine would transpile no TypeScript sources and the handler would
// fail at invocation with module-not-found. The parsed template is the exact
// production shape the loader produces.
func newAppFromTemplate(t *testing.T, name, dir, templateYAML string) app.App {
	t.Helper()
	writeFile(t, dir, "template.yaml", templateYAML)
	tmpl, err := app.ParseTemplate([]byte(templateYAML))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return app.App{Name: name, Dir: dir, Template: tmpl}
}

func readContainerLogs(ctx context.Context, cli *client.Client, id string) (string, error) {
	res, err := cli.ContainerLogs(ctx, id, client.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
	})
	if err != nil {
		return "", err
	}
	defer res.Close()
	// Without a TTY, ContainerLogs returns the multiplexed stream, so demux
	// stdout+stderr the same way Relay's execution container does.
	var out bytes.Buffer
	if _, err := stdcopy.StdCopy(&out, &out, res); err != nil {
		return out.String(), err
	}
	return out.String(), nil
}

// stateDepLease adapts the state lease; Verify/Release are the runtime
// contract's method shapes.
type stateDepLease struct {
	inner state.DependencyImageLease
}

func (l stateDepLease) Verify(ctx context.Context) error { return l.inner.Verify(ctx) }

func (l stateDepLease) Release() error { return l.inner.Release() }
