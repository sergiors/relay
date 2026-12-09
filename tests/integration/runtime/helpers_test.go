//go:build integration

// Black-box integration helpers for the runtime manager. Fixtures mirror the
// two production requirements: newManager, newManagerWithOptions,
// newManagerWithLogger, newManagerWithRegistry, and plainPrepare build
// dependency-free apps with no coordinator and no application network;
// newCoordinatedManager, newCoordinatedRealManager, and mPrepare add the
// State-backed dependency-image coordinator for apps that build or consume
// dependency images. Fixtures that create containers provision the node
// control network; prepare-only helpers do not create containers. The
// newManagerWithNetwork fixture is the only one that joins an optional
// application network (the OTLP collector gateway). Every assertion reads the
// daemon through the exported Manager API or the Docker client; nothing here
// reaches into package-private runtime state.
package runtime_test

import (
	"archive/tar"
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
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
	relayruntime "relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// The Relay Docker label protocol. These are the stable wire values Relay
// stamps and reads; the integration suite observes them as data, never as
// package internals.
const (
	labelType        = "relay.type"
	labelApp         = "relay.app"
	labelHandler     = "relay.handler"
	labelMessageID   = "relay.message_id"
	labelEventID     = "relay.event_id"
	labelEventName   = "relay.event_name"
	labelImage       = "relay.image"
	labelNodeID      = "relay.node_id"
	labelFingerprint = "relay.fingerprint"
	labelBindAddr    = "relay.bind_addr"
	labelService     = "relay.service"
	labelSource      = "relay.source"
	labelBootstrap   = "relay.bootstrap"
	labelIdentity    = "relay.identity"
	labelEnvironment = "relay.environment"
	labelPort        = "relay.port"
	labelImageID     = "relay.image_id"
	labelRuntime     = "relay.runtime"
	labelDependency  = "relay.dependency"

	labelHealthcheck        = "relay.healthcheck"
	labelHealthcheckAttempt = "relay.healthcheck_attempt"

	labelProvenanceRuntime     = "relay.provenance.runtime"
	labelProvenanceSourceImage = "relay.provenance.source_image"
	labelProvenanceDigest      = "relay.provenance.digest"
	labelProvenancePlatform    = "relay.provenance.platform"

	containerTypeEvent    = "event"
	containerTypeSchedule = "schedule"
	containerTypeService  = "service"

	tmpVolumeTarget = "/tmp"

	noNewPrivileges   = "no-new-privileges:true"
	lowPortCapability = "NET_BIND_SERVICE"

	appRepoPrefix = "relay-app-"
	depRepoPrefix = "relay-dep-"

	// pollInterval is the shared bounded-poll cadence for daemon observation.
	pollInterval = 25 * time.Millisecond
)

// Manager and its option/result types are aliased so migrated scenarios read
// like the original package-local suites while still using only exported API.
type (
	Manager               = relayruntime.Manager
	ManagerOption         = relayruntime.ManagerOption
	Prepared              = relayruntime.Prepared
	RunMeta               = relayruntime.RunMeta
	ServiceSpec           = relayruntime.ServiceSpec
	ServiceEndpoint       = relayruntime.ServiceEndpoint
	ServiceContainer      = relayruntime.ServiceContainer
	DistributionResolver  = relayruntime.DistributionResolver
	RegistryAuthProvider  = relayruntime.RegistryAuthProvider
	RuntimeImageSelection = relayruntime.RuntimeImageSelection
)

var (
	NewManager                     = relayruntime.NewManager
	WithNetworks                   = relayruntime.WithNetworks
	WithDependencyImageCoordinator = relayruntime.WithDependencyImageCoordinator
	WithLifecycleContext           = relayruntime.WithLifecycleContext
	WithSourceMount                = relayruntime.WithSourceMount
	WithWarmContainerIdleTimeout   = relayruntime.WithWarmContainerIdleTimeout
	WithMaxConcurrentInvocations   = relayruntime.WithMaxConcurrentInvocations
	WithMaxConcurrentBuilds        = relayruntime.WithMaxConcurrentBuilds
	WithMaxWarmContainers          = relayruntime.WithMaxWarmContainers
	WithDeferredMaintenance        = relayruntime.WithDeferredMaintenance
	WithPythonZuvloop              = relayruntime.WithPythonZuvloop
	WithPythonZuvloopSlowCallback  = relayruntime.WithPythonZuvloopSlowCallback
	WithRuntimeImageSelections     = relayruntime.WithRuntimeImageSelections
	WithRunMeta                    = relayruntime.WithRunMeta
	WithWarmPermit                 = relayruntime.WithWarmPermit
	ErrImageInUse                  = relayruntime.ErrImageInUse
	ErrImageRetiring               = relayruntime.ErrImageRetiring
	ErrManagerShuttingDown         = relayruntime.ErrManagerShuttingDown
	ServiceEntry                   = relayruntime.ServiceEntry
	NewDistributionResolver        = relayruntime.NewDistributionResolver
	PnpmVersion                    = relayruntime.PnpmVersion
	EnvironmentFingerprint         = relayruntime.EnvironmentFingerprint
	ImageRef                       = relayruntime.ImageRef
	ContainerTypeEvent             = relayruntime.ContainerTypeEvent
	ContainerTypeSchedule          = relayruntime.ContainerTypeSchedule
	ContainerTypeService           = relayruntime.ContainerTypeService
	DefaultMaxWarmContainers       = relayruntime.DefaultMaxWarmContainers
)

// repoRoot resolves the repository root from this source file's location
// (tests/integration/runtime/helpers_test.go -> repo root).
var repoRoot = func() string {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		panic("cannot locate helpers_test.go via runtime.Caller")
	}
	return filepath.Join(filepath.Dir(thisFile), "..", "..", "..")
}()

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(
		filepath.Join(dir, name), []byte(content), 0o644,
	); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

func writeFileIn(t *testing.T, dir, rel, content string) {
	t.Helper()
	abs := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(abs), err)
	}
	if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

func pollUntil(ctx context.Context, timeout time.Duration, cond func() bool) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if !time.Now().Before(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// newManager is the ordinary fixture for dependency-free Manager tests: no
// dependency-image coordinator and no optional application network. It still
// provisions the node's persistent control network, which execution requires,
// and registers Close. A Manager only needs the coordinator when an app actually
// builds or consumes a dependency image; WithNetworks is optional application
// connectivity.
func newManager(t *testing.T) (*Manager, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(
		&buf, &slog.HandlerOptions{Level: slog.LevelDebug},
	))
	return newPlainManager(t, logger, nil), &buf
}

// newManagerWithOptions is the dependency-free fixture with explicit Manager
// options (idle timeout, source mount, image selections, or networks). It adds
// no coordinator and no implicit application network.
func newManagerWithOptions(
	t *testing.T, opts ...ManagerOption,
) (*Manager, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(
		&buf, &slog.HandlerOptions{Level: slog.LevelDebug},
	))
	return newPlainManager(t, logger, nil, opts...), &buf
}

// newManagerWithLogger is the dependency-free fixture with a caller-provided
// logger, for tests that assert Relay's operational log output.
func newManagerWithLogger(t *testing.T, logger *slog.Logger) *Manager {
	t.Helper()
	return newPlainManager(t, logger, nil)
}

// newManagerWithRegistry is the dependency-free fixture wired to a metrics
// registry, for pool observability assertions.
func newManagerWithRegistry(
	t *testing.T, registry *metrics.Registry,
) *Manager {
	t.Helper()
	return newPlainManager(t, testutil.DiscardLogger(), registry)
}

func newPlainManager(
	t *testing.T, logger *slog.Logger, registry *metrics.Registry,
	opts ...ManagerOption,
) *Manager {
	t.Helper()
	m, err := NewManager(logger, registry, "test-host", opts...)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	ensureControlNetwork(t, m)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// newCoordinatedManager is the State-backed fixture for tests whose apps build
// or consume dependency images (the Manager fails closed without a coordinator
// there). It creates no optional application network.
func newCoordinatedManager(t *testing.T) (*Manager, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(
		&buf, &slog.HandlerOptions{Level: slog.LevelDebug},
	))
	coord := stateDepCoordinator{
		st: testutil.OpenState(t, testutil.NewStateDSN(t)),
	}
	return newPlainManager(
		t, logger, nil, WithDependencyImageCoordinator(coord),
	), &buf
}

// newManagerWithNetwork is the telemetry fixture: the State-backed coordinator
// plus a dedicated per-test execution network so a test can advertise a
// daemon-visible host endpoint (the OTLP collector gateway).
func newManagerWithNetwork(
	t *testing.T,
) (*Manager, *bytes.Buffer, string) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(
		&buf, &slog.HandlerOptions{Level: slog.LevelDebug},
	))
	coord := stateDepCoordinator{
		st: testutil.OpenState(t, testutil.NewStateDSN(t)),
	}
	network := newTestExecutionNetwork(t)
	m := newPlainManager(
		t, logger, nil,
		WithNetworks([]string{network}),
		WithDependencyImageCoordinator(coord),
	)
	return m, &buf, network
}

// newCoordinatedRealManager constructs a real-daemon Manager with the
// State-backed dependency-image coordinator over its own schema on the shared
// TEST_DATABASE_URL database, plus the supplied options, mirroring production
// coordination. It creates no optional application network; only a test that
// passes WithNetworks joins one.
func newCoordinatedRealManager(
	t *testing.T, logger *slog.Logger, registry *metrics.Registry,
	opts ...ManagerOption,
) (*Manager, error) {
	t.Helper()
	dsn := testutil.NewStateDSN(t)
	coord := stateDepCoordinator{st: testutil.OpenState(t, dsn)}
	m, err := NewManager(
		logger, registry, "test-host",
		append([]ManagerOption{
			WithDependencyImageCoordinator(coord),
		}, opts...)...,
	)
	if err != nil {
		return nil, err
	}
	ensureControlNetwork(t, m)
	return m, nil
}

// newTestExecutionNetwork creates a dedicated user-defined bridge network with
// a test label; each test owns exactly one and removal is registered before the
// manager cleanup that discards attached containers.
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
	t.Cleanup(func() {
		rctx, rcancel := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer rcancel()
		if _, err := cli.NetworkRemove(
			rctx, name, client.NetworkRemoveOptions{},
		); err != nil {
			t.Logf("cleanup: remove test execution network %s: %v", name, err)
		}
	})
	return name
}

func ensureControlNetwork(t *testing.T, m *Manager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := m.EnsureControlNetwork(ctx); err != nil {
		t.Fatalf("ensure control network: %v", err)
	}
}

// stateDepCoordinator adapts the State-backed dependency-image lease API to the
// runtime coordination seam. The semantics live in internal/state.
type stateDepCoordinator struct {
	st *state.State
}

func (c stateDepCoordinator) AcquireUse(
	ctx context.Context, depRef string,
) (relayruntime.DependencyImageLease, error) {
	inner, err := c.st.AcquireDependencyImageUse(ctx, depRef)
	if err != nil {
		return nil, err
	}
	return stateDepLease{inner: inner}, nil
}

func (c stateDepCoordinator) TryAcquireGC(
	ctx context.Context, depRef string,
) (relayruntime.DependencyImageLease, bool, error) {
	inner, ok, err := c.st.TryAcquireDependencyImageGC(ctx, depRef)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	return stateDepLease{inner: inner}, true, nil
}

type stateDepLease struct {
	inner state.DependencyImageLease
}

func (l stateDepLease) Verify(ctx context.Context) error {
	return l.inner.Verify(ctx)
}

func (l stateDepLease) Release() error { return l.inner.Release() }

func findContainerByLabel(
	ctx context.Context, cli *client.Client, key, value string,
) string {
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

func countContainersByLabel(
	ctx context.Context, cli *client.Client, key, value string,
) int {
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

func waitForContainersCount(
	ctx context.Context, cli *client.Client, key, value string, want int,
) bool {
	return pollUntil(ctx, 15*time.Second, func() bool {
		return countContainersByLabel(ctx, cli, key, value) == want
	})
}

func waitForContainerGone(
	ctx context.Context, cli *client.Client, key, value string,
) bool {
	return pollUntil(ctx, 10*time.Second, func() bool {
		return findContainerByLabel(ctx, cli, key, value) == ""
	})
}

func waitForContainerByLabel(
	ctx context.Context, cli *client.Client, key, value string,
) string {
	var id string
	pollUntil(ctx, 15*time.Second, func() bool {
		id = findContainerByLabel(ctx, cli, key, value)
		return id != ""
	})
	return id
}

func waitForContainerRunning(
	t *testing.T, ctx context.Context, cli *client.Client, id string,
) {
	t.Helper()
	if !pollUntil(ctx, 30*time.Second, func() bool {
		insp, err := cli.ContainerInspect(
			ctx, id, client.ContainerInspectOptions{},
		)
		return err == nil && insp.Container.State != nil &&
			insp.Container.State.Running
	}) {
		t.Fatalf("container %s did not reach State.Running within 30s", id)
	}
}

// listAppServiceContainers returns every Relay service container for the named
// app from the raw daemon, scoped by the relay.type=service ownership label.
func listAppServiceContainers(
	ctx context.Context, cli *client.Client, appName string,
) ([]container.Summary, error) {
	list, err := cli.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return nil, fmt.Errorf("list containers for %s: %w", appName, err)
	}
	var out []container.Summary
	for _, c := range list.Items {
		if c.Labels[labelType] == containerTypeService &&
			c.Labels[labelApp] == appName {
			out = append(out, c)
		}
	}
	return out, nil
}

func describeAppServiceContainers(
	ctx context.Context, cli *client.Client, appName string,
) string {
	containers, err := listAppServiceContainers(ctx, cli, appName)
	if err != nil {
		return fmt.Sprintf(" (list error: %v)", err)
	}
	if len(containers) == 0 {
		return " (none)"
	}
	var b strings.Builder
	for _, c := range containers {
		fmt.Fprintf(&b,
			"\n  id=%s image=%s image_id=%s state=%s labels=%v",
			c.ID, c.Image, c.ImageID, c.State, c.Labels,
		)
	}
	return b.String()
}

func countAppServiceContainers(
	ctx context.Context, cli *client.Client, appName, serviceName string,
) (int, error) {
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

func waitForAppServiceContainersCount(
	ctx context.Context, cli *client.Client,
	appName, serviceName string, want int,
) bool {
	return pollUntil(ctx, 15*time.Second, func() bool {
		n, err := countAppServiceContainers(
			ctx, cli, appName, serviceName,
		)
		return err == nil && n == want
	})
}

func appServiceContainersDiagnostic(
	ctx context.Context, cli *client.Client, appName, serviceName string,
) string {
	n, err := countAppServiceContainers(ctx, cli, appName, serviceName)
	if err != nil {
		return fmt.Sprintf("unknown (list error: %v)", err)
	}
	return fmt.Sprintf("%d%s", n, describeAppServiceContainers(ctx, cli, appName))
}

func removeAppServiceContainers(
	ctx context.Context, cli *client.Client, appName string,
) ([]string, error) {
	containers, err := listAppServiceContainers(ctx, cli, appName)
	if err != nil {
		return nil, err
	}
	var removed []string
	var firstErr error
	for _, c := range containers {
		if c.State == container.StateRunning {
			timeout := 10
			if _, err := cli.ContainerStop(
				ctx, c.ID,
				client.ContainerStopOptions{Timeout: &timeout},
			); err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf(
						"stop service container %s: %w", c.ID, err,
					)
				}
				continue
			}
		}
		if _, err := cli.ContainerRemove(
			ctx, c.ID,
			client.ContainerRemoveOptions{
				Force: true, RemoveVolumes: true,
			},
		); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf(
					"remove service container %s: %w", c.ID, err,
				)
			}
			continue
		}
		removed = append(removed, c.ID)
	}
	return removed, firstErr
}

func isolateAppServiceContainers(
	t *testing.T, ctx context.Context, cli *client.Client, appName string,
) {
	t.Helper()
	removed, err := removeAppServiceContainers(ctx, cli, appName)
	if err != nil {
		t.Fatalf("remove stale service containers before scenario: %v", err)
	}
	if len(removed) > 0 {
		t.Logf(
			"removed %d stale service container(s) for %s: %v",
			len(removed), appName, removed,
		)
	}
}

func countServiceContainers(
	t *testing.T, ctx context.Context, m *Manager, fn string,
) int {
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

func waitForServiceRunning(
	t *testing.T, ctx context.Context, m *Manager, fn string,
) {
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

// --- Native Docker log observation -----------------------------------------

func containerIDsForApp(
	ctx context.Context, cli *client.Client, appName string,
) []string {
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

func fetchAppLogs(
	ctx context.Context, cli *client.Client, id string,
) (stdout, stderr string, err error) {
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

func appLogsSnapshot(
	ctx context.Context, cli *client.Client, appName string,
) (stdout, stderr string) {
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

func awaitAppLogsFor(
	t *testing.T, ctx context.Context, cli *client.Client,
	appName string, wants ...string,
) string {
	t.Helper()
	stdout, stderr := awaitAppStreamsFor(t, ctx, cli, appName, wants...)
	return stdout + stderr
}

func awaitAppStreamsFor(
	t *testing.T, ctx context.Context, cli *client.Client,
	appName string, wants ...string,
) (stdout, stderr string) {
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
	t.Fatalf(
		"app logs for %q missing %v within 10s; stdout:\n%s\nstderr:\n%s",
		appName, wants, stdout, stderr,
	)
	return "", ""
}

func awaitAppLogOccurrences(
	t *testing.T, ctx context.Context, cli *client.Client,
	appName, want string, min int,
) string {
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
	t.Fatalf(
		"marker %q occurred %d time(s), want >= %d; logs:\n%s",
		want, strings.Count(combined, want), min, combined,
	)
	return ""
}

func appLogsContain(
	ctx context.Context, cli *client.Client, appName, sub string,
) (bool, error) {
	stdout, stderr := appLogsSnapshot(ctx, cli, appName)
	if stdout == "" && stderr == "" &&
		len(containerIDsForApp(ctx, cli, appName)) == 0 {
		return false, ctx.Err()
	}
	return strings.Contains(stdout+stderr, sub), nil
}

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
			t.Errorf(
				"protocol frame data %q leaked into native logs:\n%s",
				forbidden, combined,
			)
		}
	}
}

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
			ctx, created.ID, client.ExecInspectOptions{},
		)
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

// imageSaveCountingClient returns a second real-daemon client with a response
// hook counting ImageSave responses, so a cache-only path can be proven to
// never stream an image archive.
func imageSaveCountingClient(
	t *testing.T, saves *atomic.Int32,
) *client.Client {
	t.Helper()
	cli, err := client.New(client.FromEnv, client.WithResponseHook(
		func(resp *http.Response) {
			if resp.Request != nil &&
				resp.Request.Method == http.MethodGet &&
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

func imageExistsInDaemon(
	cli *client.Client, ctx context.Context, ref string,
) bool {
	_, err := cli.ImageInspect(ctx, ref)
	return err == nil
}

// acquireCount reads the runtime acquire counter for one app and outcome.
func acquireCount(reg *metrics.Registry, fn, outcome string) int64 {
	return reg.CounterLabels(metrics.MetricRuntimeContainerAcquires,
		[]metrics.Label{
			{Name: "app", Value: fn},
			{Name: "outcome", Value: outcome},
		})
}

// removeContainer removes a container, treating an already-removed container
// and a removal already in progress as success.
func removeContainer(cli *client.Client, id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := cli.ContainerRemove(ctx, id, client.ContainerRemoveOptions{
		Force:         true,
		RemoveVolumes: true,
	})
	if err == nil || errors.Is(err, cerrdefs.ErrNotFound) ||
		errors.Is(err, cerrdefs.ErrConflict) {
		return nil
	}
	return err
}

func cleanupImage(cli *client.Client, ctx context.Context, ref string) {
	_, _ = cli.ImageRemove(
		ctx, ref, client.ImageRemoveOptions{Force: true},
	)
}

// cleanupImagePrefixes removes the images a scenario created. An app-image
// scope ("relay-app-<name>[:...]") is resolved through the daemon-side
// relay.type=app + relay.app=<name> label filter and re-checked by repository
// name; any other argument is an exact tracked reference.
func cleanupImagePrefixes(
	cli *client.Client, scopes ...string,
) func() {
	return func() {
		ctx, cancel := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer cancel()
		for _, scope := range scopes {
			repo, _, _ := strings.Cut(scope, ":")
			if name, ok := strings.CutPrefix(repo, appRepoPrefix); ok {
				for _, tag := range managedAppImageTags(
					ctx, cli, name,
				) {
					cleanupImage(cli, ctx, tag)
				}
				continue
			}
			cleanupImage(cli, ctx, scope)
			if _, _, hasTag := strings.Cut(scope, ":"); !hasTag {
				cleanupImage(cli, ctx, scope+":latest")
			}
		}
	}
}

func managedAppImageTags(
	ctx context.Context, cli *client.Client, name string,
) []string {
	filters := make(client.Filters).
		Add("label", labelType+"=app", labelApp+"="+name)
	list, err := cli.ImageList(ctx, client.ImageListOptions{Filters: filters})
	if err != nil {
		return nil
	}
	var tags []string
	for _, img := range list.Items {
		for _, tag := range img.RepoTags {
			repo, _, ok := strings.Cut(tag, ":")
			if !ok || repo != appRepoPrefix+name {
				continue
			}
			if img.Labels[labelType] != "app" ||
				img.Labels[labelApp] != name {
				continue
			}
			tags = append(tags, tag)
		}
	}
	return tags
}

// depTags lists every local relay-dep-* image tag currently present.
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

// depTagSet snapshots the current shared dependency tags. It is a daemon-wide
// observation, never proof of ownership, and must never drive image deletion.
func depTagSet(
	ctx context.Context, cli *client.Client,
) map[string]bool {
	before := make(map[string]bool)
	for _, d := range depTags(ctx, cli) {
		before[d] = true
	}
	return before
}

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

func depRepoName(ref string) string {
	repo, _, _ := strings.Cut(ref, ":")
	return repo
}

// buildTestImage builds a fixture image from an inline Dockerfile.
func buildTestImage(
	ctx context.Context, t *testing.T, ref, dockerfile string,
) string {
	t.Helper()
	cli, err := client.NewClientWithOpts(client.FromEnv)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cli.Close()
	resp, err := cli.ImageBuild(
		ctx, dockerfileContext(t, dockerfile),
		client.ImageBuildOptions{
			Tags:       []string{ref},
			Dockerfile: "Dockerfile",
			Remove:     true,
		},
	)
	if err != nil {
		t.Fatalf("build fixture image: %v", err)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatalf("build fixture image output: %v", err)
	}
	return ref
}

func dockerfileContext(t *testing.T, dockerfile string) *bytes.Reader {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	body := []byte(dockerfile)
	hdr := &tar.Header{
		Name:     "Dockerfile",
		Mode:     0o644,
		Size:     int64(len(body)),
		Typeflag: tar.TypeReg,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatalf("tar header: %v", err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatalf("tar body: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	return bytes.NewReader(buf.Bytes())
}

func runImageCommand(
	ctx context.Context, t *testing.T, image string, argv []string,
) (string, error) {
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
			Labels:     map[string]string{"relay.test": "image-probe"},
		},
	})
	if err != nil {
		t.Fatalf("create probe container: %v", err)
	}
	id := createResp.ID
	t.Cleanup(func() {
		_, _ = cli.ContainerRemove(
			context.Background(), id,
			client.ContainerRemoveOptions{
				Force: true, RemoveVolumes: true,
			},
		)
	})

	if _, err := cli.ContainerStart(
		ctx, id, client.ContainerStartOptions{},
	); err != nil {
		t.Fatalf("start probe container: %v", err)
	}
	wait := cli.ContainerWait(
		ctx, id,
		client.ContainerWaitOptions{
			Condition: container.WaitConditionNotRunning,
		},
	)
	select {
	case res := <-wait.Result:
		logs, _ := readContainerLogs(ctx, cli, id)
		if res.Error != nil {
			return logs, fmt.Errorf("probe wait: %s: %s",
				res.Error.Message, logs)
		}
		if res.StatusCode != 0 {
			return logs, fmt.Errorf(
				"probe exited %d: %s", res.StatusCode, logs,
			)
		}
		return logs, nil
	case err := <-wait.Error:
		return "", err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func readContainerLogs(
	ctx context.Context, cli *client.Client, id string,
) (string, error) {
	res, err := cli.ContainerLogs(ctx, id, client.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
	})
	if err != nil {
		return "", err
	}
	defer res.Close()
	var out bytes.Buffer
	if _, err := stdcopy.StdCopy(&out, &out, res); err != nil {
		return out.String(), err
	}
	return out.String(), nil
}

// runtimePlatformLabel is the provenance platform value for the explicit
// build target this host produces.
func runtimePlatformLabel() string { return "linux/" + runtime.GOARCH }

func assertBuiltPlatform(t *testing.T, osName, architecture string) {
	t.Helper()
	if osName != "linux" || architecture != runtime.GOARCH {
		t.Fatalf(
			"built image platform = %s/%s, want linux/%s",
			osName, architecture, runtime.GOARCH,
		)
	}
}

// assertHardenedHostConfig checks the daemon-applied HostConfig against the
// hardened baseline the production defaults must produce.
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
	if hc.NetworkMode == "host" ||
		strings.HasPrefix(string(hc.NetworkMode), "container:") {
		t.Errorf(
			"network mode = %q, want an isolated workload network",
			hc.NetworkMode,
		)
	}
	if !hasSecurityOpt(hc.SecurityOpt, noNewPrivileges) {
		t.Errorf(
			"security opts = %v, want %s", hc.SecurityOpt, noNewPrivileges,
		)
	}
	for _, opt := range hc.SecurityOpt {
		if opt != noNewPrivileges {
			t.Errorf(
				"unexpected security opt %q (default seccomp must be preserved)",
				opt,
			)
		}
	}
	if len(hc.Binds) != 0 {
		t.Errorf("expected no host binds, got %v", hc.Binds)
	}
	if len(hc.VolumesFrom) != 0 {
		t.Errorf("expected no volumes-from, got %v", hc.VolumesFrom)
	}
	if len(hc.Devices) != 0 || len(hc.DeviceRequests) != 0 {
		t.Errorf(
			"expected no device access, got devices=%v requests=%v",
			hc.Devices, hc.DeviceRequests,
		)
	}
	for _, m := range hc.Mounts {
		if m.Type == mount.TypeBind && !m.ReadOnly {
			t.Errorf("bind mount %q at %q is writable", m.Source, m.Target)
		}
		if m.Type == mount.TypeBind && isContainerRuntimeSocket(m.Source) {
			t.Errorf(
				"container runtime socket %q is mounted into the workload",
				m.Source,
			)
		}
	}
	if len(hc.PortBindings) != 0 {
		t.Errorf(
			"expected no host port bindings, got %v", hc.PortBindings,
		)
	}
}

func assertBaselineTmpVolume(t *testing.T, mounts []mount.Mount) {
	t.Helper()
	m, ok := mountAt(mounts, tmpVolumeTarget)
	if !ok {
		t.Fatalf(
			"baseline mounts = %v, want an anonymous volume at %s",
			mounts, tmpVolumeTarget,
		)
	}
	if m.Type != mount.TypeVolume || m.Source != "" || m.ReadOnly ||
		m.VolumeOptions != nil {
		t.Errorf(
			"baseline /tmp mount = %+v, want an anonymous writable volume",
			m,
		)
	}
}

func mountAt(mounts []mount.Mount, target string) (mount.Mount, bool) {
	for _, m := range mounts {
		if m.Target == target {
			return m, true
		}
	}
	return mount.Mount{}, false
}

func hasSecurityOpt(opts []string, want string) bool {
	for _, opt := range opts {
		if opt == want {
			return true
		}
	}
	return false
}

func isLowPortCapability(capability string) bool {
	return capability == lowPortCapability ||
		capability == "CAP_"+lowPortCapability
}

func isContainerRuntimeSocket(source string) bool {
	base := filepath.Base(source)
	return base == "docker.sock" || base == "podman.sock" ||
		base == "containerd.sock"
}

func hasEntry(entries []string, want string) bool {
	for _, entry := range entries {
		if entry == want {
			return true
		}
	}
	return false
}

// isIndexMediaType reports whether an OCI/Docker media type is a multi-platform
// index (manifest list), the shape a pinned runtime resolves to.
func isIndexMediaType(mediaType string) bool {
	switch mediaType {
	case "application/vnd.oci.image.index.v1+json",
		"application/vnd.docker.distribution.manifest.list.v2+json":
		return true
	default:
		return false
	}
}

// stubAuthProvider is a RegistryAuthProvider returning a fixed encoded header
// for every reference; it records what it was asked about.
type stubAuthProvider struct {
	encoded  string
	err      error
	requests []string
}

func (s *stubAuthProvider) EncodedAuthFor(
	_ context.Context, imageRef string,
) (string, error) {
	s.requests = append(s.requests, imageRef)
	if s.err != nil {
		return "", s.err
	}
	return s.encoded, nil
}

// newAppFromTemplate writes and parses a template so Prepare derives handler
// modules exactly as the production loader would.
func newAppFromTemplate(
	t *testing.T, name, dir, templateYAML string,
) app.App {
	t.Helper()
	writeFile(t, dir, "template.yaml", templateYAML)
	tmpl, err := app.ParseTemplate([]byte(templateYAML))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return app.App{Name: name, Dir: dir, Template: tmpl}
}

// mPrepare builds a dependency-bearing app through a fresh State-coordinated
// Manager, mirroring the worker's dependency coordination for dep-bearing
// prepares. Dependency-free fixtures use plainPrepare instead.
func mPrepare(
	ctx context.Context, t *testing.T, fn app.App,
) (*Prepared, error) {
	t.Helper()
	m, err := NewManager(
		testutil.DiscardLogger(), nil, "test-host",
		WithDependencyImageCoordinator(stateDepCoordinator{
			st: testutil.OpenState(t, testutil.NewStateDSN(t)),
		}),
	)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer m.Close()
	return m.Prepare(ctx, fn)
}

// plainPrepare builds a dependency-free app through a fresh uncoordinated
// Manager, so a simple Prepare needs neither PostgreSQL nor an application
// network.
func plainPrepare(
	ctx context.Context, t *testing.T, fn app.App,
) (*Prepared, error) {
	t.Helper()
	m, err := NewManager(testutil.DiscardLogger(), nil, "test-host")
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer m.Close()
	return m.Prepare(ctx, fn)
}

// buildServiceHost stages a long-lived nodejs24.x service fixture alongside a
// trivial invocation handler and returns the app plus its prepared image ref.
func buildServiceHost(
	t *testing.T, ctx context.Context, fnName string,
) (app.App, string) {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js",
		"export function hi(e, context){ console.log('hi'); }\n")
	writeFileIn(t, dir, "app/service.js", `
process.on("SIGTERM", () => process.exit(0));
console.log("started");
setInterval(() => {}, 1 << 30);
`)
	fn := app.App{
		Name:     fnName,
		Dir:      dir,
		Template: &app.Template{Runtime: "nodejs24.x"},
	}
	prepared, err := plainPrepare(ctx, t, fn)
	if err != nil {
		t.Fatalf("prepare %s: %v", fnName, err)
	}
	return fn, prepared.Image
}

// dependencyRefFromImage returns the relay.dependency label the built app image
// records for its parent layer. The label is production data, so this proves
// the content-addressed identity without recomputing the fingerprint from
// package-private planning internals.
func dependencyRefFromImage(
	t *testing.T, ctx context.Context, cli *client.Client, image string,
) string {
	t.Helper()
	insp, err := cli.ImageInspect(ctx, image)
	if err != nil {
		t.Fatalf("inspect prepared image %s: %v", image, err)
	}
	var labels map[string]string
	if insp.Config != nil {
		labels = insp.Config.Labels
	}
	ref := labels["relay.dependency"]
	if ref == "" {
		t.Fatalf(
			"prepared image %s carries no relay.dependency label", image,
		)
	}
	return ref
}

// spanRecorder pairs the in-memory exporter with the provider so tests can
// force-flush before reading.
type spanRecorder struct {
	exp      *tracetest.InMemoryExporter
	provider *tracing.Provider
}

func withSpanRecorder(t *testing.T) *spanRecorder {
	t.Helper()
	t.Setenv("OTEL_SDK_DISABLED", "")
	prev := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	exp := tracetest.NewInMemoryExporter()
	provider, err := tracing.Setup(
		context.Background(), testutil.DiscardLogger(),
		tracing.WithExporter(exp),
	)
	if err != nil {
		t.Fatalf("tracing.Setup: %v", err)
	}
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(prev)
		otel.SetTextMapPropagator(prevProp)
	})
	return &spanRecorder{exp: exp, provider: provider}
}

func (r *spanRecorder) spans(t *testing.T) tracetest.SpanStubs {
	t.Helper()
	if err := r.provider.ForceFlush(context.Background()); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}
	return r.exp.GetSpans()
}

// raceGate is a deterministic one-shot entry/release pair used to park a
// daemon call at a precise boundary. It is test-only synchronization: the
// entered channel closes at the exact request entry, never after a delay.
type raceGate struct {
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
}

func newRaceGate() *raceGate {
	return &raceGate{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (g *raceGate) wait(t *testing.T, what string) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(30 * time.Second):
		t.Fatalf("%s was never entered", what)
	}
}

func (g *raceGate) releaseAll() {
	g.releaseOnce.Do(func() { close(g.release) })
}

func (g *raceGate) parked(req *http.Request) {
	select {
	case <-g.release:
	case <-req.Context().Done():
	}
}

// nodePnpmLockPicocolors is the committed lock for
// {"dependencies":{"picocolors":"^1.0.0"}}.
const nodePnpmLockPicocolors = `lockfileVersion: '9.0'

settings:
  autoInstallPeers: true
  excludeLinksFromLockfile: false

importers:

  .:
    dependencies:
      picocolors:
        specifier: ^1.0.0
        version: 1.1.1

packages:

  picocolors@1.1.1:
    resolution: {integrity: sha512-xceH2snhtb5M9liqDsmEw56le376mTZkEX/jEb/RxNFyegNul7eNslCXP9FDj/Lcu0X8KEyMceP2ntpaHrDEVA==}

snapshots:

  picocolors@1.1.1: {}
`

// nodePnpmLockEmpty is a valid lock with no dependencies.
const nodePnpmLockEmpty = `lockfileVersion: '9.0'

settings:
  autoInstallPeers: true
  excludeLinksFromLockfile: false

importers:

  .: {}
`

// nodePnpmLockPicocolorsMs is the lock for
// {"dependencies":{"picocolors":"^1.0.0","ms":"2.1.3"}}.
const nodePnpmLockPicocolorsMs = `lockfileVersion: '9.0'

settings:
  autoInstallPeers: true
  excludeLinksFromLockfile: false

importers:

  .:
    dependencies:
      ms:
        specifier: 2.1.3
        version: 2.1.3
      picocolors:
        specifier: ^1.0.0
        version: 1.1.1

packages:

  ms@2.1.3:
    resolution: {integrity: sha512-6FlzubTLZG3J2a/NVCAleEhjzq5oxgHyaCU9yYXvcLsvoVaHJq/s5xXI6/XXP6tz7R9xAOtHnSO/tXtF3WRTlA==}

  picocolors@1.1.1:
    resolution: {integrity: sha512-xceH2snhtb5M9liqDsmEw56le376mTZkEX/jEb/RxNFyegNul7eNslCXP9FDj/Lcu0X8KEyMceP2ntpaHrDEVA==}

snapshots:

  ms@2.1.3: {}
  picocolors@1.1.1: {}
`
