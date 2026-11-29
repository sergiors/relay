//go:build e2e

// Black-box E2E helpers for the runtime manager. newManager builds
// dependency-free apps with no coordinator and no application network;
// newCoordinatedManager adds the State-backed dependency-image coordinator for
// apps that build a dependency image. Both provision the node control network
// that execution requires, and no E2E fixture joins an optional application
// network. Every assertion reads the daemon through the exported Manager API or
// the Docker client; nothing here reaches into package-private runtime state.
package runtime_test

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"

	"relay/internal/app"
	relayruntime "relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// The Relay Docker label protocol. These are the stable wire values Relay
// stamps and reads; the E2E suite observes them as data, never as package
// internals.
const (
	labelType        = "relay.type"
	labelApp         = "relay.app"
	labelHandler     = "relay.handler"
	labelNodeID      = "relay.node_id"
	labelFingerprint = "relay.fingerprint"
	labelBindAddr    = "relay.bind_addr"

	containerTypeService = "service"

	tmpVolumeTarget = "/tmp"

	noNewPrivileges   = "no-new-privileges:true"
	lowPortCapability = "NET_BIND_SERVICE"

	appRepoPrefix = "relay-app-"
)

// Manager and its option/result types are aliased so migrated scenarios read
// like the original package-local suites while still using only exported API.
type (
	Manager          = relayruntime.Manager
	ManagerOption    = relayruntime.ManagerOption
	Prepared         = relayruntime.Prepared
	RunMeta          = relayruntime.RunMeta
	ServiceSpec      = relayruntime.ServiceSpec
	ServiceEndpoint  = relayruntime.ServiceEndpoint
	ServiceContainer = relayruntime.ServiceContainer
)

var (
	NewManager                     = relayruntime.NewManager
	WithNetworks                   = relayruntime.WithNetworks
	WithDependencyImageCoordinator = relayruntime.WithDependencyImageCoordinator
	WithRunMeta                    = relayruntime.WithRunMeta
	ErrImageInUse                  = relayruntime.ErrImageInUse
	ServiceEntry                   = relayruntime.ServiceEntry
	PnpmVersion                    = relayruntime.PnpmVersion
)

// repoRoot resolves the repository root from this source file's location
// (tests/e2e/runtime/helpers_test.go -> repo root) so example app directories
// resolve regardless of the invocation directory.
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
// and registers Close.
func newManager(t *testing.T) (*Manager, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(
		&buf, &slog.HandlerOptions{Level: slog.LevelDebug},
	))
	return newPlainManager(t, logger), &buf
}

// newCoordinatedManager is the State-backed fixture for E2E apps that build a
// dependency image; it creates no optional application network.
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
		t, logger, WithDependencyImageCoordinator(coord),
	), &buf
}

func newPlainManager(
	t *testing.T, logger *slog.Logger, opts ...ManagerOption,
) *Manager {
	t.Helper()
	m, err := NewManager(logger, nil, "test-host", opts...)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	ensureControlNetwork(t, m)
	t.Cleanup(func() { _ = m.Close() })
	return m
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
// runtime coordination seam. It is the small structural adapter production uses
// outside the runtime package; the semantics live in internal/state.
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

func countAppServiceContainers(
	ctx context.Context, cli *client.Client, appName, serviceName string,
) (int, error) {
	containers, err := listAppServiceContainers(ctx, cli, appName)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, c := range containers {
		if c.Labels["relay.service"] == serviceName {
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

func imageExistsInDaemon(
	cli *client.Client, ctx context.Context, ref string,
) bool {
	_, err := cli.ImageInspect(ctx, ref)
	return err == nil
}

// removeContainer removes a container, treating an already-removed container
// and a removal already in progress as success: AutoRemove routinely wins the
// race, and both outcomes mean the container will not outlive the call.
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

func cleanupImage(ctx context.Context, cli *client.Client, ref string) {
	_, _ = cli.ImageRemove(
		ctx, ref, client.ImageRemoveOptions{Force: true},
	)
}

// cleanupImagePrefixes removes the images a scenario created. An app-image
// scope ("relay-app-<name>[:...]") is resolved through the daemon-side
// relay.type=app + relay.app=<name> label filter and re-checked by repository
// name, so an unlabeled or foreign image is never removed. Any other argument
// is an exact tracked reference.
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
					cleanupImage(ctx, cli, tag)
				}
				continue
			}
			cleanupImage(ctx, cli, scope)
			if _, _, hasTag := strings.Cut(scope, ":"); !hasTag {
				cleanupImage(ctx, cli, scope+":latest")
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

// buildTestImage builds an image from an inline Dockerfile through the Engine
// API, for fixtures that are deliberately not Relay-owned (or whose image
// shape is fully under test control).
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

// retireAppImages retires fn's superseded images through the production
// primitives the runner's app-removal path drives. Transitional refusals
// (in-use, retiring, shutting down) are the normal skip state.
func retireAppImages(
	t *testing.T, ctx context.Context, m *Manager, fn string,
) int {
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
		if errors.Is(err, relayruntime.ErrImageInUse) ||
			errors.Is(err, relayruntime.ErrImageRetiring) ||
			errors.Is(err, relayruntime.ErrManagerShuttingDown) {
			t.Logf("retire %s: transitional skip: %v", tag, err)
			continue
		}
		t.Fatalf("RemoveImageNow(%s): %v", tag, err)
	}
	return removed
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
	prepared, err := mPrepare(ctx, t, fn)
	if err != nil {
		t.Fatalf("prepare %s: %v", fnName, err)
	}
	return fn, prepared.Image
}

func assertBuiltPlatform(t *testing.T, osName, architecture string) {
	t.Helper()
	if osName != "linux" || architecture != runtime.GOARCH {
		t.Fatalf(
			"built image platform = %s/%s, want linux/%s (the explicit build target)",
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

// mPrepare builds an app through a fresh coordinated Manager, mirroring the
// worker's dependency coordination for dep-bearing prepares.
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

// dependencyRefFromImage returns the relay.dependency label the built app image
// records for its parent layer. The label is production data, so this proves
// the same content-addressed identity without recomputing the fingerprint from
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

// failedBuildIntermediateIDs extracts the classic-builder intermediate
// containers a FAILED build retained, as started-minus-subsequently-removed
// IDs named by the daemon's own stream phrases.
func failedBuildIntermediateIDs(errText string) []string {
	var (
		started []string
		seen    = map[string]bool{}
		removed = map[string]bool{}
	)
	for line := range strings.SplitSeq(errText, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if id, ok := removedIntermediateID(line); ok {
			if seen[id] {
				removed[id] = true
			}
			continue
		}
		if id, ok := runningInIntermediateID(line); ok {
			if !seen[id] {
				seen[id] = true
				started = append(started, id)
			}
		}
	}
	var out []string
	for _, id := range started {
		if !removed[id] {
			out = append(out, id)
		}
	}
	return out
}

func runningInIntermediateID(line string) (string, bool) {
	line = strings.TrimSpace(strings.TrimPrefix(
		strings.TrimSpace(line), "--->",
	))
	line = strings.TrimSpace(line)
	rest, ok := strings.CutPrefix(line, "Running in ")
	if !ok {
		return "", false
	}
	id := strings.ToLower(strings.TrimSpace(rest))
	if !isContainerID(id) {
		return "", false
	}
	return id, true
}

func removedIntermediateID(line string) (string, bool) {
	line = strings.TrimSpace(strings.TrimPrefix(
		strings.TrimSpace(line), "--->",
	))
	line = strings.TrimSpace(line)
	rest, ok := strings.CutPrefix(line, "Removed intermediate container ")
	if !ok {
		return "", false
	}
	id := strings.ToLower(strings.TrimSpace(rest))
	if !isContainerID(id) {
		return "", false
	}
	return id, true
}

func isContainerID(id string) bool {
	if len(id) < 12 {
		return false
	}
	for _, r := range id {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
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
