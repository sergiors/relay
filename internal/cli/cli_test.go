package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/urfave/cli/v3"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/worker"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/state"
)

// errUnexpectedStateAccess is the default test fixture's state-opener error.
// It makes accidental state access fail loudly instead of silently opening
// PostgreSQL (or returning a fake success): a test that needs state must opt in
// with stateTestDeps.
var errUnexpectedStateAccess = errors.New(
	"cli test fixture: unexpected state access; use stateTestDeps for state-backed tests")

// testDeps returns the default CLI test dependencies. The worker socket,
// process lock, git paths, and secrets dir all live under fresh per-test temp
// locations. The socket lives under /tmp (not t.TempDir's /var/folders on
// macOS) to stay inside the ~104-byte Unix socket sun_path limit. It replaces
// the former package-level path globals (statePath, runtimeSocketPath,
// startLockPath, the git dirs, and secretsPath) with per-test values, so tests
// never touch /var/lib/relay or /run/relay. Start defaults to a no-op runner
// so an accidental `start` never launches the real worker; tests asserting
// dispatch override deps.Start directly.
//
// testDeps is deliberately database-free: OpenState returns
// errUnexpectedStateAccess without opening PostgreSQL, so tests that never
// touch state (help, start, health, DLQ, git, secrets) need no database. Tests
// that genuinely read or write state opt in with stateTestDeps. The optional
// command-local seams — the inspect pool provider (PoolSnapshotProvider) and
// the git sync transport override (GitCloneURL) — stay zero-valued, so each
// test that wants them sets the field on its own dependencies instead of
// mutating any package state.
func testDeps(t *testing.T) Dependencies {
	t.Helper()
	dir := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "relay-cli-sock-")
	if err != nil {
		t.Fatalf("short temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	return Dependencies{
		OpenState: func(context.Context) (*state.State, func(), error) {
			return nil, nil, errUnexpectedStateAccess
		},
		SocketPath: filepath.Join(sockDir, "relay.sock"),
		LockPath:   filepath.Join(dir, "relay.lock"),
		// Git and secrets paths under the same per-test temp root, so git and
		// secret commands never touch /var/lib/relay or the production store.
		GitConfigPath:  filepath.Join(dir, "git", "source.json"),
		GitCheckoutDir: filepath.Join(dir, "git", "checkout"),
		GitSSHDir:      filepath.Join(dir, "ssh"),
		GitAppsDir:     filepath.Join(dir, "apps"),
		SecretsDir:     filepath.Join(dir, "secrets"),
		Start:          func(*slog.Logger) error { return nil },
	}
}

// runCLI builds the command tree with New and runs it against args (which
// include the program name slot urfave's parser consumes) with test-
// controllable Reader/Writer/ErrWriter buffers, temp filesystem dependencies,
// and a discard logger, and returns the captured output/error streams plus the
// error the command tree returned. Errors flow into the returned error, not
// onto the injected ErrWriter — printing happens in cmd/main.go, which tests do
// not execute.
func runCLI(t *testing.T, stdin string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	return runCLIWithDeps(t, testDeps(t), stdin, args...)
}

// runCLIWithDeps is runCLI with caller-supplied dependencies, for tests that
// seed a state DB or hold a lock at paths the command must open.
func runCLIWithDeps(t *testing.T, deps Dependencies, stdin string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	return runCLIWithLoggerAndDeps(t, slog.New(slog.NewTextHandler(io.Discard, nil)), deps, stdin, args...)
}

// runCLIWithLogger runs the command tree with a caller-supplied process logger
// so tests can assert whether any messages reach slog versus the command writer.
// The writer/reader/error streams are the usual test buffers.
func runCLIWithLogger(t *testing.T, logger *slog.Logger, stdin string, args ...string) (
	stdout, stderr string, err error) {
	t.Helper()
	return runCLIWithLoggerAndDeps(t, logger, testDeps(t), stdin, args...)
}

// runCLIWithLoggerAndDeps is the shared implementation behind the runCLI
// variants: it builds the tree with New (the injected logger, an output buffer,
// and the supplied deps) and runs it against args. The Reader is always an
// injected strings.Reader, even for empty stdin, so a command never observes
// the test process's inherited stdin. Terminal behavior is exercised through
// direct helper calls that provide their own reader. Errors flow into the
// returned error, never onto the ErrWriter (printing happens in cmd/main.go).
func runCLIWithLoggerAndDeps(t *testing.T, logger *slog.Logger, deps Dependencies, stdin string, args ...string) (
	stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	cmd := New(logger, &out, deps)
	cmd.Reader = strings.NewReader(stdin)
	cmd.ErrWriter = &errOut
	err = cmd.Run(t.Context(), append([]string{"relay"}, args...))
	return out.String(), errOut.String(), err
}

// renderAppDetailForTest reads an app's persisted stats and renders the detail,
// mirroring appInspect's retrieval-and-render split for renderer-level tests.
func renderAppDetailForTest(
	t *testing.T, w io.Writer, st *state.State, detail state.Detail,
) state.AppStats {
	t.Helper()
	stats, _, err := st.ReadAppStats(context.Background(), detail.Name)
	if err != nil {
		t.Fatalf("read app stats for %q: %v", detail.Name, err)
	}
	if err := renderAppDetail(w, detail, stats); err != nil {
		t.Fatalf("render app detail for %q: %v", detail.Name, err)
	}
	return stats
}

// renderAppPoolForTest resolves live gauges and renders the Runtime pool
// section, mirroring the two steps appInspect performs.
func renderAppPoolForTest(
	t *testing.T,
	w io.Writer,
	name string,
	stats state.AppStats,
	provider PoolSnapshotProvider,
	socketPath string,
) {
	t.Helper()
	gauges, live := resolvePoolGauges(name, provider, socketPath)
	var liveGauges *poolGauges
	if live {
		liveGauges = &gauges
	}
	if err := renderRuntimePool(w, stats, liveGauges); err != nil {
		t.Fatalf("render runtime pool for %q: %v", name, err)
	}
}

// renderAppListForTest reads and renders app summaries, mirroring appList.
func renderAppListForTest(t *testing.T, w io.Writer, st *state.State) {
	t.Helper()
	rows, err := st.ReadAppSummaries(context.Background())
	if err != nil {
		t.Fatalf("read app summaries: %v", err)
	}
	if err := renderAppList(w, rows); err != nil {
		t.Fatalf("render app list: %v", err)
	}
}

// renderStatsForTest reads and renders the operational snapshot, mirroring the
// `relay stats` action.
func renderStatsForTest(t *testing.T, w io.Writer, st *state.State) {
	t.Helper()
	stats, _, err := st.ReadStats(context.Background())
	if err != nil {
		t.Fatalf("read stats: %v", err)
	}
	if err := renderStats(w, stats); err != nil {
		t.Fatalf("render stats: %v", err)
	}
}

// fakePoolSnapshotter is an in-memory worker.PoolSnapshotter for CLI tests, so
// the live query socket can be exercised without Docker or a runtime.Manager.
type fakePoolSnapshotter struct {
	pools map[string]runtime.PoolSnapshot
}

func (f fakePoolSnapshotter) PoolSnapshot(name string) (runtime.PoolSnapshot, bool) {
	s, ok := f.pools[name]
	return s, ok
}

// fakeReadinessChecker is a deterministic worker.ReadinessChecker for CLI
// health tests.
type fakeReadinessChecker struct {
	ready  bool
	reason string
}

func (f fakeReadinessChecker) Ready(context.Context) (bool, string) { return f.ready, f.reason }

// normWS collapses runs of whitespace (including newlines) in s to single
// spaces, so tabwriter column padding changes from label-length edits do not
// break assertions that care about label/value content rather than alignment.
// Exact-alignment contract anchors are kept in the dedicated render tests
// (e.g. TestPrintStats).
func normWS(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// noPoolProvider is the in-process provider shape that answers every app with
// not-found: wired but unable to resolve a live pool (an embedding host or test
// exists, but this app's pool does not).
func noPoolProvider(string) (runtime.PoolSnapshot, bool) {
	return runtime.PoolSnapshot{}, false
}

// dlqReplayRunnerOn wires the caller-built dependencies (deeper tests override
// deps.OpenDLQ afterwards) with the real runner over exec at deps.SocketPath.
// Two matching event rules: a replay must run only the recorded handler, not
// every matching rule.
func dlqReplayRunnerOn(t *testing.T, deps Dependencies, exec runner.Executor) Dependencies {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(`runtime: nodejs24.x
events:
  - handler: events.created.handler
    pattern: {}
  - handler: events.other.handler
    pattern: {}
`))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	prepared := runner.NewPrepared(
		app.App{Name: "user-events", Template: tmpl},
		&runtime.Prepared{Name: "user-events", Image: "x"},
		exec,
	)
	run := runner.New([]*runner.PreparedApp{prepared}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	startTestSocketWithReplayer(t, deps.SocketPath, run)
	return deps
}

// startTestSocketWithInvoker starts a real worker query socket at path with the
// given manual invoker, so the CLI's socket round trip is exercised end to end
// using the test's injected Dependencies.
func startTestSocketWithInvoker(t *testing.T, path string, invoker worker.AppInvoker) {
	t.Helper()
	s, err := worker.NewSocketServer(
		path,
		fakePoolSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetInvoker(invoker)
	t.Cleanup(func() { _ = s.Close() })
}

// startTestSocketWithReplayer starts a real worker query socket at path with the
// given DLQ replayer wired, so `relay dlq replay` can be exercised end to end
// against the live runner seam.
func startTestSocketWithReplayer(t *testing.T, path string, replayer worker.HandlerReplayer) {
	t.Helper()
	s, err := worker.NewSocketServer(
		path,
		fakePoolSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetReplayer(replayer)
	t.Cleanup(func() { _ = s.Close() })
}

// blockingReplayExecutor is a runner.Executor that records the handler it ran
// and blocks inside Execute until Release is called, so a test can hold one
// CLI's replay mid-execution while another operation races the held claim. The
// executor deliberately ignores its context: the worker does not cancel an
// executing replay when the CLI disconnects, so the block is broken only by the
// test's release, never by cancellation.
type blockingReplayExecutor struct {
	mu          sync.Mutex
	handlers    []string
	completed   bool
	entered     chan struct{}
	release     chan struct{}
	onceEnter   sync.Once
	onceRelease sync.Once
}

func newBlockingReplayExecutor() *blockingReplayExecutor {
	return &blockingReplayExecutor{entered: make(chan struct{}), release: make(chan struct{})}
}

func (e *blockingReplayExecutor) Execute(
	_ context.Context, _ *runtime.Prepared, handler string, _ []byte, _ []string,
) error {
	e.mu.Lock()
	e.handlers = append(e.handlers, handler)
	e.mu.Unlock()
	e.onceEnter.Do(func() { close(e.entered) })
	<-e.release
	e.mu.Lock()
	e.completed = true
	e.mu.Unlock()
	return nil
}

// Release unblocks the executing handler (idempotent: every caller shares one
// close, so double cleanup is safe).
func (e *blockingReplayExecutor) Release() { e.onceRelease.Do(func() { close(e.release) }) }

func (e *blockingReplayExecutor) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-e.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the replay handler was never entered; nothing is executing")
	}
}

func (e *blockingReplayExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.handlers)
}

func (e *blockingReplayExecutor) hasCompleted() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.completed
}

// dlqReplayExecutor records the exact handlers it executed, so the full-stack
// replay test proves only the recorded handler ran.
type dlqReplayExecutor struct {
	mu       sync.Mutex
	handlers []string
	payloads [][]byte
	fail     bool
}

func (e *dlqReplayExecutor) Execute(_ context.Context, _ *runtime.Prepared, handler string, eventJSON []byte, _ []string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.handlers = append(e.handlers, handler)
	e.payloads = append(e.payloads, append([]byte(nil), eventJSON...))
	if e.fail {
		return fmt.Errorf("handler boom")
	}
	return nil
}

func (e *dlqReplayExecutor) got() ([]string, [][]byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.handlers...), append([][]byte(nil), e.payloads...)
}

// pinnedCLI and otherDigestCLI are shape-valid digest fixtures for renderer
// unit tests (the CLI package has no runtime-package digest helper).
var (
	pinnedCLI      = "sha256:" + strings.Repeat("a", 64)
	otherDigestCLI = "sha256:" + strings.Repeat("b", 64)
)

// abbreviatedDigest returns the display-only abbreviation of a valid digest:
// "sha256:" plus the first 12 hex characters — the exact cell `runtime ls`,
// `runtime check`, and `runtime update --all` print unless --no-trunc is given.
// The length is spelled out (never taken from the production helper) so a
// change to the displayed width fails these tests loudly.
func abbreviatedDigest(digest string) string {
	return digest[:len("sha256:")+12]
}

// flattened collapses all whitespace runs to single spaces, so assertions on
// tabwriter-rendered tables stay independent of column padding.
func flattened(text string) string {
	return strings.Join(strings.Fields(text), " ")
}

// requireExitCode2 pins that a usage error is the cli.Exit(msg, 2) form: the
// message is exactly what cmd/main.go would print and the exit code is the
// usage-error code, not a generic failure.
func requireExitCode2(t *testing.T, err error, wantMessage string) {
	t.Helper()
	if err == nil || err.Error() != wantMessage {
		t.Fatalf("err = %v, want %q", err, wantMessage)
	}
	var coder cli.ExitCoder
	if !errors.As(err, &coder) || coder.ExitCode() != 2 {
		t.Fatalf("err = %v (%T), want a cli.Exit code 2 usage error", err, coder)
	}
}
