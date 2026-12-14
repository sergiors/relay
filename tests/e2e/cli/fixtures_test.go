//go:build e2e

// Command-level fixtures for the black-box CLI E2E suite: the dependency
// builder (temp filesystem paths, per-test PostgreSQL schemas, socket paths),
// the command runner over the public cli.New/cli.Run surface, and the seeding
// helpers the command tests share. Everything here drives exported production
// API only; the private renderers and seams stay with the package-local tests
// in internal/cli. The worker-socket pool snapshotter is the one declared in
// health_e2e_test.go (same package, same shape).
package cli_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cliexit "github.com/urfave/cli/v3"

	"relay/internal/app"
	"relay/internal/cli"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// errUnexpectedStateAccess is the default test fixture's state-opener error.
// testDeps is deliberately database-free: OpenState returns this error without
// opening PostgreSQL, so tests that never touch state (help, start, health,
// DLQ, git, secrets) need no database. Tests that genuinely read or write
// state opt in with stateTestDeps. The optional command-local seams stay
// zero-valued, so each test that wants them sets the field on its own
// dependencies instead of mutating any package state.
var errUnexpectedStateAccess = errors.New(
	"cli test fixture: unexpected state access; use stateTestDeps for state-backed tests")

// testDeps builds database-free dependencies: temp filesystem locations for
// every owned path, a never-dialed state opener, and a no-op start seam (the
// tests dispatch override deps.Start directly).
func testDeps(t *testing.T) cli.Dependencies {
	t.Helper()
	dir := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "relay-cli-sock-")
	if err != nil {
		t.Fatalf("short temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	return cli.Dependencies{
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
		Start:          func(context.Context, *slog.Logger) error { return nil },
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

// runCLIWithDeps is runCLI against caller-built dependencies.
func runCLIWithDeps(t *testing.T, deps cli.Dependencies, stdin string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	return runCLIWithLoggerAndDeps(t, testutil.DiscardLogger(), deps, stdin, args...)
}

// runCLIWithLogger runs with a caller-supplied process logger and the default
// database-free dependencies.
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
func runCLIWithLoggerAndDeps(t *testing.T, logger *slog.Logger, deps cli.Dependencies, stdin string, args ...string) (
	stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	cmd := cli.New(logger, &out, deps)
	cmd.Reader = strings.NewReader(stdin)
	cmd.ErrWriter = &errOut
	err = cmd.Run(t.Context(), append([]string{"relay"}, args...))
	return out.String(), errOut.String(), err
}

// normWS collapses runs of whitespace (including newlines) in s to single
// spaces, so assertions on tabwriter-rendered tables stay independent of column
// padding. Exact-alignment contract anchors are kept in the dedicated render
// tests (e.g. TestPrintStats).
func normWS(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// noPoolProvider is the in-process provider shape that answers every app with
// not-found: wired but unable to resolve a live pool (an embedding host or test
// exists, but this app's pool does not).
func noPoolProvider(string) (runtime.PoolSnapshot, bool) {
	return runtime.PoolSnapshot{}, false
}

// pinnedCLI and otherDigestCLI are shape-valid digest fixtures (the CLI package
// has no runtime-package digest helper).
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
	var coder cliexit.ExitCoder
	if !errors.As(err, &coder) || coder.ExitCode() != 2 {
		t.Fatalf("err = %v (%T), want a cli.Exit code 2 usage error", err, coder)
	}
}

// setProductionDatabaseURI maps a test database DSN into Relay's production
// DATABASE_URI variable for E2E command paths that use the real openers. The
// isolated DSN is derived from TEST_DATABASE_URI by testutil.NewStateDSN; the
// two names stay distinct so the test database and the Relay process
// configuration cannot silently share a default endpoint.
func setProductionDatabaseURI(t *testing.T, dsn string) {
	t.Helper()
	t.Setenv("DATABASE_URI", dsn)
}

// stateTestDeps is the opt-in real-state fixture: testDeps plus an OpenState
// that opens a PostgreSQL handle on a fresh per-test schema. It is
// integration-only: testutil.NewStateDSN creates every test's own schema
// (dropped on cleanup after the handles opened on it close) and fails, rather
// than skips, when the database is unreachable. Only tests that genuinely read
// or write state should use it; the default testDeps stays database-free.
func stateTestDeps(t *testing.T) cli.Dependencies {
	deps, _ := stateTestDepsWithDSN(t)
	return deps
}

// stateTestDepsWithDSN is stateTestDeps plus the DSN its OpenState uses, for
// fixtures that must open their OWN node-scoped handle on the same schema:
// stats rows are keyed by node identity, so seeding NODE_ID's row (or another
// node's) needs a handle carrying that identity, not the fixture's identity-
// free admin handles.
func stateTestDepsWithDSN(t *testing.T) (cli.Dependencies, string) {
	t.Helper()
	deps := testDeps(t)
	dsn := testutil.NewStateDSN(t)
	deps.OpenState = func(ctx context.Context) (*state.State, func(), error) {
		st, err := state.Open(ctx, state.Options{DSN: dsn})
		if err != nil {
			return nil, nil, err
		}
		return st, func() { _ = st.Close() }, nil
	}
	return deps, dsn
}

// seedFencingToken persists fn's desired generation and returns the exact
// fencing token the write stored. Guarded writes must carry it; zero is a
// failed write and never persists.
func seedFencingToken(t *testing.T, st *state.State, fn app.App) state.FencingToken {
	t.Helper()
	fencingToken, err := st.RecordDiscovered(context.Background(), fn)
	if err != nil {
		t.Fatalf("RecordDiscovered(%q): %v", fn.Name, err)
	}
	if fencingToken <= 0 {
		t.Fatalf("RecordDiscovered(%q) returned fencing token %d, want positive",
			fn.Name, fencingToken)
	}
	return fencingToken
}

// recordSuccess gives name a usable persisted generation without reading the
// fencing token back from apps.fencing_token: the desired write returns the
// exact token and the success is conditioned on it.
func recordSuccess(
	t *testing.T,
	st *state.State,
	name, image, fingerprint string,
	preparedAt time.Time,
	fn app.App,
) state.FencingToken {
	t.Helper()
	fencingToken := seedFencingToken(t, st, fn)
	landed, err := st.RecordReconcileSuccess(context.Background(), name, image, fingerprint, preparedAt, fn, fencingToken)
	if err != nil {
		t.Fatalf("RecordReconcileSuccess(%q): %v", name, err)
	}
	if !landed {
		t.Fatalf("RecordReconcileSuccess(%q) did not persist with fencing token %d",
			name, fencingToken)
	}
	return fencingToken
}

// openTempState opens a fresh isolated state DB under per-test dependencies and
// returns it with those deps. It uses stateTestDeps because the returned handle
// and every command run with deps must read the same per-test schema.
func openTempState(t *testing.T) (*state.State, cli.Dependencies) {
	t.Helper()
	deps := stateTestDeps(t)
	st, cleanup, err := deps.OpenState(context.Background())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(cleanup)
	return st, deps
}

// seedTestState creates a temp state DB under test dependencies and populates a
// ready app and a pending one. It returns the opened state DB and the deps
// whose OpenState points at it, so command tests run with runCLIWithDeps read
// exactly what the test seeded.
func seedTestState(t *testing.T) (*state.State, cli.Dependencies) {
	t.Helper()
	st, deps := openTempState(t)

	tmpl, _ := app.ParseTemplate([]byte(`runtime: python3.14
resources:
  memory: 256MiB
  cpus: 0.5
  pids: 64
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
    timeout: 6s
  - handler: events.updated.handler
    pattern:
      event_name: [MODIFY]
    timeout: 20s
`))
	readyFn := app.App{Name: "user-events-python", Dir: filepath.Join(t.TempDir(), "x"), Template: tmpl}
	recordSuccess(t, st, "user-events-python", "relay-app-user-events-python",
		"abc123hash", time.Now(), readyFn)

	nodeTmpl, _ := app.ParseTemplate([]byte(`runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`))
	nodeFn := app.App{Name: "welcome-email-node", Dir: filepath.Join(t.TempDir(), "y"), Template: nodeTmpl}
	if _, err := st.RecordDiscovered(context.Background(), nodeFn); err != nil {
		t.Errorf("state write error: %v", err)
	}

	return st, deps
}
