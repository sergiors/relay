//go:build !integration && !e2e

package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"relay/internal/processlock"
)

// TestDefaultFixtureRejectsStateAccess pins the default fixture's state
// contract: OpenState must fail loudly with exactly errUnexpectedStateAccess,
// naming stateTestDeps, and return no handle. The fixture neither opens nor
// depends on PostgreSQL, so the test passes with or without a reachable server;
// a regression that makes testDeps need a database fails the state-backed
// integration suite, which fails (never skips) without one.
func TestDefaultFixtureRejectsStateAccess(t *testing.T) {
	st, _, err := testDeps(t).OpenState(context.Background())
	if !errors.Is(err, errUnexpectedStateAccess) {
		t.Fatalf("OpenState err = %v, want the fixture's unexpected-state-access error", err)
	}
	if !strings.Contains(err.Error(), "stateTestDeps") {
		t.Fatalf("OpenState err %q must name the real-state fixture it requires", err)
	}
	if st != nil {
		t.Fatalf("OpenState returned a handle %v alongside its error", st)
	}
}

// Root --help/-h renders the COMMANDS block listing every documented command
// and the global help option, to stdout, exiting 0. This follows the
// user-required pattern: build the tree with New (an injected buffer writer and
// deps), then call cmd.Run directly with a ctx and args including the program
// name — no global stdout swapping or subprocess.
func TestRootHelp(t *testing.T) {
	commands := []string{"start", "app", "dlq", "secret", "git", "stats", "health"}
	for _, flag := range []string{"--help", "-h"} {
		var output bytes.Buffer
		cmd := New(slog.New(slog.NewTextHandler(io.Discard, nil)), &output, testDeps(t))
		err := cmd.Run(context.Background(), []string{"relay", flag})
		if err != nil {
			t.Fatalf("%s: err = %v, want nil", flag, err)
		}
		out := output.String()
		// Scope to the COMMANDS block: the root Usage line also contains words
		// like "app", so an unanchored search would not prove listing.
		idx := strings.Index(out, "COMMANDS:")
		if idx < 0 {
			t.Fatalf("%s: help has no COMMANDS section:\n%s", flag, out)
		}
		block := out[idx:]
		for _, name := range commands {
			if !strings.Contains(block, name) {
				t.Fatalf("%s: COMMANDS block missing %q:\n%s", flag, name, out)
			}
		}
		if !strings.Contains(out, "--help, -h") {
			t.Fatalf("%s: help missing the global --help option:\n%s", flag, out)
		}
	}
}

// Root help lists the start command first among the administrative commands.
func TestRootHelpContainsStart(t *testing.T) {
	out, _, err := runCLI(t, "", "--help")
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	// Only consider the COMMANDS block; the root Usage line ("Run
	// event-driven apps") also contains the word "app", so an unanchored
	// index of the whole output would point at the header.
	cmds := out
	if i := strings.Index(cmds, "COMMANDS:"); i >= 0 {
		cmds = cmds[i:]
	}
	si := strings.Index(cmds, "start")
	fi := strings.Index(cmds, "app")
	if si == -1 || fi == -1 || si > fi {
		t.Fatalf("start should be listed before app:\n%s", out)
	}
}

// TestHelpAndArgumentValidationRunWithoutReachableDatabase pins that help
// rendering and argument validation never touch state: --help succeeds and
// `start extra` reports the arity usage error, never the fixture's state-access
// error, so a regression that routes these paths through the database fails
// here. TEST_DATABASE_URL is set to an unreachable address only as a defensive
// tripwire: the database-free fixture itself does not consult it, so no
// database is required or touched.
func TestHelpAndArgumentValidationRunWithoutReachableDatabase(t *testing.T) {
	t.Setenv("TEST_DATABASE_URL",
		"postgres://relay:relay@127.0.0.1:1/relay?sslmode=disable")

	if _, _, err := runCLI(t, "", "--help"); err != nil {
		t.Fatalf("--help: err = %v, want nil without a reachable database", err)
	}
	_, _, err := runCLI(t, "", "start", "extra")
	if err == nil || !strings.Contains(err.Error(), "start: too many arguments") {
		t.Fatalf("start extra: err = %v, want the arity usage error without a reachable database",
			err)
	}
}

// TestStartHelpDoesNotStartWorker verifies `relay start --help` succeeds
// (exit 0) without invoking the worker startup callback: help rendering is
// purely informational, so reaching deps.Start would launch the runtime as a
// side effect of asking for help. The test deliberately asserts only behavior,
// not fixed help text.
func TestStartHelpDoesNotStartWorker(t *testing.T) {
	deps := testDeps(t)
	called := false
	deps.Start = func(context.Context, *slog.Logger) error { called = true; return nil }

	_, _, err := runCLIWithDeps(t, deps, "", "start", "--help")
	if err != nil {
		t.Fatalf("start --help: err = %v, want nil", err)
	}
	if called {
		t.Fatal("start --help must not invoke the worker startup path")
	}
}

// TestStartTooManyArgs verifies `relay start extra` is a usage error (exit 2).
func TestStartTooManyArgs(t *testing.T) {
	_, _, err := runCLI(t, "", "start", "extra")
	if err == nil || !strings.Contains(err.Error(), "start: too many arguments") {
		t.Fatalf("returned error missing usage message: %v", err)
	}
}

// TestStartCreatesRuntimeDirBeforeLock verifies the ephemeral runtime directory
// is created before the lock is taken: the injected lock points at a missing
// nested directory, and `relay start` must create it (so both the lock file and
// the worker's later socket bind have their parent).
func TestStartCreatesRuntimeDirBeforeLock(t *testing.T) {
	deps := testDeps(t)
	deps.LockPath = filepath.Join(t.TempDir(), "run", "relay", "relay.lock")

	called := false
	deps.Start = func(context.Context, *slog.Logger) error { called = true; return nil }

	if _, _, err := runCLIWithDeps(t, deps, "", "start"); err != nil {
		t.Fatalf("start: err = %v, want nil", err)
	}
	if !called {
		t.Fatal("start did not delegate to the worker startup path")
	}
	if info, err := os.Stat(filepath.Dir(deps.LockPath)); err != nil || !info.IsDir() {
		t.Fatalf("runtime dir %s not created (err=%v)", filepath.Dir(deps.LockPath), err)
	}
}

// TestStartDelegatesToWorker verifies the "start" command dispatches to the
// worker startup path without actually launching the runtime.
func TestStartDelegatesToWorker(t *testing.T) {
	deps := testDeps(t)
	called := false
	deps.Start = func(context.Context, *slog.Logger) error { called = true; return nil }

	if _, _, err := runCLIWithDeps(t, deps, "", "start"); err != nil {
		t.Fatalf("start: err = %v, want nil", err)
	}
	if !called {
		t.Fatal("start did not delegate to the worker startup path")
	}
}

// TestStartForwardsActionContextCancellation pins the caller-owned context
// contract of `relay start`: the action context the command runs with is the
// one handed to deps.Start, so the process-level signal context in cmd/main.go
// reaches the worker unchanged (Start observes cancellation the moment the
// action context is cancelled), and a worker that returns nil on cancellation
// keeps the command result nil — the graceful-stop path.
func TestStartForwardsActionContextCancellation(t *testing.T) {
	deps := testDeps(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	entered := make(chan struct{})
	var errAtEntry error
	deps.Start = func(actionCtx context.Context, _ *slog.Logger) error {
		errAtEntry = actionCtx.Err()
		close(entered)
		// Blocks until cancellation propagates into the action context; the
		// worker then reports the graceful stop.
		<-actionCtx.Done()
		return nil
	}

	var out bytes.Buffer
	done := make(chan error, 1)
	go func() {
		cmd := New(slog.New(slog.NewTextHandler(io.Discard, nil)), &out, deps)
		done <- cmd.Run(ctx, []string{"relay", "start"})
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("relay start never reached the worker startup path")
	}
	if errAtEntry != nil {
		t.Fatalf("action context was already cancelled at dispatch: %v", errAtEntry)
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("start returned %v after cancellation, want nil (graceful stop)", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not propagate into the worker's action context")
	}
}

// TestStartPassesInjectedLoggerToWorker pins that `relay start` threads the
// process logger into the worker startup path unchanged. Unlike the short-lived
// administrative commands, start MUST preserve normal worker operational logs,
// so the logger passed to New is the exact logger handed to the injected
// runner (never nil, never a discard).
func TestStartPassesInjectedLoggerToWorker(t *testing.T) {
	deps := testDeps(t)
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	var got *slog.Logger
	deps.Start = func(_ context.Context, l *slog.Logger) error {
		got = l
		// Emulate a worker operational log; it must land on the injected logger.
		l.Info("worker operational log")
		return nil
	}

	if _, _, err := runCLIWithLoggerAndDeps(t, logger, deps, "", "start"); err != nil {
		t.Fatalf("start: err = %v, want nil", err)
	}
	if got != logger {
		t.Fatal("start did not pass the injected process logger to the worker startup path")
	}
	if !strings.Contains(logs.String(), "worker operational log") {
		t.Fatalf("worker operational log did not reach the injected logger:\n%s", logs.String())
	}
}

// TestInformationalCommandsNeverStartWorker pins that no informational CLI
// command accidentally starts the runtime.
func TestInformationalCommandsNeverStartWorker(t *testing.T) {
	deps := testDeps(t)
	called := false
	deps.Start = func(context.Context, *slog.Logger) error { called = true; return nil }

	// --help and an unknown command must not reach the injected runner.
	_, _, _ = runCLIWithDeps(t, deps, "", "--help")
	_, _, _ = runCLIWithDeps(t, deps, "", "bogus")
	if called {
		t.Fatal("informational CLI commands must not start the worker")
	}
}

// TestStartAlreadyRunning verifies that when the process lock is already held,
// `relay start` returns the concise operator-facing error without invoking the
// worker startup path (no stack trace, no runtime side effects).
func TestStartAlreadyRunning(t *testing.T) {
	deps := testDeps(t)
	held, err := processlock.Acquire(deps.LockPath)
	if err != nil {
		t.Fatalf("pre-acquire lock: %v", err)
	}
	defer held.Close()

	called := false
	deps.Start = func(context.Context, *slog.Logger) error { called = true; return nil }

	_, _, err = runCLIWithDeps(t, deps, "", "start")
	if err == nil || err.Error() != "relay start is already running" {
		t.Fatalf("err = %v, want %q", err, "relay start is already running")
	}
	if called {
		t.Fatal("already-running start must not invoke the worker startup path")
	}
}

// TestStartRuntimeDirCreationFailure verifies a failure to create the runtime
// directory (its parent is a regular file) surfaces a clear error before the
// worker startup path runs.
func TestStartRuntimeDirCreationFailure(t *testing.T) {
	deps := testDeps(t)
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatalf("seed blocker: %v", err)
	}
	deps.LockPath = filepath.Join(blocker, "relay.lock")

	called := false
	deps.Start = func(context.Context, *slog.Logger) error { called = true; return nil }

	_, _, err := runCLIWithDeps(t, deps, "", "start")
	if err == nil || !strings.Contains(err.Error(), "cannot create runtime dir") {
		t.Fatalf("err = %v, want 'cannot create runtime dir'", err)
	}
	if called {
		t.Fatal("start must not delegate to the worker when the runtime dir cannot be created")
	}
}

// TestStartReleasesLockAfterRun verifies the deferred release: once a start run
// returns, the lock is free again for a subsequent run.
func TestStartReleasesLockAfterRun(t *testing.T) {
	deps := testDeps(t)
	deps.Start = func(context.Context, *slog.Logger) error { return nil }

	for i := 0; i < 2; i++ {
		if _, _, err := runCLIWithDeps(t, deps, "", "start"); err != nil {
			t.Fatalf("start run %d: %v", i+1, err)
		}
	}
}

// TestStartPropagatesWorkerError verifies the worker's Run error is returned
// unchanged to the command layer (cmd/main.go owns printing and exit), and that
// the deferred lock release still runs on the failure path so a subsequent run
// is not blocked by a failed one.
func TestStartPropagatesWorkerError(t *testing.T) {
	deps := testDeps(t)
	workerErr := errors.New("worker failed")
	deps.Start = func(context.Context, *slog.Logger) error { return workerErr }

	_, _, err := runCLIWithDeps(t, deps, "", "start")
	if !errors.Is(err, workerErr) {
		t.Fatalf("err = %v, want %v", err, workerErr)
	}

	// The deferred lock release must have run: a second start must not report
	// "already running" from the failed first run.
	if _, _, err := runCLIWithDeps(t, deps, "", "start"); !errors.Is(err, workerErr) {
		t.Fatalf("second start err = %v, want %v (lock must be released)", err, workerErr)
	}
}

// TestStartFailureClassification pins the process-boundary marker: a start
// lifecycle error is classified (and remains errors.Is-compatible with its
// cause) while an administrative command's error is not. cmd/main.go uses this
// single classification to choose structured reporting instead of inspecting
// argv.
func TestStartFailureClassification(t *testing.T) {
	deps := testDeps(t)
	workerErr := errors.New("state: open failed: connection refused")
	deps.Start = func(context.Context, *slog.Logger) error { return workerErr }

	_, _, err := runCLIWithDeps(t, deps, "", "start")
	if !IsStartFailure(err) {
		t.Fatalf("start error %v was not classified as a start failure", err)
	}
	if !errors.Is(err, workerErr) {
		t.Fatalf("start classification lost the wrapped cause: %v", err)
	}
	if got, want := err.Error(), workerErr.Error(); got != want {
		t.Fatalf("start error text = %q, want the wrapped cause %q", got, want)
	}

	if _, _, err := runCLIWithDeps(t, testDeps(t), "", "bogus"); IsStartFailure(err) {
		t.Fatalf("administrative error %v must not be classified as a start failure", err)
	}
}

// TestStatelessAdminCommandsDoNotAcquireLockWithoutDatabase pins the non-start
// lock contract for commands that never read state (git, secret): with the
// start lock held elsewhere, both succeed and the lock file is neither
// recreated nor modified. TEST_DATABASE_URL is set to an unreachable address
// only as a defensive tripwire: the database-free fixture itself does not
// consult it, and these commands never read state. The state-backed sibling
// TestNonStartCommandsDoNotAcquireLock covers only state-reading commands in
// the integration suite (where it fails without PostgreSQL); the default
// database-free suite keeps a lock regression guard here.
func TestStatelessAdminCommandsDoNotAcquireLockWithoutDatabase(t *testing.T) {
	t.Setenv("TEST_DATABASE_URL",
		"postgres://relay:relay@127.0.0.1:1/relay?sslmode=disable")

	deps := testDeps(t)
	held, err := processlock.Acquire(deps.LockPath)
	if err != nil {
		t.Fatalf("pre-acquire lock: %v", err)
	}
	defer held.Close()

	// The lock file exists (created by Acquire) and is held; capture its
	// identity so the commands can be proven not to recreate or modify it.
	before, err := os.Stat(deps.LockPath)
	if err != nil {
		t.Fatalf("stat held lock: %v", err)
	}

	for _, args := range [][]string{
		{"git", "status"},
		{"secret", "ls"},
	} {
		if _, _, err := runCLIWithDeps(t, deps, "", args...); err != nil {
			t.Fatalf("%v: err = %v, want nil (held lock must not matter)", args, err)
		}
	}

	after, err := os.Stat(deps.LockPath)
	if err != nil {
		t.Fatalf("stat lock after stateless admin commands: %v", err)
	}
	if !os.SameFile(before, after) {
		t.Fatal("stateless admin commands replaced the lock file; they must not touch it")
	}
	if !after.ModTime().Equal(before.ModTime()) {
		t.Fatal("stateless admin commands modified the lock file; they must not touch it")
	}
}
