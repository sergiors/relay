//go:build e2e

// This file exercises the `relay health` command's real path — the CLI dialing
// the worker's control socket — end to end, through the public cli.New command
// tree and the public worker socket server only.
//
// It is excluded from the default suite by the e2e build tag and REQUIRES no
// external dependency: no Redis, no Docker, and no live deployment. `relay
// health` owns no dependency clients in the CLI process any more, so the worker
// socket is the only seam and a real SocketServer with a deterministic
// readiness checker is enough to drive it.
package cli_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"relay/internal/cli"
	"relay/internal/runtime"
	"relay/internal/worker"
)

// healthTestDeps returns the minimal public dependencies for the socket-backed
// health path: only the worker control socket, under a fresh /tmp directory
// (Unix sockets must stay inside the ~104-byte sun_path limit, which
// t.TempDir's /var/folders path on macOS exceeds). Every other seam stays
// zero-valued: `relay health` never reaches them, and a nil opener would fail
// the test loudly if it did.
func healthTestDeps(t *testing.T) cli.Dependencies {
	t.Helper()
	sockDir, err := os.MkdirTemp("/tmp", "relay-cli-sock-")
	if err != nil {
		t.Fatalf("temp socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	return cli.Dependencies{SocketPath: filepath.Join(sockDir, "relay.sock")}
}

// runHealthCLI runs the public command tree (cli.New + Run) against args with
// test-controllable Reader/Writer/ErrWriter buffers and a discard logger,
// returning the captured output/error streams plus the error the tree
// returned. Errors flow into the returned error, not onto the ErrWriter —
// printing happens in cmd/main.go, which this test does not execute.
func runHealthCLI(t *testing.T, deps cli.Dependencies, stdin string, args ...string) (
	stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	cmd := cli.New(slog.New(slog.NewTextHandler(io.Discard, nil)), &out, deps)
	cmd.Reader = strings.NewReader(stdin)
	cmd.ErrWriter = &errOut
	err = cmd.Run(t.Context(), append([]string{"relay"}, args...))
	return out.String(), errOut.String(), err
}

// fakePoolSnapshotter is an in-memory worker.PoolSnapshotter so the real
// socket server constructs without Docker or a runtime.Manager.
type fakePoolSnapshotter struct {
	pools map[string]runtime.PoolSnapshot
}

func (f fakePoolSnapshotter) PoolSnapshot(name string) (runtime.PoolSnapshot, bool) {
	s, ok := f.pools[name]
	return s, ok
}

// fakeReadinessChecker is a deterministic worker.ReadinessChecker for the
// health query.
type fakeReadinessChecker struct {
	ready  bool
	reason string
}

func (f fakeReadinessChecker) Ready(context.Context) (bool, string) {
	return f.ready, f.reason
}

// TestIntegrationHealthSocketBacked pins the real `relay health` path over a
// real worker socket: it is healthy while the worker answers ready, and fails
// with "worker not running" once the socket is gone — with no Redis or Docker
// involved at any point, proving the CLI no longer probes dependencies itself.
func TestIntegrationHealthSocketBacked(t *testing.T) {
	deps := healthTestDeps(t)

	s, err := worker.NewSocketServer(
		deps.SocketPath,
		fakePoolSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetReadiness(fakeReadinessChecker{ready: true})

	out, _, err := runHealthCLI(t, deps, "", "health")
	if err != nil {
		t.Fatalf("health with a ready worker failed: %v", err)
	}
	if out != "healthy\n" {
		t.Fatalf("health stdout = %q, want %q", out, "healthy\n")
	}

	// Stop the worker: health must now fail with the socket-based reason and
	// must not fall back to any direct dependency probe.
	if err := s.Close(); err != nil {
		t.Fatalf("close socket: %v", err)
	}
	_, _, err = runHealthCLI(t, deps, "", "health")
	if err == nil {
		t.Fatal("health with no worker must fail")
	}
	if !strings.Contains(err.Error(), "worker not running") {
		t.Fatalf("error = %q, want the socket-based worker not running error", err)
	}
	if strings.Contains(err.Error(), "redis") || strings.Contains(err.Error(), "docker") {
		t.Fatalf("error = %q must not mention direct dependency probes", err)
	}
}
