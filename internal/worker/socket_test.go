//go:build !integration && !e2e

package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/dlq"
	"relay/internal/processlock"
	"relay/internal/runner"
	"relay/internal/runtime"
)

// fakeSnapshotter is an in-memory poolSnapshotter for socket tests, so the
// socket can be exercised without Docker or a runtime.Manager.
type fakeSnapshotter struct {
	pools map[string]runtime.PoolSnapshot
}

func (f *fakeSnapshotter) PoolSnapshot(name string) (runtime.PoolSnapshot, bool) {
	s, ok := f.pools[name]
	return s, ok
}

// shortTempDir returns a fresh temp directory under /tmp. It exists because
// t.TempDir() paths (under /var/folders on macOS) can exceed the ~104-byte
// Unix socket sun_path limit and make bind fail with EINVAL; /tmp keeps the
// path well under the limit.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "relay-sock-")
	if err != nil {
		t.Fatalf("short temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// testSocketPath returns a socket path under a short temp dir, so tests never
// touch the real /run/relay and never exceed the Unix socket path limit.
func testSocketPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(shortTempDir(t), "relay.sock")
}

// startTestSocket starts a SocketServer backed by pools at path.
func startTestSocket(t *testing.T, path string, pools map[string]runtime.PoolSnapshot) *SocketServer {
	t.Helper()
	return startTestSocketWithResetter(t, path, pools, nil)
}

// startTestSocketWithResetter starts a SocketServer backed by pools at path with
// an optional stats resetter, so the semantic reset command can be exercised.
func startTestSocketWithResetter(t *testing.T, path string, pools map[string]runtime.PoolSnapshot, resetter StatsResetter) *SocketServer {
	t.Helper()
	s, err := NewSocketServer(
		path,
		&fakeSnapshotter{pools: pools},
		resetter,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestRuntimeSocketCreatesParentAndBinds covers runtime directory creation plus
// bind: NewSocketServer creates a missing parent directory and leaves a
// socket file at path.
func TestRuntimeSocketCreatesParentAndBinds(t *testing.T) {
	path := filepath.Join(shortTempDir(t), "nested", "relay.sock")
	startTestSocket(t, path, nil)

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("%s is not a socket (mode %v)", path, info.Mode())
	}
}

// TestRuntimeSocketEnforcesPermissions covers the security hardening: the bound
// socket is owner-only, the created runtime directory is owner-only, and an
// existing directory whose mode was widened is tightened on startup.
func TestRuntimeSocketEnforcesPermissions(t *testing.T) {
	dir := shortTempDir(t)
	// Widen the directory (what an earlier version or a base image could leave).
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("widen dir: %v", err)
	}
	path := filepath.Join(dir, "relay.sock")
	startTestSocket(t, path, nil)

	sockInfo, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat socket: %v", err)
	}
	if got := sockInfo.Mode().Perm(); got != socketFilePerm {
		t.Fatalf("socket mode = %o, want %o", got, socketFilePerm)
	}

	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if got := dirInfo.Mode().Perm(); got != processlock.DirPerm {
		t.Fatalf("runtime dir mode = %o, want %o", got, processlock.DirPerm)
	}
}

// TestRuntimeSocketRefusesRegularFile covers the path-collision guard: a
// non-socket path (a regular file) is NOT removed and bind fails, so the socket
// layer can never delete a path it does not own.
func TestRuntimeSocketRefusesRegularFile(t *testing.T) {
	path := testSocketPath(t)
	if err := os.WriteFile(path, []byte("not a socket"), 0o600); err != nil {
		t.Fatalf("seed regular file: %v", err)
	}

	_, err := NewSocketServer(
		path,
		&fakeSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err == nil {
		t.Fatal("NewSocketServer over a regular file: want error, got nil")
	}

	// The file must still exist with its original contents.
	got, statErr := os.ReadFile(path)
	if statErr != nil {
		t.Fatalf("regular file must not be removed: %v", statErr)
	}
	if string(got) != "not a socket" {
		t.Fatalf("regular file contents = %q, want unchanged", got)
	}
}

// TestRuntimeSocketRefusesSymlink covers the Lstat guard: a symlink at the
// socket path is not followed and not deleted, even when it points at a plain
// file, so a symlink cannot be used to make the worker unlink another path.
func TestRuntimeSocketRefusesSymlink(t *testing.T) {
	dir := shortTempDir(t)
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("target"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	path := filepath.Join(dir, "relay.sock")
	if err := os.Symlink(target, path); err != nil {
		t.Fatalf("seed symlink: %v", err)
	}

	_, err := NewSocketServer(
		path,
		&fakeSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err == nil {
		t.Fatal("NewSocketServer over a symlink: want error, got nil")
	}

	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("symlink must not be removed: %v", err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "target" {
		t.Fatalf("symlink target must be untouched (got %q, err %v)", got, err)
	}
}

// TestRuntimeSocketReplacesStaleUnixSocket covers stale recovery for the real
// case: a leftover Unix socket with no listener (what a SIGKILLed worker leaves)
// is probed, found dead, removed, and replaced by a working socket.
func TestRuntimeSocketReplacesStaleUnixSocket(t *testing.T) {
	path := testSocketPath(t)
	// Bind then close the raw listener WITHOUT unlinking, emulating a killed
	// worker: the file remains but nothing accepts on it. Go's UnixListener
	// unlinks on Close unless told otherwise, so disable that to keep the
	// leftover file the stale path must handle.
	addr, err := net.ResolveUnixAddr("unix", path)
	if err != nil {
		t.Fatalf("resolve unix addr: %v", err)
	}
	ln, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatalf("seed listener: %v", err)
	}
	ln.SetUnlinkOnClose(false)
	if err := ln.Close(); err != nil {
		t.Fatalf("close seeded listener: %v", err)
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("stale socket file should remain after raw close: %v", err)
	}

	startTestSocket(t, path, map[string]runtime.PoolSnapshot{
		"fn": {App: "fn", Capacity: 2},
	})
	st, err := QueryRuntimeState(path, "fn")
	if err != nil {
		t.Fatalf("QueryRuntimeState after stale socket replacement: %v", err)
	}
	if st.Capacity != 2 {
		t.Fatalf("capacity = %d, want 2", st.Capacity)
	}
}

// TestRuntimeSocketRefusesActiveSocket covers the active-listener guard: a Unix
// socket that still accepts connections is left in place and bind fails, so the
// socket layer never steals a live worker's endpoint (the process lock normally
// prevents reaching this, but the guard must hold on its own).
func TestRuntimeSocketRefusesActiveSocket(t *testing.T) {
	path := testSocketPath(t)
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("seed listener: %v", err)
	}
	defer ln.Close()

	_, err = NewSocketServer(
		path,
		&fakeSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err == nil {
		t.Fatal("NewSocketServer over an active socket: want error, got nil")
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("active socket must not be removed: %v", err)
	}
}

// TestRuntimeSocketLiveStateIncludingZeros covers the live query: an existing
// pool with all-zero gauges is a KNOWN state (no error), distinct from an
// unknown app.
func TestRuntimeSocketLiveStateIncludingZeros(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, map[string]runtime.PoolSnapshot{
		"empty": {App: "empty", Capacity: 0, Containers: 0, Busy: 0, Idle: 0, Starting: 0},
		"busy":  {App: "busy", Capacity: 4, Containers: 3, Busy: 2, Idle: 1, Starting: 1},
	})

	empty, err := QueryRuntimeState(path, "empty")
	if err != nil {
		t.Fatalf("QueryRuntimeState(empty): %v", err)
	}
	if empty != (RuntimeState{}) {
		t.Fatalf("empty state = %+v, want all zeros", empty)
	}

	busy, err := QueryRuntimeState(path, "busy")
	if err != nil {
		t.Fatalf("QueryRuntimeState(busy): %v", err)
	}
	if busy.Capacity != 4 || busy.Containers != 3 || busy.Busy != 2 || busy.Idle != 1 || busy.Starting != 1 {
		t.Fatalf("busy state = %+v", busy)
	}
}

// TestRuntimeSocketUnknownApp covers the clean unknown-app answer:
// QueryRuntimeState wraps ErrUnknownApp and does not return a state.
func TestRuntimeSocketUnknownApp(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn"}})

	_, err := QueryRuntimeState(path, "ghost")
	if !errors.Is(err, ErrUnknownApp) {
		t.Fatalf("error = %v, want ErrUnknownApp", err)
	}
	if errors.Is(err, ErrRuntimeStateUnavailable) {
		t.Fatalf("unknown function must not be reported as unavailable: %v", err)
	}
}

// TestRuntimeSocketMalformedRequest covers the malformed frame path directly at
// the wire level: a non-JSON line, an absent command, an empty command, and an
// empty app name are all rejected as malformed_request.
func TestRuntimeSocketMalformedRequest(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn"}})

	for _, line := range []string{
		"not-json\n",
		"{}\n",
		`{"app":"fn"}` + "\n",
		`{"command":"","app":"fn"}` + "\n",
		`{"command":"runtime_state","app":""}` + "\n",
	} {
		resp := rawQuery(t, path, line)
		if resp.Error != errCodeMalformedRequest {
			t.Fatalf("line %q: error = %q, want %q", line, resp.Error, errCodeMalformedRequest)
		}
		if resp.RuntimeState != nil {
			t.Fatalf("line %q: malformed request must not carry state", line)
		}
	}
}

// TestRuntimeSocketSilentClientHitsDeadline verifies a client that connects but
// never sends a request cannot hold a handler open: the server's connection
// deadline expires, the handler returns without answering, and the connection is
// closed (the client's read sees EOF).
func TestRuntimeSocketSilentClientHitsDeadline(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn"}})

	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send nothing. The server should close the connection on its request
	// deadline; a read must then fail/EOF rather than block forever.
	_ = conn.SetReadDeadline(time.Now().Add(2 * runtimeStateRequestTimeout))
	buf := make([]byte, 1)
	n, err := conn.Read(buf)
	if err == nil {
		t.Fatalf("silent client read %d bytes (%q), want the server to close without answering", n, buf[:n])
	}
}

// TestRuntimeSocketOversizeRequestRejected verifies a request larger than the
// 64KiB cap is rejected as malformed rather than buffered unboundedly: the
// server reads exactly the cap, finds no complete valid frame, and answers with
// a malformed_request error.
func TestRuntimeSocketOversizeRequestRejected(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn"}})

	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * runtimeStateRequestTimeout))

	// Write from a goroutine and ignore write errors: the server may close the
	// connection after answering the truncated frame while we are still writing.
	go func() {
		_, _ = io.WriteString(conn, strings.Repeat("x", runtimeStateMaxRequest+4096))
	}()

	var resp socketResponse
	if err := json.NewDecoder(conn).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Error != errCodeMalformedRequest {
		t.Fatalf("oversize request error = %q, want %q", resp.Error, errCodeMalformedRequest)
	}
	if resp.RuntimeState != nil {
		t.Fatalf("oversize request must not carry state")
	}
}

// rawQuery sends raw bytes over the socket and decodes the response frame. It
// bypasses QueryRuntimeState so tests can send malformed input.
func rawQuery(t *testing.T, path, line string) socketResponse {
	t.Helper()
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, line); err != nil {
		t.Fatalf("write: %v", err)
	}
	var resp socketResponse
	if err := json.NewDecoder(conn).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return resp
}

// TestRuntimeSocketGracefulRemoval covers shutdown: Close removes the socket
// file, so a later query is unavailable and a fresh start can rebind cleanly.
func TestRuntimeSocketGracefulRemoval(t *testing.T) {
	path := testSocketPath(t)
	s := startTestSocket(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn"}})
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket file must be removed on Close, stat err = %v", err)
	}

	if _, err := QueryRuntimeState(path, "fn"); !errors.Is(err, ErrRuntimeStateUnavailable) {
		t.Fatalf("query after Close = %v, want ErrRuntimeStateUnavailable", err)
	}

	// Close is idempotent.
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// A fresh socket can bind the same path.
	startTestSocket(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn"}})
}

// TestRuntimeSocketCloseWithAbsentFile covers absent-path cleanup: Close on a
// server whose socket file was already removed must succeed (removal tolerates
// ENOENT) and stay idempotent, so shutdown is never blocked by a missing file.
func TestRuntimeSocketCloseWithAbsentFile(t *testing.T) {
	path := testSocketPath(t)
	s := startTestSocket(t, path, nil)

	// Remove the socket out from under the server to emulate an external unlink
	// (or a race with a previous cleanup).
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove socket: %v", err)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close with absent socket file: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close with absent socket file: %v", err)
	}
}

// TestQueryRuntimeStateUnavailableNoSocket covers the standalone no-worker case:
// dialing a non-existent socket path reports ErrRuntimeStateUnavailable.
func TestQueryRuntimeStateUnavailableNoSocket(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.sock")
	if _, err := QueryRuntimeState(path, "fn"); !errors.Is(err, ErrRuntimeStateUnavailable) {
		t.Fatalf("error = %v, want ErrRuntimeStateUnavailable", err)
	}
}

// TestRuntimeSocketActiveOwnershipGuard documents WHY stale removal is safe: a
// second Relay process fails the process lock before it can ever reach socket
// setup, so an active worker's socket is never removed. It holds the lock as
// worker A would, serves A's socket, and proves a second Acquire is rejected
// while A's socket stays queryable.
func TestRuntimeSocketActiveOwnershipGuard(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "relay.lock")
	held, err := processlock.Acquire(lockPath)
	if err != nil {
		t.Fatalf("Acquire (worker A): %v", err)
	}
	defer held.Close()

	path := testSocketPath(t)
	startTestSocket(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn", Capacity: 1}})

	// Worker B's startup order is lock-then-socket; the lock rejects it, so
	// NewSocketServer (and its stale removal) is unreachable.
	if _, err := processlock.Acquire(lockPath); !errors.Is(err, processlock.ErrAlreadyLocked) {
		t.Fatalf("second Acquire = %v, want ErrAlreadyLocked", err)
	}
	if _, err := QueryRuntimeState(path, "fn"); err != nil {
		t.Fatalf("active worker socket must remain served: %v", err)
	}
}

// fakeStatsResetter counts ResetStats calls for socket tests and reports the
// node identity a local reset must name (NodeID), so the socket's
// expected-target check — the worker verifies the CLI-selected NODE_ID BEFORE
// resetting — can be exercised. The compile-time assertion pins that the fake
// really satisfies the identity extension a local reset requires.
type fakeStatsResetter struct {
	mu     sync.Mutex
	nodeID string
	calls  int
	err    error
}

var _ NodeStatsResetter = (*fakeStatsResetter)(nil)

func (f *fakeStatsResetter) ResetStats() error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return f.err
}

func (f *fakeStatsResetter) NodeID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nodeID
}

func (f *fakeStatsResetter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// TestRuntimeSocketResetStatsCommand verifies the semantic "reset stats" command
// invokes the worker's StatsResetter exactly once — for the matching expected
// node the CLI names — and answers with the reset frame, and that an unknown
// command is rejected without invoking the resetter.
func TestRuntimeSocketResetStatsCommand(t *testing.T) {
	path := testSocketPath(t)
	resetter := &fakeStatsResetter{nodeID: "worker-a"}
	startTestSocketWithResetter(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn"}}, resetter)

	if err := ResetRuntimeStatsForNode(path, resetter.nodeID); err != nil {
		t.Fatalf("ResetRuntimeStatsForNode: %v", err)
	}
	if got := resetter.count(); got != 1 {
		t.Fatalf("resetter calls = %d, want 1", got)
	}

	// The unknown-command path is rejected as malformed and cannot reset.
	resp := rawQuery(t, path, `{"command":"bogus"}`+"\n")
	if resp.Error != errCodeMalformedRequest {
		t.Fatalf("unknown command error = %q, want %q", resp.Error, errCodeMalformedRequest)
	}
	if got := resetter.count(); got != 1 {
		t.Fatalf("unknown command must not reset, calls = %d", got)
	}

	// The runtime-state query still works alongside the reset command.
	if _, err := QueryRuntimeState(path, "fn"); err != nil {
		t.Fatalf("runtime state query after reset command: %v", err)
	}
}

// TestRuntimeSocketResetStatsUnavailable verifies a worker with no stats
// resetter answers stats_unavailable (so the CLI surfaces it) rather than
// looking like a successful reset — and this holds for a correctly targeted
// local reset, so the empty-target rejection below is not what fires here.
func TestRuntimeSocketResetStatsUnavailable(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, map[string]runtime.PoolSnapshot{"fn": {App: "fn"}})

	err := ResetRuntimeStatsForNode(path, "worker-a")
	if !errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("error = %v, want ErrRuntimeStatsUnavailable", err)
	}
}

// TestRuntimeSocketResetStatsResetterError verifies a resetter error is
// reported as ErrRuntimeStatsFailed (the worker answered but failed) rather than
// ErrRuntimeStatsUnavailable, so the CLI surfaces it instead of masking it.
func TestRuntimeSocketResetStatsResetterError(t *testing.T) {
	path := testSocketPath(t)
	resetter := &fakeStatsResetter{nodeID: "worker-a", err: errors.New("state unavailable")}
	startTestSocketWithResetter(t, path, nil, resetter)

	err := ResetRuntimeStatsForNode(path, resetter.nodeID)
	if !errors.Is(err, ErrRuntimeStatsFailed) {
		t.Fatalf("error = %v, want ErrRuntimeStatsFailed", err)
	}
	if errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("resetter error must not look like an unavailable worker: %v", err)
	}
	if got := resetter.count(); got != 1 {
		t.Fatalf("resetter calls = %d, want 1", got)
	}
}

// TestRuntimeSocketResetStatsNodeMismatchFails pins the target check: a local
// reset naming a DIFFERENT node than the worker actually is fails as a
// worker-reported failure (ErrRuntimeStatsFailed, never
// ErrRuntimeStatsUnavailable, so the CLI never falls back to a direct state
// write) and must not invoke the resetter at all — config drift cannot clear
// another node's counters.
func TestRuntimeSocketResetStatsNodeMismatchFails(t *testing.T) {
	path := testSocketPath(t)
	resetter := &fakeStatsResetter{nodeID: "worker-a"}
	startTestSocketWithResetter(t, path, nil, resetter)

	err := ResetRuntimeStatsForNode(path, "worker-b")
	if !errors.Is(err, ErrRuntimeStatsFailed) {
		t.Fatalf("error = %v, want ErrRuntimeStatsFailed", err)
	}
	if errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("a mismatched target must not look like an unreachable worker: %v", err)
	}
	if !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("error must carry the worker's mismatch report: %v", err)
	}
	if got := resetter.count(); got != 0 {
		t.Fatalf("resetter calls = %d, want 0 (rejected before resetting)", got)
	}
}

// TestRuntimeSocketResetStatsEmptyTargetFails pins the empty-target half: a
// local reset that names NO expected node is rejected by the worker before
// resetting — as a worker-reported failure (ErrRuntimeStatsFailed, never
// ErrRuntimeStatsUnavailable), so the CLI cannot mistake it for an absent
// worker and fall back to the state DB.
func TestRuntimeSocketResetStatsEmptyTargetFails(t *testing.T) {
	path := testSocketPath(t)
	resetter := &fakeStatsResetter{nodeID: "worker-a"}
	startTestSocketWithResetter(t, path, nil, resetter)

	err := ResetRuntimeStatsForNode(path, "")
	if !errors.Is(err, ErrRuntimeStatsFailed) {
		t.Fatalf("error = %v, want ErrRuntimeStatsFailed", err)
	}
	if errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("an empty target must not look like an unreachable worker: %v", err)
	}
	if !strings.Contains(err.Error(), "node id required") {
		t.Fatalf("error must carry the worker's empty-target report: %v", err)
	}
	if got := resetter.count(); got != 0 {
		t.Fatalf("resetter calls = %d, want 0 (rejected before resetting)", got)
	}
}

// plainStatsResetter implements ONLY StatsResetter — deliberately WITHOUT the
// NodeStatsResetter identity extension — so the socket's "resetter cannot
// vouch for a node identity" branch is reachable. The test pins the fixture's
// shape at runtime, since Go has no negative compile-time assertion.
type plainStatsResetter struct {
	mu    sync.Mutex
	calls int
}

func (p *plainStatsResetter) ResetStats() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return nil
}

func (p *plainStatsResetter) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// TestRuntimeSocketResetStatsWithoutNodeExtension pins the first defensive
// branch: a local reset against a resetter that implements ONLY StatsResetter
// (no NodeStatsResetter) is answered stats_unavailable — the worker cannot
// verify the requested node identity, so it must not reset — and the
// resetter's ResetStats is never invoked. The CLI surfaces this as
// ErrRuntimeStatsUnavailable, never ErrRuntimeStatsNoWorker, so no direct
// state-DB fallback happens either.
func TestRuntimeSocketResetStatsWithoutNodeExtension(t *testing.T) {
	path := testSocketPath(t)
	resetter := &plainStatsResetter{}
	if _, ok := any(resetter).(NodeStatsResetter); ok {
		t.Fatal("fixture must implement only StatsResetter, not NodeStatsResetter")
	}
	startTestSocketWithResetter(t, path, nil, resetter)

	err := ResetRuntimeStatsForNode(path, "worker-a")
	if !errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("error = %v, want ErrRuntimeStatsUnavailable", err)
	}
	if errors.Is(err, ErrRuntimeStatsNoWorker) {
		t.Fatalf("an identity-less worker must not look like an absent worker: %v", err)
	}
	if got := resetter.count(); got != 0 {
		t.Fatalf("resetter calls = %d, want 0 (identity check happens before any reset)", got)
	}
}

// TestRuntimeSocketResetStatsEmptyWorkerNodeID pins the second defensive
// branch: a resetter that HAS the NodeStatsResetter extension but reports an
// empty identity still cannot vouch for which node it is, so a local reset is
// answered stats_unavailable and ResetStats is never invoked — same no-fallback
// classification as a missing extension.
func TestRuntimeSocketResetStatsEmptyWorkerNodeID(t *testing.T) {
	path := testSocketPath(t)
	resetter := &fakeStatsResetter{nodeID: ""}
	startTestSocketWithResetter(t, path, nil, resetter)

	err := ResetRuntimeStatsForNode(path, "worker-a")
	if !errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("error = %v, want ErrRuntimeStatsUnavailable", err)
	}
	if errors.Is(err, ErrRuntimeStatsNoWorker) {
		t.Fatalf("an identity-less worker must not look like an absent worker: %v", err)
	}
	if got := resetter.count(); got != 0 {
		t.Fatalf("resetter calls = %d, want 0 (identity check happens before any reset)", got)
	}
}

// fakeGlobalStatsResetter extends the socket-test fake with the global reset
// command and a node identity, counting the two commands separately so a test
// can prove WHICH command the client asked for.
type fakeGlobalStatsResetter struct {
	mu         sync.Mutex
	nodeID     string
	localCalls int
	allCalls   int
	err        error
}

var _ NodeStatsResetter = (*fakeGlobalStatsResetter)(nil)
var _ GlobalStatsResetter = (*fakeGlobalStatsResetter)(nil)

func (f *fakeGlobalStatsResetter) ResetStats() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.localCalls++
	return f.err
}

func (f *fakeGlobalStatsResetter) ResetAllStats() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allCalls++
	return f.err
}

func (f *fakeGlobalStatsResetter) NodeID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nodeID
}

func (f *fakeGlobalStatsResetter) counts() (local, all int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.localCalls, f.allCalls
}

// TestRuntimeSocketResetAllStatsCommand verifies the global `reset stats --all`
// wire command reaches the resetter's global operation exactly once and never
// the node-scoped one, while the node-scoped command still routes to the local
// operation on the same socket when it names the worker's own node.
func TestRuntimeSocketResetAllStatsCommand(t *testing.T) {
	path := testSocketPath(t)
	resetter := &fakeGlobalStatsResetter{nodeID: "worker-a"}
	startTestSocketWithResetter(t, path, nil, resetter)

	if err := ResetAllRuntimeStats(path); err != nil {
		t.Fatalf("ResetAllRuntimeStats: %v", err)
	}
	if local, all := resetter.counts(); local != 0 || all != 1 {
		t.Fatalf("reset calls = local %d, all %d; want 0/1 (the --all command must not reset locally)", local, all)
	}

	// The node-scoped command still routes to the local reset on the same
	// socket, and the two commands stay distinct.
	if err := ResetRuntimeStatsForNode(path, resetter.nodeID); err != nil {
		t.Fatalf("ResetRuntimeStatsForNode: %v", err)
	}
	if local, all := resetter.counts(); local != 1 || all != 1 {
		t.Fatalf("reset calls = local %d, all %d; want 1/1", local, all)
	}
}

// TestRuntimeSocketResetAllStatsNeedsGlobalResetter pins that a resetter
// without the global extension answers stats_unavailable for `--all` instead of
// silently performing a node-local one: the CLI must never mistake a local
// reset for a global one, and there is no fallback for that answer.
func TestRuntimeSocketResetAllStatsNeedsGlobalResetter(t *testing.T) {
	path := testSocketPath(t)
	resetter := &fakeStatsResetter{}
	startTestSocketWithResetter(t, path, nil, resetter)

	err := ResetAllRuntimeStats(path)
	if !errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("error = %v, want ErrRuntimeStatsUnavailable", err)
	}
	if got := resetter.count(); got != 0 {
		t.Fatalf("local resetter calls = %d, want 0 (--all must never degrade to a local reset)", got)
	}
}

// TestRuntimeSocketResetAllStatsResetterError verifies a worker-reported
// failure of the GLOBAL reset surfaces as ErrRuntimeStatsFailed, so the CLI
// reports it rather than falling back to a direct state write.
func TestRuntimeSocketResetAllStatsResetterError(t *testing.T) {
	path := testSocketPath(t)
	resetter := &fakeGlobalStatsResetter{err: errors.New("corrupt payload")}
	startTestSocketWithResetter(t, path, nil, resetter)

	err := ResetAllRuntimeStats(path)
	if !errors.Is(err, ErrRuntimeStatsFailed) {
		t.Fatalf("error = %v, want ErrRuntimeStatsFailed", err)
	}
	if local, all := resetter.counts(); local != 0 || all != 1 {
		t.Fatalf("reset calls = local %d, all %d; want 0/1", local, all)
	}
}

// TestResetRuntimeStatsNoSocket verifies the standalone no-worker case reports
// ErrRuntimeStatsNoWorker (positively absent: the socket file does not exist),
// which is the ONLY outcome that lets the CLI reset the state database directly.
func TestResetRuntimeStatsNoSocket(t *testing.T) {
	path := filepath.Join(shortTempDir(t), "missing.sock")
	err := ResetRuntimeStatsForNode(path, "worker-a")
	if !errors.Is(err, ErrRuntimeStatsNoWorker) {
		t.Fatalf("error = %v, want ErrRuntimeStatsNoWorker", err)
	}
	if errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("positively absent worker must not be ambiguous: %v", err)
	}
}

// TestResetRuntimeStatsRefusedSocketIsNoWorker verifies a stale socket file with
// nothing listening (connection refused) is positively absent, so the CLI may
// safely reset the state database directly.
func TestResetRuntimeStatsRefusedSocketIsNoWorker(t *testing.T) {
	path := testSocketPath(t)
	// Bind then close WITHOUT unlinking, leaving the path as a stale socket with
	// no listener.
	addr, err := net.ResolveUnixAddr("unix", path)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	ln, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ln.SetUnlinkOnClose(false)
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	if err := ResetRuntimeStatsForNode(path, "worker-a"); !errors.Is(err, ErrRuntimeStatsNoWorker) {
		t.Fatalf("error = %v, want ErrRuntimeStatsNoWorker (refused)", err)
	}
}

// TestResetRuntimeStatsTimeoutIsAmbiguous verifies a live socket that accepts
// but never answers (so the reset may have been applied) is reported as
// ErrRuntimeStatsUnavailable — NOT ErrRuntimeStatsNoWorker — so the CLI never
// falls back to an unsafe direct state-DB write while the worker might still
// reset. The unresponsive listener holds the connection open past the client's
// request deadline.
func TestResetRuntimeStatsTimeoutIsAmbiguous(t *testing.T) {
	path := testSocketPath(t)
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	release := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		<-release
	}()
	t.Cleanup(func() {
		close(release)
		_ = ln.Close()
		wg.Wait()
	})

	err = ResetRuntimeStatsForNode(path, "worker-a")
	if !errors.Is(err, ErrRuntimeStatsUnavailable) {
		t.Fatalf("error = %v, want ErrRuntimeStatsUnavailable (ambiguous timeout)", err)
	}
	if errors.Is(err, ErrRuntimeStatsNoWorker) {
		t.Fatalf("a timed-out live request must not look positively absent: %v", err)
	}
}

// fakeInvoker records manual-invocation calls for socket tests, so the
// invoke_app command can be exercised without Docker or a live runner.
type fakeInvoker struct {
	mu      sync.Mutex
	calls   int
	name    string
	event   map[string]any
	invoked int
	err     error
	// entered, when non-nil, is signalled once at the start of InvokeApp;
	// release, when non-nil, makes InvokeApp block until it closes or ctx
	// is done. They let tests observe shutdown cancelling an in-flight call.
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *fakeInvoker) InvokeApp(ctx context.Context, name string, event map[string]any) (int, error) {
	f.mu.Lock()
	f.calls++
	f.name = name
	f.event = event
	entered, release := f.entered, f.release
	f.mu.Unlock()
	if entered != nil {
		f.once.Do(func() { close(entered) })
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return f.invoked, f.err
}

func (f *fakeInvoker) snapshot() (calls int, name string, event map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.name, f.event
}

// startTestSocketWithInvoker starts a SocketServer backed by pools at path with
// the given manual invoker, so the invoke_app command can be exercised.
func startTestSocketWithInvoker(t *testing.T, path string, pools map[string]runtime.PoolSnapshot, invoker AppInvoker) *SocketServer {
	t.Helper()
	s, err := NewSocketServer(
		path,
		&fakeSnapshotter{pools: pools},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetInvoker(invoker)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestRuntimeSocketInvokeAppDelegates verifies the invoke_app command
// forwards the app name and decoded event object to the wired invoker and
// answers with the handler count.
func TestRuntimeSocketInvokeAppDelegates(t *testing.T) {
	path := testSocketPath(t)
	inv := &fakeInvoker{invoked: 2}
	startTestSocketWithInvoker(t, path, nil, inv)

	invoked, err := InvokeApp(context.Background(), path, "fn", json.RawMessage(`{"event_name":"INSERT","n":7}`))
	if err != nil {
		t.Fatalf("InvokeApp: %v", err)
	}
	if invoked != 2 {
		t.Fatalf("invoked = %d, want 2", invoked)
	}
	calls, name, event := inv.snapshot()
	if calls != 1 {
		t.Fatalf("invoker calls = %d, want 1", calls)
	}
	if name != "fn" {
		t.Fatalf("invoker name = %q, want fn", name)
	}
	if event["event_name"] != "INSERT" {
		t.Fatalf("invoker event = %#v, want the decoded object", event)
	}
}

// TestRuntimeSocketInvokeAppFailed verifies a runner error is reported as
// ErrInvokeFailed carrying the worker's message, and that the invoker was still
// called exactly once.
func TestRuntimeSocketInvokeAppFailed(t *testing.T) {
	path := testSocketPath(t)
	inv := &fakeInvoker{err: fmt.Errorf("function %q handler %q: boom", "fn", "index.run")}
	startTestSocketWithInvoker(t, path, nil, inv)

	_, err := InvokeApp(context.Background(), path, "fn", json.RawMessage(`{}`))
	if !errors.Is(err, ErrInvokeFailed) {
		t.Fatalf("error = %v, want ErrInvokeFailed", err)
	}
	if errors.Is(err, ErrInvokeUnavailable) {
		t.Fatalf("a handler failure must not look unavailable: %v", err)
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Fatalf("error = %v, want the worker's message preserved", err)
	}
}

// TestRuntimeSocketInvokeAppUnknownApp verifies the runner's
// not-found sentinel is classified as unknown_app, so the CLI reports the
// right cause (not a generic failure).
func TestRuntimeSocketInvokeAppUnknownApp(t *testing.T) {
	path := testSocketPath(t)
	inv := &fakeInvoker{err: fmt.Errorf("%w: %q", runner.ErrAppNotFound, "ghost")}
	startTestSocketWithInvoker(t, path, nil, inv)

	_, err := InvokeApp(context.Background(), path, "ghost", json.RawMessage(`{}`))
	if !errors.Is(err, ErrInvokeFailed) {
		t.Fatalf("error = %v, want ErrInvokeFailed", err)
	}
	if !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("error = %v, want it to name the unknown function", err)
	}
}

// TestRuntimeSocketInvokeAppNoInvoker verifies a socket with no wired
// invoker answers invoke_unavailable (there is no offline fallback), rather than
// appearing to have run zero handlers.
func TestRuntimeSocketInvokeAppNoInvoker(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, nil)

	_, err := InvokeApp(context.Background(), path, "fn", json.RawMessage(`{}`))
	if !errors.Is(err, ErrInvokeUnavailable) {
		t.Fatalf("error = %v, want ErrInvokeUnavailable", err)
	}
}

// TestRuntimeSocketInvokeAppMalformed verifies the wire validation: an
// empty app, a missing event, invalid JSON, a non-object event (array),
// and a null event are all rejected as malformed without invoking the runner.
func TestRuntimeSocketInvokeAppMalformed(t *testing.T) {
	path := testSocketPath(t)
	inv := &fakeInvoker{}
	startTestSocketWithInvoker(t, path, nil, inv)

	for _, line := range []string{
		`{"command":"invoke_function"}` + "\n",
		`{"command":"invoke_function","app":""}` + "\n",
		`{"command":"invoke_function","app":"fn"}` + "\n",
		`{"command":"invoke_function","app":"fn","event":"not-json"}` + "\n",
		`{"command":"invoke_function","app":"fn","event":[1,2]}` + "\n",
		`{"command":"invoke_function","app":"fn","event":null}` + "\n",
		`{"command":"invoke_function","app":"fn","event":"scalar"}` + "\n",
	} {
		resp := rawQuery(t, path, line)
		if resp.Error != errCodeMalformedRequest {
			t.Fatalf("line %q: error = %q, want %q", line, resp.Error, errCodeMalformedRequest)
		}
		if resp.InvokeResult != nil {
			t.Fatalf("line %q: malformed request must not carry a result", line)
		}
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0 (malformed requests never invoke)", calls)
	}
}

// TestInvokeAppNoSocket verifies the standalone no-worker case reports
// ErrInvokeUnavailable (there is no offline fallback for a manual invocation).
func TestInvokeAppNoSocket(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.sock")
	if _, err := InvokeApp(context.Background(), path, "fn", json.RawMessage(`{}`)); !errors.Is(err, ErrInvokeUnavailable) {
		t.Fatalf("error = %v, want ErrInvokeUnavailable", err)
	}
}

// runnerInvokerContract pins the production wiring contract: the concrete live
// runner the worker installs via SetInvoker must satisfy the socket's local
// seam, so the two cannot drift apart. It is a compile-time assertion (the
// assignment would not type-check otherwise).
var _ AppInvoker = (*runner.Runner)(nil)

// HandlerReplayerContract pins the production wiring contract for DLQ replay:
// the concrete live runner the worker installs via SetReplayer must satisfy the
// socket's local seam.
var _ HandlerReplayer = (*runner.Runner)(nil)

// fakeReplayer records DLQ-replay calls for socket tests, so the replay_dlq
// command can be exercised without Docker or a live runner.
type fakeReplayer struct {
	mu              sync.Mutex
	calls           int
	name            string
	handler         string
	event           []byte
	trace           string
	sourceMessageID string
	err             error
}

func (f *fakeReplayer) ReplayDLQ(_ context.Context, name, handler string, event []byte, trace, sourceMessageID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.name = name
	f.handler = handler
	f.event = append([]byte(nil), event...)
	f.trace = trace
	f.sourceMessageID = sourceMessageID
	return f.err
}

func (f *fakeReplayer) snapshot() (int, string, string, []byte, string, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.name, f.handler, append([]byte(nil), f.event...), f.trace, f.sourceMessageID
}

// startTestSocketWithReplayer starts a SocketServer at path with the given DLQ
// replayer, so the replay_dlq command can be exercised.
func startTestSocketWithReplayer(t *testing.T, path string, replayer HandlerReplayer) *SocketServer {
	t.Helper()
	s, err := NewSocketServer(
		path,
		&fakeSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetReplayer(replayer)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestRuntimeSocketReplayDLQDelegates verifies the replay_dlq command forwards
// the exact app, handler, event bytes, trace, and source ID to the wired replayer
// as control-path metadata and answers with replayed=true.
func TestRuntimeSocketReplayDLQDelegates(t *testing.T) {
	path := testSocketPath(t)
	rep := &fakeReplayer{}
	startTestSocketWithReplayer(t, path, rep)

	const lineage = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	const sourceMessageID = "1757-0"
	if err := ReplayDLQ(context.Background(), path, "fn", "index.run", []byte(`{"a":1}`), lineage, sourceMessageID); err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	calls, name, handler, event, trace, gotSourceMessageID := rep.snapshot()
	if calls != 1 || name != "fn" || handler != "index.run" {
		t.Fatalf("replayer calls/name/handler = %d/%q/%q", calls, name, handler)
	}
	if string(event) != `{"a":1}` {
		t.Fatalf("replayer event = %q, want the replayed payload", event)
	}
	if trace != lineage {
		t.Fatalf("replayer trace = %q, want the control-path lineage %q", trace, lineage)
	}
	if gotSourceMessageID != sourceMessageID {
		t.Fatalf("replayer source message ID = %q, want %q", gotSourceMessageID, sourceMessageID)
	}
}

// TestRuntimeSocketReplayDLQErrorCodes verifies the runner sentinels are mapped
// onto stable wire codes surfaced to the CLI as ErrInvokeFailed with the worker's
// message.
func TestRuntimeSocketReplayDLQErrorCodes(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unknown function", fmt.Errorf("%w: %q", runner.ErrAppNotFound, "ghost")},
		{"unavailable function", fmt.Errorf("%w: %q", runner.ErrAppUnavailable, "broken")},
		{"removed handler", fmt.Errorf("%w: function %q handler %q", runner.ErrHandlerNotFound, "fn", "old.handler")},
		{"handler failure", fmt.Errorf("function %q handler %q: boom", "fn", "index.run")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := testSocketPath(t)
			startTestSocketWithReplayer(t, path, &fakeReplayer{err: tc.err})

			err := ReplayDLQ(context.Background(), path, "fn", "index.run", []byte(`{}`), "", "")
			if !errors.Is(err, ErrInvokeFailed) {
				t.Fatalf("error = %v, want ErrInvokeFailed", err)
			}
			if errors.Is(err, ErrInvokeUnavailable) {
				t.Fatalf("a runner failure must not look unavailable: %v", err)
			}
			if !strings.Contains(err.Error(), tc.err.Error()) {
				t.Fatalf("error = %v, want the worker's message preserved", err)
			}
		})
	}
}

// TestRuntimeSocketReplayDLQNoReplayer verifies a socket without a wired
// replayer answers invoke_unavailable (there is no offline fallback), which is a
// definitive no-start because the worker refused before dispatch.
func TestRuntimeSocketReplayDLQNoReplayer(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, nil)

	err := ReplayDLQ(context.Background(), path, "fn", "index.run", []byte(`{}`), "", "")
	if !errors.Is(err, ErrInvokeUnavailable) {
		t.Fatalf("error = %v, want ErrInvokeUnavailable", err)
	}
	if !errors.Is(err, ErrInvokeNotStarted) {
		t.Fatalf("no-replayer answer = %v, want ErrInvokeNotStarted", err)
	}
}

// TestInvokeTimeoutPinnedBelowReplayLease pins the constants the replay-claim
// contract leans on: the worker-side manual invocation bound covers the largest
// invocation wall horizon (handler timeout plus Relay's preparation/teardown
// margin), and the store's replay lease outlives that bound plus the short
// exchange margin, so a legitimate in-flight handler can always finish inside
// its claimant's lease.
func TestInvokeTimeoutPinnedBelowReplayLease(t *testing.T) {
	if want := app.MaxTimeout + runtime.InvocationProtectionMargin() + runner.MaxManualAdmissionWait; invokeTimeout != want {
		t.Fatalf("invokeTimeout = %v, want app.MaxTimeout + invocation protection margin + manual admission wait = %v", invokeTimeout, want)
	}
	if wall := runtime.InvocationWallTimeout(app.MaxTimeout) + runner.MaxManualAdmissionWait; invokeTimeout < wall {
		t.Fatalf("manual invoke timeout %v is shorter than the max admission-plus-wall horizon %v", invokeTimeout, wall)
	}
	if dlq.ReplayLease <= invokeTimeout+runtimeStateRequestTimeout {
		t.Fatalf("replay lease %v must exceed the invocation bound %v plus the exchange margin %v",
			dlq.ReplayLease, invokeTimeout, runtimeStateRequestTimeout)
	}
}

// fakeReadiness is a deterministic ReadinessChecker for socket tests.
type fakeReadiness struct {
	ready  bool
	reason string
}

func (f fakeReadiness) Ready(context.Context) (bool, string) { return f.ready, f.reason }

// startTestSocketWithReadiness starts a SocketServer with the given readiness
// checker wired, so the readiness command can be exercised.
func startTestSocketWithReadiness(t *testing.T, path string, checker ReadinessChecker) *SocketServer {
	t.Helper()
	s, err := NewSocketServer(
		path,
		&fakeSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetReadiness(checker)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestRuntimeSocketReadyDelegates verifies the readiness command asks the wired
// checker and answers ready=true with no reason on success.
func TestRuntimeSocketReadyDelegates(t *testing.T) {
	path := testSocketPath(t)
	startTestSocketWithReadiness(t, path, fakeReadiness{ready: true})

	ready, reason, err := CheckReady(context.Background(), path)
	if err != nil {
		t.Fatalf("CheckReady: %v", err)
	}
	if !ready || reason != "" {
		t.Fatalf("ready/reason = %v/%q, want true/\"\"", ready, reason)
	}
}

// TestRuntimeSocketReadyNotReady verifies a not-ready answer is surfaced as
// ErrNotReady with the checker's reason, distinct from an unreachable worker.
func TestRuntimeSocketReadyNotReady(t *testing.T) {
	path := testSocketPath(t)
	startTestSocketWithReadiness(t, path, fakeReadiness{ready: false, reason: "redis consumer unhealthy"})

	ready, reason, err := CheckReady(context.Background(), path)
	if ready {
		t.Fatal("ready = true, want false")
	}
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("error = %v, want ErrNotReady", err)
	}
	if errors.Is(err, ErrReadyUnavailable) {
		t.Fatalf("a not-ready answer must not look unreachable: %v", err)
	}
	if reason != "redis consumer unhealthy" {
		t.Fatalf("reason = %q, want the checker's reason", reason)
	}
}

// TestRuntimeSocketReadyNoChecker verifies a socket with no checker wired
// answers not_ready rather than falsely reporting readiness.
func TestRuntimeSocketReadyNoChecker(t *testing.T) {
	path := testSocketPath(t)
	startTestSocket(t, path, nil)

	ready, _, err := CheckReady(context.Background(), path)
	if ready {
		t.Fatal("ready = true, want false for an unwired checker")
	}
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("error = %v, want ErrNotReady", err)
	}
}

// TestCheckReadyNoSocket verifies the standalone no-worker case is reported as
// ErrReadyUnavailable (not ErrNotReady): no worker answered at all.
func TestCheckReadyNoSocket(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.sock")
	if _, _, err := CheckReady(context.Background(), path); !errors.Is(err, ErrReadyUnavailable) {
		t.Fatalf("error = %v, want ErrReadyUnavailable", err)
	}
}

// TestRuntimeSocketReplayDLQMalformed verifies the wire validation: empty
// app/handler and an absent payload are rejected without invoking the
// replayer.
func TestRuntimeSocketReplayDLQMalformed(t *testing.T) {
	path := testSocketPath(t)
	rep := &fakeReplayer{}
	startTestSocketWithReplayer(t, path, rep)

	for _, line := range []string{
		`{"command":"replay_dlq"}` + "\n",
		`{"command":"replay_dlq","app":"fn"}` + "\n",
		`{"command":"replay_dlq","app":"fn","handler":"index.run"}` + "\n",
		`{"command":"replay_dlq","app":"","handler":"index.run","event":"{}"}` + "\n",
		`{"command":"replay_dlq","app":"fn","handler":"","event":"{}"}` + "\n",
	} {
		resp := rawQuery(t, path, line)
		if resp.Error != errCodeMalformedRequest {
			t.Fatalf("line %q: error = %q, want %q", line, resp.Error, errCodeMalformedRequest)
		}
		if resp.Replayed {
			t.Fatalf("line %q: malformed request must not report a replay", line)
		}
	}
	if calls, _, _, _, _, _ := rep.snapshot(); calls != 0 {
		t.Fatalf("replayer calls = %d, want 0 (malformed requests never replay)", calls)
	}
}

// TestReplayDLQNoSocket verifies the standalone no-worker case reports
// ErrInvokeUnavailable (there is no offline fallback for a replay) and is
// definitively not-started: no connection existed, so no request was sent.
func TestReplayDLQNoSocket(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.sock")
	err := ReplayDLQ(context.Background(), path, "fn", "index.run", []byte(`{}`), "", "")
	if !errors.Is(err, ErrInvokeUnavailable) {
		t.Fatalf("error = %v, want ErrInvokeUnavailable", err)
	}
	if !errors.Is(err, ErrInvokeNotStarted) {
		t.Fatalf("dial failure = %v, want ErrInvokeNotStarted", err)
	}
}

// ambiguousWriteConn models a post-dial write failure. A real net.Conn can fail
// after some or all request bytes reached the peer, so the exchange must keep the
// ambiguous ErrInvokeUnavailable classification and never release a replay claim.
type ambiguousWriteConn struct{}

func (ambiguousWriteConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (ambiguousWriteConn) Write([]byte) (int, error)        { return 0, errors.New("write: broken pipe") }
func (ambiguousWriteConn) Close() error                     { return nil }
func (ambiguousWriteConn) LocalAddr() net.Addr              { return nil }
func (ambiguousWriteConn) RemoteAddr() net.Addr             { return nil }
func (ambiguousWriteConn) SetDeadline(time.Time) error      { return nil }
func (ambiguousWriteConn) SetReadDeadline(time.Time) error  { return nil }
func (ambiguousWriteConn) SetWriteDeadline(time.Time) error { return nil }

// TestReplayDLQWriteFailureIsAmbiguous pins that a request write failure is NOT
// classified as not-started. The worker may have received a complete frame and
// begun execution before the write error surfaced, so the CLI must retain its
// replay lease until expiry rather than release it for a concurrent replay.
func TestReplayDLQWriteFailureIsAmbiguous(t *testing.T) {
	err := replayDLQConn(context.Background(), ambiguousWriteConn{}, "fn", "index.run", []byte(`{}`), "", "")
	if !errors.Is(err, ErrInvokeUnavailable) {
		t.Fatalf("error = %v, want ErrInvokeUnavailable", err)
	}
	if errors.Is(err, ErrInvokeNotStarted) {
		t.Fatalf("write failure = %v, must not be classified as not-started", err)
	}
}

// testExecutor is a minimal runner.Executor for the full-stack socket test: it
// records the executed handlers without Docker.
type testExecutor struct {
	mu       sync.Mutex
	handlers []string
}

func (e *testExecutor) Execute(_ context.Context, _ *runtime.Prepared, handler string, _ []byte, _ []string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.handlers = append(e.handlers, handler)
	return nil
}

func (e *testExecutor) got() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.handlers...)
}

// TestRuntimeSocketInvokeAppFullStack wires the REAL runner through the
// socket and drives it over the wire with a parsed template: the matching rules
// execute (and the non-matching one does not), proving the whole CLI-less stack
// — socket codec, dispatch, and runner matching/execution.
func TestRuntimeSocketInvokeAppFullStack(t *testing.T) {
	path := testSocketPath(t)
	exec := &testExecutor{}
	tmpl, err := app.ParseTemplate([]byte(`runtime: nodejs24.x
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
  - handler: events.ignored.handler
    pattern:
      event_name: [DELETE]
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
	startTestSocketWithInvoker(t, path, nil, run)

	invoked, err := InvokeApp(context.Background(), path, "user-events", json.RawMessage(`{"event_name":"INSERT"}`))
	if err != nil {
		t.Fatalf("InvokeApp: %v", err)
	}
	if invoked != 1 {
		t.Fatalf("invoked = %d, want 1", invoked)
	}
	got := exec.got()
	if len(got) != 1 || got[0] != "events.created.handler" {
		t.Fatalf("executed handlers = %v, want [events.created.handler]", got)
	}

	// A non-matching event runs nothing and answers zero (success).
	invoked, err = InvokeApp(context.Background(), path, "user-events", json.RawMessage(`{"event_name":"MODIFY"}`))
	if err != nil {
		t.Fatalf("non-matching InvokeApp: %v", err)
	}
	if invoked != 0 {
		t.Fatalf("non-matching invoked = %d, want 0", invoked)
	}
	if len(exec.got()) != 1 {
		t.Fatalf("a non-matching event must execute nothing, got %v", exec.got())
	}
}

// TestRuntimeSocketCloseCancelsInflightInvoke verifies Close promptly cancels an
// in-flight manual invocation (via the server's base context) instead of waiting
// for the invocation bound, so worker shutdown is never held by a wedged handler.
func TestRuntimeSocketCloseCancelsInflightInvoke(t *testing.T) {
	path := testSocketPath(t)
	inv := &fakeInvoker{entered: make(chan struct{}), release: make(chan struct{})}
	s, err := NewSocketServer(
		path,
		&fakeSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetInvoker(inv)

	// Dial directly (not through InvokeApp) so the client deadline does not
	// interfere; the invocation blocks in the invoker until Close cancels it.
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if err := json.NewEncoder(conn).Encode(socketRequest{
		Command: cmdInvokeApp, App: "fn", Event: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("encode: %v", err)
	}

	// Wait until the invoker is actually blocked inside the call, then Close.
	select {
	case <-inv.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("invoker was not entered")
	}
	closed := make(chan struct{})
	go func() {
		_ = s.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return promptly; the in-flight invocation was not cancelled")
	}
}

// TestInvokeAppClientCancelAborts verifies a cancelled client context
// (Ctrl-C) aborts an in-flight manual invocation promptly rather than waiting out
// the invocation deadline: the client closes its connection and the call returns.
func TestInvokeAppClientCancelAborts(t *testing.T) {
	path := testSocketPath(t)
	inv := &fakeInvoker{entered: make(chan struct{}), release: make(chan struct{})}
	s, err := NewSocketServer(
		path,
		&fakeSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetInvoker(inv)
	t.Cleanup(func() { _ = s.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := InvokeApp(ctx, path, "fn", json.RawMessage(`{}`))
		done <- err
	}()

	select {
	case <-inv.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("invoker was not entered")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrInvokeUnavailable) {
			t.Fatalf("error = %v, want ErrInvokeUnavailable after cancel", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("InvokeApp did not abort promptly on client cancel")
	}
}
