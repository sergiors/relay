//go:build !integration && !e2e

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/testutil"
)

// These tests pin the shutdown teardown contract of one execution container:
// a SHUTDOWN discard of an IDLE container first closes the authenticated
// execution channel (so a managed bootstrap can flush its process-lifetime
// provider) and waits a bounded grace for the process to confirm exit before
// force-killing; every other discard reason — and a busy container, and a
// shutdown discard outside the Manager's final cache-teardown phase — keeps
// the historical immediate kill-then-remove order. A shutdown teardown also
// joins the container's reader, monitor, and exit-watcher goroutines, so the
// final cache teardown leaves none behind.

// closeSignalConn wraps the client end of the control-channel pipe so a test
// can observe the exact moment a teardown closes the execution channel.
type closeSignalConn struct {
	net.Conn
	closed chan struct{}
	once   sync.Once
}

func (c *closeSignalConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func (c *closeSignalConn) closedObserved() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

// shutdownDrainFixture is one directly constructed execution container wired to
// a net.Pipe control channel and a scripted Docker client, with the full
// production goroutine set (protocol reader, death monitor, exit watcher)
// started exactly as connectExecutionContainer starts them.
type shutdownDrainFixture struct {
	c     *executionContainer
	peer  net.Conn
	ops   *managerOps
	conn  *closeSignalConn
	waits atomic.Int32
	kills atomic.Int32
	// channelClosedAtKill records whether the execution channel was already
	// closed when the first force-kill was issued.
	channelClosedAtKill atomic.Bool
	// removes counts the scripted Docker container-removal calls, so a test can
	// distinguish a teardown that physically removed the container from one
	// that gave up before issuing the call.
	removes atomic.Int32
}

// waitRoute builds the scripted /wait route. While confirmExit is set, a wait
// request succeeds as soon as the execution channel has been closed (the
// bootstrap observed EOF and exited); otherwise it blocks until its own context
// expires (a bootstrap that never exits). Either way the request is bounded by
// its context, exactly like the real daemon call.
func (f *shutdownDrainFixture) waitRoute(confirmExit bool) dockerRoute {
	return dockerRoute{
		method: http.MethodPost,
		path:   "/wait",
		body:   `{"StatusCode":0}`,
		fail: func(req *http.Request) error {
			f.waits.Add(1)
			if !confirmExit {
				<-req.Context().Done()
				return req.Context().Err()
			}
			select {
			case <-f.conn.closed:
				return nil
			case <-req.Context().Done():
				return req.Context().Err()
			}
		},
	}
}

// defaultFixtureShutdownGrace is the fixture's configured cleanup window when
// a test does not override it: short enough for a drain test to observe an
// expiring grace quickly, positive enough to exercise the graceful path.
const defaultFixtureShutdownGrace = 300 * time.Millisecond

// shutdownDrainConfig customizes the container under test. It is applied when
// the fixture constructs the container — BEFORE the production goroutines
// start — so configuration never races the reader, monitor, or exit watcher
// (which read the container's fields for their whole lifetime).
type shutdownDrainConfig struct {
	credential            string
	supportsShutdownGrace bool
	shutdownGrace         time.Duration
}

// grace returns the configured window, falling back to the fixture default for
// a zero value (mirroring WithShutdownGrace's fallback contract).
func (c shutdownDrainConfig) grace() time.Duration {
	if c.shutdownGrace > 0 {
		return c.shutdownGrace
	}
	return defaultFixtureShutdownGrace
}

// newShutdownDrainFixture builds the container with the full production
// goroutine set. confirmExit controls whether the scripted daemon reports the
// process gone once the channel closes (see waitRoute).
func newShutdownDrainFixture(t *testing.T, confirmExit bool) *shutdownDrainFixture {
	t.Helper()
	return newShutdownDrainFixtureConfig(t, confirmExit, shutdownDrainConfig{})
}

// newShutdownDrainFixtureConfig is newShutdownDrainFixture with an explicit
// container configuration (execution credential, shutdown-frame capability,
// configured cleanup window).
func newShutdownDrainFixtureConfig(
	t *testing.T, confirmExit bool, cfg shutdownDrainConfig,
) *shutdownDrainFixture {
	t.Helper()
	f := &shutdownDrainFixture{ops: newManagerOps(nil)}

	clientEnd, peerEnd := net.Pipe()
	t.Cleanup(func() { _ = peerEnd.Close() })
	conn := &closeSignalConn{Conn: clientEnd, closed: make(chan struct{})}
	f.conn = conn
	f.peer = peerEnd

	cli := newScriptedDockerClient(t,
		f.waitRoute(confirmExit),
		dockerRoute{
			method: http.MethodPost, path: "/kill",
			onMatch: func() {
				if f.kills.Add(1) == 1 {
					f.channelClosedAtKill.Store(conn.closedObserved())
				}
			},
		},
		dockerRoute{
			method: http.MethodDelete, path: "/containers/", body: "{}",
			onMatch: func() { f.removes.Add(1) },
		},
	)

	f.c = &executionContainer{
		cli:                   cli,
		log:                   testutil.DiscardLogger(),
		fn:                    "test-fn",
		image:                 "test-image",
		id:                    "test-container",
		supportsShutdownGrace: cfg.supportsShutdownGrace,
		credential:            cfg.credential,
		ops: containerOps{
			lifecycle:     f.ops.context(),
			gate:          f.ops,
			shutdownGrace: cfg.grace(),
		},
		conn:       conn,
		fail:       make(chan failEvent, 4),
		exitInfo:   make(chan exitInfo, 1),
		connErr:    make(chan error, 1),
		protoErr:   make(chan error, 1),
		closed:     make(chan struct{}),
		readerDone: make(chan struct{}),
	}
	go f.c.readResponses()

	f.c.monitorDone = make(chan struct{})
	go f.c.monitor()

	f.c.watchDone = make(chan struct{})
	go f.c.watchExit()
	return f
}

// waitWatcherAdmitted blocks until the exit watcher has issued its long-lived
// wait request, so a test sequences shutdown steps against the real watcher.
func (f *shutdownDrainFixture) waitWatcherAdmitted(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for f.waits.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the exit watcher never issued its wait request")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// assertGoroutinesJoined proves the reader, monitor, and exit watcher have all
// concluded (their completion channels are closed).
func (f *shutdownDrainFixture) assertGoroutinesJoined(t *testing.T) {
	t.Helper()
	for name, ch := range map[string]chan struct{}{
		"protocol reader": f.c.readerDone,
		"death monitor":   f.c.monitorDone,
		"exit watcher":    f.c.watchDone,
	} {
		select {
		case <-ch:
		case <-time.After(execChannelWatchdog):
			t.Errorf("%s goroutine did not exit after the teardown", name)
		}
	}
}

// TestShutdownTeardownDrainsIdleBootstrapBeforeKill proves the graceful half:
// given an idle container whose Manager is in the final cache-teardown phase,
// a shutdown discard closes the execution channel FIRST, then waits for the
// process to confirm exit within the grace, then removes WITHOUT killing — and
// the teardown joins every container goroutine and releases its operation.
func TestShutdownTeardownDrainsIdleBootstrapBeforeKill(t *testing.T) {
	f := newShutdownDrainFixture(t, true)
	f.waitWatcherAdmitted(t)

	// Manager shutdown sequence: normal work closes (cancelling the watcher's
	// long-lived wait), then the cache-teardown phase opens.
	f.ops.closeNormal()
	select {
	case <-f.c.watchDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the exit watcher did not conclude when normal admission closed")
	}
	f.ops.openTeardown()

	if !f.c.discardContext(context.Background(), reasonShutdown) {
		t.Fatal("the first shutdown discard must perform the teardown")
	}

	// The channel closed so the bootstrap could clean up, the process confirmed
	// exit, and no force-kill was ever issued.
	if !f.conn.closedObserved() {
		t.Error("shutdown teardown must close the execution channel before waiting")
	}
	if f.waits.Load() < 2 {
		t.Errorf("wait requests = %d, want >= 2 (watcher plus the drain)", f.waits.Load())
	}
	if n := f.kills.Load(); n != 0 {
		t.Errorf("kills = %d, want 0 (the bootstrap confirmed exit within the grace)", n)
	}
	if n := f.ops.count(); n != 0 {
		t.Errorf("operations after teardown = %d, want 0", n)
	}
	f.assertGoroutinesJoined(t)

	// The container is gone and refuses reuse.
	select {
	case <-f.c.removalDone():
	default:
		t.Error("removalDone must be closed after the teardown")
	}
	if !f.c.dead() {
		t.Error("a torn-down container must report dead")
	}
}

// TestShutdownTeardownForceKillsAfterDrainGraceExpires proves the bound: the
// channel still closes first (the bootstrap gets its cleanup opportunity), but
// a process that never exits is force-killed when the grace expires — the
// whole teardown stays within the shutdown context's budget.
func TestShutdownTeardownForceKillsAfterDrainGraceExpires(t *testing.T) {
	f := newShutdownDrainFixture(t, false) // the "bootstrap" never confirms exit
	f.waitWatcherAdmitted(t)
	f.ops.closeNormal()
	select {
	case <-f.c.watchDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the exit watcher did not conclude when normal admission closed")
	}
	f.ops.openTeardown()

	// The configured cleanup window is the effective grace: with 300ms
	// configured, the drain actually waits rather than spending the context's
	// termination margin.
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	start := time.Now()
	if !f.c.discardContext(ctx, reasonShutdown) {
		t.Fatal("the first shutdown discard must perform the teardown")
	}
	elapsed := time.Since(start)

	if !f.conn.closedObserved() {
		t.Error("the execution channel must close before the grace wait")
	}
	if f.waits.Load() < 2 {
		t.Errorf("wait requests = %d, want >= 2 (the drain must actually wait)", f.waits.Load())
	}
	if n := f.kills.Load(); n != 1 {
		t.Errorf("kills = %d, want 1 (an idle container that never exits is force-killed)", n)
	}
	if !f.channelClosedAtKill.Load() {
		t.Error("the force-kill must happen after the channel close")
	}
	if n := f.ops.count(); n != 0 {
		t.Errorf("operations after teardown = %d, want 0", n)
	}
	if elapsed > 3*time.Second {
		t.Errorf("teardown took %v, want it bounded by the shutdown budget", elapsed)
	}
	f.assertGoroutinesJoined(t)
}

// TestShutdownTeardownBusyContainerSkipsDrain proves shutdown never waits out
// an in-flight handler: while an invocation holds the container's exchange
// slot, a shutdown discard skips the drain entirely (no wait request, no early
// channel close) and keeps the historical immediate interrupt teardown.
func TestShutdownTeardownBusyContainerSkipsDrain(t *testing.T) {
	f := newShutdownDrainFixture(t, true)
	f.waitWatcherAdmitted(t)
	f.ops.closeNormal()
	select {
	case <-f.c.watchDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the exit watcher did not conclude when normal admission closed")
	}
	f.ops.openTeardown()

	// Park a real invocation in its response read: it holds ioMu for the whole
	// exchange, so the drain's try-lock must fail.
	invokeDone := make(chan error, 1)
	go func() {
		_, err := f.c.Invoke(context.Background(), "index.run", []byte(`{}`), nil, false)
		invokeDone <- err
	}()
	// The request frame arriving on the peer proves the exchange is in flight
	// (and holds the container's io slot).
	waitRead(t, readRequestAsync(f.peer))

	waitsBefore := f.waits.Load()
	if !f.c.discardContext(context.Background(), reasonShutdown) {
		t.Fatal("the first shutdown discard must perform the teardown")
	}
	if n := f.waits.Load(); n != waitsBefore {
		t.Errorf("drain wait requests = %d, want %d (a busy container skips the drain)",
			n, waitsBefore)
	}
	if n := f.kills.Load(); n != 1 {
		t.Errorf("kills = %d, want 1 (immediate interrupt teardown)", n)
	}
	if f.channelClosedAtKill.Load() {
		t.Error("the busy container's channel must not be closed before the kill")
	}
	// The parked invocation is released by the teardown's channel close.
	select {
	case <-invokeDone:
	case <-time.After(execChannelWatchdog):
		t.Error("the parked invocation never returned after the teardown")
	}
	if n := f.ops.count(); n != 0 {
		t.Errorf("operations after teardown = %d, want 0", n)
	}
	f.assertGoroutinesJoined(t)
}

// TestPythonShutdownUsesOneDeadline pins the Python bootstrap's shared
// shutdown budget statically: Relay announces the effective grace in an
// authenticated frame, cleanup and the provider flush draw from one monotonic
// deadline, and neither phase has an independent fixed timeout. The Go grace
// helpers remain bounded by the shutdown context and reserve a termination
// margin so the force-kill and removal still run.
func TestPythonShutdownUsesOneDeadline(t *testing.T) {
	readSource := func(name string) string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("python", name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		return string(raw)
	}
	server := readSource("_relay_server.py")
	telemetry := readSource("_relay_telemetry.py")
	shutdown := readSource("_relay_shutdown.py")

	for source, obsolete := range map[string]string{
		server:    "DEPENDENCY_CLEANUP_TIMEOUT_SECONDS",
		telemetry: "SHUTDOWN_TIMEOUT_SECONDS",
	} {
		if strings.Contains(source, obsolete) {
			t.Errorf("Python shutdown must not allocate a fixed %s timeout", obsolete)
		}
	}
	for _, required := range []string{
		"validate_shutdown_frame",
		"shutdown_state.receive",
		"budget_from_grace_ms",
		"deadline.remaining()",
	} {
		if !strings.Contains(server, required) {
			t.Errorf("_relay_server.py must share the announced shutdown grace through %q", required)
		}
	}
	for _, required := range []string{
		"DEFAULT_SHUTDOWN_BUDGET_SECONDS",
		"PROCESS_EXIT_MARGIN_SECONDS",
		"budget_from_grace_ms",
	} {
		if !strings.Contains(shutdown, required) {
			t.Errorf("_relay_shutdown.py must define %q", required)
		}
	}

	parseSeconds := func(pattern, label string) time.Duration {
		t.Helper()
		match := regexp.MustCompile(pattern).FindStringSubmatch(shutdown)
		if match == nil {
			t.Fatalf("%s not found in _relay_shutdown.py", label)
		}
		value, err := strconv.ParseFloat(match[1], 64)
		if err != nil {
			t.Fatalf("parse %s %q: %v", label, match[1], err)
		}
		return time.Duration(value * float64(time.Second))
	}
	fallback := parseSeconds(
		`DEFAULT_SHUTDOWN_BUDGET_SECONDS\s*=\s*([0-9.]+)`,
		"DEFAULT_SHUTDOWN_BUDGET_SECONDS")
	margin := parseSeconds(
		`PROCESS_EXIT_MARGIN_SECONDS\s*=\s*([0-9.]+)`,
		"PROCESS_EXIT_MARGIN_SECONDS")
	if fallback >= DefaultShutdownGrace {
		t.Errorf("legacy EOF fallback %v must fit inside the default grace %v",
			fallback, DefaultShutdownGrace)
	}
	if margin <= 0 || margin >= DefaultShutdownGrace {
		t.Errorf("process exit margin %v must be small and positive", margin)
	}

	// The grace is the configured cap with no deadline, reduced by the
	// termination margin under one, and zero once the budget is too short.
	if got := shutdownFlushGrace(context.Background(), DefaultShutdownGrace); got != DefaultShutdownGrace {
		t.Errorf("grace without a deadline = %v, want the configured %v", got, DefaultShutdownGrace)
	}
	budget := 400 * time.Millisecond
	budgeted, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	// The effective grace leaves the termination margin reserved, allowing a
	// little elapsed time between creating the context and reading the grace.
	if got := shutdownFlushGrace(budgeted, DefaultShutdownGrace); got != 0 {
		t.Errorf("grace with %v remaining = %v, want 0 (termination margin wins)", budget, got)
	}
	shortBudget, cancelShort := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancelShort()
	if got := shutdownFlushGrace(shortBudget, DefaultShutdownGrace); got <= 1900*time.Millisecond || got > 2*time.Second {
		t.Errorf("grace with 12s remaining = %v, want the 2s after the 10s termination margin", got)
	}
	expired, cancelExpired := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancelExpired()
	<-expired.Done()
	if got := shutdownFlushGrace(expired, DefaultShutdownGrace); got != 0 {
		t.Errorf("grace with an expired budget = %v, want 0 (force-kill immediately)", got)
	}
}

// TestCombinedRuntimeShutdownBudgetFitsContainerGrace pins the cross-language
// shutdown budget statically: Python uses the grace Relay announces on the
// authenticated channel, so it has no independent cleanup or flush bound, while
// Node's provider flush plus exit-stream flush must fit inside its process
// shutdown deadline. The whole Node deadline, the Python legacy EOF fallback,
// and the Go grace helper must each fit strictly inside the default container
// grace, so an idle container's shutdown can never be truncated by the
// force-kill. Every constant is read from its module source.
func TestCombinedRuntimeShutdownBudgetFitsContainerGrace(t *testing.T) {
	readSource := func(path string) string {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		return string(raw)
	}
	// seconds parses a floating-point seconds constant from a module source.
	seconds := func(path, pattern, label string) time.Duration {
		t.Helper()
		match := regexp.MustCompile(pattern).FindStringSubmatch(readSource(path))
		if match == nil {
			t.Fatalf("%s not found in %s", label, path)
		}
		value, err := strconv.ParseFloat(match[1], 64)
		if err != nil {
			t.Fatalf("parse %s %q: %v", label, match[1], err)
		}
		return time.Duration(value * float64(time.Second))
	}
	// millis parses a whole-millisecond constant from a module source.
	millis := func(path, pattern, label string) time.Duration {
		t.Helper()
		match := regexp.MustCompile(pattern).FindStringSubmatch(readSource(path))
		if match == nil {
			t.Fatalf("%s not found in %s", label, path)
		}
		value, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil {
			t.Fatalf("parse %s %q: %v", label, match[1], err)
		}
		return time.Duration(value) * time.Millisecond
	}

	pythonServer := filepath.Join("python", "_relay_server.py")
	pythonTelemetry := filepath.Join("python", "_relay_telemetry.py")
	pythonShutdown := filepath.Join("python", "_relay_shutdown.py")
	nodeTelemetry := filepath.Join("node", "telemetry.mjs")
	nodeProtocol := filepath.Join("node", "protocol.mjs")

	// Python no longer budgets cleanup and flush independently; both draw from
	// the deadline Relay announces.
	for source, obsolete := range map[string]string{
		readSource(pythonServer):    "DEPENDENCY_CLEANUP_TIMEOUT_SECONDS",
		readSource(pythonTelemetry): "SHUTDOWN_TIMEOUT_SECONDS",
	} {
		if strings.Contains(source, obsolete) {
			t.Errorf("Python shutdown must not allocate a fixed %s timeout", obsolete)
		}
	}

	pythonFallback := seconds(pythonShutdown,
		`DEFAULT_SHUTDOWN_BUDGET_SECONDS\s*=\s*([0-9.]+)`,
		"DEFAULT_SHUTDOWN_BUDGET_SECONDS")
	pythonMargin := seconds(pythonShutdown,
		`PROCESS_EXIT_MARGIN_SECONDS\s*=\s*([0-9.]+)`,
		"PROCESS_EXIT_MARGIN_SECONDS")
	// Node no longer budgets provider flush and exit-stream flush separately;
	// its protocol keeps one process deadline and the telemetry module draws
	// from the same announced grace.
	for source, obsolete := range map[string]string{
		readSource(nodeTelemetry): "SHUTDOWN_TIMEOUT_MS = 7500",
		readSource(nodeProtocol):  "PROCESS_EXIT_FLUSH_TIMEOUT_MS",
	} {
		if strings.Contains(source, obsolete) {
			t.Errorf("Node shutdown must not allocate independent %q", obsolete)
		}
	}
	if !strings.Contains(readSource(nodeProtocol), "shutdown-grace-v1") ||
		!strings.Contains(readSource(nodeTelemetry), "shutdownDeadline.remainingMs()") {
		t.Error("Node shutdown must share the announced grace through one deadline")
	}

	nodeProcess := millis(nodeProtocol,
		`PROCESS_SHUTDOWN_TIMEOUT_MS\s*=\s*([0-9]+)`, "PROCESS_SHUTDOWN_TIMEOUT_MS")

	// the coordinated values, pinned so any side's re-budgeting is deliberate
	if pythonFallback != 9*time.Second {
		t.Errorf("Python legacy EOF fallback = %v, want the coordinated 9s", pythonFallback)
	}
	if pythonMargin != time.Second {
		t.Errorf("Python process exit margin = %v, want the coordinated 1s", pythonMargin)
	}
	if nodeProcess != 10000*time.Millisecond {
		t.Errorf("Node process shutdown bound = %v, want the coordinated 10s", nodeProcess)
	}

	// Python: the legacy EOF fallback must fit strictly inside the container
	// grace; the margin is reserved inside a frame-provided grace.
	if pythonFallback >= DefaultShutdownGrace {
		t.Errorf("Python legacy shutdown budget %v must fit strictly inside the drain grace %v",
			pythonFallback, DefaultShutdownGrace)
	}
	if pythonMargin >= pythonFallback {
		t.Errorf("Python exit margin %v must leave cleanup budget inside %v",
			pythonMargin, pythonFallback)
	}

	// ...and the whole Node process deadline must fit strictly inside the same
	// container grace
	if nodeProcess >= DefaultShutdownGrace {
		t.Errorf("Node process shutdown bound %v must fit strictly inside the drain grace %v, "+
			"or the container is force-killed before the process can exit",
			nodeProcess, DefaultShutdownGrace)
	}
}

// TestNonShutdownTeardownsStayImmediate proves every non-shutdown discard
// reason keeps the historical kill-then-remove order even when the container
// is idle and the Manager is in the cache-teardown phase: no drain wait is
// issued and the channel is not closed ahead of the kill.
func TestNonShutdownTeardownsStayImmediate(t *testing.T) {
	reasons := []string{
		reasonTimeout,
		reasonProtocolError,
		reasonProcessExit,
		reasonImageChanged,
		reasonResourcesChanged,
	}
	for _, reason := range reasons {
		t.Run(reason, func(t *testing.T) {
			f := newShutdownDrainFixture(t, true)
			f.waitWatcherAdmitted(t)
			f.ops.closeNormal()
			select {
			case <-f.c.watchDone:
			case <-time.After(execChannelWatchdog):
				t.Fatal("the exit watcher did not conclude when normal admission closed")
			}
			f.ops.openTeardown()

			watchesBefore := f.waits.Load()
			if !f.c.discardContext(context.Background(), reason) {
				t.Fatalf("the first %s discard must perform the teardown", reason)
			}
			if n := f.waits.Load(); n != watchesBefore {
				t.Errorf("wait requests = %d, want %d (non-shutdown teardown never drains)",
					n, watchesBefore)
			}
			if n := f.kills.Load(); n != 1 {
				t.Errorf("kills = %d, want 1 (immediate teardown)", n)
			}
			if f.channelClosedAtKill.Load() {
				t.Error("the channel must not be closed before the kill")
			}
			if n := f.ops.count(); n != 0 {
				t.Errorf("operations after teardown = %d, want 0", n)
			}
			f.assertGoroutinesJoined(t)
		})
	}
}

// TestShutdownTeardownWithoutTeardownPhaseStaysImmediate pins the create-race
// boundary: a shutdown discard that runs BEFORE the Manager's final
// cache-teardown phase opens (normal admission already closed) keeps the
// historical immediate teardown — no drain, no wait — so an ordinary cleanup
// never blocks on a bootstrap flush it does not own.
func TestShutdownTeardownWithoutTeardownPhaseStaysImmediate(t *testing.T) {
	f := newShutdownDrainFixture(t, true)
	f.waitWatcherAdmitted(t)
	f.ops.closeNormal()
	select {
	case <-f.c.watchDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the exit watcher did not conclude when normal admission closed")
	}
	// The teardown phase deliberately stays closed.

	if !f.c.discardContext(context.Background(), reasonShutdown) {
		t.Fatal("the shutdown discard outside the teardown phase must still tear down")
	}
	if n := f.waits.Load(); n != 1 {
		t.Errorf("wait requests = %d, want 1 (only the watcher's; no drain outside the phase)", n)
	}
	if n := f.kills.Load(); n != 1 {
		t.Errorf("kills = %d, want 1 (immediate teardown outside the phase)", n)
	}
	if f.channelClosedAtKill.Load() {
		t.Error("the channel must not be closed before the kill")
	}
	if n := f.ops.count(); n != 0 {
		t.Errorf("operations after teardown = %d, want 0", n)
	}
	f.assertGoroutinesJoined(t)
}

// TestCacheCloseTearsDownDeadButUnclaimedContainer is the regression for the
// Runtime Manager shutdown deadlock between a container's self-discard gate and
// the pool's teardown. Given an idle execution container whose channel fails
// AFTER normal admission has closed, the reader/monitor poison it (dead() is
// true) but its own discard is refused by the closed gate, so claimDiscard
// never succeeds and no owner will ever close c.closed. When the
// cache-teardown phase then closes the pool, the teardown must NOT read dead()
// as proof that another owner is tearing the container down: it must attempt
// its own idempotent discard — the claim CAS turns a genuine race into a
// no-op — so the physical kill/remove happens and the removal-confirmation
// wait below has an owner that can close it. The old code skipped the discard
// for any dead container, so the bounded close returned with the container
// still alive, its removal unconfirmed, and the monitor goroutine still
// parked: every assertion after the close pins one half of that. The watchdog
// on the close prevents a true hang from wedging the test process, while the
// assertions — not the close returning — are what distinguish correct cleanup
// from a timeout escape.
func TestCacheCloseTearsDownDeadButUnclaimedContainer(t *testing.T) {
	f := newShutdownDrainFixture(t, false) // the bootstrap never confirms exit
	f.waitWatcherAdmitted(t)

	// Manager shutdown sequence: normal work closes (cancelling the watcher's
	// long-lived wait), then the cache-teardown phase opens.
	f.ops.closeNormal()
	select {
	case <-f.c.watchDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the exit watcher did not conclude when normal admission closed")
	}
	f.ops.openTeardown()

	// The execution channel fails while the container is idle. The reader
	// records the fatal failure and the monitor routes it, but the monitor's
	// self-discard is refused by the closed normal gate, so no teardown claim
	// is taken.
	_ = f.peer.Close()
	select {
	case <-f.c.readerDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the protocol reader did not conclude after the channel failed")
	}
	// The reader buffers the failure signal BEFORE exiting, so the monitor
	// draining it proves the failure was routed (the refused self-discard has
	// no other observable effect on an idle container with no pending
	// invocation).
	if !pollUntil(nil, execChannelWatchdog, func() bool { return len(f.c.connErr) == 0 }) {
		t.Fatal("the death monitor never consumed the reader's failure signal")
	}

	// Given: dead via the channel failure, but with no teardown claimed and no
	// removal confirmed — the state the old pool teardown misread as "another
	// owner is already handling it".
	if !f.c.dead() {
		t.Fatal("the failed channel must poison the container (dead)")
	}
	if f.c.dying.Load() {
		t.Fatal("the self-discard must be refused by the closed gate (claim still unclaimed)")
	}
	if f.c.removalConfirmed() {
		t.Fatal("no teardown has run, so the removal cannot be confirmed")
	}

	// The container sits IDLE in a real cache/pool, exactly as a warm
	// container does when its channel fails between invocations.
	cc := newContainerCache()
	cc.ops = f.ops // wired the way NewManager wires it (mgr.containers.ops)
	p := cc.poolFor(f.c.fn, 1)
	image, config := f.c.image, cc.appConfig(f.c.fn)
	p.mu.Lock()
	p.active = newGeneration(image, config)
	pc := &pooledContainer{c: f.c, image: image, config: config, gen: p.active}
	p.active.idle = append(p.active.idle, pc)
	p.mu.Unlock()

	// When: the cache-teardown phase closes with a bounded context, wired the
	// way Manager.CloseContext drives it (beginTeardown -> closeContext).
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	teardownCtx, release, err := f.ops.beginTeardown(ctx)
	if err != nil {
		t.Fatalf("beginTeardown: %v", err)
	}
	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		cc.closeContext(teardownCtx)
	}()
	select {
	case <-closeDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("cache close hung on the dead-but-unclaimed container")
	}
	release()

	// Then: the pool teardown itself claimed and physically tore the container
	// down; the bounded close returned only after that, never because it
	// waited out an owner that did not exist.
	if n := f.kills.Load(); n != 1 {
		t.Errorf("kills = %d, want 1 (the cache teardown must kill the dead container)", n)
	}
	if n := f.removes.Load(); n != 1 {
		t.Errorf("removes = %d, want 1 (the cache teardown must remove the dead container)", n)
	}
	if !f.c.removalConfirmed() {
		t.Error("the scripted remove must confirm the physical container is gone")
	}
	select {
	case <-f.c.removalDone():
	default:
		t.Error("removalDone must be closed once the teardown recorded its outcome")
	}
	f.assertGoroutinesJoined(t)
	if n := f.ops.count(); n != 0 {
		t.Errorf("operations after cache teardown = %d, want 0", n)
	}
}

// TestShutdownFlushGraceHonorsConfiguredWindow pins the configured window
// itself: when the shutdown context can accommodate the configured grace, the
// effective window is exactly that value — not the package default — and a
// generous deadline never extends it. A non-positive configured window falls
// back to the package default (matching WithShutdownGrace), never to "no
// grace".
func TestShutdownFlushGraceHonorsConfiguredWindow(t *testing.T) {
	const configured = 45 * time.Second
	if got := shutdownFlushGrace(context.Background(), configured); got != configured {
		t.Errorf("grace without a deadline = %v, want the configured %v", got, configured)
	}
	generous, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	if got := shutdownFlushGrace(generous, configured); got != configured {
		t.Errorf("grace under a generous deadline = %v, want the configured %v "+
			"(a deadline must never extend the window)", got, configured)
	}
	if got := shutdownFlushGrace(context.Background(), 0); got != DefaultShutdownGrace {
		t.Errorf("grace with a zero configured window = %v, want the default %v",
			got, DefaultShutdownGrace)
	}
	if got := shutdownFlushGrace(context.Background(), -time.Second); got != DefaultShutdownGrace {
		t.Errorf("grace with a negative configured window = %v, want the default %v",
			got, DefaultShutdownGrace)
	}
}

// TestShutdownFlushGraceNeverExtendsShutdownBudget pins the authority
// direction: a shorter Manager shutdown deadline always wins over the
// configured window. With a one-hour configured grace the effective window is
// the remaining budget minus ShutdownTerminationMargin (which reserves room
// for the force-kill and removal), and zero once the budget cannot cover the
// margin — so RUNTIME_SHUTDOWN_GRACE_PERIOD can never extend the shutdown
// context it runs inside.
func TestShutdownFlushGraceNeverExtendsShutdownBudget(t *testing.T) {
	const configured = time.Hour
	budgeted, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	got := shutdownFlushGrace(budgeted, configured)
	// ~2s remains after the 10s termination margin (a little elapsed since
	// the context was created).
	if got <= 1900*time.Millisecond || got > 2*time.Second {
		t.Errorf("grace with a 12s budget and %v configured = %v, want the ~2s "+
			"after the termination margin", configured, got)
	}
	exactMargin, cancelMargin := context.WithTimeout(
		context.Background(), ShutdownTerminationMargin)
	defer cancelMargin()
	if got := shutdownFlushGrace(exactMargin, configured); got != 0 {
		t.Errorf("grace with only the termination margin left = %v, "+
			"want 0 (force-kill immediately)", got)
	}
	expired, cancelExpired := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancelExpired()
	<-expired.Done()
	if got := shutdownFlushGrace(expired, configured); got != 0 {
		t.Errorf("grace with an expired budget = %v, want 0 (force-kill immediately)", got)
	}
}

// TestShutdownTeardownSendsAuthenticatedFrameToCapableBootstrap pins the
// shutdown-frame contract end to end: a bootstrap that advertised the
// shutdown-grace capability receives ONE authenticated frame carrying the
// effective grace — the configured window here, because the shutdown context
// has no deadline — before the channel closes, and the frame authenticates
// under this container's own execution-channel credential over the decimal
// milliseconds. The teardown then stays graceful: the process confirms exit
// and no kill is issued.
func TestShutdownTeardownSendsAuthenticatedFrameToCapableBootstrap(t *testing.T) {
	secret, err := newExecutionCredential()
	if err != nil {
		t.Fatalf("credential: %v", err)
	}
	f := newShutdownDrainFixtureConfig(t, true, shutdownDrainConfig{
		credential:            secret,
		supportsShutdownGrace: true,
		shutdownGrace:         45 * time.Second,
	})
	f.waitWatcherAdmitted(t)
	f.ops.closeNormal()
	select {
	case <-f.c.watchDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the exit watcher did not conclude when normal admission closed")
	}
	f.ops.openTeardown()

	// net.Pipe writes block until the peer reads, so the frame read must be
	// armed before the teardown starts the write.
	frames := make(chan []byte, 1)
	readErrs := make(chan error, 1)
	go func() {
		raw, err := readFrame(f.peer, maxHandshakeFrame)
		if err != nil {
			readErrs <- err
			return
		}
		frames <- raw
	}()

	if !f.c.discardContext(context.Background(), reasonShutdown) {
		t.Fatal("the first shutdown discard must perform the teardown")
	}

	var raw []byte
	select {
	case raw = <-frames:
	case err := <-readErrs:
		t.Fatalf("read the shutdown frame: %v", err)
	case <-time.After(execChannelWatchdog):
		t.Fatal("the capable bootstrap never received the shutdown frame")
	}
	var frame shutdownFrame
	if err := json.Unmarshal(raw, &frame); err != nil {
		t.Fatalf("shutdown frame is not valid JSON: %v", err)
	}
	if frame.Type != frameTypeShutdown || frame.Version != executionProtocolVersion {
		t.Errorf("frame = %+v, want a versioned %q frame", frame, frameTypeShutdown)
	}
	if frame.GraceMS != 45000 {
		t.Errorf("graceMs = %d, want the configured window in milliseconds (45000)",
			frame.GraceMS)
	}
	if !verifyExecutionChallenge(secret, executionShutdownAuthContext,
		strconv.FormatInt(frame.GraceMS, 10), frame.MAC) {
		t.Error("the shutdown frame must authenticate under the container's own credential")
	}

	if !f.conn.closedObserved() {
		t.Error("the execution channel must close after the frame")
	}
	if f.waits.Load() < 2 {
		t.Errorf("wait requests = %d, want >= 2 (the drain must actually wait)",
			f.waits.Load())
	}
	if n := f.kills.Load(); n != 0 {
		t.Errorf("kills = %d, want 0 (the bootstrap confirmed exit within the grace)",
			n)
	}
	if n := f.ops.count(); n != 0 {
		t.Errorf("operations after teardown = %d, want 0", n)
	}
	f.assertGoroutinesJoined(t)
}

// TestShutdownTeardownWithholdsFrameFromLegacyBootstrap pins the
// compatibility gate: a bootstrap that did NOT advertise the shutdown-grace
// capability must observe the historical FIN-only shutdown — EOF with no frame
// at all — while still receiving its bounded cleanup opportunity and a
// graceful, kill-free teardown.
func TestShutdownTeardownWithholdsFrameFromLegacyBootstrap(t *testing.T) {
	f := newShutdownDrainFixtureConfig(t, true, shutdownDrainConfig{
		shutdownGrace: 45 * time.Second,
	})
	f.waitWatcherAdmitted(t)
	f.ops.closeNormal()
	select {
	case <-f.c.watchDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the exit watcher did not conclude when normal admission closed")
	}
	f.ops.openTeardown()

	if !f.c.discardContext(context.Background(), reasonShutdown) {
		t.Fatal("the first shutdown discard must perform the teardown")
	}
	if !f.conn.closedObserved() {
		t.Error("the legacy bootstrap must still observe the channel close")
	}
	// Reading after the close proves EOF arrived with NO frame before it.
	if _, err := readFrame(f.peer, maxHandshakeFrame); !errors.Is(err, io.EOF) {
		t.Errorf("legacy peer read error = %v, want io.EOF (FIN-only shutdown, no frame)",
			err)
	}
	if f.waits.Load() < 2 {
		t.Errorf("wait requests = %d, want >= 2 (the legacy drain still waits)",
			f.waits.Load())
	}
	if n := f.kills.Load(); n != 0 {
		t.Errorf("kills = %d, want 0 (the bootstrap confirmed exit within the grace)",
			n)
	}
	if n := f.ops.count(); n != 0 {
		t.Errorf("operations after teardown = %d, want 0", n)
	}
	f.assertGoroutinesJoined(t)
}

// TestConfiguredShutdownGraceNeverExtendsShutdownContext proves the authority
// direction end to end: an idle container configured with a one-hour shutdown
// grace but torn down under a 400ms Manager shutdown context gets no drain
// window at all (the budget cannot even cover the termination margin), so the
// channel closes WITHOUT a shutdown frame and the force-kill happens promptly
// — the configured hour never extends the context.
func TestConfiguredShutdownGraceNeverExtendsShutdownContext(t *testing.T) {
	secret, err := newExecutionCredential()
	if err != nil {
		t.Fatalf("credential: %v", err)
	}
	f := newShutdownDrainFixtureConfig(t, false, shutdownDrainConfig{ // never confirms exit
		credential:            secret,
		supportsShutdownGrace: true,
		shutdownGrace:         time.Hour,
	})
	f.waitWatcherAdmitted(t)
	f.ops.closeNormal()
	select {
	case <-f.c.watchDone:
	case <-time.After(execChannelWatchdog):
		t.Fatal("the exit watcher did not conclude when normal admission closed")
	}
	f.ops.openTeardown()

	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	start := time.Now()
	if !f.c.discardContext(ctx, reasonShutdown) {
		t.Fatal("the first shutdown discard must perform the teardown")
	}
	elapsed := time.Since(start)

	if !f.conn.closedObserved() {
		t.Error("the execution channel must close before the force-kill")
	}
	if _, err := readFrame(f.peer, maxHandshakeFrame); !errors.Is(err, io.EOF) {
		t.Errorf("peer read error = %v, want io.EOF (no frame beyond the context budget)",
			err)
	}
	if n := f.kills.Load(); n != 1 {
		t.Errorf("kills = %d, want 1 (no usable window, so the idle container is force-killed)",
			n)
	}
	if !f.channelClosedAtKill.Load() {
		t.Error("the force-kill must happen after the channel close")
	}
	if elapsed > 3*time.Second {
		t.Errorf("teardown took %v, want it bounded by the 400ms shutdown context, "+
			"not the one-hour configured grace", elapsed)
	}
	if n := f.ops.count(); n != 0 {
		t.Errorf("operations after teardown = %d, want 0", n)
	}
	f.assertGoroutinesJoined(t)
}
