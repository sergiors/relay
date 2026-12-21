//go:build integration

// This file exercises the worker's graceful-shutdown path against real
// external services: real Docker execution (an in-flight handler container)
// and real Redis (PEL state, invocation keys, PostgreSQL flush).
//
// This file is excluded from the default suite by the integration build tag.
// Running it (`go test -tags=integration ./...`) REQUIRES both a reachable
// Docker daemon AND Redis at TEST_REDIS_URI; a missing
// dependency fails the affected tests rather than skipping them. Start Docker
// and Redis, or point DOCKER_HOST/TEST_REDIS_URI at running instances. The
// Docker daemon is located via client.FromEnv, so DOCKER_HOST, the local socket,
// and a socket proxy are all respected.
package worker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"
	"github.com/redis/go-redis/v9"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/observability/metrics"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// workerConfig carries the test-controlled constants that replace the package
// CONSTANTS (app.Dir) and the env-derived values in Run().
// The worker binary reads the literal "/apps" and "/var/lib/relay/...",
// which are not writable on the host, so the test forks the wiring IN-PROCESS
// with these values instead (the same pattern TestIntegrationMetricsEndpoint
// uses, but with the FULL wiring including the real Consume loop and real Docker
// execution).
type workerConfig struct {
	redisURI     string
	stream       string
	group        string
	consumerName string
	// instanceID is this process's per-incarnation fencing token (state.Options
	// .Instance). It is deliberately NOT the node identity — that is
	// consumerName, standing in for the production NODE_ID — so a replacement
	// incarnation can reuse consumerName with a different instanceID.
	instanceID  string
	fnRoot      string
	stateDSN    string
	metricsAddr string
	// docker is the test's raw Docker client (testutil.RequireDocker). It is used
	// AFTER the manager closes, when the manager's own client is gone, to remove
	// exactly the app images this run built so the shared daemon does not
	// accumulate one managed image per test run. Nil disables that cleanup.
	docker *client.Client
}

// workerEnv is the running worker wiring plus the handles the test needs to
// drive and assert it.
type workerEnv struct {
	ctx          context.Context
	cancel       func()
	consumeDone  chan error
	buf          *testutil.SyncBuffer
	m            *metrics.Registry
	st           *state.State
	client       *redis.Client
	stream       string
	group        string
	consumerName string
	// nodeID is the node identity (the production NODE_ID): the state
	// handle's owner, the relay.node_id label, and the Redis consumer. It
	// equals consumerName; it is named separately so a test reads the identity it
	// asserts against (a replacement incarnation reuses it).
	nodeID string
	// stateDSN is the isolated schema DSN the harness opened, so a test can open
	// a replacement incarnation of the SAME node identity.
	stateDSN string
	// ready and loss are the readiness state and the once-only ownership-loss
	// latch the monitor drives; monitorDone closes when the monitor exits.
	ready       *readiness
	loss        *ownershipLoss
	monitorDone <-chan struct{}
	metricsDone chan error
	statsDone   chan struct{}
	// statsRestore is the startup restore snapshot, retained so the final
	// flush pairs with the same generations production passes at startup.
	statsRestore state.OwnStatsSnapshot
}

// startWorker replicates the ordering of Run() (internal/worker/worker.go) with
// test-controlled constants, but WITHOUT signal.NotifyContext: the test owns
// ctx/cancel, and cancel() is the exact runtime effect of SIGTERM (NotifyContext
// cancels its ctx when the signal arrives). Sending the real signal to the test
// process is not possible safely, so cancelling the NotifyContext-equivalent ctx
// is the faithful substitute. It mirrors Run's first preflight step (the Redis
// group bootstrap) but not the whole preflight: the test needs concrete handles
// (manager, state, consumer) to drive and assert the shutdown path.
//
// It also installs the real ownership monitor over the state handle's pinned
// NODE_ID lock (startOwnershipMonitor + ownershipLossAction), so both the
// graceful-shutdown and ownership-loss tests exercise the same detection path
// production does; the monitor is joined before the state handle closes.
//
// Consume runs in a goroutine writing to consumeDone so the test can observe
// when it returns after cancel, exactly as Run()'s blocking Consume would return
// on SIGTERM.
func startWorker(t *testing.T, cfg workerConfig) *workerEnv {
	t.Helper()
	if cfg.instanceID == "" {
		cfg.instanceID = fmt.Sprintf("inst-%d", time.Now().UnixNano())
	}
	buf := &testutil.SyncBuffer{}
	// DEBUG level: the mid-handler shutdown path logs its cancellation line at
	// Debug (expected shutdown coordination detail), and the assertions below
	// match it.
	logger := slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	redisOpts, err := testutil.ParseRedisOptions(cfg.redisURI)
	if err != nil {
		// ParseRedisOptions redacts the DSN, so a malformed TEST_REDIS_URI cannot
		// leak credentials into the failure.
		t.Fatalf("worker test Redis options (from TEST_REDIS_URI): %v", err)
	}
	rdb := redis.NewClient(redisOpts)
	t.Cleanup(func() { _ = rdb.Close() })

	// Remove this run's built app images. The cleanup is registered EARLY so
	// cleanup LIFO runs it LAST: by then the manager has closed (tearing down the
	// warm execution containers and closing the manager's own Docker client), the
	// lifecycle is cancelled (so the reconciler/consumer goroutines have stopped),
	// and the state handle is closed — nothing Relay started can still reference
	// the image when it is removed. Only the EXACT references this run built
	// (populated after Prepare below; the app names are unique per run) are
	// removed via the test's raw Docker client (the manager's own client is gone),
	// so shared dependency images and other runs' managed images are never
	// touched — no listing, no prune. Best-effort: a failure is logged, not fatal.
	var runImages []string
	if cfg.docker != nil {
		t.Cleanup(func() {
			rmCtx, rmCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer rmCancel()
			for _, img := range runImages {
				if _, err := cfg.docker.ImageRemove(rmCtx, img, client.ImageRemoveOptions{Force: true}); err != nil {
					t.Logf("integration cleanup: remove test image %s: %v", img, err)
				}
			}
		})
		// Remove this run's test-only control network. Production keeps the
		// node's control network forever (EnsureControlNetwork never removes it),
		// but this harness uses a unique per-run NODE_ID, so every run would
		// otherwise leave one empty bridge network behind on the shared daemon.
		// Registered here (before manager.Close below) so cleanup LIFO runs it
		// AFTER the manager has torn down its execution containers; removal is
		// strictly scoped to the exact name and ownership labels and only
		// happens when no container remains attached.
		t.Cleanup(func() { removeTestControlNetwork(t, cfg.docker, cfg.consumerName) })
	}

	m := metrics.New()

	ctx, cancel := context.WithCancel(context.Background())
	// Tear the wiring down on EVERY exit path, including a t.Fatalf below
	// (EnsureGroup/Prepare failures): cleanup cancels ctx so the MetricsLogger,
	// metrics server, statsLoop, reconciler, and consumer goroutines stop and
	// join instead of leaking past the test. The test's own cancel() later is
	// the normal (SIGTERM-equivalent) shutdown path.
	t.Cleanup(cancel)

	// Mirror the FIRST step of Run()'s external-dependency preflight: the
	// Redis stream/group bootstrap runs before apps are loaded or the
	// state DB is opened. Run uses the package-level brokerredis.EnsureGroup (the
	// consumer method delegates to it), so this exercises the same path. The
	// remaining wiring below is bespoke to this shutdown test (it needs concrete
	// handles for its assertions), not a line-for-line copy of Run.
	if err := brokerredis.EnsureGroup(ctx, rdb, cfg.stream, cfg.group); err != nil {
		t.Fatalf("ensure group: %v", err)
	}

	loader := app.NewLoader(cfg.fnRoot, logger)
	functions, err := loader.Load()
	if err != nil {
		t.Fatalf("load apps: %v", err)
	}

	st, err := state.Open(context.Background(), state.Options{DSN: cfg.stateDSN, NodeID: cfg.consumerName, Instance: cfg.instanceID, Logger: logger})
	if err != nil {
		t.Fatalf("state open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// The ownership monitor mirrors the worker: it re-verifies the pinned
	// NODE_ID lock through the real State.VerifyOwnerLock and, on a detected
	// loss, runs the shared once-only action (clear readiness, cancel the
	// lifecycle) exactly as production does. Readiness is marked ready at the
	// ready-to-consume boundary below with the SAME live dependency probe
	// production installs (startReady), so the flag the loss action clears is
	// backed by a real probe rather than a bare bool.
	ready := newReadiness(ctx)
	loss := &ownershipLoss{}
	monitorDone := startOwnershipMonitor(ctx,
		ownershipLossAction(loss, ready, logger, cfg.consumerName, cfg.instanceID, cancel),
		ownershipMonitorConfig{
			verify:   st.VerifyOwnerLock,
			interval: 100 * time.Millisecond,
			timeout:  time.Second,
		})
	// Join the monitor BEFORE the state handle closes: the monitor reads the
	// pinned lock connection, so the state handle must not close beneath it.
	// Cleanups run LIFO and this is registered after st.Close, so it runs first.
	t.Cleanup(func() {
		cancel()
		select {
		case <-monitorDone:
		case <-time.After(10 * time.Second):
		}
	})
	if err := st.RebuildFromFS(context.Background(), cfg.fnRoot); err != nil {
		t.Fatalf("state rebuild: %v", err)
	}
	if err := st.PruneRemoved(context.Background(), cfg.fnRoot); err != nil {
		t.Errorf("state write error: %v", err)
	}
	fencingTokens := make(map[string]state.FencingToken, len(functions))
	for _, fn := range functions {
		fencingToken, err := st.RecordDiscovered(context.Background(), fn)
		if err != nil {
			t.Fatalf("record discovered %s: %v", fn.Name, err)
		}
		if fencingToken <= 0 {
			t.Fatalf("record discovered %s returned invalid fencing token %d",
				fn.Name, fencingToken)
		}
		fencingTokens[fn.Name] = fencingToken
	}
	statsRestore := restorePersistedStats(m, st)

	manager, err := runtime.NewManager(logger, m, cfg.consumerName)
	if err != nil {
		t.Fatalf("runtime manager: %v", err)
	}
	t.Cleanup(func() { _ = manager.Close() })
	// Mirror Run's preflight: the execution control network is provisioned
	// after manager creation and before any Prepare, readiness probe, or
	// Consume, so the harness fails under the same conditions production does.
	if err := manager.EnsureControlNetwork(context.Background()); err != nil {
		t.Fatalf("ensure control network: %v", err)
	}

	// Conservative startup orphan sweep, nodeID-scoped so it never touches the
	// real relay container (hostname "relay-relay") or another worker's.
	sweepCtx, sweepCancel := context.WithTimeout(context.Background(), 30*time.Second)
	_, _ = manager.SweepOrphanContainers(sweepCtx, cfg.consumerName)
	sweepCancel()

	var prepared []*runner.PreparedApp
	fingerprints := make(map[string]string, len(functions))
	for _, fn := range functions {
		p, err := manager.Prepare(context.Background(), fn)
		if err != nil {
			t.Fatalf("prepare %s: %v", fn.Name, err)
		}
		fingerprints[fn.Name] = p.Fingerprint
		if _, err := st.RecordReconcileSuccess(context.Background(), fn.Name, p.Image, p.Fingerprint, time.Now(), fn, fencingTokens[fn.Name]); err != nil {
			t.Errorf("state write error: %v", err)
		}
		// Record the exact image ref this run built for post-close cleanup.
		if p.Image != "" {
			runImages = append(runImages, p.Image)
		}
		prepared = append(prepared, runner.NewPrepared(fn, p, manager))
	}

	consumer := brokerredis.NewConsumer(brokerredis.ConsumerConfig{
		Client:   rdb,
		Stream:   cfg.stream,
		Group:    cfg.group,
		Consumer: cfg.consumerName,
		Log:      logger,
		Metrics:  m,
		// PostgreSQL is the durable DLQ store, wired exactly as production
		// (newStreamConsumer): exhaustion routes rows there before any ACK.
		DLQStore: st,
		// A short XREADGROUP BLOCK (the production default is 5s): go-redis's
		// blocking read is not interrupted by ctx cancellation, so the read loop
		// observes shutdown only on the next block expiry. The message still has
		// to arrive and be delivered to the handler before the test cancels; the
		// shutdown path (container killed, message left pending, clean Consume
		// return) is identical either way, and the block is purely a read-poll
		// cadence. 250ms keeps the test's shutdown wait bounded without any
		// behavioral change to what is proven.
		Block: 250 * time.Millisecond,
	})

	// Start the metrics components the same way the worker does: named
	// variables, started separately, so the lifecycle reads the same as
	// production (create → start → stop on shutdown).
	metricsInstance := m
	metricsLogger := metrics.NewMetricsLogger(metricsInstance, 30*time.Second, func(format string, args ...any) {
		logger.Debug(fmt.Sprintf(format, args...))
	})
	go metricsLogger.Start(ctx)

	// The metrics server binds synchronously in Start (fail-fast on a taken
	// port) and serves in the background. On shutdown (ctx cancel) Stop performs
	// the bounded graceful close; the bounded context keeps a wedged handler
	// from hanging the test. metricsDone mirrors the old "server exited" signal
	// so the test can assert it stops promptly on cancel.
	metricsServer := metrics.NewServer(cfg.metricsAddr, metricsInstance.Handler(), logger)
	if err := metricsServer.Start(); err != nil {
		t.Fatalf("Metrics server start: %v", err)
	}
	metricsDone := make(chan error, 1)
	go func() {
		<-ctx.Done()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		metricsDone <- metricsServer.Stop(stopCtx)
	}()

	statsDone := make(chan struct{})
	go func() {
		defer close(statsDone)
		statsLoop(ctx, newStatsFlusher(st, m, statsRestore.Generations),
			statsFlushInterval)
	}()

	runWorker := runner.NewWithMetrics(prepared, logger, m)
	runWorker.SetNodeID(cfg.consumerName)
	runWorker.SetMaxHandlerTimeout(brokerredis.MaxRuleTimeout)

	rec := reconciler.New(
		reconciler.Config{
			Root:   cfg.fnRoot,
			State:  st,
			Retire: func(_ string, oldImage string) { runWorker.RetireImage(oldImage) },
			RemoveServices: func(_ string, retired func()) {
				// This harness wires no service coordinator, so the removal
				// settles immediately and the deferred retirement runs.
				retired()
			},
			RetireAppImages: runWorker.RemoveAppImages,
		},
		runWorker.Registry(),
		manager,
		logger,
	)
	for _, fn := range functions {
		rec.Seed(fn, fingerprints[fn.Name])
	}
	go rec.Start(ctx)

	// Cross the ready-to-consume boundary exactly as Run does — install the SAME
	// live dependency probe (Redis consumer health, a bounded Docker ping, and
	// NETWORKS verification) and mark ready — immediately before Consume. The
	// harness configures no NETWORKS, so the probe verifies none. This is what
	// makes the pre-loss readiness observable and the ownership-loss clear
	// meaningful; a bare setReady would leave Ready reporting "dependency probe
	// not wired".
	ready.startReady(consumer, manager, nil)

	consumeDone := make(chan error, 1)
	go func() {
		consumeDone <- consumer.Consume(ctx, runWorker.Handle)
	}()

	return &workerEnv{
		ctx: ctx, cancel: cancel, consumeDone: consumeDone,
		buf: buf, m: m, st: st, client: rdb,
		stream: cfg.stream, group: cfg.group, consumerName: cfg.consumerName,
		nodeID: cfg.consumerName, stateDSN: cfg.stateDSN,
		ready: ready, loss: loss, monitorDone: monitorDone,
		metricsDone: metricsDone, statsDone: statsDone, statsRestore: statsRestore,
	}
}

// removeTestControlNetwork removes this test run's execution-control network
// after the manager has closed and its execution containers are gone. It is
// test infrastructure only: production deliberately keeps the node's control
// network across restarts, but this harness gives each run a unique NODE_ID
// (the consumer name), so without cleanup one empty bridge network accumulates
// per run on the shared daemon.
//
// Removal is strictly scoped to the network this run created: the exact
// deterministic name (relay-control-<nodeID>) AND all three ownership labels
// must match, and removal happens only when no container is attached. Any
// mismatch or a still-attached network is logged and left in place, so a
// production network or another node's network is never touched.
func removeTestControlNetwork(t *testing.T, cli *client.Client, nodeID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	name := "relay-control-" + nodeID
	insp, err := cli.NetworkInspect(ctx, name, client.NetworkInspectOptions{})
	if err != nil {
		if cerrdefs.IsNotFound(err) {
			return
		}
		t.Logf("integration cleanup: inspect control network %s: %v", name, err)
		return
	}
	nw := insp.Network
	if nw.Name != name ||
		nw.Labels["relay.network.role"] != "execution-control" ||
		nw.Labels["relay.node_id"] != nodeID ||
		!strings.EqualFold(nw.Labels["relay.managed"], "true") {
		t.Logf("integration cleanup: control network %s is not this test's Relay-owned network; leaving it in place", name)
		return
	}
	if len(nw.Containers) != 0 {
		t.Logf("integration cleanup: control network %s still has %d attached container(s); leaving it in place", name, len(nw.Containers))
		return
	}
	if _, err := cli.NetworkRemove(ctx, nw.ID, client.NetworkRemoveOptions{}); err != nil {
		t.Logf("integration cleanup: remove control network %s: %v", name, err)
	}
}

// xadd appends an event to the stream (the producer shape: the payload travels
// in `value`) and returns the message ID.
func xadd(t *testing.T, cli *redis.Client, stream, event string) string {
	t.Helper()
	id, err := cli.XAdd(context.Background(), &redis.XAddArgs{
		Stream: stream,
		Values: map[string]any{"value": event},
	}).Result()
	if err != nil {
		t.Fatalf("xadd: %v", err)
	}
	return id
}

// pendingEntry returns the XPendingExt entry for id, or (zero, false) if absent.
func pendingEntry(cli *redis.Client, stream, group, id string) (redis.XPendingExt, bool) {
	entries, err := cli.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: stream, Group: group, Start: "-", End: "+", Count: 100,
	}).Result()
	if err != nil {
		return redis.XPendingExt{}, false
	}
	for _, pe := range entries {
		if pe.ID == id {
			return pe, true
		}
	}
	return redis.XPendingExt{}, false
}

// findContainerByLabels returns the ID of the first container (running or
// exited) carrying every label pair, or "" when none matches. It mirrors the
// sweep's own client-side label predicate.
func findContainerByLabels(ctx context.Context, cli *client.Client, labels map[string]string) string {
	list, err := cli.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return ""
	}
	for _, c := range list.Items {
		match := true
		for k, v := range labels {
			if c.Labels[k] != v {
				match = false
				break
			}
		}
		if match {
			return c.ID
		}
	}
	return ""
}

// waitForContainer polls until a container carrying every label appears,
// returning its ID. It is the synchronization point for "the handler is actually
// executing" — no arbitrary sleep. The bound is generous (45s) because on a
// cold daemon the first nodejs24.x build inside startWorker's Prepare can dominate;
// the container only appears once the image exists and the event is delivered.
func waitForContainer(t *testing.T, cli *client.Client, labels map[string]string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	for {
		if id := findContainerByLabels(ctx, cli, labels); id != "" {
			return id
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for container with labels %v", labels)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// waitForContainerGone polls until no container carries every label, or the
// deadline passes. AutoRemove removes the container asynchronously after the
// process stops, so callers must await removal rather than assert it at the
// instant Execute returns.
func waitForContainerGone(t *testing.T, cli *client.Client, labels map[string]string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		if findContainerByLabels(ctx, cli, labels) == "" {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// writeTestFile writes a file into dir, failing the test on error.
func writeTestFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// TestIntegrationGracefulShutdownMidHandler is the end-to-end graceful-shutdown
// test: a real worker (full wiring: real Consume loop, real Docker execution,
// real Redis PEL, real PostgreSQL flush) is cancelled mid-handler, and the test
// asserts a clean bounded shutdown: the in-flight container is removed, the
// message is left pending (not acked), the invocation is not marked complete,
// the final PostgreSQL flush runs within its bound, and the message is recoverable
// through the normal reclaim path by a second consumer.
func TestIntegrationGracefulShutdownMidHandler(t *testing.T) {
	testutil.RequireStateDatabase(t)
	testutil.RequireRedis(t)
	dcli := testutil.RequireDocker(t)

	redisURI := testutil.TestRedisURI(t)
	prefix := fmt.Sprintf("shutdown-itest-%d", time.Now().UnixNano())
	streamName := prefix + "-stream"
	groupName := prefix + "-group"
	// The consumer name must be UNIQUE so the orphan sweep and label filters
	// never touch the real relay container (hostname "relay-relay").
	consumerName := prefix + "-consumer"

	// Free metrics port.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	metricsAddr := fmt.Sprintf("127.0.0.1:%d", l.Addr().(*net.TCPAddr).Port)
	_ = l.Close()

	fnRoot := t.TempDir()
	stateDSN := testutil.NewStateDSN(t)

	// Derive a unique, length-capped app name from the test name + a
	// nanosecond stamp so concurrent runs on one daemon cannot collide on the
	// execution container labels or the app directory. testutil.UniqueName
	// guarantees the name stays within app.ValidName's 63-char cap even for
	// a long test name.
	fnName := testutil.UniqueName(t, "shutdown")

	// Write the app. The handler sleeps 30s while the rule timeout is 25s,
	// so TryStart persists a running deadline (now+25s) that comfortably exceeds
	// the shutdown point — the handler is genuinely mid-execution when we cancel.
	fnDir := filepath.Join(fnRoot, fnName)
	if err := os.MkdirAll(fnDir, 0o755); err != nil {
		t.Fatalf("mkdir fn: %v", err)
	}
	writeTestFile(t, fnDir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.slow
    pattern:
      event_name: [INSERT]
    timeout: 25s
`)
	writeTestFile(t, fnDir, "index.js", `
export async function slow(event, context) {
  console.log("slow started " + event.event_id);
  await new Promise(r => setTimeout(r, 30000));
  console.log("slow done");
}
`)

	env := startWorker(t, workerConfig{
		redisURI: redisURI, stream: streamName, group: groupName,
		consumerName: consumerName, fnRoot: fnRoot, stateDSN: stateDSN,
		metricsAddr: metricsAddr, docker: dcli,
	})

	// XADD an event matching the rule.
	msgID := xadd(t, env.client, streamName, `{"event_id":"evt_shutdown","event_name":"INSERT"}`)

	// Synchronize on the handler actually executing: poll for the execution
	// container carrying the identity labels. (relay.handler is EMPTY at
	// creation on the reused execution container — per-invocation attribution
	// lives in the request frame and the output prefix — so the identity label
	// set is the stable wait predicate.)
	containerID := waitForContainer(t, dcli, map[string]string{
		"relay.app":     fnName,
		"relay.node_id": consumerName,
	})
	t.Logf("in-flight container %s observed", containerID)

	// The message is in the PEL (delivered to consumer A) with retry count 1.
	testutil.WaitFor(t, 8*time.Second, "message in PEL", func() bool {
		_, ok := pendingEntry(env.client, streamName, groupName, msgID)
		return ok
	})
	if pe, ok := pendingEntry(env.client, streamName, groupName, msgID); !ok || pe.RetryCount != 1 {
		t.Fatalf("pending entry = %+v, ok=%v; want retry count 1", pe, ok)
	}

	// Cancel the worker ctx — the exact runtime effect of SIGTERM (NotifyContext
	// cancels its ctx when the signal arrives). The in-flight handler's ctx is
	// derived from this one, so the executor kills the container and returns a
	// ctx.Err-wrapped error; processMessage then sees ctx.Err() != nil and leaves
	// the message pending (no ACK, no retry accounting), so the invocation's
	// running marker survives in Redis.
	shutdownStart := time.Now()
	env.cancel()

	// Assert Consume returns within a hard bound. The XREADGROUP Block is short
	// (250ms, set on the consumer above), so it returns promptly on cancel; the
	// remainder is the in-flight container kill.
	var consumeErr error
	select {
	case consumeErr = <-env.consumeDone:
	case <-time.After(15 * time.Second):
		t.Fatal("Consume did not return within 15s of cancel")
	}
	shutdownElapsed := time.Since(shutdownStart)
	if consumeErr != nil {
		t.Fatalf("consume returned error: %v", consumeErr)
	}
	if shutdownElapsed > 15*time.Second {
		t.Fatalf("shutdown took %v, want < 15s", shutdownElapsed)
	}
	t.Logf("Consume returned cleanly after %v", shutdownElapsed)

	// The stats-flush shutdown step runs after Consume returns, exactly like
	// Run(). The shutdown registry owns the step's bound (2s here), so apply it
	// the same way and assert the flush completes within it with a stats row.
	flushStart := time.Now()
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 2*time.Second)
	finalStatsFlush(flushCtx,
		newStatsFlusher(env.st, env.m, env.statsRestore.Generations))
	flushCancel()
	flushElapsed := time.Since(flushStart)
	if flushElapsed > 2*time.Second {
		t.Fatalf("finalStatsFlush took %v, want < 2s", flushElapsed)
	}
	if _, ok := env.st.Stats(); !ok {
		t.Fatal("expected stats row after finalStatsFlush")
	}

	// The metrics server and stats loop must exit promptly on cancel.
	select {
	case err := <-env.metricsDone:
		if err != nil && err != context.Canceled {
			t.Fatalf("Metrics server error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Metrics server did not stop on cancel")
	}
	select {
	case <-env.statsDone:
	case <-time.After(5 * time.Second):
		t.Fatal("statsLoop did not stop on cancel")
	}

	// Docker cleanup completed: the in-flight container is gone (AutoRemove after
	// the kill, plus the deferred best-effort remove).
	if !waitForContainerGone(t, dcli, map[string]string{
		"relay.app":     fnName,
		"relay.node_id": consumerName,
	}) {
		t.Error("in-flight container should have been removed after shutdown")
	}

	// The message is NOT acked: still present in the PEL.
	if _, ok := pendingEntry(env.client, streamName, groupName, msgID); !ok {
		t.Fatal("message should still be pending (not acked) after shutdown")
	}

	// Invocation state is NOT "ok": the invocation did not complete. The runner
	// claimed it via TryStart, so the running marker
	// "running:<deadline_ms>:<attempt>:<token>" (now+25s) survives: the
	// cancellation makes the failure path's RecordFailure write fail on the
	// canceled context ("record failure failed; leaving field as-is"), so no
	// backoff marker replaces it — exactly as a hard crash would leave it. Only
	// the absence of an "ok" write proves the handler did not finish.
	invKey := "relay:invocation:" + streamName + ":" + groupName + ":" + msgID
	if v, err := env.client.HGet(context.Background(), invKey, fnName+"/index.slow").Result(); err == nil && v == "ok" {
		t.Fatal("invocation state should NOT be 'ok' after mid-handler shutdown")
	}

	// The stream layer must log the shutdown-cancel path. The full message is
	// "Message %q: handler canceled during shutdown; leaving pending" — the
	// sentence-case convention capitalizes only the first word (Message), so
	// "handler" mid-sentence stays lowercase; assert the mid-sentence tail.
	if !strings.Contains(env.buf.String(), "handler canceled during shutdown; leaving pending") {
		t.Error("expected 'Message ...: handler canceled during shutdown; leaving pending' log line")
	}

	// Recovery: a SECOND consumer (new name, same stream/group) with fast reclaim
	// settings reclaims the idle pending message and acks it, proving the message
	// is recoverable through the normal reclaim path after a crash-like shutdown.
	//
	// Invocation-state deletion rationale: the cancellation leaves the running
	// marker "running:<deadline_ms>:<attempt>:<token>" (now+25s), identical to a
	// hard crash, and the second consumer's runner would skip the invocation
	// until that deadline expires — the deadline model's crash-recovery latency.
	// The DEL below is test-only: it clears the marker so the invocation is
	// immediately eligible instead of waiting out the remaining ~25s. This keeps
	// the test focused on message recovery; it does not exercise the production
	// path where a marker past its deadline carries its attempt forward.
	_ = env.client.Del(context.Background(), invKey).Err()

	var bCalls atomic.Int64
	bCtx, bCancel := context.WithCancel(context.Background())
	bConsumer := brokerredis.NewConsumer(brokerredis.ConsumerConfig{
		Client:   env.client,
		Stream:   streamName,
		Group:    groupName,
		Consumer: consumerName + "-b",
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		// Match consumer A above: a short XREADGROUP BLOCK keeps the stop well
		// inside its 5s wait. The production default is 5s and
		// go-redis's blocking read is not interrupted by ctx cancellation, so
		// the default block would race the stop deadline under CI load.
		Block:           250 * time.Millisecond,
		MinPendingIdle:  300 * time.Millisecond,
		ReclaimInterval: 100 * time.Millisecond,
	})
	if err := bConsumer.EnsureGroup(bCtx); err != nil {
		t.Fatalf("ensure group B: %v", err)
	}
	bDone := make(chan error, 1)
	go func() {
		bDone <- bConsumer.Consume(bCtx, func(ctx context.Context, mid string, ev map[string]any) error {
			if mid == msgID {
				bCalls.Add(1)
			}
			return nil
		})
	}()

	// Wait for the message to be reclaimed and acked (gone from the PEL).
	testutil.WaitFor(t, 8*time.Second, "message reclaimed and acked by consumer B", func() bool {
		_, ok := pendingEntry(env.client, streamName, groupName, msgID)
		return !ok
	})
	if got := bCalls.Load(); got != 1 {
		t.Fatalf("consumer B handler ran %d times, want exactly 1", got)
	}

	// Stop consumer B and clean up the stream/DLQ/invocation keys.
	bCancel()
	select {
	case <-bDone:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer B did not stop")
	}
	_ = env.client.Del(
		context.Background(),
		streamName,
		"relay:stream-group-generation:"+streamName+":"+groupName,
		invKey,
	).Err()
}
