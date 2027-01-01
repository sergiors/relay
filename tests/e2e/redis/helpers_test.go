//go:build e2e && redis

package redis_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"
	"github.com/redis/go-redis/v9"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/state"
	"relay/internal/testutil"
	"relay/internal/worker"
)

const (
	operationTimeout = 15 * time.Second
	// readyTimeout covers pulling base and application images and building the
	// app on a cold CI daemon.
	readyTimeout = 8 * time.Minute
	// settleTimeout spans event-only image recovery: the delivery stays pending
	// while the image is absent, and the Redis consumer redelivers it only
	// through the reclaim loop (a one-minute interval over a one-minute
	// minimum idle), so the handler runs up to a few minutes after
	// publication.
	settleTimeout = 4 * time.Minute
	stopTimeout   = 2 * time.Minute
)

// Fixed production log lines used as deterministic synchronization barriers
// for event-only image recovery: the event path leaving the delivery pending
// without claiming an attempt, and the reconciler's own image-hint recovery
// rebuilding the image with no test intervention.
const (
	pendingWithoutAttemptLog = "App handler: app image missing before claim; leaving pending without claiming an attempt"
	recoverySucceededLog     = "App: image-missing recovery succeeded"
)

// startCallbackServer serves handler POSTs on any /{tag} route and reports
// each decoded callback to record. Its address is reachable from the execution
// container (the CI container's non-loopback interface).
func startCallbackServer(t *testing.T, record func(tag, email string)) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Email string `json:"email"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&body); err != nil {
			http.Error(w, "decode", http.StatusBadRequest)
			return
		}
		record(strings.TrimPrefix(r.URL.Path, "/"), body.Email)
		w.WriteHeader(http.StatusNoContent)
	})
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen for handler callback: %v", err)
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})
	port := listener.Addr().(*net.TCPAddr).Port
	return "http://" + net.JoinHostPort(containerReachableHost(t), strconv.Itoa(port))
}

// callback is one handler callback: tag identifies the /{tag} route the
// handler POSTed to, and email is the decoded body payload.
type callback struct {
	tag   string
	email string
}

// callbackSink receives the handler's side effect. Its address is reachable
// from the execution container (the CI container's non-loopback interface).
type callbackSink struct {
	calls chan callback
}

// newCallbackServer starts a callback server and returns its sink with the
// untagged base URL. Callers append a distinct /{tag} path per handler so
// each recorded callback identifies the handler that produced it.
func newCallbackServer(t *testing.T) (*callbackSink, string) {
	t.Helper()
	sink := &callbackSink{calls: make(chan callback, 8)}
	base := startCallbackServer(t, func(tag, email string) {
		select {
		case sink.calls <- callback{tag: tag, email: email}:
		default:
		}
	})
	return sink, base
}

// containerReachableHost returns a non-loopback interface address the Docker
// runtime can reach. In the CI container this is either the Compose-network
// address or the private Docker-in-Docker bridge gateway.
func containerReachableHost(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatalf("list interface addresses: %v", err)
	}
	for _, addr := range addrs {
		ipnet, ok := addr.(*net.IPNet)
		if !ok || ipnet.IP.IsLoopback() {
			continue
		}
		if ip4 := ipnet.IP.To4(); ip4 != nil {
			return ip4.String()
		}
	}
	t.Fatal("no non-loopback IPv4 interface is available for the handler callback")
	return ""
}

// resources is one isolated Redis stream/group scope. The worker's startup
// bootstrap creates the missing stream and group (EnsureGroup with MKSTREAM),
// and the test removes them plus every invocation-state hash it observed.
type resources struct {
	stream string
	group  string
	msgIDs []string
}

// provision reserves unique Redis resource names and registers their removal.
// Nothing is created up front: production Relay creates missing streams and
// groups with safe defaults during startup, which this suite exercises. The
// caller must obtain rdb through testutil.RequireRedis BEFORE calling
// provision, so this cleanup runs while the client is still open (cleanups
// run last-in-first-out).
func provision(t *testing.T, rdb *redis.Client) *resources {
	t.Helper()
	r := &resources{
		stream: testutil.UniqueName(t, "relay_e2e_events"),
		group:  testutil.UniqueName(t, "relay_e2e_workers"),
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		keys := []string{
			r.stream,
			brokerredis.GroupGenerationKey(r.stream, r.group),
		}
		for _, msgID := range r.msgIDs {
			keys = append(keys, brokerredis.InvocationStateKey(r.stream, r.group, msgID))
		}
		if err := rdb.Del(ctx, keys...).Err(); err != nil {
			t.Logf("remove test Redis resources: %v", err)
		}
	})
	return r
}

// workerEnv builds the production environment for a Redis worker. The NATS
// settings are deliberately absent: the operational Redis selection must not
// require them.
func workerEnv(t *testing.T, r *resources, dsn, nodeID string) map[string]string {
	t.Helper()
	env := map[string]string{
		"BROKER":           "redis",
		"REDIS_URI":        testutil.RequireEnv(t, "TEST_REDIS_URI"),
		"REDIS_STREAM":     r.stream,
		"REDIS_GROUP":      r.group,
		"DATABASE_URI":     dsn,
		"NODE_ID":          nodeID,
		"METRICS_ADDR":     "",
		"GIT_WEBHOOK_ADDR": "",
		"DISCOVERY_ADDR":   "",
		"NETWORKS":         "",
		"HOT_RELOAD":       "false",
		"SECRETS_PROVIDER": "local",
		"NATS_URI":         "",
		"NATS_STREAM":      "",
		"NATS_SUBJECT":     "",
		"NATS_CONSUMER":    "",
		"NATS_KV_BUCKET":   "",
	}
	return env
}

// workerProcess owns one real worker.Run invocation.
type workerProcess struct {
	cancel func()
	done   chan struct{}
	logs   *testutil.SyncBuffer

	mu  sync.Mutex
	err error
}

// startWorker runs the production worker entry point with env. The caller must
// stop it (or let cleanup do so) before the test ends.
func startWorker(t *testing.T, env map[string]string) *workerProcess {
	t.Helper()
	for key, value := range env {
		t.Setenv(key, value)
	}
	logs := &testutil.SyncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx, cancel := context.WithCancel(context.Background())
	p := &workerProcess{cancel: cancel, done: make(chan struct{}), logs: logs}
	go func() {
		defer close(p.done)
		err := worker.Run(ctx, logger)
		p.mu.Lock()
		p.err = err
		p.mu.Unlock()
	}()
	t.Cleanup(func() {
		if _, finished := p.result(); !finished {
			if err := p.stop(t); err != nil {
				t.Errorf("worker.Run after cleanup cancellation: %v\n%s", err, logs.String())
			}
		}
		// Relay creates one persistent per-node control network. Each test uses a
		// unique NODE_ID, so leaving it behind exhausts the Docker daemon's
		// limited address pool across runs. Remove only this test's network after
		// the worker has stopped using it.
		removeControlNetwork(t, env["NODE_ID"])
	})
	return p
}

func (p *workerProcess) result() (error, bool) {
	select {
	case <-p.done:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.err, true
	default:
		return nil, false
	}
}

// removeControlNetwork removes only the per-node control network this test's
// worker created. Relay names it "relay-control-" + NODE_ID.
func removeControlNetwork(t *testing.T, nodeID string) {
	t.Helper()
	if nodeID == "" {
		return
	}
	cli, err := client.New(client.FromEnv)
	if err != nil {
		t.Logf("control network cleanup: docker client: %v", err)
		return
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if _, err := cli.NetworkRemove(ctx, "relay-control-"+nodeID, client.NetworkRemoveOptions{}); err != nil &&
		!cerrdefs.IsNotFound(err) {
		t.Logf("control network cleanup for node %s: %v", nodeID, err)
	}
}

func (p *workerProcess) stop(t *testing.T) error {
	t.Helper()
	p.cancel()
	select {
	case <-p.done:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.err
	case <-time.After(stopTimeout):
		t.Fatalf("worker.Run did not return after cancellation\n%s", p.logs.String())
		return nil
	}
}

// waitReady polls the live control socket until the worker reports ready.
func waitReady(t *testing.T, p *workerProcess) {
	t.Helper()
	deadline := time.Now().Add(readyTimeout)
	for {
		if err, finished := p.result(); finished {
			t.Fatalf("worker.Run returned before readiness: %v\n%s", err, p.logs.String())
		}
		ready, _, err := worker.CheckReady(t.Context(), worker.SocketPath)
		if ready {
			return
		}
		if err != nil && !errors.Is(err, worker.ErrNotReady) &&
			!errors.Is(err, worker.ErrReadyUnavailable) {
			t.Logf("readiness probe: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker did not become ready within %s\n%s", readyTimeout, p.logs.String())
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// waitForWorkerLog waits for a fixed production log line in the live worker's
// output. It is the suite's deterministic synchronization barrier: each phase
// of event-only image recovery announces itself in the log before the test
// asserts on broker state.
func waitForWorkerLog(t *testing.T, p *workerProcess, fragment string) {
	t.Helper()
	testutil.WaitFor(t, settleTimeout, fmt.Sprintf("worker log line %q", fragment), func() bool {
		return strings.Contains(p.logs.String(), fragment)
	})
}

// writeTemplateApp writes one real runtime app under Relay's fixed /apps root
// and returns its name. Handlers POST to a callback URL, so a completed
// delivery proves the container really executed the app rather than merely
// matching it. The suite runs as root inside the scoped CI container for
// exactly this reason.
func writeTemplateApp(t *testing.T, template string, files map[string]string) string {
	t.Helper()
	name := testutil.UniqueName(t, "e2e-redis")
	dir := filepath.Join(app.Dir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create app dir %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	writeFile(t, filepath.Join(dir, "template.yaml"), template)
	for file, content := range files {
		writeFile(t, filepath.Join(dir, file), content)
	}
	return name
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// requireWorkerPaths proves the suite can use Relay's fixed runtime paths. The
// opt-in target runs this inside the CI container as root.
func requireWorkerPaths(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Fatalf("the Redis worker E2E must run as root so it can use %s and %s; "+
			"run it through make ci-local-e2e-redis", app.Dir, filepath.Dir(worker.SocketPath))
	}
	if err := os.MkdirAll(app.Dir, 0o755); err != nil {
		t.Fatalf("prepare %s: %v", app.Dir, err)
	}
	if err := os.MkdirAll(filepath.Dir(worker.SocketPath), 0o755); err != nil {
		t.Fatalf("prepare %s: %v", filepath.Dir(worker.SocketPath), err)
	}
}

// publish appends one matching INSERT event to the test's stream and returns
// its email payload plus the real Redis stream message ID. The message ID pins
// the delivery's invocation-state hash for later inspection.
func publish(t *testing.T, rdb *redis.Client, r *resources) (email, msgID string) {
	t.Helper()
	email = fmt.Sprintf("e2e-%d@example.com", time.Now().UnixNano())
	payload := fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"users","newImage":{"email":%q}}`,
		email,
	)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	msgID, err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: r.stream,
		Values: map[string]any{"value": payload},
	}).Result()
	if err != nil {
		t.Fatalf("publish event to stream %s: %v", r.stream, err)
	}
	r.msgIDs = append(r.msgIDs, msgID)
	return email, msgID
}

// pendingCount reports the group's pending-entry count. Relay only XACKs after
// durable settlement, so a positive count proves the delivery is still pending
// and a zero count after settlement proves it left the PEL.
func pendingCount(t *testing.T, rdb *redis.Client, r *resources) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	summary, err := rdb.XPending(ctx, r.stream, r.group).Result()
	if err != nil {
		t.Fatalf("pending entries for group %s: %v", r.group, err)
	}
	return int(summary.Count)
}

// invocationStateFields reads the delivery's durable invocation-state hash.
// Reserved fields carry a "__" prefix; any other field is a real invocation
// marker in the store's documented value grammar ("ok",
// "running:<deadline>:<attempt>:<token>", and terminal variants).
func invocationStateFields(
	t *testing.T, rdb *redis.Client, r *resources, msgID string,
) map[string]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	fields, err := rdb.HGetAll(ctx, brokerredis.InvocationStateKey(r.stream, r.group, msgID)).Result()
	if err != nil {
		t.Fatalf("read invocation state for message %s: %v", msgID, err)
	}
	return fields
}

// assertNoAttemptSpent proves the pending delivery never claimed an attempt:
// no invocation marker exists yet (attempt 0 preserved), and neither the
// terminal disposition nor an ACK receipt has been staged.
func assertNoAttemptSpent(
	t *testing.T, rdb *redis.Client, r *resources, msgID string,
) {
	t.Helper()
	for field, value := range invocationStateFields(t, rdb, r, msgID) {
		switch {
		case !strings.HasPrefix(field, "__"):
			t.Fatalf("invocation %s advanced to %q while the app image was absent; "+
				"a missing image must spend no attempt", field, value)
		case field == "__terminal" || field == brokerredis.AckReceiptField:
			t.Fatalf("delivery settled (%s=%q) while the app image was absent", field, value)
		}
	}
}

// waitForInvocationCompletion waits for the invocation's durable terminal
// completion marker. A terminal exhausted marker fails immediately instead of
// waiting out the deadline, and any running marker observed along the way must
// carry attempt 1 (retries: 0 can never legitimately claim attempt 2). Redis's
// terminal "ok" marker drops the attempt counter, so the caller combines this
// with the pre-recovery attempt-0 observation and the exactly-once callback to
// establish completion at attempt 1.
func waitForInvocationCompletion(
	t *testing.T, rdb *redis.Client, r *resources, msgID, invocation string,
) {
	t.Helper()
	testutil.WaitFor(t, settleTimeout, "the recovered invocation to complete durably", func() bool {
		value := invocationStateFields(t, rdb, r, msgID)[invocation]
		switch {
		case value == "ok":
			return true
		case strings.HasPrefix(value, "exhausted:"):
			t.Fatalf("invocation %s exhausted at %q instead of recovering", invocation, value)
		case strings.HasPrefix(value, "running:"):
			if attempt := runningAttempt(value); attempt != "" && attempt != "1" {
				t.Fatalf("invocation %s claimed attempt %s; retries: 0 allows only attempt 1",
					invocation, attempt)
			}
		}
		return false
	})
}

// runningAttempt extracts the 1-based attempt from a
// "running:<deadline_ms>:<attempt>:<token>" marker, or "" when malformed.
func runningAttempt(value string) string {
	parts := strings.Split(value, ":")
	if len(parts) != 4 {
		return ""
	}
	return parts[2]
}

// assertNoDLQ proves no dead-letter row exists in this test's isolated
// PostgreSQL schema.
func assertNoDLQ(t *testing.T, st *state.State) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	entries, err := st.ListDLQEntries(ctx)
	if err != nil {
		t.Fatalf("list DLQ entries: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("unexpected DLQ entries: %+v", entries)
	}
}
