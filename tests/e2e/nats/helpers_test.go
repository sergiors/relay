//go:build e2e && nats

package nats_test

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
	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/app"
	brokernats "relay/internal/broker/nats"
	"relay/internal/testutil"
	"relay/internal/worker"
)

const (
	operationTimeout = 15 * time.Second
	// readyTimeout covers pulling base and application images and building the
	// app on a cold CI daemon.
	readyTimeout  = 8 * time.Minute
	settleTimeout = 2 * time.Minute
	stopTimeout   = 2 * time.Minute
)

// admin is the test-owned NATS connection. Fixtures use it to provision
// pre-existing resources where a scenario needs them, to forge incompatible
// ones, and to remove every resource a test created or let the worker create.
type admin struct {
	js jetstream.JetStream
}

func requireAdmin(t *testing.T) *admin {
	t.Helper()
	uri := testutil.RequireEnv(t, "TEST_NATS_URI")
	conn, err := natsio.Connect(uri,
		natsio.Name("relay-nats-e2e"),
		natsio.Timeout(5*time.Second),
		natsio.NoReconnect(),
	)
	if err != nil {
		t.Fatalf("connect to TEST_NATS_URI: %v", err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := js.AccountInfo(ctx); err != nil {
		t.Fatalf("TEST_NATS_URI does not expose JetStream: %v", err)
	}
	return &admin{js: js}
}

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

// uniqueName returns a per-test NATS-safe identifier: stream, consumer, and
// bucket names must not contain dots.
func uniqueName(t *testing.T, prefix string) string {
	t.Helper()
	return strings.ReplaceAll(testutil.UniqueName(t, prefix), ".", "_")
}

// resources is one isolated stream/subject/consumer/bucket scope.
type resources struct {
	stream  string
	subject string
	group   string
	bucket  string
	kv      jetstream.KeyValue
}

// provision creates the exact stream, durable consumer, and invocation-state
// bucket Relay's startup binding requires.
func provision(t *testing.T, adm *admin) *resources {
	t.Helper()
	r := &resources{
		stream:  uniqueName(t, "relay_e2e_events"),
		subject: uniqueName(t, "relay_e2e"),
		group:   uniqueName(t, "relay_e2e_workers"),
		bucket:  uniqueName(t, "relay_e2e_state"),
	}
	provisionStream(t, adm, r)
	provisionBucket(t, adm, r)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		if err := adm.js.DeleteKeyValue(ctx, r.bucket); err != nil {
			t.Logf("delete key-value bucket %s: %v", r.bucket, err)
		}
		if err := adm.js.DeleteStream(ctx, r.stream); err != nil {
			t.Logf("delete stream %s: %v", r.stream, err)
		}
	})
	return r
}

func provisionStream(t *testing.T, adm *admin, r *resources) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	var stream jetstream.Stream
	var err error
	for attempt := 0; ; attempt++ {
		stream, err = adm.js.CreateStream(ctx, jetstream.StreamConfig{
			Name: r.stream, Subjects: []string{r.subject},
			Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
			MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
			Duplicates: brokernats.DefaultDuplicateWindow,
		})
		// JetStream removes an empty stream's storage directory asynchronously
		// after deletion, so a create immediately following a cleanup can race a
		// missing parent directory (10049/10077). Retry briefly; every other
		// failure is reported immediately.
		if err == nil || !transientStreamStoreError(err) || attempt >= 5 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("provision stream %s: %v", r.stream, err)
	}
	if _, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: r.group, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: brokernats.DefaultAckWait, MaxDeliver: -1,
		MaxAckPending: brokernats.DefaultMaxAckPending,
		FilterSubject: r.subject, ReplayPolicy: jetstream.ReplayInstantPolicy,
	}); err != nil {
		t.Fatalf("provision consumer %s: %v", r.group, err)
	}
}

func transientStreamStoreError(err error) bool {
	text := err.Error()
	return strings.Contains(text, "error creating store for stream") ||
		strings.Contains(text, "10049") ||
		strings.Contains(text, "10077")
}

func provisionBucket(t *testing.T, adm *admin, r *resources) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	kv, err := adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: r.bucket, Storage: jetstream.FileStorage, History: 1,
	})
	if err != nil {
		t.Fatalf("provision key-value bucket %s: %v", r.bucket, err)
	}
	r.kv = kv
}

// workerEnv builds the production environment for a NATS worker. Redis
// settings are deliberately absent: the operational NATS selection must not
// require them.
func workerEnv(t *testing.T, r *resources, dsn, nodeID string) map[string]string {
	t.Helper()
	env := map[string]string{
		"BROKER":           "nats",
		"NATS_URI":         testutil.RequireEnv(t, "TEST_NATS_URI"),
		"NATS_STREAM":      r.stream,
		"NATS_SUBJECT":     r.subject,
		"NATS_CONSUMER":    r.group,
		"NATS_KV_BUCKET":   r.bucket,
		"DATABASE_URI":     dsn,
		"NODE_ID":          nodeID,
		"METRICS_ADDR":     "",
		"GIT_WEBHOOK_ADDR": "",
		"DISCOVERY_ADDR":   "",
		"NETWORKS":         "",
		"HOT_RELOAD":       "false",
		"SECRETS_PROVIDER": "local",
		"REDIS_URI":        "",
		"REDIS_STREAM":     "",
		"REDIS_GROUP":      "",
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

// writeTemplateApp writes one real runtime app under Relay's fixed /apps root
// and returns its name. Handlers POST to a callback URL, so a completed
// delivery proves the container really executed the app rather than merely
// matching it. The suite runs as root inside the scoped CI container for
// exactly this reason.
func writeTemplateApp(t *testing.T, template string, files map[string]string) string {
	t.Helper()
	name := uniqueName(t, "e2e-nats")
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

// writeApp writes one real Node runtime app matching INSERT events on the
// users table, whose single handler POSTs the event's email to callbackURL.
func writeApp(t *testing.T, callbackURL string) string {
	t.Helper()
	return writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_URL: %q
events:
  - handler: handler.handler
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, callbackURL), map[string]string{"handler.js": `export async function handler(event) {
  const response = await fetch(process.env.CALLBACK_URL, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!response.ok) {
    throw new Error("callback failed: " + response.status);
  }
}
`})
}

func writePythonApp(t *testing.T, callbackURL string) string {
	t.Helper()
	name := uniqueName(t, "e2e-nats-python")
	dir := filepath.Join(app.Dir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create app dir %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	writeFile(t, filepath.Join(dir, "template.yaml"), fmt.Sprintf(`runtime: python3.14
env:
  CALLBACK_URL: %q
events:
  - handler: handler.completed
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, callbackURL))
	writeFile(t, filepath.Join(dir, "handler.py"), `import json
import os
import urllib.request

def completed(event, context):
    request = urllib.request.Request(
        os.environ["CALLBACK_URL"],
        data=json.dumps({"email": event["newImage"]["email"]}).encode(),
        headers={"content-type": "application/json"},
        method="POST",
    )
    urllib.request.urlopen(request, timeout=10).read()
`)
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
		t.Fatalf("the NATS worker E2E must run as root so it can use %s and %s; "+
			"run it through make ci-local-nats-e2e", app.Dir, filepath.Dir(worker.SocketPath))
	}
	if err := os.MkdirAll(app.Dir, 0o755); err != nil {
		t.Fatalf("prepare %s: %v", app.Dir, err)
	}
	if err := os.MkdirAll(filepath.Dir(worker.SocketPath), 0o755); err != nil {
		t.Fatalf("prepare %s: %v", filepath.Dir(worker.SocketPath), err)
	}
}

// stateDoc is the subset of the durable invocation-state document this suite
// inspects. It is intentionally local: the record schema is private to the NATS
// backend.
type stateDoc struct {
	Invocations          map[string]struct{ Phase string } `json:"invocations"`
	Classified           bool                              `json:"classified"`
	SettlementAuthorized bool                              `json:"settlement_authorized"`
	AckEvidence          json.RawMessage                   `json:"ack_evidence"`
}

// waitForSettlementDoc waits until some delivery's state record carries
// durable acknowledgment evidence and satisfies match. Each test provisions
// isolated stream, consumer, and bucket resources, so every record it scans
// describes this test's own deliveries.
func waitForSettlementDoc(
	t *testing.T, kv jetstream.KeyValue, what string, match func(stateDoc) bool,
) stateDoc {
	t.Helper()
	var found stateDoc
	testutil.WaitFor(t, settleTimeout, what, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		keys, err := kv.Keys(ctx)
		if err != nil {
			return false
		}
		for _, key := range keys {
			entry, err := kv.Get(ctx, key)
			if err != nil {
				continue
			}
			var doc stateDoc
			if err := json.Unmarshal(entry.Value(), &doc); err != nil {
				continue
			}
			if len(doc.AckEvidence) == 0 {
				continue
			}
			if match(doc) {
				found = doc
				return true
			}
		}
		return false
	})
	return found
}

// waitForHandlerSettlement waits until one invocation of the published delivery
// completed and the delivery carries durable settlement authorization and
// acknowledgment evidence. A complete invocation proves the handler actually
// ran and returned successfully in its built runtime container.
func waitForHandlerSettlement(t *testing.T, kv jetstream.KeyValue) stateDoc {
	t.Helper()
	return waitForSettlementDoc(t, kv,
		"the NATS delivery to settle through a real handler",
		func(doc stateDoc) bool {
			if !doc.SettlementAuthorized {
				return false
			}
			for _, invocation := range doc.Invocations {
				if invocation.Phase == "complete" {
					return true
				}
			}
			return false
		})
}

// waitForFilteredSettlement waits until a delivery settles with durable
// acknowledgment evidence while carrying no handler invocations: the
// unmatched-event path, examined exactly once and never dispatched.
func waitForFilteredSettlement(t *testing.T, kv jetstream.KeyValue) stateDoc {
	t.Helper()
	return waitForSettlementDoc(t, kv,
		"the nonmatching event to settle without invocations",
		func(doc stateDoc) bool { return len(doc.Invocations) == 0 })
}

func publish(t *testing.T, adm *admin, subject string) string {
	t.Helper()
	email := fmt.Sprintf("e2e-%d@example.com", time.Now().UnixNano())
	payload := fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"users","newImage":{"email":%q}}`,
		email,
	)
	publishPayload(t, adm, subject, payload)
	return email
}

func publishPayload(t *testing.T, adm *admin, subject, payload string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := adm.js.Publish(ctx, subject, []byte(payload)); err != nil {
		t.Fatalf("publish event: %v", err)
	}
}

// ackPending reports the configured durable consumer's pending acknowledgment
// count. Relay only ACKs after durable settlement authorization, so a zero count
// after durable evidence proves the source delivery left the pending set.
func ackPending(t *testing.T, adm *admin, r *resources) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	stream, err := adm.js.Stream(ctx, r.stream)
	if err != nil {
		t.Fatalf("stream %s: %v", r.stream, err)
	}
	consumer, err := stream.Consumer(ctx, r.group)
	if err != nil {
		t.Fatalf("consumer %s: %v", r.group, err)
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatalf("consumer %s info: %v", r.group, err)
	}
	return info.NumAckPending
}
