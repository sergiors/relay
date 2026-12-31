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
	"relay/internal/testutil"
	"relay/internal/worker"
)

const (
	redisReadyTimeout  = 8 * time.Minute
	redisSettleTimeout = 2 * time.Minute
)

func TestWorkerRedisDeliversAndShutsDown(t *testing.T) {
	requireRedisWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	cli := testutil.RequireRedis(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	stream := testutil.UniqueName(t, "relay-e2e-stream")
	group := testutil.UniqueName(t, "relay-e2e-group")
	nodeID := strings.ReplaceAll(testutil.UniqueName(t, "relay-e2e-node"), ".", "_")
	if err := cli.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
		t.Fatalf("create Redis consumer group: %v", err)
	}
	t.Cleanup(func() {
		_ = cli.Del(context.Background(), stream, brokerredis.GroupGenerationKey(stream, group)).Err()
	})

	calls := make(chan string, 1)
	callbackURL := startRedisCallback(t, calls)
	appName := writeRedisNodeApp(t, callbackURL)
	dsn := testutil.NewStateDSN(t)
	st := testutil.OpenState(t, dsn)
	proc := startRedisWorker(t, map[string]string{
		"BROKER": "redis", "REDIS_URI": testutil.RequireEnv(t, "TEST_REDIS_URI"),
		"REDIS_STREAM": stream, "REDIS_GROUP": group,
		"DATABASE_URI": dsn, "NODE_ID": nodeID,
		"METRICS_ADDR": "", "GIT_WEBHOOK_ADDR": "", "DISCOVERY_ADDR": "",
		"NETWORKS": "", "HOT_RELOAD": "false", "SECRETS_PROVIDER": "local",
	})
	waitRedisWorkerReady(t, proc)

	// worker.Run routes this event through the shared scheduler and
	// manager-backed runtime reservations; sibling focused tests cover
	// concurrency-specific behavior.
	email := fmt.Sprintf("redis-e2e-%d@example.com", time.Now().UnixNano())
	payload := fmt.Sprintf(`{"recordType":"INSERT","tableName":"users","newImage":{"email":%q}}`, email)
	result, err := cli.XAdd(t.Context(), &redis.XAddArgs{
		Stream: stream, Values: map[string]any{"value": payload},
	}).Result()
	if err != nil {
		t.Fatalf("publish Redis event: %v", err)
	}
	select {
	case got := <-calls:
		if got != email {
			t.Fatalf("handler callback email = %q, want %q", got, email)
		}
	case <-time.After(redisSettleTimeout):
		t.Fatalf("Node handler did not call back\n%s", proc.logs.String())
	}

	key := brokerredis.InvocationStateKey(stream, group, result)
	testutil.WaitFor(t, redisSettleTimeout, "terminal Redis invocation state and source settlement", func() bool {
		values, err := cli.HGetAll(t.Context(), key).Result()
		if err != nil || len(values) == 0 {
			return false
		}
		if values[appName+"/handler.handler"] != "ok" {
			return false
		}
		if values["__terminal"] != "1" {
			return false
		}
		disposition, err := brokerredis.NewDeliveryInspector(cli).Inspect(
			t.Context(), stream, group, result)
		return err == nil && disposition == brokerredis.DeliverySettled
	})
	pending, err := cli.XPendingExt(t.Context(), &redis.XPendingExtArgs{
		Stream: stream, Group: group, Start: "-", End: "+", Count: 10,
	}).Result()
	if err != nil || len(pending) != 0 {
		t.Fatalf("source PEL = %v (err %v), want empty", pending, err)
	}
	entries, err := st.ListDLQEntries(t.Context())
	if err != nil {
		t.Fatalf("list DLQ entries: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("successful invocation unexpectedly created DLQ entries: %+v", entries)
	}
	if err := proc.stop(t); err != nil {
		t.Fatalf("worker.Run returned %v after cancellation\n%s", err, proc.logs.String())
	}
	if !strings.Contains(proc.logs.String(), "Shutdown complete") {
		t.Fatalf("worker did not complete graceful shutdown\n%s", proc.logs.String())
	}
}

func startRedisCallback(t *testing.T, calls chan<- string) string {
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
		select {
		case calls <- body.Email:
		default:
		}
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
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatalf("list interface addresses: %v", err)
	}
	host := ""
	for _, addr := range addrs {
		ipnet, ok := addr.(*net.IPNet)
		if ok && !ipnet.IP.IsLoopback() && ipnet.IP.To4() != nil {
			host = ipnet.IP.To4().String()
			break
		}
	}
	if host == "" {
		t.Fatal("no non-loopback IPv4 address is available to the handler container")
	}
	return "http://" + net.JoinHostPort(host, strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
}

func writeRedisNodeApp(t *testing.T, callbackURL string) string {
	t.Helper()
	name := testutil.UniqueName(t, "e2e-redis")
	dir := filepath.Join(app.Dir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create app directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	template := fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_URL: %q
events:
  - handler: handler.handler
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, callbackURL)
	handler := `export async function handler(event) {
  const response = await fetch(process.env.CALLBACK_URL, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
}
`
	for file, content := range map[string]string{"template.yaml": template, "handler.js": handler} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", file, err)
		}
	}
	return name
}

type redisWorkerProcess struct {
	cancel context.CancelFunc
	done   chan struct{}
	logs   *testutil.SyncBuffer
	mu     sync.Mutex
	err    error
}

func startRedisWorker(t *testing.T, env map[string]string) *redisWorkerProcess {
	t.Helper()
	for key, value := range env {
		t.Setenv(key, value)
	}
	logs := &testutil.SyncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	proc := &redisWorkerProcess{cancel: cancel, done: make(chan struct{}), logs: logs}
	go func() {
		defer close(proc.done)
		err := worker.Run(ctx, slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		proc.mu.Lock()
		proc.err = err
		proc.mu.Unlock()
	}()
	t.Cleanup(func() {
		select {
		case <-proc.done:
		default:
			if err := proc.stop(t); err != nil {
				t.Errorf("worker.Run cleanup: %v\n%s", err, logs.String())
			}
		}
		cli, err := client.New(client.FromEnv)
		if err == nil {
			defer cli.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if _, err := cli.NetworkRemove(ctx, "relay-control-"+env["NODE_ID"], client.NetworkRemoveOptions{}); err != nil && !cerrdefs.IsNotFound(err) {
				t.Logf("remove worker control network: %v", err)
			}
		}
	})
	return proc
}

func (p *redisWorkerProcess) stop(t *testing.T) error {
	t.Helper()
	p.cancel()
	select {
	case <-p.done:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.err
	case <-time.After(2 * time.Minute):
		t.Fatalf("worker.Run did not stop gracefully\n%s", p.logs.String())
		return nil
	}
}

func waitRedisWorkerReady(t *testing.T, p *redisWorkerProcess) {
	t.Helper()
	deadline := time.Now().Add(redisReadyTimeout)
	for {
		select {
		case <-p.done:
			t.Fatalf("worker.Run returned before readiness\n%s", p.logs.String())
		default:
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
			t.Fatalf("worker did not become ready\n%s", p.logs.String())
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func requireRedisWorkerPaths(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Fatalf("Redis worker E2E must run as root to use %s and %s", app.Dir, filepath.Dir(worker.SocketPath))
	}
	for _, dir := range []string{app.Dir, filepath.Dir(worker.SocketPath)} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("prepare %s: %v", dir, err)
		}
	}
}
