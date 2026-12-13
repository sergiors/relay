//go:build integration

// Test fixtures for the black-box stream integration suite: the consumer
// harness (a real brokerredis.Consumer on a unique stream/group with the production
// PostgreSQL DLQ store on a fresh per-test schema), the Debezium/trace/polling
// helpers, and the bounded key cleanup. Everything here drives exported
// production API only; the private Lua scripts and store internals stay with
// the package-local tests in internal/brokerredis.
package stream_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/config"
	"relay/internal/dlq"
	"relay/internal/observability/tracing"
	"relay/internal/schedule"
	"relay/internal/testutil"
)

// failSaveDLQStore decorates a dlq.Store and fails SaveDLQEntry while it is
// failing (a deterministic PostgreSQL transport failure at the exact persist
// step of the persist-before-ACK ordering), delegating every other operation
// to the inner store so read assertions stay genuine. allow() models the
// server returning. The flip is an atomic bool: Save runs on the consumer's
// goroutine while the test flips it. It is the exported-DLQStore seam
// equivalent of the package-local suite's private consumer-store swap.
type failSaveDLQStore struct {
	dlq.Store
	ok atomic.Bool
}

func (s *failSaveDLQStore) SaveDLQEntry(ctx context.Context, entry dlq.Entry) (bool, error) {
	if !s.ok.Load() {
		return false, context.DeadlineExceeded
	}
	return s.Store.SaveDLQEntry(ctx, entry)
}

func (s *failSaveDLQStore) allow() { s.ok.Store(true) }

// testEnv is a self-contained event-path integration harness: a real consumer
// on a unixnano-unique stream/group, with the production PostgreSQL DLQ store
// wired on a fresh per-test schema.
type testEnv struct {
	t        *testing.T
	client   *redis.Client
	consumer *brokerredis.Consumer
	stream   string
	group    string
	// dlqStore carries the consumer's DLQ store (the real PostgreSQL state
	// handle or a test decorator), so every DLQ assertion reads the durable
	// rows through the broker-neutral store seam.
	dlqStore dlq.Store
	ctx      context.Context
	cancel   func()
	done     chan struct{} // closed when Consume returns
	errCh    chan error
}

// newEnv builds the harness but does not start consuming; the caller wires the
// handler via start. The Redis client is created here (not taken from
// testutil.RequireRedis) because the harness owns a multi-phase cleanup that
// may need an independent connection to interrupt a blocked consumer call.
func newEnv(t *testing.T, cfg brokerredis.ConsumerConfig) *testEnv {
	t.Helper()

	addr := testutil.EnvOr("REDIS_TEST_ADDR", "localhost:6379")
	redisOpts, _ := config.RedisOptions(addr)
	cli := redis.NewClient(redisOpts)
	ctx, cancel := context.WithCancel(context.Background())
	prefix := fmt.Sprintf("itest-%d", time.Now().UnixNano())
	var env *testEnv
	needsFinalJoin := false
	// Register before NewState registers its own cleanups. If the consumer stays
	// alive after its client is closed, make one final bounded join only after
	// the test's state handle and schema have been cleaned up.
	t.Cleanup(func() {
		if !needsFinalJoin {
			return
		}
		if !env.waitDone() {
			t.Errorf("consumer did not stop after final cleanup join")
			return
		}
		cleanupClient := redis.NewClient(redisOpts)
		cleanupEnvRedisKeys(context.Background(), cleanupClient, env.stream, env.group)
		_ = cleanupClient.Close()
	})
	if cfg.Stream == "" {
		cfg.Stream = prefix + "-stream"
	}
	if cfg.Group == "" {
		cfg.Group = prefix + "-group"
	}
	if cfg.Consumer == "" {
		cfg.Consumer = prefix + "-consumer"
	}
	cfg.Client = cli
	if cfg.DLQStore == nil {
		// The production worker wires the PostgreSQL state handle as the DLQ
		// store; a fresh per-test schema keeps DLQ assertions isolated (the
		// schema is dropped by testutil's own cleanup).
		cfg.DLQStore = testutil.NewState(t)
	}
	// Respect a caller-provided logger (e.g. a testutil.SyncBuffer-backed one) so a test
	// can assert on consumer logs; otherwise discard them.
	if cfg.Log == nil {
		cfg.Log = testutil.DiscardLogger()
	}
	// Fast recovery defaults for deterministic tests. A small Block keeps shutdown
	// prompt: go-redis XReadGroup BLOCK is not interrupted by ctx cancellation and
	// waits out the block duration before returning.
	if cfg.Block == 0 {
		cfg.Block = 300 * time.Millisecond
	}
	if cfg.MinPendingIdle == 0 {
		cfg.MinPendingIdle = 300 * time.Millisecond
	}
	if cfg.ReclaimInterval == 0 {
		cfg.ReclaimInterval = 200 * time.Millisecond
	}
	c := brokerredis.NewConsumer(cfg)
	if err := c.EnsureGroup(ctx); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	env = &testEnv{
		client:   cli,
		consumer: c,
		stream:   cfg.Stream,
		group:    cfg.Group,
		dlqStore: cfg.DLQStore,
		ctx:      ctx,
		cancel:   cancel,
	}
	t.Cleanup(func() {
		cancel()
		cleanupClient := cli
		if !env.waitDone() {
			// Close the Redis connection to interrupt a blocked client call,
			// then join once more before touching the consumer's resources.
			_ = cli.Close()
			if !env.waitDone() {
				// The final join runs after testutil's State cleanup. Do not race
				// deletion or client teardown against a still-active consumer.
				needsFinalJoin = true
				return
			}
			cleanupClient = redis.NewClient(redisOpts)
		}
		// Use a fresh context: cancel() above invalidates ctx, but Redis calls
		// still need a live context to run the cleanup DELs and scans. The DLQ
		// rows live in the per-test PostgreSQL schema, which testutil drops via
		// its own cleanup.
		cleanupCtx := context.Background()
		cleanupEnvRedisKeys(cleanupCtx, cleanupClient, env.stream, env.group)
		_ = cleanupClient.Close()
	})
	return env
}

func (e *testEnv) start(handler brokerredis.Handler) {
	e.done = make(chan struct{})
	e.errCh = make(chan error, 1)
	go func() {
		defer close(e.done)
		e.errCh <- e.consumer.Consume(e.ctx, handler)
	}()
}

// stop cancels the context and asserts Consume (and the recovery goroutine it
// owns) exits cleanly with no error.
func (e *testEnv) stop(t *testing.T) {
	t.Helper()
	e.cancel()
	if !e.waitDone() {
		t.Fatalf("consumer did not stop on cancellation")
	}
	if err := <-e.errCh; err != nil {
		t.Fatalf("consume returned error: %v", err)
	}
}

func (e *testEnv) waitDone() bool {
	if e.done == nil {
		return true
	}
	select {
	case <-e.done:
		return true
	case <-time.After(5 * time.Second):
		return false
	}
}

// xadd appends a raw JSON event value to this env's stream (the external
// producer shape: the payload travels in `value`) and returns its ID.
func (e *testEnv) xadd(t *testing.T, event string) string {
	t.Helper()
	id, err := e.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: e.stream,
		Values: map[string]any{"value": event},
	}).Result()
	if err != nil {
		t.Fatalf("xadd: %v", err)
	}
	return id
}

// xaddSchedule appends a schedule occurrence message in the exact transport
// shape the publisher writes: the envelope JSON as the only field, `value`
// (beside the optional trace fields, which this helper does not write). It
// returns the entry ID.
func (e *testEnv) xaddSchedule(t *testing.T, occ schedule.Occurrence) string {
	t.Helper()
	value, err := occ.Envelope()
	if err != nil {
		t.Fatalf("schedule envelope: %v", err)
	}
	id, err := e.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: e.stream,
		Values: map[string]any{"value": string(value)},
	}).Result()
	if err != nil {
		t.Fatalf("xaddSchedule: %v", err)
	}
	return id
}

// pending returns a map of pending message ID -> retry count for the env group.
func (e *testEnv) pending() map[string]int64 {
	entries, err := e.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: e.stream,
		Group:  e.group,
		Start:  "-",
		End:    "+",
		Count:  100,
	}).Result()
	if err != nil {
		return map[string]int64{}
	}
	out := map[string]int64{}
	for _, pe := range entries {
		out[pe.ID] = pe.RetryCount
	}
	return out
}

// dlqEntry returns the durable DLQ entry whose source message ID is msgID and
// whether one exists. When a message produces several entries (one per
// exhausted invocation) it returns the first in write order; use dlqFor to
// inspect them all.
func (e *testEnv) dlqEntry(msgID string) (dlq.Entry, bool) {
	entries, err := e.dlqStore.ListDLQEntries(context.Background())
	if err != nil {
		return dlq.Entry{}, false
	}
	for _, entry := range entries {
		if entry.SourceMessageID == msgID {
			return entry, true
		}
	}
	return dlq.Entry{}, false
}

// dlqFor returns every DLQ entry for the given source message ID, in write
// order (oldest first, per ListDLQEntries). Per-invocation DLQ means one
// message can produce several entries.
func (e *testEnv) dlqFor(msgID string) []dlq.Entry {
	entries, err := e.dlqStore.ListDLQEntries(context.Background())
	if err != nil {
		return nil
	}
	var out []dlq.Entry
	for _, entry := range entries {
		if entry.SourceMessageID == msgID {
			out = append(out, entry)
		}
	}
	return out
}

// waitDelivered waits until the message is present in the PEL (was read by a
// consumer but not yet acked). Used to avoid treating a never-delivered message
// as "acked".
func (e *testEnv) waitDelivered(t *testing.T, id string) {
	t.Helper()
	testutil.WaitFor(t, 8*time.Second, "message "+id+" delivered into PEL", func() bool {
		_, ok := e.pending()[id]
		return ok
	})
}

// waitGone waits until the message is absent from the PEL.
func (e *testEnv) waitGone(t *testing.T, id string) {
	t.Helper()
	testutil.WaitFor(t, 8*time.Second, "message "+id+" gone from PEL", func() bool {
		_, ok := e.pending()[id]
		return !ok
	})
}

// cleanupEnvRedisKeys removes only the stream, generation, and invocation-state
// keys owned by this env's stream/group pair. The invocation-state key layout
// percent-encodes its components; every name this harness generates (and every
// name the tests pass here) is drawn from [0-9A-Za-z-], so the encoding is the
// identity and the bounded prefix filter below matches exactly the owned keys.
func cleanupEnvRedisKeys(ctx context.Context, cli *redis.Client, streamName, group string) {
	_ = cli.Del(ctx, streamName, "relay:stream-group-generation:"+streamName+":"+group).Err()
	keyPrefix := "relay:invocation:" + streamName + ":" + group + ":"
	var cursor uint64
	for {
		keys, next, err := cli.Scan(ctx, cursor, "relay:invocation:*", 0).Result()
		if err != nil {
			break
		}
		var owned []string
		for _, key := range keys {
			if strings.HasPrefix(key, keyPrefix) {
				owned = append(owned, key)
			}
		}
		if len(owned) > 0 {
			_ = cli.Del(ctx, owned...).Err()
		}
		if next == 0 {
			break
		}
		cursor = next
	}
}

// invocationStateFromCtx returns the per-message InvocationState carried in
// ctx. It reports failure with t.Errorf (which, unlike t.Fatalf/t.FailNow, is
// safe to call from a handler goroutine) and returns ok=false so the handler
// can return an error instead of aborting the test goroutine. testutil.WaitFor
// still times out if no handler ever claims the message, so a missing state
// does not silently pass.
func invocationStateFromCtx(t *testing.T, ctx context.Context) (brokerredis.InvocationState, bool) {
	t.Helper()
	p, ok := brokerredis.InvocationStateFrom(ctx)
	if !ok {
		t.Errorf("no invocation state in ctx")
	}
	return p, ok
}

// waitSustained polls pred until it has held continuously for the given
// duration. It is the deterministic replacement for a fixed "grace period"
// sleep when we must assert that some state persists for a minimum window
// (e.g. a message stays pending / a protected invocation is not re-run). It
// fails the test if the state does not hold. Callers must invoke it from the
// test goroutine.
func waitSustained(t *testing.T, what string, dur time.Duration, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	holdStart := time.Time{}
	for time.Now().Before(deadline) {
		if pred() {
			if holdStart.IsZero() {
				holdStart = time.Now()
			} else if time.Since(holdStart) >= dur {
				return
			}
		} else {
			holdStart = time.Time{}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to hold for %v", what, dur)
}

// spanRecorder holds an SDK provider backed by an in-memory exporter installed
// through the production Setup seam, restoring the globals on cleanup. The
// suite's tests do not run in parallel, so the global swap is race-free.
type spanRecorder struct {
	exp      *tracetest.InMemoryExporter
	provider *tracing.Provider
}

// withSpanRecorder installs an SDK provider backed by an in-memory exporter
// through the production Setup seam, restoring the globals on cleanup.
func withSpanRecorder(t *testing.T) *spanRecorder {
	t.Helper()
	// The production Setup honors OTEL_SDK_DISABLED; clear it so an ambient
	// value in the test environment cannot disable the injected exporter.
	t.Setenv("OTEL_SDK_DISABLED", "")
	prev := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	exp := tracetest.NewInMemoryExporter()
	provider, err := tracing.Setup(context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil)), tracing.WithExporter(exp))
	if err != nil {
		t.Fatalf("tracing.Setup: %v", err)
	}
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(prev)
		otel.SetTextMapPropagator(prevProp)
	})
	return &spanRecorder{exp: exp, provider: provider}
}

func (r *spanRecorder) spans(t *testing.T) tracetest.SpanStubs {
	t.Helper()
	if err := r.provider.ForceFlush(context.Background()); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}
	return r.exp.GetSpans()
}

func spanByName(t *testing.T, rec *spanRecorder, name string) tracetest.SpanStub {
	t.Helper()
	var found []tracetest.SpanStub
	for _, s := range rec.spans(t) {
		if s.Name == name {
			found = append(found, s)
		}
	}
	if len(found) != 1 {
		t.Fatalf("found %d spans named %q, want 1", len(found), name)
	}
	return found[0]
}
