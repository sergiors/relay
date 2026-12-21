//go:build integration

// Test fixtures for the black-box runner integration suite: prepared-app
// builders over the public registry constructors, recording executors over the
// public Executor interface, and the self-contained event-path harness (a real
// brokerredis.Consumer with the real runner's Handle on a unique stream/group and a
// fresh per-test PostgreSQL DLQ schema). Everything here drives exported
// production API only; private runner seams stay with the package-local tests
// in internal/runner.
package runner_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/dlq"
	"relay/internal/observability/metrics"
	"relay/internal/retry"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/schedule"
	"relay/internal/state"
	"relay/internal/testutil"
)

// countingExecutor records how many times it was invoked and can be told to fail
// on demand, optionally holding each execution briefly so concurrent Handles
// interleave. It is the default Executor for tests that only care about call
// counts and success/failure.
type countingExecutor struct {
	mu    sync.Mutex
	calls int
	fail  bool
	// hold is how long Execute sleeps before returning. It is zero for most
	// tests; a non-zero value lets concurrent registry swaps or Handles overlap.
	hold time.Duration
}

func (f *countingExecutor) Execute(ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	f.mu.Lock()
	f.calls++
	fail := f.fail
	hold := f.hold
	f.mu.Unlock()
	if hold > 0 {
		select {
		case <-time.After(hold):
		case <-ctx.Done():
			return runtime.ExecutionResult{}, ctx.Err()
		}
	}
	if fail {
		return runtime.ExecutionResult{}, fmt.Errorf("boom")
	}
	return runtime.ExecutionResult{}, nil
}

func (f *countingExecutor) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// blockingExecutor holds each invocation open until release closes (so a test
// can drive shutdown and slot behavior without Docker). Its entered channel
// exists up front so a test's waitEntered cannot race the goroutine's Execute.
type blockingExecutor struct {
	mu    sync.Mutex
	calls int

	release     chan struct{}
	entered     chan struct{}
	enteredOnce sync.Once
}

// newBlockingExecutor builds a blockingExecutor whose entered channel exists up
// front, so a test's waitEntered cannot race the goroutine's Execute.
func newBlockingExecutor(release chan struct{}) *blockingExecutor {
	return &blockingExecutor{release: release, entered: make(chan struct{})}
}

func (f *blockingExecutor) Execute(ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	f.mu.Lock()
	f.calls++
	release, entered := f.release, f.entered
	f.mu.Unlock()
	if release == nil {
		return runtime.ExecutionResult{}, nil
	}
	if entered != nil {
		f.enteredOnce.Do(func() { close(entered) })
	}
	select {
	case <-release:
		return runtime.ExecutionResult{}, nil
	case <-ctx.Done():
		return runtime.ExecutionResult{}, ctx.Err()
	}
}

func (f *blockingExecutor) waitEntered() {
	<-f.entered
}

func (f *blockingExecutor) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// --- prepared-app builders ---

// fnSpec captures the configurable parts of a prepared app so the builders
// below can share one construction path.
type fnSpec struct {
	name        string
	image       string
	runtime     string
	rules       []app.EventRule
	schedules   []app.Schedule
	concurrency int
	env         map[string]string
	secrets     map[string]app.SecretRef
}

// buildFn assembles a prepared app from spec. The runtime defaults to
// nodejs24.x so ServiceEntry and rule resolution behave like production.
func buildFn(spec fnSpec, exec runner.Executor) *runner.PreparedApp {
	if spec.runtime == "" {
		spec.runtime = "nodejs24.x"
	}
	if spec.image == "" {
		spec.image = "x"
	}
	return runner.NewPrepared(
		app.App{
			Name: spec.name,
			Template: &app.Template{
				Runtime:     spec.runtime,
				Concurrency: spec.concurrency,
				Events:      spec.rules,
				Schedules:   spec.schedules,
				Env:         spec.env,
				Secrets:     spec.secrets,
			},
		},
		&runtime.Prepared{Name: spec.name, Image: spec.image},
		exec,
	)
}

// alwaysMatchRule is a single any-event rule with the default retry count.
func alwaysMatchRule(timeout time.Duration) app.EventRule {
	return app.EventRule{Handler: "index.run", Pattern: app.Pattern{}, Timeout: timeout, Retries: retry.DefaultRetries}
}

// alwaysMatchFn builds an app whose single rule matches any event and
// carries the default retry count.
func alwaysMatchFn(t *testing.T, name string, exec runner.Executor) *runner.PreparedApp {
	t.Helper()
	return buildFn(fnSpec{name: name, rules: []app.EventRule{alwaysMatchRule(time.Second)}}, exec)
}

// unavailableMatchFn builds an UNAVAILABLE prepared app whose single rule
// matches any event. Unlike a removed app (absent from the registry), it is
// configured and matching but cannot run because its image is not built, so the
// matched-but-unavailable event path is exercisable. The template is present so
// matching (not a nil-template guard) drives the outcome.
func unavailableMatchFn(t *testing.T, name string) *runner.PreparedApp {
	t.Helper()
	return runner.NewUnavailable(app.App{
		Name: name,
		Template: &app.Template{
			Runtime: "nodejs24.x",
			Events:  []app.EventRule{alwaysMatchRule(time.Second)},
		},
	})
}

// fnWithRetries builds a prepared app whose single rule matches any event
// and carries the given retry count (additional attempts after the first).
func fnWithRetries(t *testing.T, name string, retries int, exec runner.Executor) *runner.PreparedApp {
	t.Helper()
	rule := alwaysMatchRule(time.Second)
	rule.Retries = retries
	return buildFn(fnSpec{name: name, rules: []app.EventRule{rule}}, exec)
}

// --- fail-injecting DLQ store ---

// failDLQStore decorates a dlq.Store and fails every SaveDLQEntry with err
// until ok is set, so a DLQ persistence failure (e.g. an unavailable
// PostgreSQL) is deterministic while every other operation still reaches the
// real store. The flip is an atomic bool: SaveDLQEntry runs on the consumer's
// goroutine while the test flips it.
type failDLQStore struct {
	dlq.Store
	err error
	ok  atomic.Bool
}

func (f *failDLQStore) SaveDLQEntry(ctx context.Context, entry dlq.Entry) (bool, error) {
	if !f.ok.Load() {
		return false, f.err
	}
	return f.Store.SaveDLQEntry(ctx, entry)
}

// --- event-path harness ---

// eventEnv is a self-contained event-path integration harness: a real consumer
// (with the real runner's Handle) on a unixnano-unique stream/group, with the
// production PostgreSQL DLQ store wired on a fresh per-test schema.
type eventEnv struct {
	t        *testing.T
	client   *redis.Client
	stream   string
	group    string
	dlqStore dlq.Store
	pg       *state.State
	ctx      context.Context
	cancel   func()
	c        *brokerredis.Consumer
	done     chan struct{}
	errCh    chan error
}

// newEventEnv builds the harness but does not start consuming; the caller wires
// the handler via start.
func newEventEnv(t *testing.T) *eventEnv {
	t.Helper()
	return newEventEnvWith(t, 0, nil)
}

// newEventEnvWith is newEventEnv with an explicit local buffer capacity
// (ConsumerConfig.MaxBufferedEvents; 0 applies the stream default of 16) and an
// optional metrics registry so a test can observe the live buffered_events
// gauge. It is a test-only setup seam; the production consumer is unchanged. The
// Redis client is the fail-fast one owned by testutil.RequireRedis; its cleanup
// closes the client after this harness's own key cleanup has run.
func newEventEnvWith(t *testing.T, maxBufferedEvents int, m *metrics.Registry) *eventEnv {
	t.Helper()
	return newEventEnvWithDLQ(t, maxBufferedEvents, m, nil)
}

// newEventEnvWithDLQ lets a caller decorate the DLQ store the consumer is wired
// with (e.g. a fail-injecting wrapper). decorate may be nil.
func newEventEnvWithDLQ(t *testing.T, maxBufferedEvents int, m *metrics.Registry, decorate func(dlq.Store) dlq.Store) *eventEnv {
	return newEventEnvConfigured(t, maxBufferedEvents, m, decorate, nil)
}

// newScheduleEventEnv builds the event-path harness with r wired as the
// consumer's ScheduleRunner — the production schedule-dispatch wiring the
// worker performs (the Redis adapter cannot import runner, so the real-runner
// schedule aggregate lives in this suite) — on its own unique stream/group.
// Publish occurrences with the returned env's xaddSchedule.
func newScheduleEventEnv(t *testing.T, r *runner.Runner) *eventEnv {
	t.Helper()
	return newEventEnvConfigured(t, 0, nil, nil, func(cfg *brokerredis.ConsumerConfig) {
		cfg.ScheduleRunner = r.InvokeOccurrence
	})
}

// newEventEnvConfigured is newEventEnvWithDLQ with a config mutation applied
// after the harness defaults and before the consumer is built. mutate may be
// nil.
func newEventEnvConfigured(t *testing.T, maxBufferedEvents int, m *metrics.Registry, decorate func(dlq.Store) dlq.Store, mutate func(*brokerredis.ConsumerConfig)) *eventEnv {
	t.Helper()
	cli := testutil.RequireRedis(t)
	cctx, cancel := context.WithCancel(context.Background())
	prefix := fmt.Sprintf("evitest-%d", time.Now().UnixNano())
	streamName := prefix + "-stream"
	groupName := prefix + "-group"
	// The durable DLQ store: fresh per-test PostgreSQL schema, exactly the
	// production wiring (newStreamConsumer wires the state handle).
	pg := testutil.NewState(t)
	dlqStore := dlq.Store(pg)
	if decorate != nil {
		dlqStore = decorate(pg)
	}
	cfg := brokerredis.ConsumerConfig{
		Client:            cli,
		Stream:            streamName,
		Group:             groupName,
		Consumer:          prefix + "-consumer",
		Log:               testutil.DiscardLogger(),
		MinPendingIdle:    300 * time.Millisecond,
		ReclaimInterval:   200 * time.Millisecond,
		Block:             300 * time.Millisecond,
		MaxBufferedEvents: maxBufferedEvents,
		Metrics:           m,
		DLQStore:          dlqStore,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	c := brokerredis.NewConsumer(cfg)
	if err := c.EnsureGroup(cctx); err != nil {
		cancel()
		t.Fatalf("ensure group: %v", err)
	}
	e := &eventEnv{
		t:        t,
		client:   cli,
		stream:   streamName,
		group:    groupName,
		dlqStore: dlqStore,
		pg:       pg,
		ctx:      cctx,
		cancel:   cancel,
		c:        c,
	}
	t.Cleanup(e.cleanup)
	return e
}

func (e *eventEnv) cleanup() {
	// Cancel FIRST, then wait for the consumer goroutine to actually exit.
	e.cancel()
	if e.done != nil {
		select {
		case <-e.done:
		case <-time.After(5 * time.Second):
		}
	}
	cctx := context.Background()
	_ = e.client.Del(cctx, e.stream, "relay:stream-group-generation:"+e.stream+":"+e.group).Err()
	// Best-effort removal of this env's invocation-state keys. The stream/group
	// names contain no ':' or '%', so a percent-encoding pass would be identity
	// and a direct prefix scan is safe and bounded to this env.
	var cursor uint64
	for {
		keys, next, err := e.client.Scan(cctx, cursor, "relay:invocation:"+e.stream+":*", 100).Result()
		if err != nil {
			break
		}
		if len(keys) > 0 {
			_ = e.client.Del(cctx, keys...).Err()
		}
		if next == 0 {
			break
		}
		cursor = next
	}
	// The client is owned by testutil.RequireRedis, whose cleanup closes it after
	// this cleanup (t.Cleanup is LIFO).
}

func (e *eventEnv) start(handler brokerredis.Handler) {
	e.t.Helper()
	e.done = make(chan struct{})
	e.errCh = make(chan error, 1)
	go func() {
		defer close(e.done)
		e.errCh <- e.c.Consume(e.ctx, handler)
	}()
}

// xadd writes an event to this env's stream (the external producer shape: the
// payload travels in `value`) and returns its ID.
func (e *eventEnv) xadd(event string) string {
	e.t.Helper()
	id, err := e.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: e.stream,
		Values: map[string]any{"value": event},
	}).Result()
	if err != nil {
		e.t.Fatalf("xadd: %v", err)
	}
	return id
}

// xaddSchedule writes a schedule occurrence to this env's stream in the exact
// transport shape the publisher writes (the envelope JSON as the only field,
// `value`) and returns its ID.
func (e *eventEnv) xaddSchedule(occ schedule.Occurrence) string {
	e.t.Helper()
	value, err := occ.Envelope()
	if err != nil {
		e.t.Fatalf("schedule envelope: %v", err)
	}
	id, err := e.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: e.stream,
		Values: map[string]any{"value": string(value)},
	}).Result()
	if err != nil {
		e.t.Fatalf("xadd schedule: %v", err)
	}
	return id
}

// pending reports the retry count and presence of a message in the group PEL.
func (e *eventEnv) pending(msgID string) (retry int64, ok bool) {
	entries, err := e.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: e.stream,
		Group:  e.group,
		Start:  "-",
		End:    "+",
		Count:  100,
	}).Result()
	if err != nil {
		return 0, false
	}
	for _, pe := range entries {
		if pe.ID == msgID {
			return pe.RetryCount, true
		}
	}
	return 0, false
}

// dlqEntry returns the durable DLQ entry whose source message ID is msgID, and
// whether it exists. When a message produces several entries (one per exhausted
// invocation) it returns the first in write order; use dlqEntries to inspect
// them all.
func (e *eventEnv) dlqEntry(msgID string) (dlq.Entry, bool) {
	entries := e.dlqEntries(msgID)
	if len(entries) == 0 {
		return dlq.Entry{}, false
	}
	return entries[0], true
}

// dlqEntries returns every DLQ entry whose source message ID is msgID, in write
// order. Per-invocation DLQ means one message can produce several entries. A
// store read error fails loudly: the DLQ assertions are meaningless without
// their rows.
func (e *eventEnv) dlqEntries(msgID string) []dlq.Entry {
	entries, err := e.dlqStore.ListDLQEntries(context.Background())
	if err != nil {
		e.t.Fatalf("list DLQ entries: %v", err)
	}
	var out []dlq.Entry
	for _, entry := range entries {
		if entry.SourceMessageID == msgID {
			out = append(out, entry)
		}
	}
	return out
}

// invocationKey returns the invocation-state hash key for a message.
func (e *eventEnv) invocationKey(msgID string) string {
	return "relay:invocation:" + e.stream + ":" + e.group + ":" + msgID
}

func (e *eventEnv) stateField(msgID, invocation string) (string, error) {
	return e.client.HGet(context.Background(), e.invocationKey(msgID), invocation).Result()
}

// isRetained reports whether the message's invocation-state hash has been
// switched to terminal retention: still present, carrying the reserved terminal
// marker, and holding a positive retention TTL. This is the post-ACK contract
// that replaced the old eager delete.
func (e *eventEnv) isRetained(msgID string) bool {
	key := e.invocationKey(msgID)
	v, err := e.client.HGet(context.Background(), key, "__terminal").Result()
	if err != nil || v != "1" {
		return false
	}
	d, err := e.client.PTTL(context.Background(), key).Result()
	return err == nil && d > 0
}

// eventually polls pred until it holds, failing with what on timeout.
func (e *eventEnv) eventually(what string, pred func() bool) {
	e.t.Helper()
	testutil.WaitFor(e.t, 10*time.Second, what, pred)
}
