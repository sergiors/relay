//go:build integration && nats

package nats_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/testutil"
)

const operationTimeout = 10 * time.Second

// transportConsumer is the broker-neutral consumer plus the transport
// acquisition surface the worker consumer embeds. Raw-pull scenarios in
// this package assert this narrow contract instead of depending on the
// concrete worker adapter type.
type transportConsumer interface {
	broker.Consumer
	Acquire(
		ctx context.Context, limit int,
	) ([]brokernats.TransportMessage, error)
}

// newTransportConsumer constructs a consumer through the broker-neutral
// Backend.NewConsumer contract and asserts the dynamic consumer still
// carries the transport acquisition method raw-pull scenarios need.
func newTransportConsumer(
	t *testing.T, backend *brokernats.Backend, cfg broker.ConsumerConfig,
) transportConsumer {
	t.Helper()
	dynamic := backend.NewConsumer(cfg)
	consumer, ok := dynamic.(transportConsumer)
	if !ok {
		t.Fatalf(
			"NewConsumer = %T, want a consumer exposing Acquire", dynamic)
	}
	return consumer
}

// admin is a test-owned connection used to create, inspect, and delete the
// stream independently of the backend under test.
type admin struct {
	js jetstream.JetStream
}

func requireAdmin(t *testing.T) *admin {
	t.Helper()
	return connectAdmin(
		t, testutil.RequireEnv(t, "TEST_NATS_URI"), "TEST_NATS_URI")
}

// connectAdmin opens a test-owned admin connection to uri, failing the test
// when the endpoint does not expose JetStream. endpoint names the source of
// that URI in diagnostics (requireAdmin passes TEST_NATS_URI; scenarios that
// control their own server pass their disposable server), and the URI itself
// is never echoed because it may carry credentials. Every connection is
// closed via t.Cleanup.
func connectAdmin(t *testing.T, uri, endpoint string) *admin {
	t.Helper()
	conn, err := natsio.Connect(uri,
		natsio.Name("relay-nats-backend-integration"),
		natsio.Timeout(5*time.Second),
		natsio.NoReconnect(),
	)
	if err != nil {
		t.Fatalf("connect to %s: %v", endpoint, err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := js.AccountInfo(ctx); err != nil {
		t.Fatalf("%s does not expose JetStream: %v", endpoint, err)
	}
	return &admin{js: js}
}

// uniqueName returns a per-test NATS-safe identifier (no dots).
func uniqueName(t *testing.T, prefix string) string {
	t.Helper()
	return strings.ReplaceAll(testutil.UniqueName(t, prefix), ".", "_")
}

// harness is one isolated backend scope: a unique stream, subject, and durable
// group, plus the admin connection used for observations and cleanup.
type harness struct {
	t         *testing.T
	admin     *admin
	backend   *brokernats.Backend
	config    brokernats.Config
	stream    string
	subject   string
	group     string
	retention jetstream.RetentionPolicy
	log       *slog.Logger
}

func newHarness(t *testing.T, tweak func(*brokernats.Config)) *harness {
	return newHarnessWithRetention(t, jetstream.WorkQueuePolicy, tweak)
}

func newHarnessWithRetention(
	t *testing.T,
	retention jetstream.RetentionPolicy,
	tweak func(*brokernats.Config),
) *harness {
	t.Helper()
	adm := requireAdmin(t)
	stream := uniqueName(t, "relay_events")
	cfg := brokernats.Config{
		URI:             testutil.RequireEnv(t, "TEST_NATS_URI"),
		Stream:          stream,
		Subject:         uniqueName(t, "relay.events"),
		Consumer:        uniqueName(t, "relay_workers"),
		NodeID:          uniqueName(t, "node"),
		AckWait:         500 * time.Millisecond,
		FetchWait:       200 * time.Millisecond,
		DuplicateWindow: time.Hour,
	}
	if tweak != nil {
		tweak(&cfg)
	}
	// Unless the scenario named its own bucket (an existing, unsafe, or
	// deliberately missing one), provision a unique invocation-state bucket:
	// startup binding validates the bucket beside a pre-existing stream and
	// fails closed when it is missing, so most scenarios need one present.
	ownBucket := cfg.KVBucket == ""
	if ownBucket {
		cfg.KVBucket = uniqueName(t, "relay_state")
	}
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if ownBucket {
		if _, err := adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket: cfg.KVBucket, Storage: jetstream.FileStorage, History: 1,
		}); err != nil {
			t.Fatalf("provision invocation-state bucket: %v", err)
		}
	}
	streamResource, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: cfg.Stream, Subjects: []string{cfg.Subject},
		Retention: retention, Storage: jetstream.FileStorage,
		MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
		Duplicates: cfg.DuplicateWindow,
	})
	if err != nil {
		t.Fatalf("provision stream: %v", err)
	}
	if _, err := streamResource.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: cfg.Consumer, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: cfg.AckWait, MaxDeliver: -1,
		MaxAckPending: brokernats.DefaultMaxAckPending,
		FilterSubject: cfg.Subject, ReplayPolicy: jetstream.ReplayInstantPolicy,
	}); err != nil {
		t.Fatalf("provision consumer: %v", err)
	}
	backend, err := brokernats.Open(cfg, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	h := &harness{
		t:         t,
		admin:     adm,
		backend:   backend,
		config:    cfg,
		stream:    cfg.Stream,
		subject:   cfg.Subject,
		group:     cfg.Consumer,
		retention: retention,
		log:       testutil.DiscardLogger(),
	}
	t.Cleanup(func() {
		_ = backend.Close()
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = adm.js.DeleteStream(ctx, stream)
		if ownBucket {
			_ = adm.js.DeleteKeyValue(ctx, cfg.KVBucket)
		}
	})
	return h
}

func (h *harness) ensureGroup() {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), operationTimeout)
	defer cancel()
	if err := h.backend.EnsureGroup(ctx); err != nil {
		h.t.Fatalf("EnsureGroup: %v", err)
	}
}

// recreateStream deletes the source stream, which also removes its durable
// consumer, and re-provisions both under the same names. It stands in for the
// operator's destructive replacement of the configured resources.
func (h *harness) recreateStream() {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), operationTimeout)
	defer cancel()
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		h.t.Fatalf("delete stream %s: %v", h.stream, err)
	}
	streamResource, err := h.admin.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: h.stream, Subjects: []string{h.subject},
		Retention: h.retention, Storage: jetstream.FileStorage,
		MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
		Duplicates: h.config.DuplicateWindow,
	})
	if err != nil {
		h.t.Fatalf("recreate stream %s: %v", h.stream, err)
	}
	if _, err := streamResource.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: h.group, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: h.config.AckWait, MaxDeliver: -1,
		MaxAckPending: brokernats.DefaultMaxAckPending,
		FilterSubject: h.subject, ReplayPolicy: jetstream.ReplayInstantPolicy,
	}); err != nil {
		h.t.Fatalf("recreate consumer %s: %v", h.group, err)
	}
}

// recreateConsumer deletes and re-creates only the durable consumer under the
// same name, leaving the stream and its stored messages in place.
func (h *harness) recreateConsumer() {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), operationTimeout)
	defer cancel()
	stream, err := h.admin.js.Stream(ctx, h.stream)
	if err != nil {
		h.t.Fatalf("stream %s: %v", h.stream, err)
	}
	if err := stream.DeleteConsumer(ctx, h.group); err != nil {
		h.t.Fatalf("delete consumer %s: %v", h.group, err)
	}
	if _, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: h.group, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: h.config.AckWait, MaxDeliver: -1,
		MaxAckPending: brokernats.DefaultMaxAckPending,
		FilterSubject: h.subject, ReplayPolicy: jetstream.ReplayInstantPolicy,
	}); err != nil {
		h.t.Fatalf("recreate consumer %s: %v", h.group, err)
	}
}

// restart opens a second backend over the same configuration, standing in for a
// restarted process that binds the resources again.
func (h *harness) restart() *brokernats.Backend {
	h.t.Helper()
	backend, err := brokernats.Open(h.config, h.log)
	if err != nil {
		h.t.Fatalf("open restarted backend: %v", err)
	}
	h.t.Cleanup(func() { _ = backend.Close() })
	return backend
}

func (h *harness) streamInfo() *jetstream.StreamInfo {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), operationTimeout)
	defer cancel()
	stream, err := h.admin.js.Stream(ctx, h.stream)
	if err != nil {
		h.t.Fatalf("stream %s: %v", h.stream, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		h.t.Fatalf("stream info %s: %v", h.stream, err)
	}
	return info
}

func (h *harness) consumerInfo() *jetstream.ConsumerInfo {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), operationTimeout)
	defer cancel()
	stream, err := h.admin.js.Stream(ctx, h.stream)
	if err != nil {
		h.t.Fatalf("stream %s: %v", h.stream, err)
	}
	consumer, err := stream.Consumer(ctx, h.group)
	if err != nil {
		h.t.Fatalf("consumer %s: %v", h.group, err)
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		h.t.Fatalf("consumer info %s: %v", h.group, err)
	}
	return info
}

// generation returns the resource generation the provisioned stream and durable
// consumer belong to, derived from the same server creation metadata the backend
// binds.
func (h *harness) generation() brokernats.ResourceGeneration {
	h.t.Helper()
	return brokernats.NewResourceGeneration(
		h.streamInfo().Created, h.consumerInfo().Created)
}

// identity scopes one stream sequence to the harness's provisioned resources and
// their current generation.
func (h *harness) identity(sequence uint64) brokernats.MessageIdentity {
	h.t.Helper()
	return brokernats.MessageIdentity{
		Stream:     h.stream,
		Consumer:   h.group,
		Sequence:   sequence,
		Generation: h.generation(),
	}
}

// recordBytes lists every entry of a key-value bucket keyed by its key.
func recordBytes(t *testing.T, kv jetstream.KeyValue) map[string][]byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	keys, err := kv.Keys(ctx)
	if err != nil {
		t.Fatalf("list bucket keys: %v", err)
	}
	records := make(map[string][]byte, len(keys))
	for _, key := range keys {
		entry, err := kv.Get(ctx, key)
		if err != nil {
			t.Fatalf("read bucket key %s: %v", key, err)
		}
		records[key] = append([]byte(nil), entry.Value()...)
	}
	return records
}

func (h *harness) publish(data string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), operationTimeout)
	defer cancel()
	if _, err := h.admin.js.Publish(ctx, h.subject, []byte(data)); err != nil {
		h.t.Fatalf("publish: %v", err)
	}
}

// startConsumer runs Consume in a goroutine and registers a bounded shutdown.
