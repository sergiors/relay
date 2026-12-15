//go:build integration && nats

package nats_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/testutil"
)

const operationTimeout = 10 * time.Second

// admin is a test-owned connection used to create, inspect, and delete the
// stream independently of the backend under test.
type admin struct {
	js jetstream.JetStream
}

func requireAdmin(t *testing.T) *admin {
	t.Helper()
	uri := testutil.RequireEnv(t, "TEST_NATS_URI")
	conn, err := natsio.Connect(uri,
		natsio.Name("relay-nats-backend-integration"),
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

// uniqueName returns a per-test NATS-safe identifier (no dots).
func uniqueName(t *testing.T, prefix string) string {
	t.Helper()
	return strings.ReplaceAll(testutil.UniqueName(t, prefix), ".", "_")
}

// harness is one isolated backend scope: a unique stream, subject, and durable
// group, plus the admin connection used for observations and cleanup.
type harness struct {
	t       *testing.T
	admin   *admin
	backend *brokernats.Backend
	config  brokernats.Config
	stream  string
	subject string
	group   string
	log     *slog.Logger
}

func newHarness(t *testing.T, tweak func(*brokernats.Config)) *harness {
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
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	streamResource, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: cfg.Stream, Subjects: []string{cfg.Subject},
		Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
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
		t:       t,
		admin:   adm,
		backend: backend,
		config:  cfg,
		stream:  cfg.Stream,
		subject: cfg.Subject,
		group:   cfg.Consumer,
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	t.Cleanup(func() {
		_ = backend.Close()
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = adm.js.DeleteStream(ctx, stream)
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

func (h *harness) publish(data string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), operationTimeout)
	defer cancel()
	if _, err := h.admin.js.Publish(ctx, h.subject, []byte(data)); err != nil {
		h.t.Fatalf("publish: %v", err)
	}
}

// startConsumer runs Consume in a goroutine and registers a bounded shutdown.
