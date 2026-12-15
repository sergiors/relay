//go:build integration && nats

package nats_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/invocation"
	"relay/internal/schedule"
	"relay/internal/testutil/brokertest"
)

// TestInvocationStateConformance runs the shared invocation.State contract
// against durable state in a real, externally provisioned JetStream key-value
// bucket. Each scenario's msgID maps to one published message, so the state key
// is derived from a genuine transport identity; the fixture clock is
// deterministic so protection and backoff boundaries never sleep.
func TestInvocationStateConformance(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	_, kv := newStateBucket(t, h.admin)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	var clockMu sync.Mutex
	now := time.Now()
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	var identityMu sync.Mutex
	identities := make(map[string]brokernats.MessageIdentity)
	identityFor := func(tb testing.TB, msgID string) brokernats.MessageIdentity {
		tb.Helper()
		identityMu.Lock()
		defer identityMu.Unlock()
		if identity, ok := identities[msgID]; ok {
			return identity
		}
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		ack, err := h.admin.js.Publish(ctx, h.subject, []byte(`{"state":"conformance"}`),
			jetstream.WithMsgID(msgID))
		if err != nil {
			tb.Fatalf("publish conformance message %q: %v", msgID, err)
		}
		identity := brokernats.MessageIdentity{
			Stream: h.stream, Consumer: h.group, Sequence: ack.Sequence,
		}
		identities[msgID] = identity
		return identity
	}

	fixture := brokertest.InvocationStateFixture{
		NewState: func(tb testing.TB, msgID string) invocation.State {
			return brokernats.NewInvocationState(
				context.Background(), kv, identityFor(tb, msgID), log,
				brokernats.WithClock(clock),
			)
		},
		Advance: advance,
	}
	brokertest.RunInvocationStateConformance(t, fixture)
}

// TestBackendInvocationStateUsesConfiguredBucket proves the configured bucket is
// bound through the shared Backend and that two views of one acquired delivery
// observe the same durable state.
func TestBackendInvocationStateUsesConfiguredBucket(t *testing.T) {
	adm := requireAdmin(t)
	bucket, _ := newStateBucket(t, adm)
	h := newHarness(t, func(cfg *brokernats.Config) { cfg.KVBucket = bucket })
	h.ensureGroup()
	h.publish(`{"state":"backend"}`)

	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	messages, err := h.backend.NewConsumer(brokernats.ConsumerConfig{}).Acquire(ctx, 1)
	if err != nil || len(messages) != 1 {
		t.Fatalf("Acquire = %d messages, %v", len(messages), err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	state, err := h.backend.InvocationState(ctx, messages[0], log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart("conformance/run", 5*time.Second)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" || wait != 0 {
		t.Fatalf("TryStart = (started %v, attempt %d, token %q, wait %s, err %v)",
			started, claim.Attempt, claim.Token, wait, err)
	}
	if !state.MarkComplete("conformance/run", claim) {
		t.Fatal("MarkComplete refused the confirmed claim")
	}

	reopened, err := h.backend.InvocationState(ctx, messages[0], log)
	if err != nil {
		t.Fatalf("InvocationState (reopened): %v", err)
	}
	if !reopened.IsComplete("conformance/run") {
		t.Error("the configured bucket did not persist the completion")
	}
}

func TestBackendInvocationStateRequiresExistingBucket(t *testing.T) {
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = uniqueName(t, "missing_state")
	})
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	err := h.backend.BindInvocationState(ctx)
	if err == nil {
		t.Fatal("BindInvocationState accepted a missing bucket")
	}
	if !strings.Contains(err.Error(), h.config.KVBucket) {
		t.Fatalf("error = %v, want it to name bucket %q", err, h.config.KVBucket)
	}

	_, err = h.backend.InvocationState(ctx, brokernats.TransportMessage{
		Identity: brokernats.MessageIdentity{
			Stream: "other_stream", Consumer: h.config.Consumer, Sequence: 1,
		},
	}, nil)
	if err == nil {
		t.Fatal("InvocationState accepted a message outside the backend's scope")
	}
}

func TestBackendInvocationStateRejectsUnsafeBucket(t *testing.T) {
	adm := requireAdmin(t)
	tests := []struct {
		name     string
		ttl      time.Duration
		storage  jetstream.StorageType
		maxBytes int64
	}{
		{"ttl", time.Hour, jetstream.FileStorage, 0},
		{"memory", 0, jetstream.MemoryStorage, 0},
		{"bounded", 0, jetstream.FileStorage, 1024},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket := uniqueName(t, "state")
			ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
			defer cancel()
			if _, err := adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
				Bucket: bucket, Storage: tt.storage, TTL: tt.ttl, MaxBytes: tt.maxBytes,
			}); err != nil {
				t.Fatalf("CreateKeyValue: %v", err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
				defer cancel()
				_ = adm.js.DeleteKeyValue(ctx, bucket)
			})
			h := newHarness(t, func(cfg *brokernats.Config) { cfg.KVBucket = bucket })
			if err := h.backend.BindInvocationState(ctx); err == nil {
				t.Fatal("BindInvocationState accepted an unsafe bucket")
			}
		})
	}
}

func TestBackendInvocationStateRejectsStreamMessageLimit(t *testing.T) {
	adm := requireAdmin(t)
	bucket := uniqueName(t, "state")
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "KV_" + bucket, Subjects: []string{"$KV." + bucket + ".>"},
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage,
		MaxMsgs: 10, MaxBytes: -1, MaxAge: 0, MaxMsgsPerSubject: 1,
		Discard: jetstream.DiscardOld,
	}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = adm.js.DeleteStream(ctx, "KV_"+bucket)
	})
	h := newHarness(t, func(cfg *brokernats.Config) { cfg.KVBucket = bucket })
	if err := h.backend.BindInvocationState(ctx); err == nil {
		t.Fatal("BindInvocationState accepted a bucket with a stream message limit")
	}
}

func TestBackendEnsureGroupAcceptsLargerDuplicateWindow(t *testing.T) {
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.DuplicateWindow = time.Minute
	})
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	// newHarness provisions the stream at the configured window; replacing the
	// stream also removes its durable consumer, so re-provision both — with the
	// operator-defined settings EnsureGroup must accept: a stream window larger
	// than configured, an AckWait above the configured minimum, and a
	// MaxAckPending above the required floor.
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		t.Fatalf("delete provisioned stream: %v", err)
	}
	stream, err := h.admin.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: h.stream, Subjects: []string{h.subject},
		Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
		MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, MaxMsgsPerSubject: -1,
		Discard: jetstream.DiscardNew, Duplicates: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	if _, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: h.config.Consumer, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 2 * h.config.AckWait, MaxDeliver: -1,
		MaxAckPending: brokernats.DefaultMaxAckPending + 1,
		FilterSubject: h.config.Subject, ReplayPolicy: jetstream.ReplayInstantPolicy,
	}); err != nil {
		t.Fatalf("re-provision consumer with operator-defined settings: %v", err)
	}
	if err := h.backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup rejected operator-defined stream or consumer settings: %v", err)
	}
}

func TestBackendSchedulePublisherEnforcesExpectedStream(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	publisher := brokernats.NewPublisherForStream(
		h.admin.js, uniqueName(t, "other_stream"), h.subject, log, nil)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	_, err := publisher.PublishOccurrence(ctx, schedule.Occurrence{
		App: "app", Schedule: "s", Handler: "jobs.run",
		ScheduledAt: time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC),
	})
	if err == nil {
		t.Fatal("PublishOccurrence accepted an acknowledgment from an unexpected stream")
	}
}

// newStateBucket provisions one isolated key-value bucket, standing in for the
// operator-provisioned resource Relay binds in production.
func newStateBucket(t *testing.T, adm *admin) (string, jetstream.KeyValue) {
	t.Helper()
	bucket := uniqueName(t, "relay_state")
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	kv, err := adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: bucket, Storage: jetstream.FileStorage, History: 1,
	})
	if err != nil {
		t.Fatalf("CreateKeyValue %s: %v", bucket, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = adm.js.DeleteKeyValue(ctx, bucket)
	})
	return bucket, kv
}
