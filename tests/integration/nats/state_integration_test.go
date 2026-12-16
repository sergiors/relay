//go:build integration && nats

package nats_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/invocation"
	"relay/internal/schedule"
	"relay/internal/testutil"
	"relay/internal/testutil/brokertest"
)

// TestInvocationStateConformance runs the shared invocation.State contract
// against durable state in a real JetStream key-value bucket. Each
// scenario's msgID maps to one published message, so the state key
// is derived from a genuine transport identity; the fixture clock is
// deterministic so protection and backoff boundaries never sleep.
func TestInvocationStateConformance(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	_, kv := newStateBucket(t, h.admin)
	log := testutil.DiscardLogger()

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
		identity := h.identity(ack.Sequence)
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
	messages, err := newTransportConsumer(
		t, h.backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(),
		}).Acquire(ctx, 1)
	if err != nil || len(messages) != 1 {
		t.Fatalf("Acquire = %d messages, %v", len(messages), err)
	}
	log := testutil.DiscardLogger()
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

// TestBackendInvocationStateRequiresExistingBucket proves the lazy state
// bind fails closed when the configured bucket is missing: unlike fresh
// deployment provisioning in EnsureGroup (where Relay also created the
// stream in the same call), BindInvocationState has no stream it created
// to justify creating a bucket beside, so silently creating one could
// mask lost durable state.
func TestBackendInvocationStateRequiresExistingBucket(t *testing.T) {
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = uniqueName(t, "missing_state")
	})
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	// Given: the harness stream exists but the named bucket does not.
	// When: the backend binds invocation state, directly or lazily.
	// Then: both fail closed and no bucket is created.
	err := h.backend.BindInvocationState(ctx)
	if err == nil {
		t.Fatal("BindInvocationState accepted a missing bucket")
	}
	if !strings.Contains(err.Error(), h.config.KVBucket) {
		t.Fatalf("error = %v, want it to name bucket %q", err, h.config.KVBucket)
	}
	if _, err := h.backend.InvocationState(ctx,
		brokernats.TransportMessage{Identity: h.identity(1)}, nil); err == nil {
		t.Fatal("InvocationState accepted a delivery with a missing bucket")
	}
	if _, err := h.admin.js.KeyValue(ctx, h.config.KVBucket); !errors.Is(
		err, jetstream.ErrBucketNotFound) {
		t.Fatalf(
			"bucket lookup after the failed binds = %v, want "+
				"ErrBucketNotFound: nothing may be created", err)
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

// TestBackendInvocationStateRejectsBucketWithMsgTTLBackingStream proves a
// bucket whose backing stream allows per-message TTL expiry is rejected:
// invocation state must never expire while a delivery is recoverable.
func TestBackendInvocationStateRejectsBucketWithMsgTTLBackingStream(t *testing.T) {
	adm := requireAdmin(t)
	bucket := uniqueName(t, "state")
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "KV_" + bucket, Subjects: []string{"$KV." + bucket + ".>"},
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage,
		MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, MaxMsgsPerSubject: 1,
		Discard: jetstream.DiscardNew, AllowMsgTTL: true,
	}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = adm.js.DeleteStream(ctx, "KV_"+bucket)
	})
	h := newHarness(t, func(cfg *brokernats.Config) { cfg.KVBucket = bucket })

	// Given: an otherwise unlimited backing stream that permits TTL expiry.
	// When: the backend binds invocation state.
	// Then: binding fails closed and names the bucket.
	err := h.backend.BindInvocationState(ctx)
	if err == nil {
		t.Fatal("BindInvocationState accepted a TTL-expiring backing stream")
	}
	for _, want := range []string{bucket, "must not be evicted"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want it to contain %q", err, want)
		}
	}
}

// TestBackendInvocationStateRejectsBucketWithUncoveredSubject proves the
// backing-stream subject check in lookupKV: a bucket whose KV_<bucket>
// stream does not cover $KV.<bucket>.> is rejected, even when every other
// compatibility setting is safe, because state writes would publish to a
// subject no stream captures.
func TestBackendInvocationStateRejectsBucketWithUncoveredSubject(t *testing.T) {
	adm := requireAdmin(t)
	bucket := uniqueName(t, "state")
	other := uniqueName(t, "other_state")
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "KV_" + bucket, Subjects: []string{"$KV." + other + ".>"},
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage,
		MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, MaxMsgsPerSubject: 1,
		Discard: jetstream.DiscardNew,
	}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = adm.js.DeleteStream(ctx, "KV_"+bucket)
	})
	h := newHarness(t, func(cfg *brokernats.Config) { cfg.KVBucket = bucket })

	// Given: the backing stream is otherwise KV-safe but captures the
	// wrong bucket's subjects.
	// When: the backend binds invocation state.
	// Then: binding fails on subject coverage and leaves the stream alone.
	err := h.backend.BindInvocationState(ctx)
	if err == nil {
		t.Fatal(
			"BindInvocationState accepted a bucket with uncovered " +
				"backing subjects")
	}
	for _, want := range []string{
		bucket, "backing stream subjects", "do not cover",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want it to contain %q", err, want)
		}
	}
	stream, err := adm.js.Stream(ctx, "KV_"+bucket)
	if err != nil {
		t.Fatalf("backing stream lookup after the failed bind: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("backing stream info after the failed bind: %v", err)
	}
	if len(info.Config.Subjects) != 1 ||
		info.Config.Subjects[0] != "$KV."+other+".>" {
		t.Fatalf("failed bind modified the backing stream subjects: %v",
			info.Config.Subjects)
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
	log := testutil.DiscardLogger()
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

// newStateBucket provisions one isolated key-value bucket, standing in for
// an existing bucket Relay binds without reconfiguring it. (On a fresh
// deployment Relay creates the bucket itself; that path is covered by the
// provisioning tests.)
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
