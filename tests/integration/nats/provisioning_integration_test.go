//go:build integration && nats

package nats_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/testutil"
)

// kvBackingStreamCreated returns the creation instant of a bucket's backing
// stream, which identifies the bucket's generation the same way the harness's
// stream and consumer creation instants identify theirs.
func kvBackingStreamCreated(
	t *testing.T, adm *admin, bucket string,
) time.Time {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	stream, err := adm.js.Stream(ctx, "KV_"+bucket)
	if err != nil {
		t.Fatalf("backing stream of bucket %s: %v", bucket, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("backing stream info of bucket %s: %v", bucket, err)
	}
	return info.Created
}

// deleteProvisionedStream removes the harness-provisioned stream (and its
// durable consumer), leaving the configured names absent so the backend under
// test must provision them itself.
func deleteProvisionedStream(t *testing.T, h *harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if err := h.admin.js.DeleteStream(ctx, h.stream); err != nil {
		t.Fatalf("delete provisioned stream %s: %v", h.stream, err)
	}
}

// cleanupCreatedBucket removes a bucket the backend under test created.
func cleanupCreatedBucket(t *testing.T, h *harness) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = h.admin.js.DeleteKeyValue(ctx, h.config.KVBucket)
	})
}

// TestBackendEnsureGroupRequiresExistingBucket proves the
// fail-closed half of bucket provisioning: when the source stream already
// exists, a missing invocation-state bucket is a possible state-loss
// incident and EnsureGroup must refuse to create a fresh one (contrast
// TestBackendEnsureGroupReusesCreatedResources, where Relay creates the
// stream in the same call and may therefore also create the bucket).
func TestBackendEnsureGroupRequiresExistingBucket(t *testing.T) {
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = uniqueName(t, "missing_state")
	})
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	streamCreated := h.streamInfo().Created

	// Given: the stream and consumer exist, the bucket does not.
	// When: the backend binds its startup resources.
	err := h.backend.EnsureGroup(ctx)
	if err == nil {
		t.Fatal("EnsureGroup = nil error, want a missing-bucket failure")
	}
	// Then: binding fails closed, creates no bucket, and leaves the
	// existing stream untouched.
	for _, want := range []string{
		h.config.KVBucket, "missing for an existing stream",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want it to contain %q", err, want)
		}
	}
	if _, err := h.admin.js.KeyValue(ctx, h.config.KVBucket); !errors.Is(
		err, jetstream.ErrBucketNotFound) {
		t.Fatalf(
			"bucket lookup after the failed EnsureGroup = %v, want "+
				"ErrBucketNotFound: nothing may be created", err)
	}
	if got := h.streamInfo().Created; !got.Equal(streamCreated) {
		t.Fatalf("existing stream recreated by the failed EnsureGroup: %v, want %v",
			got, streamCreated)
	}
}

// TestBackendEnsureGroupReusesCreatedResources proves resources created by a
// first EnsureGroup are bound, not recreated, by later calls on the same
// backend and by a restarted backend: every creation instant stays fixed.
func TestBackendEnsureGroupReusesCreatedResources(t *testing.T) {
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = uniqueName(t, "created_state")
	})
	cleanupCreatedBucket(t, h)
	deleteProvisionedStream(t, h)

	// Given: no stream, consumer, or bucket exists under the configured names.
	// When: the backend provisions them and binds them again, first on the
	// same backend and then on a restarted one.
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	h.ensureGroup()
	if err := h.backend.BindInvocationState(ctx); err != nil {
		t.Fatalf("BindInvocationState: %v", err)
	}
	streamCreated := h.streamInfo().Created
	consumerCreated := h.consumerInfo().Created
	bucketCreated := kvBackingStreamCreated(t, h.admin, h.config.KVBucket)

	h.ensureGroup()
	restarted := h.restart()
	if err := restarted.EnsureGroup(ctx); err != nil {
		t.Fatalf("restarted EnsureGroup: %v", err)
	}
	if err := restarted.BindInvocationState(ctx); err != nil {
		t.Fatalf("restarted BindInvocationState: %v", err)
	}

	// Then: the second bindings reused the resources the first call created.
	if got := h.streamInfo().Created; !got.Equal(streamCreated) {
		t.Fatalf("stream recreated on reuse: created %v, want %v",
			got, streamCreated)
	}
	if got := h.consumerInfo().Created; !got.Equal(consumerCreated) {
		t.Fatalf("consumer recreated on reuse: created %v, want %v",
			got, consumerCreated)
	}
	if got := kvBackingStreamCreated(t, h.admin, h.config.KVBucket); !got.Equal(bucketCreated) {
		t.Fatalf("bucket recreated on reuse: created %v, want %v",
			got, bucketCreated)
	}
}

// TestBackendEnsureGroupCreatesAllMissingResources proves the worker's
// startup binding provisions the stream, durable consumer, and
// invocation-state bucket when none exist, with the safe defaults the
// transport contract requires, and that the created resources carry traffic.
func TestBackendEnsureGroupCreatesAllMissingResources(t *testing.T) {
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = uniqueName(t, "created_state")
	})
	cleanupCreatedBucket(t, h)
	deleteProvisionedStream(t, h)

	core, err := brokernats.Open(h.config, h.log)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = core.Close() })
	backend := core

	// Given: no configured resource exists.
	// When: the worker adapter binds its startup resources.
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if err := backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	// Then: the stream carries the safe create defaults.
	stream := h.streamInfo().Config
	if stream.Retention != jetstream.WorkQueuePolicy ||
		stream.Storage != jetstream.FileStorage ||
		stream.MaxMsgs != -1 ||
		stream.MaxBytes != -1 ||
		stream.MaxAge != 0 ||
		stream.MaxMsgsPerSubject != -1 ||
		stream.Discard != jetstream.DiscardNew ||
		stream.Duplicates != h.config.DuplicateWindow {
		t.Fatalf("created stream config = %+v, want safe defaults", stream)
	}
	if len(stream.Subjects) != 1 || stream.Subjects[0] != h.subject {
		t.Fatalf("created stream subjects = %v, want [%s]",
			stream.Subjects, h.subject)
	}

	// Then: the durable consumer carries the safe create defaults.
	consumer := h.consumerInfo().Config
	if consumer.AckPolicy != jetstream.AckExplicitPolicy ||
		consumer.AckWait != h.config.AckWait ||
		consumer.MaxDeliver != -1 ||
		consumer.MaxAckPending != brokernats.DefaultMaxAckPending ||
		consumer.FilterSubject != h.subject ||
		consumer.DeliverPolicy != jetstream.DeliverAllPolicy {
		t.Fatalf("created consumer config = %+v, want safe defaults", consumer)
	}

	// Then: the invocation-state bucket exists with durable defaults.
	kv, err := h.admin.js.KeyValue(ctx, h.config.KVBucket)
	if err != nil {
		t.Fatalf("created bucket lookup: %v", err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatalf("created bucket status: %v", err)
	}
	if status.Bucket() != h.config.KVBucket ||
		status.TTL() != 0 ||
		status.History() != int64(brokernats.DefaultKVHistory) ||
		status.Config().Storage != jetstream.FileStorage {
		t.Fatalf("created bucket status = bucket %q ttl %s history %d storage %s, "+
			"want file storage, no TTL, one retained revision",
			status.Bucket(), status.TTL(), status.History(),
			status.Config().Storage)
	}

	// Then: the created resources deliver a published message.
	h.ensureGroup()
	h.publish(`{"provisioned":true}`)
	messages, err := newTransportConsumer(
		t, h.backend, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(),
		}).Acquire(ctx, 1)
	if err != nil || len(messages) != 1 {
		t.Fatalf("Acquire on created resources = %d messages, %v",
			len(messages), err)
	}
	if string(messages[0].Payload) != `{"provisioned":true}` {
		t.Fatalf("acquired payload = %s, want the published message",
			messages[0].Payload)
	}
}

// TestBackendConcurrentEnsureGroupCreatesMissingResources proves
// concurrent first-time provisioning by several worker backends converges on
// one stream, consumer, and bucket generation: every caller succeeds and no
// loser recreates what a winner created.
func TestBackendConcurrentEnsureGroupCreatesMissingResources(t *testing.T) {
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = uniqueName(t, "created_state")
	})
	cleanupCreatedBucket(t, h)
	deleteProvisionedStream(t, h)

	const provisioners = 8
	backends := make([]broker.Backend, 0, provisioners)
	for i := range provisioners {
		cfg := h.config
		cfg.NodeID = fmt.Sprintf("%s_%d", h.config.NodeID, i)
		core, err := brokernats.Open(cfg, h.log)
		if err != nil {
			t.Fatalf("Open %d: %v", i, err)
		}
		t.Cleanup(func() { _ = core.Close() })
		backends = append(backends, core)
	}

	// Given: no configured resource exists and every backend is ready to bind.
	// When: all backends provision concurrently from the same barrier.
	start := make(chan struct{})
	errs := make(chan error, provisioners)
	var wg sync.WaitGroup
	for _, backend := range backends {
		wg.Add(1)
		go func(backend broker.Backend) {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(
				context.Background(), operationTimeout)
			defer cancel()
			errs <- backend.EnsureGroup(ctx)
		}(backend)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent EnsureGroup: %v", err)
		}
	}

	// Then: exactly one generation exists, carrying the safe defaults, and a
	// further binding reuses it instead of recreating any resource.
	streamCreated := h.streamInfo().Created
	consumerCreated := h.consumerInfo().Created
	bucketCreated := kvBackingStreamCreated(t, h.admin, h.config.KVBucket)

	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if err := backends[0].EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup after concurrent provisioning: %v", err)
	}
	if got := h.streamInfo().Created; !got.Equal(streamCreated) {
		t.Fatalf("stream recreated after concurrent provisioning: %v, want %v",
			got, streamCreated)
	}
	if got := h.consumerInfo().Created; !got.Equal(consumerCreated) {
		t.Fatalf("consumer recreated after concurrent provisioning: %v, want %v",
			got, consumerCreated)
	}
	if got := kvBackingStreamCreated(t, h.admin, h.config.KVBucket); !got.Equal(bucketCreated) {
		t.Fatalf("bucket recreated after concurrent provisioning: %v, want %v",
			got, bucketCreated)
	}
	stream := h.streamInfo().Config
	if stream.Retention != jetstream.WorkQueuePolicy ||
		stream.Storage != jetstream.FileStorage ||
		stream.MaxMsgs != -1 ||
		stream.Discard != jetstream.DiscardNew {
		t.Fatalf("concurrently created stream config = %+v, want safe defaults",
			stream)
	}
	consumer := h.consumerInfo().Config
	if consumer.AckPolicy != jetstream.AckExplicitPolicy ||
		consumer.MaxDeliver != -1 ||
		consumer.MaxAckPending != brokernats.DefaultMaxAckPending ||
		consumer.FilterSubject != h.subject {
		t.Fatalf("concurrently created consumer config = %+v, want safe defaults",
			consumer)
	}
}

// TestBackendEnsureGroupRefusesStreamBesideExistingBucket proves the
// reverse fail-closed half of provisioning: a surviving bucket beside a
// missing source stream means the source may have been lost while durable
// state lived on, so EnsureGroup must not create a fresh stream beside it.
// Only both-resources-missing permits fresh automatic setup.
func TestBackendEnsureGroupRefusesStreamBesideExistingBucket(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	bucketCreated := kvBackingStreamCreated(t, h.admin, h.config.KVBucket)
	deleteProvisionedStream(t, h)

	// Given: the bucket exists, the source stream does not.
	// When: the backend binds its startup resources.
	err := h.backend.EnsureGroup(ctx)

	// Then: binding fails closed, creates no stream, and leaves the
	// surviving bucket untouched.
	if err == nil {
		t.Fatal("EnsureGroup = nil error, want a missing-stream failure")
	}
	for _, want := range []string{
		h.stream, h.config.KVBucket,
		"refusing to create a source stream beside surviving durable state",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want it to contain %q", err, want)
		}
	}
	if _, err := h.admin.js.Stream(ctx, h.stream); !errors.Is(
		err, jetstream.ErrStreamNotFound) {
		t.Fatalf("stream lookup after the failed EnsureGroup = %v, want "+
			"ErrStreamNotFound: nothing may be created", err)
	}
	if got := kvBackingStreamCreated(t, h.admin, h.config.KVBucket); !got.Equal(bucketCreated) {
		t.Fatalf("surviving bucket recreated by the failed EnsureGroup: %v, want %v",
			got, bucketCreated)
	}
}

// TestBackendAcquireDoesNotRecreateMissingStream proves lazy consumer
// binding only binds resources startup already provisioned: a stream lost
// mid-run fails acquisition closed instead of being replaced under live
// durable state.
func TestBackendAcquireDoesNotRecreateMissingStream(t *testing.T) {
	h := newHarness(t, nil)
	h.ensureGroup()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	deleteProvisionedStream(t, h)

	// Given: startup provisioned everything, then the stream was lost
	// while its bucket survived.
	// When: a fresh consumer tries to acquire.
	consumer := newTransportConsumer(t, h.backend, broker.ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
	if _, err := consumer.Acquire(ctx, 1); err == nil {
		t.Fatal("Acquire = nil error, want a missing-stream failure")
	}

	// Then: no stream was recreated beside the surviving bucket.
	if _, err := h.admin.js.Stream(ctx, h.stream); !errors.Is(
		err, jetstream.ErrStreamNotFound) {
		t.Fatalf("stream lookup after the failed Acquire = %v, want "+
			"ErrStreamNotFound: nothing may be created", err)
	}
}
