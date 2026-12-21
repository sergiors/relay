//go:build e2e && nats

package nats_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/testutil"
	"relay/internal/worker"
)

// TestWorkerNATSInitializesMissingResources pins the operational startup
// contract for a fresh deployment: with no JetStream resources provisioned,
// the real worker creates the stream, durable consumer, and
// invocation-state bucket itself, serves a real handler delivery over them,
// and a sequential restart reuses the same resources instead of recreating
// them.
func TestWorkerNATSInitializesMissingResources(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := &resources{
		stream:  uniqueName(t, "relay_e2e_fresh"),
		subject: uniqueName(t, "relay_e2e.fresh"),
		group:   uniqueName(t, "relay_e2e_fresh_workers"),
		bucket:  uniqueName(t, "relay_e2e_fresh_state"),
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_ = adm.js.DeleteKeyValue(ctx, res.bucket)
		_ = adm.js.DeleteStream(ctx, res.stream)
	})
	sink, callbackBase := newCallbackServer(t)
	writeApp(t, callbackBase+"/event")

	dsn := testutil.NewStateDSN(t)
	nodeID := uniqueName(t, "e2e_fresh_node")
	env := workerEnv(t, res, dsn, nodeID)

	// Given: no stream, consumer, or bucket exists under the configured names.
	// When: the production worker starts through BROKER=nats.
	proc := startWorker(t, env)
	waitReady(t, proc)

	// Then: startup created every resource with safe defaults.
	created := requireCreatedResources(t, adm, res)

	kv, err := adm.js.KeyValue(t.Context(), res.bucket)
	if err != nil {
		t.Fatalf("lookup worker-created bucket %s: %v", res.bucket, err)
	}
	res.kv = kv
	email := publish(t, adm, res.subject)
	select {
	case got := <-sink.calls:
		if got.tag != "event" || got.email != email {
			t.Fatalf("handler callback tag %q email %q, want tag %q email %q",
				got.tag, got.email, "event", email)
		}
	case <-time.After(settleTimeout):
		t.Fatalf("handler on worker-created resources did not call back\n%s",
			proc.logs.String())
	}
	settled := waitForHandlerSettlement(t, res.kv)
	if !settled.SettlementAuthorized {
		t.Fatalf("delivery on created resources settled without authorization: %+v",
			settled)
	}
	testutil.WaitFor(t, operationTimeout,
		"the created consumer to acknowledge the delivery", func() bool {
			return ackPending(t, adm, res) == 0
		})
	if err := proc.stop(t); err != nil {
		t.Fatalf("first worker.Run returned %v after cancellation\n%s",
			err, proc.logs.String())
	}

	// When: a second worker starts against the same names.
	second := startWorker(t, env)
	waitReady(t, second)

	// Then: it bound the resources the first worker created; nothing was
	// recreated under the same names.
	requireSameCreation(t, adm, res, created)
	if err := second.stop(t); err != nil {
		t.Fatalf("second worker.Run returned %v after cancellation\n%s",
			err, second.logs.String())
	}
}

// TestWorkerNATSRejectsIncompatibleExistingResources pins the other half of
// the startup contract: resources that already exist are validated and never
// modified, so an existing resource Relay cannot use still fails startup
// instead of being created over or reconfigured.
func TestWorkerNATSRejectsIncompatibleExistingResources(t *testing.T) {
	requireWorkerPaths(t)
	adm := requireAdmin(t)

	t.Run("stream does not cover subject", func(t *testing.T) {
		res := &resources{
			stream:  uniqueName(t, "relay_e2e_uncovered"),
			subject: uniqueName(t, "relay_e2e.uncovered"),
			group:   uniqueName(t, "relay_e2e_uncovered_workers"),
			bucket:  uniqueName(t, "relay_e2e_uncovered_state"),
		}
		other := uniqueName(t, "relay_e2e.other")
		createStreamWithSubjects(t, adm, res.stream, other)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
			defer cancel()
			_ = adm.js.DeleteStream(ctx, res.stream)
		})
		err := runWorkerToFailure(t, res)
		requireStartupFailure(t, err, "do not cover")
		requireBucketAbsent(t, adm, res.bucket)
		requireStreamUntouched(t, adm, res,
			jetstream.WorkQueuePolicy, jetstream.FileStorage, []string{other})
	})

	t.Run("unsafe existing stream", func(t *testing.T) {
		res := &resources{
			stream:  uniqueName(t, "relay_e2e_unsafe_stream"),
			subject: uniqueName(t, "relay_e2e.unsafe_stream"),
			group:   uniqueName(t, "relay_e2e_unsafe_stream_workers"),
			bucket:  uniqueName(t, "relay_e2e_unsafe_stream_state"),
		}
		createUnsafeStream(t, adm, res)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
			defer cancel()
			_ = adm.js.DeleteStream(ctx, res.stream)
		})

		// Given: an existing stream that covers the subject but could
		// evict unresolved work (bounded Limits retention, DiscardOld).
		// When: the production worker starts.
		// Then: startup fails closed and leaves the stream untouched.
		err := runWorkerToFailure(t, res)
		requireStartupFailure(t, err, "incompatible")
		requireBucketAbsent(t, adm, res.bucket)
		info := streamInfoOf(t, adm, res.stream)
		if info.Config.Retention != jetstream.LimitsPolicy ||
			info.Config.MaxMsgs != 100 ||
			info.Config.Discard != jetstream.DiscardOld ||
			len(info.Config.Subjects) != 1 || info.Config.Subjects[0] != res.subject {
			t.Fatalf("failed startup modified the existing stream: %+v", info.Config)
		}
	})

	t.Run("existing stream without invocation-state bucket", func(t *testing.T) {
		res := &resources{
			stream:  uniqueName(t, "relay_e2e_missing_kv"),
			subject: uniqueName(t, "relay_e2e.missing_kv"),
			group:   uniqueName(t, "relay_e2e_missing_kv_workers"),
			bucket:  uniqueName(t, "relay_e2e_missing_kv_state"),
		}
		provisionStream(t, adm, res)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
			defer cancel()
			_ = adm.js.DeleteStream(ctx, res.stream)
		})
		before := streamInfoOf(t, adm, res.stream)

		// Given: a safe existing stream and consumer, but no bucket.
		// When: the production worker starts.
		// Then: startup fails closed rather than creating a fresh bucket
		// beside the existing stream (which could mask lost state), and
		// leaves the stream untouched.
		err := runWorkerToFailure(t, res)
		requireStartupFailure(t, err, res.bucket, "missing for an existing stream")
		requireBucketAbsent(t, adm, res.bucket)
		if after := streamInfoOf(t, adm, res.stream); !after.Created.Equal(
			before.Created) {
			t.Fatalf("failed startup replaced the existing stream: created %v, want %v",
				after.Created, before.Created)
		}
	})

	t.Run("incompatible consumer", func(t *testing.T) {
		res := &resources{
			stream:  uniqueName(t, "relay_e2e_badconsumer"),
			subject: uniqueName(t, "relay_e2e.badconsumer"),
			group:   uniqueName(t, "relay_e2e_badconsumer_workers"),
			bucket:  uniqueName(t, "relay_e2e_badconsumer_state"),
		}
		createStreamWithConsumer(t, adm, res, jetstream.ConsumerConfig{
			Durable: res.group, AckPolicy: jetstream.AckExplicitPolicy,
			AckWait: brokernats.DefaultAckWait, MaxDeliver: 1,
			MaxAckPending: brokernats.DefaultMaxAckPending,
			FilterSubject: res.subject,
			ReplayPolicy:  jetstream.ReplayInstantPolicy,
			DeliverPolicy: jetstream.DeliverAllPolicy,
		})
		// A valid bucket must already exist beside the stream so startup
		// reaches consumer validation instead of rejecting the missing
		// bucket first.
		provisionBucket(t, adm, res)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
			defer cancel()
			_ = adm.js.DeleteKeyValue(ctx, res.bucket)
			_ = adm.js.DeleteStream(ctx, res.stream)
		})
		before := creationOf(t, adm, res)

		err := runWorkerToFailure(t, res)
		requireStartupFailure(t, err, "incompatible")
		if after := creationOf(t, adm, res); !after.bucket.Equal(before.bucket) {
			t.Fatalf("failed startup replaced the existing bucket: created %v, want %v",
				after.bucket, before.bucket)
		}
		requireBucketTTL(t, adm, res.bucket, 0)
		if got := consumerConfig(t, adm, res); got.MaxDeliver != 1 {
			t.Fatalf("failed startup modified the existing consumer: %+v", got)
		}
	})

	t.Run("unsafe invocation-state bucket", func(t *testing.T) {
		res := &resources{
			stream:  uniqueName(t, "relay_e2e_unsafe"),
			subject: uniqueName(t, "relay_e2e.unsafe"),
			group:   uniqueName(t, "relay_e2e_unsafe_workers"),
			bucket:  uniqueName(t, "relay_e2e_unsafe_state"),
		}
		provisionStream(t, adm, res)
		createBucketWithTTL(t, adm, res.bucket, time.Hour)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
			defer cancel()
			_ = adm.js.DeleteKeyValue(ctx, res.bucket)
			_ = adm.js.DeleteStream(ctx, res.stream)
		})
		err := runWorkerToFailure(t, res)
		requireStartupFailure(t, err, "key-value bucket", "TTL")
		requireBucketTTL(t, adm, res.bucket, time.Hour)
		requireStreamUntouched(t, adm, res,
			jetstream.WorkQueuePolicy, jetstream.FileStorage,
			[]string{res.subject})
	})
}

// resourceCreation records the server creation instants identifying one
// generation of the worker-managed resources.
type resourceCreation struct {
	stream   time.Time
	consumer time.Time
	bucket   time.Time
}

// requireCreatedResources proves the worker created the stream, durable
// consumer, and invocation-state bucket with safe defaults, and returns
// their creation instants.
func requireCreatedResources(
	t *testing.T, adm *admin, res *resources,
) resourceCreation {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	stream, err := adm.js.Stream(ctx, res.stream)
	if err != nil {
		t.Fatalf("worker did not create stream %s: %v", res.stream, err)
	}
	sinfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("created stream %s info: %v", res.stream, err)
	}
	scfg := sinfo.Config
	if scfg.Retention != jetstream.WorkQueuePolicy ||
		scfg.Storage != jetstream.FileStorage ||
		scfg.MaxMsgs != -1 ||
		scfg.MaxBytes != -1 ||
		scfg.MaxAge != 0 ||
		scfg.MaxMsgsPerSubject != -1 ||
		scfg.Discard != jetstream.DiscardNew ||
		scfg.Duplicates != brokernats.DefaultDuplicateWindow {
		t.Fatalf("created stream config = %+v, want safe defaults", scfg)
	}
	if len(scfg.Subjects) != 1 || scfg.Subjects[0] != res.subject {
		t.Fatalf("created stream subjects = %v, want [%s]",
			scfg.Subjects, res.subject)
	}
	consumer, err := stream.Consumer(ctx, res.group)
	if err != nil {
		t.Fatalf("worker did not create consumer %s: %v", res.group, err)
	}
	cinfo, err := consumer.Info(ctx)
	if err != nil {
		t.Fatalf("created consumer %s info: %v", res.group, err)
	}
	ccfg := cinfo.Config
	if ccfg.AckPolicy != jetstream.AckExplicitPolicy ||
		ccfg.MaxDeliver != -1 ||
		ccfg.MaxAckPending != brokernats.DefaultMaxAckPending ||
		ccfg.FilterSubject != res.subject ||
		ccfg.DeliverPolicy != jetstream.DeliverAllPolicy {
		t.Fatalf("created consumer config = %+v, want safe defaults", ccfg)
	}
	kv, err := adm.js.KeyValue(ctx, res.bucket)
	if err != nil {
		t.Fatalf("worker did not create bucket %s: %v", res.bucket, err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatalf("created bucket %s status: %v", res.bucket, err)
	}
	if status.Bucket() != res.bucket ||
		status.TTL() != 0 ||
		status.History() != int64(brokernats.DefaultKVHistory) ||
		status.Config().Storage != jetstream.FileStorage {
		t.Fatalf("created bucket status = bucket %q ttl %s history %d storage %s, "+
			"want file storage, no TTL, one retained revision",
			status.Bucket(), status.TTL(), status.History(),
			status.Config().Storage)
	}
	return creationOf(t, adm, res)
}

// creationOf reads the current creation instants of the configured resources.
func creationOf(t *testing.T, adm *admin, res *resources) resourceCreation {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	stream, err := adm.js.Stream(ctx, res.stream)
	if err != nil {
		t.Fatalf("stream %s: %v", res.stream, err)
	}
	sinfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream %s info: %v", res.stream, err)
	}
	consumer, err := stream.Consumer(ctx, res.group)
	if err != nil {
		t.Fatalf("consumer %s: %v", res.group, err)
	}
	cinfo, err := consumer.Info(ctx)
	if err != nil {
		t.Fatalf("consumer %s info: %v", res.group, err)
	}
	kvStream, err := adm.js.Stream(ctx, "KV_"+res.bucket)
	if err != nil {
		t.Fatalf("bucket backing stream: %v", err)
	}
	kinfo, err := kvStream.Info(ctx)
	if err != nil {
		t.Fatalf("bucket backing stream info: %v", err)
	}
	return resourceCreation{
		stream: sinfo.Created, consumer: cinfo.Created, bucket: kinfo.Created,
	}
}

// requireSameCreation proves the resources still carry the creation instants
// captured after their first provisioning.
func requireSameCreation(
	t *testing.T, adm *admin, res *resources, want resourceCreation,
) {
	t.Helper()
	got := creationOf(t, adm, res)
	if !got.stream.Equal(want.stream) ||
		!got.consumer.Equal(want.consumer) ||
		!got.bucket.Equal(want.bucket) {
		t.Fatalf("restart recreated resources: got %+v, want %+v", got, want)
	}
}

// runWorkerToFailure invokes the real worker with a complete NATS selection and
// returns its startup failure. Docker is not needed: resource binding fails
// before the runtime manager opens.
func runWorkerToFailure(t *testing.T, res *resources) error {
	t.Helper()
	logs := &testutil.SyncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	nodeID := uniqueName(t, "e2e_fail_node")
	// The worker may create its persistent per-node control network before the
	// startup failure surfaces. Remove it whether or not it exists, exactly as
	// startWorker does, so leaked networks cannot exhaust Docker's address
	// pool across runs.
	t.Cleanup(func() { removeControlNetwork(t, nodeID) })
	for key, value := range workerEnv(t, res, testutil.NewStateDSN(t), nodeID) {
		t.Setenv(key, value)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	err := worker.Run(ctx, logger)
	if err == nil {
		t.Fatalf("worker.Run returned nil for an unusable NATS resource set\n%s", logs.String())
	}
	t.Logf("worker startup failure: %v", err)
	return err
}

func requireStartupFailure(t *testing.T, err error, wants ...string) {
	t.Helper()
	phase, ok := worker.RunPhaseOf(err)
	if !ok || phase != worker.RunPhaseStartup {
		t.Fatalf("RunPhaseOf(%v) = (%q, %v), want (%q, true)", err, phase, ok, worker.RunPhaseStartup)
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("startup error = %q, want it to contain %q", err, want)
		}
	}
}

func createStreamWithSubjects(
	t *testing.T, adm *admin, stream string, subjects ...string,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: stream, Subjects: subjects,
		Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
		MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
		Duplicates: brokernats.DefaultDuplicateWindow,
	}); err != nil {
		t.Fatalf("provision stream %s: %v", stream, err)
	}
}

// createUnsafeStream provisions an existing stream that covers the
// configured subject but is unsafe for Relay to bound: Limits retention
// with a finite message limit and DiscardOld could evict unresolved work.
func createUnsafeStream(t *testing.T, adm *admin, res *resources) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: res.stream, Subjects: []string{res.subject},
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage,
		MaxMsgs: 100, MaxBytes: -1, MaxAge: 0, MaxMsgsPerSubject: -1,
		Discard: jetstream.DiscardOld,
	}); err != nil {
		t.Fatalf("provision unsafe stream %s: %v", res.stream, err)
	}
}

// streamInfoOf reads one stream's current server-reported configuration.
func streamInfoOf(
	t *testing.T, adm *admin, stream string,
) *jetstream.StreamInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	found, err := adm.js.Stream(ctx, stream)
	if err != nil {
		t.Fatalf("stream %s lookup: %v", stream, err)
	}
	info, err := found.Info(ctx)
	if err != nil {
		t.Fatalf("stream %s info: %v", stream, err)
	}
	return info
}

// createStreamWithConsumer provisions a stream carrying exactly the given
// consumer configuration.
func createStreamWithConsumer(
	t *testing.T, adm *admin, res *resources, cfg jetstream.ConsumerConfig,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	stream, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: res.stream, Subjects: []string{res.subject},
		Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
		MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
		Duplicates: brokernats.DefaultDuplicateWindow,
	})
	if err != nil {
		t.Fatalf("provision stream %s: %v", res.stream, err)
	}
	if _, err := stream.CreateConsumer(ctx, cfg); err != nil {
		t.Fatalf("provision consumer %s: %v", res.group, err)
	}
}

func createBucketWithTTL(t *testing.T, adm *admin, bucket string, ttl time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: bucket, Storage: jetstream.FileStorage, History: 1, TTL: ttl,
	}); err != nil {
		t.Fatalf("provision bucket %s: %v", bucket, err)
	}
}

// consumerConfig reads the configured durable consumer's current configuration.
func consumerConfig(t *testing.T, adm *admin, res *resources) jetstream.ConsumerConfig {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	stream, err := adm.js.Stream(ctx, res.stream)
	if err != nil {
		t.Fatalf("stream %s: %v", res.stream, err)
	}
	consumer, err := stream.Consumer(ctx, res.group)
	if err != nil {
		t.Fatalf("consumer %s: %v", res.group, err)
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatalf("consumer %s info: %v", res.group, err)
	}
	return info.Config
}

// requireBucketAbsent proves the failed startup did not create the
// invocation-state bucket.
func requireBucketAbsent(t *testing.T, adm *admin, bucket string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if _, err := adm.js.KeyValue(ctx, bucket); err == nil {
		t.Fatalf("failed startup created key-value bucket %s", bucket)
	} else if !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Fatalf("key-value bucket %s lookup after failed startup: %v", bucket, err)
	}
}

// requireBucketTTL proves the failed startup left the unsafe bucket bound
// exactly as provisioned instead of reconfiguring it.
func requireBucketTTL(
	t *testing.T, adm *admin, bucket string, want time.Duration,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	kv, err := adm.js.KeyValue(ctx, bucket)
	if err != nil {
		t.Fatalf("bucket %s lookup after failed startup: %v", bucket, err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatalf("bucket %s status after failed startup: %v", bucket, err)
	}
	if status.TTL() != want {
		t.Fatalf("bucket %s TTL after failed startup = %s, want %s (untouched)",
			bucket, status.TTL(), want)
	}
}

// requireStreamUntouched proves the failed startup left the stream bound
// exactly as provisioned instead of reconfiguring it.
func requireStreamUntouched(
	t *testing.T, adm *admin, res *resources,
	wantRetention jetstream.RetentionPolicy,
	wantStorage jetstream.StorageType,
	wantSubjects []string,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	found, err := adm.js.Stream(ctx, res.stream)
	if err != nil {
		t.Fatalf("stream %s lookup after failed startup: %v", res.stream, err)
	}
	info := found.CachedInfo()
	if info.Config.Retention != wantRetention || info.Config.Storage != wantStorage {
		t.Fatalf("stream %s after failed startup = retention %s storage %s, want retention %s storage %s",
			res.stream, info.Config.Retention, info.Config.Storage, wantRetention, wantStorage)
	}
	if len(info.Config.Subjects) != len(wantSubjects) {
		t.Fatalf("stream %s subjects after failed startup = %v, want %v",
			res.stream, info.Config.Subjects, wantSubjects)
	}
	for i, want := range wantSubjects {
		if info.Config.Subjects[i] != want {
			t.Fatalf("stream %s subjects after failed startup = %v, want %v",
				res.stream, info.Config.Subjects, wantSubjects)
		}
	}
}
