//go:build integration && nats

package nats_test

// Clustered JetStream reliability scenarios. Each scenario provisions
// its own THREE-server, file-backed JetStream cluster (pinned
// nats:2.11.8-alpine containers on a private network) and controls
// only those servers: stopping a server is a real leader or quorum
// loss against Relay's operational backend, isolated from any
// externally managed deployment such as the Compose NATS service,
// which is neither reachable nor touched. The scenarios are opt-in
// through TEST_NATS_CLUSTER (see requireClusterControl and
// make test-integration-nats-cluster); a selected run requires a
// reachable Docker daemon and fails without it instead of skipping.

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/schedule"
	"relay/internal/testutil"
	"relay/tests/testutil/natscluster"
)

const clusterTimeout = 90 * time.Second

func requireClusterControl(t *testing.T) {
	t.Helper()
	if os.Getenv("TEST_NATS_CLUSTER") == "" {
		t.Skip("clustered scenarios are opt-in: set TEST_NATS_CLUSTER=1 " +
			"(make test-integration-nats-cluster) to run them; they " +
			"provision and control a private three-server JetStream " +
			"cluster through Docker")
	}
}

// newClusterConfig builds one backend scope under the cluster's
// multi-seed URI: unique stream, subject, durable consumer, and
// invocation-state bucket names. The caller decides whether Relay
// creates the resources or they are externally provisioned first.
func newClusterConfig(
	t *testing.T, uri string,
) brokernats.Config {
	t.Helper()
	return brokernats.Config{
		URI:             uri,
		Stream:          uniqueName(t, "relay_events"),
		Subject:         uniqueName(t, "relay.events"),
		Consumer:        uniqueName(t, "relay_workers"),
		KVBucket:        uniqueName(t, "relay_state"),
		NodeID:          uniqueName(t, "node"),
		AckWait:         500 * time.Millisecond,
		FetchWait:       200 * time.Millisecond,
		DuplicateWindow: time.Hour,
	}
}

func openBackendOnCluster(
	t *testing.T, cfg brokernats.Config,
) *brokernats.Backend {
	t.Helper()
	backend, err := brokernats.Open(cfg, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("Open against the cluster: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer cancel()
	if err := backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup against the cluster: %v", err)
	}
	return backend
}

// provisionExternalR3 pre-creates the source stream and the
// invocation-state bucket with three replicas the way an operator
// provisioning externally would, leaving the durable consumer for
// Relay's create-only EnsureGroup path.
func provisionExternalR3(
	t *testing.T, adm *admin, cfg brokernats.Config,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer cancel()
	// A freshly formed cluster accepts R1 placements immediately, but
	// an R3 placement can transiently fail while a peer is still
	// catching up ("no suitable peers for placement, peer offline").
	// Retry within the bound; every other outcome is reported.
	var err error
	for attempt := 0; ; attempt++ {
		_, err = adm.js.CreateStream(ctx, jetstream.StreamConfig{
			Name: cfg.Stream, Subjects: []string{cfg.Subject},
			Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
			MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
			Duplicates: cfg.DuplicateWindow, Replicas: 3,
		})
		if err == nil || attempt >= 60 {
			break
		}
		if !strings.Contains(err.Error(), "no suitable peers") &&
			!strings.Contains(err.Error(), "peer offline") {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("pre-provision R3 stream: %v", err)
	}
	for attempt := 0; ; attempt++ {
		_, err = adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket: cfg.KVBucket, Storage: jetstream.FileStorage, History: 1,
			Replicas: 3,
		})
		if err == nil || attempt >= 60 {
			break
		}
		if !strings.Contains(err.Error(), "no suitable peers") &&
			!strings.Contains(err.Error(), "peer offline") {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("pre-provision R3 invocation-state bucket: %v", err)
	}
}

// tryAdmin opens a throwaway no-reconnect admin connection,
// reporting failure instead of failing the test.
func tryAdmin(uri string) (*admin, *natsio.Conn, bool) {
	conn, err := natsio.Connect(uri,
		natsio.Timeout(2*time.Second), natsio.NoReconnect())
	if err != nil {
		return nil, nil, false
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, nil, false
	}
	return &admin{js: js}, conn, true
}

// tryStreamInfo reads one stream's info through a throwaway
// no-reconnect connection, reporting failure instead of failing the
// test so polling predicates can use it during outages.
func tryStreamInfo(uri, stream string) (*jetstream.StreamInfo, bool) {
	info, ok := tryStreamInfoCtx(uri, stream, 3*time.Second)
	return info, ok
}

func tryStreamInfoCtx(
	uri, stream string, opTimeout time.Duration,
) (*jetstream.StreamInfo, bool) {
	adm, conn, ok := tryAdmin(uri)
	if !ok {
		return nil, false
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	resource, err := adm.js.Stream(ctx, stream)
	if err != nil {
		return nil, false
	}
	info, err := resource.Info(ctx)
	if err != nil {
		return nil, false
	}
	return info, true
}

// tryPublish reports whether one publication is confirmed through
// uri within a short bound. A confirmation requires stream-leader
// quorum; failures and timeouts report false.
func tryPublish(uri, subject string) bool {
	adm, conn, ok := tryAdmin(uri)
	if !ok {
		return false
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := adm.js.Publish(ctx, subject, []byte(`{"quorum-probe":true}`))
	return err == nil
}

// tryConsumerPending reports the durable consumer's pending
// acknowledgment count, or false when the cluster cannot answer.
func tryConsumerPending(uri, stream, group string) (int, bool) {
	adm, conn, ok := tryAdmin(uri)
	if !ok {
		return 0, false
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resource, err := adm.js.Stream(ctx, stream)
	if err != nil {
		return 0, false
	}
	consumer, err := resource.Consumer(ctx, group)
	if err != nil {
		return 0, false
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return 0, false
	}
	return info.NumAckPending, true
}

func clusterLeader(info *jetstream.StreamInfo) string {
	if info == nil || info.Cluster == nil {
		return ""
	}
	return info.Cluster.Leader
}

// waitLeaderChange polls a throwaway admin connection until the
// stream reports a leader other than oldLeader.
func waitLeaderChange(
	t *testing.T, cluster *natscluster.Cluster, stream, oldLeader string,
) string {
	t.Helper()
	leader := ""
	testutil.WaitFor(t, clusterTimeout,
		"the stream cluster to elect a new leader", func() bool {
			info, ok := tryStreamInfo(cluster.URI(), stream)
			if !ok {
				return false
			}
			leader = clusterLeader(info)
			return leader != "" && leader != oldLeader
		})
	return leader
}

// generationOf derives the resource generation through one admin
// connection the way production binding does.
func generationOf(
	t *testing.T, adm *admin, cfg brokernats.Config,
) brokernats.ResourceGeneration {
	t.Helper()
	streamInfo := streamInfoFor(t, adm, cfg.Stream)
	consumerInfo := consumerInfoFor(t, adm, cfg.Stream, cfg.Consumer)
	generation, err := brokernats.NewResourceGenerationFromConsumer(
		streamInfo.Created, consumerInfo)
	if err != nil {
		t.Fatalf("derive resource generation: %v", err)
	}
	return generation
}

// clusterStateRecord reads the scope bucket's single record through
// adm, mirroring the restart suite's snapshot.
func clusterStateRecord(
	t *testing.T, adm *admin, bucket string,
) persistedRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer cancel()
	kv, err := adm.js.KeyValue(ctx, bucket)
	if err != nil {
		t.Fatalf("bind invocation-state bucket %s: %v", bucket, err)
	}
	keys, err := kv.Keys(ctx)
	if err != nil || len(keys) != 1 {
		t.Fatalf("record keys = %v, %v; want exactly one delivery record",
			keys, err)
	}
	entry, err := kv.Get(ctx, keys[0])
	if err != nil {
		t.Fatalf("read record %s: %v", keys[0], err)
	}
	return persistedRecord{
		key:      keys[0],
		revision: entry.Revision(),
		value:    append([]byte(nil), entry.Value()...),
	}
}

// tryGenerationAndRecord reads the resource generation and the
// scope bucket's single record through a throwaway connection,
// reporting false on any transient failure so polling callers can
// retry while a recovered cluster re-forms its leaders.
func tryGenerationAndRecord(
	uri string, cfg brokernats.Config,
) (brokernats.ResourceGeneration, persistedRecord, bool) {
	adm, conn, ok := tryAdmin(uri)
	if !ok {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resource, err := adm.js.Stream(ctx, cfg.Stream)
	if err != nil {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	streamInfo, err := resource.Info(ctx)
	if err != nil {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	consumer, err := resource.Consumer(ctx, cfg.Consumer)
	if err != nil {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	consumerInfo, err := consumer.Info(ctx)
	if err != nil {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	generation, err := brokernats.NewResourceGenerationFromConsumer(
		streamInfo.Created, consumerInfo)
	if err != nil {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	kv, err := adm.js.KeyValue(ctx, cfg.KVBucket)
	if err != nil {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	keys, err := kv.Keys(ctx)
	if err != nil || len(keys) != 1 {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	entry, err := kv.Get(ctx, keys[0])
	if err != nil {
		return brokernats.ResourceGeneration{}, persistedRecord{}, false
	}
	return generation, persistedRecord{
		key:      keys[0],
		revision: entry.Revision(),
		value:    append([]byte(nil), entry.Value()...),
	}, true
}

// acquireWithRetry pulls exactly one delivery, retrying transient
// cluster errors (for example "no responders available" while a
// recovered cluster re-forms its leader) until ctx expires.
func acquireWithRetry(
	t *testing.T, ctx context.Context, backend *brokernats.Backend,
) brokernats.TransportMessage {
	t.Helper()
	consumer := newTransportConsumer(t, backend, broker.ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
	for {
		messages, err := consumer.Acquire(ctx, 1)
		if err == nil && len(messages) == 1 {
			return messages[0]
		}
		if ctx.Err() != nil {
			t.Fatalf("Acquire found no delivery before the deadline: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestClusteredRelayProvisioning pins effective replication for
// Relay-created resources on a fresh three-server cluster and the
// create-only compatibility of externally provisioned R3 resources.
//
// Given an empty cluster, when Relay's EnsureGroup creates the
// stream, durable consumer, and invocation-state bucket, then the
// created stream and bucket carry the effective replica count the
// server assigned (Relay's create definitions set none for the
// stream; the bucket inherits the stream's), the stream is a
// clustered asset with a leader, and a second binding reuses every
// resource without recreating it. Given externally provisioned R3
// stream and bucket instead, when Relay binds them, then the R3
// configuration and creation instants are untouched by the binding.
func TestClusteredRelayProvisioning(t *testing.T) {
	requireClusterControl(t)
	cluster := natscluster.New(t)
	adm := connectAdmin(t, cluster.URI(), "the private cluster")

	// Relay-created scope on the empty cluster.
	cfg := newClusterConfig(t, cluster.URI())
	relayBackend := openBackendOnCluster(t, cfg)

	streamInfo := streamInfoFor(t, adm, cfg.Stream)
	if streamInfo.Config.Replicas != 1 {
		t.Fatalf("Relay-created stream replicas = %d, want the current "+
			"effective default 1: Relay's create definition sets no "+
			"replica count", streamInfo.Config.Replicas)
	}
	if streamInfo.Cluster == nil || streamInfo.Cluster.Leader == "" {
		t.Fatalf("Relay-created stream cluster = %+v, want a clustered "+
			"asset with a leader", streamInfo.Cluster)
	}
	kvInfo := streamInfoFor(t, adm, "KV_"+cfg.KVBucket)
	if kvInfo.Config.Replicas != 1 {
		t.Fatalf("Relay-created bucket backing stream replicas = %d, "+
			"want 1 (inherited from the source stream)",
			kvInfo.Config.Replicas)
	}
	streamCreated := streamInfo.Created
	consumerCreated := consumerInfoFor(
		t, adm, cfg.Stream, cfg.Consumer).Created
	kvCreated := kvInfo.Created

	// Rebinding (same and fresh backend) is create-only: nothing is
	// recreated or modified.
	ctx, cancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer cancel()
	if err := relayBackend.EnsureGroup(ctx); err != nil {
		t.Fatalf("second EnsureGroup on created resources: %v", err)
	}
	rebound := openBackendOnCluster(t, cfg)
	_ = rebound
	if got := streamInfoFor(t, adm, cfg.Stream).Created; !got.Equal(streamCreated) {
		t.Fatalf("stream recreated on rebind: %v, want %v", got, streamCreated)
	}
	if got := consumerInfoFor(t, adm, cfg.Stream, cfg.Consumer).Created; !got.Equal(consumerCreated) {
		t.Fatalf("consumer recreated on rebind: %v, want %v", got, consumerCreated)
	}
	if got := streamInfoFor(t, adm, "KV_"+cfg.KVBucket).Created; !got.Equal(kvCreated) {
		t.Fatalf("bucket recreated on rebind: %v, want %v", got, kvCreated)
	}
	if got := streamInfoFor(t, adm, cfg.Stream).Config.Replicas; got != 1 {
		t.Fatalf("stream replicas after rebind = %d, want 1", got)
	}

	// Externally provisioned R3 scope on the same cluster.
	cfgR3 := newClusterConfig(t, cluster.URI())
	provisionExternalR3(t, adm, cfgR3)
	backendR3 := openBackendOnCluster(t, cfgR3)
	_ = backendR3

	infoR3 := streamInfoFor(t, adm, cfgR3.Stream)
	if infoR3.Config.Replicas != 3 {
		t.Fatalf("externally provisioned stream replicas = %d, want 3",
			infoR3.Config.Replicas)
	}
	// Cluster.Replicas lists the non-leader peers; with the leader
	// that is the full three-server replica set.
	if infoR3.Cluster == nil || infoR3.Cluster.Leader == "" ||
		len(infoR3.Cluster.Replicas) != 2 {
		t.Fatalf("externally provisioned stream cluster = %+v, want a "+
			"leader and two peers", infoR3.Cluster)
	}
	kvR3 := streamInfoFor(t, adm, "KV_"+cfgR3.KVBucket)
	if kvR3.Config.Replicas != 3 {
		t.Fatalf("externally provisioned bucket replicas = %d, want 3",
			kvR3.Config.Replicas)
	}
	streamCreatedR3 := infoR3.Created
	consumerCreatedR3 := consumerInfoFor(
		t, adm, cfgR3.Stream, cfgR3.Consumer).Created
	kvCreatedR3 := kvR3.Created

	reboundR3 := openBackendOnCluster(t, cfgR3)
	_ = reboundR3
	if got := streamInfoFor(t, adm, cfgR3.Stream).Created; !got.Equal(streamCreatedR3) {
		t.Fatalf("R3 stream recreated on bind: %v, want %v",
			got, streamCreatedR3)
	}
	if got := consumerInfoFor(t, adm, cfgR3.Stream, cfgR3.Consumer).Created; !got.Equal(consumerCreatedR3) {
		t.Fatalf("R3 consumer recreated on bind: %v, want %v",
			got, consumerCreatedR3)
	}
	if got := streamInfoFor(t, adm, "KV_"+cfgR3.KVBucket).Created; !got.Equal(kvCreatedR3) {
		t.Fatalf("R3 bucket recreated on bind: %v, want %v",
			got, kvCreatedR3)
	}
	if got := streamInfoFor(t, adm, cfgR3.Stream).Config; got.Replicas != 3 ||
		got.Retention != jetstream.WorkQueuePolicy ||
		got.Storage != jetstream.FileStorage ||
		got.Discard != jetstream.DiscardNew {
		t.Fatalf("R3 stream config after bind = %+v, want the untouched "+
			"externally provisioned R3 WorkQueue/file/DiscardNew config", got)
	}

	// The bound R3 resources carry traffic.
	pubCtx, pubCancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer pubCancel()
	if _, err := adm.js.Publish(pubCtx, cfgR3.Subject,
		[]byte(`{"clustered":true}`)); err != nil {
		t.Fatalf("publish on externally provisioned R3 stream: %v", err)
	}
	messages, err := newTransportConsumer(
		t, backendR3, broker.ConsumerConfig{
			Log: testutil.DiscardLogger(),
		}).Acquire(pubCtx, 1)
	if err != nil || len(messages) != 1 {
		t.Fatalf("Acquire on R3 resources = %d messages, %v",
			len(messages), err)
	}
	if string(messages[0].Payload) != `{"clustered":true}` {
		t.Fatalf("acquired payload = %s, want the published message",
			messages[0].Payload)
	}
}

// TestClusteredLeaderLossPreservesPendingSettlement proves an
// unacknowledged, durably authorized delivery survives the loss of
// its stream leader while quorum remains, and settlement resumes
// under the replacement leader with the same delivery identity.
//
// Given an R3 stream with a claimed, completed, authorized,
// unacknowledged delivery, when the leader server stops, then the
// stream elects a new leader, the resource generation and durable
// record are unchanged, the surviving backend connection recovers,
// and a fresh backend redelivers the same identity and settles it
// with server-confirmed evidence.
func TestClusteredLeaderLossPreservesPendingSettlement(t *testing.T) {
	requireClusterControl(t)
	cluster := natscluster.New(t)
	adm := connectAdmin(t, cluster.URI(), "the private cluster")
	cfg := newClusterConfig(t, cluster.URI())
	provisionExternalR3(t, adm, cfg)
	backend := openBackendOnCluster(t, cfg)
	log := testutil.DiscardLogger()
	const invocationID = "cluster/pending.run"
	marks := &settlementMarkStore{}

	preCtx, preCancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer preCancel()
	seqAck, err := adm.js.Publish(preCtx, cfg.Subject,
		[]byte(`{"pending":true}`))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	message := acquireFromBackend(t, preCtx, backend)
	if message.Identity.Sequence != seqAck.Sequence {
		t.Fatalf("acquired sequence = %d, want %d",
			message.Identity.Sequence, seqAck.Sequence)
	}
	state, err := backend.InvocationState(preCtx, message, log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart(
		invocationID, resilienceHorizon)
	requireClaimStart(t, "TryStart before leader loss", started, claim, wait, err)
	if !state.MarkComplete(invocationID, claim) {
		t.Fatal("MarkComplete refused the confirmed claim")
	}
	authorized, err := backend.AuthorizeSettlement(preCtx, message, log, marks, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want durable authorization",
			authorized, err)
	}
	if pending := consumerInfoFor(
		t, adm, cfg.Stream, cfg.Consumer).NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d, want 1 before leader loss", pending)
	}
	recordBefore := clusterStateRecord(t, adm, cfg.KVBucket)
	generationBefore := message.Identity.Generation
	leaderBefore := clusterLeader(streamInfoFor(t, adm, cfg.Stream))
	leaderIndex, ok := cluster.IndexOfName(leaderBefore)
	if !ok || leaderBefore == "" {
		t.Fatalf("stream leader %q does not name a cluster server", leaderBefore)
	}

	// When: the stream leader stops while quorum remains.
	if err := cluster.Stop(leaderIndex); err != nil {
		t.Fatalf("stop stream leader server %d: %v", leaderIndex, err)
	}
	newLeader := waitLeaderChange(t, cluster, cfg.Stream, leaderBefore)
	if idx, found := cluster.IndexOfName(newLeader); !found || idx == leaderIndex {
		t.Fatalf("new leader = %q (index %d, found %v), want a surviving server",
			newLeader, idx, found)
	}

	// Then: generation and durable record are unchanged, and the
	// surviving backend connection recovers.
	postAdm := connectAdmin(t, cluster.URI(), "the private cluster")
	if got := generationOf(t, postAdm, cfg); got != generationBefore {
		t.Fatalf("resource generation after leader loss = %s, want %s",
			got, generationBefore)
	}
	requireSameRecord(t, recordBefore, clusterStateRecord(t, postAdm, cfg.KVBucket))
	testutil.WaitFor(t, clusterTimeout,
		"the surviving backend connection to recover and read the "+
			"completed invocation state", func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			survived, err := backend.InvocationState(ctx,
				brokernats.TransportMessage{Identity: message.Identity}, log)
			return err == nil && survived.IsComplete(invocationID)
		})

	postCtx, postCancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer postCancel()
	fresh := openBackendOnCluster(t, cfg)
	redelivered := acquireFromBackend(t, postCtx, fresh)
	if redelivered.Identity != message.Identity {
		t.Fatalf("redelivered identity = %s, want the pre-loss identity %s",
			redelivered.Identity, message.Identity)
	}
	if redelivered.DeliveryAttempt < 2 {
		t.Fatalf("delivery attempt = %d, want >= 2 after leader loss",
			redelivered.DeliveryAttempt)
	}
	settled, err := fresh.SettleDelivery(postCtx, redelivered, marks)
	if err != nil || !settled.Acknowledged {
		t.Fatalf("SettleDelivery = (%+v, %v), want a confirmed acknowledgment",
			settled, err)
	}
	if settled.Proof != brokernats.SettlementProofDoubleAck {
		t.Fatalf("settlement proof = %q, want %q",
			settled.Proof, brokernats.SettlementProofDoubleAck)
	}
	testutil.WaitFor(t, clusterTimeout, "the pending set to drain", func() bool {
		pending, ok := tryConsumerPending(
			cluster.URI(), cfg.Stream, cfg.Consumer)
		return ok && pending == 0
	})
	disposition, err := fresh.NewDeliveryInspector().Inspect(
		postCtx, cfg.Stream, cfg.Consumer, message.Identity.String())
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect after resumed settlement = (%q, %v), want Settled",
			disposition, err)
	}
}

// TestClusteredClaimFencingAndScheduleDedupSurviveLeaderLoss proves
// durable claim fencing with attempt accounting and the schedule
// publish-if-new contract survive leader loss with quorum intact.
//
// Given a live claim, an expiring claim, and one stored schedule
// occurrence, when the stream leader stops, then a fresh backend's
// republish of the occurrence is suppressed as a duplicate, the live
// claim still refuses with attempt one and a positive wait, and the
// expired claim continues at attempt two.
func TestClusteredClaimFencingAndScheduleDedupSurviveLeaderLoss(t *testing.T) {
	requireClusterControl(t)
	cluster := natscluster.New(t)
	adm := connectAdmin(t, cluster.URI(), "the private cluster")
	cfg := newClusterConfig(t, cluster.URI())
	provisionExternalR3(t, adm, cfg)
	backend := openBackendOnCluster(t, cfg)
	log := testutil.DiscardLogger()
	const (
		liveClaimID    = "cluster/claim_live.run"
		expiredClaimID = "cluster/claim_expired.run"
	)
	occurrence := schedule.Occurrence{
		App:         "billing",
		Schedule:    "invoices",
		Handler:     "invoice.run",
		ScheduledAt: time.Date(2026, time.July, 1, 0, 0, 0, 0, time.UTC),
	}

	preCtx, preCancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer preCancel()
	published, err := backend.NewPublisher(log, nil).
		PublishOccurrence(preCtx, occurrence)
	if err != nil || !published {
		t.Fatalf("first PublishOccurrence = (%v, %v), want stored",
			published, err)
	}
	seqAck, err := adm.js.Publish(preCtx, cfg.Subject, []byte(`{"claims":true}`))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	identity := brokernats.MessageIdentity{
		Stream: cfg.Stream, Consumer: cfg.Consumer,
		Sequence:   seqAck.Sequence,
		Generation: generationOf(t, adm, cfg),
	}
	state, err := backend.InvocationState(preCtx,
		brokernats.TransportMessage{Identity: identity}, log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart(liveClaimID, resilienceHorizon)
	requireClaimStart(t, "TryStart of the live claim", started, claim, wait, err)
	started, claim, wait, err = state.TryStart(expiredClaimID, time.Millisecond)
	requireClaimStart(t, "TryStart of the expiring claim", started, claim, wait, err)

	leaderBefore := clusterLeader(streamInfoFor(t, adm, cfg.Stream))
	leaderIndex, ok := cluster.IndexOfName(leaderBefore)
	if !ok || leaderBefore == "" {
		t.Fatalf("stream leader %q does not name a cluster server", leaderBefore)
	}
	if err := cluster.Stop(leaderIndex); err != nil {
		t.Fatalf("stop stream leader server %d: %v", leaderIndex, err)
	}
	_ = waitLeaderChange(t, cluster, cfg.Stream, leaderBefore)

	postCtx, postCancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer postCancel()
	fresh := openBackendOnCluster(t, cfg)
	published, err = fresh.NewPublisher(log, nil).
		PublishOccurrence(postCtx, occurrence)
	if err != nil {
		t.Fatalf("republish after leader loss: %v", err)
	}
	if published {
		t.Fatal("the occurrence was stored again after leader loss: the " +
			"duplicate window did not survive")
	}
	postAdm := connectAdmin(t, cluster.URI(), "the private cluster")
	if msgs := streamInfoFor(t, postAdm, cfg.Stream).State.Msgs; msgs != 2 {
		t.Fatalf("stored messages after leader loss = %d, want 2 "+
			"(the occurrence and the claim payload)", msgs)
	}
	survived, err := fresh.InvocationState(postCtx,
		brokernats.TransportMessage{Identity: identity}, log)
	if err != nil {
		t.Fatalf("InvocationState after leader loss: %v", err)
	}
	liveStarted, liveRefused, liveWait, err := survived.TryStart(
		liveClaimID, resilienceHorizon)
	if err != nil || liveStarted || liveRefused.Attempt != 1 || liveWait <= 0 {
		t.Fatalf("TryStart on the live claim after leader loss = "+
			"(started %v, attempt %d, wait %s, err %v), want "+
			"(false, 1, wait > 0)", liveStarted, liveRefused.Attempt, liveWait, err)
	}
	expStarted, expClaim, expWait, err := survived.TryStart(
		expiredClaimID, resilienceHorizon)
	if err != nil || !expStarted || expClaim.Attempt != 2 ||
		expClaim.Token == "" || expWait != 0 {
		t.Fatalf("TryStart on the expired claim after leader loss = "+
			"(started %v, attempt %d, wait %s, err %v), want "+
			"(true, 2, 0s)", expStarted, expClaim.Attempt, expWait, err)
	}
}

// TestClusteredQuorumLossBlocksAndRecoveryResumesSettlement proves
// that losing quorum blocks JetStream work without confirming
// settlement, and that restoring quorum resumes the same delivery
// identity to a confirmed settlement.
//
// Given an authorized, unacknowledged delivery on an R3 stream,
// when two of three servers stop, then stream reads and durable
// state checks fail and inspection cannot prove settlement. When
// both servers return, then the generation and durable record are
// unchanged and a fresh backend redelivers and settles the delivery.
func TestClusteredQuorumLossBlocksAndRecoveryResumesSettlement(t *testing.T) {
	requireClusterControl(t)
	cluster := natscluster.New(t)
	adm := connectAdmin(t, cluster.URI(), "the private cluster")
	cfg := newClusterConfig(t, cluster.URI())
	provisionExternalR3(t, adm, cfg)
	backend := openBackendOnCluster(t, cfg)
	log := testutil.DiscardLogger()
	const invocationID = "cluster/quorum.run"
	marks := &settlementMarkStore{}

	preCtx, preCancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer preCancel()
	if _, err := adm.js.Publish(preCtx, cfg.Subject,
		[]byte(`{"quorum":true}`)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	message := acquireFromBackend(t, preCtx, backend)
	state, err := backend.InvocationState(preCtx, message, log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart(
		invocationID, resilienceHorizon)
	requireClaimStart(t, "TryStart before quorum loss", started, claim, wait, err)
	if !state.MarkComplete(invocationID, claim) {
		t.Fatal("MarkComplete refused the confirmed claim")
	}
	authorized, err := backend.AuthorizeSettlement(preCtx, message, log, marks, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want durable authorization",
			authorized, err)
	}
	recordBefore := clusterStateRecord(t, adm, cfg.KVBucket)
	leaderBefore := clusterLeader(streamInfoFor(t, adm, cfg.Stream))
	leaderIndex, ok := cluster.IndexOfName(leaderBefore)
	if !ok || leaderBefore == "" {
		t.Fatalf("stream leader %q does not name a cluster server", leaderBefore)
	}
	secondIndex := (leaderIndex + 1) % 3
	remainingIndex := 3 - leaderIndex - secondIndex

	// When: quorum is lost (two of three servers stop).
	if err := cluster.Stop(leaderIndex); err != nil {
		t.Fatalf("stop leader server %d: %v", leaderIndex, err)
	}
	if err := cluster.Stop(secondIndex); err != nil {
		t.Fatalf("stop second server %d: %v", secondIndex, err)
	}

	// Then: JetStream reads fail through the surviving member, the
	// surviving backend connection cannot acquire, and inspection
	// cannot prove settlement.
	// A lone surviving member can still answer local reads, so
	// quorum loss is probed with a publication, which requires the
	// stream leader and a quorum to confirm.
	testutil.WaitFor(t, clusterTimeout,
		"JetStream writes to become unavailable without quorum", func() bool {
			return !tryPublish(cluster.ServerURI(remainingIndex), cfg.Subject)
		})
	// Acquisition is leader-routed, so it cannot succeed without
	// quorum. (A durable-state read alone is not proof of the outage:
	// a direct KV get can be served from the surviving replica's
	// local copy.)
	consumer := newTransportConsumer(t, backend, broker.ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
	testutil.WaitFor(t, clusterTimeout,
		"the surviving backend connection to fail acquisition without "+
			"quorum",
		func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := consumer.Acquire(ctx, 1)
			return err != nil
		})
	inspectCtx, inspectCancel := context.WithTimeout(
		context.Background(), 5*time.Second)
	defer inspectCancel()
	disposition, _ := backend.NewDeliveryInspector().Inspect(
		inspectCtx, cfg.Stream, cfg.Consumer, message.Identity.String())
	if disposition == delivery.Settled {
		t.Fatal("inspection proved settlement without quorum and without " +
			"a confirmed acknowledgment")
	}

	// When: both servers return and quorum is restored.
	for _, index := range []int{leaderIndex, secondIndex} {
		if err := cluster.Start(index); err != nil {
			t.Fatalf("restart server %d: %v", index, err)
		}
	}
	testutil.WaitFor(t, clusterTimeout,
		"JetStream reads to recover with quorum restored", func() bool {
			_, ok := tryStreamInfo(cluster.URI(), cfg.Stream)
			return ok
		})

	// Then: generation and record are unchanged, and settlement
	// resumes against the recovered cluster.
	// Generation and record reads can still meet transient
	// reformation errors, so poll until both answer and match the
	// pre-loss snapshot exactly.
	testutil.WaitFor(t, clusterTimeout,
		"the recovered generation and durable record to match the "+
			"pre-loss snapshot", func() bool {
			generation, record, ok := tryGenerationAndRecord(
				cluster.URI(), cfg)
			return ok && generation == message.Identity.Generation &&
				record.key == recordBefore.key &&
				record.revision == recordBefore.revision &&
				bytes.Equal(record.value, recordBefore.value)
		})

	postCtx, postCancel := context.WithTimeout(t.Context(), clusterTimeout)
	defer postCancel()
	// Binding can still meet a transient "system temporarily
	// unavailable" while the reformed cluster re-elects its stream
	// leaders, so retry the fresh bind until it holds.
	var fresh *brokernats.Backend
	testutil.WaitFor(t, clusterTimeout,
		"a fresh backend to bind after quorum recovery", func() bool {
			candidate, err := brokernats.Open(cfg, testutil.DiscardLogger())
			if err != nil {
				return false
			}
			ctx, cancel := context.WithTimeout(
				context.Background(), 10*time.Second)
			err = candidate.EnsureGroup(ctx)
			cancel()
			if err != nil {
				_ = candidate.Close()
				return false
			}
			fresh = candidate
			return true
		})
	t.Cleanup(func() { _ = fresh.Close() })
	redelivered := acquireWithRetry(t, postCtx, fresh)
	if redelivered.Identity != message.Identity {
		t.Fatalf("redelivered identity = %s, want the pre-loss identity %s",
			redelivered.Identity, message.Identity)
	}
	if redelivered.DeliveryAttempt < 2 {
		t.Fatalf("delivery attempt = %d, want >= 2 after quorum recovery",
			redelivered.DeliveryAttempt)
	}
	// Settlement is idempotent and the worker retries it on
	// redelivery; during reformation an attempt can still meet a
	// leader transition, so retry until the acknowledgment confirms.
	var settled brokernats.Settlement
	testutil.WaitFor(t, clusterTimeout,
		"settlement to confirm after quorum recovery", func() bool {
			ctx, cancel := context.WithTimeout(
				context.Background(), 10*time.Second)
			defer cancel()
			result, err := fresh.SettleDelivery(ctx, redelivered, marks)
			if err != nil || !result.Acknowledged {
				return false
			}
			settled = result
			return true
		})
	if settled.Proof != brokernats.SettlementProofDoubleAck {
		t.Fatalf("settlement proof = %q, want %q",
			settled.Proof, brokernats.SettlementProofDoubleAck)
	}
	testutil.WaitFor(t, clusterTimeout, "the pending set to drain", func() bool {
		pending, ok := tryConsumerPending(
			cluster.URI(), cfg.Stream, cfg.Consumer)
		return ok && pending == 0
	})
	disposition, err = fresh.NewDeliveryInspector().Inspect(
		postCtx, cfg.Stream, cfg.Consumer, message.Identity.String())
	if err != nil || disposition != delivery.Settled {
		t.Fatalf("Inspect after recovery settlement = (%q, %v), want Settled",
			disposition, err)
	}
}
