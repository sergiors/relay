//go:build integration && nats

package nats_test

// This file proves persistence across an ACTUAL JetStream server restart.
// Each scenario provisions its own disposable server container with a private
// file-storage volume on the Docker daemon reachable via DOCKER_HOST (the
// nested dockerd inside the CI container), provisions Relay's transport
// through the production EnsureGroup path, stops and starts that container
// over its volume, and then re-observes every resource through fresh clients
// plus one surviving connection. The scenarios control ONLY their own
// container: an externally managed server — such as the compose NATS service
// on the outer daemon — is neither reachable nor touched, and no control of
// it is claimed. The claim is exactly a single server's restart over
// persistent file storage: no cluster, no network partition, no hard-kill
// (the container receives a graceful stop). The pending-delivery/settlement
// scenario runs under both supported source retentions, because they differ
// materially after an acknowledgment: WorkQueue removes the acknowledged
// message while Limits retains it. The scenarios are opt-in through
// TEST_NATS_RESTART (see requireServerRestartControl and
// make test-integration-nats-restart); a selected run requires a reachable
// Docker daemon and fails without it instead of skipping.

import (
	"bytes"
	"context"
	"log/slog"
	"net/netip"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/invocation"
	"relay/internal/schedule"
	"relay/internal/testutil"
)

const (
	// restartServerImage matches the scoped CI Compose server so host and CI
	// runs exercise the same JetStream version.
	restartServerImage = "nats:2.11.8-alpine"
	// restartTimeout bounds every Docker operation, container (re)start, and
	// server readiness wait these scenarios perform.
	restartTimeout = 60 * time.Second
)

// requireServerRestartControl gates the Docker-controlled server scenarios.
// They are opt-in because they need a reachable Docker daemon, which the
// plain NATS transport suite does not require: without the selector the
// scenarios skip, and a selected run never skips on missing infrastructure —
// RequireDocker fails it instead.
func requireServerRestartControl(t *testing.T) {
	t.Helper()
	if os.Getenv("TEST_NATS_RESTART") == "" {
		t.Skip("server-restart scenarios are opt-in: set TEST_NATS_RESTART=1 " +
			"(make test-integration-nats-restart) to run them; they control " +
			"a disposable JetStream server through Docker")
	}
}

// restartServer is one disposable JetStream server the test itself controls:
// a single container whose file storage lives on its own named volume.
// Stopping and starting the container is a real server restart over
// persistent storage, isolated from every shared or compose-managed NATS
// deployment; the volume and container are removed by test cleanup.
type restartServer struct {
	t           *testing.T
	cli         *client.Client
	containerID string
	volume      string
	hostPort    string
	uri         string
}

func newRestartServer(t *testing.T) *restartServer {
	t.Helper()
	cli := testutil.RequireDocker(t)
	testutil.RequireImage(t, cli, restartServerImage)
	ctx, cancel := context.WithTimeout(t.Context(), restartTimeout)
	defer cancel()

	volume := uniqueName(t, "relay_nats_restart_data")
	if _, err := cli.VolumeCreate(ctx, client.VolumeCreateOptions{
		Name:   volume,
		Labels: map[string]string{"relay.test": "nats-restart"},
	}); err != nil {
		t.Fatalf("create persistent volume: %v", err)
	}
	t.Cleanup(func() {
		rc, cc := context.WithTimeout(context.Background(), restartTimeout)
		defer cc()
		if _, err := cli.VolumeRemove(
			rc, volume, client.VolumeRemoveOptions{Force: true},
		); err != nil {
			t.Logf("cleanup: remove volume %s: %v", volume, err)
		}
	})

	// The host port is pinned at create time: a Docker-allocated (empty) port
	// is re-resolved on every container start, which would move the endpoint
	// across the restart these scenarios depend on. A port stolen between the
	// probe and the bind fails the run loudly instead.
	hostPort := strconv.Itoa(testutil.FreePort(t))
	created, err := cli.ContainerCreate(ctx, client.ContainerCreateOptions{
		Config: &container.Config{
			Image:        restartServerImage,
			Cmd:          []string{"--jetstream", "--store_dir", "/data"},
			Labels:       map[string]string{"relay.test": "nats-restart"},
			ExposedPorts: network.PortSet{network.MustParsePort("4222/tcp"): {}},
		},
		HostConfig: &container.HostConfig{
			Mounts: []mount.Mount{{
				Type:   mount.TypeVolume,
				Source: volume,
				Target: "/data",
			}},
			PortBindings: network.PortMap{
				network.MustParsePort("4222/tcp"): []network.PortBinding{{
					HostIP:   netip.MustParseAddr("127.0.0.1"),
					HostPort: hostPort,
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("create server container: %v", err)
	}
	t.Cleanup(func() {
		rc, cc := context.WithTimeout(context.Background(), restartTimeout)
		defer cc()
		_, _ = cli.ContainerRemove(rc, created.ID, client.ContainerRemoveOptions{
			Force: true,
		})
	})
	if _, err := cli.ContainerStart(ctx, created.ID, client.ContainerStartOptions{}); err != nil {
		t.Fatalf("start server container: %v", err)
	}

	uri := "nats://127.0.0.1:" + hostPort
	waitJetStream(t, uri, "the disposable JetStream server to accept clients")

	return &restartServer{
		t:           t,
		cli:         cli,
		containerID: created.ID,
		volume:      volume,
		hostPort:    hostPort,
		uri:         uri,
	}
}

// restart stops and starts the server container: a full process restart over
// the same persistent volume. It fails the test when the replacement process
// does not accept clients or the process start instant did not change, so a
// silently surviving process can never masquerade as a restart.
func (s *restartServer) restart() {
	s.t.Helper()
	before := s.startedAt()
	ctx, cancel := context.WithTimeout(context.Background(), restartTimeout)
	defer cancel()
	stopTimeout := 10
	if _, err := s.cli.ContainerStop(
		ctx, s.containerID, client.ContainerStopOptions{Timeout: &stopTimeout},
	); err != nil {
		s.t.Fatalf("stop server container: %v", err)
	}
	if _, err := s.cli.ContainerStart(
		ctx, s.containerID, client.ContainerStartOptions{},
	); err != nil {
		s.t.Fatalf("start server container: %v", err)
	}
	testutil.WaitFor(s.t, restartTimeout,
		"the restarted server to publish its client port", func() bool {
			return s.publishedPort() != ""
		})
	if got := s.publishedPort(); got != s.hostPort {
		s.t.Fatalf(
			"published client port = %q after restart, want the pinned %q",
			got, s.hostPort)
	}
	waitJetStream(s.t, s.uri, "the restarted JetStream server to accept clients")
	if after := s.startedAt(); after == before {
		s.t.Fatalf(
			"server start instant %q unchanged: the container process did "+
				"not restart", after)
	}
}

// startedAt returns the running container's process start instant.
func (s *restartServer) startedAt() string {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	insp, err := s.cli.ContainerInspect(
		ctx, s.containerID, client.ContainerInspectOptions{})
	if err != nil {
		s.t.Fatalf("inspect server container: %v", err)
	}
	if insp.Container.State == nil || !insp.Container.State.Running {
		s.t.Fatalf(
			"server container state = %+v, want a running process",
			insp.Container.State)
	}
	return insp.Container.State.StartedAt
}

// publishedPort returns the loopback host port bound to the container's client
// port, or "" while no binding exists yet.
func (s *restartServer) publishedPort() string {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	insp, err := s.cli.ContainerInspect(
		ctx, s.containerID, client.ContainerInspectOptions{})
	if err != nil {
		s.t.Fatalf("inspect server container: %v", err)
	}
	if insp.Container.NetworkSettings == nil {
		return ""
	}
	bindings := insp.Container.NetworkSettings.Ports[network.MustParsePort("4222/tcp")]
	if len(bindings) == 0 {
		return ""
	}
	return bindings[0].HostPort
}

// waitJetStream polls until a fresh client connection completes one JetStream
// round trip against uri.
func waitJetStream(t *testing.T, uri, what string) {
	t.Helper()
	testutil.WaitFor(t, restartTimeout, what, func() bool {
		conn, err := natsio.Connect(uri,
			natsio.Name("relay-nats-restart-probe"),
			natsio.Timeout(2*time.Second),
			natsio.NoReconnect())
		if err != nil {
			return false
		}
		defer conn.Close()
		js, err := jetstream.New(conn)
		if err != nil {
			return false
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err = js.AccountInfo(ctx)
		return err == nil
	})
}

// restartFixture pairs the disposable server with one provisioned backend
// scope: a unique stream, subject, durable consumer, and invocation-state
// bucket under the fixture's configured names.
type restartFixture struct {
	t       *testing.T
	server  *restartServer
	adm     *admin
	config  brokernats.Config
	backend *brokernats.Backend
	log     *slog.Logger
}

// newRestartFixture provisions every resource on an empty server through the
// production EnsureGroup path: the fresh-deployment case where Relay itself
// creates the stream (WorkQueue retention, the only retention it creates),
// durable consumer, and invocation-state bucket.
func newRestartFixture(t *testing.T) *restartFixture {
	t.Helper()
	return openRestartFixture(t, nil)
}

// newRestartFixtureWithRetention provisions a stream with the given retention
// plus the invocation-state bucket through the admin connection before
// binding: production never creates a non-WorkQueue stream, but it accepts an
// existing Limits stream untouched, so the operator-provisioned form is
// pre-created here the way the harness fixtures do it. The durable consumer
// is deliberately left missing so the production EnsureGroup path creates it
// — recording Relay's durable consumer generation identity — beside the
// existing stream, exercising the fixed generation derivation under every
// retention.
func newRestartFixtureWithRetention(
	t *testing.T, retention jetstream.RetentionPolicy,
) *restartFixture {
	t.Helper()
	return openRestartFixture(t, &retention)
}

// openRestartFixture builds the fixture. A nil preProvision selects the
// empty-server fresh-deployment path; otherwise the stream and bucket are
// created by the test before EnsureGroup validates them, binds the bucket,
// and creates the missing durable consumer.
func openRestartFixture(
	t *testing.T, preProvision *jetstream.RetentionPolicy,
) *restartFixture {
	t.Helper()
	requireServerRestartControl(t)
	server := newRestartServer(t)
	cfg := brokernats.Config{
		URI:             server.uri,
		Stream:          uniqueName(t, "relay_events"),
		Subject:         uniqueName(t, "relay.events"),
		Consumer:        uniqueName(t, "relay_workers"),
		KVBucket:        uniqueName(t, "relay_state"),
		NodeID:          uniqueName(t, "node"),
		AckWait:         500 * time.Millisecond,
		FetchWait:       200 * time.Millisecond,
		DuplicateWindow: time.Hour,
	}
	log := testutil.DiscardLogger()
	adm := connectAdmin(t, server.uri, "the disposable restart server")

	if preProvision != nil {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		if _, err := adm.js.CreateStream(ctx, jetstream.StreamConfig{
			Name: cfg.Stream, Subjects: []string{cfg.Subject},
			Retention: *preProvision, Storage: jetstream.FileStorage,
			MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
			Duplicates: cfg.DuplicateWindow,
		}); err != nil {
			t.Fatalf("pre-provision stream: %v", err)
		}
		if _, err := adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket: cfg.KVBucket, Storage: jetstream.FileStorage, History: 1,
		}); err != nil {
			t.Fatalf("pre-provision invocation-state bucket: %v", err)
		}
	}

	backend, err := brokernats.Open(cfg, log)
	if err != nil {
		t.Fatalf("Open against the disposable server: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	if err := backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup provisioning on an empty server: %v", err)
	}
	return &restartFixture{
		t:       t,
		server:  server,
		adm:     adm,
		config:  cfg,
		backend: backend,
		log:     log,
	}
}

// freshAdmin opens a new admin connection to the (possibly restarted) server.
// Admin connections do not reconnect, so every post-restart observation goes
// through a connection opened after the restart.
func (f *restartFixture) freshAdmin() *admin {
	f.t.Helper()
	return connectAdmin(f.t, f.server.uri, "the disposable restart server")
}

// openBackend binds a NEW backend over the configured resources, standing in
// for a worker process that starts after the restart.
func (f *restartFixture) openBackend() *brokernats.Backend {
	f.t.Helper()
	backend, err := brokernats.Open(f.config, f.log)
	if err != nil {
		f.t.Fatalf("reopen backend: %v", err)
	}
	f.t.Cleanup(func() { _ = backend.Close() })
	ctx, cancel := context.WithTimeout(f.t.Context(), operationTimeout)
	defer cancel()
	if err := backend.EnsureGroup(ctx); err != nil {
		f.t.Fatalf("EnsureGroup rebinding persisted resources: %v", err)
	}
	return backend
}

// publish stores one source message and returns its stream sequence.
func (f *restartFixture) publish(adm *admin, payload string) uint64 {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), operationTimeout)
	defer cancel()
	ack, err := adm.js.Publish(ctx, f.config.Subject, []byte(payload))
	if err != nil {
		f.t.Fatalf("publish: %v", err)
	}
	return ack.Sequence
}

// identity scopes one stream sequence to the fixture resources and the
// generation the given admin connection observes.
func (f *restartFixture) identity(
	adm *admin, sequence uint64,
) brokernats.MessageIdentity {
	f.t.Helper()
	return brokernats.MessageIdentity{
		Stream:     f.config.Stream,
		Consumer:   f.config.Consumer,
		Sequence:   sequence,
		Generation: f.generation(adm),
	}
}

// generation derives the resource generation the way production binding
// does: the source stream's creation timestamp plus Relay's durable consumer
// identity recorded in the consumer's metadata. The raw consumer creation
// timestamp is deliberately not consulted — nats-server legitimately
// rewrites it when it persists a consumer across a restart.
func (f *restartFixture) generation(adm *admin) brokernats.ResourceGeneration {
	f.t.Helper()
	streamInfo := streamInfoFor(f.t, adm, f.config.Stream)
	consumerInfo := consumerInfoFor(f.t, adm, f.config.Stream, f.config.Consumer)
	generation, err := brokernats.NewResourceGenerationFromConsumer(
		streamInfo.Created, consumerInfo)
	if err != nil {
		f.t.Fatalf("derive resource generation: %v", err)
	}
	return generation
}

// persistedRecord is the invocation-state bucket's single record at one point
// in time: its key, durable revision, and bytes.
type persistedRecord struct {
	key      string
	revision uint64
	value    []byte
}

// stateRecord reads the fixture bucket's one record through adm.
func (f *restartFixture) stateRecord(adm *admin) persistedRecord {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), operationTimeout)
	defer cancel()
	kv, err := adm.js.KeyValue(ctx, f.config.KVBucket)
	if err != nil {
		f.t.Fatalf("bind invocation-state bucket %s: %v", f.config.KVBucket, err)
	}
	keys, err := kv.Keys(ctx)
	if err != nil || len(keys) != 1 {
		f.t.Fatalf("record keys = %v, %v; want exactly one delivery record",
			keys, err)
	}
	entry, err := kv.Get(ctx, keys[0])
	if err != nil {
		f.t.Fatalf("read record %s: %v", keys[0], err)
	}
	return persistedRecord{
		key:      keys[0],
		revision: entry.Revision(),
		value:    append([]byte(nil), entry.Value()...),
	}
}

func streamInfoFor(
	t *testing.T, adm *admin, stream string,
) *jetstream.StreamInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	resource, err := adm.js.Stream(ctx, stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	info, err := resource.Info(ctx)
	if err != nil {
		t.Fatalf("stream info %s: %v", stream, err)
	}
	return info
}

func consumerInfoFor(
	t *testing.T, adm *admin, stream, group string,
) *jetstream.ConsumerInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	resource, err := adm.js.Stream(ctx, stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	consumer, err := resource.Consumer(ctx, group)
	if err != nil {
		t.Fatalf("consumer %s: %v", group, err)
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info %s: %v", group, err)
	}
	return info
}

// acquireFromBackend pulls exactly one delivery through backend's durable
// consumer, retrying empty pulls until ctx expires: a redelivery whose ACK
// window has not yet elapsed may need one more window to become eligible.
func acquireFromBackend(
	t *testing.T, ctx context.Context, backend *brokernats.Backend,
) brokernats.TransportMessage {
	t.Helper()
	consumer := newTransportConsumer(t, backend, broker.ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
	for {
		messages, err := consumer.Acquire(ctx, 1)
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		if len(messages) == 1 {
			return messages[0]
		}
		if ctx.Err() != nil {
			t.Fatal("Acquire found no delivery before the deadline")
		}
	}
}

func requireSameRecord(t *testing.T, before, after persistedRecord) {
	t.Helper()
	if after.key != before.key || after.revision != before.revision ||
		!bytes.Equal(after.value, before.value) {
		t.Fatalf(
			"invocation-state record after restart = {key %q rev %d %d "+
				"bytes}, want the pre-restart {key %q rev %d %d bytes}",
			after.key, after.revision, len(after.value),
			before.key, before.revision, len(before.value))
	}
}

// requireClaimStart pins one admitted claim outcome.
func requireClaimStart(
	t *testing.T, what string,
	started bool, claim invocation.Claim, wait time.Duration, err error,
) {
	t.Helper()
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" ||
		wait != 0 {
		t.Fatalf(
			"%s = (started %v, attempt %d, wait %s, err %v), want a fresh "+
				"attempt-1 claim with no wait",
			what, started, claim.Attempt, wait, err)
	}
}

// TestJetStreamServerRestartPreservesResourcesGenerationAndCompletedState
// proves the provisioned transport reloads from persistent storage after a
// real server restart.
//
// Given a fresh EnsureGroup deployment with one stored source message and a
// completed invocation record, when the server process stops and starts again
// over its own volume, then fresh clients observe the same stream creation
// metadata and durable consumer identity (one resource generation), the
// stored payload is still readable, the durable record keeps its key,
// revision, and bytes, and a backend bound after the restart accepts the
// pre-restart delivery identity, still reads the invocation as terminal, and
// refuses a new claim.
//
// The stream's creation metadata is asserted directly; the consumer half is
// asserted through the durable generation derivation instead of the raw
// consumer creation timestamp, which nats-server legitimately rewrites when
// it persists the consumer — every consumer here is created by the
// production EnsureGroup path and carries Relay's durable identity, so the
// derived generation must not move. A mismatch on either half stops the run
// before any identity-dependent step (fresh bind accepting the pre-restart
// identity, the completed-state rebind, the claim refusal) executes.
func TestJetStreamServerRestartPreservesResourcesGenerationAndCompletedState(
	t *testing.T,
) {
	f := newRestartFixture(t)
	const invocationID = "restart/complete.run"

	// Given: one stored source message and a completed invocation record.
	preCtx, preCancel := context.WithTimeout(t.Context(), operationTimeout)
	defer preCancel()
	streamCreatedBefore := streamInfoFor(t, f.adm, f.config.Stream).Created
	generationBefore := f.generation(f.adm)
	if generationBefore == (brokernats.ResourceGeneration{}) {
		t.Fatal("pre-restart resource generation is unknown: the fixture's " +
			"resources carry no observable identity")
	}
	payload := `{"server":"restart"}`
	seq := f.publish(f.adm, payload)
	identity := f.identity(f.adm, seq)
	state, err := f.backend.InvocationState(
		preCtx, brokernats.TransportMessage{Identity: identity}, f.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart(invocationID, resilienceHorizon)
	requireClaimStart(t, "TryStart before the restart", started, claim, wait, err)
	if !state.MarkComplete(invocationID, claim) {
		t.Fatal("MarkComplete refused the confirmed claim")
	}
	recordBefore := f.stateRecord(f.adm)
	if err := f.backend.Close(); err != nil {
		t.Fatalf("close backend: %v", err)
	}

	// When: the JetStream server process stops and starts over its own
	// persistent volume.
	f.server.restart()

	// Then: fresh clients observe the persisted source and durable state.
	postCtx, postCancel := context.WithTimeout(t.Context(), operationTimeout)
	defer postCancel()
	adm := f.freshAdmin()
	streamInfo := streamInfoFor(t, adm, f.config.Stream)
	if streamInfo.State.Msgs != 1 {
		t.Fatalf(
			"stored source messages = %d, want 1: the unpublished message "+
				"did not survive the restart", streamInfo.State.Msgs)
	}
	resource, err := adm.js.Stream(postCtx, f.config.Stream)
	if err != nil {
		t.Fatalf("stream %s: %v", f.config.Stream, err)
	}
	stored, err := resource.GetMsg(postCtx, seq)
	if err != nil {
		t.Fatalf("stored message %d after restart: %v", seq, err)
	}
	if string(stored.Data) != payload {
		t.Fatalf("stored payload = %q, want %q", stored.Data, payload)
	}
	requireSameRecord(t, recordBefore, f.stateRecord(adm))

	// The persisted stream creation metadata must be identical and the
	// durable-identity-derived generation must not move: nothing was
	// recreated, so any change means the restart did not reload the same
	// resource identity.
	streamCreatedAfter := streamInfo.Created
	if streamCreatedAfter != streamCreatedBefore {
		t.Fatalf(
			"stream creation metadata = %s after restart, want %s: the "+
				"source stream was recreated or its persisted metadata did "+
				"not reload", streamCreatedAfter, streamCreatedBefore)
	}
	generationAfter := f.generation(adm)
	if generationAfter != generationBefore {
		t.Fatalf(
			"resource generation after restart = %s, want %s: the durable "+
				"consumer identity or stream creation metadata did not "+
				"survive the restart unchanged",
			generationAfter, generationBefore)
	}

	// A backend started after the restart rebinds the same generation (its
	// EnsureGroup validates the persisted resources untouched) and recovers
	// the completed state under the pre-restart identity.
	backend := f.openBackend()
	reopened, err := backend.InvocationState(
		postCtx, brokernats.TransportMessage{Identity: identity}, f.log)
	if err != nil {
		// A drifted generation would fail here with ErrResourceReplaced.
		t.Fatalf("InvocationState with the pre-restart identity: %v", err)
	}
	if !reopened.IsComplete(invocationID) || !reopened.IsTerminal(invocationID) {
		t.Fatalf(
			"rebound state observes (complete %v, terminal %v), want both: "+
				"the completed record did not survive the restart",
			reopened.IsComplete(invocationID), reopened.IsTerminal(invocationID))
	}
	started, refused, wait, err := reopened.TryStart(
		invocationID, resilienceHorizon)
	if err != nil || started || refused != (invocation.Claim{}) || wait != 0 {
		t.Fatalf(
			"TryStart after restart = (started %v, claim %+v, wait %s, "+
				"err %v), want the terminal record to refuse a new claim",
			started, refused, wait, err)
	}
}

// TestJetStreamServerRestartPreservesPendingDeliveryAndResumesSettlement
// proves an unacknowledged delivery and its durable settlement authorization
// survive a real server restart, and that settlement resumes against the
// restarted server — under both supported source retentions, which differ
// only after the acknowledgment: WorkQueue removes the acknowledged message
// from the source while Limits retains it.
//
// Given a delivery that was claimed, completed, and durably authorized but
// never acknowledged (the worker died inside the authorization-to-ACK window),
// when the server process stops and starts again over its own volume while
// the backend connection stays open, then an independent fresh view still sees
// exactly one pending acknowledgment, one stored source message, and the same
// durable record; the surviving connection recovers and re-reads the
// completed state; a backend bound after the restart redelivers the same
// message under the identical pre-restart identity; and settlement resumes
// with a server-confirmed acknowledgment that drains the pending set, applies
// the retention policy's post-ACK source count, and makes the inspector report
// Settled from durable evidence.
func TestJetStreamServerRestartPreservesPendingDeliveryAndResumesSettlement(
	t *testing.T,
) {
	for _, tc := range []struct {
		name      string
		retention jetstream.RetentionPolicy
		// wantStoredAfterSettlement is the source message count once the
		// acknowledgment is confirmed: WorkQueue removes acknowledged
		// messages, Limits retains them.
		wantStoredAfterSettlement uint64
	}{
		{"work_queue", jetstream.WorkQueuePolicy, 0},
		{"limits", jetstream.LimitsPolicy, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRestartFixtureWithRetention(t, tc.retention)
			const invocationID = "restart/pending.run"
			marks := &settlementMarkStore{}

			// Given: a claimed, completed, durably authorized,
			// unacknowledged delivery.
			preCtx, preCancel := context.WithTimeout(t.Context(), operationTimeout)
			defer preCancel()
			seq := f.publish(f.adm, `{"pending":true}`)
			message := acquireFromBackend(t, preCtx, f.backend)
			if message.Identity.Sequence != seq {
				t.Fatalf(
					"acquired sequence = %d, want the published delivery %d",
					message.Identity.Sequence, seq)
			}
			if message.DeliveryAttempt != 1 {
				t.Fatalf(
					"delivery attempt = %d, want 1 on the first acquisition",
					message.DeliveryAttempt)
			}
			state, err := f.backend.InvocationState(preCtx, message, f.log)
			if err != nil {
				t.Fatalf("InvocationState: %v", err)
			}
			started, claim, wait, err := state.TryStart(
				invocationID, resilienceHorizon)
			requireClaimStart(t, "TryStart before the restart",
				started, claim, wait, err)
			if !state.MarkComplete(invocationID, claim) {
				t.Fatal("MarkComplete refused the confirmed claim")
			}
			authorized, err := f.backend.AuthorizeSettlement(
				preCtx, message, f.log, marks, nil)
			if err != nil || !authorized {
				t.Fatalf(
					"AuthorizeSettlement = (%v, %v), want durable authorization",
					authorized, err)
			}
			if pending := consumerInfoFor(
				t, f.adm, f.config.Stream, f.config.Consumer,
			).NumAckPending; pending != 1 {
				t.Fatalf("pending acknowledgments = %d, want 1 before the restart",
					pending)
			}
			if msgs := streamInfoFor(t, f.adm, f.config.Stream).State.Msgs; msgs != 1 {
				t.Fatalf("stored source messages = %d, want 1 before the restart",
					msgs)
			}
			disposition, err := f.backend.NewDeliveryInspector().Inspect(
				preCtx, f.config.Stream, f.config.Consumer,
				message.Identity.String())
			if err != nil || disposition != delivery.Unknown {
				t.Fatalf(
					"Inspect before any acknowledgment = (%q, %v), want Unknown",
					disposition, err)
			}
			recordBefore := f.stateRecord(f.adm)

			// When: the server restarts while this backend connection stays
			// open.
			f.server.restart()

			// Then: an independent fresh view sees the pending delivery, the
			// stored source message, and the same durable record.
			postCtx, postCancel := context.WithTimeout(t.Context(), operationTimeout)
			defer postCancel()
			adm := f.freshAdmin()
			if pending := consumerInfoFor(
				t, adm, f.config.Stream, f.config.Consumer,
			).NumAckPending; pending != 1 {
				t.Fatalf(
					"pending acknowledgments after restart = %d, want 1: the "+
						"unacknowledged delivery did not survive", pending)
			}
			if msgs := streamInfoFor(t, adm, f.config.Stream).State.Msgs; msgs != 1 {
				t.Fatalf(
					"stored source messages after restart = %d, want 1: the "+
						"unacknowledged message was not restored", msgs)
			}
			requireSameRecord(t, recordBefore, f.stateRecord(adm))

			// The surviving connection recovers and re-reads the completed
			// state through its own reconnected transport.
			testutil.WaitFor(t, restartTimeout,
				"the surviving backend connection to recover and read the "+
					"completed invocation state", func() bool {
					ctx, cancel := context.WithTimeout(
						context.Background(), 3*time.Second)
					defer cancel()
					state, err := f.backend.InvocationState(
						ctx, brokernats.TransportMessage{Identity: message.Identity},
						f.log)
					return err == nil && state.IsComplete(invocationID)
				})
			if err := f.backend.Close(); err != nil {
				t.Fatalf("close surviving backend: %v", err)
			}

			// A fresh backend rebinds the persisted resources.
			backend := f.openBackend()

			// The pending delivery is redelivered under its original
			// identity: same stream sequence, and the generation must not
			// drift across a restart where nothing was recreated.
			redelivered := acquireFromBackend(t, postCtx, backend)
			if redelivered.Identity.Sequence != message.Identity.Sequence {
				t.Fatalf(
					"redelivered sequence = %d, want the pre-restart sequence %d",
					redelivered.Identity.Sequence, message.Identity.Sequence)
			}
			if redelivered.DeliveryAttempt < 2 {
				t.Fatalf(
					"delivery attempt = %d, want >= 2: the server redelivered "+
						"the same message after the restart",
					redelivered.DeliveryAttempt)
			}
			if redelivered.Identity.Generation != message.Identity.Generation {
				pre, post := message.Identity.Generation,
					redelivered.Identity.Generation
				t.Fatalf(
					"resource generation drifted across the restart although "+
						"nothing was recreated: pre-restart %s (stream "+
						"created %d, consumer created %d) vs redelivery %s "+
						"(stream created %d, consumer created %d); durable "+
						"records keyed by the old generation become "+
						"unreachable",
					pre, pre.StreamCreatedNanos, pre.ConsumerCreatedNanos,
					post, post.StreamCreatedNanos, post.ConsumerCreatedNanos)
			}
			if redelivered.Identity != message.Identity {
				t.Fatalf(
					"redelivered identity = %s, want the pre-restart identity %s",
					redelivered.Identity, message.Identity)
			}

			// Settlement resumes against the restarted server with a
			// confirmed ACK.
			settled, err := backend.SettleDelivery(postCtx, redelivered, marks)
			if err != nil || !settled.Acknowledged {
				t.Fatalf(
					"SettleDelivery = (%+v, %v), want a confirmed acknowledgment",
					settled, err)
			}
			if settled.Proof != brokernats.SettlementProofDoubleAck {
				t.Fatalf("settlement proof = %q, want %q",
					settled.Proof, brokernats.SettlementProofDoubleAck)
			}
			wantStored := tc.wantStoredAfterSettlement
			testutil.WaitFor(t, operationTimeout,
				"the resumed settlement to drain the pending set and apply "+
					"the retention policy's post-ACK source count",
				func() bool {
					return consumerInfoFor(
						t, adm, f.config.Stream, f.config.Consumer,
					).NumAckPending == 0 &&
						streamInfoFor(t, adm, f.config.Stream).State.Msgs == wantStored
				})
			disposition, err = backend.NewDeliveryInspector().Inspect(
				postCtx, f.config.Stream, f.config.Consumer,
				message.Identity.String())
			if err != nil || disposition != delivery.Settled {
				t.Fatalf(
					"Inspect after the resumed settlement = (%q, %v), want Settled",
					disposition, err)
			}
		})
	}
}

// TestJetStreamServerRestartPreservesClaimFencingAndAttemptAccounting proves
// the durable claim record survives a real server restart for the claiming
// process that lives through it: a claim still inside its protection horizon
// keeps fencing new attempts with a strictly positive wait, and a claim whose
// horizon lapsed continues at the persisted attempt counter instead of
// restarting at one.
//
// Given two invocations claimed in one durable record — one protected beyond
// the restart, one whose millisecond horizon lapses during it — when the
// server stops and starts again over its own volume while the backend
// connection stays open, then the surviving connection recovers, the live
// claim still refuses with attempt one and a positive wait, and the expired
// claim is re-admitted as attempt two.
func TestJetStreamServerRestartPreservesClaimFencingAndAttemptAccounting(
	t *testing.T,
) {
	f := newRestartFixture(t)
	const (
		liveClaimID    = "restart/claim_live.run"
		expiredClaimID = "restart/claim_expired.run"
	)

	// Given: two claims in one record, written through the connection that
	// will survive the restart.
	preCtx, preCancel := context.WithTimeout(t.Context(), operationTimeout)
	defer preCancel()
	seq := f.publish(f.adm, `{"claims":true}`)
	identity := f.identity(f.adm, seq)
	state, err := f.backend.InvocationState(
		preCtx, brokernats.TransportMessage{Identity: identity}, f.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	started, claim, wait, err := state.TryStart(liveClaimID, resilienceHorizon)
	requireClaimStart(t, "TryStart of the live claim", started, claim, wait, err)
	started, claim, wait, err = state.TryStart(expiredClaimID, time.Millisecond)
	requireClaimStart(t, "TryStart of the expiring claim",
		started, claim, wait, err)

	// When: the server restarts while the claiming process stays alive.
	f.server.restart()

	// Then: the surviving connection recovers and answers from the durable
	// record. The first successful check IS the recovery signal; failed
	// attempts during the outage report an error and change nothing.
	stateCtx, stateCancel := context.WithTimeout(t.Context(), restartTimeout)
	defer stateCancel()
	survived, err := f.backend.InvocationState(
		stateCtx, brokernats.TransportMessage{Identity: identity}, f.log)
	if err != nil {
		t.Fatalf("InvocationState on the surviving connection: %v", err)
	}
	var (
		liveStarted bool
		liveRefused invocation.Claim
		liveWait    time.Duration
		liveErr     error
	)
	testutil.WaitFor(t, restartTimeout,
		"the surviving connection to recover and answer the live claim check",
		func() bool {
			liveStarted, liveRefused, liveWait, liveErr =
				survived.TryStart(liveClaimID, resilienceHorizon)
			return liveErr == nil
		})
	if liveStarted || liveRefused.Attempt != 1 || liveWait <= 0 {
		t.Fatalf(
			"TryStart on the surviving live claim = (started %v, attempt %d, "+
				"wait %s), want (false, 1, wait > 0): the claim fence did not "+
				"survive the restart",
			liveStarted, liveRefused.Attempt, liveWait)
	}

	expStarted, expClaim, expWait, err := survived.TryStart(
		expiredClaimID, resilienceHorizon)
	if err != nil || !expStarted || expClaim.Attempt != 2 ||
		expClaim.Token == "" || expWait != 0 {
		t.Fatalf(
			"TryStart on the expired claim = (started %v, attempt %d, wait %s, "+
				"err %v), want (true, 2, 0s): attempt accounting must continue "+
				"from the persisted record instead of resetting after the "+
				"restart",
			expStarted, expClaim.Attempt, expWait, err)
	}
}

// TestJetStreamServerRestartPreservesSchedulePublicationDedup proves the
// publish-if-new contract survives a real server restart: an occurrence
// stored before the restart is still recognized as a duplicate afterwards,
// because the duplicate window rebuilds from the stored message inside the
// configured window.
//
// Given a schedule occurrence published through the production publisher
// (its stable occurrence identity as the JetStream message ID), when the
// server stops and starts again over its own volume, then a fresh backend's
// republish of the same occurrence is suppressed as a duplicate and the
// stream still stores exactly one envelope. The claim stays inside the
// configured duplicate window only: a re-publish after the window expires is
// stored again, restart or not.
func TestJetStreamServerRestartPreservesSchedulePublicationDedup(t *testing.T) {
	f := newRestartFixture(t)
	occurrence := schedule.Occurrence{
		App:         "billing",
		Schedule:    "invoices",
		Handler:     "invoice.run",
		ScheduledAt: time.Date(2026, time.July, 1, 0, 0, 0, 0, time.UTC),
	}

	// Given: one stored occurrence envelope.
	preCtx, preCancel := context.WithTimeout(t.Context(), operationTimeout)
	defer preCancel()
	published, err := f.backend.NewPublisher(f.log, nil).
		PublishOccurrence(preCtx, occurrence)
	if err != nil || !published {
		t.Fatalf("first PublishOccurrence = (%v, %v), want a stored occurrence",
			published, err)
	}
	if msgs := streamInfoFor(t, f.adm, f.config.Stream).State.Msgs; msgs != 1 {
		t.Fatalf("stored occurrences before the restart = %d, want 1", msgs)
	}

	// When: the server restarts over its persistent volume.
	f.server.restart()

	// Then: a fresh backend's republish of the same occurrence is a clean
	// duplicate instead of a second stored occurrence.
	postCtx, postCancel := context.WithTimeout(t.Context(), operationTimeout)
	defer postCancel()
	adm := f.freshAdmin()
	fresh := f.openBackend()
	published, err = fresh.NewPublisher(f.log, nil).
		PublishOccurrence(postCtx, occurrence)
	if err != nil {
		t.Fatalf("republish after the restart: %v", err)
	}
	if published {
		t.Fatal(
			"the occurrence was stored again after the restart: the duplicate " +
				"window did not survive")
	}
	if msgs := streamInfoFor(t, adm, f.config.Stream).State.Msgs; msgs != 1 {
		t.Fatalf(
			"stored occurrences after the restart = %d, want 1: a duplicate "+
				"slipped past the persisted window", msgs)
	}
}
