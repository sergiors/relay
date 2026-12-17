//go:build e2e && nats && linux

package nats_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/dlq"
	"relay/internal/testutil"
	"relay/internal/worker"
	"relay/tests/testutil/natscluster"
)

// clusterE2ETimeout bounds polling for leader changes and worker
// readiness across a cluster membership change.
const clusterE2ETimeout = 90 * time.Second

func requireClusterE2EControl(t *testing.T) {
	t.Helper()
	if os.Getenv("TEST_NATS_CLUSTER") == "" {
		t.Skip("clustered worker scenarios are opt-in: set " +
			"TEST_NATS_CLUSTER=1 (make ci-local-nats-cluster-e2e) to " +
			"run them; they provision and control a private " +
			"three-server JetStream cluster through Docker")
	}
}

// provisionClusterResources creates an externally provisioned R3
// source stream and invocation-state bucket, leaving the durable
// consumer for the worker to create (recording Relay's persisted
// consumer generation identity, as in the restart scenarios).
func provisionClusterResources(t *testing.T, adm *admin, r *resources) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	var err error
	for attempt := 0; ; attempt++ {
		_, err = adm.js.CreateStream(ctx, jetstream.StreamConfig{
			Name: r.stream, Subjects: []string{r.subject},
			Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
			MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
			Duplicates: brokernats.DefaultDuplicateWindow, Replicas: 3,
		})
		if err == nil || attempt >= 60 {
			break
		}
		if !strings.Contains(err.Error(), "no suitable peers") &&
			!strings.Contains(err.Error(), "peer offline") &&
			!transientStreamStoreError(err) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("provision R3 stream %s: %v", r.stream, err)
	}
	kv, err := adm.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: r.bucket, Storage: jetstream.FileStorage, History: 1,
		Replicas: 3,
	})
	if err != nil {
		t.Fatalf("provision R3 key-value bucket %s: %v", r.bucket, err)
	}
	r.kv = kv
}

func cleanupClusterResources(t *testing.T, cluster *natscluster.Cluster, r *resources) {
	t.Helper()
	t.Cleanup(func() {
		cleanup, err := connectE2EAdmin(cluster.URI())
		if err != nil {
			t.Logf("cluster resources cleanup connect: %v", err)
			return
		}
		defer cleanup.close()
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		if err := cleanup.admin.js.DeleteKeyValue(ctx, r.bucket); err != nil {
			t.Logf("delete key-value bucket %s: %v", r.bucket, err)
		}
		if err := cleanup.admin.js.DeleteStream(ctx, r.stream); err != nil {
			t.Logf("delete stream %s: %v", r.stream, err)
		}
	})
}

func clusterStreamLeader(
	t *testing.T, adm *admin, stream string,
) (string, int, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	resource, err := adm.js.Stream(ctx, stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	info, err := resource.Info(ctx)
	if err != nil {
		t.Fatalf("stream %s info: %v", stream, err)
	}
	return streamInfoLeader(info), info.Config.Replicas, len(infoClusterReplicas(info))
}

func streamInfoLeader(info *jetstream.StreamInfo) string {
	if info == nil || info.Cluster == nil {
		return ""
	}
	return info.Cluster.Leader
}

func infoClusterReplicas(info *jetstream.StreamInfo) []*jetstream.PeerInfo {
	if info == nil || info.Cluster == nil {
		return nil
	}
	return info.Cluster.Replicas
}

// waitClusterLeaderChange polls fresh admin connections until the
// stream reports a leader other than oldLeader.
func waitClusterLeaderChange(
	t *testing.T, cluster *natscluster.Cluster, stream, oldLeader string,
) string {
	t.Helper()
	deadline := time.Now().Add(clusterE2ETimeout)
	for time.Now().Before(deadline) {
		ea, err := connectE2EAdmin(cluster.URI())
		if err == nil {
			ctx, cancel := context.WithTimeout(
				context.Background(), operationTimeout)
			resource, streamErr := ea.admin.js.Stream(ctx, stream)
			var leader string
			if streamErr == nil {
				info, infoErr := resource.Info(ctx)
				if infoErr == nil {
					leader = streamInfoLeader(info)
				}
			}
			cancel()
			ea.close()
			if leader != "" && leader != oldLeader {
				return leader
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("stream leader did not change from %q within %s",
		oldLeader, clusterE2ETimeout)
	return ""
}

func clusterTestApp(t *testing.T, gate *gatedCallback) string {
	t.Helper()
	return writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_BASELINE: %q
  CALLBACK_FIRST: %q
  CALLBACK_FOLLOWUP: %q
events:
  - handler: handler.baseline
    timeout: 2m
    retries: 3
    pattern:
      recordType: [INSERT]
      tableName: [baselines]
  - handler: handler.first
    timeout: 2m
    retries: 3
    pattern:
      recordType: [INSERT]
      tableName: [users]
  - handler: handler.followup
    timeout: 2m
    retries: 3
    pattern:
      recordType: [INSERT]
      tableName: [followups]
`, gate.url+"/baseline", gate.url+"/first", gate.url+"/followup"),
		map[string]string{"handler.js": `async function call(url, event) {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
}
export async function baseline(event) { await call(process.env.CALLBACK_BASELINE, event); }
export async function first(event) { await call(process.env.CALLBACK_FIRST, event); }
export async function followup(event) { await call(process.env.CALLBACK_FOLLOWUP, event); }
`})
}

// TestWorkerNATSClusteredLeaderLossRecovery proves a real worker
// keeps serving through the loss of its stream leader while quorum
// remains on a private three-server cluster.
//
// Given an R3 stream whose baseline event has settled and whose
// second event is held mid-handler, when the leader server stops,
// then the stream elects a new leader, the resource generation and
// durable record are unchanged, the held handler completes and
// settles, and a follow-up event executes normally afterwards.
func TestWorkerNATSClusteredLeaderLossRecovery(t *testing.T) {
	requireWorkerPaths(t)
	requireClusterE2EControl(t)
	cluster := natscluster.New(t)
	t.Setenv("TEST_NATS_URI", cluster.URI())
	conn, err := connectE2EAdmin(cluster.URI())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.close)
	res := &resources{
		stream:  uniqueName(t, "relay_e2e_events"),
		subject: uniqueName(t, "relay_e2e"),
		group:   uniqueName(t, "relay_e2e_workers"),
		bucket:  uniqueName(t, "relay_e2e_state"),
	}
	provisionClusterResources(t, conn.admin, res)
	cleanupClusterResources(t, cluster, res)
	dsn := testutil.NewStateDSN(t)
	gate := newGatedCallback(t)
	appName := clusterTestApp(t, gate)
	baselineID := appName + "/handler.baseline"
	id := appName + "/handler.first"
	followupID := appName + "/handler.followup"
	p := startActualWorkerWithEnv(t, res, dsn,
		uniqueName(t, "e2e_cluster_leader_worker"),
		map[string]string{"NATS_URI": cluster.URI()})
	t.Cleanup(gate.close)
	diag := func(adm *admin, kv jetstream.KeyValue, invocationID string) procDiagContext {
		return procDiagContext{
			adm: adm, res: res, kv: kv, invocationID: invocationID,
			workers: []*actualWorker{p},
		}
	}

	// Normal operation on the healthy R3 cluster.
	// Cluster.Replicas lists the non-leader peers, so R3 reports the
	// leader plus two peers.
	leader, replicas, peers := clusterStreamLeader(t, conn.admin, res.stream)
	if replicas != 3 || peers != 2 || leader == "" {
		t.Fatalf("stream before events: replicas=%d peers=%d leader=%q, "+
			"want 3 replicas, leader + 2 peers, non-empty leader",
			replicas, peers, leader)
	}
	baselineEmail := fmt.Sprintf("cluster-baseline-%d@example.com", time.Now().UnixNano())
	publishPayload(t, conn.admin, res.subject, fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"baselines","newImage":{"email":%q}}`, baselineEmail))
	waitGatedEntry(t, gate, "baseline", baselineEmail, settleTimeout, diag(conn.admin, res.kv, baselineID), p)
	baselineDoc := waitForProcInvocationSettlement(t, res.kv, baselineID, "baseline handler settlement", diag(conn.admin, res.kv, baselineID))
	if !baselineDoc.SettlementAuthorized || len(baselineDoc.AckEvidence) == 0 {
		t.Fatalf("baseline settled without durable evidence: authorized=%v ackEvidenceBytes=%d",
			baselineDoc.SettlementAuthorized, len(baselineDoc.AckEvidence))
	}
	testutil.WaitFor(t, operationTimeout, "the baseline delivery acknowledgment", func() bool {
		return ackPending(t, conn.admin, res) == 0
	})
	requireWorkerAliveReady(t, p)

	// Held event: claimed attempt 1, running, one pending ACK.
	email := publish(t, conn.admin, res.subject)
	waitGatedEntry(t, gate, "first", email, settleTimeout, diag(conn.admin, res.kv, id), p)
	_, before := waitForProcInvocation(t, res.kv, id, "handler claim",
		settleTimeout, func(i procInvocation) bool { return i.Phase == "running" && i.Attempt == 1 },
		diag(conn.admin, res.kv, id))
	if before.Token == "" {
		t.Fatal("running invocation has no claim token")
	}
	beforeKey, beforeRevision, beforeValue := procRecordForInvocation(t, res.kv, id)
	generationBefore, consumerTokenBefore := restartGeneration(t, conn.admin, res)
	if consumerTokenBefore == "" {
		t.Fatal("worker-created consumer carries no persisted generation identity")
	}
	leaderBefore, _, _ := clusterStreamLeader(t, conn.admin, res.stream)
	leaderIndex, ok := cluster.IndexOfName(leaderBefore)
	if !ok || leaderBefore == "" {
		t.Fatalf("stream leader %q does not name a cluster server", leaderBefore)
	}
	if pending := ackPending(t, conn.admin, res); pending != 1 {
		t.Fatalf("ack pending before leader loss = %d, want 1", pending)
	}

	// When: the stream leader stops while quorum remains.
	if err := cluster.Stop(leaderIndex); err != nil {
		t.Fatalf("stop stream leader server %d: %v", leaderIndex, err)
	}
	newLeader := waitClusterLeaderChange(t, cluster, res.stream, leaderBefore)
	if idx, found := cluster.IndexOfName(newLeader); !found || idx == leaderIndex {
		t.Fatalf("new leader = %q, want a surviving server", newLeader)
	}
	if err, finished := p.result(); finished {
		t.Fatalf("worker exited on leader loss: %v\n%s", err, tailString(p.logs.String(), 8192))
	}

	// Then: generation, record, and pending delivery are unchanged,
	// and the surviving worker recovers readiness.
	fresh, err := connectE2EAdmin(cluster.URI())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fresh.close)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	freshKV, err := fresh.admin.js.KeyValue(ctx, res.bucket)
	if err != nil {
		t.Fatalf("rebind invocation-state bucket after leader loss: %v", err)
	}
	res.kv = freshKV
	generationAfter, consumerTokenAfter := restartGeneration(t, fresh.admin, res)
	if generationAfter != generationBefore {
		t.Fatalf("resource generation after leader loss = %s, want %s",
			generationAfter, generationBefore)
	}
	if consumerTokenAfter != consumerTokenBefore {
		t.Fatal("persisted consumer generation identity changed across leader loss")
	}
	afterKey, afterRevision, afterValue := procRecordForInvocation(t, freshKV, id)
	if afterKey != beforeKey || afterRevision != beforeRevision || string(afterValue) != string(beforeValue) {
		t.Fatalf("invocation record after leader loss = {key %q rev %d %d bytes}, want pre-loss {key %q rev %d %d bytes}",
			afterKey, afterRevision, len(afterValue), beforeKey, beforeRevision, len(beforeValue))
	}
	if pending := ackPending(t, fresh.admin, res); pending != 1 {
		t.Fatalf("ack pending after leader loss = %d, want 1", pending)
	}
	waitProcessReady(t, p)
	_, after := waitForProcInvocation(t, freshKV, id, "running invocation after leader loss",
		settleTimeout, func(i procInvocation) bool { return i.Phase == "running" && i.Attempt == 1 },
		diag(fresh.admin, freshKV, id))
	if after.Token != before.Token {
		t.Fatal("running claim token changed across leader loss")
	}

	// The held handler completes and settles under the new leader.
	gate.releaseFirst(1)
	waitForProcInvocationSettlement(t, freshKV, id, "leader-loss handler settlement", diag(fresh.admin, freshKV, id))
	testutil.WaitFor(t, operationTimeout, "the held delivery acknowledgment", func() bool {
		return ackPending(t, fresh.admin, res) == 0
	})

	// New work executes normally after the loss.
	followupEmail := fmt.Sprintf("cluster-followup-%d@example.com", time.Now().UnixNano())
	publishPayload(t, fresh.admin, res.subject, fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"followups","newImage":{"email":%q}}`, followupEmail))
	waitGatedEntry(t, gate, "followup", followupEmail, settleTimeout, diag(fresh.admin, freshKV, followupID), p)
	followupDoc := waitForProcInvocationSettlement(t, freshKV, followupID, "follow-up handler settlement", diag(fresh.admin, freshKV, followupID))
	if !followupDoc.SettlementAuthorized || len(followupDoc.AckEvidence) == 0 {
		t.Fatalf("follow-up settled without durable evidence: authorized=%v ackEvidenceBytes=%d",
			followupDoc.SettlementAuthorized, len(followupDoc.AckEvidence))
	}
	testutil.WaitFor(t, operationTimeout, "the follow-up delivery acknowledgment", func() bool {
		return ackPending(t, fresh.admin, res) == 0
	})
	requireWorkerAliveReady(t, p)
	if counts := gate.countsSnapshot(); counts["baseline"] != 1 || counts["first"] != 1 || counts["followup"] != 1 {
		t.Fatalf("handler executions = counts %v, want baseline=1 first=1 followup=1", counts)
	}
}

// TestWorkerNATSClusteredQuorumLossAndRecovery proves a real worker
// stays alive but unready and unconfirmed while quorum is lost, and
// resumes normally when quorum returns.
//
// Given a settled baseline event, when two of three servers stop,
// then the worker process stays alive but reports not-ready and a
// publication cannot be confirmed. When both servers return, then
// the generation is unchanged, the worker becomes ready again, and
// a new event executes and settles.
func TestWorkerNATSClusteredQuorumLossAndRecovery(t *testing.T) {
	requireWorkerPaths(t)
	requireClusterE2EControl(t)
	cluster := natscluster.New(t)
	t.Setenv("TEST_NATS_URI", cluster.URI())
	conn, err := connectE2EAdmin(cluster.URI())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.close)
	res := &resources{
		stream:  uniqueName(t, "relay_e2e_events"),
		subject: uniqueName(t, "relay_e2e"),
		group:   uniqueName(t, "relay_e2e_workers"),
		bucket:  uniqueName(t, "relay_e2e_state"),
	}
	provisionClusterResources(t, conn.admin, res)
	cleanupClusterResources(t, cluster, res)
	dsn := testutil.NewStateDSN(t)
	gate := newGatedCallback(t)
	appName := clusterTestApp(t, gate)
	baselineID := appName + "/handler.baseline"
	followupID := appName + "/handler.followup"
	p := startActualWorkerWithEnv(t, res, dsn,
		uniqueName(t, "e2e_cluster_quorum_worker"),
		map[string]string{"NATS_URI": cluster.URI()})
	t.Cleanup(gate.close)
	diagBaseline := procDiagContext{adm: conn.admin, res: res, kv: res.kv, invocationID: baselineID, workers: []*actualWorker{p}}

	baselineEmail := fmt.Sprintf("cluster-quorum-%d@example.com", time.Now().UnixNano())
	publishPayload(t, conn.admin, res.subject, fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"baselines","newImage":{"email":%q}}`, baselineEmail))
	waitGatedEntry(t, gate, "baseline", baselineEmail, settleTimeout, diagBaseline, p)
	waitForProcInvocationSettlement(t, res.kv, baselineID, "baseline handler settlement", diagBaseline)
	testutil.WaitFor(t, operationTimeout, "the baseline delivery acknowledgment", func() bool {
		return ackPending(t, conn.admin, res) == 0
	})
	generationBefore, _ := restartGeneration(t, conn.admin, res)
	leaderBefore, _, _ := clusterStreamLeader(t, conn.admin, res.stream)
	leaderIndex, ok := cluster.IndexOfName(leaderBefore)
	if !ok || leaderBefore == "" {
		t.Fatalf("stream leader %q does not name a cluster server", leaderBefore)
	}
	secondIndex := (leaderIndex + 1) % 3
	remainingIndex := 3 - leaderIndex - secondIndex

	// When: quorum is lost.
	if err := cluster.Stop(leaderIndex); err != nil {
		t.Fatalf("stop leader server %d: %v", leaderIndex, err)
	}
	if err := cluster.Stop(secondIndex); err != nil {
		t.Fatalf("stop second server %d: %v", secondIndex, err)
	}

	// Then: the worker stays alive but reports not-ready.
	sawNotReady := false
	deadline := time.Now().Add(clusterE2ETimeout)
	for time.Now().Before(deadline) {
		if err, finished := p.result(); finished {
			t.Fatalf("worker exited during quorum loss: %v\n%s", err, tailString(p.logs.String(), 8192))
		}
		ready, _, checkErr := worker.CheckReady(t.Context(), p.socketPath())
		if !ready && (checkErr == nil || errors.Is(checkErr, worker.ErrNotReady)) {
			sawNotReady = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !sawNotReady {
		t.Fatalf("worker never reported not-ready during quorum loss\n%s",
			tailString(p.logs.String(), 8192))
	}
	// A publication cannot be confirmed without quorum. Probe
	// through a fresh connection to the surviving member, so the
	// failure is quorum loss rather than a dead pre-loss connection
	// to a stopped seed.
	survivor, err := connectE2EAdmin(cluster.ServerURI(remainingIndex))
	if err != nil {
		t.Fatalf("connect to surviving cluster member %d: %v", remainingIndex, err)
	}
	defer survivor.close()
	pubCtx, pubCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer pubCancel()
	if _, err := survivor.admin.js.Publish(pubCtx, res.subject,
		[]byte(`{"recordType":"INSERT","tableName":"followups","newImage":{"email":"blocked@example.com"}}`)); err == nil {
		t.Fatal("publication during quorum loss was confirmed, want failure")
	}

	// When: both servers return.
	for _, index := range []int{leaderIndex, secondIndex} {
		if err := cluster.Start(index); err != nil {
			t.Fatalf("restart server %d: %v", index, err)
		}
	}
	waitProcessReady(t, p)

	// Then: generation is unchanged and new work settles.
	fresh, err := connectE2EAdmin(cluster.URI())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fresh.close)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	freshKV, err := fresh.admin.js.KeyValue(ctx, res.bucket)
	if err != nil {
		t.Fatalf("rebind invocation-state bucket after recovery: %v", err)
	}
	res.kv = freshKV
	if got, _ := restartGeneration(t, fresh.admin, res); got != generationBefore {
		t.Fatalf("resource generation after quorum recovery = %s, want %s",
			got, generationBefore)
	}
	diagFollowup := procDiagContext{adm: fresh.admin, res: res, kv: freshKV, invocationID: followupID, workers: []*actualWorker{p}}
	followupEmail := fmt.Sprintf("cluster-recovered-%d@example.com", time.Now().UnixNano())
	publishPayload(t, fresh.admin, res.subject, fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"followups","newImage":{"email":%q}}`, followupEmail))
	waitGatedEntry(t, gate, "followup", followupEmail, settleTimeout, diagFollowup, p)
	followupDoc := waitForProcInvocationSettlement(t, freshKV, followupID, "recovered handler settlement", diagFollowup)
	if !followupDoc.SettlementAuthorized || len(followupDoc.AckEvidence) == 0 {
		t.Fatalf("recovered delivery settled without durable evidence: authorized=%v ackEvidenceBytes=%d",
			followupDoc.SettlementAuthorized, len(followupDoc.AckEvidence))
	}
	testutil.WaitFor(t, operationTimeout, "the recovered delivery acknowledgment", func() bool {
		return ackPending(t, fresh.admin, res) == 0
	})
	requireWorkerAliveReady(t, p)
	if counts := gate.countsSnapshot(); counts["baseline"] != 1 || counts["followup"] != 1 {
		t.Fatalf("handler executions = counts %v, want baseline=1 followup=1", counts)
	}
}

// TestWorkerNATSClusteredTerminalFailureAndSchedule proves terminal
// DLQ persistence before settlement and schedule execution on a
// healthy R3 cluster through the real worker.
//
// Given a failing handler with no retries and a minutely schedule,
// when the failing event is published, then its DLQ row is
// persisted in PostgreSQL and marked settled only after the source
// acknowledgment. A schedule occurrence executes through the
// production publisher on the same cluster.
func TestWorkerNATSClusteredTerminalFailureAndSchedule(t *testing.T) {
	requireWorkerPaths(t)
	requireClusterE2EControl(t)
	cluster := natscluster.New(t)
	t.Setenv("TEST_NATS_URI", cluster.URI())
	conn, err := connectE2EAdmin(cluster.URI())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.close)
	res := &resources{
		stream:  uniqueName(t, "relay_e2e_events"),
		subject: uniqueName(t, "relay_e2e"),
		group:   uniqueName(t, "relay_e2e_workers"),
		bucket:  uniqueName(t, "relay_e2e_state"),
	}
	provisionClusterResources(t, conn.admin, res)
	cleanupClusterResources(t, cluster, res)
	sink, callbackBase := newCallbackServer(t)
	appName := writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_URL: %q
events:
  - handler: handler.fail
    retries: 0
    pattern:
      recordType: [INSERT]
      tableName: [users]
schedules:
  - name: every-minute
    handler: handler.scheduled
    cron: "* * * * *"
`, callbackBase+"/event"), map[string]string{"handler.js": `export async function fail() {
  throw new Error("intentional terminal failure");
}

export async function scheduled(occurrence) {
  const response = await fetch(process.env.CALLBACK_URL, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: occurrence.scheduled_at }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
}
`})
	dsn := testutil.NewStateDSN(t)
	st := testutil.OpenState(t, dsn)
	p := startActualWorkerWithEnv(t, res, dsn,
		uniqueName(t, "e2e_cluster_dlq_worker"),
		map[string]string{"NATS_URI": cluster.URI()})

	publishPayload(t, conn.admin, res.subject,
		`{"recordType":"INSERT","tableName":"users","newImage":{"email":"failure@example.com"}}`)

	var entry dlq.Entry
	testutil.WaitFor(t, settleTimeout, "the terminal failure to be durably written to PostgreSQL", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		entries, err := st.ListDLQEntries(ctx)
		if err != nil {
			return false
		}
		for _, candidate := range entries {
			if candidate.App == appName && candidate.Handler == "handler.fail" {
				entry = candidate
				return true
			}
		}
		return false
	})
	if entry.ID == "" {
		t.Fatalf("terminal failure was not persisted as a PostgreSQL DLQ row\n%s", tailString(p.logs.String(), 8192))
	}
	testutil.WaitFor(t, operationTimeout, "the DLQ row to be settled after the source acknowledgment", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		got, ok, err := st.GetDLQEntry(ctx, entry.ID)
		if err != nil || !ok || got.SettledAt == "" || ackPending(t, conn.admin, res) != 0 {
			return false
		}
		entry = got
		return true
	})
	if entry.HandlerAttempts != 1 {
		t.Fatalf("handler attempts = %d, want 1", entry.HandlerAttempts)
	}

	// A minutely schedule occurrence executes on the same cluster.
	select {
	case got := <-sink.calls:
		if _, err := time.Parse(time.RFC3339, got.email); err != nil {
			t.Fatalf("schedule callback payload %q is not an RFC3339 scheduled_at: %v", got.email, err)
		}
	case <-time.After(settleTimeout):
		t.Fatalf("scheduled handler did not call back within %s\n%s", settleTimeout, tailString(p.logs.String(), 8192))
	}
	requireWorkerAliveReady(t, p)
	if err := p.stop(); err != nil {
		t.Fatalf("stop worker: %v\n%s", err, tailString(p.logs.String(), 8192))
	}
}
