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

// clusterStreamLeaderReady reports whether native stream cluster
// state shows a leader naming a live cluster server with every
// listed peer synchronized: the stream reports leader plus two
// peers for R3, and each peer must be current, online, and
// lag-free. The observation describes the last seen state for
// timeout diagnostics.
func clusterStreamLeaderReady(
	cluster *natscluster.Cluster, info *jetstream.StreamInfo,
) (string, bool, string) {
	if info == nil || info.Cluster == nil {
		return "", false, "stream info has no cluster state"
	}
	leader := streamInfoLeader(info)
	peers := infoClusterReplicas(info)
	observation := fmt.Sprintf("leader=%q replicas=%d peers=%d",
		leader, info.Config.Replicas, len(peers))
	if leader == "" {
		return "", false, observation
	}
	if _, ok := cluster.IndexOfName(leader); !ok {
		return "", false, observation + ": leader names no cluster server"
	}
	if info.Config.Replicas != 3 || len(peers) != 2 {
		return "", false, observation
	}
	for _, peer := range peers {
		observation += fmt.Sprintf(" peer=%s current=%v offline=%v lag=%d",
			peer.Name, peer.Current, peer.Offline, peer.Lag)
		if !peer.Current || peer.Offline || peer.Lag != 0 {
			return "", false, observation
		}
	}
	return leader, true, observation
}

// waitClusterStreamLeaderReady polls fresh admin connections until
// the same stream leader satisfies clusterStreamLeaderReady on two
// consecutive polls. Worker readiness alone does not prove the
// stream assignment has re-elected a leader with synchronized
// peers, and the post-recovery publish that follows is
// single-shot, so it must wait for this rather than race the
// election. Unlike waitClusterLeaderChange, the original leader
// may legitimately resume leadership after restarting.
func waitClusterStreamLeaderReady(
	t *testing.T, cluster *natscluster.Cluster, stream string,
) string {
	t.Helper()
	deadline := time.Now().Add(clusterE2ETimeout)
	last := "no observation"
	stableLeader := ""
	for time.Now().Before(deadline) {
		ea, err := connectE2EAdmin(cluster.URI())
		if err != nil {
			last = fmt.Sprintf("connect: %v", err)
			stableLeader = ""
			time.Sleep(200 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		resource, streamErr := ea.admin.js.Stream(ctx, stream)
		var info *jetstream.StreamInfo
		var infoErr error
		if streamErr == nil {
			info, infoErr = resource.Info(ctx)
		}
		cancel()
		ea.close()
		if streamErr != nil || infoErr != nil {
			last = fmt.Sprintf("stream info: streamErr=%v infoErr=%v",
				streamErr, infoErr)
			stableLeader = ""
			time.Sleep(200 * time.Millisecond)
			continue
		}
		leader, ready, observation := clusterStreamLeaderReady(cluster, info)
		last = observation
		if !ready {
			stableLeader = ""
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if leader == stableLeader {
			return leader
		}
		stableLeader = leader
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("stream %s leader did not become ready with synced "+
		"R3 peers within %s; last observation: %s",
		stream, clusterE2ETimeout, last)
	return ""
}

// waitQuorumRecoveryCallbacks waits for the confirmed followup
// callback while tolerating any number of callbacks for the
// unconfirmed quorum-loss probe. The probe is at-least-once: if
// it was persisted, it may be delivered and redelivered like any
// other message, so exactly-once is not asserted for it. The
// probe routes to its own handler.probe handler, so its
// callback tag and invocation identity can never be mistaken
// for the baseline's or the followup's. Any callback that is
// neither the followup nor the probe fails the test. It returns
// how many probe callbacks arrived before the followup.
func waitQuorumRecoveryCallbacks(
	t *testing.T, gate *gatedCallback,
	probeEmail, followupEmail string,
	timeout time.Duration, diag procDiagContext, workers ...*actualWorker,
) int {
	t.Helper()
	probe := callback{tag: "probe", email: probeEmail}
	followup := callback{tag: "followup", email: followupEmail}
	probeObserved := 0
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case got := <-gate.entered:
			switch got {
			case followup:
				return probeObserved
			case probe:
				probeObserved++
			default:
				t.Fatalf("gated callback = (%q, %q), want "+
					"followup %q optionally preceded by "+
					"probe callbacks %q; counts %v",
					got.tag, got.email, followupEmail,
					probeEmail, gate.countsSnapshot())
			}
		case <-ticker.C:
			for _, p := range workers {
				if err, finished := p.result(); finished {
					t.Fatalf("worker %s exited while waiting "+
						"for followup callback: %v\n%s",
						p.nodeID, err,
						tailString(p.logs.String(), 8192))
				}
			}
		case <-timer.C:
			for _, p := range workers {
				t.Logf("worker %s (pid %d) log tail:\n%s",
					p.nodeID, p.cmd.Process.Pid,
					tailString(p.logs.String(), 8192))
			}
			t.Fatalf("no followup gated callback for %s within "+
				"%s; counts %v; diagnostics:\n%s",
				followupEmail, timeout, gate.countsSnapshot(),
				diag.snapshot())
		}
	}
}

// drainQuorumRecoveryCallbacks consumes every probe callback
// queued right now and returns the running probe-callback total.
// Any other queued callback fails the test. It is a non-blocking
// snapshot only: the probe may execute or redeliver after the
// followup settled, so callers reconcile counts afterwards
// rather than treating this drain as final.
func drainQuorumRecoveryCallbacks(
	t *testing.T, gate *gatedCallback,
	probeEmail string, probeObserved int,
) int {
	t.Helper()
	probe := callback{tag: "probe", email: probeEmail}
	for {
		select {
		case got := <-gate.entered:
			if got != probe {
				t.Fatalf("unexpected gated callback after "+
					"settlement: (%q, %q); counts %v",
					got.tag, got.email, gate.countsSnapshot())
			}
			probeObserved++
		default:
			return probeObserved
		}
	}
}

// requireQuorumRecoveryCounts reconciles handler counts with the
// probe callbacks actually observed. Baseline and followup must
// each execute exactly once: the baseline already settled and
// acked to zero before quorum loss, and the followup's callback
// was consumed with server-confirmed AckEvidence, so neither can
// be redelivered. Probe executions are at-least-once: the gate
// counts an execution before enqueueing its callback, so the
// probe count can lead the observed total by an in-flight entry
// and this polls briefly until they reconcile. Callbacks arriving
// while this runs are drained and counted by the same loop; a
// probe execution after this returns (still pending in its
// redelivery window) is outside this scenario's assertions,
// which end here rather than requiring the ambiguous event to
// disappear or asserting that no event ever arrives afterwards.
// It returns the reconciled probe-callback total, including any
// callback first observed by this reconciliation, so callers can
// settlement-check the probe delivery afterwards based on the
// final count rather than a stale pre-reconciliation one.
func requireQuorumRecoveryCounts(
	t *testing.T, gate *gatedCallback,
	probeEmail string, probeObserved int, diag procDiagContext,
) int {
	t.Helper()
	deadline := time.Now().Add(operationTimeout)
	for {
		probeObserved = drainQuorumRecoveryCallbacks(
			t, gate, probeEmail, probeObserved)
		counts := gate.countsSnapshot()
		if counts["baseline"] != 1 || counts["followup"] != 1 {
			t.Fatalf("handler executions = counts %v, want "+
				"baseline=1 followup=1; probeCallbacksObserved=%d\n%s",
				counts, probeObserved, diag.snapshot())
		}
		if counts["probe"] == probeObserved {
			return probeObserved
		}
		if counts["probe"] < probeObserved {
			t.Fatalf("callback counts %v inconsistent with %d "+
				"observed probe callbacks; diagnostics:\n%s",
				counts, probeObserved, diag.snapshot())
		}
		if time.Now().After(deadline) {
			t.Fatalf("callback counts did not reconcile within "+
				"%s: counts %v probeCallbacksObserved=%d; "+
				"diagnostics:\n%s",
				operationTimeout, counts, probeObserved,
				diag.snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func clusterTestApp(t *testing.T, gate *gatedCallback) string {
	t.Helper()
	return writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_BASELINE: %q
  CALLBACK_FIRST: %q
  CALLBACK_FOLLOWUP: %q
  CALLBACK_PROBE: %q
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
  - handler: handler.probe
    timeout: 2m
    retries: 3
    pattern:
      recordType: [INSERT]
      tableName: [ambiguous]
`, gate.url+"/baseline", gate.url+"/first", gate.url+"/followup", gate.url+"/probe"),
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
export async function probe(event) { await call(process.env.CALLBACK_PROBE, event); }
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
// a new event executes and settles. The unconfirmed probe routes
// to its own handler.probe handler, so if it was nevertheless
// persisted, its optional post-recovery delivery cannot be
// mistaken for the baseline or the confirmed followup event.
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
	probeID := appName + "/handler.probe"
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
	// to a stopped seed. An error proves only that the publish is
	// unconfirmed: it may still have been persisted and delivered
	// after recovery, so this scenario tolerates its optional
	// at-least-once delivery below. The probe routes to its own
	// handler.probe handler (ambiguous table) to keep its
	// callback tag and invocation identity distinct from the
	// baseline and the confirmed followup.
	probeEmail := "ambiguous@example.com"
	survivor, err := connectE2EAdmin(cluster.ServerURI(remainingIndex))
	if err != nil {
		t.Fatalf("connect to surviving cluster member %d: %v", remainingIndex, err)
	}
	defer survivor.close()
	pubCtx, pubCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer pubCancel()
	if _, err := survivor.admin.js.Publish(pubCtx, res.subject,
		[]byte(fmt.Sprintf(`{"recordType":"INSERT","tableName":"ambiguous","newImage":{"email":%q}}`, probeEmail))); err == nil {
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
	// The stream assignment must have re-elected a leader with
	// synchronized R3 peers before the single-shot publish below;
	// worker readiness alone does not prove that.
	waitClusterStreamLeaderReady(t, cluster, res.stream)
	if got, _ := restartGeneration(t, fresh.admin, res); got != generationBefore {
		t.Fatalf("resource generation after quorum recovery = %s, want %s",
			got, generationBefore)
	}
	diagFollowup := procDiagContext{adm: fresh.admin, res: res, kv: freshKV, invocationID: followupID, workers: []*actualWorker{p}}
	followupEmail := fmt.Sprintf("cluster-recovered-%d@example.com", time.Now().UnixNano())
	publishPayload(t, fresh.admin, res.subject, fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"followups","newImage":{"email":%q}}`, followupEmail))
	probeObserved := waitQuorumRecoveryCallbacks(t, gate,
		probeEmail, followupEmail, settleTimeout, diagFollowup, p)
	followupDoc := waitForProcInvocationSettlement(t, freshKV, followupID, "recovered handler settlement", diagFollowup)
	if !followupDoc.SettlementAuthorized || len(followupDoc.AckEvidence) == 0 {
		t.Fatalf("recovered delivery settled without durable evidence: authorized=%v ackEvidenceBytes=%d",
			followupDoc.SettlementAuthorized, len(followupDoc.AckEvidence))
	}
	// The followup AckEvidence is server-confirmed, so that
	// delivery is no longer ack-pending. Only three events were
	// ever published here: the baseline, acked to zero before
	// quorum loss; the confirmed followup, now evidenced; and
	// the unconfirmed probe. At most one delivery can therefore
	// remain outstanding, and if one does it can only be the
	// probe, possibly still inside its DefaultAckWait (30s)
	// redelivery window. Requiring aggregate zero would wait
	// out that ambiguous event rather than prove recovery, so
	// require at most one pending instead.
	testutil.WaitFor(t, operationTimeout, "at most one ack-pending "+
		"delivery after the evidenced followup acknowledgment "+
		"(zero, or the ambiguous probe in its redelivery window)",
		func() bool {
			return ackPending(t, fresh.admin, res) <= 1
		})
	// Reconcile first and settlement-check second, based on the
	// reconciled total: the reconciliation may be the first to
	// observe a probe callback that arrived after the followup,
	// and every callback it observes must get the evidence
	// check below. Probe executions after reconciliation belong
	// to the same single probe delivery, whose record the
	// evidence wait covers if it executes before the evidence
	// lands; executions after the scenario ends are outside its
	// assertions (at-least-once, no exactly-once for the probe).
	probeObserved = requireQuorumRecoveryCounts(t, gate, probeEmail, probeObserved, diagFollowup)
	// If any probe callback was observed by reconciliation, the
	// probe was persisted and delivered, so like any delivery
	// it must terminate with settlement evidence on its unique
	// invocation (a redelivery inside its AckWait window may be
	// the attempt that finally acks). If none was observed, the
	// probe either was not persisted or is still the one
	// allowed pending delivery above; both are legitimate, so
	// do not wait for it to disappear.
	if probeObserved > 0 {
		diagProbe := procDiagContext{adm: fresh.admin, res: res, kv: freshKV, invocationID: probeID, workers: []*actualWorker{p}}
		waitForProcInvocationSettlement(t, freshKV, probeID, "ambiguous probe handler settlement", diagProbe)
	}
	requireWorkerAliveReady(t, p)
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
