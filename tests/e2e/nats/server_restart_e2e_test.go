//go:build e2e && nats && linux

package nats_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/testutil"
	"relay/internal/worker"
	"relay/tests/testutil/natsserver"
)

// serverRestartOutageTimeout bounds polling for the worker's readiness
// drop and the server restart itself. The shared server bounds each Docker
// operation and its readiness wait at 60s; two minutes covers the stop
// (10s grace plus the fixture's pause), start, and readiness wait with
// margin, while still failing a genuinely stuck restart.
const serverRestartOutageTimeout = 2 * time.Minute

func TestWorkerNATSActualProcessSurvivesServerRestartWithRunningHandler(t *testing.T) {
	requireWorkerPaths(t)
	server := natsserver.New(t)
	t.Setenv("TEST_NATS_URI", server.URI())
	conn, err := connectE2EAdmin(server.URI())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.close)
	// Pre-create only the stream and bucket. The worker creates the durable
	// consumer at startup, recording Relay's persisted generation identity;
	// a pre-created tokenless consumer would fall back to its server
	// creation timestamp, which nats-server rewrites across a restart and
	// the worker would then (correctly) fail closed as replaced.
	res := &resources{
		stream:  uniqueName(t, "relay_e2e_events"),
		subject: uniqueName(t, "relay_e2e"),
		group:   uniqueName(t, "relay_e2e_workers"),
		bucket:  uniqueName(t, "relay_e2e_state"),
	}
	provisionStreamAndBucket(t, conn.admin, res)
	// Cleanup opens a fresh admin: the pre-restart NoReconnect connection
	// is dead after the restart and must never be reused.
	t.Cleanup(func() {
		cleanup, err := connectE2EAdmin(server.URI())
		if err != nil {
			t.Logf("restart resources cleanup connect: %v", err)
			return
		}
		defer cleanup.close()
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		if err := cleanup.admin.js.DeleteKeyValue(ctx, res.bucket); err != nil {
			t.Logf("delete key-value bucket %s: %v", res.bucket, err)
		}
		if err := cleanup.admin.js.DeleteStream(ctx, res.stream); err != nil {
			t.Logf("delete stream %s: %v", res.stream, err)
		}
	})
	dsn := testutil.NewStateDSN(t)
	gate := newGatedCallback(t)
	appName := writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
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
`, gate.url+"/baseline", gate.url+"/first", gate.url+"/followup"), map[string]string{"handler.js": `async function call(url, event) {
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
	baselineID := appName + "/handler.baseline"
	id := appName + "/handler.first"
	followupID := appName + "/handler.followup"
	nodeID := uniqueName(t, "e2e_restart_worker")
	p := startActualWorkerWithEnv(t, res, dsn, nodeID, map[string]string{"NATS_URI": server.URI()})
	t.Cleanup(gate.close)
	diagPre := procDiagContext{adm: conn.admin, res: res, kv: res.kv, invocationID: baselineID, workers: []*actualWorker{p}}
	// Baseline event on its own handler/ID: executed and settled (durable
	// evidence, no pending ACK) before the held event, so the restart
	// scenario starts from a proven-working worker.
	baselineEmail := fmt.Sprintf("restart-baseline-%d@example.com", time.Now().UnixNano())
	publishPayload(t, conn.admin, res.subject, fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"baselines","newImage":{"email":%q}}`, baselineEmail))
	waitGatedEntry(t, gate, "baseline", baselineEmail, settleTimeout, diagPre, p)
	baselineDoc := waitForProcInvocationSettlement(t, res.kv, baselineID, "baseline handler settlement", diagPre)
	if !baselineDoc.SettlementAuthorized || len(baselineDoc.AckEvidence) == 0 {
		t.Fatalf("baseline settled without durable evidence: authorized=%v ackEvidenceBytes=%d",
			baselineDoc.SettlementAuthorized, len(baselineDoc.AckEvidence))
	}
	testutil.WaitFor(t, operationTimeout, "the baseline delivery acknowledgment", func() bool {
		return ackPending(t, conn.admin, res) == 0
	})
	requireWorkerAliveReady(t, p)
	email := publish(t, conn.admin, res.subject)
	waitGatedEntry(t, gate, "first", email, settleTimeout,
		procDiagContext{adm: conn.admin, res: res, kv: res.kv, invocationID: id, workers: []*actualWorker{p}}, p)
	doc, before := waitForProcInvocation(t, res.kv, id, "handler claim",
		settleTimeout, func(i procInvocation) bool { return i.Phase == "running" && i.Attempt == 1 }, procDiagContext{kv: res.kv, invocationID: id, workers: []*actualWorker{p}})
	if before.Token == "" {
		t.Fatal("running invocation has no claim token")
	}
	beforeKey, beforeRevision, beforeValue := procRecordForInvocation(t, res.kv, id)
	generationBefore, consumerTokenBefore := restartGeneration(t, conn.admin, res)
	if consumerTokenBefore == "" {
		t.Fatal("worker-created consumer carries no persisted generation identity")
	}
	if pending := ackPending(t, conn.admin, res); pending != 1 {
		t.Fatalf("ack pending before restart = %d, want 1 (gated handler running)", pending)
	}

	// Restart in a goroutine that only reports its error; polling and any
	// t.Fatal stay on the test goroutine.
	restartErr := make(chan error, 1)
	go func() { restartErr <- server.Restart() }()
	sawNotReady := false
	lastReadiness := "unobserved"
	restarted := false
	deadline := time.Now().Add(serverRestartOutageTimeout)
	for !restarted {
		select {
		case err := <-restartErr:
			if err != nil {
				t.Fatalf("restart private NATS server: %v\n%s", err, tailString(p.logs.String(), 8192))
			}
			restarted = true
		default:
		}
		if restarted {
			break
		}
		if err, finished := p.result(); finished {
			t.Fatalf("worker exited during NATS server restart: %v\n%s", err, tailString(p.logs.String(), 8192))
		}
		ready, reason, checkErr := worker.CheckReady(t.Context(), p.socketPath())
		lastReadiness = fmt.Sprintf("ready=%v reason=%q err=%v", ready, reason, checkErr)
		if !ready && (checkErr == nil || errors.Is(checkErr, worker.ErrNotReady)) {
			sawNotReady = true
		}
		if time.Now().After(deadline) {
			restartReport := "restart still pending"
			select {
			case err := <-restartErr:
				restartReport = fmt.Sprintf("restart error: %v", err)
			default:
			}
			t.Fatalf("private NATS server did not restart within %s (sawNotReady=%v, last readiness %s, %s)\n%s",
				serverRestartOutageTimeout, sawNotReady, lastReadiness, restartReport, tailString(p.logs.String(), 8192))
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !sawNotReady {
		t.Fatalf("worker never reported not-ready during the NATS outage (last readiness %s)\n%s",
			lastReadiness, tailString(p.logs.String(), 8192))
	}

	// Reopen admin and rebind the bucket; the pre-restart connection is dead.
	fresh, err := connectE2EAdmin(server.URI())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fresh.close)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	freshKV, err := fresh.admin.js.KeyValue(ctx, res.bucket)
	if err != nil {
		t.Fatalf("rebind invocation-state bucket after restart: %v", err)
	}
	res.kv = freshKV
	diagFresh := procDiagContext{adm: fresh.admin, res: res, kv: freshKV, invocationID: id, workers: []*actualWorker{p}}

	// The persisted generation and consumer identity survive the restart.
	generationAfter, consumerTokenAfter := restartGeneration(t, fresh.admin, res)
	if generationAfter != generationBefore {
		t.Fatalf("resource generation after restart = %s, want %s", generationAfter, generationBefore)
	}
	if consumerTokenAfter != consumerTokenBefore {
		t.Fatalf("persisted consumer generation identity changed across restart")
	}
	// No post-restart write has happened yet (handler still gated), so the
	// durable record keeps its key, revision, and bytes.
	afterKey, afterRevision, afterValue := procRecordForInvocation(t, freshKV, id)
	if afterKey != beforeKey || afterRevision != beforeRevision || !bytes.Equal(afterValue, beforeValue) {
		t.Fatalf("invocation record after restart = {key %q rev %d %d bytes}, want pre-restart {key %q rev %d %d bytes}",
			afterKey, afterRevision, len(afterValue), beforeKey, beforeRevision, len(beforeValue))
	}
	if pending := ackPending(t, fresh.admin, res); pending != 1 {
		t.Fatalf("ack pending after restart = %d, want 1 (delivery must remain pending)", pending)
	}
	waitProcessReady(t, p)
	_, after := waitForProcInvocation(t, freshKV, id, "running invocation after restart",
		settleTimeout, func(i procInvocation) bool { return i.Phase == "running" && i.Attempt == 1 }, diagFresh)
	if after.Phase != "running" || after.Attempt != 1 {
		t.Fatalf("invocation after restart = phase %q attempt %d, want running attempt 1 (protected claim)", after.Phase, after.Attempt)
	}
	if after.Token != before.Token {
		t.Fatal("running claim token changed across the NATS server restart")
	}
	if !doc.Classified {
		t.Fatal("delivery state was not classified before restart")
	}
	gate.releaseFirst(1)
	waitForProcInvocationSettlement(t, freshKV, id, "restarted worker handler settlement", diagFresh)
	testutil.WaitFor(t, operationTimeout, "the restarted delivery acknowledgment", func() bool {
		return ackPending(t, fresh.admin, res) == 0
	})

	// Follow-up event on its own handler/ID: a normal event published,
	// executed, and settled after the restart proves the recovered worker
	// keeps serving new work.
	diagFollowup := procDiagContext{adm: fresh.admin, res: res, kv: freshKV, invocationID: followupID, workers: []*actualWorker{p}}
	followupEmail := fmt.Sprintf("restart-followup-%d@example.com", time.Now().UnixNano())
	publishPayload(t, fresh.admin, res.subject, fmt.Sprintf(
		`{"recordType":"INSERT","tableName":"followups","newImage":{"email":%q}}`, followupEmail))
	waitGatedEntry(t, gate, "followup", followupEmail, settleTimeout, diagFollowup, p)
	followupDoc := waitForProcInvocationSettlement(t, freshKV, followupID, "follow-up handler settlement", diagFollowup)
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

// provisionStreamAndBucket creates the source stream and invocation-state
// bucket only, leaving the durable consumer for the worker to create.
func provisionStreamAndBucket(t *testing.T, adm *admin, r *resources) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	var err error
	for attempt := 0; ; attempt++ {
		_, err = adm.js.CreateStream(ctx, jetstream.StreamConfig{
			Name: r.stream, Subjects: []string{r.subject},
			Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
			MaxMsgs: -1, MaxBytes: -1, MaxAge: 0, Discard: jetstream.DiscardNew,
			Duplicates: brokernats.DefaultDuplicateWindow,
		})
		if err == nil || !transientStreamStoreError(err) || attempt >= 5 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("provision stream %s: %v", r.stream, err)
	}
	provisionBucket(t, adm, r)
}

// restartGeneration derives the resource generation the way production
// binding does and returns the consumer's persisted generation identity.
func restartGeneration(t *testing.T, adm *admin, r *resources) (brokernats.ResourceGeneration, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	stream, err := adm.js.Stream(ctx, r.stream)
	if err != nil {
		t.Fatalf("stream %s: %v", r.stream, err)
	}
	streamInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info %s: %v", r.stream, err)
	}
	consumer, err := stream.Consumer(ctx, r.group)
	if err != nil {
		t.Fatalf("consumer %s: %v", r.group, err)
	}
	consumerInfo, err := consumer.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info %s: %v", r.group, err)
	}
	generation, err := brokernats.NewResourceGenerationFromConsumer(streamInfo.Created, consumerInfo)
	if err != nil {
		t.Fatalf("derive resource generation: %v", err)
	}
	return generation, consumerInfo.Config.Metadata["relay.consumer_generation"]
}

func procRecordForInvocation(t *testing.T, kv jetstream.KeyValue, id string) (string, uint64, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	keys, err := kv.Keys(ctx)
	if err != nil {
		t.Fatalf("list invocation-state keys: %v", err)
	}
	for _, key := range keys {
		entry, err := kv.Get(ctx, key)
		if err != nil {
			continue
		}
		var doc procDoc
		if json.Unmarshal(entry.Value(), &doc) == nil {
			if _, found := doc.Invocations[id]; found {
				return key, entry.Revision(), append([]byte(nil), entry.Value()...)
			}
		}
	}
	t.Fatalf("no durable key for invocation %s", id)
	return "", 0, nil
}

type e2eAdmin struct {
	admin *admin
	conn  *natsio.Conn
}

func (a *e2eAdmin) close() { a.conn.Close() }

func connectE2EAdmin(uri string) (*e2eAdmin, error) {
	conn, err := natsio.Connect(uri, natsio.Timeout(5*time.Second), natsio.NoReconnect())
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return &e2eAdmin{admin: &admin{js: js}, conn: conn}, nil
}

func requireWorkerAliveReady(t *testing.T, p *actualWorker) {
	t.Helper()
	if err, finished := p.result(); finished {
		t.Fatalf("worker exited unexpectedly: %v\n%s", err, tailString(p.logs.String(), 8192))
	}
	waitProcessReady(t, p)
}

func waitProcessReady(t *testing.T, p *actualWorker) {
	t.Helper()
	testutil.WaitFor(t, readyTimeout, "worker readiness after NATS restart", func() bool {
		ready, _, err := worker.CheckReady(t.Context(), p.socketPath())
		return err == nil && ready
	})
}
