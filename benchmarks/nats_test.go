//go:build benchmark

package benchmarks

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

type natsTestResources struct {
	js           jetstream.JetStream
	backend      *brokernats.Backend
	stream       string
	subject      string
	durable      string
	bucket       string
	streamHandle jetstream.Stream
	kvStream     jetstream.Stream
	kv           jetstream.KeyValue
}

func newNATSTestResources(
	t *testing.T, uri, connName string, retention *time.Duration, bindKV bool,
) *natsTestResources {
	t.Helper()
	stream := uniqueNATSName(t, "relay_events")
	subject := uniqueNATSName(t, "relay.events")
	durable := uniqueNATSName(t, "relay_workers")
	bucket := uniqueNATSName(t, "relay_state")

	conn, err := natsio.Connect(uri,
		natsio.Name(connName),
		natsio.Timeout(5*time.Second),
	)
	if err != nil {
		t.Fatalf("connect test-owned NATS connection: %v", err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	// Registered after conn.Close, so cleanup runs LIFO: backend.Close first,
	// then deletion of the test-owned stream and bucket, then conn.Close.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = js.DeleteStream(ctx, stream)
		_ = js.DeleteKeyValue(ctx, bucket)
	})

	cfg := brokernats.Config{
		URI:                 uri,
		NodeID:              uniqueNATSName(t, "node"),
		Stream:              stream,
		Subject:             subject,
		Consumer:            durable,
		KVBucket:            bucket,
		AckWait:             30 * time.Second,
		FetchWait:           250 * time.Millisecond,
		DuplicateWindow:     time.Hour,
		InvocationRetention: retention,
	}
	backend, err := brokernats.Open(cfg, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("nats Open: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := backend.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	streamHandle, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatalf("bind stream handle: %v", err)
	}
	kvStream, err := js.Stream(ctx, "KV_"+bucket)
	if err != nil {
		t.Fatalf("bind invocation-state stream handle: %v", err)
	}
	var kv jetstream.KeyValue
	if bindKV {
		kv, err = js.KeyValue(ctx, bucket)
		if err != nil {
			t.Fatalf("bind invocation-state bucket: %v", err)
		}
	}
	return &natsTestResources{
		js: js, backend: backend,
		stream: stream, subject: subject, durable: durable, bucket: bucket,
		streamHandle: streamHandle, kvStream: kvStream, kv: kv,
	}
}

type natsRunEnv struct {
	js           jetstream.JetStream
	streamHandle jetstream.Stream
	kvHandle     jetstream.Stream
	stream       string
	subject      string
	durable      string
	inspector    broker.Inspector
	consumer     broker.Consumer
	meters       *metrics.Registry
	handler      *unmatchedHandler
	store        *countingStore
	db           *sql.DB
	probe        *varzProbe
	size, buffer int
	outDir       string
}

func (e natsRunEnv) consumerInfo(
	ctx context.Context,
) (*jetstream.ConsumerInfo, error) {
	handle, err := e.streamHandle.Consumer(ctx, e.durable)
	if err != nil {
		return nil, err
	}
	return handle.Info(ctx)
}

func natsScenario(
	t *testing.T, uri string, store *countingStore, db *sql.DB,
	outDir string, size, buffer int,
) scenarioResult {
	t.Helper()
	resources := newNATSTestResources(
		t, uri, "relay-broker-benchmark", nil, false)

	meters := metrics.New()
	handler := &unmatchedHandler{meters: meters}
	consumer := resources.backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          resources.durable,
		Log:               testutil.DiscardLogger(),
		Metrics:           meters,
		MaxBufferedEvents: buffer,
		MaxEventBytes:     maxEventBytes,
		DLQStore:          store,
	})
	probe := newVarzProbe(t, uri)
	if _, ok := probe.fetch(); !ok {
		t.Logf("NATS /varz unreachable from the runner; broker cpu/mem reported n/a")
	}

	env := natsRunEnv{
		js: resources.js, streamHandle: resources.streamHandle,
		kvHandle: resources.kvStream,
		stream:   resources.stream, subject: resources.subject,
		durable:   resources.durable,
		inspector: resources.backend.NewDeliveryInspector(),
		consumer:  consumer, meters: meters, handler: handler,
		store: store, db: db, probe: probe,
		size: size, buffer: buffer, outDir: outDir,
	}

	res := scenarioResult{broker: "nats", size: size, buffer: buffer}
	return runBrokerRuns(t, outDir, res, func(run int) runResult {
		return natsRun(t, env, run)
	})
}

func publishNATSBatch(
	t *testing.T, js jetstream.JetStream, subject string, size int,
) time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout(size))
	defer cancel()
	start := time.Now()
	for i := 0; i < size; i++ {
		if _, err := js.Publish(ctx, subject, []byte(benchPayload)); err != nil {
			t.Fatalf("publish %d/%d: %v", i+1, size, err)
		}
	}
	return time.Since(start)
}

type natsSettlePeaks struct {
	mem int64
	cpu float64
}

type natsSettleOutcome struct {
	settleDur   time.Duration
	timedOut    bool
	peaks       natsSettlePeaks
	finalVarz   varzSample
	finalVarzOK bool
	lastInfo    *jetstream.ConsumerInfo
	lastInfoErr error
}

func waitNATSSettled(
	t *testing.T, env natsRunEnv, size int, base varzSample, haveVarz bool,
) natsSettleOutcome {
	t.Helper()
	outcome := natsSettleOutcome{
		peaks: natsSettlePeaks{mem: -1, cpu: -1},
	}
	if haveVarz {
		outcome.peaks.mem = base.memBytes
		outcome.peaks.cpu = base.cpuPercent
	}
	settleStart := time.Now()
	deadline := time.Now().Add(settleTimeout(size))
	polls := 0
	for {
		ictx, icancel := context.WithTimeout(context.Background(), 5*time.Second)
		info, err := env.consumerInfo(ictx)
		icancel()
		if err == nil {
			outcome.lastInfo, outcome.lastInfoErr = info, nil
			if info.NumPending == 0 && info.NumAckPending == 0 &&
				env.handler.calls.Load() == int64(size) {
				break
			}
		} else {
			outcome.lastInfoErr = err
		}
		if time.Now().After(deadline) {
			outcome.timedOut = true
			return outcome
		}
		polls++
		if polls%5 == 0 {
			if sample, ok := env.probe.fetch(); ok {
				if sample.memBytes > outcome.peaks.mem {
					outcome.peaks.mem = sample.memBytes
				}
				if sample.cpuPercent > outcome.peaks.cpu {
					outcome.peaks.cpu = sample.cpuPercent
				}
			}
		}
		time.Sleep(pollInterval)
	}
	outcome.settleDur = time.Since(settleStart)
	outcome.finalVarz, outcome.finalVarzOK = env.probe.fetch()
	if outcome.finalVarzOK {
		if outcome.finalVarz.memBytes > outcome.peaks.mem {
			outcome.peaks.mem = outcome.finalVarz.memBytes
		}
		if outcome.finalVarz.cpuPercent > outcome.peaks.cpu {
			outcome.peaks.cpu = outcome.finalVarz.cpuPercent
		}
	}
	return outcome
}

type natsRunVerification struct {
	finalInfo       *jetstream.ConsumerInfo
	samples         int
	rowsDelta       int64
	marksDelta      int64
	marksNanosDelta int64
	keysDelta       int64
	pgXactDelta     int64
}

func verifyNATSCompletion(
	t *testing.T, env natsRunEnv, size int, pgBefore pgSnap,
	keysBefore uint64,
) natsRunVerification {
	t.Helper()
	fctx, fcancel := context.WithTimeout(context.Background(), 10*time.Second)
	finalInfo, err := env.consumerInfo(fctx)
	if err != nil {
		fcancel()
		t.Fatalf("final consumer info: %v", err)
	}
	if finalInfo.NumPending != 0 || finalInfo.NumAckPending != 0 {
		fcancel()
		t.Fatalf("final consumer pending=%d ackPending=%d, want 0/0",
			finalInfo.NumPending, finalInfo.NumAckPending)
	}
	streamState, err := env.streamHandle.Info(fctx)
	fcancel()
	if err != nil {
		t.Fatalf("final stream info: %v", err)
	}
	if streamState.State.Msgs != 0 {
		t.Fatalf("WorkQueue stream retains %d messages after settlement, want 0",
			streamState.State.Msgs)
	}

	ids := env.handler.samples()
	if len(ids) == 0 {
		t.Fatalf("no production message IDs were recorded for inspection")
	}
	samples := requireSettledSamples(t, env.inspector, env.stream,
		env.durable, ids)

	pgAfter := pgSnapshot(t, env.db, env.store)
	rowsDelta := pgAfter.rows - pgBefore.rows
	if rowsDelta != 0 {
		t.Fatalf("dead-letter rows grew by %d for an unmatched workload, "+
			"want 0", rowsDelta)
	}
	marksDelta := pgAfter.marksOK - pgBefore.marksOK
	if marksDelta != 0 {
		t.Fatalf("PostgreSQL settlement marks = %d, want 0 for an "+
			"unmatched workload", marksDelta)
	}
	keysAfter := kvMessages(t, env.kvHandle)
	keysDelta := int64(keysAfter - keysBefore)
	if keysDelta != int64(size) {
		t.Fatalf("invocation-state KV entry delta = %d, want %d", keysDelta, size)
	}
	if saves := env.store.saves.Load(); saves != 0 {
		t.Fatalf("dead-letter rows written = %d, want 0 for an unmatched "+
			"workload", saves)
	}
	return natsRunVerification{
		finalInfo:       finalInfo,
		samples:         samples,
		rowsDelta:       rowsDelta,
		marksDelta:      marksDelta,
		marksNanosDelta: pgAfter.marksNanos - pgBefore.marksNanos,
		keysDelta:       keysDelta,
		pgXactDelta:     pgAfter.xactCommit - pgBefore.xactCommit,
	}
}

func natsRun(t *testing.T, env natsRunEnv, run int) runResult {
	t.Helper()
	size := env.size

	keysBefore := kvMessages(t, env.kvHandle)
	pgBefore := pgSnapshot(t, env.db, env.store)
	cpuBefore, cpuHave := processCPUSeconds()
	var msBefore, msAfter runtime.MemStats
	runtime.ReadMemStats(&msBefore)
	recvBefore := env.meters.Counter(metrics.MetricEventsReceived)
	unmatchedBefore := env.meters.Counter(metrics.MetricEventsUnmatched)
	env.handler.prepare(int64(size))

	baseVarz, haveVarz := env.probe.fetch()

	stopCPU := measuredRunCPUProfile(t, env.outDir, run,
		fmt.Sprintf("cpu-nats-%d-b%d-run%d.prof", env.size, env.buffer, run))
	defer stopCPU()

	pubDur := publishNATSBatch(t, env.js, env.subject, size)

	consumeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- env.consumer.Consume(consumeCtx, env.handler.handle) }()

	settle := waitNATSSettled(t, env, size, baseVarz, haveVarz)
	if settle.timedOut {
		cancel()
		pending, ackPending := any("unknown"), any("unknown")
		if settle.lastInfo != nil {
			pending = settle.lastInfo.NumPending
			ackPending = settle.lastInfo.NumAckPending
		}
		t.Fatalf("nats settle timeout: calls=%d marksOKΔ=%d missingState=%d "+
			"claimErrs=%d pending=%v ackPending=%v last info error=%v",
			env.handler.calls.Load(),
			env.store.markOK.Load()-pgBefore.marksOK,
			env.handler.missingState.Load(), env.handler.claimErrs.Load(),
			pending, ackPending, settle.lastInfoErr)
	}
	cancel()
	joinConsumer(t, done)

	requireCleanDispatch(t, env.handler, env.meters, size,
		recvBefore, unmatchedBefore)
	verification := verifyNATSCompletion(t, env, size, pgBefore, keysBefore)

	runtime.ReadMemStats(&msAfter)
	runnerCPU := -1.0
	if cpuHave {
		cpuAfter, ok := processCPUSeconds()
		if ok {
			runnerCPU = cpuAfter - cpuBefore
		}
	}
	inMsgsDelta := int64(-1)
	if haveVarz && settle.finalVarzOK {
		inMsgsDelta = settle.finalVarz.inMsgs - baseVarz.inMsgs
	}

	return runResult{
		broker: "nats", size: env.size, buffer: env.buffer,
		run: run, warmup: run < warmupRuns,
		pubDur: pubDur, settleDur: settle.settleDur,
		pubRate: rate(size, pubDur), settleRate: rate(size, settle.settleDur),
		calls:     env.handler.calls.Load(),
		keysDelta: verification.keysDelta, rowsDelta: verification.rowsDelta,
		marksOKDelta:    verification.marksDelta,
		marksMillis:     float64(verification.marksNanosDelta) / 1e6,
		pgXactDelta:     verification.pgXactDelta,
		brokerCPU:       -1,
		varzInMsgsDelta: inMsgsDelta,
		brokerMemPeak:   settle.peaks.mem,
		runnerCPU:       runnerCPU,
		runnerAlloc:     msAfter.TotalAlloc - msBefore.TotalAlloc,
		heapEnd:         msAfter.HeapAlloc,
		samplesSettled:  verification.samples,
		pendingFinal:    int64(verification.finalInfo.NumPending),
		notes: fmt.Sprintf("delivered=%d redelivered=%d varz cpu max=%s "+
			"varzInMsgsΔ=%d pg xactΔ=%d",
			verification.finalInfo.Delivered.Consumer,
			verification.finalInfo.NumRedelivered,
			formatPercent(settle.peaks.cpu), inMsgsDelta,
			verification.pgXactDelta),
	}
}

func uniqueNATSName(t *testing.T, prefix string) string {
	t.Helper()
	return strings.ReplaceAll(testutil.UniqueName(t, prefix), ".", "_")
}

// kvMessages reads the invocation-state bucket's backing stream message count.
// The bucket keeps one revision per key and cleanup never runs in this
// harness, so the count equals the live invocation-state records.
func kvMessages(t *testing.T, handle jetstream.Stream) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := handle.Info(ctx)
	if err != nil {
		t.Fatalf("invocation-state stream info: %v", err)
	}
	return info.State.Msgs
}

// ---------------------------------------------------------------------------
// NATS server monitoring probe (best effort)
// ---------------------------------------------------------------------------

type varzSample struct {
	cpuPercent float64
	memBytes   int64
	inMsgs     int64
	version    string
}

// varzProbe samples the NATS server's own monitoring endpoint. It is optional:
// when the monitoring port is not reachable from the runner the probe disables
// itself and the broker resource columns are reported as n/a.
type varzProbe struct {
	t           *testing.T
	url         string
	client      *http.Client
	enabled     bool
	failStreak  int
	loggedIssue bool
}

func newVarzProbe(t *testing.T, uri string) *varzProbe {
	t.Helper()
	u, err := url.Parse(uri)
	if err != nil || u.Hostname() == "" {
		return &varzProbe{t: t}
	}
	return &varzProbe{
		t:       t,
		url:     "http://" + u.Hostname() + ":8222/varz",
		client:  &http.Client{Timeout: 2 * time.Second},
		enabled: true,
	}
}

func (p *varzProbe) fetch() (varzSample, bool) {
	zero := varzSample{}
	if !p.enabled {
		return zero, false
	}
	resp, err := p.client.Get(p.url)
	if err != nil {
		p.noteFailure(fmt.Errorf("get: %w", err))
		return zero, false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		p.noteFailure(fmt.Errorf("status %d", resp.StatusCode))
		return zero, false
	}
	var payload struct {
		CPU     float64 `json:"cpu"`
		Mem     int64   `json:"mem"`
		InMsgs  int64   `json:"in_msgs"`
		Version string  `json:"version"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		p.noteFailure(fmt.Errorf("decode: %w", err))
		return zero, false
	}
	p.failStreak = 0
	return varzSample{
		cpuPercent: payload.CPU,
		memBytes:   payload.Mem,
		inMsgs:     payload.InMsgs,
		version:    payload.Version,
	}, true
}

func (p *varzProbe) noteFailure(err error) {
	p.failStreak++
	if p.failStreak >= 3 {
		p.enabled = false
		if !p.loggedIssue {
			p.loggedIssue = true
			p.t.Logf("NATS /varz probe disabled after repeated failures: %v", err)
		}
	}
}
