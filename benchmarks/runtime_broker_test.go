//go:build benchmark

package benchmarks

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/client"
	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	goredis "github.com/redis/go-redis/v9"

	redispkg "relay/internal/broker/redis"
	"relay/internal/testutil"
)

type runtimeBrokerHarness struct {
	env           runtimeBenchmarkEnv
	broker        string
	apps          []runtimeAppFixture
	scenario      runtimeScenario
	workload      string
	brokerVersion string
	dsn           string
	db            *sql.DB
	callbacks     *runtimeCallbackServer
	workers       []*runtimeWorker
	nodeIDs       []string

	redis       *goredis.Client
	redisStream string
	redisGroup  string

	natsJS             jetstream.JetStream
	natsStream         string
	natsSubject        string
	natsConsumer       string
	natsBucket         string
	natsStreamHandle   jetstream.Stream
	natsConsumerHandle jetstream.Consumer
	natsProbe          *varzProbe
}

func (h *runtimeBrokerHarness) callbackIdentities() []runtimeCallbackIdentity {
	identities := make([]runtimeCallbackIdentity, 0)
	for _, appFixture := range h.apps {
		for _, handler := range appFixture.spec.handlers {
			identities = append(identities, runtimeCallbackIdentity{
				app: appFixture.name, handler: "handler." + handler.tag,
			})
		}
	}
	return identities
}

func (h *runtimeBrokerHarness) handlerExpectations() []runtimeHandlerExpectation {
	expected := make([]runtimeHandlerExpectation, 0)
	for _, appFixture := range h.apps {
		for _, handler := range appFixture.spec.handlers {
			expected = append(expected, runtimeHandlerExpectation{
				app: appFixture.name, handler: "handler." + handler.tag,
			})
		}
	}
	return expected
}

func runRuntimeBrokerScenario(
	t *testing.T, env runtimeBenchmarkEnv, binary string,
	callbacks *runtimeCallbackServer, apps []runtimeAppFixture,
	sc runtimeScenario, broker, workload string, size, samples int,
	runSeq *atomic.Int64,
) (runtimeScenarioResult, error) {
	t.Helper()
	result := runtimeScenarioResult{
		broker: broker, scenario: sc.name, workload: workload, size: size,
		workers: sc.workers, handlersPerEv: runtimeScenarioInvocationCount(sc),
		profile: sc.profile, topology: sc.topology,
		apps:      runtimeScenarioAppsOutput(sc),
		runtimeID: sc.runtimeID, runtimeBase: sc.baseImage,
	}
	if sc.note != "" {
		result.notes = append(result.notes, sc.note)
	}

	dsn := testutil.NewStateDSN(t)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return result, fmt.Errorf("open persistence probe: %w", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	h := &runtimeBrokerHarness{
		env: env, broker: broker, apps: apps, scenario: sc,
		workload: workload, dsn: dsn, db: db, callbacks: callbacks,
	}
	switch broker {
	case "redis":
		cli := testutil.RequireRedis(t)
		h.redis = cli
		h.redisStream = testutil.UniqueName(t, "benchrt-"+sc.appPrefix)
		h.redisGroup = "workers"
		h.brokerVersion = runtimeRedisServerVersion(t, cli)
		prefix := "relay:invocation:" +
			redispkg.EncodeComponent(h.redisStream) + ":" +
			redispkg.EncodeComponent(h.redisGroup) + ":"
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_ = cli.Del(ctx, h.redisStream,
				redispkg.GroupGenerationKey(h.redisStream, h.redisGroup)).Err()
			deletePrefixKeys(ctx, cli, prefix)
		})
	case "nats":
		conn, err := natsio.Connect(env.natsURI,
			natsio.Name("relay-runtime-benchmark"),
			natsio.Timeout(5*time.Second),
			natsio.NoReconnect(),
		)
		if err != nil {
			return result, fmt.Errorf("connect test-owned NATS connection: %w", err)
		}
		t.Cleanup(conn.Close)
		js, err := jetstream.New(conn)
		if err != nil {
			return result, fmt.Errorf("jetstream context: %w", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		if _, err := js.AccountInfo(ctx); err != nil {
			cancel()
			return result, fmt.Errorf("NATS test endpoint does not expose JetStream: %w", err)
		}
		cancel()
		h.natsJS = js
		h.natsStream = uniqueNATSName(t, "benchrt_events")
		h.natsSubject = uniqueNATSName(t, "benchrt_subject")
		h.natsConsumer = uniqueNATSName(t, "benchrt_workers")
		h.natsBucket = uniqueNATSName(t, "benchrt_state")
		h.natsProbe = newVarzProbe(t, env.natsURI)
		if sample, ok := h.natsProbe.fetch(); ok {
			h.brokerVersion = sample.version
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = js.DeleteKeyValue(ctx, h.natsBucket)
			_ = js.DeleteStream(ctx, h.natsStream)
		})
	default:
		return result, fmt.Errorf("unsupported broker %q", broker)
	}

	ports := allocateRuntimePorts(t, sc.workers)
	baseNode := testutil.UniqueName(t, "benchrt-"+sc.appPrefix+"-node")
	for i := 0; i < sc.workers; i++ {
		nodeID := fmt.Sprintf("%s-%d", baseNode, i+1)
		overrides := runtimeWorkerOverrides(h, nodeID, ports[i])
		w := startRuntimeWorker(t, env.docker, binary, overrides, nodeID, ports[i])
		h.workers = append(h.workers, w)
		h.nodeIDs = append(h.nodeIDs, nodeID)
	}
	settings, err := readRuntimeWorkerSettings(h.workers[0].logPath)
	if err != nil {
		return result, fmt.Errorf("read worker settings: %w", err)
	}
	for _, w := range h.workers[1:] {
		other, err := readRuntimeWorkerSettings(w.logPath)
		if err != nil {
			return result, fmt.Errorf("read worker %s settings: %w", w.nodeID, err)
		}
		if other != settings {
			return result, fmt.Errorf("worker %s settings %+v differ from %+v",
				w.nodeID, other, settings)
		}
	}
	result.settings = settings

	if broker == "nats" {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		streamHandle, err := h.natsJS.Stream(ctx, h.natsStream)
		if err != nil {
			cancel()
			return result, fmt.Errorf("bind NATS stream handle: %w", err)
		}
		consumerHandle, err := streamHandle.Consumer(ctx, h.natsConsumer)
		if err != nil {
			cancel()
			return result, fmt.Errorf("bind NATS consumer handle: %w", err)
		}
		cancel()
		h.natsStreamHandle = streamHandle
		h.natsConsumerHandle = consumerHandle
	}
	runtimeID, base, version := runtimeImageVersion(t, env.docker, apps[0].name, sc)
	result.runtimeID = runtimeID
	result.runtimeBase = base
	result.runtimeVer = version
	result.brokerVersion = h.brokerVersion

	warmupSize := size
	if workload == runtimeWorkloadThroughput && warmupSize > runtimeBenchmarkWarmupCap {
		warmupSize = runtimeBenchmarkWarmupCap
	}
	if _, err := executeRuntimeRun(t, h, runSeq, warmupSize, 0, true); err != nil {
		return finalizeRuntimeScenario(result), fmt.Errorf(
			"warm-up %s/%s/%s size=%d failed: %w",
			broker, sc.name, workload, warmupSize, err)
	}
	for run := 1; run <= samples; run++ {
		runResult, err := executeRuntimeRun(t, h, runSeq, size, run, false)
		if err != nil {
			if runResult.scenario != "" {
				result.runs = append(result.runs, runResult)
			}
			return finalizeRuntimeScenario(result), fmt.Errorf(
				"%s/%s/%s size=%d run=%d failed: %w",
				broker, sc.name, workload, size, run, err)
		}
		result.runs = append(result.runs, runResult)
	}
	return finalizeRuntimeScenario(result), nil
}

func runtimeWorkerOverrides(
	h *runtimeBrokerHarness, nodeID string, metricsPort int,
) map[string]string {
	overrides := map[string]string{
		"BROKER":           h.broker,
		"DATABASE_URI":     h.dsn,
		"NODE_ID":          nodeID,
		"METRICS_ADDR":     fmt.Sprintf("127.0.0.1:%d", metricsPort),
		"DLQ_RETENTION":    runtimeDLQRetention,
		"STATS_RETENTION":  runtimeStatsRetention,
		"HOT_RELOAD":       "false",
		"SECRETS_PROVIDER": "local",
	}
	switch h.broker {
	case "redis":
		overrides["REDIS_URI"] = h.env.redisURI
		overrides["REDIS_STREAM"] = h.redisStream
		overrides["REDIS_GROUP"] = h.redisGroup
		overrides["REDIS_STREAM_RETENTION"] = runtimeRedisStreamRetention
		overrides["REDIS_INVOCATION_RETENTION"] = runtimeRedisInvocationRetention
	case "nats":
		overrides["NATS_URI"] = h.env.natsURI
		overrides["NATS_STREAM"] = h.natsStream
		overrides["NATS_SUBJECT"] = h.natsSubject
		overrides["NATS_CONSUMER"] = h.natsConsumer
		overrides["NATS_KV_BUCKET"] = h.natsBucket
	}
	return overrides
}

func runtimeImageVersion(
	t *testing.T, cli *client.Client, appName string, sc runtimeScenario,
) (runtimeID, base, version string) {
	t.Helper()
	runtimeID = sc.runtimeID
	base = sc.baseImage
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	filters := make(client.Filters).
		Add("label", "relay.type=app").
		Add("label", "relay.app="+appName)
	images, err := cli.ImageList(ctx, client.ImageListOptions{Filters: filters})
	if err != nil {
		t.Logf("runtime image list for %s: %v", appName, err)
		return runtimeID, base, ""
	}
	for _, img := range images.Items {
		if img.Labels["relay.type"] != "app" || img.Labels["relay.app"] != appName {
			continue
		}
		if v := img.Labels["relay.provenance.runtime"]; v != "" {
			runtimeID = v
		}
		if v := img.Labels["relay.provenance.source_image"]; v != "" {
			base = v
		}
		break
	}
	if base == "" {
		return runtimeID, base, ""
	}
	insp, err := cli.ImageInspect(ctx, base)
	if err != nil || insp.Config == nil {
		return runtimeID, base, ""
	}
	for _, entry := range insp.Config.Env {
		if v, ok := strings.CutPrefix(entry, "PYTHON_VERSION="); ok {
			version = "Python " + v
		}
		if v, ok := strings.CutPrefix(entry, "NODE_VERSION="); ok {
			version = "Node " + v
		}
	}
	if version == "" && insp.Config.Labels != nil {
		version = insp.Config.Labels["org.opencontainers.image.version"]
	}
	return runtimeID, base, version
}

type runtimeSettlementStatus struct {
	unresolved int64
	detail     string
	settled    bool
	err        error
}

func (h *runtimeBrokerHarness) settlementStatus() runtimeSettlementStatus {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	switch h.broker {
	case "redis":
		summary, err := h.redis.XPending(ctx, h.redisStream, h.redisGroup).Result()
		if err != nil {
			return runtimeSettlementStatus{unresolved: -1, detail: "XPENDING error", err: err}
		}
		groups, err := h.redis.XInfoGroups(ctx, h.redisStream).Result()
		if err != nil {
			return runtimeSettlementStatus{unresolved: int64(summary.Count),
				detail: fmt.Sprintf("PEL=%d", summary.Count), err: err}
		}
		var group *goredis.XInfoGroup
		for i := range groups {
			if groups[i].Name == h.redisGroup {
				group = &groups[i]
				break
			}
		}
		if group == nil {
			return runtimeSettlementStatus{unresolved: int64(summary.Count) + 1,
				detail: fmt.Sprintf("PEL=%d group=absent", summary.Count)}
		}
		unresolved := int64(summary.Count)
		if group.Lag > 0 {
			unresolved += group.Lag
		}
		return runtimeSettlementStatus{
			unresolved: unresolved,
			detail: fmt.Sprintf("PEL=%d groupPending=%d lag=%d",
				summary.Count, group.Pending, group.Lag),
			settled: summary.Count == 0 && group.Pending == 0 && group.Lag == 0,
		}
	case "nats":
		streamInfo, err := h.natsStreamHandle.Info(ctx)
		if err != nil {
			return runtimeSettlementStatus{unresolved: -1, detail: "stream info error", err: err}
		}
		consumerInfo, err := h.natsConsumerHandle.Info(ctx)
		if err != nil {
			return runtimeSettlementStatus{unresolved: -1, detail: "consumer info error", err: err}
		}
		unresolved := int64(consumerInfo.NumPending) + int64(consumerInfo.NumAckPending)
		return runtimeSettlementStatus{
			unresolved: unresolved,
			detail: fmt.Sprintf("pending=%d ack-pending=%d stream-msgs=%d",
				consumerInfo.NumPending, consumerInfo.NumAckPending,
				streamInfo.State.Msgs),
			settled: consumerInfo.NumPending == 0 &&
				consumerInfo.NumAckPending == 0 && streamInfo.State.Msgs == 0,
		}
	default:
		return runtimeSettlementStatus{unresolved: -1, detail: "unknown broker",
			err: fmt.Errorf("unsupported broker %q", h.broker)}
	}
}

func (h *runtimeBrokerHarness) waitSettlement(
	timeout time.Duration,
) (runtimeSettlementStatus, time.Time, error) {
	deadline := time.Now().Add(timeout)
	var last runtimeSettlementStatus
	for {
		last = h.settlementStatus()
		if last.err == nil && last.settled {
			return last, time.Now(), nil
		}
		if time.Now().After(deadline) {
			now := time.Now()
			if last.err != nil {
				return last, now, fmt.Errorf("settlement not confirmed within %s: %v (%s)",
					timeout, last.err, last.detail)
			}
			return last, now, fmt.Errorf("settlement not confirmed within %s (%s)",
				timeout, last.detail)
		}
		time.Sleep(runtimeBenchmarkSettlePoll)
	}
}

func (h *runtimeBrokerHarness) publishBatch(
	ctx context.Context, sink *runtimeCallbackSink,
	ids, payloadStrings []string, payloadBytes [][]byte,
) error {
	for i := range ids {
		sink.markPublish(ids[i])
		switch h.broker {
		case "redis":
			if err := h.redis.XAdd(ctx, &goredis.XAddArgs{
				Stream: h.redisStream,
				Values: map[string]any{"value": payloadStrings[i]},
			}).Err(); err != nil {
				return fmt.Errorf("publish Redis event %d: %w", i, err)
			}
		case "nats":
			if _, err := h.natsJS.Publish(ctx, h.natsSubject, payloadBytes[i]); err != nil {
				return fmt.Errorf("publish NATS event %d: %w", i, err)
			}
		default:
			return fmt.Errorf("unsupported broker %q", h.broker)
		}
	}
	return nil
}

func runtimeRedisServerVersion(t *testing.T, cli *goredis.Client) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := cli.Info(ctx, "server").Result()
	if err != nil {
		t.Logf("Redis server version unavailable: %v", err)
		return ""
	}
	if version, ok := infoValue(info, "redis_version"); ok {
		return version
	}
	return ""
}
