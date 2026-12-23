//go:build benchmark

package benchmarks

import (
	"context"
	"database/sql"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	broker "relay/internal/broker"
	redispkg "relay/internal/broker/redis"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

func openRedisBackend(
	t *testing.T, cli *goredis.Client, uri, stream, group, prefix string,
) *redispkg.Backend {
	t.Helper()
	// Registered before the backend so cleanup runs backend-first, then the
	// test-owned stream, group-generation token, and invocation-state keys.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		_ = cli.Del(ctx, stream, redispkg.GroupGenerationKey(stream, group)).Err()
		deletePrefixKeys(ctx, cli, prefix)
	})

	backend, err := redispkg.Open(redispkg.Config{
		Address: uri, Stream: stream, Group: group,
	}, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("redis Open: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := backend.EnsureGroup(ctx); err != nil {
		cancel()
		t.Fatalf("EnsureGroup: %v", err)
	}
	cancel()
	return backend
}

type redisServerInfo struct {
	cmds   map[string]int64
	cpuSec float64
	mem    int64
}

// snapshotRedis reads the three INFO sections the per-run broker measurements
// derive from: commandstats (operation counts), cpu (cumulative CPU seconds),
// and memory (resident bytes at the sample point).
func snapshotRedis(t *testing.T, cli *goredis.Client) redisServerInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := snapshotRedisInfo(ctx, cli)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return info
}

func snapshotRedisInfo(
	ctx context.Context, cli *goredis.Client,
) (redisServerInfo, error) {
	info := redisServerInfo{cmds: map[string]int64{}}

	commandStats, err := cli.Info(ctx, "commandstats").Result()
	if err != nil {
		return redisServerInfo{}, fmt.Errorf("INFO commandstats: %w", err)
	}
	for _, line := range strings.Split(commandStats, "\n") {
		body, ok := strings.CutPrefix(strings.TrimSpace(line), "cmdstat_")
		if !ok {
			continue
		}
		name, rest, ok := strings.Cut(body, ":")
		if !ok {
			continue
		}
		calls, _, _ := strings.Cut(rest, ",")
		n, err := strconv.ParseFloat(strings.TrimPrefix(calls, "calls="), 64)
		if err != nil {
			continue
		}
		info.cmds[name] = int64(n)
	}

	cpuInfo, err := cli.Info(ctx, "cpu").Result()
	if err != nil {
		return redisServerInfo{}, fmt.Errorf("INFO cpu: %w", err)
	}
	cpuUser, err := infoFloatValue(cpuInfo, "used_cpu_user")
	if err != nil {
		return redisServerInfo{}, err
	}
	cpuSys, err := infoFloatValue(cpuInfo, "used_cpu_sys")
	if err != nil {
		return redisServerInfo{}, err
	}
	info.cpuSec = cpuUser + cpuSys

	memInfo, err := cli.Info(ctx, "memory").Result()
	if err != nil {
		return redisServerInfo{}, fmt.Errorf("INFO memory: %w", err)
	}
	mem, err := infoFloatValue(memInfo, "used_memory")
	if err != nil {
		return redisServerInfo{}, err
	}
	info.mem = int64(mem)
	return info, nil
}

func infoFloatValue(section, key string) (float64, error) {
	v, ok := infoValue(section, key)
	if !ok {
		return 0, fmt.Errorf("INFO section missing %s", key)
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("INFO %s=%q: %w", key, v, err)
	}
	return f, nil
}

func redisUsedMemory(t *testing.T, cli *goredis.Client) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := cli.Info(ctx, "memory").Result()
	if err != nil {
		t.Fatalf("INFO memory: %v", err)
	}
	return int64(infoFloat(t, out, "used_memory"))
}

func infoValue(section, key string) (string, bool) {
	for _, line := range strings.Split(section, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), key+":"); ok {
			return strings.TrimSpace(v), true
		}
	}
	return "", false
}

func infoFloat(t *testing.T, section, key string) float64 {
	t.Helper()
	v, ok := infoValue(section, key)
	if !ok {
		t.Fatalf("INFO section missing %s", key)
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		t.Fatalf("INFO %s=%q: %v", key, v, err)
	}
	return f
}

func cmdDelta(before, after map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for name, end := range after {
		if d := end - before[name]; d != 0 {
			out[name] = d
		}
	}
	return out
}

func countInvocationKeys(
	t *testing.T, cli *goredis.Client, prefix string,
) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var count int64
	var cursor uint64
	for {
		keys, next, err := cli.Scan(ctx, cursor, prefix+"*", 1000).Result()
		if err != nil {
			t.Fatalf("scan invocation-state keys: %v", err)
		}
		count += int64(len(keys))
		cursor = next
		if next == 0 {
			return count
		}
	}
}

func deletePrefixKeys(
	ctx context.Context, cli *goredis.Client, prefix string,
) {
	var cursor uint64
	for {
		keys, next, err := cli.Scan(ctx, cursor, prefix+"*", 1000).Result()
		if err != nil || next == 0 {
			if len(keys) > 0 {
				_ = cli.Del(ctx, keys...).Err()
			}
			return
		}
		if len(keys) > 0 {
			_ = cli.Del(ctx, keys...).Err()
		}
		cursor = next
	}
}

type redisRunEnv struct {
	cli           *goredis.Client
	stream, group string
	prefix        string
	consumer      broker.Consumer
	inspector     broker.Inspector
	meters        *metrics.Registry
	handler       *unmatchedHandler
	store         *countingStore
	db            *sql.DB
	size, buffer  int
	outDir        string
}

func redisScenario(
	t *testing.T, cli *goredis.Client, store *countingStore,
	db *sql.DB, outDir string, size, buffer int,
) scenarioResult {
	t.Helper()
	uri := testutil.RequireEnv(t, "TEST_REDIS_URI")
	stream := testutil.UniqueName(t, "benchrd")
	const group = "benchgroup"
	prefix := "relay:invocation:" + redispkg.EncodeComponent(stream) +
		":" + redispkg.EncodeComponent(group) + ":"

	backend := openRedisBackend(t, cli, uri, stream, group, prefix)

	meters := metrics.New()
	handler := &unmatchedHandler{meters: meters}
	consumer := backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          "benchconsumer",
		Log:               testutil.DiscardLogger(),
		Metrics:           meters,
		MaxBufferedEvents: buffer,
		MaxEventBytes:     maxEventBytes,
		DLQStore:          store,
	})

	env := redisRunEnv{
		cli: cli, stream: stream, group: group, prefix: prefix,
		consumer: consumer, inspector: backend.NewDeliveryInspector(),
		meters: meters, handler: handler, store: store, db: db,
		size: size, buffer: buffer, outDir: outDir,
	}

	res := scenarioResult{broker: "redis", size: size, buffer: buffer}
	return runBrokerRuns(t, outDir, res, func(run int) runResult {
		return redisRun(t, env, run)
	})
}

type redisPublishedIDs struct {
	first, mid, last string
}

func publishRedisBatch(
	t *testing.T, cli *goredis.Client, stream string, size int,
) (redisPublishedIDs, time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout(size))
	defer cancel()
	var ids redisPublishedIDs
	start := time.Now()
	for i := 0; i < size; i++ {
		id, err := cli.XAdd(ctx, &goredis.XAddArgs{
			Stream: stream,
			Values: map[string]any{"value": benchPayload},
		}).Result()
		if err != nil {
			t.Fatalf("publish %d/%d: %v", i+1, size, err)
		}
		if i == 0 {
			ids.first = id
		}
		if i == size/2 {
			ids.mid = id
		}
		ids.last = id
	}
	return ids, time.Since(start)
}

func waitRedisSettled(
	t *testing.T, env redisRunEnv, size int, initialMem int64,
) (settleDur time.Duration, memPeak, pending int64, timedOut bool) {
	t.Helper()
	settleStart := time.Now()
	memPeak = initialMem
	pending = -1
	deadline := time.Now().Add(settleTimeout(size))
	polls := 0
	for {
		pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
		summary, err := env.cli.XPending(pctx, env.stream, env.group).Result()
		pcancel()
		if err == nil {
			pending = summary.Count
			if summary.Count == 0 && env.handler.calls.Load() == int64(size) {
				break
			}
		}
		if time.Now().After(deadline) {
			return 0, memPeak, pending, true
		}
		polls++
		if polls%10 == 0 {
			if mem := redisUsedMemory(t, env.cli); mem > memPeak {
				memPeak = mem
			}
		}
		time.Sleep(pollInterval)
	}
	return time.Since(settleStart), memPeak, pending, false
}

func finalRedisPending(
	t *testing.T, cli *goredis.Client, stream, group string,
) *goredis.XPending {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	summary, err := cli.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("final XPending: %v", err)
	}
	return summary
}

func redisRun(t *testing.T, env redisRunEnv, run int) runResult {
	t.Helper()
	size := env.size

	keysBefore := countInvocationKeys(t, env.cli, env.prefix)
	pgBefore := pgSnapshot(t, env.db, env.store)
	infoBefore := snapshotRedis(t, env.cli)
	cpuBefore, cpuHave := processCPUSeconds()
	var msBefore, msAfter runtime.MemStats
	runtime.ReadMemStats(&msBefore)
	recvBefore := env.meters.Counter(metrics.MetricEventsReceived)
	unmatchedBefore := env.meters.Counter(metrics.MetricEventsUnmatched)
	env.handler.prepare(int64(size))

	stopCPU := measuredRunCPUProfile(t, env.outDir, run,
		fmt.Sprintf("cpu-redis-%d-b%d-run%d.prof", env.size, env.buffer, run))
	defer stopCPU()

	// Publish the whole batch first so publication and settlement throughput
	// are measured as separate phases.
	ids, pubDur := publishRedisBatch(t, env.cli, env.stream, size)

	consumeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- env.consumer.Consume(consumeCtx, env.handler.handle) }()

	settleDur, memPeak, pending, timedOut := waitRedisSettled(
		t, env, size, infoBefore.mem)
	if timedOut {
		cancel()
		t.Fatalf("redis settle timeout: calls=%d pending=%d marksOKΔ=%d "+
			"missingState=%d claimErrs=%d",
			env.handler.calls.Load(), pending,
			env.store.markOK.Load()-pgBefore.marksOK,
			env.handler.missingState.Load(), env.handler.claimErrs.Load())
	}
	cancel()
	joinConsumer(t, done)

	requireCleanDispatch(t, env.handler, env.meters, size,
		recvBefore, unmatchedBefore)

	finalSummary := finalRedisPending(t, env.cli, env.stream, env.group)
	samples := requireSettledSamples(t, env.inspector, env.stream, env.group,
		[]string{ids.first, ids.mid, ids.last})

	pgAfter := pgSnapshot(t, env.db, env.store)
	rowsDelta := pgAfter.rows - pgBefore.rows
	if rowsDelta != 0 {
		t.Fatalf("dead-letter rows grew by %d for an unmatched workload, "+
			"want 0", rowsDelta)
	}
	marksDelta := pgAfter.marksOK - pgBefore.marksOK
	if marksDelta != 0 {
		t.Fatalf("PostgreSQL settlement marks = %d on the Redis path, "+
			"want 0", marksDelta)
	}
	keysAfter := countInvocationKeys(t, env.cli, env.prefix)
	keysDelta := keysAfter - keysBefore
	if keysDelta != int64(size) {
		t.Fatalf("invocation-state key delta = %d, want %d", keysDelta, size)
	}
	if saves := env.store.saves.Load(); saves != 0 {
		t.Fatalf("dead-letter rows written = %d, want 0 for an unmatched "+
			"workload", saves)
	}

	infoAfter := snapshotRedis(t, env.cli)
	if mem := infoAfter.mem; mem > memPeak {
		memPeak = mem
	}
	runtime.ReadMemStats(&msAfter)
	runnerCPU := -1.0
	if cpuHave {
		cpuAfter, ok := processCPUSeconds()
		if ok {
			runnerCPU = cpuAfter - cpuBefore
		}
	}

	return runResult{
		broker: "redis", size: env.size, buffer: env.buffer,
		run: run, warmup: run < warmupRuns,
		pubDur: pubDur, settleDur: settleDur,
		pubRate: rate(size, pubDur), settleRate: rate(size, settleDur),
		calls:     env.handler.calls.Load(),
		keysDelta: keysDelta, rowsDelta: rowsDelta, marksOKDelta: marksDelta,
		marksMillis:     float64(pgAfter.marksNanos-pgBefore.marksNanos) / 1e6,
		pgXactDelta:     pgAfter.xactCommit - pgBefore.xactCommit,
		redisCmds:       cmdDelta(infoBefore.cmds, infoAfter.cmds),
		brokerCPU:       infoAfter.cpuSec - infoBefore.cpuSec,
		varzInMsgsDelta: -1,
		brokerMemPeak:   memPeak,
		runnerCPU:       runnerCPU,
		runnerAlloc:     msAfter.TotalAlloc - msBefore.TotalAlloc,
		heapEnd:         msAfter.HeapAlloc,
		samplesSettled:  samples,
		pendingFinal:    finalSummary.Count,
		notes: fmt.Sprintf("pg xactΔ=%d tupΔ=%d gcΔ=%d",
			pgAfter.xactCommit-pgBefore.xactCommit,
			pgAfter.tuplesUpd-pgBefore.tuplesUpd,
			msAfter.NumGC-msBefore.NumGC),
	}
}
