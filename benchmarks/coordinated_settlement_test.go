//go:build benchmark

package benchmarks

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"relay/internal/broker/redis"
	"relay/internal/state"
	"relay/internal/testutil"
)

// TestCoordinatedSettlementBenchmark measures the current embedded production
// Redis atomic ACK script directly, with the PostgreSQL shared desired lock
// wrapped around it for coordinated cases. It does not measure Worker
// processing or DLQ work. This harness remains single-run per cell, unlike
// the settlement benchmark's warm-up plus three measured runs.
func TestCoordinatedSettlementBenchmark(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Minute)
	defer cancel()
	testutil.RequireEnv(t, "TEST_REDIS_URI")
	dbURI := testutil.RequireEnv(t, "TEST_DATABASE_URI")
	client := testutil.RequireRedis(t)
	st, err := state.Open(ctx, state.Options{DSN: dbURI, Logger: testutil.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	published, err := st.PublishDeploymentDesired(ctx, state.DeploymentPublishRequest{
		Desired: state.DeploymentDesired{
			Commit:     "0123456789abcdef0123456789abcdef01234567",
			Repository: "https://benchmark.invalid/relay", Ref: "main",
		},
		ExpectedGeneration: -1,
	})
	if err != nil {
		t.Fatal(err)
	}

	luaDir := filepath.Join("..", "internal", "broker", "redis", "lua")
	helpers, err := os.ReadFile(filepath.Join(luaDir, "invocation_helpers.lua"))
	if err != nil {
		t.Fatal(err)
	}
	streamHelpers, err := os.ReadFile(filepath.Join(luaDir, "stream_helpers.lua"))
	if err != nil {
		t.Fatal(err)
	}
	ack, err := os.ReadFile(filepath.Join(luaDir, "ack_and_retain_terminal.lua"))
	if err != nil {
		t.Fatal(err)
	}
	// Mirror the production composition in invocation_scripts.go.
	script := goredis.NewScript(string(helpers) + "\n" +
		string(streamHelpers) + "\n" + string(ack))
	const group, consumer = "benchcoordgroup", "benchcoordconsumer"
	stream := testutil.UniqueName(t, "coordsettle")
	if err := client.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		t.Fatal(err)
	}
	_, groupGeneration, err := redis.EnsureGroupGeneration(ctx, client, stream, group)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Del(context.Background(), stream, redis.GroupGenerationKey(stream, group)).Err() })

	for _, concurrency := range []int{1, 4, 8, 16, 32, 64} {
		for _, cardinality := range []int{0, 1, 3, 10} {
			for _, mode := range []string{"standalone", "generation_match"} {
				t.Run(fmt.Sprintf("workers_%d/n_%d/%s", concurrency, cardinality, mode), func(t *testing.T) {
					runCoordinatedSettlementCell(t, ctx, client, st, script, stream, group, consumer, groupGeneration, published.Desired.Generation, concurrency, cardinality, mode)
				})
			}
		}
	}
	for _, mode := range []string{"remove_completed", "stale_marker"} {
		t.Run(mode, func(t *testing.T) {
			runCoordinatedSettlementCell(t, ctx, client, st, script, stream, group, consumer, groupGeneration, published.Desired.Generation, 1, 0, mode)
		})
	}
}

func runCoordinatedSettlementCell(t *testing.T, ctx context.Context, client *goredis.Client, st *state.State, script *goredis.Script, stream, group, consumer, groupGeneration string, generation int64, workers, cardinality int, mode string) {
	t.Helper()
	const ops = 64
	total := workers * ops
	ids := make([]string, total)
	keys := make([]string, total)
	matched := make([]any, cardinality)
	for i := range matched {
		matched[i] = fmt.Sprintf("benchapp%04d/handler", i)
	}
	pipe := client.Pipeline()
	for i := 0; i < total; i++ {
		pipe.XAdd(ctx, &goredis.XAddArgs{Stream: stream, Values: map[string]any{"value": "{}"}})
	}
	cmds, err := pipe.Exec(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, cmd := range cmds {
		ids[i] = cmd.(*goredis.StringCmd).Val()
	}
	read, err := client.XReadGroup(ctx, &goredis.XReadGroupArgs{Group: group, Consumer: consumer, Streams: []string{stream, ">"}, Count: int64(total)}).Result()
	readCount := 0
	for _, batch := range read {
		readCount += len(batch.Messages)
	}
	if err != nil || len(read) != 1 || readCount != total {
		t.Fatalf("read fixture: streams=%d count=%d want=%d err=%v", len(read), readCount, total, err)
	}
	pipe = client.Pipeline()
	for i, id := range ids {
		keys[i] = redis.InvocationStateKey(stream, group, id)
		fields := []any{"__classification", "1"}
		if mode == "remove_completed" || mode == "stale_marker" {
			markerGeneration := generation
			if mode == "stale_marker" {
				markerGeneration++
			}
			fields = append(fields, "removed/handler", "ok", "__generation:removed/handler", strconv.FormatInt(markerGeneration, 10))
		}
		for j := 0; j < cardinality; j++ {
			invocation := fmt.Sprintf("benchapp%04d/handler", j)
			markerGeneration := int64(0)
			if mode != "standalone" {
				markerGeneration = generation
			}
			fields = append(fields, invocation, "ok", "__generation:"+invocation, strconv.FormatInt(markerGeneration, 10))
		}
		pipe.HSet(ctx, keys[i], fields...)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p := client.Pipeline()
		p.XAck(context.Background(), stream, group, ids...)
		p.XDel(context.Background(), stream, ids...)
		p.Del(context.Background(), keys...)
		_, _ = p.Exec(context.Background())
	})

	latencies := make([]time.Duration, total)
	start := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, total)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for n := 0; n < ops; n++ {
				i := worker*ops + n
				begin := time.Now()
				run := func(desired state.DeploymentDesired, found bool) error {
					if mode != "standalone" && (!found || desired.Generation != generation) {
						return fmt.Errorf("desired generation=%d found=%v, want %d", desired.Generation, found, generation)
					}
					want := int64(0)
					eligible := int64(0)
					if mode != "standalone" {
						want = generation
						eligible = 1
					}
					matchedCount := cardinality
					if mode == "remove_completed" || mode == "stale_marker" {
						matchedCount = 0
					}
					coordinated := int64(0)
					if mode != "standalone" {
						coordinated = 1
					}
					args := []any{group, ids[i], "__terminal", int64(60000), consumer, redis.AckReceiptField, int64(1), groupGeneration, int64(0), eligible, strconv.FormatInt(time.Now().UnixMilli(), 10), strconv.FormatInt(want, 10), coordinated, matchedCount}
					args = append(args, matched[:matchedCount]...)
					reply, err := script.Run(ctx, client, []string{keys[i], stream, redis.GroupGenerationKey(stream, group)}, args...).Slice()
					if err != nil {
						return err
					}
					status := redis.ToInt64(reply[0])
					if mode == "stale_marker" {
						if status != 5 {
							return fmt.Errorf("stale marker status=%d, want fail-closed refusal (5)", status)
						}
					} else if status != 0 {
						return fmt.Errorf("ACK status=%d", status)
					}
					return nil
				}
				if mode == "standalone" {
					errs <- run(state.DeploymentDesired{}, false)
				} else {
					errs <- st.WithDeploymentDesiredSharedLock(ctx, run)
				}
				latencies[i] = time.Since(begin)
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	wall := time.Since(start)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	q := func(p float64) time.Duration { return latencies[int(float64(len(latencies)-1)*p)] }
	if mode != "stale_marker" {
		pending, err := client.XPending(ctx, stream, group).Result()
		if err != nil || pending.Count != 0 {
			t.Fatalf("pending=%v err=%v; want settled", pending, err)
		}
	} else {
		pending, err := client.XPending(ctx, stream, group).Result()
		if err != nil || pending.Count != int64(total) {
			t.Fatalf("pending=%v err=%v; want %d", pending, err, total)
		}
	}
	if mode == "remove_completed" || mode == "stale_marker" {
		field, generationField := "removed/handler", "__generation:removed/handler"
		marker, err := client.HExists(ctx, keys[0], field).Result()
		if err != nil {
			t.Fatal(err)
		}
		generationMarker, err := client.HExists(ctx, keys[0], generationField).Result()
		if err != nil {
			t.Fatal(err)
		}
		if mode == "remove_completed" && (marker || generationMarker) {
			t.Fatalf("retired marker remains: field=%v generation=%v", marker, generationMarker)
		}
		if mode == "stale_marker" && (!marker || !generationMarker) {
			t.Fatalf("stale marker was modified: field=%v generation=%v", marker, generationMarker)
		}
	}
	stats := "unavailable (state.State does not expose database/sql DBStats)"
	outcome := "settled"
	if mode == "stale_marker" {
		outcome = "refused_pending"
	}
	t.Logf("workers=%d cardinality=%d mode=%s outcome=%s ops=%d TPS=%.0f latency_us p50=%.2f p95=%.2f p99=%.2f mean=%.2f postgres_db_stats=%s", workers, cardinality, mode, outcome, total, float64(total)/wall.Seconds(), float64(q(.50))/float64(time.Microsecond), float64(q(.95))/float64(time.Microsecond), float64(q(.99))/float64(time.Microsecond), float64(sumDurations(latencies))/float64(total)/float64(time.Microsecond), stats)
}

func sumDurations(values []time.Duration) time.Duration {
	var total time.Duration
	for _, value := range values {
		total += value
	}
	return total
}
