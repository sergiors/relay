//go:build benchmark

package benchmarks

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"relay/internal/testutil"
)

// benchPayload is the single logical event every run publishes. It is a plain
// JSON object with no schedule, Debezium, or tombstone shape, so the envelope
// decoder yields an ordinary event that matches nothing: every delivery takes
// the shared unmatched settlement path on both brokers.
const benchPayload = `{"bench":{"kind":"unmatched","phase":"10_1b"}}`

const (
	// warmupRuns and measuredRuns fix the run protocol: one warmup run warms
	// server and client caches, then three measured runs feed the medians.
	warmupRuns   = 1
	measuredRuns = 3

	baselineBuffer = 16

	maxEventBytes = 1 << 20
	pollInterval  = 200 * time.Millisecond
)

// benchSizes is the fixed workload: no environment input selects sizes, so
// every invocation runs the identical matrix.
var benchSizes = []int{10000, 100000}

func TestBrokerBenchmark(t *testing.T) {
	detail := os.Getenv("BENCHMARK_DETAIL") == "1"
	outDir := ""
	if detail {
		outDir = benchOutDir(t)
		// Block-profile sampling rate: one recorded sample per 50µs of aggregate
		// blocking, high enough to stay cheap inside timed runs.
		runtime.SetBlockProfileRate(int(50 * time.Microsecond))
	}

	stateDSN := testutil.NewStateDSN(t)
	store := newCountingStore(testutil.OpenState(t, stateDSN))
	db, err := sql.Open("pgx", stateDSN)
	if err != nil {
		t.Fatalf("open persistence probe: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var results []scenarioResult

	t.Run("redis", func(t *testing.T) {
		cli := testutil.RequireRedis(t)
		for _, size := range benchSizes {
			t.Run(fmt.Sprintf("size_%d_b%d", size, baselineBuffer),
				func(t *testing.T) {
					results = append(results, redisScenario(
						t, cli, store, db, outDir, size, baselineBuffer))
				})
		}
	})

	t.Run("nats", func(t *testing.T) {
		uri := testutil.RequireEnv(t, "TEST_NATS_URI")
		for _, size := range benchSizes {
			t.Run(fmt.Sprintf("size_%d_b%d", size, baselineBuffer),
				func(t *testing.T) {
					results = append(results, natsScenario(
						t, uri, store, db, outDir, size, baselineBuffer))
				})
		}
	})

	if !detail {
		t.Log("\n" + renderConcise(results))
		return
	}
	writeStateProfiles(t, outDir)
	summary := renderSummary(results)
	t.Log("\n" + summary)
	summaryPath := filepath.Join(outDir, "summary.md")
	if err := os.WriteFile(summaryPath, []byte(summary), 0o644); err != nil {
		t.Errorf("write summary: %v", err)
	} else {
		t.Logf("summary written to %s", summaryPath)
	}
}

func runBrokerRuns(
	t *testing.T, outDir string, res scenarioResult,
	run func(int) runResult,
) scenarioResult {
	t.Helper()
	for runIndex := 0; runIndex < warmupRuns+measuredRuns; runIndex++ {
		rr := run(runIndex)
		if outDir != "" {
			logRun(t, rr)
		}
		res.runs = append(res.runs, rr)
	}
	return finalizeScenario(res)
}

func publishTimeout(size int) time.Duration {
	return time.Minute + time.Duration(size/500)*time.Second
}

func settleTimeout(size int) time.Duration {
	return time.Minute + time.Duration(size/200)*time.Second
}

func rate(size int, d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return float64(size) / d.Seconds()
}
