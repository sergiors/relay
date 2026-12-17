//go:build benchmark

package benchmarks_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	goredis "github.com/redis/go-redis/v9"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	redispkg "relay/internal/broker/redis"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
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

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------

type runResult struct {
	broker       string
	size, buffer int
	run          int
	warmup       bool

	pubDur     time.Duration
	settleDur  time.Duration
	pubRate    float64
	settleRate float64

	calls        int64
	keysDelta    int64
	rowsDelta    int64
	marksOKDelta int64
	marksMillis  float64
	pgXactDelta  int64

	redisCmds map[string]int64

	varzInMsgsDelta int64   // NATS server received-messages delta; -1 for Redis
	brokerCPU       float64 // broker process CPU seconds during the run (Redis INFO); -1 n/a
	brokerMemPeak   int64   // peak broker memory bytes (INFO or /varz); -1 n/a

	runnerCPU   float64 // runner process CPU seconds during the run; -1 n/a
	runnerAlloc uint64
	heapEnd     uint64

	samplesSettled int
	pendingFinal   int64
	notes          string
}

type scenarioResult struct {
	broker        string
	size, buffer  int
	runs          []runResult
	medPubRate    float64
	medSettleRate float64
	medSettleDur  time.Duration
}

func finalizeScenario(res scenarioResult) scenarioResult {
	if len(res.runs) <= warmupRuns {
		return res
	}
	var pubRates, settleRates, settleDurs []float64
	for _, r := range res.runs[warmupRuns:] {
		pubRates = append(pubRates, r.pubRate)
		settleRates = append(settleRates, r.settleRate)
		settleDurs = append(settleDurs, float64(r.settleDur))
	}
	res.medPubRate = median(pubRates)
	res.medSettleRate = median(settleRates)
	res.medSettleDur = time.Duration(median(settleDurs))
	return res
}

func median(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

func renderConcise(results []scenarioResult) string {
	var b strings.Builder
	b.WriteString("# Relay broker unmatched-delivery benchmark\n\n")
	b.WriteString("| Broker | Events | Buffer | Publish med (msg/s) | Settle med (msg/s) | " +
		"Settle completion | PG marks/event | Runner CPU (s) | Runner alloc (MB) | Correctness |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		var marks, cpus, allocs []float64
		correctness := "settled"
		for _, run := range r.runs[warmupRuns:] {
			marks = append(marks, float64(run.marksOKDelta)/float64(r.size))
			cpus = append(cpus, run.runnerCPU)
			allocs = append(allocs, megabytes(run.runnerAlloc))
		}
		for _, run := range r.runs {
			if run.samplesSettled < 3 || run.pendingFinal != 0 ||
				run.rowsDelta != 0 || run.marksOKDelta != 0 {
				correctness = "NOT SETTLED (see detail)"
			}
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %.0f | %.0f | %s | %.2f | %s | %.1f | %s |\n",
			r.broker, r.size, r.buffer, r.medPubRate, r.medSettleRate,
			r.medSettleDur.Round(time.Millisecond),
			median(marks), formatSeconds(median(cpus)), median(allocs), correctness)
	}
	return b.String()
}

func renderSummary(results []scenarioResult) string {
	var b strings.Builder
	b.WriteString("# Relay broker unmatched-delivery benchmark\n\n")
	b.WriteString("Identical unmatched JSON on both brokers; one warmup run plus 3 measured " +
		"runs per scenario; medians of the measured runs.\n\n")

	b.WriteString("## Comparison (medians)\n\n")
	b.WriteString("| Broker | Events/run | Buffer | Publish median (msg/s) | " +
		"Settle median (msg/s) | Settle median (completion) | Correctness |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		correctness := "settled (samples 3/3, pending 0 every run)"
		for _, run := range r.runs {
			if run.samplesSettled < 3 || run.pendingFinal != 0 {
				correctness = "NOT SETTLED (see run detail)"
			}
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %.0f | %.0f | %s | %s |\n",
			r.broker, r.size, r.buffer, r.medPubRate, r.medSettleRate,
			r.medSettleDur.Round(time.Millisecond), correctness)
	}

	b.WriteString("\n## Per-run detail\n\n")
	b.WriteString("| Broker | Events | Buf | Run | Publish (s) | Publish (msg/s) | " +
		"Settle (s) | Settle (msg/s) | Calls | State keys Δ | DLQ rows Δ | " +
		"PG marks OK Δ | PG mark (ms) | PG xact Δ | Broker CPU (s) | Broker mem peak | " +
		"Runner CPU (s) | Runner alloc (MB) | Heap end (MB) | Notes |\n")
	b.WriteString("|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		for _, run := range r.runs {
			label := strconv.Itoa(run.run)
			if run.warmup {
				label = "warmup"
			}
			fmt.Fprintf(&b,
				"| %s | %d | %d | %s | %.2f | %.0f | %.2f | %.0f | %d | %d | %d | %d | %.1f | %d | %s | %s | %s | %.1f | %.1f | %s |\n",
				run.broker, run.size, run.buffer, label,
				run.pubDur.Seconds(), run.pubRate,
				run.settleDur.Seconds(), run.settleRate,
				run.calls, run.keysDelta, run.rowsDelta, run.marksOKDelta,
				run.marksMillis, run.pgXactDelta,
				formatSeconds(run.brokerCPU), formatBytes(run.brokerMemPeak),
				formatSeconds(run.runnerCPU),
				megabytes(run.runnerAlloc), megabytes(run.heapEnd),
				run.notes)
		}
	}

	b.WriteString("\n## Redis command deltas per run (INFO commandstats)\n\n")
	for _, r := range results {
		if r.broker != "redis" {
			continue
		}
		for _, run := range r.runs {
			if run.redisCmds == nil {
				continue
			}
			fmt.Fprintf(&b, "- redis size=%d buf=%d run=%d: %s\n",
				run.size, run.buffer, run.run, formatCmds(run.redisCmds))
		}
	}

	b.WriteString("\n## Operation evidence: measured vs source-derived\n\n")
	b.WriteString("- Measured per run: Redis `INFO commandstats` deltas (server-side " +
		"command counts inside the run window, including this harness's own " +
		"INFO/SCAN/XINFO polls), PostgreSQL settlement-mark successes and " +
		"elapsed time (test-instrumented store wrapper), `count(*)` dead-letter " +
		"row deltas (schema-isolated), NATS `/varz` aggregate samples, publishes, " +
		"and runner getrusage/memstats deltas.\n")
	b.WriteString("- Derived counters: NATS KV backing-stream message counts are " +
		"live-record counts (one retained revision per key, successful " +
		"creations) — they do NOT measure Get operations or CAS conflicts, " +
		"which are not instrumented. Redis invocation-key counts are live keys. " +
		"`pg_stat_database` deltas are database-wide and corroborate only.\n")
	b.WriteString("- Source-derived inventory (not measured here): the NATS " +
		"per-settlement sequence (KV state read, classification CAS, " +
		"settlement-authorization CAS, acknowledgment-intent write, DoubleAck, " +
		"evidence CAS with floor/readback, PostgreSQL mark skipped only when " +
		"durable state proves no rows) and Redis's three Lua scripts per " +
		"unmatched event (make-recoverable no-op, classification HSETNX, " +
		"generation-fenced ACK+retain) come from internal/broker/nats and " +
		"internal/broker/redis package code.\n\n")
	b.WriteString("Profiles: cpu-<broker>-<size>-b<buffer>-run<n>.prof per measured run, " +
		"plus heap.prof, allocs.prof, and block.prof for the whole process " +
		"(block sampled at 50µs per aggregated second; allocs is cumulative and " +
		"heap is an end-of-suite post-GC snapshot).\n")
	return b.String()
}

func formatSeconds(v float64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.2f", v)
}

func formatPercent(v float64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f%%", v)
}

func formatBytes(v int64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f", megabytes(uint64(v)))
}

func megabytes(bytes uint64) float64 {
	return float64(bytes) / (1 << 20)
}

func formatCmds(cmds map[string]int64) string {
	type kv struct {
		name string
		n    int64
	}
	pairs := make([]kv, 0, len(cmds))
	for name, n := range cmds {
		pairs = append(pairs, kv{name, n})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].n != pairs[j].n {
			return pairs[i].n > pairs[j].n
		}
		return pairs[i].name < pairs[j].name
	})
	parts := make([]string, 0, len(pairs))
	for _, p := range pairs {
		parts = append(parts, fmt.Sprintf("%s=%d", p.name, p.n))
	}
	return strings.Join(parts, " ")
}

func logRun(t *testing.T, r runResult) {
	t.Helper()
	label := strconv.Itoa(r.run)
	if r.warmup {
		label = "warmup"
	}
	t.Logf("run=%s broker=%s size=%d buf=%d publish=%.2fs (%.0f msg/s) "+
		"settle=%.2fs (%.0f msg/s) calls=%d keysΔ=%d rowsΔ=%d marksOKΔ=%d "+
		"markTime=%.1fms brokerCPU=%s runnerCPU=%s alloc=%.1fMB heapEnd=%.1fMB",
		label, r.broker, r.size, r.buffer,
		r.pubDur.Seconds(), r.pubRate, r.settleDur.Seconds(), r.settleRate,
		r.calls, r.keysDelta, r.rowsDelta, r.marksOKDelta, r.marksMillis,
		formatSeconds(r.brokerCPU), formatSeconds(r.runnerCPU),
		megabytes(r.runnerAlloc), megabytes(r.heapEnd))
	if len(r.redisCmds) > 0 {
		t.Logf("  redis command delta: %s", formatCmds(r.redisCmds))
	}
	if r.notes != "" {
		t.Logf("  notes: %s", r.notes)
	}
}

// ---------------------------------------------------------------------------
// Unmatched handler
// ---------------------------------------------------------------------------

// unmatchedHandler mirrors the production runner's unmatched-event path: the
// stream layer injects invocation state, the runner claims the one-time
// classification, bumps events_received/events_unmatched when the claim wins,
// and returns nil so the shared processor acknowledges the delivery. It also
// records a few production-emitted message IDs (first, middle, last delivery)
// so settlement inspection reads the exact identity strings the adapter built,
// including its bound resource generation.
type unmatchedHandler struct {
	meters       *metrics.Registry
	calls        atomic.Int64
	claimErrs    atomic.Int64
	dupClaims    atomic.Int64
	missingState atomic.Int64
	badEvents    atomic.Int64

	sampleSize atomic.Int64
	sampleMu   sync.Mutex
	sampleIDs  [3]string
	sampleSet  [3]bool
}

// prepare resets the per-run counters and selects which deliveries record
// their message ID for the sampled settlement inspection.
func (h *unmatchedHandler) prepare(size int64) {
	h.calls.Store(0)
	h.claimErrs.Store(0)
	h.dupClaims.Store(0)
	h.missingState.Store(0)
	h.badEvents.Store(0)
	h.sampleSize.Store(size)
	h.sampleMu.Lock()
	h.sampleIDs = [3]string{}
	h.sampleSet = [3]bool{}
	h.sampleMu.Unlock()
}

func (h *unmatchedHandler) handle(
	ctx context.Context, msgID string, event map[string]any,
) error {
	state, ok := invocation.StateFrom(ctx)
	if !ok {
		h.missingState.Add(1)
		return errors.New("benchmark handler: delivery carries no invocation state")
	}
	claimed, err := state.ClaimClassification()
	classify := true
	switch {
	case err != nil:
		h.claimErrs.Add(1)
		classify = false
	case !claimed:
		h.dupClaims.Add(1)
		classify = false
	}
	if classify {
		h.meters.Inc(metrics.MetricEventsReceived)
		h.meters.Inc(metrics.MetricEventsUnmatched)
	}
	if len(event) == 0 {
		h.badEvents.Add(1)
	}
	n := h.calls.Add(1)
	h.remember(n, msgID)
	return nil
}

func (h *unmatchedHandler) remember(n int64, msgID string) {
	size := h.sampleSize.Load()
	h.sampleMu.Lock()
	defer h.sampleMu.Unlock()
	switch {
	case n == 1 && !h.sampleSet[0]:
		h.sampleIDs[0], h.sampleSet[0] = msgID, true
	case size > 1 && n == size/2 && !h.sampleSet[1]:
		h.sampleIDs[1], h.sampleSet[1] = msgID, true
	case n == size && !h.sampleSet[2]:
		h.sampleIDs[2], h.sampleSet[2] = msgID, true
	}
}

func (h *unmatchedHandler) samples() []string {
	h.sampleMu.Lock()
	defer h.sampleMu.Unlock()
	ids := make([]string, 0, len(h.sampleSet))
	for i, ok := range h.sampleSet {
		if ok {
			ids = append(ids, h.sampleIDs[i])
		}
	}
	return ids
}

// ---------------------------------------------------------------------------
// Test-only instrumentation: counting dead-letter store
// ---------------------------------------------------------------------------

// countingStore wraps the real PostgreSQL-backed dlq.Store to count the
// database operations the settlement path issues. For the unmatched workload
// SaveDLQEntry and MarkDLQDeliverySettled must stay at zero on both brokers:
// durable state proves the unmatched workload persisted no dead-letter rows, so
// settlement skips the PostgreSQL mark entirely.
type countingStore struct {
	dlq.Store
	marks     atomic.Int64
	markOK    atomic.Int64
	markNanos atomic.Int64
	saves     atomic.Int64
}

func newCountingStore(inner dlq.Store) *countingStore {
	return &countingStore{Store: inner}
}

func (c *countingStore) SaveDLQEntry(
	ctx context.Context, entry dlq.Entry,
) (bool, error) {
	c.saves.Add(1)
	return c.Store.SaveDLQEntry(ctx, entry)
}

func (c *countingStore) MarkDLQDeliverySettled(
	ctx context.Context, deliveryID string, settledAt time.Time,
) error {
	c.marks.Add(1)
	start := time.Now()
	err := c.Store.MarkDLQDeliverySettled(ctx, deliveryID, settledAt)
	c.markNanos.Add(time.Since(start).Nanoseconds())
	if err == nil {
		c.markOK.Add(1)
	}
	return err
}

// ---------------------------------------------------------------------------
// Persistence probes
// ---------------------------------------------------------------------------

type pgSnap struct {
	rows       int64
	marksOK    int64
	marksNanos int64
	xactCommit int64
	tuplesUpd  int64
}

func pgSnapshot(t *testing.T, db *sql.DB, store *countingStore) pgSnap {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var s pgSnap
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM dlq`).Scan(&s.rows); err != nil {
		t.Fatalf("count dlq rows: %v", err)
	}
	if err := db.QueryRowContext(ctx,
		`SELECT COALESCE(xact_commit, 0), COALESCE(tup_updated, 0)
		   FROM pg_stat_database WHERE datname = current_database()`).
		Scan(&s.xactCommit, &s.tuplesUpd); err != nil {
		t.Fatalf("read pg_stat_database: %v", err)
	}
	s.marksOK = store.markOK.Load()
	s.marksNanos = store.markNanos.Load()
	return s
}

// ---------------------------------------------------------------------------
// Redis helpers
// ---------------------------------------------------------------------------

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
	info := redisServerInfo{cmds: map[string]int64{}}

	commandStats, err := cli.Info(ctx, "commandstats").Result()
	if err != nil {
		t.Fatalf("INFO commandstats: %v", err)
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
		t.Fatalf("INFO cpu: %v", err)
	}
	info.cpuSec = infoFloat(t, cpuInfo, "used_cpu_user") +
		infoFloat(t, cpuInfo, "used_cpu_sys")

	memInfo, err := cli.Info(ctx, "memory").Result()
	if err != nil {
		t.Fatalf("INFO memory: %v", err)
	}
	info.mem = int64(infoFloat(t, memInfo, "used_memory"))
	return info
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

func countInvocationKeys(t *testing.T, cli *goredis.Client, prefix string) int64 {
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

// ---------------------------------------------------------------------------
// Redis scenario
// ---------------------------------------------------------------------------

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
	for run := 0; run < warmupRuns+measuredRuns; run++ {
		rr := redisRun(t, env, run)
		if env.outDir != "" {
			logRun(t, rr)
		}
		res.runs = append(res.runs, rr)
	}
	return finalizeScenario(res)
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
	pubCtx, pubCancel := context.WithTimeout(context.Background(),
		publishTimeout(size))
	defer pubCancel()
	var firstID, midID, lastID string
	pubStart := time.Now()
	for i := 0; i < size; i++ {
		id, err := env.cli.XAdd(pubCtx, &goredis.XAddArgs{
			Stream: env.stream,
			Values: map[string]any{"value": benchPayload},
		}).Result()
		if err != nil {
			t.Fatalf("publish %d/%d: %v", i+1, size, err)
		}
		if i == 0 {
			firstID = id
		}
		if i == size/2 {
			midID = id
		}
		lastID = id
	}
	pubDur := time.Since(pubStart)
	pubCancel()

	consumeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- env.consumer.Consume(consumeCtx, env.handler.handle) }()

	settleStart := time.Now()
	memPeak := infoBefore.mem
	deadline := time.Now().Add(settleTimeout(size))
	var pending int64 = -1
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
			cancel()
			t.Fatalf("redis settle timeout: calls=%d pending=%d marksOKΔ=%d "+
				"missingState=%d claimErrs=%d",
				env.handler.calls.Load(), pending,
				env.store.markOK.Load()-pgBefore.marksOK,
				env.handler.missingState.Load(), env.handler.claimErrs.Load())
		}
		polls++
		if polls%10 == 0 {
			if mem := redisUsedMemory(t, env.cli); mem > memPeak {
				memPeak = mem
			}
		}
		time.Sleep(pollInterval)
	}
	settleDur := time.Since(settleStart)
	cancel()
	joinConsumer(t, done)

	requireCleanDispatch(t, env.handler, env.meters, size, recvBefore, unmatchedBefore)

	pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
	finalSummary, err := env.cli.XPending(pctx, env.stream, env.group).Result()
	pcancel()
	if err != nil {
		t.Fatalf("final XPending: %v", err)
	}

	ids := []string{firstID, midID, lastID}
	samples := requireSettledSamples(t, env.inspector, env.stream, env.group, ids)

	pgAfter := pgSnapshot(t, env.db, env.store)
	rowsDelta := pgAfter.rows - pgBefore.rows
	if rowsDelta != 0 {
		t.Fatalf("dead-letter rows grew by %d for an unmatched workload, want 0", rowsDelta)
	}
	marksDelta := pgAfter.marksOK - pgBefore.marksOK
	if marksDelta != 0 {
		t.Fatalf("PostgreSQL settlement marks = %d on the Redis path, want 0", marksDelta)
	}
	keysAfter := countInvocationKeys(t, env.cli, env.prefix)
	keysDelta := keysAfter - keysBefore
	if keysDelta != int64(size) {
		t.Fatalf("invocation-state key delta = %d, want %d", keysDelta, size)
	}
	if saves := env.store.saves.Load(); saves != 0 {
		t.Fatalf("dead-letter rows written = %d, want 0 for an unmatched workload", saves)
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

// ---------------------------------------------------------------------------
// NATS scenario
// ---------------------------------------------------------------------------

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
	stream := uniqueNATSName(t, "relay_events")
	subject := uniqueNATSName(t, "relay.events")
	durable := uniqueNATSName(t, "relay_workers")
	bucket := uniqueNATSName(t, "relay_state")

	conn, err := natsio.Connect(uri,
		natsio.Name("relay-broker-benchmark"),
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
		URI:             uri,
		NodeID:          uniqueNATSName(t, "node"),
		Stream:          stream,
		Subject:         subject,
		Consumer:        durable,
		KVBucket:        bucket,
		AckWait:         30 * time.Second,
		FetchWait:       250 * time.Millisecond,
		DuplicateWindow: time.Hour,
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
	kvHandle, err := js.Stream(ctx, "KV_"+bucket)
	if err != nil {
		t.Fatalf("bind invocation-state stream handle: %v", err)
	}

	meters := metrics.New()
	handler := &unmatchedHandler{meters: meters}
	consumer := backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          durable,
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
		js: js, streamHandle: streamHandle, kvHandle: kvHandle,
		stream: stream, subject: subject, durable: durable,
		inspector: backend.NewDeliveryInspector(),
		consumer:  consumer, meters: meters, handler: handler,
		store: store, db: db, probe: probe,
		size: size, buffer: buffer, outDir: outDir,
	}

	res := scenarioResult{broker: "nats", size: size, buffer: buffer}
	for run := 0; run < warmupRuns+measuredRuns; run++ {
		rr := natsRun(t, env, run)
		if env.outDir != "" {
			logRun(t, rr)
		}
		res.runs = append(res.runs, rr)
	}
	return finalizeScenario(res)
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
	memPeak := int64(-1)
	cpuPeak := float64(-1)
	if haveVarz {
		memPeak = baseVarz.memBytes
		cpuPeak = baseVarz.cpuPercent
	}

	stopCPU := measuredRunCPUProfile(t, env.outDir, run,
		fmt.Sprintf("cpu-nats-%d-b%d-run%d.prof", env.size, env.buffer, run))
	defer stopCPU()

	pubCtx, pubCancel := context.WithTimeout(context.Background(),
		publishTimeout(size))
	defer pubCancel()
	pubStart := time.Now()
	for i := 0; i < size; i++ {
		if _, err := env.js.Publish(pubCtx, env.subject, []byte(benchPayload)); err != nil {
			t.Fatalf("publish %d/%d: %v", i+1, size, err)
		}
	}
	pubDur := time.Since(pubStart)
	pubCancel()

	consumeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- env.consumer.Consume(consumeCtx, env.handler.handle) }()

	settleStart := time.Now()
	deadline := time.Now().Add(settleTimeout(size))
	var lastInfo *jetstream.ConsumerInfo
	var lastInfoErr error
	polls := 0
	for {
		ictx, icancel := context.WithTimeout(context.Background(), 5*time.Second)
		info, err := env.consumerInfo(ictx)
		icancel()
		if err == nil {
			lastInfo, lastInfoErr = info, nil
			if info.NumPending == 0 && info.NumAckPending == 0 &&
				env.handler.calls.Load() == int64(size) {
				break
			}
		} else {
			lastInfoErr = err
		}
		if time.Now().After(deadline) {
			cancel()
			pending, ackPending := any("unknown"), any("unknown")
			if lastInfo != nil {
				pending, ackPending = lastInfo.NumPending, lastInfo.NumAckPending
			}
			t.Fatalf("nats settle timeout: calls=%d marksOKΔ=%d missingState=%d "+
				"claimErrs=%d pending=%v ackPending=%v last info error=%v",
				env.handler.calls.Load(),
				env.store.markOK.Load()-pgBefore.marksOK,
				env.handler.missingState.Load(), env.handler.claimErrs.Load(),
				pending, ackPending, lastInfoErr)
		}
		polls++
		if polls%5 == 0 {
			if sample, ok := env.probe.fetch(); ok {
				if sample.memBytes > memPeak {
					memPeak = sample.memBytes
				}
				if sample.cpuPercent > cpuPeak {
					cpuPeak = sample.cpuPercent
				}
			}
		}
		time.Sleep(pollInterval)
	}
	settleDur := time.Since(settleStart)
	finalVarz, finalVarzOK := env.probe.fetch()
	if finalVarzOK {
		if finalVarz.memBytes > memPeak {
			memPeak = finalVarz.memBytes
		}
		if finalVarz.cpuPercent > cpuPeak {
			cpuPeak = finalVarz.cpuPercent
		}
	}
	cancel()
	joinConsumer(t, done)

	requireCleanDispatch(t, env.handler, env.meters, size, recvBefore, unmatchedBefore)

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
	samples := requireSettledSamples(t, env.inspector, env.stream, env.durable, ids)

	pgAfter := pgSnapshot(t, env.db, env.store)
	rowsDelta := pgAfter.rows - pgBefore.rows
	if rowsDelta != 0 {
		t.Fatalf("dead-letter rows grew by %d for an unmatched workload, want 0", rowsDelta)
	}
	marksDelta := pgAfter.marksOK - pgBefore.marksOK
	if marksDelta != 0 {
		t.Fatalf("PostgreSQL settlement marks = %d, want 0 for an unmatched workload", marksDelta)
	}
	keysAfter := kvMessages(t, env.kvHandle)
	keysDelta := int64(keysAfter - keysBefore)
	if keysDelta != int64(size) {
		t.Fatalf("invocation-state KV entry delta = %d, want %d", keysDelta, size)
	}
	if saves := env.store.saves.Load(); saves != 0 {
		t.Fatalf("dead-letter rows written = %d, want 0 for an unmatched workload", saves)
	}

	runtime.ReadMemStats(&msAfter)
	runnerCPU := -1.0
	if cpuHave {
		cpuAfter, ok := processCPUSeconds()
		if ok {
			runnerCPU = cpuAfter - cpuBefore
		}
	}
	inMsgsDelta := int64(-1)
	if haveVarz && finalVarzOK {
		inMsgsDelta = finalVarz.inMsgs - baseVarz.inMsgs
	}

	return runResult{
		broker: "nats", size: env.size, buffer: env.buffer,
		run: run, warmup: run < warmupRuns,
		pubDur: pubDur, settleDur: settleDur,
		pubRate: rate(size, pubDur), settleRate: rate(size, settleDur),
		calls:     env.handler.calls.Load(),
		keysDelta: keysDelta, rowsDelta: rowsDelta, marksOKDelta: marksDelta,
		marksMillis:     float64(pgAfter.marksNanos-pgBefore.marksNanos) / 1e6,
		pgXactDelta:     pgAfter.xactCommit - pgBefore.xactCommit,
		brokerCPU:       -1,
		varzInMsgsDelta: inMsgsDelta,
		brokerMemPeak:   memPeak,
		runnerCPU:       runnerCPU,
		runnerAlloc:     msAfter.TotalAlloc - msBefore.TotalAlloc,
		heapEnd:         msAfter.HeapAlloc,
		samplesSettled:  samples,
		pendingFinal:    int64(finalInfo.NumPending),
		notes: fmt.Sprintf("delivered=%d redelivered=%d varz cpu max=%s varzInMsgsΔ=%d pg xactΔ=%d",
			finalInfo.Delivered.Consumer, finalInfo.NumRedelivered,
			formatPercent(cpuPeak), inMsgsDelta,
			pgAfter.xactCommit-pgBefore.xactCommit),
	}
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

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

// benchSizes is the fixed workload: no environment input selects sizes, so
// every invocation runs the identical matrix.
var benchSizes = []int{10000, 100000}

func benchOutDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join("artifacts",
		fmt.Sprintf("relay-broker-bench-%d", time.Now().UnixNano()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create artifact directory: %v", err)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("resolve artifact directory: %v", err)
	}
	t.Logf("benchmark artifacts: %s", abs)
	return abs
}

// measuredRunCPUProfile starts a CPU profile for a measured run only; the
// warmup run keeps the artifact set lean. The returned stop function is a
// no-op when profiling did not start, so deferring it is always safe.
func measuredRunCPUProfile(
	t *testing.T, outDir string, run int, name string,
) func() {
	t.Helper()
	if outDir == "" || run < warmupRuns {
		return func() {}
	}
	return startRunCPUProfile(t, outDir, name)
}

func startRunCPUProfile(t *testing.T, outDir, name string) func() {
	t.Helper()
	f, err := os.Create(filepath.Join(outDir, name))
	if err != nil {
		t.Logf("cpu profile %s not created: %v", name, err)
		return func() {}
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		t.Logf("cpu profile %s not started: %v", name, err)
		_ = f.Close()
		return func() {}
	}
	return func() {
		pprof.StopCPUProfile()
		_ = f.Close()
	}
}

func writeStateProfiles(t *testing.T, outDir string) {
	t.Helper()
	runtime.GC()
	for _, kind := range []string{"heap", "allocs", "block"} {
		p := pprof.Lookup(kind)
		if p == nil {
			continue
		}
		f, err := os.Create(filepath.Join(outDir, kind+".prof"))
		if err != nil {
			t.Logf("profile %s not created: %v", kind, err)
			continue
		}
		if err := p.WriteTo(f, 0); err != nil {
			t.Logf("profile %s not written: %v", kind, err)
		}
		_ = f.Close()
	}
	t.Logf("wrote heap, allocs, and block profiles to %s", outDir)
}

// processCPUSeconds returns this process's cumulative CPU seconds through
// getrusage, so each run can report the runner's own CPU cost as a delta.
func processCPUSeconds() (float64, bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false
	}
	user := float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6
	sys := float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6
	return user + sys, true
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

func requireCleanDispatch(
	t *testing.T, h *unmatchedHandler, meters *metrics.Registry,
	size int, recvBefore, unmatchedBefore int64,
) {
	t.Helper()
	if got := h.calls.Load(); got != int64(size) {
		t.Fatalf("handler calls = %d, want exactly %d "+
			"(duplicates mean redelivery; a shortfall means undelivered work)",
			got, size)
	}
	for _, c := range []struct {
		name string
		v    int64
	}{
		{"deliveries without invocation state", h.missingState.Load()},
		{"classification claim errors", h.claimErrs.Load()},
		{"duplicate classification claims", h.dupClaims.Load()},
		{"empty decoded events", h.badEvents.Load()},
	} {
		if c.v != 0 {
			t.Fatalf("%s = %d, want 0", c.name, c.v)
		}
	}
	recv := meters.Counter(metrics.MetricEventsReceived) - recvBefore
	unmatched := meters.Counter(metrics.MetricEventsUnmatched) - unmatchedBefore
	if recv != int64(size) || unmatched != int64(size) {
		t.Fatalf("classification deltas = received %d / unmatched %d, want %d each",
			recv, unmatched, size)
	}
}

// joinConsumer waits for the cancelled consume loop to drain every in-flight
// delivery, which is what proves the post-settlement window is quiet.
func joinConsumer(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Consume returned after settlement: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("consumer did not stop after settlement")
	}
}

func requireSettledSamples(
	t *testing.T, inspector broker.Inspector,
	source, group string, ids []string,
) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	settled := 0
	var notSettled []string
	for _, id := range ids {
		disposition, err := inspector.Inspect(ctx, source, group, id)
		if err != nil {
			t.Fatalf("Inspect %s: %v", id, err)
		}
		if disposition == delivery.Settled {
			settled++
		} else {
			notSettled = append(notSettled, fmt.Sprintf("%s=%s", id, disposition))
		}
	}
	if settled != len(ids) {
		t.Fatalf("sampled inspection settled %d/%d: %s",
			settled, len(ids), strings.Join(notSettled, ", "))
	}
	return settled
}

// ---------------------------------------------------------------------------
// NATS server monitoring probe (best effort)
// ---------------------------------------------------------------------------

type varzSample struct {
	cpuPercent float64
	memBytes   int64
	inMsgs     int64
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
		CPU    float64 `json:"cpu"`
		Mem    int64   `json:"mem"`
		InMsgs int64   `json:"in_msgs"`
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
