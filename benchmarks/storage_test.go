//go:build benchmark

package benchmarks_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	goredis "github.com/redis/go-redis/v9"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	redispkg "relay/internal/broker/redis"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

const (
	storagePayload = `{"bench":{"kind":"unmatched","phase":"10_3"}}`

	// storageRetention accelerates both brokers' production terminal retention
	// windows while keeping enough headroom to snapshot freshly settled state
	// before it expires.
	storageRetention = 60 * time.Second
	storageCycles    = 3

	storageGuardField = "relay_storage_guard"

	redisStorageConsumerName = "benchstorageconsumer"
	redisStorageTTLBatchSize = 500
)

// TestStorageLifecycleBenchmark measures invocation-state publication,
// settlement, terminal expiry/cleanup, and retention trimming on Redis and NATS
// over repeated cycles against the same test-owned resources and NATS KV
// bucket. It also asserts that protected, unsettled, unconfirmed, and
// not-yet-expired state is preserved by cleanup and trimming.
func TestStorageLifecycleBenchmark(t *testing.T) {
	detail := os.Getenv("BENCHMARK_DETAIL") == "1"
	outDir := ""
	if detail {
		outDir = benchOutDir(t)
	}

	var results []storageScenarioResult
	var guards []storageGuardResult

	t.Run("redis", func(t *testing.T) {
		t.Run("guards", func(t *testing.T) {
			cli := testutil.RequireRedis(t)
			guard := redisStorageGuard(t, cli)
			if detail {
				logStorageGuard(t, guard)
			}
			guards = append(guards, guard)
		})
		for _, size := range benchSizes {
			size := size
			t.Run(fmt.Sprintf("size_%d", size), func(t *testing.T) {
				cli := testutil.RequireRedis(t)
				res := redisStorageScenario(t, cli, size)
				if detail {
					logStorageScenario(t, res)
				}
				results = append(results, res)
			})
		}
	})

	t.Run("nats", func(t *testing.T) {
		uri := testutil.RequireEnv(t, "TEST_NATS_URI")
		t.Run("guards", func(t *testing.T) {
			guard := natsStorageGuard(t, uri)
			if detail {
				logStorageGuard(t, guard)
			}
			guards = append(guards, guard)
		})
		for _, size := range benchSizes {
			size := size
			t.Run(fmt.Sprintf("size_%d", size), func(t *testing.T) {
				res := natsStorageScenario(t, uri, size)
				if detail {
					logStorageScenario(t, res)
				}
				results = append(results, res)
			})
		}
	})

	if !detail {
		t.Log("\n" + renderStorageConcise(results, guards))
		return
	}
	summary := renderStorageSummary(results, guards)
	t.Log("\n" + summary)
	summaryPath := filepath.Join(outDir, "storage-summary.md")
	if err := os.WriteFile(summaryPath, []byte(summary), 0o644); err != nil {
		t.Errorf("write storage summary: %v", err)
	} else {
		t.Logf("storage summary written to %s", summaryPath)
	}
}

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------

type storageScenarioResult struct {
	broker string
	size   int
	cycles []storageCycleResult
}

type storageCycleResult struct {
	broker      string
	size, cycle int
	publishDur  time.Duration
	settleDur   time.Duration
	settleRate  float64

	redis *redisCycleMetrics
	nats  *natsCycleMetrics
}

type storageGuardResult struct {
	broker        string
	retention     time.Duration
	protected     bool
	unsettled     bool
	unconfirmed   bool
	notExpired    bool
	trimProtected bool
	notes         string
}

type redisCycleMetrics struct {
	keysBefore        redisKeyStats
	keysAfterSettle   redisKeyStats
	keysAfterExpiry   redisKeyStats
	keysAfterTrim     redisKeyStats
	memBefore         int64
	memAfterSettle    int64
	memAfterExpiry    int64
	memAfterTrim      int64
	streamBefore      redisStreamMetrics
	streamAfterSettle redisStreamMetrics
	streamAfterExpiry redisStreamMetrics
	streamAfterTrim   redisStreamMetrics
	expiryDur         time.Duration
	trimDur           time.Duration
	trimmed           int64
}

type natsCycleMetrics struct {
	retentionWait time.Duration
	cleanupDur    time.Duration
	cleanupPasses int
	// Per-pass durations partition cleanupDur into passes that delete terminal
	// records, reclaim tombstones, do both, or do neither; the residual is loop
	// overhead outside the timed CleanupInvocationState calls.
	cleanupTerminalDur     time.Duration
	cleanupTerminalPasses  int
	cleanupTombstoneDur    time.Duration
	cleanupTombstonePasses int
	cleanupCombinedDur     time.Duration
	cleanupCombinedPasses  int
	cleanupIdleDur         time.Duration
	cleanupIdlePasses      int
	cleanupLoopOverhead    time.Duration
	// Component durations returned by CleanupInvocationState, summed across
	// passes. Terminal/tombstone/combined enumeration isolate those pass
	// classes from exact-subject marker purges.
	cleanupEnumerationDur          time.Duration
	cleanupTerminalEnumerationDur  time.Duration
	cleanupTombstoneEnumerationDur time.Duration
	cleanupCombinedEnumerationDur  time.Duration
	cleanupRecordReadDur           time.Duration
	cleanupRecordDeleteDur         time.Duration
	cleanupMarkerPurgeDur          time.Duration
	cleanup                        brokernats.StateCleanup

	sourceMsgsAfterSettle  uint64
	sourceBytesAfterSettle uint64

	kvBefore       natsKVSample
	kvAfterSettle  natsKVSample
	kvAfterCleanup natsKVSample

	sampleHistory        int
	sampleHistoryLastOps string
	physicalDiskBytes    int64
}

type redisKeyStats struct {
	Live       int64
	TTL        int64
	Persistent int64
	Missing    int64
	Memory     int64
	TTLMin     time.Duration
	TTLMax     time.Duration
}

type redisStreamMetrics struct {
	Length int64
	Memory int64
	Info   map[string]string
}

type natsKVSample struct {
	Live                 int
	Terminal             int
	AuthorizedNoEvidence int
	CompleteUnsettled    int
	Protected            int
	OtherLive            int
	BackingMsgs          uint64
	BackingBytes         uint64
	HistoryLimit         int64
	SampleKey            string
	DerivedDeleteMarkers uint64
	Records              map[string]natsRecordSnapshot
}

type natsRecordSnapshot struct {
	Raw    []byte
	Record storageStateRecord
}

type storageStateRecord struct {
	Schema               int                          `json:"schema"`
	Classified           bool                         `json:"classified,omitempty"`
	Invocations          map[string]storageInvocation `json:"invocations,omitempty"`
	SettlementAuthorized bool                         `json:"settlement_authorized,omitempty"`
	AckIntent            *storageAckEvidence          `json:"ack_intent,omitempty"`
	AckEvidence          *storageAckEvidence          `json:"ack_evidence,omitempty"`
}

type storageInvocation struct {
	Attempt int    `json:"attempt"`
	Phase   string `json:"phase"`
}

type storageAckEvidence struct {
	StreamSequence uint64 `json:"stream_sequence"`
	AckedAtMillis  int64  `json:"acked_at_ms"`
}

// ---------------------------------------------------------------------------
// Storage-only dead-letter store (no database is required)
// ---------------------------------------------------------------------------

type storageDLQStore struct {
	mu    sync.Mutex
	saves int
	marks int
}

func newStorageDLQStore() *storageDLQStore { return &storageDLQStore{} }

func (s *storageDLQStore) SaveDLQEntry(context.Context, dlq.Entry) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saves++
	return false, nil
}

func (s *storageDLQStore) MarkDLQDeliverySettled(
	context.Context, string, time.Time,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marks++
	return nil
}

func (s *storageDLQStore) ListUnsettledDLQDeliveries(
	context.Context, string, int,
) ([]dlq.DeliveryRef, error) {
	return nil, nil
}

func (s *storageDLQStore) ListDLQEntries(context.Context) ([]dlq.Entry, error) {
	return nil, nil
}

func (s *storageDLQStore) GetDLQEntry(context.Context, string) (dlq.Entry, bool, error) {
	return dlq.Entry{}, false, nil
}

func (s *storageDLQStore) DeleteDLQEntry(context.Context, string) (bool, error) {
	return false, dlq.ErrEntryNotFound
}

func (s *storageDLQStore) ClaimDLQReplay(
	context.Context, string, time.Duration,
) (dlq.ReplayClaim, error) {
	return dlq.ReplayClaim{}, dlq.ErrEntryNotFound
}

func (s *storageDLQStore) ReleaseDLQReplay(context.Context, string, int64) error {
	return nil
}

func (s *storageDLQStore) DeleteDLQReplay(context.Context, string, int64) error {
	return nil
}

func (s *storageDLQStore) counts() (saves, marks int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves, s.marks
}

// ---------------------------------------------------------------------------
// Redis scenario
// ---------------------------------------------------------------------------

func redisStorageScenario(
	t *testing.T, cli *goredis.Client, size int,
) storageScenarioResult {
	t.Helper()
	uri := testutil.RequireEnv(t, "TEST_REDIS_URI")
	stream := testutil.UniqueName(t, "storageredis")
	const group = "benchstoragegroup"
	prefix := "relay:invocation:" + redispkg.EncodeComponent(stream) +
		":" + redispkg.EncodeComponent(group) + ":"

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

	trimmer := backend.NewTrimmer()
	inspector := backend.NewDeliveryInspector()
	store := newStorageDLQStore()

	res := storageScenarioResult{broker: "redis", size: size}
	for cycle := 0; cycle < storageCycles; cycle++ {
		res.cycles = append(res.cycles, redisStorageCycle(
			t, cli, stream, group, prefix, trimmer, inspector, store, size, cycle))
	}
	if saves, marks := store.counts(); saves != 0 || marks != 0 {
		t.Fatalf("unmatched storage workload touched the DLQ store: saves=%d marks=%d",
			saves, marks)
	}
	return res
}

func redisStorageCycle(
	t *testing.T,
	cli *goredis.Client,
	stream, group, prefix string,
	trimmer broker.Trimmer,
	inspector broker.Inspector,
	store *storageDLQStore,
	size, cycle int,
) storageCycleResult {
	t.Helper()
	ctx := context.Background()
	retention := storageRetention

	statsBefore := requireRedisKeyStats(t, ctx, cli, prefix)
	if statsBefore.Live != 0 {
		t.Fatalf("cycle %d started with %d live invocation keys, want 0",
			cycle, statsBefore.Live)
	}
	streamBefore := requireRedisStreamMetrics(t, ctx, cli, stream)
	memBefore := redisUsedMemory(t, cli)

	pubCtx, pubCancel := context.WithTimeout(context.Background(), publishTimeout(size))
	defer pubCancel()
	var lastID string
	pubStart := time.Now()
	for i := 0; i < size; i++ {
		id, err := cli.XAdd(pubCtx, &goredis.XAddArgs{
			Stream: stream,
			Values: map[string]any{"value": storagePayload},
		}).Result()
		if err != nil {
			t.Fatalf("publish %d/%d: %v", i+1, size, err)
		}
		lastID = id
	}
	pubDur := time.Since(pubStart)
	pubCancel()

	meters := metrics.New()
	handler := &unmatchedHandler{meters: meters}
	consumer := redispkg.NewConsumer(redispkg.ConsumerConfig{
		Client:              cli,
		Stream:              stream,
		Group:               group,
		Consumer:            redisStorageConsumerName,
		Block:               200 * time.Millisecond,
		ReclaimInterval:     time.Hour,
		MinPendingIdle:      time.Hour,
		MetricsInterval:     time.Hour,
		Log:                 testutil.DiscardLogger(),
		Metrics:             meters,
		MaxBufferedEvents:   baselineBuffer,
		MaxEventBytes:       maxEventBytes,
		InvocationRetention: &retention,
		DLQStore:            store,
	})
	handler.prepare(int64(size))
	recvBefore := meters.Counter(metrics.MetricEventsReceived)
	unmatchedBefore := meters.Counter(metrics.MetricEventsUnmatched)

	consumeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Consume(consumeCtx, handler.handle) }()

	settleStart := time.Now()
	deadline := time.Now().Add(settleTimeout(size))
	for {
		pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
		summary, err := cli.XPending(pctx, stream, group).Result()
		pcancel()
		if err == nil && summary.Count == 0 && handler.calls.Load() == int64(size) {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			joinConsumer(t, done)
			t.Fatalf("redis settle timeout: calls=%d pending=%d",
				handler.calls.Load(), summaryCount(summary))
		}
		time.Sleep(pollInterval)
	}
	settleDur := time.Since(settleStart)
	settledAt := time.Now()
	cancel()
	joinConsumer(t, done)
	requireCleanDispatch(t, handler, meters, size, recvBefore, unmatchedBefore)

	ids := handler.samples()
	if len(ids) > 0 {
		requireSettledSamples(t, inspector, stream, group, ids)
	}

	statsAfterSettle := requireRedisKeyStats(t, ctx, cli, prefix)
	if statsAfterSettle.Live != int64(size) || statsAfterSettle.TTL != int64(size) ||
		statsAfterSettle.Persistent != 0 {
		t.Fatalf("after settle keys = %+v, want %d live keys all with terminal TTL",
			statsAfterSettle, size)
	}
	streamAfterSettle := requireRedisStreamMetrics(t, ctx, cli, stream)
	memAfterSettle := redisUsedMemory(t, cli)

	testutil.WaitFor(t, storageRetention+30*time.Second,
		"redis terminal invocation-state TTL expiry", func() bool {
			stats, err := scanRedisKeyStats(context.Background(), cli, prefix)
			return err == nil && stats.Live == 0 && stats.TTL == 0 &&
				stats.Persistent == 0
		})
	expiryDur := time.Since(settledAt)
	statsAfterExpiry := requireRedisKeyStats(t, ctx, cli, prefix)
	if statsAfterExpiry.Live != 0 || statsAfterExpiry.Persistent != 0 {
		t.Fatalf("after terminal TTL expiry keys = %+v, want 0 live", statsAfterExpiry)
	}
	streamAfterExpiry := requireRedisStreamMetrics(t, ctx, cli, stream)
	memAfterExpiry := redisUsedMemory(t, cli)

	trimCtx, trimCancel := context.WithTimeout(context.Background(),
		time.Minute+time.Duration(size/1000)*time.Second)
	trimStart := time.Now()
	var trimmed int64
	for pass := 0; ; pass++ {
		if pass >= 100 {
			trimCancel()
			t.Fatalf("production ACKED trim did not converge after %d passes", pass)
		}
		removed, err := trimmer.TrimAcked(trimCtx, stream, nextStreamID(lastID))
		if err != nil {
			trimCancel()
			t.Fatalf("production ACKED trim (requires Redis 8.2+ XTRIM ... ACKED): %v", err)
		}
		trimmed += removed
		if removed == 0 {
			break
		}
		if err := trimCtx.Err(); err != nil {
			trimCancel()
			t.Fatalf("production ACKED trim context: %v", err)
		}
	}
	trimDur := time.Since(trimStart)
	trimCancel()
	streamAfterTrim := requireRedisStreamMetrics(t, ctx, cli, stream)
	if streamAfterTrim.Length != streamAfterExpiry.Length-trimmed {
		t.Fatalf("post-trim stream length = %d, want %d (%d - %d trimmed)",
			streamAfterTrim.Length, streamAfterExpiry.Length-trimmed,
			streamAfterExpiry.Length, trimmed)
	}
	statsAfterTrim := requireRedisKeyStats(t, ctx, cli, prefix)
	if statsAfterTrim.Live != 0 {
		t.Fatalf("trim changed invocation key count to %d, want 0",
			statsAfterTrim.Live)
	}
	memAfterTrim := redisUsedMemory(t, cli)

	return storageCycleResult{
		broker: "redis", size: size, cycle: cycle,
		publishDur: pubDur, settleDur: settleDur,
		settleRate: rate(size, settleDur),
		redis: &redisCycleMetrics{
			keysBefore:        statsBefore,
			keysAfterSettle:   statsAfterSettle,
			keysAfterExpiry:   statsAfterExpiry,
			keysAfterTrim:     statsAfterTrim,
			memBefore:         memBefore,
			memAfterSettle:    memAfterSettle,
			memAfterExpiry:    memAfterExpiry,
			memAfterTrim:      memAfterTrim,
			streamBefore:      streamBefore,
			streamAfterSettle: streamAfterSettle,
			streamAfterExpiry: streamAfterExpiry,
			streamAfterTrim:   streamAfterTrim,
			expiryDur:         expiryDur,
			trimDur:           trimDur,
			trimmed:           trimmed,
		},
	}
}

func summaryCount(summary *goredis.XPending) int64 {
	if summary == nil {
		return -1
	}
	return summary.Count
}

func scanRedisKeyStats(
	ctx context.Context, cli *goredis.Client, prefix string,
) (redisKeyStats, error) {
	var stats redisKeyStats
	var cursor uint64
	for {
		keys, next, err := cli.Scan(ctx, cursor, prefix+"*", 1000).Result()
		if err != nil {
			return stats, err
		}
		for start := 0; start < len(keys); start += redisStorageTTLBatchSize {
			end := start + redisStorageTTLBatchSize
			if end > len(keys) {
				end = len(keys)
			}
			batch := keys[start:end]
			pipe := cli.Pipeline()
			cmds := make([]*goredis.DurationCmd, len(batch))
			memoryCmds := make([]*goredis.IntCmd, len(batch))
			for i, key := range batch {
				cmds[i] = pipe.PTTL(ctx, key)
				memoryCmds[i] = pipe.MemoryUsage(ctx, key)
			}
			if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
				return stats, err
			}
			for i, cmd := range cmds {
				ttl, err := cmd.Result()
				if err != nil {
					if errors.Is(err, goredis.Nil) {
						stats.Missing++
						continue
					}
					return stats, err
				}
				switch {
				case ttl > 0:
					if stats.TTL == 0 || ttl < stats.TTLMin {
						stats.TTLMin = ttl
					}
					if ttl > stats.TTLMax {
						stats.TTLMax = ttl
					}
					stats.TTL++
					stats.Live++
					if memory, err := memoryCmds[i].Result(); err == nil {
						stats.Memory += memory
					}
				case ttl == -1:
					stats.Persistent++
					stats.Live++
					if memory, err := memoryCmds[i].Result(); err == nil {
						stats.Memory += memory
					}
				case ttl == -2:
					stats.Missing++
				default:
					stats.Live++
				}
			}
		}
		cursor = next
		if next == 0 {
			return stats, nil
		}
	}
}

func requireRedisKeyStats(
	t *testing.T, ctx context.Context, cli *goredis.Client, prefix string,
) redisKeyStats {
	t.Helper()
	stats, err := scanRedisKeyStats(ctx, cli, prefix)
	if err != nil {
		t.Fatalf("scan invocation-state keys: %v", err)
	}
	return stats
}

func requireRedisStreamMetrics(
	t *testing.T, ctx context.Context, cli *goredis.Client, stream string,
) redisStreamMetrics {
	t.Helper()
	length, err := cli.XLen(ctx, stream).Result()
	if err != nil {
		t.Fatalf("XLEN %s: %v", stream, err)
	}
	used, err := cli.MemoryUsage(ctx, stream).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		t.Fatalf("MEMORY USAGE %s: %v", stream, err)
	}
	raw, err := cli.Do(ctx, "XINFO", "STREAM", stream).Result()
	if err != nil && !errors.Is(err, goredis.Nil) &&
		!strings.Contains(err.Error(), "no such key") {
		t.Fatalf("XINFO STREAM %s: %v", stream, err)
	}
	return redisStreamMetrics{
		Length: length,
		Memory: used,
		Info:   redisInfoMap(raw),
	}
}

func redisInfoMap(raw any) map[string]string {
	out := map[string]string{}
	switch value := raw.(type) {
	case []any:
		for i := 0; i+1 < len(value); i += 2 {
			out[fmt.Sprint(value[i])] = fmt.Sprint(value[i+1])
		}
	case map[string]any:
		for key, item := range value {
			out[key] = fmt.Sprint(item)
		}
	case map[any]any:
		for key, item := range value {
			out[fmt.Sprint(key)] = fmt.Sprint(item)
		}
	}
	return out
}

func nextStreamID(id string) string {
	msPart, seqPart, ok := strings.Cut(id, "-")
	if !ok {
		return id
	}
	ms, err := strconv.ParseInt(msPart, 10, 64)
	if err != nil {
		return id
	}
	seq, err := strconv.ParseInt(seqPart, 10, 64)
	if err != nil {
		return id
	}
	return fmt.Sprintf("%d-%d", ms, seq+1)
}

// ---------------------------------------------------------------------------
// Redis guard scenario
// ---------------------------------------------------------------------------

type redisGuardHandler struct {
	mu     sync.Mutex
	calls  int
	ids    map[string]string
	errors []string
}

func newRedisGuardHandler() *redisGuardHandler {
	return &redisGuardHandler{ids: map[string]string{}}
}

func (h *redisGuardHandler) handle(
	ctx context.Context, msgID string, event map[string]any,
) error {
	mode, _ := event[storageGuardField].(string)
	state, ok := invocation.StateFrom(ctx)
	if !ok {
		return errors.New("storage guard: delivery carries no invocation state")
	}
	switch mode {
	case "protected":
		started, _, _, err := state.TryStart("guard/protected", time.Hour)
		if err != nil {
			h.noteError(fmt.Sprintf("protected TryStart: %v", err))
			return err
		}
		if !started {
			err := errors.New("storage guard: protected claim was not started")
			h.noteError(err.Error())
			return err
		}
		h.record(mode, msgID)
		return invocation.ErrInvocationNotEligible
	case "unsettled":
		claimed, err := state.ClaimClassification()
		if err != nil {
			h.noteError(fmt.Sprintf("unsettled ClaimClassification: %v", err))
			return err
		}
		if !claimed {
			err := errors.New("storage guard: unsettled classification was not claimed")
			h.noteError(err.Error())
			return err
		}
		h.record(mode, msgID)
		return invocation.ErrInvocationNotEligible
	case "unconfirmed":
		if _, err := state.ClaimClassification(); err != nil {
			h.noteError(fmt.Sprintf("unconfirmed ClaimClassification: %v", err))
			return err
		}
		started, claim, _, err := state.TryStart("guard/unconfirmed", time.Hour)
		if err != nil {
			h.noteError(fmt.Sprintf("unconfirmed TryStart: %v", err))
			return err
		}
		if !started {
			err := errors.New("storage guard: unconfirmed claim was not started")
			h.noteError(err.Error())
			return err
		}
		if !state.MarkComplete("guard/unconfirmed", claim) {
			err := errors.New("storage guard: unconfirmed MarkComplete refused")
			h.noteError(err.Error())
			return err
		}
		h.record(mode, msgID)
		return invocation.ErrInvocationNotEligible
	case "not_expired":
		if _, err := state.ClaimClassification(); err != nil {
			h.noteError(fmt.Sprintf("not_expired ClaimClassification: %v", err))
			return err
		}
		h.record(mode, msgID)
		return nil
	default:
		return fmt.Errorf("storage guard: unknown mode %q", mode)
	}
}

func (h *redisGuardHandler) record(mode, msgID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls++
	h.ids[mode] = msgID
}

func (h *redisGuardHandler) noteError(text string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.errors = append(h.errors, text)
}

func (h *redisGuardHandler) snapshot() (calls int, ids map[string]string, errs []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ids = make(map[string]string, len(h.ids))
	for key, value := range h.ids {
		ids[key] = value
	}
	return h.calls, ids, append([]string(nil), h.errors...)
}

func redisStorageGuard(t *testing.T, cli *goredis.Client) storageGuardResult {
	t.Helper()
	uri := testutil.RequireEnv(t, "TEST_REDIS_URI")
	stream := testutil.UniqueName(t, "storageredisguard")
	const group = "benchstorageguard"
	prefix := "relay:invocation:" + redispkg.EncodeComponent(stream) +
		":" + redispkg.EncodeComponent(group) + ":"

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

	ctx := context.Background()
	ensureCtx, ensureCancel := context.WithTimeout(ctx, 30*time.Second)
	if err := backend.EnsureGroup(ensureCtx); err != nil {
		ensureCancel()
		t.Fatalf("EnsureGroup: %v", err)
	}
	ensureCancel()

	publishOrder := []string{"protected", "unsettled", "unconfirmed", "not_expired"}
	ids := make(map[string]string, len(publishOrder))
	var lastID string
	for _, mode := range publishOrder {
		id, err := cli.XAdd(ctx, &goredis.XAddArgs{
			Stream: stream,
			Values: map[string]any{"value": storageGuardPayload(mode)},
		}).Result()
		if err != nil {
			t.Fatalf("publish guard %s: %v", mode, err)
		}
		ids[mode] = id
		lastID = id
	}

	retention := storageRetention
	meters := metrics.New()
	handler := newRedisGuardHandler()
	consumer := redispkg.NewConsumer(redispkg.ConsumerConfig{
		Client:              cli,
		Stream:              stream,
		Group:               group,
		Consumer:            redisStorageConsumerName,
		Block:               200 * time.Millisecond,
		ReclaimInterval:     time.Hour,
		MinPendingIdle:      time.Hour,
		MetricsInterval:     time.Hour,
		Log:                 testutil.DiscardLogger(),
		Metrics:             meters,
		MaxBufferedEvents:   baselineBuffer,
		MaxEventBytes:       maxEventBytes,
		InvocationRetention: &retention,
		DLQStore:            newStorageDLQStore(),
	})
	consumeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Consume(consumeCtx, handler.handle) }()

	testutil.WaitFor(t, 20*time.Second,
		"redis guard consumption and terminal retention", func() bool {
			calls, current, _ := handler.snapshot()
			if calls != len(publishOrder) || current["not_expired"] == "" {
				return false
			}
			summary, err := cli.XPending(context.Background(), stream, group).Result()
			if err != nil || summary.Count != 3 {
				return false
			}
			key := redispkg.InvocationStateKey(stream, group, current["not_expired"])
			ttl, err := cli.PTTL(context.Background(), key).Result()
			return err == nil && ttl > 0
		})
	cancel()
	joinConsumer(t, done)

	calls, recorded, handlerErrs := handler.snapshot()
	if calls != len(publishOrder) {
		t.Fatalf("redis guard handler calls = %d, want %d", calls, len(publishOrder))
	}
	if len(handlerErrs) != 0 {
		t.Fatalf("redis guard handler errors: %v", handlerErrs)
	}
	for _, mode := range publishOrder {
		if recorded[mode] == "" {
			t.Fatalf("redis guard did not record mode %q", mode)
		}
	}

	protectedKey := redispkg.InvocationStateKey(stream, group, recorded["protected"])
	unsettledKey := redispkg.InvocationStateKey(stream, group, recorded["unsettled"])
	unconfirmedKey := redispkg.InvocationStateKey(stream, group, recorded["unconfirmed"])
	notExpiredKey := redispkg.InvocationStateKey(stream, group, recorded["not_expired"])

	requireRedisGuardPendingKey(t, ctx, cli, protectedKey, -1, func() {
		value, err := cli.HGet(ctx, protectedKey, "guard/protected").Result()
		if err != nil || !strings.HasPrefix(value, "running:") {
			t.Fatalf("protected marker = %q (err %v), want running", value, err)
		}
	})
	requireRedisGuardPendingKey(t, ctx, cli, unsettledKey, -1, func() {
		value, err := cli.HGet(ctx, unsettledKey, "__classification").Result()
		if err != nil || value != "1" {
			t.Fatalf("unsettled classification = %q (err %v), want 1", value, err)
		}
	})
	requireRedisGuardPendingKey(t, ctx, cli, unconfirmedKey, -1, func() {
		value, err := cli.HGet(ctx, unconfirmedKey, "guard/unconfirmed").Result()
		if err != nil || value != "ok" {
			t.Fatalf("unconfirmed marker = %q (err %v), want ok", value, err)
		}
		receipt, err := cli.HExists(ctx, unconfirmedKey, redispkg.AckReceiptField).Result()
		if err != nil || receipt {
			t.Fatalf("unconfirmed ACK receipt exists = %v (err %v), want false", receipt, err)
		}
	})

	notExpiredTTL, err := cli.PTTL(ctx, notExpiredKey).Result()
	if err != nil || notExpiredTTL <= 0 || notExpiredTTL > storageRetention+time.Second {
		t.Fatalf("not-expired terminal PTTL = %s (err %v), want (0, %s]",
			notExpiredTTL, err, storageRetention+time.Second)
	}
	terminal, err := cli.HGet(ctx, notExpiredKey, "__terminal").Result()
	if err != nil || terminal != "1" {
		t.Fatalf("not-expired terminal marker = %q (err %v), want 1", terminal, err)
	}

	testutil.WaitFor(t, storageRetention+15*time.Second,
		"redis guard terminal TTL expiry", func() bool {
			exists, err := cli.Exists(context.Background(), notExpiredKey).Result()
			return err == nil && exists == 0
		})
	for _, key := range []string{protectedKey, unsettledKey, unconfirmedKey} {
		exists, err := cli.Exists(ctx, key).Result()
		if err != nil || exists != 1 {
			t.Fatalf("pending guard key %s exists = %d (err %v), want 1 after retention",
				key, exists, err)
		}
		if ttl, err := cli.PTTL(ctx, key).Result(); err != nil || ttl != -1 {
			t.Fatalf("pending guard key %s PTTL = %s (err %v), want persistent",
				key, ttl, err)
		}
	}

	trimCtx, trimCancel := context.WithTimeout(ctx, time.Minute)
	trimmed, err := backend.NewTrimmer().TrimAcked(trimCtx, stream, nextStreamID(lastID))
	trimCancel()
	if err != nil {
		t.Fatalf("guard production ACKED trim: %v", err)
	}
	if trimmed <= 0 {
		t.Fatalf("guard production ACKED trim removed %d entries, want >0", trimmed)
	}
	for _, id := range []string{ids["protected"], ids["unsettled"], ids["unconfirmed"]} {
		entries, err := cli.XRange(ctx, stream, id, id).Result()
		if err != nil || len(entries) != 1 {
			t.Fatalf("pending guard entry %s after trim = %d (err %v), want preserved",
				id, len(entries), err)
		}
	}
	pendingSummary, err := cli.XPending(ctx, stream, group).Result()
	if err != nil || pendingSummary.Count != 3 {
		t.Fatalf("guard pending count after trim = %v (err %v), want 3",
			summaryCount(pendingSummary), err)
	}
	for _, key := range []string{protectedKey, unsettledKey, unconfirmedKey} {
		exists, err := cli.Exists(ctx, key).Result()
		if err != nil || exists != 1 {
			t.Fatalf("pending guard key %s exists after trim = %d (err %v), want 1",
				key, exists, err)
		}
	}

	return storageGuardResult{
		broker: "redis", retention: storageRetention,
		protected: true, unsettled: true, unconfirmed: true,
		notExpired: true, trimProtected: true,
		notes: fmt.Sprintf("ACKED trim removed %d guard entries (pending entries protected)",
			trimmed),
	}
}

func storageGuardPayload(mode string) string {
	payload, _ := json.Marshal(map[string]string{storageGuardField: mode})
	return string(payload)
}

func requireRedisGuardPendingKey(
	t *testing.T,
	ctx context.Context,
	cli *goredis.Client,
	key string,
	wantTTL time.Duration,
	check func(),
) {
	t.Helper()
	exists, err := cli.Exists(ctx, key).Result()
	if err != nil || exists != 1 {
		t.Fatalf("guard key %s exists = %d (err %v), want 1", key, exists, err)
	}
	ttl, err := cli.PTTL(ctx, key).Result()
	if err != nil || ttl != wantTTL {
		t.Fatalf("guard key %s PTTL = %s (err %v), want %s", key, ttl, err, wantTTL)
	}
	terminal, err := cli.HExists(ctx, key, "__terminal").Result()
	if err != nil || terminal {
		t.Fatalf("pending guard key %s has terminal marker = %v (err %v), want false",
			key, terminal, err)
	}
	if check != nil {
		check()
	}
}

// ---------------------------------------------------------------------------
// NATS scenario
// ---------------------------------------------------------------------------

type natsStorageEnv struct {
	backend    *brokernats.Backend
	js         jetstream.JetStream
	stream     string
	subject    string
	durable    string
	bucket     string
	streamInfo jetstream.Stream
	kvStream   jetstream.Stream
	kv         jetstream.KeyValue
	retention  time.Duration
}

func newNATSStorageEnv(
	t *testing.T, uri string, retention time.Duration,
) *natsStorageEnv {
	t.Helper()
	stream := uniqueNATSName(t, "relay_events")
	subject := uniqueNATSName(t, "relay.events")
	durable := uniqueNATSName(t, "relay_workers")
	bucket := uniqueNATSName(t, "relay_state")

	conn, err := natsio.Connect(uri,
		natsio.Name("relay-storage-benchmark"),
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
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = js.DeleteStream(ctx, stream)
		_ = js.DeleteKeyValue(ctx, bucket)
	})

	configRetention := retention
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
		InvocationRetention: &configRetention,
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
	kvStreamHandle, err := js.Stream(ctx, "KV_"+bucket)
	if err != nil {
		t.Fatalf("bind invocation-state stream handle: %v", err)
	}
	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		t.Fatalf("bind invocation-state bucket: %v", err)
	}
	return &natsStorageEnv{
		backend: backend, js: js,
		stream: stream, subject: subject, durable: durable, bucket: bucket,
		streamInfo: streamHandle, kvStream: kvStreamHandle, kv: kv,
		retention: retention,
	}
}

func natsStorageScenario(
	t *testing.T, uri string, size int,
) storageScenarioResult {
	t.Helper()
	env := newNATSStorageEnv(t, uri, storageRetention)
	store := newStorageDLQStore()

	res := storageScenarioResult{broker: "nats", size: size}
	for cycle := 0; cycle < storageCycles; cycle++ {
		res.cycles = append(res.cycles, natsStorageCycle(t, env, store, size, cycle))
	}
	if saves, marks := store.counts(); saves != 0 || marks != 0 {
		t.Fatalf("unmatched storage workload touched the DLQ store: saves=%d marks=%d",
			saves, marks)
	}
	return res
}

func natsStorageCycle(
	t *testing.T,
	env *natsStorageEnv,
	store *storageDLQStore,
	size, cycle int,
) storageCycleResult {
	t.Helper()

	beforeCtx, beforeCancel := context.WithTimeout(context.Background(), 5*time.Minute)
	kvBefore := scanNATSKV(t, beforeCtx, env.kv, env.kvStream, false)
	beforeCancel()
	if kvBefore.Live != 0 {
		t.Fatalf("cycle %d started with %d live KV records, want 0",
			cycle, kvBefore.Live)
	}

	pubCtx, pubCancel := context.WithTimeout(context.Background(), publishTimeout(size))
	defer pubCancel()
	pubStart := time.Now()
	for i := 0; i < size; i++ {
		if _, err := env.js.Publish(pubCtx, env.subject, []byte(storagePayload)); err != nil {
			t.Fatalf("publish %d/%d: %v", i+1, size, err)
		}
	}
	pubDur := time.Since(pubStart)
	pubCancel()

	meters := metrics.New()
	handler := &unmatchedHandler{meters: meters}
	consumer := env.backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          env.durable,
		Log:               testutil.DiscardLogger(),
		Metrics:           meters,
		MaxBufferedEvents: baselineBuffer,
		MaxEventBytes:     maxEventBytes,
		DLQStore:          store,
	})
	handler.prepare(int64(size))
	recvBefore := meters.Counter(metrics.MetricEventsReceived)
	unmatchedBefore := meters.Counter(metrics.MetricEventsUnmatched)

	consumeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Consume(consumeCtx, handler.handle) }()

	settleStart := time.Now()
	deadline := time.Now().Add(settleTimeout(size))
	for {
		ictx, icancel := context.WithTimeout(context.Background(), 5*time.Second)
		streamHandle, err := env.streamInfo.Consumer(ictx, env.durable)
		var info *jetstream.ConsumerInfo
		if err == nil {
			info, err = streamHandle.Info(ictx)
		}
		icancel()
		if err == nil && info.NumPending == 0 && info.NumAckPending == 0 &&
			handler.calls.Load() == int64(size) {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			joinConsumer(t, done)
			t.Fatalf("nats settle timeout: calls=%d pending=%v ackPending=%v err=%v",
				handler.calls.Load(), infoPending(info), infoAckPending(info), err)
		}
		time.Sleep(pollInterval)
	}
	settleDur := time.Since(settleStart)
	settledAt := time.Now()
	cancel()
	joinConsumer(t, done)
	requireCleanDispatch(t, handler, meters, size, recvBefore, unmatchedBefore)

	sourceInfo, err := env.streamInfo.Info(context.Background())
	if err != nil {
		t.Fatalf("source stream info after settlement: %v", err)
	}

	afterCtx, afterCancel := context.WithTimeout(context.Background(), 10*time.Minute)
	kvAfterSettle := scanNATSKV(t, afterCtx, env.kv, env.kvStream, false)
	afterCancel()
	wantSettleMsgs := uint64(size)
	if kvAfterSettle.Live != size {
		t.Fatalf("after settle live KV records = %d, want %d",
			kvAfterSettle.Live, size)
	}
	if kvAfterSettle.Terminal != size {
		t.Fatalf("after settle terminal evidenced records = %d, want %d",
			kvAfterSettle.Terminal, size)
	}
	if kvAfterSettle.BackingMsgs != wantSettleMsgs {
		t.Fatalf("after settle backing stream msgs = %d, want %d (cycle %d)",
			kvAfterSettle.BackingMsgs, wantSettleMsgs, cycle)
	}
	if sourceInfo.State.Msgs != 0 {
		t.Fatalf("source stream retains %d messages after settlement, want 0",
			sourceInfo.State.Msgs)
	}

	if err := sleepUntil(context.Background(),
		settledAt.Add(env.retention+200*time.Millisecond)); err != nil {
		t.Fatalf("wait for accelerated retention: %v", err)
	}
	retentionWait := time.Since(settledAt)

	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(),
		settleTimeout(size)*2)
	cleanupStart := time.Now()
	passes := 0
	var totals brokernats.StateCleanup
	var sampleKey string
	var (
		terminalDur, tombstoneDur, combinedDur, idleDur time.Duration
		terminalPasses, tombstonePasses                 int
		combinedPasses, idlePasses                      int
		terminalEnumerationDur, tombstoneEnumerationDur time.Duration
		combinedEnumerationDur                          time.Duration
	)
	for {
		passes++
		passStart := time.Now()
		result, err := env.backend.CleanupInvocationState(cleanupCtx)
		passDur := time.Since(passStart)
		if err != nil {
			cleanupCancel()
			t.Fatalf("CleanupInvocationState pass %d: %v", passes, err)
		}
		totals.Scanned += result.Scanned
		totals.Deleted += result.Deleted
		totals.Retained += result.Retained
		totals.Preserved += result.Preserved
		totals.Purged += result.Purged
		totals.EnumerationDuration += result.EnumerationDuration
		totals.RecordReadDuration += result.RecordReadDuration
		totals.RecordDeleteDuration += result.RecordDeleteDuration
		totals.MarkerPurgeDuration += result.MarkerPurgeDuration
		switch {
		case result.Deleted > 0 && result.Purged > 0:
			combinedDur += passDur
			combinedPasses++
			combinedEnumerationDur += result.EnumerationDuration
		case result.Deleted > 0:
			terminalDur += passDur
			terminalPasses++
			terminalEnumerationDur += result.EnumerationDuration
		case result.Purged > 0:
			tombstoneDur += passDur
			tombstonePasses++
			tombstoneEnumerationDur += result.EnumerationDuration
		default:
			idleDur += passDur
			idlePasses++
		}
		if result.Deleted == 0 && result.Purged == 0 {
			break
		}
		if passes > size+16 {
			cleanupCancel()
			t.Fatalf("cleanup did not converge after %d passes", passes)
		}
	}
	cleanupDur := time.Since(cleanupStart)
	cleanupLoopOverhead := cleanupDur - terminalDur - tombstoneDur -
		combinedDur - idleDur
	cleanupCancel()
	if terminalPasses+tombstonePasses+combinedPasses+idlePasses != passes {
		t.Fatalf("cleanup pass classes = %d/%d/%d/%d, want %d total",
			terminalPasses, tombstonePasses, combinedPasses, idlePasses, passes)
	}
	if totals.Deleted != size {
		t.Fatalf("cleanup deleted %d records, want %d", totals.Deleted, size)
	}
	if totals.Retained != 0 || totals.Preserved != 0 {
		t.Fatalf("cleanup retained/preserved = %d/%d, want 0/0",
			totals.Retained, totals.Preserved)
	}
	if totals.Purged != size {
		t.Fatalf("cleanup purged %d deletion markers, want %d",
			totals.Purged, size)
	}

	postCtx, postCancel := context.WithTimeout(context.Background(), 10*time.Minute)
	kvAfterCleanup := scanNATSKV(t, postCtx, env.kv, env.kvStream, false)
	postCancel()
	sampleKey = kvAfterSettle.SampleKey
	if kvAfterCleanup.Live != 0 {
		t.Fatalf("after cleanup live KV records = %d, want 0; keys=%v",
			kvAfterCleanup.Live, kvAfterCleanup.Records)
	}
	if kvAfterCleanup.BackingMsgs != 0 {
		t.Fatalf("after cleanup backing stream msgs = %d, want 0 "+
			"(records and deletion markers reclaimed)",
			kvAfterCleanup.BackingMsgs)
	}
	if kvAfterCleanup.DerivedDeleteMarkers != 0 {
		t.Fatalf("derived deletion markers = %d, want 0",
			kvAfterCleanup.DerivedDeleteMarkers)
	}
	historyCount, lastOps := natsSampleHistory(t, env.kv, sampleKey)

	return storageCycleResult{
		broker: "nats", size: size, cycle: cycle,
		publishDur: pubDur, settleDur: settleDur,
		settleRate: rate(size, settleDur),
		nats: &natsCycleMetrics{
			retentionWait:                  retentionWait,
			cleanupDur:                     cleanupDur,
			cleanupPasses:                  passes,
			cleanupTerminalDur:             terminalDur,
			cleanupTerminalPasses:          terminalPasses,
			cleanupTombstoneDur:            tombstoneDur,
			cleanupTombstonePasses:         tombstonePasses,
			cleanupCombinedDur:             combinedDur,
			cleanupCombinedPasses:          combinedPasses,
			cleanupIdleDur:                 idleDur,
			cleanupIdlePasses:              idlePasses,
			cleanupLoopOverhead:            cleanupLoopOverhead,
			cleanupEnumerationDur:          totals.EnumerationDuration,
			cleanupTerminalEnumerationDur:  terminalEnumerationDur,
			cleanupTombstoneEnumerationDur: tombstoneEnumerationDur,
			cleanupCombinedEnumerationDur:  combinedEnumerationDur,
			cleanupRecordReadDur:           totals.RecordReadDuration,
			cleanupRecordDeleteDur:         totals.RecordDeleteDuration,
			cleanupMarkerPurgeDur:          totals.MarkerPurgeDuration,
			cleanup:                        totals,
			sourceMsgsAfterSettle:          sourceInfo.State.Msgs,
			sourceBytesAfterSettle:         sourceInfo.State.Bytes,
			kvBefore:                       kvBefore,
			kvAfterSettle:                  kvAfterSettle,
			kvAfterCleanup:                 kvAfterCleanup,
			sampleHistory:                  historyCount,
			sampleHistoryLastOps:           lastOps,
			physicalDiskBytes:              -1,
		},
	}
}

func infoPending(info *jetstream.ConsumerInfo) any {
	if info == nil {
		return "unknown"
	}
	return info.NumPending
}

func infoAckPending(info *jetstream.ConsumerInfo) any {
	if info == nil {
		return "unknown"
	}
	return info.NumAckPending
}

func scanNATSKV(
	t *testing.T,
	ctx context.Context,
	kv jetstream.KeyValue,
	kvStream jetstream.Stream,
	keepRecords bool,
) natsKVSample {
	t.Helper()
	var sample natsKVSample
	info, err := kvStream.Info(ctx)
	if err != nil {
		t.Fatalf("invocation-state stream info: %v", err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatalf("invocation-state bucket status: %v", err)
	}
	sample.BackingMsgs = info.State.Msgs
	sample.BackingBytes = info.State.Bytes
	sample.HistoryLimit = status.History()

	keys, err := kv.Keys(ctx)
	if err != nil && !errors.Is(err, jetstream.ErrNoKeysFound) {
		t.Fatalf("list invocation-state KV keys: %v", err)
	}
	if keepRecords {
		sample.Records = make(map[string]natsRecordSnapshot, len(keys))
	}
	if len(keys) > 0 {
		sample.SampleKey = keys[0]
	}
	for _, key := range keys {
		entry, err := kv.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			t.Fatalf("read invocation-state KV key %q: %v", key, err)
		}
		sample.Live++
		raw := append([]byte(nil), entry.Value()...)
		var record storageStateRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			sample.OtherLive++
			if keepRecords {
				sample.Records[key] = natsRecordSnapshot{Raw: raw}
			}
			continue
		}
		switch {
		case record.SettlementAuthorized && record.AckEvidence != nil:
			sample.Terminal++
		case record.SettlementAuthorized:
			sample.AuthorizedNoEvidence++
		case hasInvocationPhase(record, "complete", "exhausted"):
			sample.CompleteUnsettled++
		case hasInvocationPhase(record, "running", "failed"):
			sample.Protected++
		default:
			sample.OtherLive++
		}
		if keepRecords {
			sample.Records[key] = natsRecordSnapshot{Raw: raw, Record: record}
		}
	}
	if sample.BackingMsgs >= uint64(sample.Live) {
		sample.DerivedDeleteMarkers = sample.BackingMsgs - uint64(sample.Live)
	}
	return sample
}

func hasInvocationPhase(record storageStateRecord, phases ...string) bool {
	for _, inv := range record.Invocations {
		for _, phase := range phases {
			if inv.Phase == phase {
				return true
			}
		}
	}
	return false
}

func natsSampleHistory(
	t *testing.T, kv jetstream.KeyValue, key string,
) (int, string) {
	t.Helper()
	if key == "" {
		return 0, ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entries, err := kv.History(ctx, key)
	if err != nil {
		// History after a delete and marker purge is informational for the
		// benchmark; backing-stream counts and subject counts prove cleanup.
		return 0, fmt.Sprintf("history error: %v", err)
	}
	if len(entries) == 0 {
		return 0, ""
	}
	last := entries[len(entries)-1].Operation()
	return len(entries), last.String()
}

// ---------------------------------------------------------------------------
// NATS guard scenario
// ---------------------------------------------------------------------------

type natsStorageTransportConsumer interface {
	Acquire(ctx context.Context, limit int) ([]brokernats.TransportMessage, error)
}

func natsStorageGuard(t *testing.T, uri string) storageGuardResult {
	t.Helper()
	env := newNATSStorageEnv(t, uri, storageRetention)
	store := newStorageDLQStore()
	ctx := context.Background()

	publishOrder := []string{"protected", "unsettled", "unconfirmed", "not_expired"}
	for _, mode := range publishOrder {
		if _, err := env.js.Publish(ctx, env.subject,
			[]byte(storageGuardPayload(mode))); err != nil {
			t.Fatalf("publish NATS guard %s: %v", mode, err)
		}
	}

	dynamic := env.backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          env.durable,
		Log:               testutil.DiscardLogger(),
		MaxBufferedEvents: baselineBuffer,
		MaxEventBytes:     maxEventBytes,
		DLQStore:          store,
	})
	transport, ok := dynamic.(natsStorageTransportConsumer)
	if !ok {
		t.Fatalf("NATS consumer %T does not expose Acquire", dynamic)
	}
	var messages []brokernats.TransportMessage
	deadline := time.Now().Add(20 * time.Second)
	for len(messages) < len(publishOrder) && time.Now().Before(deadline) {
		batch, err := transport.Acquire(ctx, len(publishOrder)-len(messages))
		if err != nil {
			t.Fatalf("NATS guard Acquire: %v", err)
		}
		messages = append(messages, batch...)
		if len(messages) < len(publishOrder) {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if len(messages) != len(publishOrder) {
		t.Fatalf("NATS guard acquired %d/%d messages",
			len(messages), len(publishOrder))
	}

	byMode := make(map[string]brokernats.TransportMessage, len(messages))
	for _, message := range messages {
		var payload struct {
			Mode string `json:"relay_storage_guard"`
		}
		if err := json.Unmarshal(message.Payload, &payload); err != nil {
			t.Fatalf("decode guard payload %s: %v", message.Payload, err)
		}
		byMode[payload.Mode] = message
	}
	for _, mode := range publishOrder {
		if _, ok := byMode[mode]; !ok {
			t.Fatalf("NATS guard message for mode %q was not acquired", mode)
		}
	}

	const (
		protectedInvocation   = "guard/protected"
		unsettledInvocation   = "guard/unsettled"
		unconfirmedInvocation = "guard/unconfirmed"
	)
	for _, mode := range []string{"protected", "unsettled", "unconfirmed"} {
		message := byMode[mode]
		state, err := env.backend.InvocationState(ctx, message, testutil.DiscardLogger())
		if err != nil {
			t.Fatalf("InvocationState (%s): %v", mode, err)
		}
		switch mode {
		case "protected":
			started, _, _, err := state.TryStart(protectedInvocation, time.Hour)
			if err != nil || !started {
				t.Fatalf("TryStart (protected) = (%v, %v), want started",
					started, err)
			}
		case "unsettled":
			started, claim, _, err := state.TryStart(unsettledInvocation, time.Hour)
			if err != nil || !started {
				t.Fatalf("TryStart (unsettled) = (%v, %v), want started",
					started, err)
			}
			if !state.MarkComplete(unsettledInvocation, claim) {
				t.Fatal("MarkComplete (unsettled) refused the confirmed claim")
			}
		case "unconfirmed":
			started, claim, _, err := state.TryStart(unconfirmedInvocation, time.Hour)
			if err != nil || !started {
				t.Fatalf("TryStart (unconfirmed) = (%v, %v), want started",
					started, err)
			}
			if !state.MarkComplete(unconfirmedInvocation, claim) {
				t.Fatal("MarkComplete (unconfirmed) refused the confirmed claim")
			}
			authorized, err := state.AuthorizeSettlement(nil, nil)
			if err != nil || !authorized {
				t.Fatalf("AuthorizeSettlement (unconfirmed) = (%v, %v), want true",
					authorized, err)
			}
		}
	}

	notExpiredMessage := byMode["not_expired"]
	notExpiredState, err := env.backend.InvocationState(
		ctx, notExpiredMessage, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("InvocationState (not_expired): %v", err)
	}
	if claimed, err := notExpiredState.ClaimClassification(); err != nil || !claimed {
		t.Fatalf("ClaimClassification (not_expired) = (%v, %v), want true",
			claimed, err)
	}
	authorized, err := env.backend.AuthorizeSettlement(
		ctx, notExpiredMessage, testutil.DiscardLogger(), store, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement (not_expired) = (%v, %v), want true",
			authorized, err)
	}
	settlement, err := env.backend.SettleDelivery(ctx, notExpiredMessage, store)
	if err != nil || !settlement.Acknowledged ||
		settlement.Evidence != brokernats.SettlementEvidenceRecord {
		t.Fatalf("SettleDelivery (not_expired) = (%+v, %v), want evidenced settlement",
			settlement, err)
	}
	settledAt := time.Now()

	preCtx, preCancel := context.WithTimeout(context.Background(), 30*time.Second)
	before := scanNATSKV(t, preCtx, env.kv, env.kvStream, true)
	preCancel()
	if before.Live != 4 || before.Terminal != 1 ||
		before.AuthorizedNoEvidence != 1 || before.CompleteUnsettled != 1 ||
		before.Protected != 1 {
		t.Fatalf("guard snapshot before cleanup = %+v, want 4 live with "+
			"1 terminal, 1 authorized-no-evidence, 1 complete-unsettled, 1 protected",
			before)
	}
	keys := locateNATSGuardKeys(t, before)
	for _, key := range []string{
		keys["protected"], keys["unsettled"], keys["unconfirmed"], keys["not_expired"],
	} {
		if key == "" {
			t.Fatalf("could not locate guard record key: %+v", keys)
		}
	}

	firstCleanup, err := env.backend.CleanupInvocationState(ctx)
	if err != nil {
		t.Fatalf("CleanupInvocationState (immediate): %v", err)
	}
	wantFirst := brokernats.StateCleanup{
		Scanned: 4, Deleted: 0, Retained: 1, Preserved: 3,
	}
	if !cleanupCountsEqual(firstCleanup, wantFirst) {
		t.Fatalf("cleanup before retention = %+v, want %+v",
			firstCleanup, wantFirst)
	}

	afterFirstCtx, afterFirstCancel := context.WithTimeout(
		context.Background(), 30*time.Second)
	afterFirst := scanNATSKV(
		t, afterFirstCtx, env.kv, env.kvStream, true)
	afterFirstCancel()
	for _, key := range []string{
		keys["protected"], keys["unsettled"], keys["unconfirmed"], keys["not_expired"],
	} {
		if !bytes.Equal(afterFirst.Records[key].Raw, before.Records[key].Raw) {
			t.Fatalf("cleanup before retention rewrote preserved record %s", key)
		}
	}

	if err := sleepUntil(ctx, settledAt.Add(env.retention+200*time.Millisecond)); err != nil {
		t.Fatalf("wait for guard retention expiry: %v", err)
	}
	secondCleanup, err := env.backend.CleanupInvocationState(ctx)
	if err != nil {
		t.Fatalf("CleanupInvocationState (expired): %v", err)
	}
	wantSecond := brokernats.StateCleanup{
		Scanned: 4, Deleted: 1, Retained: 0, Preserved: 3,
	}
	if !cleanupCountsEqual(secondCleanup, wantSecond) {
		t.Fatalf("cleanup after retention = %+v, want %+v",
			secondCleanup, wantSecond)
	}

	afterSecondCtx, afterSecondCancel := context.WithTimeout(
		context.Background(), 30*time.Second)
	afterSecond := scanNATSKV(
		t, afterSecondCtx, env.kv, env.kvStream, true)
	afterSecondCancel()
	if afterSecond.Live != 3 || afterSecond.BackingMsgs != 4 ||
		afterSecond.DerivedDeleteMarkers != 1 {
		t.Fatalf("after guard expiry = live %d msgs %d markers %d, want 3/4/1",
			afterSecond.Live, afterSecond.BackingMsgs,
			afterSecond.DerivedDeleteMarkers)
	}

	thirdCleanup, err := env.backend.CleanupInvocationState(ctx)
	if err != nil {
		t.Fatalf("CleanupInvocationState (marker purge): %v", err)
	}
	wantThird := brokernats.StateCleanup{
		Scanned: 3, Deleted: 0, Retained: 0, Preserved: 3, Purged: 1,
	}
	if !cleanupCountsEqual(thirdCleanup, wantThird) {
		t.Fatalf("cleanup marker pass = %+v, want %+v",
			thirdCleanup, wantThird)
	}
	afterThirdCtx, afterThirdCancel := context.WithTimeout(
		context.Background(), 30*time.Second)
	afterThird := scanNATSKV(
		t, afterThirdCtx, env.kv, env.kvStream, true)
	afterThirdCancel()
	if afterThird.Live != 3 || afterThird.BackingMsgs != 3 ||
		afterThird.DerivedDeleteMarkers != 0 {
		t.Fatalf("after guard marker purge = live %d msgs %d markers %d, "+
			"want 3/3/0", afterThird.Live, afterThird.BackingMsgs,
			afterThird.DerivedDeleteMarkers)
	}
	if _, err := env.kv.Get(ctx, keys["not_expired"]); !errors.Is(
		err, jetstream.ErrKeyNotFound) {
		t.Fatalf("expired guard key Get = %v, want ErrKeyNotFound", err)
	}
	for _, key := range []string{
		keys["protected"], keys["unsettled"], keys["unconfirmed"],
	} {
		if _, exists := afterSecond.Records[key]; !exists {
			t.Fatalf("preserved guard key %s disappeared", key)
		}
		if !bytes.Equal(afterSecond.Records[key].Raw, before.Records[key].Raw) {
			t.Fatalf("cleanup after retention rewrote preserved record %s", key)
		}
	}
	for _, key := range []string{
		keys["protected"], keys["unsettled"], keys["unconfirmed"],
	} {
		if _, exists := afterThird.Records[key]; !exists {
			t.Fatalf("preserved guard key %s disappeared after marker purge", key)
		}
		if !bytes.Equal(afterThird.Records[key].Raw, before.Records[key].Raw) {
			t.Fatalf("marker purge rewrote preserved record %s", key)
		}
	}

	historyCount, lastOps := natsSampleHistory(t, env.kv, keys["not_expired"])
	return storageGuardResult{
		broker: "nats", retention: storageRetention,
		protected: true, unsettled: true, unconfirmed: true,
		notExpired: true, trimProtected: true,
		notes: fmt.Sprintf(
			"expired record deleted then its deletion marker purged on the next pass; backing msgs=3 live=3 markers=0; sample history=%d last=%s",
			historyCount, lastOps),
	}
}

func locateNATSGuardKeys(
	t *testing.T, sample natsKVSample,
) map[string]string {
	t.Helper()
	keys := map[string]string{
		"protected": "", "unsettled": "", "unconfirmed": "", "not_expired": "",
	}
	for key, snapshot := range sample.Records {
		record := snapshot.Record
		switch {
		case hasInvocation(record, "guard/protected"):
			keys["protected"] = key
		case hasInvocation(record, "guard/unsettled"):
			keys["unsettled"] = key
		case hasInvocation(record, "guard/unconfirmed"):
			keys["unconfirmed"] = key
		case record.SettlementAuthorized && record.AckEvidence != nil:
			keys["not_expired"] = key
		}
	}
	return keys
}

func hasInvocation(record storageStateRecord, invocationID string) bool {
	_, ok := record.Invocations[invocationID]
	return ok
}

func sleepUntil(ctx context.Context, deadline time.Time) error {
	wait := time.Until(deadline)
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ---------------------------------------------------------------------------
// Reporting
// ---------------------------------------------------------------------------

func renderStorageConcise(
	results []storageScenarioResult, guards []storageGuardResult,
) string {
	var b strings.Builder
	b.WriteString("# Relay invocation-state storage lifecycle benchmark\n\n")
	b.WriteString("Repeated cycles against the same test-owned Redis stream/group " +
		"and NATS stream/durable/KV bucket; production TTL expiry, ACKED trimming, " +
		"and bounded CleanupInvocationState with accelerated retention.\n\n")

	b.WriteString("## Redis workload (medians over cycles)\n\n")
	b.WriteString("| Events | Cycles | Settle med (msg/s) | TTL expiry med | " +
		"Trim med (ms, entries) | Keys settle→expiry | Stream len settle→trim | " +
		"Invocation-key mem settle (B) | Redis global used_memory settle (B) | " +
		"Stream mem settle→trim (B) | Correctness |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, res := range results {
		if res.broker != "redis" {
			continue
		}
		settleRates := make([]float64, 0, len(res.cycles))
		expiries := make([]float64, 0, len(res.cycles))
		trimDurs := make([]float64, 0, len(res.cycles))
		trimmeds := make([]float64, 0, len(res.cycles))
		last := res.cycles[len(res.cycles)-1].redis
		for _, cycle := range res.cycles {
			settleRates = append(settleRates, cycle.settleRate)
			expiries = append(expiries, float64(cycle.redis.expiryDur))
			trimDurs = append(trimDurs, float64(cycle.redis.trimDur))
			trimmeds = append(trimmeds, float64(cycle.redis.trimmed))
		}
		fmt.Fprintf(&b, "| %d | %d | %.0f | %s | %s / %.0f | %d→%d | %d→%d | %d | %d | %d→%d | %s |\n",
			res.size, len(res.cycles), median(settleRates),
			time.Duration(median(expiries)).Round(time.Millisecond),
			time.Duration(median(trimDurs)).Round(time.Millisecond),
			median(trimmeds),
			last.keysAfterSettle.Live, last.keysAfterExpiry.Live,
			last.streamAfterSettle.Length, last.streamAfterTrim.Length,
			last.keysAfterSettle.Memory, last.memAfterSettle,
			last.streamAfterSettle.Memory, last.streamAfterTrim.Memory,
			redisStorageCorrectness(res))
	}

	b.WriteString("\n## NATS workload (medians over cycles)\n\n")
	b.WriteString("| Events | Cycles | Settle med (msg/s) | Cleanup med (ms, passes) | " +
		"Terminal med (ms, passes) | Tombstone med (ms, passes) | " +
		"Combined med (ms, passes) | Idle med (ms, passes) | Loop overhead med (ms) | " +
		"Enumeration med (ms) | Terminal enum med (ms) | Tombstone enum med (ms) | " +
		"Combined enum med (ms) | Record read med (ms) | Record delete med (ms) | " +
		"Marker purge med (ms) | " +
		"KV live settle→cleanup | Terminal settle | Backing msgs post-cleanup | " +
		"KV bytes settle→cleanup | Deletion markers last | History | Physical disk | Correctness |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, res := range results {
		if res.broker != "nats" {
			continue
		}
		settleRates := make([]float64, 0, len(res.cycles))
		cleanupDurs := make([]float64, 0, len(res.cycles))
		passes := make([]float64, 0, len(res.cycles))
		terminalDurs := make([]float64, 0, len(res.cycles))
		terminalPasses := make([]float64, 0, len(res.cycles))
		tombstoneDurs := make([]float64, 0, len(res.cycles))
		tombstonePasses := make([]float64, 0, len(res.cycles))
		combinedDurs := make([]float64, 0, len(res.cycles))
		combinedPasses := make([]float64, 0, len(res.cycles))
		idleDurs := make([]float64, 0, len(res.cycles))
		idlePasses := make([]float64, 0, len(res.cycles))
		loopOverheads := make([]float64, 0, len(res.cycles))
		enumerationDurs := make([]float64, 0, len(res.cycles))
		terminalEnumDurs := make([]float64, 0, len(res.cycles))
		tombstoneEnumDurs := make([]float64, 0, len(res.cycles))
		combinedEnumDurs := make([]float64, 0, len(res.cycles))
		recordReadDurs := make([]float64, 0, len(res.cycles))
		recordDeleteDurs := make([]float64, 0, len(res.cycles))
		markerPurgeDurs := make([]float64, 0, len(res.cycles))
		last := res.cycles[len(res.cycles)-1]
		for _, cycle := range res.cycles {
			settleRates = append(settleRates, cycle.settleRate)
			cleanupDurs = append(cleanupDurs, float64(cycle.nats.cleanupDur))
			passes = append(passes, float64(cycle.nats.cleanupPasses))
			terminalDurs = append(terminalDurs, float64(cycle.nats.cleanupTerminalDur))
			terminalPasses = append(terminalPasses, float64(cycle.nats.cleanupTerminalPasses))
			tombstoneDurs = append(tombstoneDurs, float64(cycle.nats.cleanupTombstoneDur))
			tombstonePasses = append(tombstonePasses, float64(cycle.nats.cleanupTombstonePasses))
			combinedDurs = append(combinedDurs, float64(cycle.nats.cleanupCombinedDur))
			combinedPasses = append(combinedPasses, float64(cycle.nats.cleanupCombinedPasses))
			idleDurs = append(idleDurs, float64(cycle.nats.cleanupIdleDur))
			idlePasses = append(idlePasses, float64(cycle.nats.cleanupIdlePasses))
			loopOverheads = append(loopOverheads, float64(cycle.nats.cleanupLoopOverhead))
			enumerationDurs = append(enumerationDurs, float64(cycle.nats.cleanupEnumerationDur))
			terminalEnumDurs = append(terminalEnumDurs, float64(cycle.nats.cleanupTerminalEnumerationDur))
			tombstoneEnumDurs = append(tombstoneEnumDurs, float64(cycle.nats.cleanupTombstoneEnumerationDur))
			combinedEnumDurs = append(combinedEnumDurs, float64(cycle.nats.cleanupCombinedEnumerationDur))
			recordReadDurs = append(recordReadDurs, float64(cycle.nats.cleanupRecordReadDur))
			recordDeleteDurs = append(recordDeleteDurs, float64(cycle.nats.cleanupRecordDeleteDur))
			markerPurgeDurs = append(markerPurgeDurs, float64(cycle.nats.cleanupMarkerPurgeDur))
		}
		n := last.nats
		fmt.Fprintf(&b,
			"| %d | %d | %.0f | %s / %.0f | %s / %.0f | %s / %.0f | %s / %.0f | %s / %.0f | %.3f | %s | %s | %s | %s | %s | %s | %s | %d→%d | %d | %d | %d→%d | %d | %d | n/a | %s |\n",
			res.size, len(res.cycles), median(settleRates),
			time.Duration(median(cleanupDurs)).Round(time.Millisecond),
			median(passes),
			time.Duration(median(terminalDurs)).Round(time.Millisecond),
			median(terminalPasses),
			time.Duration(median(tombstoneDurs)).Round(time.Millisecond),
			median(tombstonePasses),
			time.Duration(median(combinedDurs)).Round(time.Millisecond),
			median(combinedPasses),
			time.Duration(median(idleDurs)).Round(time.Millisecond),
			median(idlePasses),
			median(loopOverheads)/float64(time.Millisecond),
			time.Duration(median(enumerationDurs)).Round(time.Millisecond),
			time.Duration(median(terminalEnumDurs)).Round(time.Millisecond),
			time.Duration(median(tombstoneEnumDurs)).Round(time.Millisecond),
			time.Duration(median(combinedEnumDurs)).Round(time.Millisecond),
			time.Duration(median(recordReadDurs)).Round(time.Millisecond),
			time.Duration(median(recordDeleteDurs)).Round(time.Millisecond),
			time.Duration(median(markerPurgeDurs)).Round(time.Millisecond),
			n.kvAfterSettle.Live, n.kvAfterCleanup.Live,
			n.kvAfterSettle.Terminal,
			n.kvAfterCleanup.BackingMsgs,
			n.kvAfterSettle.BackingBytes, n.kvAfterCleanup.BackingBytes,
			n.kvAfterCleanup.DerivedDeleteMarkers,
			n.kvAfterCleanup.HistoryLimit,
			natsStorageCorrectness(res))
	}

	b.WriteString("\n## Guard preservation (protected / unsettled / unconfirmed / not-expired)\n\n")
	b.WriteString("| Broker | Retention | Protected | Unsettled | Unconfirmed | " +
		"Not-expired | Trim protected pending | Notes |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|\n")
	for _, guard := range guards {
		fmt.Fprintf(&b, "| %s | %s | %t | %t | %t | %t | %t | %s |\n",
			guard.broker, guard.retention, guard.protected, guard.unsettled,
			guard.unconfirmed, guard.notExpired, guard.trimProtected, guard.notes)
	}
	return b.String()
}

func renderStorageSummary(
	results []storageScenarioResult, guards []storageGuardResult,
) string {
	var b strings.Builder
	b.WriteString(renderStorageConcise(results, guards))
	b.WriteString("\n## Per-cycle detail\n\n")
	b.WriteString("### Redis\n\n")
	b.WriteString("| Events | Cycle | Publish (s) | Settle (s) | TTL min→max | " +
		"Keys settle/expiry/trim | Stream len before→after trim | Trimmed | " +
		"Invocation-key mem at settle (B) | Redis global used_memory settle→trim (B) | " +
		"Stream mem at trim (B) | XINFO entries-added |\n")
	b.WriteString("|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---|\n")
	for _, res := range results {
		if res.broker != "redis" {
			continue
		}
		for _, cycle := range res.cycles {
			rm := cycle.redis
			fmt.Fprintf(&b,
				"| %d | %d | %.2f | %.2f | %s→%s | %d/%d/%d | %d→%d | %d | %d | %d→%d | %d | %s |\n",
				res.size, cycle.cycle,
				cycle.publishDur.Seconds(), cycle.settleDur.Seconds(),
				rm.keysAfterSettle.TTLMin.Round(time.Millisecond),
				rm.keysAfterSettle.TTLMax.Round(time.Millisecond),
				rm.keysAfterSettle.Live, rm.keysAfterExpiry.Live,
				rm.keysAfterTrim.Live,
				rm.streamAfterExpiry.Length, rm.streamAfterTrim.Length,
				rm.trimmed,
				rm.keysAfterSettle.Memory,
				rm.memAfterSettle, rm.memAfterTrim,
				rm.streamAfterTrim.Memory,
				rm.streamAfterTrim.Info["entries-added"])
		}
	}
	b.WriteString("\n### NATS\n\n")
	b.WriteString("| Events | Cycle | Publish (s) | Settle (s) | Retention wait | " +
		"Cleanup (s, passes) | Terminal (s, passes) | Tombstone (s, passes) | " +
		"Combined (s, passes) | Idle (s, passes) | Loop overhead | " +
		"Enumeration (s) | Terminal enum (s) | Tombstone enum (s) | " +
		"Combined enum (s) | Record read (s) | Record delete (s) | Marker purge (s) | " +
		"Deleted/Retained/Preserved/Purged | KV live settle→cleanup | " +
		"KV msgs before→after | KV bytes before→after | Source msgs after settle | " +
		"Sample history | Physical disk |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---|\n")
	for _, res := range results {
		if res.broker != "nats" {
			continue
		}
		for _, cycle := range res.cycles {
			nm := cycle.nats
			disk := "n/a"
			if nm.physicalDiskBytes >= 0 {
				disk = formatBytes(nm.physicalDiskBytes)
			}
			fmt.Fprintf(&b,
				"| %d | %d | %.2f | %.2f | %s | %s / %d | %s / %d | %s / %d | %s / %d | %s / %d | %s | %s | %s | %s | %s | %s | %s | %s | %d/%d/%d/%d | %d→%d | %d→%d | %d→%d | %d | %d (%s) | %s |\n",
				res.size, cycle.cycle,
				cycle.publishDur.Seconds(), cycle.settleDur.Seconds(),
				nm.retentionWait.Round(time.Millisecond),
				nm.cleanupDur.Round(time.Millisecond), nm.cleanupPasses,
				nm.cleanupTerminalDur.Round(time.Millisecond), nm.cleanupTerminalPasses,
				nm.cleanupTombstoneDur.Round(time.Millisecond), nm.cleanupTombstonePasses,
				nm.cleanupCombinedDur.Round(time.Millisecond), nm.cleanupCombinedPasses,
				nm.cleanupIdleDur.Round(time.Millisecond), nm.cleanupIdlePasses,
				nm.cleanupLoopOverhead.Round(time.Millisecond),
				nm.cleanupEnumerationDur.Round(time.Millisecond),
				nm.cleanupTerminalEnumerationDur.Round(time.Millisecond),
				nm.cleanupTombstoneEnumerationDur.Round(time.Millisecond),
				nm.cleanupCombinedEnumerationDur.Round(time.Millisecond),
				nm.cleanupRecordReadDur.Round(time.Millisecond),
				nm.cleanupRecordDeleteDur.Round(time.Millisecond),
				nm.cleanupMarkerPurgeDur.Round(time.Millisecond),
				nm.cleanup.Deleted, nm.cleanup.Retained, nm.cleanup.Preserved,
				nm.cleanup.Purged,
				nm.kvAfterSettle.Live, nm.kvAfterCleanup.Live,
				nm.kvAfterSettle.BackingMsgs, nm.kvAfterCleanup.BackingMsgs,
				nm.kvAfterSettle.BackingBytes, nm.kvAfterCleanup.BackingBytes,
				nm.sourceMsgsAfterSettle,
				nm.sampleHistory, nm.sampleHistoryLastOps, disk)
		}
	}
	b.WriteString("\nNATS cleanup timing is reported as total maintenance wall time " +
		"(Cleanup) partitioned into timed per-pass calls: Terminal passes report " +
		"Deleted > 0 with Purged == 0, Tombstone passes report Purged > 0 with " +
		"Deleted == 0, Combined passes report both, and Idle passes report neither. " +
		"Loop overhead is the residual between Cleanup and the four phase durations. " +
		"The phase durations and loop overhead sum to total maintenance time. " +
		"Phase wall times include per-pass store binding/decoding, and component " +
		"timings include failed/retried attempts and may appear in passes " +
		"classified by outcome: an Idle pass reports neither Deleted nor Purged, " +
		"but its operation durations may still include enumeration or " +
		"preserved-record inspection. Enumeration is all lastRevision/nextRevision " +
		"time, Terminal/Tombstone/Combined enumeration isolate those pass classes, " +
		"and Record read/delete and Marker purge report the underlying StateCleanup " +
		"operation durations.\n")
	b.WriteString("\nNotes: NATS physical disk is reported as n/a because the " +
		"server store path is not exposed safely through TEST_NATS_URI; JetStream " +
		"logical storage is the backing-stream State.Bytes above. Production " +
		"cleanup reclaims Relay-owned deletion markers by purging each exact key " +
		"subject through the exclusive sequence after the marker, so post-cleanup " +
		"backing-stream msgs and deletion markers return to zero while newer " +
		"revisions, other keys, foreign keys, and the stream config stay " +
		"untouched. Deletion markers do not imply physical disk reclaim by " +
		"themselves. Redis stream memory comes from MEMORY USAGE " +
		"and length from XLEN/XINFO STREAM. Redis invocation-key memory is the " +
		"per-key MEMORY USAGE sum for the Relay invocation prefix; Redis global " +
		"used_memory is server-wide INFO memory, and stream memory is MEMORY USAGE " +
		"for the benchmark stream only.\n")
	return b.String()
}

func redisStorageCorrectness(res storageScenarioResult) string {
	for _, cycle := range res.cycles {
		rm := cycle.redis
		if rm.keysAfterSettle.Live != int64(res.size) ||
			rm.keysAfterSettle.TTL != int64(res.size) ||
			rm.keysAfterExpiry.Live != 0 ||
			rm.trimmed <= 0 ||
			rm.streamAfterTrim.Length != rm.streamAfterExpiry.Length-rm.trimmed {
			return "FAILED"
		}
	}
	return "ok"
}

func natsStorageCorrectness(res storageScenarioResult) string {
	for _, cycle := range res.cycles {
		nm := cycle.nats
		if nm.cleanup.Deleted != res.size ||
			nm.cleanup.Retained != 0 || nm.cleanup.Preserved != 0 ||
			nm.cleanup.Purged != res.size ||
			nm.kvAfterCleanup.Live != 0 ||
			nm.kvAfterSettle.Terminal != res.size ||
			nm.kvAfterSettle.BackingMsgs != uint64(res.size) ||
			nm.kvAfterCleanup.BackingMsgs != 0 ||
			nm.kvAfterCleanup.DerivedDeleteMarkers != 0 ||
			nm.sourceMsgsAfterSettle != 0 {
			return "FAILED"
		}
	}
	return "ok"
}

func logStorageScenario(t *testing.T, res storageScenarioResult) {
	t.Helper()
	for _, cycle := range res.cycles {
		if cycle.redis != nil {
			rm := cycle.redis
			t.Logf("broker=redis size=%d cycle=%d publish=%.2fs settle=%.2fs "+
				"ttlExpiry=%s trim=%.1fms/%d entries keys=%d→%d→%d "+
				"streamLen=%d→%d→%d redis_stream_memory_bytes_settle_to_trim=%d→%d "+
				"redis_invocation_key_memory_bytes_at_settle=%d "+
				"redis_global_used_memory_bytes_before_to_expiry_to_trim=%d→%d→%d",
				res.size, cycle.cycle,
				cycle.publishDur.Seconds(), cycle.settleDur.Seconds(),
				rm.expiryDur.Round(time.Millisecond),
				float64(rm.trimDur)/float64(time.Millisecond), rm.trimmed,
				rm.keysAfterSettle.Live, rm.keysAfterExpiry.Live,
				rm.keysAfterTrim.Live,
				rm.streamAfterSettle.Length, rm.streamAfterExpiry.Length,
				rm.streamAfterTrim.Length,
				rm.streamAfterSettle.Memory, rm.streamAfterTrim.Memory,
				rm.keysAfterSettle.Memory,
				rm.memBefore, rm.memAfterExpiry, rm.memAfterTrim)
		}
		if cycle.nats != nil {
			nm := cycle.nats
			t.Logf("broker=nats size=%d cycle=%d publish=%.2fs settle=%.2fs "+
				"retentionWait=%s cleanup=%.2fs passes=%d "+
				"terminalCleanup=%.2fs/%d tombstoneReclaim=%.2fs/%d "+
				"combined=%.2fs/%d idle=%.2fs/%d loopOverhead=%.3fs "+
				"enumeration=%.2fs terminalEnum=%.2fs tombstoneEnum=%.2fs "+
				"combinedEnum=%.2fs recordRead=%.2fs recordDelete=%.2fs markerPurge=%.2fs "+
				"scanned=%d deleted=%d retained=%d preserved=%d purged=%d "+
				"kvLive=%d→%d terminal=%d msgs=%d→%d bytes=%d→%d "+
				"deleteMarkers=%d history=%d sampleHistory=%d(%s) sourceMsgs=%d",
				res.size, cycle.cycle,
				cycle.publishDur.Seconds(), cycle.settleDur.Seconds(),
				nm.retentionWait.Round(time.Millisecond),
				nm.cleanupDur.Seconds(), nm.cleanupPasses,
				nm.cleanupTerminalDur.Seconds(), nm.cleanupTerminalPasses,
				nm.cleanupTombstoneDur.Seconds(), nm.cleanupTombstonePasses,
				nm.cleanupCombinedDur.Seconds(), nm.cleanupCombinedPasses,
				nm.cleanupIdleDur.Seconds(), nm.cleanupIdlePasses,
				nm.cleanupLoopOverhead.Seconds(),
				nm.cleanupEnumerationDur.Seconds(),
				nm.cleanupTerminalEnumerationDur.Seconds(),
				nm.cleanupTombstoneEnumerationDur.Seconds(),
				nm.cleanupCombinedEnumerationDur.Seconds(),
				nm.cleanupRecordReadDur.Seconds(),
				nm.cleanupRecordDeleteDur.Seconds(),
				nm.cleanupMarkerPurgeDur.Seconds(),
				nm.cleanup.Scanned, nm.cleanup.Deleted,
				nm.cleanup.Retained, nm.cleanup.Preserved, nm.cleanup.Purged,
				nm.kvAfterSettle.Live, nm.kvAfterCleanup.Live,
				nm.kvAfterSettle.Terminal,
				nm.kvAfterSettle.BackingMsgs, nm.kvAfterCleanup.BackingMsgs,
				nm.kvAfterSettle.BackingBytes, nm.kvAfterCleanup.BackingBytes,
				nm.kvAfterCleanup.DerivedDeleteMarkers,
				nm.kvAfterCleanup.HistoryLimit,
				nm.sampleHistory, nm.sampleHistoryLastOps,
				nm.sourceMsgsAfterSettle)
		}
	}
}

func cleanupCountsEqual(got, want brokernats.StateCleanup) bool {
	got.EnumerationDuration = 0
	got.RecordReadDuration = 0
	got.RecordDeleteDuration = 0
	got.MarkerPurgeDuration = 0
	want.EnumerationDuration = 0
	want.RecordReadDuration = 0
	want.RecordDeleteDuration = 0
	want.MarkerPurgeDuration = 0
	return got == want
}

func logStorageGuard(t *testing.T, guard storageGuardResult) {
	t.Helper()
	t.Logf("guard broker=%s retention=%s protected=%t unsettled=%t "+
		"unconfirmed=%t notExpired=%t trimProtected=%t notes=%s",
		guard.broker, guard.retention, guard.protected, guard.unsettled,
		guard.unconfirmed, guard.notExpired, guard.trimProtected, guard.notes)
}
