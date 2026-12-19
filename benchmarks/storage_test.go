//go:build benchmark

package benchmarks

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	brokernats "relay/internal/broker/nats"
	"relay/internal/dlq"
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

func runStorageCycles(
	t *testing.T, res storageScenarioResult,
	run func(int) storageCycleResult,
) storageScenarioResult {
	t.Helper()
	for cycle := 0; cycle < storageCycles; cycle++ {
		res.cycles = append(res.cycles, run(cycle))
	}
	return res
}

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

func (s *storageDLQStore) SaveDLQEntry(
	context.Context, dlq.Entry,
) (bool, error) {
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

func (s *storageDLQStore) GetDLQEntry(
	context.Context, string,
) (dlq.Entry, bool, error) {
	return dlq.Entry{}, false, nil
}

func (s *storageDLQStore) DeleteDLQEntry(
	context.Context, string,
) (bool, error) {
	return false, dlq.ErrEntryNotFound
}

func (s *storageDLQStore) ClaimDLQReplay(
	context.Context, string, time.Duration,
) (dlq.ReplayClaim, error) {
	return dlq.ReplayClaim{}, dlq.ErrEntryNotFound
}

func (s *storageDLQStore) ReleaseDLQReplay(
	context.Context, string, int64,
) error {
	return nil
}

func (s *storageDLQStore) DeleteDLQReplay(
	context.Context, string, int64,
) error {
	return nil
}

func (s *storageDLQStore) counts() (saves, marks int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves, s.marks
}

func storageGuardPayload(mode string) string {
	payload, _ := json.Marshal(map[string]string{storageGuardField: mode})
	return string(payload)
}
