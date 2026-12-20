//go:build benchmark

package benchmarks

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	broker "relay/internal/broker"
	redispkg "relay/internal/broker/redis"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

const (
	redisStorageConsumerName = "benchstorageconsumer"
	redisStorageTTLBatchSize = 500
)

func redisStorageScenario(
	t *testing.T, cli *goredis.Client, size int,
) storageScenarioResult {
	t.Helper()
	uri := testutil.RequireEnv(t, "TEST_REDIS_URI")
	stream := testutil.UniqueName(t, "storageredis")
	const group = "benchstoragegroup"
	prefix := "relay:invocation:" + redispkg.EncodeComponent(stream) +
		":" + redispkg.EncodeComponent(group) + ":"

	backend := openRedisBackend(t, cli, uri, stream, group, prefix)
	trimmer := backend.NewTrimmer()
	inspector := backend.NewDeliveryInspector()
	store := newStorageDLQStore()

	res := storageScenarioResult{broker: "redis", size: size}
	res = runStorageCycles(t, res, func(cycle int) storageCycleResult {
		return redisStorageCycle(
			t, cli, stream, group, prefix, trimmer, inspector, store, size, cycle)
	})
	if saves, marks := store.counts(); saves != 0 || marks != 0 {
		t.Fatalf("unmatched storage workload touched the DLQ store: "+
			"saves=%d marks=%d", saves, marks)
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

	lastID, pubDur := publishRedisStorageBatch(t, cli, stream, size)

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

	settleDur, settledAt, timedOut, pending := waitRedisStorageSettled(
		t, cli, stream, group, handler, size)
	if timedOut {
		cancel()
		joinConsumer(t, done)
		t.Fatalf("redis settle timeout: calls=%d pending=%d",
			handler.calls.Load(), pending)
	}
	cancel()
	joinConsumer(t, done)
	requireCleanDispatch(t, handler, meters, size, recvBefore, unmatchedBefore)

	ids := handler.samples()
	if len(ids) > 0 {
		requireSettledSamples(t, inspector, stream, group, ids)
	}

	statsAfterSettle := requireRedisKeyStats(t, ctx, cli, prefix)
	if statsAfterSettle.Live != int64(size) ||
		statsAfterSettle.TTL != int64(size) ||
		statsAfterSettle.Persistent != 0 {
		t.Fatalf("after settle keys = %+v, want %d live keys all with terminal TTL",
			statsAfterSettle, size)
	}
	streamAfterSettle := requireRedisStreamMetrics(t, ctx, cli, stream)
	memAfterSettle := redisUsedMemory(t, cli)

	expiryDur := waitRedisTTLExpiry(t, cli, prefix, settledAt)
	statsAfterExpiry := requireRedisKeyStats(t, ctx, cli, prefix)
	if statsAfterExpiry.Live != 0 || statsAfterExpiry.Persistent != 0 {
		t.Fatalf("after terminal TTL expiry keys = %+v, want 0 live",
			statsAfterExpiry)
	}
	streamAfterExpiry := requireRedisStreamMetrics(t, ctx, cli, stream)
	memAfterExpiry := redisUsedMemory(t, cli)

	trimmed, trimDur := trimRedisAcked(t, trimmer, stream, lastID, size)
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

func publishRedisStorageBatch(
	t *testing.T, cli *goredis.Client, stream string, size int,
) (string, time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout(size))
	defer cancel()
	var lastID string
	start := time.Now()
	for i := 0; i < size; i++ {
		id, err := cli.XAdd(ctx, &goredis.XAddArgs{
			Stream: stream,
			Values: map[string]any{"value": storagePayload},
		}).Result()
		if err != nil {
			t.Fatalf("publish %d/%d: %v", i+1, size, err)
		}
		lastID = id
	}
	return lastID, time.Since(start)
}

func waitRedisStorageSettled(
	t *testing.T, cli *goredis.Client, stream, group string,
	handler *unmatchedHandler, size int,
) (settleDur time.Duration, settledAt time.Time, timedOut bool, pending int64) {
	t.Helper()
	start := time.Now()
	deadline := time.Now().Add(settleTimeout(size))
	for {
		pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
		summary, err := cli.XPending(pctx, stream, group).Result()
		pcancel()
		if err == nil && summary.Count == 0 && handler.calls.Load() == int64(size) {
			return time.Since(start), time.Now(), false, summary.Count
		}
		if time.Now().After(deadline) {
			return 0, time.Time{}, true, summaryCount(summary)
		}
		time.Sleep(pollInterval)
	}
}

func waitRedisTTLExpiry(
	t *testing.T, cli *goredis.Client, prefix string, settledAt time.Time,
) time.Duration {
	t.Helper()
	testutil.WaitFor(t, storageRetention+30*time.Second,
		"redis terminal invocation-state TTL expiry", func() bool {
			stats, err := scanRedisKeyStats(context.Background(), cli, prefix)
			return err == nil && stats.Live == 0 && stats.TTL == 0 &&
				stats.Persistent == 0
		})
	return time.Since(settledAt)
}

func trimRedisAcked(
	t *testing.T, trimmer broker.Trimmer, stream, lastID string, size int,
) (int64, time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(),
		time.Minute+time.Duration(size/1000)*time.Second)
	defer cancel()
	start := time.Now()
	var trimmed int64
	for pass := 0; ; pass++ {
		if pass >= 100 {
			t.Fatalf("production ACKED trim did not converge after %d passes", pass)
		}
		removed, err := trimmer.TrimAcked(ctx, stream, nextStreamID(lastID))
		if err != nil {
			t.Fatalf("production ACKED trim (requires Redis 8.2+ "+
				"XTRIM ... ACKED): %v", err)
		}
		trimmed += removed
		if removed == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			t.Fatalf("production ACKED trim context: %v", err)
		}
	}
	return trimmed, time.Since(start)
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

func (h *redisGuardHandler) snapshot() (
	calls int, ids map[string]string, errs []string,
) {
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

	backend := openRedisBackend(t, cli, uri, stream, group, prefix)

	ctx := context.Background()
	publishOrder := []string{
		"protected", "unsettled", "unconfirmed", "not_expired",
	}
	ids, lastID := publishRedisGuardMessages(t, cli, stream, publishOrder)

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

	waitRedisGuardSettled(t, cli, stream, group, handler, len(publishOrder))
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

	keys := redisGuardKeys(stream, group, recorded)
	requireRedisGuardState(t, ctx, cli, keys)
	waitRedisGuardExpiry(t, ctx, cli, keys["not_expired"],
		[]string{keys["protected"], keys["unsettled"], keys["unconfirmed"]})
	trimmed := trimRedisGuard(t, ctx, cli, backend, stream, group,
		lastID, ids,
		[]string{keys["protected"], keys["unsettled"], keys["unconfirmed"]})

	return storageGuardResult{
		broker: "redis", retention: storageRetention,
		protected: true, unsettled: true, unconfirmed: true,
		notExpired: true, trimProtected: true,
		notes: fmt.Sprintf(
			"ACKED trim removed %d guard entries (pending entries "+
				"protected)", trimmed),
	}
}

func publishRedisGuardMessages(
	t *testing.T, cli *goredis.Client, stream string, modes []string,
) (map[string]string, string) {
	t.Helper()
	ctx := context.Background()
	ids := make(map[string]string, len(modes))
	var lastID string
	for _, mode := range modes {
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
	return ids, lastID
}

func waitRedisGuardSettled(
	t *testing.T, cli *goredis.Client, stream, group string,
	handler *redisGuardHandler, wantCalls int,
) {
	t.Helper()
	testutil.WaitFor(t, 20*time.Second,
		"redis guard consumption and terminal retention", func() bool {
			calls, current, _ := handler.snapshot()
			if calls != wantCalls || current["not_expired"] == "" {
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
}

func redisGuardKeys(
	stream, group string, recorded map[string]string,
) map[string]string {
	return map[string]string{
		"protected": redispkg.InvocationStateKey(
			stream, group, recorded["protected"]),
		"unsettled": redispkg.InvocationStateKey(
			stream, group, recorded["unsettled"]),
		"unconfirmed": redispkg.InvocationStateKey(
			stream, group, recorded["unconfirmed"]),
		"not_expired": redispkg.InvocationStateKey(
			stream, group, recorded["not_expired"]),
	}
}

func requireRedisGuardState(
	t *testing.T, ctx context.Context, cli *goredis.Client, keys map[string]string,
) {
	t.Helper()
	requireRedisGuardPendingKey(t, ctx, cli, keys["protected"], -1, func() {
		value, err := cli.HGet(ctx, keys["protected"], "guard/protected").Result()
		if err != nil || !strings.HasPrefix(value, "running:") {
			t.Fatalf("protected marker = %q (err %v), want running", value, err)
		}
	})
	requireRedisGuardPendingKey(t, ctx, cli, keys["unsettled"], -1, func() {
		value, err := cli.HGet(ctx, keys["unsettled"], "__classification").Result()
		if err != nil || value != "1" {
			t.Fatalf("unsettled classification = %q (err %v), want 1", value, err)
		}
	})
	requireRedisGuardPendingKey(t, ctx, cli, keys["unconfirmed"], -1, func() {
		value, err := cli.HGet(ctx, keys["unconfirmed"], "guard/unconfirmed").Result()
		if err != nil || value != "ok" {
			t.Fatalf("unconfirmed marker = %q (err %v), want ok", value, err)
		}
		receipt, err := cli.HExists(
			ctx, keys["unconfirmed"], redispkg.AckReceiptField).Result()
		if err != nil || receipt {
			t.Fatalf("unconfirmed ACK receipt exists = %v (err %v), "+
				"want false", receipt, err)
		}
	})

	notExpiredKey := keys["not_expired"]
	notExpiredTTL, err := cli.PTTL(ctx, notExpiredKey).Result()
	if err != nil || notExpiredTTL <= 0 ||
		notExpiredTTL > storageRetention+time.Second {
		t.Fatalf("not-expired terminal PTTL = %s (err %v), want (0, %s]",
			notExpiredTTL, err, storageRetention+time.Second)
	}
	terminal, err := cli.HGet(ctx, notExpiredKey, "__terminal").Result()
	if err != nil || terminal != "1" {
		t.Fatalf("not-expired terminal marker = %q (err %v), want 1", terminal, err)
	}
}

func waitRedisGuardExpiry(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	notExpiredKey string, pendingKeys []string,
) {
	t.Helper()
	testutil.WaitFor(t, storageRetention+15*time.Second,
		"redis guard terminal TTL expiry", func() bool {
			exists, err := cli.Exists(context.Background(), notExpiredKey).Result()
			return err == nil && exists == 0
		})
	for _, key := range pendingKeys {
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
}

func trimRedisGuard(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	backend *redispkg.Backend, stream, group, lastID string,
	ids map[string]string, pendingKeys []string,
) int64 {
	t.Helper()
	trimCtx, trimCancel := context.WithTimeout(ctx, time.Minute)
	trimmed, err := backend.NewTrimmer().TrimAcked(
		trimCtx, stream, nextStreamID(lastID))
	trimCancel()
	if err != nil {
		t.Fatalf("guard production ACKED trim: %v", err)
	}
	if trimmed <= 0 {
		t.Fatalf("guard production ACKED trim removed %d entries, want >0", trimmed)
	}
	for _, id := range []string{
		ids["protected"], ids["unsettled"], ids["unconfirmed"],
	} {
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
	for _, key := range pendingKeys {
		exists, err := cli.Exists(ctx, key).Result()
		if err != nil || exists != 1 {
			t.Fatalf("pending guard key %s exists after trim = %d (err %v), want 1",
				key, exists, err)
		}
	}
	return trimmed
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
