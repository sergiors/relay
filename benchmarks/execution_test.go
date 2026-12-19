//go:build benchmark

package benchmarks

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broker "relay/internal/broker"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
)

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
	if err := db.QueryRowContext(ctx,
		`SELECT count(*) FROM dlq`).Scan(&s.rows); err != nil {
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
