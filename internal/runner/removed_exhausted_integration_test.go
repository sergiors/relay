//go:build integration

// Real-broker counterpart of the refusal-driven historical exhaustion
// recovery contract (processing typed Settlement metadata): both invocations carry
// REAL persisted exhausted markers while the message is still pending, alpha is
// removed from the registry, and the production Redis consumer drives the real
// runner.Handle — now through the shared processing recovery pass — across DLQ
// persistence, source ACK, and settlement. It pins the settlement consequence
// of the removal gap end to end: alpha's owed dead-letter row (attempt 3) must
// be recovered and persisted beside beta's BEFORE the ACK drains the message —
// a recovery pass that attributed only the current match would persist beta's
// row and ACK, losing alpha's row permanently. The runner-level half of the
// contract (Handle enumerates only the current matched set) is pinned by the
// unit tests TestHandleRemovedExhaustedSiblingReportsCurrentMatchedAggregate
// and TestHandleSoleRemovedExhaustedReturnsNilWithoutHistoryDiscovery.
package runner

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"relay/internal/dlq"
	"relay/internal/testutil"
)

// TestIntegrationRemovedExhaustedSiblingSettlesBothRows drives the
// removed-exhausted scenario end to end against real Redis and
// PostgreSQL:
//
//	Given one delivery matching two invocations that BOTH already
//	carry terminal exhausted markers (attempt 3) while the message
//	is still pending — the re-route window where an earlier DLQ
//	write or post-DLQ ACK failed and both dead-letter rows are owed —
//	and alpha is then removed from the registry,
//	When the message is redelivered (only beta still matches),
//	Then every exhausted marker is collected, BOTH rows are
//	persisted with attributed attempt counts, the source is ACKed,
//	and both rows are marked settled exactly once.
func TestIntegrationRemovedExhaustedSiblingSettlesBothRows(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	e := newEventEnv(t)
	id := e.xadd(`{"agg":"removed-exhausted"}`)

	// Seed the re-route window directly in the invocation-state hash,
	// in the exact grammar the adapter parses.
	if err := e.client.HSet(context.Background(), e.invocationKey(id), map[string]any{
		"alpha/index.run":              exhaustedMarker(3),
		"__generation:alpha/index.run": "0",
		"beta/index.run":               exhaustedMarker(3),
		"__generation:beta/index.run":  "0",
	}).Err(); err != nil {
		t.Fatalf("seed exhausted markers: %v", err)
	}

	// Alpha is removed before the redelivery.
	r.Registry().Replace("alpha", nil)

	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		deliveries.Add(1)
		return err
	})

	// Wait until the disposition is observable one way or the other —
	// the desired complete settlement (both rows, ACK) or the
	// defect's signature (a row appearing and the message leaving
	// the PEL with a sibling's row missing).
	e.eventually("a DLQ row persisted and the message acknowledged", func() bool {
		if deliveries.Load() < 1 || len(e.dlqEntries(id)) < 1 {
			return false
		}
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("every persisted row settled after the confirmed ACK", func() bool {
		rows := e.dlqEntries(id)
		if len(rows) < 1 {
			return false
		}
		for _, row := range rows {
			if row.SettledAt == "" {
				return false
			}
		}
		return true
	})

	rows := e.dlqEntries(id)
	if len(rows) != 2 {
		t.Fatalf("DLQ rows = %+v, want exactly 2 (alpha/index.run:3 and beta/index.run:3, settled before the ACK; a partial aggregate loses the removed sibling's row when the source is acknowledged)", rows)
	}
	got := map[string]int{}
	for _, row := range rows {
		got[row.App+"/"+row.Handler] = row.HandlerAttempts
		if row.SettledAt == "" {
			t.Errorf("row %s/%s settled_at = empty, want settled from the confirmed ACK", row.App, row.Handler)
		}
	}
	want := map[string]int{"alpha/index.run": 3, "beta/index.run": 3}
	if len(got) != len(want) {
		t.Fatalf("row attribution = %+v, want exactly %+v", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("row %s attempts = %d, want %d", inv, got[inv], attempts)
		}
	}
	e.eventually("invocation-state key terminal-retained after DLQ and ACK", func() bool {
		return e.isRetained(id)
	})
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; terminal skips never execute)", alpha.count(), beta.count())
	}
}

// TestIntegrationSoleRemovedExhaustedRecoversRowBeforeAck pins the
// empty-current-matching scenario end to end against real Redis and
// PostgreSQL: the ONLY invocation that ever ran already exhausted, its earlier
// DLQ write or ACK failed (message still pending), and the app was then
// removed — so nothing matches on redelivery.
//
//	Given one pending delivery whose single invocation carries a REAL
//	terminal exhausted marker (attempt 3) and whose app is then
//	removed from the registry,
//	When the message is redelivered (the current matched set is
//	empty, so runner.Handle itself reports nothing),
//	Then shared processing's recovery pass still discovers the
//	uncovered obligation, persists EXACTLY ONE dead-letter row for
//	alpha/index.run with attempt 3, validates it against the durable
//	marker, ACKs the source with complete coverage, and marks the
//	row settled — with no handler execution and no marker mutation.
//
// A recovery regression here would ACK the delivery with no row ever written
// (the lost-dead-letter defect), so the row, its attribution, its settlement,
// and the drained PEL are all asserted.
func TestIntegrationSoleRemovedExhaustedRecoversRowBeforeAck(t *testing.T) {
	alpha := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
	}, testutil.DiscardLogger(), nil)

	e := newEventEnv(t)
	id := e.xadd(`{"agg":"removed-sole"}`)

	if err := e.client.HSet(context.Background(), e.invocationKey(id), map[string]any{
		"alpha/index.run":              exhaustedMarker(3),
		"__generation:alpha/index.run": "0",
	}).Err(); err != nil {
		t.Fatalf("seed exhausted marker: %v", err)
	}

	// Alpha is removed before the redelivery: nothing matches anymore.
	r.Registry().Replace("alpha", nil)

	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		deliveries.Add(1)
		return err
	})

	e.eventually("the recovered dead-letter row persisted and the message acknowledged", func() bool {
		if deliveries.Load() < 1 || len(e.dlqEntries(id)) < 1 {
			return false
		}
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("the recovered row settled after the confirmed ACK", func() bool {
		rows := e.dlqEntries(id)
		return len(rows) == 1 && rows[0].SettledAt != ""
	})

	rows := e.dlqEntries(id)
	if len(rows) != 1 {
		t.Fatalf("DLQ rows = %+v, want exactly 1 (alpha/index.run recovered from durable state before the ACK)", rows)
	}
	row := rows[0]
	if row.App != "alpha" || row.Handler != "index.run" || row.HandlerAttempts != 3 {
		t.Fatalf("row attribution = (%s/%s, attempts %d), want (alpha/index.run, 3) from the durable marker",
			row.App, row.Handler, row.HandlerAttempts)
	}
	if row.SettledAt == "" {
		t.Fatal("row settled_at = empty, want settled from the confirmed ACK")
	}
	e.eventually("invocation-state key terminal-retained after DLQ and ACK", func() bool {
		return e.isRetained(id)
	})
	if v, err := e.stateField(id, "alpha/index.run"); err != nil || v != exhaustedMarker(3) {
		t.Fatalf("alpha marker = %q, err = %v, want the attempt-3 marker retained verbatim", v, err)
	}
	if alpha.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (a terminal skip never executes, removed or not)", alpha.count())
	}
}

// flakyDLQStore injects PostgreSQL persistence failures around the durable
// DLQ store, so a test can pin the write-before-ACK ordering: while failing,
// no row becomes durable and the source must never be acknowledged.
type flakyDLQStore struct {
	dlq.Store
	mu      sync.Mutex
	failing bool
}

func (s *flakyDLQStore) setFailing(failing bool) {
	s.mu.Lock()
	s.failing = failing
	s.mu.Unlock()
}

func (s *flakyDLQStore) SaveDLQEntry(ctx context.Context, entry dlq.Entry) (bool, error) {
	s.mu.Lock()
	failing := s.failing
	s.mu.Unlock()
	if failing {
		return false, errors.New("postgres unavailable (injected failure)")
	}
	return s.Store.SaveDLQEntry(ctx, entry)
}

// TestIntegrationRemovedExhaustedDLQPersistenceFailureKeepsPending pins the
// failed-PG-no-ACK regression for the recovery path against real Redis:
//
//	Given both exhausted siblings with alpha removed (so recovery is
//	what would supply alpha's row) and an injected PostgreSQL
//	persistence failure,
//	When the message is delivered repeatedly,
//	Then every delivery re-runs recovery, the dead-letter write fails,
//	and the source is NEVER acknowledged: no row exists, the message
//	stays in the PEL across reclaims, markers stay verbatim, and no
//	handler executes.
//
//	When PostgreSQL recovers,
//	Then the next delivery persists BOTH rows (exact identities and
//	attempts), ACKs once, and marks both settled exactly once.
func TestIntegrationRemovedExhaustedDLQPersistenceFailureKeepsPending(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	flaky := &flakyDLQStore{failing: true}
	e := newEventEnvWithDLQ(t, 0, nil, func(s dlq.Store) dlq.Store {
		flaky.Store = s
		return flaky
	})
	id := e.xadd(`{"agg":"pg-outage"}`)

	if err := e.client.HSet(context.Background(), e.invocationKey(id), map[string]any{
		"alpha/index.run":              exhaustedMarker(3),
		"__generation:alpha/index.run": "0",
		"beta/index.run":               exhaustedMarker(3),
		"__generation:beta/index.run":  "0",
	}).Err(); err != nil {
		t.Fatalf("seed exhausted markers: %v", err)
	}
	r.Registry().Replace("alpha", nil)

	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		deliveries.Add(1)
		return err
	})

	// While persistence fails: repeated deliveries, zero rows, delivery
	// pending — the recovered obligation is owed, not discarded.
	e.eventually("a second delivery after the failed persistence", func() bool {
		return deliveries.Load() >= 2
	})
	if rows := e.dlqEntries(id); len(rows) != 0 {
		t.Fatalf("DLQ rows = %+v, want none while PostgreSQL persistence fails", rows)
	}
	if _, ok := e.pending(id); !ok {
		t.Fatal("message left the PEL despite failed DLQ persistence; the owed dead letters would be lost")
	}
	if v, err := e.stateField(id, "alpha/index.run"); err != nil || v != exhaustedMarker(3) {
		t.Fatalf("alpha marker = %q, err = %v, want the attempt-3 marker untouched", v, err)
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (terminal skips never execute)",
			alpha.count(), beta.count())
	}

	// PostgreSQL recovers; the next redelivery persists the complete set.
	flaky.setFailing(false)

	e.eventually("both recovered rows persisted and the message acknowledged", func() bool {
		if len(e.dlqEntries(id)) != 2 {
			return false
		}
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("both rows settled after the confirmed ACK", func() bool {
		rows := e.dlqEntries(id)
		if len(rows) != 2 {
			return false
		}
		return rows[0].SettledAt != "" && rows[1].SettledAt != ""
	})

	rows := e.dlqEntries(id)
	got := map[string]int{}
	for _, row := range rows {
		got[row.App+"/"+row.Handler] = row.HandlerAttempts
	}
	want := map[string]int{"alpha/index.run": 3, "beta/index.run": 3}
	if len(got) != len(want) {
		t.Fatalf("row attribution = %+v, want exactly %+v", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("row %s attempts = %d, want %d", inv, got[inv], attempts)
		}
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 throughout", alpha.count(), beta.count())
	}
}

// TestIntegrationRemovedExhaustedPartialRowsIdempotent pins idempotent
// recovery persistence: when a prior delivery already committed SOME dead-letter
// rows but crashed or was refused before the ACK, the redelivery re-runs the
// full recovery and re-supplies the complete obligation set — already-committed
// rows must not duplicate (stable per-delivery+invocation identity), the missing
// row is written, and the single confirmed ACK settles every row exactly once.
func TestIntegrationRemovedExhaustedPartialRowsIdempotent(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	e := newEventEnv(t)
	id := e.xadd(`{"agg":"partial-rows"}`)

	if err := e.client.HSet(context.Background(), e.invocationKey(id), map[string]any{
		"alpha/index.run":              exhaustedMarker(3),
		"__generation:alpha/index.run": "0",
		"beta/index.run":               exhaustedMarker(3),
		"__generation:beta/index.run":  "0",
	}).Err(); err != nil {
		t.Fatalf("seed exhausted markers: %v", err)
	}

	// A prior delivery committed alpha's row and then failed before the ACK:
	// pre-seed it with the exact stable identity production derives, unsettled.
	deliveryID := dlq.NewDeliveryID(e.stream, e.group, id)
	inserted, err := e.dlqStore.SaveDLQEntry(context.Background(), dlq.Entry{
		ID:              dlq.NewIDForDelivery(deliveryID, "alpha/index.run"),
		Source:          e.stream,
		SourceGroup:     e.group,
		SourceMessageID: id,
		DeliveryID:      deliveryID,
		Reason:          "invocation exhausted: app \"alpha\" handler \"index.run\" exhausted after 3 handler attempts",
		App:             "alpha",
		Handler:         "index.run",
		HandlerAttempts: 3,
	})
	if err != nil || !inserted {
		t.Fatalf("seed partial row = (inserted %v, err %v), want (true, nil)", inserted, err)
	}

	r.Registry().Replace("alpha", nil)

	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		deliveries.Add(1)
		return err
	})

	e.eventually("both rows persisted (the pre-committed row not duplicated) and acknowledged", func() bool {
		if len(e.dlqEntries(id)) != 2 {
			return false
		}
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("both rows settled exactly once after the confirmed ACK", func() bool {
		rows := e.dlqEntries(id)
		if len(rows) != 2 {
			return false
		}
		return rows[0].SettledAt != "" && rows[1].SettledAt != ""
	})

	rows := e.dlqEntries(id)
	if len(rows) != 2 {
		t.Fatalf("DLQ rows = %d, want exactly 2 — the redelivery re-supplied the complete obligation set without duplicating the pre-committed alpha row", len(rows))
	}
	got := map[string]int{}
	settled := map[string]bool{}
	for _, row := range rows {
		key := row.App + "/" + row.Handler
		got[key] = row.HandlerAttempts
		settled[key] = row.SettledAt != ""
	}
	want := map[string]int{"alpha/index.run": 3, "beta/index.run": 3}
	if len(got) != len(want) {
		t.Fatalf("row attribution = %+v, want exactly %+v (one row per invocation)", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("row %s attempts = %d, want %d", inv, got[inv], attempts)
		}
		if !settled[inv] {
			t.Errorf("row %s settled_at = empty, want settled from the confirmed ACK", inv)
		}
	}
	if deliveries.Load() < 1 {
		t.Fatalf("deliveries = %d, want >= 1", deliveries.Load())
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0", alpha.count(), beta.count())
	}
}
