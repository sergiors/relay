//go:build integration

// Real-broker counterpart of the unit regression
// TestHandleRemovedExhaustedSiblingStillOwesDLQRow: both invocations
// carry REAL persisted exhausted markers while the message is still
// pending, alpha is removed from the registry, and the production
// Redis consumer drives the real runner.Handle through DLQ
// persistence, source ACK, and settlement. It pins the settlement
// consequence of the removal gap: alpha's owed dead-letter row must
// be persisted (attempt 3) and settled beside beta's before the ACK
// drains the message — a partial aggregate persists only beta's row
// and ACKs, losing alpha's row permanently.
package runner

import (
	"context"
	"sync/atomic"
	"testing"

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
		"alpha/index.run": exhaustedMarker(3),
		"beta/index.run":  exhaustedMarker(3),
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
