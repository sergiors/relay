//go:build integration

// Real-broker regression for removed-invocation convergence through the
// production runner -> shared processing -> Redis ACK-retention path: an
// invocation removed while its message is pending leaves an elapsed running
// marker that must converge away when the delivery settles unmatched.
// REQUIRES Redis and PostgreSQL (TEST_REDIS_URI, TEST_DATABASE_URI).
package runner

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/testutil"
)

func TestIntegrationRemovedElapsedInvocationConvergesOnSettlement(t *testing.T) {
	alpha := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
	}, testutil.DiscardLogger(), nil)

	e := newEventEnv(t)
	id := e.xadd(`{"agg":"removed-elapsed"}`)

	deadline := strconv.FormatInt(time.Now().Add(-time.Minute).UnixMilli(), 10)
	if err := e.client.HSet(context.Background(), e.invocationKey(id), map[string]any{
		"alpha/index.run":              "running:" + deadline + ":2:feedfacefeedfacefeedfacefeedface",
		"__generation:alpha/index.run": "0",
	}).Err(); err != nil {
		t.Fatalf("seed elapsed marker: %v", err)
	}

	r.Registry().Replace("alpha", nil)

	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		deliveries.Add(1)
		return r.Handle(ctx, msgID, event)
	})

	e.eventually("removed elapsed marker converged and message acknowledged", func() bool {
		if deliveries.Load() < 1 {
			return false
		}
		_, pending := e.pending(id)
		if pending || !e.isRetained(id) {
			return false
		}
		exists, err := e.client.HExists(context.Background(), e.invocationKey(id), "alpha/index.run").Result()
		return err == nil && !exists
	})
	if rows := e.dlqEntries(id); len(rows) != 0 {
		t.Fatalf("DLQ rows = %+v, want none for a non-exhausted removed invocation", rows)
	}
	if alpha.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (removed invocation must not run)", alpha.count())
	}
}
