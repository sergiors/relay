//go:build integration

// Live parallel-sibling exhaustion through the REAL Redis path: both matched
// siblings execute concurrently in one delivery and BOTH exhaust their retry
// budget, so the aggregate must hand the stream layer two correctly-attributed
// dead-letter obligations — with no row, no ACK, and no returned dispatch
// until the still-gated sibling has joined. Unlike the seeded-marker
// aggregation coverage, every terminal marker here is produced by handlers
// that actually ran side by side through the bounded dispatcher.
package runner

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	invstate "relay/internal/invocation"
	"relay/internal/testutil"
)

// parallelHandleResult captures the single Handle return of the delivery so
// the aggregate's typed exhaustion can be asserted after settlement. The
// concrete wrapper type keeps an atomic.Value store race-free.
type parallelHandleResult struct {
	err error
}

// TestIntegrationParallelSiblingsBothExhaustSettleBothRows drives one
// delivery whose two siblings run concurrently through the real runner:
//
//	Given alpha gated mid-flight and beta failing its only attempt
//	(retries: 0) immediately, both dispatched by the same Handle,
//	When beta has already exhausted in this delivery while alpha is
//	still held mid-flight,
//	Then the delivery stays settled in no way: Handle has not returned,
//	the message remains in the PEL, no dead-letter row exists, beta's
//	marker reads exhausted:1 and alpha's reads running:,
//	When alpha is released and fails its only attempt,
//	Then exactly two rows are persisted — one per exhausted invocation,
//	attributed attempt 1 — settled exactly once after the ACK, the
//	aggregate carried both invocations in original match order despite
//	beta completing first, and neither sibling ever re-executes.
func TestIntegrationParallelSiblingsBothExhaustSettleBothRows(t *testing.T) {
	alpha := newParallelGateExecutor(errors.New("alpha boom"))
	beta := &countingExecutor{}
	beta.setFail(true)
	r := NewWithMetrics([]*PreparedApp{
		parallelSiblingApp(t, "alpha", 0, alpha),
		parallelSiblingApp(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	// Long idle pacing: no reclaim redelivery may interleave with the
	// held sibling, so a row or an ACK during the hold would prove
	// premature settlement of the still-running Handle.
	e := newEventEnvWithPacing(t, 0, nil, nil, time.Hour, time.Hour)
	t.Cleanup(alpha.openGate)
	id := e.xadd(`{"parallel":"both-exhaust"}`)

	var deliveries atomic.Int64
	var result atomic.Value // stores parallelHandleResult
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		result.Store(parallelHandleResult{err})
		deliveries.Add(1)
		return err
	})

	// Sibling sync point: alpha is gated inside its handler AND beta's
	// attempt-1 exhaustion from this same delivery is persisted — both
	// terminals produced by the concurrent dispatch.
	waitFor(t, func() bool {
		select {
		case <-alpha.entered:
		default:
			return false
		}
		v, err := e.stateField(id, "beta/index.run")
		return err == nil && strings.HasPrefix(v, "exhausted:1:")
	})

	// The delivery must not settle while a sibling is still running:
	// no returned dispatch, no ACK, and beta's owed dead letter is not
	// written early (rows appear only at settlement, before the ACK).
	if got := deliveries.Load(); got != 0 {
		t.Fatalf("dispatches returned = %d, want 0 while alpha is "+
			"still running (Handle must join before settling)", got)
	}
	if _, ok := e.pending(id); !ok {
		t.Fatal("message left the PEL while alpha was still running; " +
			"a premature ACK would lose beta's owed dead letter")
	}
	if rows := e.dlqEntries(id); len(rows) != 0 {
		t.Fatalf("DLQ rows = %+v, want none while a sibling is still "+
			"running (rows are persisted only at settlement)", rows)
	}
	if v, err := e.stateField(id, "beta/index.run"); err != nil ||
		!strings.HasPrefix(v, "exhausted:1:") {
		t.Fatalf("beta marker = %q, err = %v, want the attempt-1 "+
			"exhausted marker produced by this delivery", v, err)
	}
	if v, err := e.stateField(id, "alpha/index.run"); err != nil ||
		!strings.HasPrefix(v, "running:") {
		t.Fatalf("alpha marker = %q, err = %v, want "+
			"running:<deadline>:<attempt>:<token>", v, err)
	}
	if alpha.callCount() != 1 || beta.count() != 1 {
		t.Fatalf("calls alpha=%d beta=%d, want 1/1",
			alpha.callCount(), beta.count())
	}

	// Release alpha into its only-attempt failure (exhausted).
	alpha.openGate()

	e.eventually("both DLQ rows persisted and the message acknowledged",
		func() bool {
			if len(e.dlqEntries(id)) != 2 {
				return false
			}
			_, ok := e.pending(id)
			return !ok
		})
	e.eventually("both rows settled after the confirmed ACK", func() bool {
		rows := e.dlqEntries(id)
		return len(rows) == 2 &&
			rows[0].SettledAt != "" && rows[1].SettledAt != ""
	})
	e.eventually("invocation-state key terminal-retained after ACK", func() bool {
		return e.isRetained(id)
	})

	// Exactly one row per exhausted invocation, attributed attempt 1 and
	// settled exactly once — the row count must stay at two.
	rows := e.dlqEntries(id)
	if len(rows) != 2 {
		t.Fatalf("DLQ rows = %d, want exactly 2 (one per exhausted "+
			"invocation, persisted once)", len(rows))
	}
	want := map[string]int{
		"alpha/index.run": 1,
		"beta/index.run":  1,
	}
	got := map[string]int{}
	for _, row := range rows {
		got[row.App+"/"+row.Handler] = row.HandlerAttempts
		if row.SettledAt == "" {
			t.Errorf("row %s/%s settled_at = empty, want settled from "+
				"the confirmed ACK", row.App, row.Handler)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("row attribution = %+v, want exactly %+v", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("row %s attempts = %d, want %d", inv, got[inv], attempts)
		}
	}

	// The aggregate returned to the stream layer carried both
	// exhaustions in original match order (alpha first) despite beta
	// completing first, and the settled delivery was never redelivered.
	if d := deliveries.Load(); d != 1 {
		t.Fatalf("dispatches = %d, want exactly 1 (the settled "+
			"delivery is never redelivered under the long pacing)", d)
	}
	res, ok := result.Load().(parallelHandleResult)
	if !ok {
		t.Fatal("Handle result was not captured")
	}
	if !errors.Is(res.err, invstate.ErrInvocationExhausted) {
		t.Fatalf("Handle = %v (%T), want ErrInvocationExhausted",
			res.err, res.err)
	}
	var typed *invstate.HandlerExhaustedError
	if !errors.As(res.err, &typed) {
		t.Fatalf("Handle = %v (%T), want *HandlerExhaustedError",
			res.err, res.err)
	}
	if len(typed.Invocations) != 2 {
		t.Fatalf("exhausted invocations = %+v, want 2 entries",
			typed.Invocations)
	}
	for i, wantApp := range []string{"alpha", "beta"} {
		got := typed.Invocations[i]
		if got.App != wantApp || got.Handler != "index.run" ||
			got.Attempts != 1 {
			t.Fatalf("invocation %d = %+v, want %s/index.run attempt 1 "+
				"(match order, not completion order)", i, got, wantApp)
		}
	}
	if alpha.callCount() != 1 || beta.count() != 1 {
		t.Fatalf("calls alpha=%d beta=%d, want 1/1 (exhausted siblings "+
			"never re-execute across settlement)",
			alpha.callCount(), beta.count())
	}
}
