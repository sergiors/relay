//go:build integration

// This file drives the PostgreSQL durable-DLQ contract through the REAL
// consumer flow against a real Redis server and a real PostgreSQL: a genuinely
// exhausted delivery routes its row and the delivery settles only after the
// confirmed ACK, and a PostgreSQL outage at the persist step leaves the source
// pending with no re-execution until the SAME delivery resumes without a
// duplicate row. The outage seam is the exported DLQStore config (a decorator
// over the production store), so no private consumer state is touched; the
// package-local suite keeps the tests that force the XACK itself to fail
// through the private invocation-state store hook.
package stream_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/testutil"
)

// exhaustion returns a handler that claims "fn/h", records its trace, marks it
// exhausted, and returns the runner's typed exhaustion error. On redelivery the
// claim is refused (already terminal), so it re-reports exhaustion from the
// retained attempt without a new execution. successfulCounts, when non-nil,
// counts the claims that actually started (a fresh execution).
func exhaustion(successfulCounts *atomic.Int64) brokerredis.Handler {
	return func(ctx context.Context, _ string, _ map[string]any) error {
		p, ok := brokerredis.InvocationStateFrom(ctx)
		if !ok {
			return &brokerredis.HandlerExhaustedError{Invocations: []brokerredis.ExhaustedInvocation{
				{App: "fn", Handler: "h", Attempts: 1},
			}}
		}
		started, claim, _, err := p.TryStart("fn/h", time.Hour)
		if err != nil || !started {
			// Already terminal (or protected): the runner would report it
			// without a new execution.
			return &brokerredis.HandlerExhaustedError{Invocations: []brokerredis.ExhaustedInvocation{
				{App: "fn", Handler: "h", Attempts: claim.Attempt},
			}}
		}
		if successfulCounts != nil {
			successfulCounts.Add(1)
		}
		p.RecordTrace("fn/h", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		p.MarkExhausted("fn/h", claim)
		return &brokerredis.HandlerExhaustedError{Invocations: []brokerredis.ExhaustedInvocation{
			{App: "fn", Handler: "h", Attempts: claim.Attempt, Err: brokerredis.ErrInvocationExhausted},
		}}
	}
}

// TestIntegrationDLQSuccessPathSettlesDelivery pins the ACK-success leg with a
// healthy transport: a genuinely exhausted delivery routes its row to
// PostgreSQL, the ACK succeeds, and the delivery is settled in the same
// operation — no reconciliation needed.
func TestIntegrationDLQSuccessPathSettlesDelivery(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, brokerredis.ConsumerConfig{})
	id := e.xadd(t, `{"a":1}`)

	e.start(exhaustion(nil))
	testutil.WaitFor(t, 8*time.Second, "exhausted delivery routed to the DLQ", func() bool {
		return len(e.dlqFor(id)) == 1
	})
	e.waitGone(t, id)
	e.stop(t)

	entries := e.dlqFor(id)
	if len(entries) != 1 {
		t.Fatalf("DLQ rows = %d, want 1", len(entries))
	}
	if entry := entries[0]; entry.SettledAt == "" {
		t.Fatalf("a confirmed ACK must settle the delivery: %+v", entry)
	}
	// Settlement reconciliation sees no work: the only delivery is already
	// settled.
	refs, err := e.dlqStore.ListUnsettledDLQDeliveries(context.Background(), "", 10)
	if err != nil {
		t.Fatalf("list unsettled: %v", err)
	}
	if len(refs) != 0 {
		t.Fatalf("unsettled deliveries after ACK = %+v, want none", refs)
	}
}

// TestIntegrationDLQPostgresUnavailableLeavesPendingAndNoReexecution pins the
// PostgreSQL-unavailable branch end to end against the live consumer loop:
// with the store seam down, the exhausted handler's row cannot be committed,
// so the source stays pending (no ACK, no counter-met DLQ) across reclaim
// cycles, and the handler is not re-executed (the exhausted marker in Redis
// fences every redelivery: TryStart refuses). Once the store recovers, the
// SAME delivery resumes: the row is written once, the message is ACKed, and
// the delivery is settled.
func TestIntegrationDLQPostgresUnavailableLeavesPendingAndNoReexecution(t *testing.T) {
	testutil.RequireRedis(t)
	// The seam starts down over a healthy per-test schema handle; heal()
	// models the server returning for the SAME schema.
	outage := &failSaveDLQStore{Store: testutil.NewState(t)}
	e := newEnv(t, brokerredis.ConsumerConfig{DLQStore: outage})
	id := e.xadd(t, `{"a":1}`)

	var successful atomic.Int64
	e.start(exhaustion(&successful))
	e.waitDelivered(t, id)

	// While PostgreSQL is down: the first claim ran once, then every
	// (re)delivery stays fenced, pending, and row-less.
	testutil.WaitFor(t, 8*time.Second, "first exhaustion claim recorded", func() bool {
		return successful.Load() == 1
	})
	waitSustained(t, "source pending, zero rows, no re-execution while PostgreSQL is down",
		700*time.Millisecond, func() bool {
			_, stillPending := e.pending()[id]
			return stillPending && len(e.dlqFor(id)) == 0 && successful.Load() == 1
		})

	// PostgreSQL returns: a redelivery commits the row once, ACKs, and the
	// confirmed ACK settles the delivery.
	outage.allow()
	testutil.WaitFor(t, 8*time.Second, "row committed and source acked after recovery", func() bool {
		_, ok := e.pending()[id]
		return !ok && len(e.dlqFor(id)) == 1
	})
	testutil.WaitFor(t, 8*time.Second, "delivery settled after the recovered ACK", func() bool {
		entry, ok := e.dlqEntry(id)
		return ok && entry.SettledAt != ""
	})
	e.stop(t)

	entries := e.dlqFor(id)
	if got := len(entries); got != 1 {
		t.Fatalf("DLQ rows after recovery = %d, want 1 (no duplicate, nothing lost)", got)
	}
	if entries[0].HandlerAttempts != 1 {
		t.Fatalf("recorded HandlerAttempts = %d, want the exhausted attempt 1", entries[0].HandlerAttempts)
	}
	if got := successful.Load(); got != 1 {
		t.Fatalf("successful handler claims = %d, want 1 (the outage must fence every redelivery)", got)
	}
}
