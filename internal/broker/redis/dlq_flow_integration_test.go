//go:build integration

// This file keeps the package-local half of the PostgreSQL durable-DLQ
// transport seam: the source XACK that follows a genuinely-persisted DLQ row
// is forced to fail deterministically through the private invocation-state
// store hook (a seam with no exported equivalent), and a redelivery completes
// the message without a second row — row and delivery unsettled exactly while
// the source ACK has not resolved; a placeholder (malformed message) behaves
// identically. The black-box success-path and PostgreSQL-outage flows run
// through the live consumer in tests/integration/stream.
//
// Excluded from the default suite by the integration build tag; REQUIRES Redis
// at TEST_REDIS_URI and PostgreSQL at
// TEST_DATABASE_URI, failing rather than skipping when either is absent.
package redis

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/dlq"
	"relay/internal/testutil"
)

// failAckAfterTraceReadStore decorates the real Redis-backed invocation store.
// After the FIRST successful traceReference read (routeToDLQ reads the exhausted
// invocation's lineage right before committing its DLQ row, after the claim
// validation) it runs afterRead, which the test uses to close the consumer's
// Redis client: the XACK routeToDLQ performs after the PostgreSQL row is
// committed is then deterministically refused (redis.ErrClosed) while the DLQ
// row is already durable. Every other method is delegated to the wrapped store
// unchanged, so this is a narrow failure seam, not a reimplementation.
type failAckAfterTraceReadStore struct {
	invocationStateStore
	afterRead func()
	once      sync.Once
}

func (s *failAckAfterTraceReadStore) traceReference(ctx context.Context, stream, group, msgID, invocation string) (string, error) {
	lineage, err := s.invocationStateStore.traceReference(ctx, stream, group, msgID, invocation)
	if err == nil {
		s.once.Do(s.afterRead)
	}
	return lineage, err
}

// pendingForClient reports whether id is in the group's PEL, using cli.
func pendingForClient(t *testing.T, cli *redis.Client, stream, group, id string) bool {
	t.Helper()
	entries, err := cli.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: stream, Group: group, Start: "-", End: "+", Count: 100,
	}).Result()
	if err != nil {
		t.Fatalf("xpending: %v", err)
	}
	for _, pe := range entries {
		if pe.ID == id {
			return true
		}
	}
	return false
}

// readPendingForConsumer reads the consumer's still-pending PEL entry with
// wantID (XREADGROUP with "0" reads that consumer's history), so a test can
// drive a redelivery through processMessage after the original XACK failed.
func readPendingForConsumer(t *testing.T, cli *redis.Client, stream, group, consumer, wantID string) redis.XMessage {
	t.Helper()
	msgs, err := cli.XReadGroup(context.Background(), &redis.XReadGroupArgs{
		Group:    group,
		Consumer: consumer,
		Streams:  []string{stream, "0"},
		Count:    100,
	}).Result()
	if err != nil {
		t.Fatalf("xreadgroup pending: %v", err)
	}
	for _, s := range msgs {
		for _, m := range s.Messages {
			if m.ID == wantID {
				return m
			}
		}
	}
	t.Fatalf("pending message %s not found for consumer %s", wantID, consumer)
	return redis.XMessage{}
}

// waitRetainedForClient is the client-explicit form of testEnv.waitRetained,
// used after the consumer's own client was closed: the invocation-state hash
// must carry the terminal marker and a positive retention TTL.
func waitRetainedForClient(t *testing.T, cli *redis.Client, key string) {
	t.Helper()
	testutil.WaitFor(t, 8*time.Second, "invocation state terminal-retained", func() bool {
		v, err := cli.HGet(context.Background(), key, terminalField).Result()
		if err != nil || v != "1" {
			return false
		}
		d, err := cli.PTTL(context.Background(), key).Result()
		return err == nil && d > 0
	})
}

// exhaustion returns a handler that claims "fn/h", records its trace, marks it
// exhausted, and returns the runner's typed exhaustion error. On redelivery the
// claim is refused (already terminal), so it re-reports exhaustion from the
// retained attempt without a new execution.
func exhaustion() func(ctx context.Context, msgID string, ev map[string]any) error {
	return func(ctx context.Context, _ string, _ map[string]any) error {
		p, ok := InvocationStateFrom(ctx)
		if !ok {
			return &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
				{App: "fn", Handler: "h", Attempts: 1},
			}}
		}
		started, claim, _, err := p.TryStart("fn/h", time.Hour)
		if err != nil || !started {
			// Already terminal (or protected): the runner would report it
			// without a new execution.
			return &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
				{App: "fn", Handler: "h", Attempts: claim.Attempt},
			}}
		}
		p.RecordTrace("fn/h", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		p.MarkExhausted("fn/h", claim)
		return &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{App: "fn", Handler: "h", Attempts: claim.Attempt, Err: ErrInvocationExhausted},
		}}
	}
}

// TestIntegrationDLQPersistedBeforeACKSettledAfterACK pins the write/settle
// ordering at the seam between the two transports: processMessage commits the
// DLQ rows BEFORE the source ACK and marks the delivery settled only after the
// ACK resolves. With the real PostgreSQL and real Redis wired, a successful
// delivery leaves exactly one settled row; a forced ACK failure leaves the row
// unsettled with the message recoverable; and a redelivery through a fresh
// consumer completes it without a duplicate.
func TestIntegrationDLQPersistedBeforeACKSettledAfterACK(t *testing.T) {
	inspect := testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{})
	id := e.xadd(t, `{"a":1}`)
	key := InvocationStateKey(e.stream, e.group, id)
	// The test closes e.client to force the XACK failure; newEnv's cleanup uses
	// e.client, so clean up through the live inspection client instead.
	// Registered after newEnv so it runs first (LIFO) while inspect is open.
	t.Cleanup(func() {
		ctx := context.Background()
		_ = inspect.Del(ctx, key, e.stream).Err()
	})

	msg := e.readOneIntoPEL(t)

	// Close the consumer's client from inside the trace read (which happens
	// after the claim validation and right before the row write): the PostgreSQL
	// row is committed (a live DB), then the XACK refused.
	e.consumer.invStateStore = &failAckAfterTraceReadStore{
		invocationStateStore: e.consumer.invStateStore,
		afterRead:            func() { _ = e.client.Close() },
	}

	e.consumer.processMessage(context.Background(), msg, 1, exhaustion())

	entries := e.dlqFor(id)
	if len(entries) != 1 {
		t.Fatalf("DLQ rows after failed XACK = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry.App != "fn" || entry.Handler != "h" || entry.HandlerAttempts != 1 {
		t.Fatalf("persisted entry = %+v", entry)
	}
	// The source ACK did not resolve: the delivery stays unsettled and the
	// message stays pending with recoverable (persistent, non-terminal) state.
	if entry.SettledAt != "" {
		t.Fatalf("entry must stay unsettled while the source ACK has not resolved: %+v", entry)
	}
	if !pendingForClient(t, inspect, e.stream, e.group, id) {
		t.Fatalf("message %s must stay pending after the failed XACK", id)
	}
	if ok, err := inspect.HExists(context.Background(), key, terminalField).Result(); err != nil || ok {
		t.Fatalf("state must not be terminal-retained after a failed XACK (hexists=%v err=%v)", ok, err)
	}

	// Redelivery: a fresh consumer/client reads the still-pending PEL entry and
	// reprocesses. The runner reports the already-terminal invocation without a
	// new execution, so routeToDLQ finds the row already committed (inserted
	//=false) and ACKs; the ACK settles the delivery.
	redeliverCli := auxRedisClient(t, inspect)
	rc := NewConsumer(ConsumerConfig{
		Client:   redeliverCli,
		Stream:   e.stream,
		Group:    e.group,
		Consumer: e.consumer.consumer,
		Log:      testutil.DiscardLogger(),
		DLQStore: e.dlqStore,
	})
	pendingMsg := readPendingForConsumer(t, redeliverCli, e.stream, e.group, e.consumer.consumer, id)
	rc.processMessage(context.Background(), pendingMsg, 2, func(context.Context, string, map[string]any) error {
		return &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{App: "fn", Handler: "h", Attempts: 1},
		}}
	})

	// No duplicate row; the message is now acked and its state retained, and the
	// delivery is settled exactly once (same instant on every row of the
	// delivery).
	if got := len(e.dlqFor(id)); got != 1 {
		t.Fatalf("DLQ rows after redelivery = %d, want 1 (no duplicate)", got)
	}
	if pendingForClient(t, inspect, e.stream, e.group, id) {
		t.Fatalf("message %s should be acked on the idempotent redelivery", id)
	}
	waitRetainedForClient(t, inspect, key)
	settled, ok, err := e.dlqStore.GetDLQEntry(context.Background(), entry.ID)
	if err != nil || !ok {
		t.Fatalf("get entry after redelivery: %v (ok %v)", err, ok)
	}
	if settled.SettledAt == "" {
		t.Fatalf("delivery must be settled after the confirmed ACK on the redelivery")
	}
	if _, err := time.Parse(time.RFC3339, settled.SettledAt); err != nil {
		t.Fatalf("SettledAt %q is not RFC3339: %v", settled.SettledAt, err)
	}
}

// TestIntegrationDLQPlaceholderPersistedBeforeACK mirrors the failed-ACK
// contract for the malformed-message path: the placeholder row (NoHandler
// identity) is committed before the ACK; the forced ACK failure leaves it
// unsettled and pending; the redelivery ACKs without writing a second row.
func TestIntegrationDLQPlaceholderPersistedBeforeACK(t *testing.T) {
	inspect := testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{})
	// A malformed message (no `event` field) routes straight to the DLQ without
	// reaching a handler.
	id, err := e.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: e.stream,
		Values: map[string]any{"not_event": "x"},
	}).Result()
	if err != nil {
		t.Fatalf("xadd malformed: %v", err)
	}
	key := InvocationStateKey(e.stream, e.group, id)
	t.Cleanup(func() {
		ctx := context.Background()
		_ = inspect.Del(ctx, key, e.stream).Err()
	})
	msg := e.readOneIntoPEL(t)

	// The malformed path never reaches an invocation, so force the ACK failure
	// by closing the client up front: the PG row is committed, then the first
	// Redis call after it (the ACK script) fails.
	_ = e.client.Close()

	e.consumer.processMessage(context.Background(), msg, 1, func(context.Context, string, map[string]any) error {
		return nil
	})

	entries := e.dlqFor(id)
	if len(entries) != 1 {
		t.Fatalf("placeholder rows after failed XACK = %d, want 1", len(entries))
	}
	if entries[0].App != dlq.NoHandler || entries[0].Handler != dlq.NoHandler {
		t.Fatalf("placeholder row = %+v", entries[0])
	}
	if entries[0].SettledAt != "" {
		t.Fatalf("placeholder delivery must stay unsettled after the failed ACK")
	}
	if !pendingForClient(t, inspect, e.stream, e.group, id) {
		t.Fatalf("malformed message %s must stay pending after the failed XACK", id)
	}

	// Redelivery on a fresh consumer: the placeholder row already exists, so no
	// second row is written and the message is ACKed (and the delivery settled).
	// The tracked ACK retains terminal state and its receipt for settlement
	// reconciliation, despite the malformed message having no invocation fields.
	redeliverCli := auxRedisClient(t, inspect)
	rc := NewConsumer(ConsumerConfig{
		Client:   redeliverCli,
		Stream:   e.stream,
		Group:    e.group,
		Consumer: e.consumer.consumer,
		Log:      testutil.DiscardLogger(),
		DLQStore: e.dlqStore,
	})
	pendingMsg := readPendingForConsumer(t, redeliverCli, e.stream, e.group, e.consumer.consumer, id)
	rc.processMessage(context.Background(), pendingMsg, 2, func(context.Context, string, map[string]any) error {
		return nil
	})

	if got := len(e.dlqFor(id)); got != 1 {
		t.Fatalf("placeholder rows after redelivery = %d, want 1 (no duplicate)", got)
	}
	if pendingForClient(t, inspect, e.stream, e.group, id) {
		t.Fatalf("message %s should be acked on the idempotent redelivery", id)
	}
	if terminal, err := inspect.HGet(context.Background(), key, terminalField).Result(); err != nil || terminal != "1" {
		t.Fatalf("placeholder terminal marker = (%q, %v), want \"1\"", terminal, err)
	}
	if receipt, err := inspect.HGet(context.Background(), key, AckReceiptField).Result(); err != nil || receipt != "1" {
		t.Fatalf("placeholder ACK receipt = (%q, %v), want \"1\"", receipt, err)
	}
}

// readPendingForEnv is readPendingForConsumer bound to this env's stream and
// group, so a redelivery can be driven through processMessage on the same
// consumer after the original delivery's ACK failed or never happened.
func (e *testEnv) readPendingForEnv(t *testing.T, wantID string) redis.XMessage {
	t.Helper()
	return readPendingForConsumer(t, e.client, e.stream, e.group, e.consumer.consumer, wantID)
}

// TestIntegrationDLQNamedRuleIdentitiesPersistDistinctRows pins the Redis
// settlement path for DISTINCT NAMED event rules that share one handler: both
// invocations are claimed and exhausted under their own invocation-state
// fields of the one message hash, routeDeliveryToDLQ validates each exhausted
// marker under its own key, and PostgreSQL receives one row per rule — distinct
// stable IDs carrying distinct invocation_key values — all settled by the
// single confirmed ACK of the delivery. The shared app/handler must never
// collapse the two rules into one dead letter.
func TestIntegrationDLQNamedRuleIdentitiesPersistDistinctRows(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{})
	id := e.xadd(t, `{"type":"user"}`)
	key := InvocationStateKey(e.stream, e.group, id)
	msg := e.readOneIntoPEL(t)

	const (
		first  = "fn/event:handler:5:first"
		second = "fn/event:handler:6:second"
	)
	e.consumer.processMessage(context.Background(), msg, 1,
		func(ctx context.Context, _ string, _ map[string]any) error {
			invState, ok := InvocationStateFrom(ctx)
			if !ok {
				return &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
					{App: "fn", Handler: "index.track", InvocationKey: first, Attempts: 1},
					{App: "fn", Handler: "index.track", InvocationKey: second, Attempts: 1},
				}}
			}
			ivs := make([]ExhaustedInvocation, 0, 2)
			for _, invocation := range []string{first, second} {
				started, claim, _, err := invState.TryStart(invocation, time.Hour)
				if err != nil {
					return err
				}
				if started {
					invState.MarkExhausted(invocation, claim)
				}
				ivs = append(ivs, ExhaustedInvocation{
					App:           "fn",
					Handler:       "index.track",
					InvocationKey: invocation,
					Attempts:      claim.Attempt,
					Err:           ErrInvocationExhausted,
				})
			}
			return &HandlerExhaustedError{Invocations: ivs}
		})

	entries := e.dlqFor(id)
	if len(entries) != 2 {
		t.Fatalf("DLQ rows = %d, want one per distinct named rule", len(entries))
	}
	// Row listing order is not insertion-stable; address rows by identity.
	rows := make(map[string]dlq.Entry, len(entries))
	for _, entry := range entries {
		rows[entry.InvocationKey] = entry
	}
	rowA, okA := rows[first]
	rowB, okB := rows[second]
	if !okA || !okB {
		t.Fatalf("persisted invocation_key set = %v, want exactly {%q %q}",
			len(entries), first, second)
	}
	if rowA.ID == rowB.ID {
		t.Fatalf("named-rule rows share the ID %q; distinct InvocationKeys must yield distinct rows",
			rowA.ID)
	}
	deliveryID := dlq.NewDeliveryID(e.stream, e.group, id)
	if rowA.ID != dlq.NewIDForDelivery(deliveryID, first) ||
		rowB.ID != dlq.NewIDForDelivery(deliveryID, second) {
		t.Fatalf("row IDs = %q, %q, want derived from each named-rule key", rowA.ID, rowB.ID)
	}
	for _, row := range entries {
		if row.App != "fn" || row.Handler != "index.track" || row.HandlerAttempts != 1 {
			t.Fatalf("row attribution = %+v, want fn/index.track at attempt 1", row)
		}
		// The single confirmed ACK of the delivery settles every row it wrote.
		if row.SettledAt == "" {
			t.Fatalf("row %q must be settled by the confirmed ACK: %+v", row.InvocationKey, row)
		}
	}

	// The message was ACKed (no longer pending) and its invocation state is
	// terminal-retained, so a replay cannot re-execute either rule: the row
	// writes above already proved routeDeliveryToDLQ validated an exhausted
	// marker under EACH named key.
	if pendingForClient(t, e.client, e.stream, e.group, id) {
		t.Fatalf("message %s should be acked after both named rows persisted", id)
	}
	waitRetainedForClient(t, e.client, key)
}
