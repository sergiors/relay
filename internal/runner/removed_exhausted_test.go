//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"testing"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/testutil"
)

// Handle enumerates exhaustion metadata from the CURRENT matched set only: it
// never discovers historical markers for apps or handlers that no longer
// match. The dead-letter obligation for an exhausted invocation whose app was
// removed while the message stayed pending belongs to the shared processing
// path's bounded historical exhaustion recovery pass, which runs before
// settlement (see internal/processing and the broker adapters). The unit tests
// below pin Handle's half of that contract — exact current-match aggregation,
// no history discovery, no state mutation, no handler execution — while the
// end-to-end obligations (every owed row persisted before the ACK) are pinned
// by TestIntegrationRemovedExhaustedSiblingSettlesBothRows and
// TestIntegrationSoleRemovedExhaustedRecoversRowBeforeAck.

// TestHandleRemovedExhaustedSiblingReportsCurrentMatchedAggregate pins the
// re-route aggregation for an exhausted invocation whose app is removed before
// the still-pending message is redelivered:
//
//	Given both matched invocations already carry terminal exhausted
//	markers (attempt 3) — the re-route window where an earlier DLQ
//	write or post-DLQ ACK failed and both dead-letter rows are owed —
//	and alpha is then removed from the registry,
//	When the message is redelivered (only beta still matches),
//	Then Handle re-reports EXACTLY the current matched set: a
//	*HandlerExhaustedError carrying beta/index.run:3 and nothing
//	else. alpha's persisted marker is neither enumerated nor mutated
//	because Handle does no history discovery — the shared processing
//	recovers alpha's uncovered obligation before settlement.
//
// A regression here would either attribute alpha to the runner's
// current-match aggregate (wrong owner) or drop beta's exact identity/attempt
// (partial current aggregate), so both directions are asserted with exact
// identities and attempts.
func TestHandleRemovedExhaustedSiblingReportsCurrentMatchedAggregate(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	prog := newFakeInvocationState()
	prog.exhausted["alpha/index.run"] = 3
	prog.exhausted["beta/index.run"] = 3
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// Alpha is removed before the redelivery.
	r.Registry().Replace("alpha", nil)

	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})

	var he *brokerredis.HandlerExhaustedError
	if !errors.As(err, &he) {
		t.Fatalf("Handle = %v (%T), want *HandlerExhaustedError carrying the current matched aggregate", err, err)
	}
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle = %v, want it to wrap ErrInvocationExhausted", err)
	}
	want := map[string]int{"beta/index.run": 3}
	got := map[string]int{}
	for _, iv := range he.Invocations {
		got[iv.App+"/"+iv.Handler] = iv.Attempts
	}
	if len(got) != len(want) {
		t.Fatalf("exhausted invocations = %+v, want exactly %+v (Handle enumerates the current matched set only; removed alpha is recovered by shared processing, not here)", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("exhausted %s attempts = %d, want %d", inv, got[inv], attempts)
		}
	}
	if prog.exhausted["alpha/index.run"] != 3 || prog.exhausted["beta/index.run"] != 3 {
		t.Fatalf("exhausted markers: alpha=%d beta=%d, want 3/3 (terminal, immutable; Handle must not clear the removed sibling's marker)",
			prog.exhausted["alpha/index.run"], prog.exhausted["beta/index.run"])
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal)", alpha.count(), beta.count())
	}
}

// TestHandleSoleRemovedExhaustedReturnsNilWithoutHistoryDiscovery is the
// single-invocation twin: the only matched app exhausts, its DLQ write fails
// (message still pending), and the app is then removed.
//
//	Given alpha alone carries a terminal exhausted marker (attempt 1)
//	and is removed before redelivery,
//	When the message is redelivered (nothing matches),
//	Then Handle returns nil: the current matched set is empty, and
//	Handle never discovers historical markers. nil here is NOT the
//	settlement decision — the shared processing recovery pass reads
//	alpha's durable marker and routes the owed dead letter before any
//	ACK (pinned end to end by
//	TestIntegrationSoleRemovedExhaustedRecoversRowBeforeAck).
//
// What Handle must still guarantee locally: the persisted marker survives
// verbatim for that recovery, and no handler executes for a terminal
// invocation.
func TestHandleSoleRemovedExhaustedReturnsNilWithoutHistoryDiscovery(t *testing.T) {
	alpha := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
	}, testutil.DiscardLogger(), nil)

	prog := newFakeInvocationState()
	prog.exhausted["alpha/index.run"] = 1
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	r.Registry().Replace("alpha", nil)

	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})
	if err != nil {
		t.Fatalf("Handle = %v (%T), want nil (nothing matches; Handle performs no history discovery)", err, err)
	}
	if prog.exhausted["alpha/index.run"] != 1 {
		t.Fatalf("exhausted marker = %d, want 1 (terminal, immutable; shared processing recovers this obligation before the ACK)",
			prog.exhausted["alpha/index.run"])
	}
	if alpha.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (terminal skip must not re-run)", alpha.count())
	}
}
