//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"testing"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/testutil"
)

// TestHandleRemovedExhaustedSiblingStillOwesDLQRow pins the re-route
// contract for an exhausted invocation whose app is removed before the
// still-pending message is redelivered:
//
//	Given both matched invocations already carry terminal exhausted
//	markers (attempt 3) — the re-route window where an earlier DLQ
//	write or post-DLQ ACK failed and both dead-letter rows are owed —
//	and alpha is then removed from the registry,
//	When the message is redelivered (only beta still matches),
//	Then Handle must re-route the COMPLETE aggregate: a
//	*HandlerExhaustedError carrying BOTH alpha/index.run:3 and
//	beta/index.run:3, so the stream layer persists both rows before
//	the ACK, and neither handler runs.
//
// A partial aggregate (beta only) would persist one row and ACK,
// permanently losing alpha's dead letter — the same loss the
// capacity-skip aggregate guard prevents, here via removal. The
// schedule path already recovers this case (an exhausted marker owns
// the message even when the schedule name was removed); the event
// path must not ACK or partially dead-letter it away.
func TestHandleRemovedExhaustedSiblingStillOwesDLQRow(t *testing.T) {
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
		t.Fatalf("Handle = %v (%T), want *HandlerExhaustedError carrying both exhausted invocations", err, err)
	}
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle = %v, want it to wrap ErrInvocationExhausted", err)
	}
	want := map[string]int{"alpha/index.run": 3, "beta/index.run": 3}
	got := map[string]int{}
	for _, iv := range he.Invocations {
		got[iv.App+"/"+iv.Handler] = iv.Attempts
	}
	if len(got) != len(want) {
		t.Fatalf("exhausted invocations = %+v, want exactly %+v (one DLQ row each; a partial aggregate loses alpha's row before the ACK)", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("exhausted %s attempts = %d, want %d", inv, got[inv], attempts)
		}
	}
	if prog.exhausted["alpha/index.run"] != 3 || prog.exhausted["beta/index.run"] != 3 {
		t.Fatalf("exhausted markers: alpha=%d beta=%d, want 3/3 (terminal, immutable)",
			prog.exhausted["alpha/index.run"], prog.exhausted["beta/index.run"])
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal)", alpha.count(), beta.count())
	}
}

// TestHandleSoleRemovedExhaustedInvocationStillOwesDLQRow is the
// single-invocation twin: the only matched app exhausts, its DLQ
// write fails (message still pending), and the app is then removed.
//
//	Given alpha alone carries a terminal exhausted marker (attempt 1)
//	and is removed before redelivery,
//	When the message is redelivered (nothing matches),
//	Then Handle must still re-route alpha's owed dead letter — a
//	*HandlerExhaustedError carrying alpha/index.run:1 — instead of
//	returning nil, which the stream layer treats as full success
//	and ACKs with no DLQ row ever written.
func TestHandleSoleRemovedExhaustedInvocationStillOwesDLQRow(t *testing.T) {
	alpha := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
	}, testutil.DiscardLogger(), nil)

	prog := newFakeInvocationState()
	prog.exhausted["alpha/index.run"] = 1
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	r.Registry().Replace("alpha", nil)

	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})

	var he *brokerredis.HandlerExhaustedError
	if !errors.As(err, &he) {
		t.Fatalf("Handle = %v (%T), want *HandlerExhaustedError carrying alpha/index.run:1 (nil would ACK with no DLQ row)", err, err)
	}
	if len(he.Invocations) != 1 {
		t.Fatalf("exhausted invocations = %+v, want exactly alpha/index.run attempt 1", he.Invocations)
	}
	got := he.Invocations[0]
	if got.App != "alpha" || got.Handler != "index.run" || got.Attempts != 1 {
		t.Fatalf("exhausted invocation = %+v, want alpha/index.run attempt 1", got)
	}
	if alpha.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (terminal skip must not re-run)", alpha.count())
	}
}
