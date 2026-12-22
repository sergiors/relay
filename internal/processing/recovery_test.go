//go:build !integration && !e2e

package processing

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"relay/internal/delivery"
	"relay/internal/invocation"
	"relay/internal/schedule"
)

// These tests pin the refusal-driven historical exhaustion recovery contract:
// an adapter's mandatory typed Settlement result may carry bounded uncovered
// canonical exhausted obligations (an atomic no-write/no-ACK refusal), and the
// shared processing path then merges them with any attributed exhaustion,
// dead-letters the aggregate once, and performs one revalidated settlement
// attempt — never looping, never executing a handler. Conflicting attempts,
// incomplete obligations, and oversized aggregates refuse fail-closed to
// pending; unresolved or malformed durable state never populates the uncovered
// field at all (broker suites pin that half). The end-to-end row-before-ACK
// consequences are pinned by the integration suites.

// exhaustedInv builds a canonical exhausted obligation for attribution
// assertions.
func exhaustedInv(app, handler string, attempts int) invocation.ExhaustedInvocation {
	return invocation.ExhaustedInvocation{App: app, Handler: handler, Attempts: attempts}
}

// exhaustedSet extracts the "<app>/<handler>" -> attempts attribution of an
// exhaustion aggregate, failing when the value is not a typed aggregate.
func exhaustedSet(t *testing.T, err error) map[string]int {
	t.Helper()
	var he *invocation.HandlerExhaustedError
	if !errors.As(err, &he) {
		t.Fatalf("aggregate = %v (%T), want *HandlerExhaustedError", err, err)
	}
	got := map[string]int{}
	for _, iv := range he.Invocations {
		got[iv.App+"/"+iv.Handler] = iv.Attempts
	}
	return got
}

func assertAttribution(t *testing.T, got, want map[string]int) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("attribution = %+v, want exactly %+v", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("attribution %s = %d, want %d", inv, got[inv], attempts)
		}
	}
}

func buildObligations(prefix string, n int) []invocation.ExhaustedInvocation {
	out := make([]invocation.ExhaustedInvocation, 0, n)
	for i := range n {
		out = append(out, exhaustedInv(fmt.Sprintf("%s%04d", prefix, i), "index.run", 1))
	}
	return out
}

// --- addHistoricalExhausted: the pure merge at the heart of recovery ---

// TestAddHistoricalExhaustedMergesExactIdentities pins the merge shape: the
// attributed set keeps its order first, recovered obligations follow in
// identity-sorted order with their exact retained attempts, and the added
// count reports only genuinely new obligations.
func TestAddHistoricalExhaustedMergesExactIdentities(t *testing.T) {
	attributed := []invocation.ExhaustedInvocation{exhaustedInv("beta", "index.run", 3)}
	recovered := []invocation.ExhaustedInvocation{
		exhaustedInv("zulu", "index.run", 7),
		exhaustedInv("alpha", "index.run", 1),
	}

	merged, added, err := addHistoricalExhausted(attributed, recovered)
	if err != nil {
		t.Fatalf("addHistoricalExhausted: %v", err)
	}
	if added != 2 {
		t.Fatalf("added = %d, want 2", added)
	}
	wantOrder := []string{"beta/index.run", "alpha/index.run", "zulu/index.run"}
	if len(merged) != len(wantOrder) {
		t.Fatalf("merged = %+v, want %d entries", merged, len(wantOrder))
	}
	for i, want := range wantOrder {
		if merged[i].Invocation() != want {
			t.Errorf("merged[%d] = %q, want %q (attributed first, recovered identity-sorted)",
				i, merged[i].Invocation(), want)
		}
	}
	wantAttempts := map[string]int{"beta/index.run": 3, "alpha/index.run": 1, "zulu/index.run": 7}
	for _, iv := range merged {
		if iv.Attempts != wantAttempts[iv.Invocation()] {
			t.Errorf("%s attempts = %d, want %d (the marker's retained attempt)",
				iv.Invocation(), iv.Attempts, wantAttempts[iv.Invocation()])
		}
	}
}

// TestAddHistoricalExhaustedDeduplicatesCoveredObligations: a recovered entry
// the runner already attributed with the SAME attempt collapses to one row and
// does not count as an addition.
func TestAddHistoricalExhaustedDeduplicatesCoveredObligations(t *testing.T) {
	attributed := []invocation.ExhaustedInvocation{exhaustedInv("beta", "index.run", 3)}
	recovered := []invocation.ExhaustedInvocation{
		exhaustedInv("beta", "index.run", 3),
		exhaustedInv("alpha", "index.run", 1),
	}

	merged, added, err := addHistoricalExhausted(attributed, recovered)
	if err != nil {
		t.Fatalf("addHistoricalExhausted: %v", err)
	}
	if added != 1 {
		t.Fatalf("added = %d, want 1 (the duplicate is not an addition)", added)
	}
	assertAttribution(t, map[string]int{
		merged[0].Invocation(): merged[0].Attempts,
		merged[1].Invocation(): merged[1].Attempts,
	}, map[string]int{"beta/index.run": 3, "alpha/index.run": 1})
}

// TestAddHistoricalExhaustedConflictingAttemptsRefuse: the same invocation
// surfacing with two different retained attempts is ambiguous dead-letter
// metadata; the merge refuses fail-closed instead of picking one silently.
func TestAddHistoricalExhaustedConflictingAttemptsRefuse(t *testing.T) {
	attributed := []invocation.ExhaustedInvocation{exhaustedInv("beta", "index.run", 3)}
	recovered := []invocation.ExhaustedInvocation{exhaustedInv("beta", "index.run", 5)}

	merged, added, err := addHistoricalExhausted(attributed, recovered)
	if err == nil || merged != nil || added != 0 {
		t.Fatalf("addHistoricalExhausted = (%+v, %d, %v), want a fail-closed refusal",
			merged, added, err)
	}
	if !errors.Is(err, invocation.ErrMalformedInvocationState) {
		t.Fatalf("error = %v, want ErrMalformedInvocationState", err)
	}
}

// TestAddHistoricalExhaustedRejectsIncompleteObligations: an attributed or
// recovered entry without a complete identity or a positive attempt count is
// malformed metadata and can never reach dead-letter persistence.
func TestAddHistoricalExhaustedRejectsIncompleteObligations(t *testing.T) {
	cases := []struct {
		name       string
		attributed []invocation.ExhaustedInvocation
		recovered  []invocation.ExhaustedInvocation
	}{
		{"attributed without app", []invocation.ExhaustedInvocation{
			{App: "", Handler: "index.run", Attempts: 1}}, nil},
		{"attributed without handler", []invocation.ExhaustedInvocation{
			{App: "beta", Handler: "", Attempts: 1}}, nil},
		{"attributed without attempts", []invocation.ExhaustedInvocation{
			{App: "beta", Handler: "index.run"}}, nil},
		{"recovered without app", nil, []invocation.ExhaustedInvocation{
			{App: "", Handler: "index.run", Attempts: 1}}},
		{"recovered without attempts", nil, []invocation.ExhaustedInvocation{
			{App: "alpha", Handler: "index.run"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			merged, added, err := addHistoricalExhausted(tc.attributed, tc.recovered)
			if err == nil || merged != nil || added != 0 {
				t.Fatalf("addHistoricalExhausted = (%+v, %d, %v), want a fail-closed refusal",
					merged, added, err)
			}
			if !errors.Is(err, invocation.ErrMalformedInvocationState) {
				t.Fatalf("error = %v, want ErrMalformedInvocationState", err)
			}
		})
	}
}

// TestAddHistoricalExhaustedBoundsAggregate pins the documented bound at every
// entry point: attributed-only, recovered-only, and combined sets over
// maxHistoricalExhaustionObligations refuse rather than truncating owed dead
// letters; exactly at the bound they succeed.
func TestAddHistoricalExhaustedBoundsAggregate(t *testing.T) {
	bound := maxHistoricalExhaustionObligations

	t.Run("attributed over bound refuses", func(t *testing.T) {
		_, _, err := addHistoricalExhausted(buildObligations("a", bound+1), nil)
		if err == nil || !strings.Contains(err.Error(), "exceeds bound") {
			t.Fatalf("error = %v, want the bound refusal", err)
		}
	})
	t.Run("recovered over bound refuses", func(t *testing.T) {
		_, _, err := addHistoricalExhausted(nil, buildObligations("r", bound+1))
		if err == nil || !strings.Contains(err.Error(), "exceeds bound") {
			t.Fatalf("error = %v, want the bound refusal", err)
		}
	})
	t.Run("combined over bound refuses", func(t *testing.T) {
		_, _, err := addHistoricalExhausted(
			buildObligations("a", bound/2+1), buildObligations("r", bound/2+1))
		if err == nil || !strings.Contains(err.Error(), "exceeds bound") {
			t.Fatalf("error = %v, want the bound refusal", err)
		}
	})
	t.Run("exactly at the bound succeeds", func(t *testing.T) {
		merged, added, err := addHistoricalExhausted(
			buildObligations("a", bound/2), buildObligations("r", bound/2))
		if err != nil {
			t.Fatalf("addHistoricalExhausted at the bound: %v", err)
		}
		if len(merged) != bound || added != bound/2 {
			t.Fatalf("merged = %d, added = %d, want %d and %d",
				len(merged), added, bound, bound/2)
		}
	})
}

// --- Deliver: one refusal-driven recovery pass on settleable outcomes ---

// TestDeliverRecoversUncoveredObligationsAfterAcknowledgement: the handler
// succeeds, the adapter's atomic ACK refuses without writing because an
// exhausted marker is uncovered, and the shared pass dead-letters exactly that
// obligation once instead of acknowledging it away. Ops pin the order:
// prepare, dispatch, the refused acknowledge, then the single recovery
// dead-letter.
func TestDeliverRecoversUncoveredObligationsAfterAcknowledgement(t *testing.T) {
	coord := &fakeCoordinator{
		ackSettlement: Settlement{
			Disposition:          delivery.Pending,
			UncoveredExhaustions: []invocation.ExhaustedInvocation{exhaustedInv("alpha", "index.run", 1)},
		},
	}
	proc, _ := newTestProcessor(t, 256)

	var handlerCalls int
	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"kind":"order.created"}`),
		3, func(context.Context, string, map[string]any) error {
			handlerCalls++
			return nil
		}, nil, coord,
	)

	if outcome != "dlq" || !errors.Is(err, invocation.ErrInvocationExhausted) {
		t.Fatalf("Deliver = (%q, %v), want (dlq, exhausted)", outcome, err)
	}
	assertOps(t, coord.ops,
		opPrepare, opDispatch, opAcknowledge, opDLQPersist, opDLQAck)
	assertAttribution(t, exhaustedSet(t, coord.dlqReason),
		map[string]int{"alpha/index.run": 1})
	if handlerCalls != 1 {
		t.Fatalf("handler calls = %d, want 1 (recovery never re-executes a handler)", handlerCalls)
	}
	if coord.dlqMsg.ID != testMsgID || coord.dlqDeliveries != 3 {
		t.Fatalf("dead-letter = (%q, %d), want (%q, 3)", coord.dlqMsg.ID, coord.dlqDeliveries, testMsgID)
	}
	if want := []byte(`{"kind":"order.created"}`); string(coord.dlqReplay) != string(want) {
		t.Fatalf("replay payload = %s, want %s", coord.dlqReplay, want)
	}
}

// TestDeliverMergesUncoveredIntoExhaustedAggregate: the runner attributes only
// the still-matched sibling (beta); the first dead-letter refusal surfaces the
// removed sibling's uncovered obligation (alpha); the recovery pass re-dead-
// letters the merged aggregate once so both owed rows are persisted with their
// exact retained attempts before settlement.
func TestDeliverMergesUncoveredIntoExhaustedAggregate(t *testing.T) {
	coord := &fakeCoordinator{
		dlqResults: []Settlement{{
			Disposition:          delivery.Pending,
			UncoveredExhaustions: []invocation.ExhaustedInvocation{exhaustedInv("alpha", "index.run", 3)},
		}},
	}
	proc, _ := newTestProcessor(t, 256)
	attributed := exhaustedInv("beta", "index.run", 3)
	exhausted := &invocation.HandlerExhaustedError{
		Invocations: []invocation.ExhaustedInvocation{attributed},
	}

	var handlerCalls int
	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"kind":"order.created"}`),
		3, func(context.Context, string, map[string]any) error {
			handlerCalls++
			return exhausted
		}, nil, coord,
	)

	if outcome != "dlq" || !errors.Is(err, invocation.ErrInvocationExhausted) {
		t.Fatalf("Deliver = (%q, %v), want (dlq, exhausted)", outcome, err)
	}
	// First dead-letter (refused with uncovered), then the single recovery
	// dead-letter with the merged aggregate.
	assertOps(t, coord.ops,
		opPrepare, opDispatch, opDLQPersist, opDLQAck,
		opDLQPersist, opDLQAck)
	assertAttribution(t, exhaustedSet(t, coord.dlqReason), map[string]int{
		"alpha/index.run": 3,
		"beta/index.run":  3,
	})
	if handlerCalls != 1 {
		t.Fatalf("handler calls = %d, want 1", handlerCalls)
	}
}

// TestDeliverRecoveryDoesNotLoopOnASecondRefusal: recovery is exactly one
// pass. When the initial dead-letter refuses with uncovered obligations and
// the recovery dead-letter's own settlement reports further uncovered ones,
// the processor stops there — exactly two dead-letter operations, never a
// third — and the unconfirmed settlement leaves the delivery pending with the
// merged exhaustion surfaced for the span.
func TestDeliverRecoveryDoesNotLoopOnASecondRefusal(t *testing.T) {
	coord := &fakeCoordinator{
		dlqResults: []Settlement{
			{
				Disposition:          delivery.Pending,
				UncoveredExhaustions: []invocation.ExhaustedInvocation{exhaustedInv("alpha", "index.run", 3)},
			},
			{
				Disposition:          delivery.Pending,
				UncoveredExhaustions: []invocation.ExhaustedInvocation{exhaustedInv("gamma", "index.run", 9)},
			},
		},
	}
	proc, _ := newTestProcessor(t, 256)

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`), 3,
		func(context.Context, string, map[string]any) error {
			return &invocation.HandlerExhaustedError{
				Invocations: []invocation.ExhaustedInvocation{
					exhaustedInv("beta", "index.run", 3),
				},
			}
		}, nil, coord,
	)

	if outcome != "pending" || !errors.Is(err, invocation.ErrInvocationExhausted) {
		t.Fatalf("Deliver = (%q, %v), want (pending, exhausted) — the second refusal must not reopen recovery; the unconfirmed settlement stays pending",
			outcome, err)
	}
	persists := 0
	for _, op := range coord.ops {
		if op == opDLQPersist {
			persists++
		}
	}
	if persists != 2 {
		t.Fatalf("dead-letter operations = %d, want exactly 2 (initial + one recovery pass); ops=%v",
			persists, coord.ops)
	}
	// The recorded reason is attributed + first refusal; the second refusal's
	// gamma entry is deliberately NOT merged (no third pass).
	assertAttribution(t, exhaustedSet(t, coord.dlqReason), map[string]int{
		"alpha/index.run": 3,
		"beta/index.run":  3,
	})
}

// TestDeliverRecoveryPreservesOriginalReasonWhenNothingIsAdded: uncovered
// obligations that only duplicate the attributed set add no rows, so the
// original error instance reaches the dead-letter operation verbatim — its
// causes and reason text survive unchanged.
func TestDeliverRecoveryPreservesOriginalReasonWhenNothingIsAdded(t *testing.T) {
	coord := &fakeCoordinator{
		dlqResults: []Settlement{{
			Disposition: delivery.Pending,
			UncoveredExhaustions: []invocation.ExhaustedInvocation{
				exhaustedInv("beta", "index.run", 3),
			},
		}},
	}
	proc, _ := newTestProcessor(t, 256)
	exhausted := &invocation.HandlerExhaustedError{
		Invocations: []invocation.ExhaustedInvocation{
			{App: "beta", Handler: "index.run", Attempts: 3, Err: errors.New("boom")},
		},
	}

	outcome, _ := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`), 3,
		func(context.Context, string, map[string]any) error { return exhausted },
		nil, coord,
	)

	if outcome != "dlq" {
		t.Fatalf("outcome = %q, want dlq", outcome)
	}
	if coord.dlqReason != error(exhausted) {
		t.Fatalf("dead-letter reason = %v, want the original error verbatim (duplicate-only recovery must not rebuild the reason)", coord.dlqReason)
	}
}

// TestDeliverRecoveryRefusalLeavesDeliveryPending: conflicting attempts,
// incomplete obligations, and an oversized uncovered set all refuse the merge
// fail-closed — the surfaced error becomes the pending span error and no
// recovery dead-letter follows, on both the acknowledgement and the
// exhausted-dispatch paths. The dispatch still ran exactly once.
func TestDeliverRecoveryRefusalLeavesDeliveryPending(t *testing.T) {
	t.Run("incomplete uncovered obligation after acknowledgement", func(t *testing.T) {
		coord := &fakeCoordinator{
			ackSettlement: Settlement{
				Disposition: delivery.Pending,
				UncoveredExhaustions: []invocation.ExhaustedInvocation{
					{App: "alpha", Handler: "index.run"},
				},
			},
		}
		proc, _ := newTestProcessor(t, 256)

		var handlerCalls int
		outcome, err := proc.Deliver(
			context.Background(), eventMessage(`{"a":1}`), 3,
			func(context.Context, string, map[string]any) error {
				handlerCalls++
				return nil
			}, nil, coord,
		)

		if outcome != "pending" || !errors.Is(err, invocation.ErrMalformedInvocationState) {
			t.Fatalf("Deliver = (%q, %v), want (pending, malformed)", outcome, err)
		}
		assertOps(t, coord.ops, opPrepare, opDispatch, opAcknowledge)
		if handlerCalls != 1 {
			t.Fatalf("handler calls = %d, want 1", handlerCalls)
		}
	})

	t.Run("conflicting attempts after exhausted dispatch", func(t *testing.T) {
		coord := &fakeCoordinator{
			dlqResults: []Settlement{{
				Disposition: delivery.Pending,
				UncoveredExhaustions: []invocation.ExhaustedInvocation{
					exhaustedInv("beta", "index.run", 5),
				},
			}},
		}
		proc, _ := newTestProcessor(t, 256)

		outcome, err := proc.Deliver(
			context.Background(), eventMessage(`{"a":1}`), 3,
			func(context.Context, string, map[string]any) error {
				return &invocation.HandlerExhaustedError{
					Invocations: []invocation.ExhaustedInvocation{
						exhaustedInv("beta", "index.run", 3),
					},
				}
			}, nil, coord,
		)

		if outcome != "pending" || !errors.Is(err, invocation.ErrMalformedInvocationState) {
			t.Fatalf("Deliver = (%q, %v), want (pending, conflicting attempts)", outcome, err)
		}
		// The refused initial dead-letter happened; no recovery dead-letter followed.
		assertOps(t, coord.ops, opPrepare, opDispatch, opDLQPersist, opDLQAck)
	})

	t.Run("oversized uncovered set", func(t *testing.T) {
		coord := &fakeCoordinator{
			ackSettlement: Settlement{
				Disposition:          delivery.Pending,
				UncoveredExhaustions: buildObligations("u", maxHistoricalExhaustionObligations+1),
			},
		}
		proc, _ := newTestProcessor(t, 256)

		outcome, err := proc.Deliver(
			context.Background(), eventMessage(`{"a":1}`), 3,
			func(context.Context, string, map[string]any) error { return nil },
			nil, coord,
		)

		if outcome != "pending" {
			t.Fatalf("outcome = %q, want pending (an over-bound recovery must fail closed, never truncate)", outcome)
		}
		if err == nil || !strings.Contains(err.Error(), "exceeds bound") {
			t.Fatalf("span error = %v, want the bound refusal", err)
		}
		assertOps(t, coord.ops, opPrepare, opDispatch, opAcknowledge)
	})
}

// TestDeliverTombstoneRecoversUncoveredObligations: even a confirmed tombstone
// never acknowledges past an uncovered exhausted obligation — the tombstone's
// refusal-driven recovery dead-letters it once instead.
func TestDeliverTombstoneRecoversUncoveredObligations(t *testing.T) {
	coord := &fakeCoordinator{
		ackSettlement: Settlement{
			Disposition:          delivery.Pending,
			UncoveredExhaustions: []invocation.ExhaustedInvocation{exhaustedInv("alpha", "index.run", 3)},
		},
	}
	proc, _ := newTestProcessor(t, 256)

	outcome, err := proc.Deliver(
		context.Background(), eventMessage("default"),
		3, func(context.Context, string, map[string]any) error {
			t.Fatal("handler must not run for a tombstone")
			return nil
		}, nil, coord,
	)

	if outcome != "dlq" || !errors.Is(err, invocation.ErrInvocationExhausted) {
		t.Fatalf("Deliver = (%q, %v), want (dlq, recovered exhaustion)", outcome, err)
	}
	assertOps(t, coord.ops, opAcknowledge, opDLQPersist, opDLQAck)
	assertAttribution(t, exhaustedSet(t, coord.dlqReason),
		map[string]int{"alpha/index.run": 3})
}

// TestDeliverUnsettledWithoutUncoveredStaysPending: the typed result keeps its
// plain meaning too — a refusal without uncovered obligations is an ordinary
// pending delivery with no recovery work.
func TestDeliverUnsettledWithoutUncoveredStaysPending(t *testing.T) {
	coord := &fakeCoordinator{
		ackSettlement: Settlement{Disposition: delivery.Pending},
	}
	proc, _ := newTestProcessor(t, 256)

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`), 3,
		func(context.Context, string, map[string]any) error { return nil },
		nil, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("Deliver = (%q, %v), want (pending, nil)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatch, opAcknowledge)
}

// TestDeliverScheduleExhaustionNeverConsultsEventRecovery: the schedule path
// keeps its own dead-letter operation and disposition — a settlement with
// uncovered obligations is an event-path contract, so schedule dispatch never
// triggers the event recovery pass.
func TestDeliverScheduleExhaustionNeverConsultsEventRecovery(t *testing.T) {
	coord := &fakeCoordinator{
		ackSettlement: Settlement{
			Disposition:          delivery.Pending,
			UncoveredExhaustions: []invocation.ExhaustedInvocation{exhaustedInv("alpha", "index.run", 1)},
		},
	}
	proc, _ := newTestProcessor(t, 256)
	occ := testOccurrence()

	outcome, err := proc.Deliver(
		context.Background(), scheduleMessage(t, occ),
		3, func(context.Context, string, map[string]any) error {
			t.Fatal("event handler must not run for a schedule message")
			return nil
		},
		func(context.Context, string, schedule.Occurrence, []byte) error {
			return &invocation.HandlerExhaustedError{
				Invocations: []invocation.ExhaustedInvocation{
					exhaustedInv(occ.App, "mod.run", 2),
				},
			}
		}, coord,
	)

	if outcome != "dlq" || !errors.Is(err, invocation.ErrInvocationExhausted) {
		t.Fatalf("Deliver = (%q, %v), want (dlq, exhausted)", outcome, err)
	}
	assertOps(t, coord.ops,
		opPrepare, opDispatchSchedule, opSchedDLQPersist, opSchedDLQAck)
	assertAttribution(t, exhaustedSet(t, coord.schedDlqReason),
		map[string]int{"fn/mod.run": 2})
}

// TestRecoveryReasonPreservesOversizedChainAndMergedAttribution pins the
// dual-surface contract of the recovery-built dead-letter reason: it must
// carry the COMPLETE merged exhaustion attribution for per-invocation row
// building, AND keep the original error chain so adapter routes can still see
// errors.Is(reason, ErrEventOversized) / errors.As(*EventOversizedError) and
// persist the bounded summary instead of the full raw payload. Both
// construction shapes are pinned: a non-typed original (joined/wrapped) and a
// direct HandlerExhaustedError whose entry cause carries the oversized error.
func TestRecoveryReasonPreservesOversizedChainAndMergedAttribution(t *testing.T) {
	rawBytes := 8192
	maxBytes := 256
	oversize := &EventOversizedError{Bytes: rawBytes, MaxBytes: maxBytes}
	attributed := exhaustedInv("beta", "index.run", 3)

	cases := []struct {
		name     string
		original func() error
	}{
		{"wrapped original keeps the chain", func() error {
			return errors.Join(&invocation.HandlerExhaustedError{
				Invocations: []invocation.ExhaustedInvocation{attributed},
			}, oversize)
		}},
		{"direct exhausted carries the entry cause", func() error {
			withCause := attributed
			withCause.Err = oversize
			return &invocation.HandlerExhaustedError{
				Invocations: []invocation.ExhaustedInvocation{withCause},
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coord := &fakeCoordinator{
				dlqResults: []Settlement{{
					Disposition: delivery.Pending,
					UncoveredExhaustions: []invocation.ExhaustedInvocation{
						exhaustedInv("alpha", "index.run", 3),
					},
				}},
			}
			proc, _ := newTestProcessor(t, 256)
			original := tc.original()

			outcome, err := proc.Deliver(
				context.Background(), eventMessage(`{"kind":"order.created"}`),
				3, func(context.Context, string, map[string]any) error {
					return original
				}, nil, coord,
			)

			if outcome != "dlq" || !errors.Is(err, invocation.ErrInvocationExhausted) {
				t.Fatalf("Deliver = (%q, %v), want (dlq, exhausted)", outcome, err)
			}
			reason := coord.dlqReason

			// Surface 1: the complete merged attribution, exact identities and
			// retained attempts, for one DLQ row per invocation.
			assertAttribution(t, exhaustedSet(t, reason), map[string]int{
				"alpha/index.run": 3,
				"beta/index.run":  3,
			})
			if !errors.Is(reason, invocation.ErrInvocationExhausted) {
				t.Fatalf("reason = %v, want it to wrap ErrInvocationExhausted", reason)
			}

			// Surface 2: the oversized chain survives the rebuild, so adapter
			// routes select the bounded summary instead of the raw payload.
			if !errors.Is(reason, ErrEventOversized) {
				t.Fatalf("reason = %v, want it to satisfy errors.Is(ErrEventOversized) — dropping the chain would make adapters persist the full raw payload", reason)
			}
			var oversized *EventOversizedError
			if !errors.As(reason, &oversized) {
				t.Fatalf("reason = %v (%T), want an *EventOversizedError in the chain", reason, reason)
			}
			if oversized.Bytes != rawBytes || oversized.MaxBytes != maxBytes {
				t.Fatalf("oversized = %+v, want {Bytes: %d, MaxBytes: %d} (the summary must carry the real measured sizes)",
					oversized, rawBytes, maxBytes)
			}
		})
	}
}
