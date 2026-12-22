//go:build !integration && !e2e

package redis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"relay/internal/delivery"
	"relay/internal/invocation"
	"relay/internal/testutil"
)

// --- typed settlement-refusal metadata (status 6) ---

// recoveredSet flattens uncovered obligations into an attribution map for
// exact-identity comparisons.
func recoveredSet(got []invocation.ExhaustedInvocation) map[string]int {
	out := map[string]int{}
	for _, iv := range got {
		out[iv.App+"/"+iv.Handler] = iv.Attempts
	}
	return out
}

// TestParseUncoveredExhaustions pins the decoder of the ACK script's typed
// status-6 reply: bounded {invocation, attempt} pairs become uncovered
// obligations with exact identities and retained attempts, identity-sorted for
// determinism, while malformed, unbounded, or duplicate replies are protocol
// errors rather than guessed results.
func TestParseUncoveredExhaustions(t *testing.T) {
	t.Run("decodes pairs with exact identities, identity-sorted", func(t *testing.T) {
		got, err := parseUncoveredExhaustions([]any{
			"zulu/index.run", "7",
			"alpha/index.run", "3",
			"beta/mod.run", "1",
		})
		if err != nil {
			t.Fatalf("parseUncoveredExhaustions: %v", err)
		}
		wantOrder := []string{"alpha/index.run", "beta/mod.run", "zulu/index.run"}
		if len(got) != len(wantOrder) {
			t.Fatalf("obligations = %+v, want %d entries", got, len(wantOrder))
		}
		wantAttempts := map[string]int{"alpha/index.run": 3, "beta/mod.run": 1, "zulu/index.run": 7}
		for i, want := range wantOrder {
			if got[i].Invocation() != want {
				t.Errorf("obligations[%d] = %q, want %q (identity-sorted)", i, got[i].Invocation(), want)
			}
			if got[i].Attempts != wantAttempts[want] {
				t.Errorf("%s attempts = %d, want %d", want, got[i].Attempts, wantAttempts[want])
			}
		}
	})

	failures := []struct {
		name  string
		rest  []any
		cause string
	}{
		{"empty reply", nil, "positive even count"},
		{"odd reply", []any{"alpha/index.run"}, "positive even count"},
		{"non-string field", []any{int64(7), "3"}, "reply type"},
		{"identity without handler", []any{"alpha", "3"}, "canonical identity"},
		{"identity with empty app", []any{"/index.run", "3"}, "canonical identity"},
		{"identity with empty handler", []any{"alpha/", "3"}, "canonical identity"},
		{"reserved identity", []any{"__terminal", "3"}, "canonical identity"},
		{"duplicate identity", []any{"alpha/index.run", "3", "alpha/index.run", "3"}, "duplicate"},
		{"zero attempt", []any{"alpha/index.run", "0"}, "want >= 1"},
		{"negative attempt", []any{"alpha/index.run", "-1"}, "want >= 1"},
	}
	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseUncoveredExhaustions(tc.rest)
			if err == nil {
				t.Fatalf("parseUncoveredExhaustions = (%+v, nil), want a protocol error", got)
			}
			if !strings.Contains(err.Error(), tc.cause) {
				t.Fatalf("error = %v, want it to mention %q", err, tc.cause)
			}
		})
	}

	t.Run("over-bound reply refuses", func(t *testing.T) {
		rest := make([]any, 0, (maxAckCoverageObligations+1)*2)
		for i := range maxAckCoverageObligations + 1 {
			rest = append(rest, fmt.Sprintf("app%04d/index.run", i), "1")
		}
		got, err := parseUncoveredExhaustions(rest)
		if err == nil {
			t.Fatalf("parseUncoveredExhaustions over bound = (%+v, nil), want a bounded refusal instead of truncation", got)
		}
		if !strings.Contains(err.Error(), "exceeds") {
			t.Fatalf("error = %v, want the bound refusal", err)
		}
	})
}

// TestSettlementFromAckResultCarriesUncoveredObligations pins the translation
// of one atomic Redis ACK result into the broker-neutral typed Settlement: a
// status-6 refusal carries its bounded uncovered obligations into shared
// processing while classifying as pending (never settled), a status-5 refusal
// carries none, and the obligation list is copied so later mutation of the
// source result cannot rewrite the settlement handed to the processor.
func TestSettlementFromAckResultCarriesUncoveredObligations(t *testing.T) {
	t.Run("status 6 carries copied obligations as pending", func(t *testing.T) {
		source := terminalAckResult{
			Disposition: dispositionUncoveredExhaustions,
			UncoveredExhaustions: []invocation.ExhaustedInvocation{
				{App: "alpha", Handler: "index.run", Attempts: 3},
			},
		}
		settlement := settlementFromAckResult(source)
		if settlement.Settled {
			t.Fatal("Settled = true, want false (a status-6 refusal never settles)")
		}
		if settlement.Disposition != delivery.Pending {
			t.Fatalf("Disposition = %v, want pending", settlement.Disposition)
		}
		assertObligationSet(t, settlement.UncoveredExhaustions,
			map[string]int{"alpha/index.run": 3})
		source.UncoveredExhaustions[0].Attempts = 99
		if settlement.UncoveredExhaustions[0].Attempts != 3 {
			t.Fatalf("settlement obligations mutated with the source = %+v, want an independent copy",
				settlement.UncoveredExhaustions)
		}
	})

	t.Run("status 5 refusal carries no obligations", func(t *testing.T) {
		settlement := settlementFromAckResult(terminalAckResult{
			Disposition:  dispositionUnresolvedState,
			RefusalCode:  "malformed_invocation",
			RefusalField: "alpha/index.run",
		})
		if settlement.Settled || len(settlement.UncoveredExhaustions) != 0 {
			t.Fatalf("settlement = %+v, want a pending refusal with no recovery metadata", settlement)
		}
		if settlement.Disposition != delivery.Pending {
			t.Fatalf("Disposition = %v, want pending", settlement.Disposition)
		}
	})

	t.Run("settled result maps through unchanged", func(t *testing.T) {
		settlement := settlementFromAckResult(terminalAckResult{
			Settled: true, Disposition: dispositionSettled,
		})
		if !settlement.Settled || settlement.Disposition != delivery.Settled {
			t.Fatalf("settlement = %+v, want settled", settlement)
		}
	})
}

// assertObligationSet compares uncovered obligations as an identity map.
func assertObligationSet(t *testing.T, got []invocation.ExhaustedInvocation, want map[string]int) {
	t.Helper()
	gotMap := recoveredSet(got)
	if len(gotMap) != len(want) {
		t.Fatalf("obligations = %+v, want exactly %+v", got, want)
	}
	for inv, attempts := range want {
		if gotMap[inv] != attempts {
			t.Errorf("obligation %s attempts = %d, want %d", inv, gotMap[inv], attempts)
		}
	}
}

// --- ACK coverage context transport and status-5 refusal at the consumer ---

// TestAckCoverageContextTransport pins the delivery-context plumbing the ACK
// boundary uses to carry complete invocation coverage through store
// decorators: absent coverage reads as empty, supplied coverage is copied in
// and out unchanged, and the missing-payload skip flag is independent.
func TestAckCoverageContextTransport(t *testing.T) {
	if got := ackCoverageFrom(context.Background()); got.skip || len(got.invocations) != 0 {
		t.Fatalf("ackCoverageFrom(empty ctx) = %+v, want the zero coverage", got)
	}

	covered := []ackCoveredInvocation{{invocation: "alpha/index.run", attempt: 3}}
	ctx := withAckCoverage(context.Background(), covered)
	covered[0].attempt = 99 // the context must carry its own copy
	got := ackCoverageFrom(ctx)
	if len(got.invocations) != 1 ||
		got.invocations[0].invocation != "alpha/index.run" ||
		got.invocations[0].attempt != 3 {
		t.Fatalf("coverage = %+v, want the copied {alpha/index.run, 3}", got)
	}
	if got.skip {
		t.Fatal("skip flag = true, want false for explicit coverage")
	}

	skipCtx := withAckSkipCoverage(context.Background())
	if skip := ackCoverageFrom(skipCtx); !skip.skip || len(skip.invocations) != 0 {
		t.Fatalf("skip coverage = %+v, want only the skip flag", skip)
	}
}

// TestAckDeliveryWithCoverageRefusesUncoveredState pins the consumer half of
// the complete-coverage contract against the in-memory script model: a status-5
// refusal surfaces the fixed reason code and invocation field, settles
// nothing, retains nothing, and logs an actionable bounded diagnostic that
// never leaks the claim token; matching coverage settles; the missing-payload
// skip flag preserves its data-loss cleanup semantics; malformed coverage
// arguments fail as errors.
func TestAckDeliveryWithCoverageRefusesUncoveredState(t *testing.T) {
	const invocationID = "alpha/index.run"
	exhaustedField := exhaustedValue(InvocationClaim{Attempt: 3, Token: "feedfacefeedfacefeedfacefeedface"})

	newConsumerWithLog := func(t *testing.T, store invocationStateStore) (*Consumer, *testutil.SyncBuffer) {
		t.Helper()
		buf := &testutil.SyncBuffer{}
		return newConsumer(ConsumerConfig{
			Stream: "s", Group: "g", Consumer: "c",
			Log:      slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
			DLQStore: &fakeDLQStore{},
		}, store), buf
	}

	t.Run("uncovered exhausted marker returns typed refusal metadata", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{invocationID: exhaustedField})
		c, logs := newConsumerWithLog(t, store)

		result, err := c.ackDeliveryWithCoverage(
			context.Background(), "1-0", c.groupGeneration(), false, nil)
		if err != nil {
			t.Fatalf("ackDeliveryWithCoverage: %v", err)
		}
		// Status 6: no write, no XACK, pending — but the bounded uncovered
		// obligation is surfaced so shared processing can dead-letter it and
		// revalidate settlement once.
		if result.Settled || result.Disposition != dispositionUncoveredExhaustions {
			t.Fatalf("result = %+v, want an uncovered-exhaustions refusal", result)
		}
		assertObligationSet(t, result.UncoveredExhaustions,
			map[string]int{invocationID: 3})
		if store.terminalRetained() {
			t.Fatal("terminal retention written despite the refusal (status 6 must write nothing)")
		}
		if d := settlementDisposition(result.Disposition); d != delivery.Pending {
			t.Fatalf("settlementDisposition = %v, want pending", d)
		}
		settlement := settlementFromAckResult(result)
		assertObligationSet(t, settlement.UncoveredExhaustions,
			map[string]int{invocationID: 3})
		if settlement.Settled {
			t.Fatal("translated settlement settled = true, want false")
		}
		out := logs.String()
		if strings.Contains(out, "feedface") {
			t.Fatalf("log = %q, must never carry the claim token", out)
		}
	})

	t.Run("matching coverage settles and retains", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{invocationID: exhaustedField})
		c, _ := newConsumerWithLog(t, store)

		result, err := c.ackDeliveryWithCoverage(
			context.Background(), "1-0", c.groupGeneration(), false,
			[]ackCoveredInvocation{{invocation: invocationID, attempt: 3}})
		if err != nil {
			t.Fatalf("ackDeliveryWithCoverage: %v", err)
		}
		if !result.Settled || !result.Removed || !result.Retained {
			t.Fatalf("result = %+v, want settled+removed+retained", result)
		}
		if !store.terminalRetained() {
			t.Fatal("terminal retention missing after a confirmed settlement")
		}
	})

	t.Run("attempt mismatch refuses", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{invocationID: exhaustedField})
		c, _ := newConsumerWithLog(t, store)

		result, err := c.ackDeliveryWithCoverage(
			context.Background(), "1-0", c.groupGeneration(), false,
			[]ackCoveredInvocation{{invocation: invocationID, attempt: 1}})
		if err != nil {
			t.Fatalf("ackDeliveryWithCoverage: %v", err)
		}
		if result.Settled || result.RefusalCode != "exhausted_attempt_mismatch" {
			t.Fatalf("result = %+v, want exhausted_attempt_mismatch", result)
		}
	})

	t.Run("resolved running marker refuses", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{
			invocationID: runningValue(time.Now().Add(time.Hour),
				InvocationClaim{Attempt: 2, Token: "ab12"}),
		})
		c, _ := newConsumerWithLog(t, store)

		result, err := c.ackDeliveryWithCoverage(
			context.Background(), "1-0", c.groupGeneration(), false, nil)
		if err != nil {
			t.Fatalf("ackDeliveryWithCoverage: %v", err)
		}
		if result.Settled || result.RefusalCode != "unresolved_invocation" {
			t.Fatalf("result = %+v, want unresolved_invocation", result)
		}
	})

	t.Run("missing payload cleanup skips coverage", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{invocationID: exhaustedField})
		c, _ := newConsumerWithLog(t, store)

		result, err := c.ackDeliveryWithCoverage(
			withAckSkipCoverage(context.Background()),
			"1-0", c.groupGeneration(), true, nil)
		if err != nil {
			t.Fatalf("ackDeliveryWithCoverage: %v", err)
		}
		if !result.Settled {
			t.Fatalf("result = %+v, want settled (the exceptional cleanup path retains its data-loss semantics)", result)
		}
	})

	t.Run("obligations without durable state refuse", func(t *testing.T) {
		store := newFakeInvocationStore(nil)
		c, _ := newConsumerWithLog(t, store)

		result, err := c.ackDeliveryWithCoverage(
			context.Background(), "1-0", c.groupGeneration(), false,
			[]ackCoveredInvocation{{invocation: invocationID, attempt: 3}})
		if err != nil {
			t.Fatalf("ackDeliveryWithCoverage: %v", err)
		}
		if result.Settled || result.RefusalCode != "missing_covered_exhausted" {
			t.Fatalf("result = %+v, want missing_covered_exhausted", result)
		}
	})

	t.Run("malformed coverage arguments error without a disposition", func(t *testing.T) {
		for name, covered := range map[string][]ackCoveredInvocation{
			"duplicate invocation": {
				{invocation: invocationID, attempt: 3},
				{invocation: invocationID, attempt: 3},
			},
			"non-positive attempt": {{invocation: invocationID, attempt: 0}},
			"missing identity":     {{invocation: "", attempt: 1}},
			"reserved identity":    {{invocation: "__terminal", attempt: 1}},
			"no handler":           {{invocation: "alpha", attempt: 1}},
		} {
			t.Run(name, func(t *testing.T) {
				store := newFakeInvocationStore(nil)
				c, _ := newConsumerWithLog(t, store)
				if _, err := c.ackDeliveryWithCoverage(
					context.Background(), "1-0", c.groupGeneration(), false, covered,
				); err == nil {
					t.Fatal("ackDeliveryWithCoverage = nil error, want a malformed-coverage refusal")
				}
				if store.terminalRetained() {
					t.Fatal("terminal retention written despite malformed coverage")
				}
			})
		}
	})

	t.Run("reserved sibling fields never require coverage", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{
			"__classification":        "1",
			"__trace:alpha/index.run": "00-abc",
			"beta/mod.run":            "ok",
		})
		c, _ := newConsumerWithLog(t, store)

		result, err := c.ackDeliveryWithCoverage(
			context.Background(), "1-0", c.groupGeneration(), false, nil)
		if err != nil {
			t.Fatalf("ackDeliveryWithCoverage: %v", err)
		}
		if !result.Settled {
			t.Fatalf("result = %+v, want settled (reserved fields are not invocation identities)", result)
		}
	})
}

// TestSettlementDispositionUnresolvedStateIsPending pins that a status-5
// invocation-state refusal classifies as a pending delivery: no ACK happened,
// the message stays recoverable, and the label can never masquerade as
// settled.
func TestSettlementDispositionUnresolvedStateIsPending(t *testing.T) {
	if d := settlementDisposition(dispositionUnresolvedState); d != delivery.Pending {
		t.Fatalf("settlementDisposition(unresolved_state) = %v, want pending", d)
	}
	if d := settlementDisposition(dispositionSettled); d != delivery.Settled {
		t.Fatalf("settlementDisposition(settled) = %v, want settled", d)
	}
}

// TestRouteDeliveryToDLQOversizedReasonPersistsBoundedSummary pins the
// adapter half of the recovery chain contract against the production route:
// when the dead-letter reason still carries the oversized chain (as the shared
// recovery rebuild guarantees), the persisted DLQ row's event field is the
// bounded diagnostic summary — the full raw payload is never written. Both
// reason shapes the recovery pass can produce are routed: a joined/wrapped
// original and a direct exhaustion whose entry cause is the oversized error.
func TestRouteDeliveryToDLQOversizedReasonPersistsBoundedSummary(t *testing.T) {
	rawPayload := `{"blob":"` + strings.Repeat("X", 4096) + `"}`
	oversize := &EventOversizedError{Bytes: len(rawPayload), MaxBytes: 256}
	attributed := ExhaustedInvocation{App: "fn", Handler: "h", Attempts: 5}

	cases := []struct {
		name   string
		reason func() error
	}{
		{"joined original", func() error {
			return errors.Join(&HandlerExhaustedError{
				Invocations: []ExhaustedInvocation{attributed},
			}, oversize)
		}},
		{"direct exhaustion with entry cause", func() error {
			withCause := attributed
			withCause.Err = oversize
			return &HandlerExhaustedError{
				Invocations: []ExhaustedInvocation{withCause},
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeInvocationStore(map[string]string{
				"fn/h": exhaustedValue(InvocationClaim{
					Attempt: 5, Token: "feedfacefeedfacefeedfacefeedface",
				}),
			})
			c := processMessageConsumer(store)
			ctx := processMessageContext(c)
			msg := delivery.Message{
				ID:   "1-0",
				Body: delivery.BodyPresent,
				Value: delivery.Field{
					State: delivery.FieldString, Text: rawPayload,
				},
			}

			settlement := c.routeDeliveryToDLQ(
				ctx, msg, tc.reason(), 1, c.groupGeneration(), nil)
			if !settlement.Settled {
				t.Fatalf("settlement = %+v, want settled (rows persisted and the source acknowledged)", settlement)
			}

			dlqStore, ok := c.dlqStore.(*fakeDLQStore)
			if !ok || len(dlqStore.entries) != 1 {
				t.Fatalf("DLQ entries = %+v, want exactly 1", dlqStore.entries)
			}
			entry := dlqStore.entries[0]
			want := oversizedEventSummary(len(rawPayload), 256)
			if entry.Event != want {
				t.Fatalf("event = %q, want the bounded summary %q", entry.Event, want)
			}
			if strings.Contains(entry.Event, "XXXX") {
				t.Fatalf("event = %q, must not embed the raw oversized payload", entry.Event)
			}
			if entry.App != "fn" || entry.Handler != "h" || entry.HandlerAttempts != 5 {
				t.Fatalf("attribution = (%s/%s, attempts %d), want (fn/h, 5)",
					entry.App, entry.Handler, entry.HandlerAttempts)
			}
		})
	}
}
