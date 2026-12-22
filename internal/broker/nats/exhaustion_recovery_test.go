package nats

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/processing"
)

// recoveredSet flattens recovered obligations for exact-identity comparisons.
func recoveredSet(got []invocation.ExhaustedInvocation) map[string]int {
	out := map[string]int{}
	for _, iv := range got {
		out[iv.App+"/"+iv.Handler] = iv.Attempts
	}
	return out
}

// exhaustEntry builds a durable terminal exhausted invocation record entry.
func exhaustEntry(attempt int, token string) stateInvocation {
	return stateInvocation{Phase: phaseExhausted, Attempt: attempt, Token: token}
}

// TestValidateSettlementAuthorizationUncoversExhaustedRows pins the typed
// settlement-refusal metadata at its source: terminal exhausted markers whose
// dead-letter rows are missing surface as bounded uncovered obligations — exact
// app/handler/attempt, identity-sorted — BEFORE any row is persisted or
// authorization is committed, so shared processing can recover them and
// reauthorize once. Nonterminal state, malformed identities, and over-bound
// sets refuse as plain errors (no recovery metadata).
func TestValidateSettlementAuthorizationUncoversExhaustedRows(t *testing.T) {
	identity := settlementTestIdentity(71)
	delivery, err := deadLetterIdentityFor(identity)
	if err != nil {
		t.Fatalf("deadLetterIdentityFor: %v", err)
	}

	recordWith := func(invocations map[string]stateInvocation) stateRecord {
		record := emptyStateRecord()
		for name, entry := range invocations {
			record.Invocations[name] = entry
		}
		return record
	}

	t.Run("uncovered exhausted markers surface with exact attempts, identity-sorted", func(t *testing.T) {
		record := recordWith(map[string]stateInvocation{
			"zulu/index.run":  exhaustEntry(7, "cd34"),
			"alpha/index.run": exhaustEntry(3, "ab12"),
			"beta/mod.run":    {Phase: phaseComplete, Attempt: 1, Token: "ab12"},
		})

		err := validateSettlementAuthorization(record, delivery, nil)
		var uncovered *uncoveredExhaustionsError
		if !errors.As(err, &uncovered) {
			t.Fatalf("error = %v, want *uncoveredExhaustionsError", err)
		}
		wantOrder := []string{"alpha/index.run", "zulu/index.run"}
		if len(uncovered.Invocations) != len(wantOrder) {
			t.Fatalf("uncovered = %+v, want exactly %+v (completions carry no obligation)",
				uncovered.Invocations, wantOrder)
		}
		wantAttempts := map[string]int{"alpha/index.run": 3, "zulu/index.run": 7}
		for i, want := range wantOrder {
			iv := uncovered.Invocations[i]
			if iv.Invocation() != want {
				t.Errorf("uncovered[%d] = %q, want %q (identity-sorted)", i, iv.Invocation(), want)
			}
			if iv.Attempts != wantAttempts[want] {
				t.Errorf("%s attempts = %d, want %d (the marker's retained attempt)",
					want, iv.Attempts, wantAttempts[want])
			}
		}
	})

	t.Run("a valid covering row drops its obligation", func(t *testing.T) {
		record := recordWith(map[string]stateInvocation{
			"alpha/index.run": exhaustEntry(3, "ab12"),
		})

		err := validateSettlementAuthorization(record, delivery,
			[]dlq.Entry{settlementEntry(identity, "alpha/index.run", 3)})
		if err != nil {
			t.Fatalf("validateSettlementAuthorization with the covering row: %v", err)
		}
	})

	t.Run("nonterminal state refuses as a plain error", func(t *testing.T) {
		record := recordWith(map[string]stateInvocation{
			"alpha/index.run": {Phase: phaseRunning, Attempt: 1, Token: "ab12", DeadlineMillis: 4102444800000},
		})

		err := validateSettlementAuthorization(record, delivery, nil)
		if err == nil {
			t.Fatal("validateSettlementAuthorization = nil, want a refusal")
		}
		var uncovered *uncoveredExhaustionsError
		if errors.As(err, &uncovered) {
			t.Fatalf("error = %v, want a plain refusal without recovery metadata for recoverable state", err)
		}
		if !strings.Contains(err.Error(), "recoverable running state") {
			t.Fatalf("error = %v, want the recoverable-state diagnostic", err)
		}
	})

	t.Run("malformed exhausted identity refuses as a plain error", func(t *testing.T) {
		record := recordWith(map[string]stateInvocation{
			"alpha": exhaustEntry(1, "ab12"),
		})

		err := validateSettlementAuthorization(record, delivery, nil)
		var uncovered *uncoveredExhaustionsError
		if err == nil || errors.As(err, &uncovered) {
			t.Fatalf("validateSettlementAuthorization = (%v), want a plain canonical-identity refusal", err)
		}
		if !strings.Contains(err.Error(), "canonical identity") {
			t.Fatalf("error = %v, want the canonical-identity diagnostic", err)
		}
	})

	t.Run("over-bound uncovered set refuses instead of truncating", func(t *testing.T) {
		invocations := make(map[string]stateInvocation, maxUncoveredExhaustions+1)
		for i := range maxUncoveredExhaustions + 1 {
			invocations[fmt.Sprintf("app%04d/index.run", i)] = exhaustEntry(1, "ab12")
		}

		err := validateSettlementAuthorization(recordWith(invocations), delivery, nil)
		var uncovered *uncoveredExhaustionsError
		if err == nil || errors.As(err, &uncovered) {
			t.Fatalf("validateSettlementAuthorization = (%v), want a bounded plain refusal", err)
		}
		if !strings.Contains(err.Error(), "exceed bound") {
			t.Fatalf("error = %v, want the bound diagnostic", err)
		}
	})
}

// TestAsUncoveredExhaustions pins the coordinator's extraction seam: the typed
// refusal unwraps through error chains to its bounded obligation list (a fresh
// copy), and unrelated errors are never mistaken for recovery metadata.
func TestAsUncoveredExhaustions(t *testing.T) {
	want := []invocation.ExhaustedInvocation{
		{App: "alpha", Handler: "index.run", Attempts: 3},
	}
	original := &uncoveredExhaustionsError{Invocations: want}

	got, ok := asUncoveredExhaustions(fmt.Errorf("authorize: %w", original))
	if !ok {
		t.Fatal("asUncoveredExhaustions(wrapped) = (_, false), want the typed refusal extracted")
	}
	assertObligationSet(t, got, map[string]int{"alpha/index.run": 3})

	original.Invocations[0].Attempts = 99
	if got[0].Attempts != 3 {
		t.Fatalf("extracted obligations = %+v, want an independent copy", got)
	}

	if _, ok := asUncoveredExhaustions(errors.New("kv down")); ok {
		t.Fatal("asUncoveredExhaustions(unrelated error) = true, want false")
	}
	if _, ok := asUncoveredExhaustions(nil); ok {
		t.Fatal("asUncoveredExhaustions(nil) = true, want false")
	}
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

// TestDeliveryCoordinatorMapsTypedSettlementRefusal pins the consume-side
// translation: an authorization refusal carrying uncovered obligations becomes
// a pending processing.Settlement that preserves them for the shared recovery
// pass — on both the acknowledge and the dead-letter paths — while SettleDelivery
// is never invoked. A generic authorization failure carries no recovery
// metadata: acknowledge surfaces it as an error, dead-letter reports an
// unknown-disposition settlement.
func TestDeliveryCoordinatorMapsTypedSettlementRefusal(t *testing.T) {
	refusal := &uncoveredExhaustionsError{Invocations: []invocation.ExhaustedInvocation{
		{App: "alpha", Handler: "index.run", Attempts: 3},
	}}

	t.Run("acknowledge refusal carries obligations as pending", func(t *testing.T) {
		coordinator, backend, ops := newDeadLetterFixture()
		backend.authorizeErr = refusal

		settlement, err := coordinator.Acknowledge(
			context.Background(), coordinator.message.Identity.String())
		if err != nil {
			t.Fatalf("Acknowledge: %v", err)
		}
		if settlement.Settled || settlement.Disposition != delivery.Pending {
			t.Fatalf("settlement = %+v, want a pending refusal", settlement)
		}
		assertObligationSet(t, settlement.UncoveredExhaustions,
			map[string]int{"alpha/index.run": 3})
		assertRecordedOps(t, *ops, "claim", "authorize")
	})

	t.Run("dead-letter refusal carries obligations as pending", func(t *testing.T) {
		coordinator, backend, ops := newDeadLetterFixture()
		backend.authorizeErr = refusal

		settlement := coordinator.DeadLetter(context.Background(), delivery.Message{
			ID:   coordinator.message.Identity.String(),
			Body: delivery.BodyPresent,
			Value: delivery.Field{
				State: delivery.FieldString, Text: "not an envelope",
			},
		}, errors.New("malformed envelope"), 1, nil)

		if settlement.Settled || settlement.Disposition != delivery.Pending {
			t.Fatalf("settlement = %+v, want a pending refusal", settlement)
		}
		assertObligationSet(t, settlement.UncoveredExhaustions,
			map[string]int{"alpha/index.run": 3})
		assertRecordedOps(t, *ops, "claim", "authorize")
	})

	t.Run("generic acknowledge failure carries no metadata", func(t *testing.T) {
		coordinator, backend, _ := newDeadLetterFixture()
		backend.authorizeErr = errors.New("kv unavailable")

		if _, err := coordinator.Acknowledge(
			context.Background(), coordinator.message.Identity.String()); err == nil {
			t.Fatal("Acknowledge = nil error, want the failure surfaced")
		}
	})

	t.Run("generic dead-letter failure reports unknown without settling", func(t *testing.T) {
		coordinator, backend, ops := newDeadLetterFixture()
		backend.authorizeErr = errors.New("kv unavailable")

		settlement := coordinator.DeadLetter(context.Background(), delivery.Message{
			ID:   coordinator.message.Identity.String(),
			Body: delivery.BodyPresent,
			Value: delivery.Field{
				State: delivery.FieldString, Text: "not an envelope",
			},
		}, errors.New("malformed envelope"), 1, nil)

		if settlement.Settled || settlement.Disposition != delivery.Unknown {
			t.Fatalf("settlement = %+v, want an unknown disposition", settlement)
		}
		if len(settlement.UncoveredExhaustions) != 0 {
			t.Fatalf("obligations = %+v, want none for a generic failure", settlement.UncoveredExhaustions)
		}
		assertRecordedOps(t, *ops, "claim", "authorize")
	})
}

// assertRecordedOps pins the exact coordinator operation sequence: claim,
// authorize, and never a settle on a refusal.
func assertRecordedOps(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("operations = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("operations = %v, want %v", got, want)
		}
	}
}

// TestDeadLetterOversizedReasonPersistsBoundedSummary pins the NATS adapter
// half of the recovery chain contract: a dead-letter reason that still carries
// the oversized chain (as the shared recovery rebuild guarantees) produces
// rows whose event field is the bounded diagnostic summary — the full raw
// payload is never persisted — while the per-invocation attribution stays
// exact.
func TestDeadLetterOversizedReasonPersistsBoundedSummary(t *testing.T) {
	rawPayload := `{"blob":"` + strings.Repeat("X", 4096) + `"}`
	oversize := &processing.EventOversizedError{
		Bytes: len(rawPayload), MaxBytes: 256,
	}
	attributed := invocation.ExhaustedInvocation{
		App: "fn", Handler: "h", Attempts: 5,
	}
	cases := []struct {
		name   string
		reason func() error
	}{
		{"joined original", func() error {
			return errors.Join(&invocation.HandlerExhaustedError{
				Invocations: []invocation.ExhaustedInvocation{attributed},
			}, oversize)
		}},
		{"direct exhaustion with entry cause", func() error {
			withCause := attributed
			withCause.Err = oversize
			return &invocation.HandlerExhaustedError{
				Invocations: []invocation.ExhaustedInvocation{withCause},
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coordinator, backend, _ := newDeadLetterFixture()
			msg := delivery.Message{
				ID:   coordinator.message.Identity.String(),
				Body: delivery.BodyPresent,
				Value: delivery.Field{
					State: delivery.FieldString, Text: rawPayload,
				},
			}

			settlement := coordinator.DeadLetter(
				context.Background(), msg, tc.reason(), 1, nil)
			if !settlement.Settled {
				t.Fatalf("settlement = %+v, want settled (rows persisted and the source acknowledged)", settlement)
			}
			if len(backend.entries) != 1 {
				t.Fatalf("dead-letter rows = %+v, want exactly 1", backend.entries)
			}
			entry := backend.entries[0]
			want := processing.OversizedEventSummary(len(rawPayload), 256)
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
