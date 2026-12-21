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
	"relay/internal/dlq"
	"relay/internal/envelope"
)

// TestExtractEnvelopeValueAndDecodeSeam pins the validation order and
// diagnostics the processing path relies on (the JSON-level decode contract
// itself lives in internal/envelope):
//
//   - `value` is required and must be string-typed;
//   - optional `format` defaults to empty when absent and rejects a
//     non-string;
//   - the decode produces the ordinary event for a raw object, and the exact
//     null-value sentinel is recognized as a tombstone from `value` alone.
func TestExtractEnvelopeValueAndDecodeSeam(t *testing.T) {
	t.Run("value required and string-typed", func(t *testing.T) {
		_, err := extractAndDecodeEnvelope(neutralPresentMessage("1-0"), 256)
		if err == nil || !strings.Contains(err.Error(), "missing 'value' field") {
			t.Fatalf("err = %v, want the missing-field error", err)
		}

		malformed := neutralPresentMessage("1-0")
		malformed.Value = delivery.Field{State: delivery.FieldMalformed}
		_, err = extractAndDecodeEnvelope(malformed, 256)
		if err == nil || !strings.Contains(err.Error(), "'value' field is not a string") {
			t.Fatalf("err = %v, want the type error", err)
		}
	})

	t.Run("optional format", func(t *testing.T) {
		format, err := neutralFormattedMessage("1-0", `{"a":1}`, "raw").FormatString()
		if err != nil || format != "raw" {
			t.Fatalf("format = (%q,%v), want raw", format, err)
		}

		bad := neutralValueMessage("1-0", `{"a":1}`)
		bad.Format = delivery.Field{State: delivery.FieldMalformed}
		if _, err := bad.FormatString(); err == nil ||
			!strings.Contains(err.Error(), `"format" field is not a string`) {
			t.Fatalf("err = %v, want the non-string format error", err)
		}
		if _, err := extractAndDecodeEnvelope(bad, 256); err == nil ||
			!strings.Contains(err.Error(), `"format" field is not a string`) {
			t.Fatalf("extractAndDecodeEnvelope err = %v, want the non-string format error", err)
		}

		absent, err := neutralValueMessage("1-0", `{"a":1}`).FormatString()
		if err != nil || absent != "" {
			t.Fatalf("absent format = (%q,%v), want \"\",nil", absent, err)
		}
	})

	t.Run("raw object and tombstone decode from value alone", func(t *testing.T) {
		res, err := extractAndDecodeEnvelope(neutralValueMessage("1-0", `{"a":1}`), 256)
		if err != nil {
			t.Fatalf("extractAndDecodeEnvelope: %v", err)
		}
		if res.Kind != envelope.KindEvent || len(res.Event) != 1 || res.Event["a"] != float64(1) {
			t.Fatalf("res = %+v, want the raw event from value alone", res)
		}

		tb, err := extractAndDecodeEnvelope(neutralValueMessage("1-0", "default"), 256)
		if err != nil {
			t.Fatalf("tombstone extractAndDecodeEnvelope: %v", err)
		}
		if tb.Kind != envelope.KindTombstone {
			t.Fatalf("tombstone Kind = %v, want KindTombstone from the value sentinel alone", tb.Kind)
		}
	})

	t.Run("missing value is not an oversize rejection", func(t *testing.T) {
		_, err := extractAndDecodeEnvelope(neutralPresentMessage("1-0"), 256)
		if err == nil || !strings.Contains(err.Error(), "missing 'value' field") {
			t.Fatalf("err = %v, want the missing-field error", err)
		}
		var oversize *EventOversizedError
		if errors.As(err, &oversize) {
			t.Fatalf("a malformed error %v must not be an oversize error", err)
		}
	})
}

// TestDLQEntryPinsOneEntryPerInvocation verifies the write model one exhausted
// invocation is persisted with: the identity is the stable (delivery,
// invocation) pair, the two distinct counts are carried separately
// (deliveries = source redelivery count, handler_attempts = the exhausting
// execution attempt), the event payload is carried verbatim, and the optional
// trace lineage is stamped verbatim when recorded.
func TestDLQEntryPinsOneEntryPerInvocation(t *testing.T) {
	deliveryID := dlq.NewDeliveryID("events", "relay", "1760000000000-0")
	const lineage = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01|vendor=x"
	at := time.Date(2026, 10, 26, 8, 30, 0, 0, time.UTC)
	entry := dlqEntry(deliveryID, "events", "1760000000000-0", "relay", "worker-1",
		`{"a":1}`, []byte(`{"a":1}`), dlqEntrySpec{
			app:        "fn",
			handler:    "index.run",
			attempts:   3,
			reason:     "invocation exhausted: boom",
			invocation: "fn/index.run",
			trace:      lineage,
		}, 7, at)

	if entry.ID != dlq.NewIDForDelivery(deliveryID, "fn/index.run") {
		t.Fatalf("entry ID = %q, want the (delivery, invocation) identity", entry.ID)
	}
	if entry.DeliveryID != deliveryID {
		t.Fatalf("DeliveryID = %q, want %q", entry.DeliveryID, deliveryID)
	}
	if entry.Source != "events" || entry.SourceGroup != "relay" || entry.SourceMessageID != "1760000000000-0" {
		t.Fatalf("source identity = %q/%q/%q", entry.Source, entry.SourceGroup, entry.SourceMessageID)
	}
	if entry.Consumer != "worker-1" {
		t.Fatalf("Consumer = %q", entry.Consumer)
	}
	if entry.Event != `{"a":1}` {
		t.Fatalf("Event = %q, want the payload verbatim", entry.Event)
	}
	if string(entry.ReplayPayload) != `{"a":1}` {
		t.Fatalf("ReplayPayload = %q, want the logical handler payload", entry.ReplayPayload)
	}
	if entry.Reason != "invocation exhausted: boom" || entry.App != "fn" || entry.Handler != "index.run" {
		t.Fatalf("reason/attribution = %q/%q/%q", entry.Reason, entry.App, entry.Handler)
	}
	// Two distinct counts: the PEL redelivery count and the exhausting handler
	// attempt are never aliased.
	if entry.Deliveries != 7 || entry.HandlerAttempts != 3 {
		t.Fatalf("deliveries/handler_attempts = %d/%d", entry.Deliveries, entry.HandlerAttempts)
	}
	if entry.Trace != lineage {
		t.Fatalf("Trace = %q, want %q", entry.Trace, lineage)
	}
	if entry.Timestamp != at.UTC().Format(time.RFC3339) {
		t.Fatalf("Timestamp = %q, want %q", entry.Timestamp, at.UTC().Format(time.RFC3339))
	}
	if entry.SettledAt != "" {
		t.Fatalf("a freshly built entry must be unsettled, SettledAt = %q", entry.SettledAt)
	}
}

// TestDLQEntryPlaceholderIsDistinctAndNonReplayable verifies the malformed/
// oversized path builds exactly one placeholder entry: an explicit zero handler
// attempt count (never a fabricated delivery count), the NoHandler app/handler,
// and an identity distinct from any real invocation of the same delivery.
func TestDLQEntryPlaceholderIsDistinctAndNonReplayable(t *testing.T) {
	deliveryID := dlq.NewDeliveryID("events", "relay", "1-0")
	specs := dlqEntrySpecs(errors.New("decode envelope value: missing 'value' field"))
	if len(specs) != 1 {
		t.Fatalf("placeholder specs = %d, want 1", len(specs))
	}
	entry := dlqEntry(deliveryID, "events", "1-0", "relay", "worker-1",
		"-", nil, specs[0], 1, time.Date(2026, 10, 26, 8, 30, 0, 0, time.UTC))

	if entry.App != dlq.NoHandler || entry.Handler != dlq.NoHandler {
		t.Fatalf("placeholder app/handler = %q/%q, want %q", entry.App, entry.Handler, dlq.NoHandler)
	}
	if entry.HandlerAttempts != 0 {
		t.Fatalf("HandlerAttempts = %d, want an explicit 0 (never the delivery count)", entry.HandlerAttempts)
	}
	if entry.ReplayPayload != nil {
		t.Fatalf("ReplayPayload = %q, want nil for a message that never reached a handler", entry.ReplayPayload)
	}
	if entry.ID != dlq.NewIDForDelivery(deliveryID, "") {
		t.Fatalf("placeholder ID = %q, want the empty-invocation identity", entry.ID)
	}
	if entry.ID == dlq.NewIDForDelivery(deliveryID, "fn/h") {
		t.Fatal("the placeholder must not alias a real invocation's entry")
	}
	if entry.Replayable() {
		t.Fatal("the placeholder must not be replayable")
	}
}

// TestExhaustedInvocationsFromError pins the attribution rule: only the runner's
// typed exhaustion error yields invocation metadata; any other error (a
// malformed-message routing, a plain retryable failure) yields nothing so no
// handler attempt is fabricated. Entries missing a positive attempt count or the
// app/handler identity are dropped defensively.
func TestExhaustedInvocationsFromError(t *testing.T) {
	iv := ExhaustedInvocation{App: "fn", Handler: "h", Attempts: 3, Err: errors.New("boom")}
	tests := []struct {
		name string
		err  error
		want []ExhaustedInvocation
	}{
		{"typed single", &HandlerExhaustedError{Invocations: []ExhaustedInvocation{iv}}, []ExhaustedInvocation{iv}},
		{"typed multiple", &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{App: "a", Handler: "h", Attempts: 2},
			{App: "b", Handler: "h", Attempts: 5},
		}}, []ExhaustedInvocation{
			{App: "a", Handler: "h", Attempts: 2},
			{App: "b", Handler: "h", Attempts: 5},
		}},
		{"wrapped typed", fmt.Errorf("outer: %w", &HandlerExhaustedError{Invocations: []ExhaustedInvocation{iv}}), []ExhaustedInvocation{iv}},
		{"empty typed", &HandlerExhaustedError{}, nil},
		{"non-positive attempt dropped", &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{App: "a", Handler: "h", Attempts: 0},
			{App: "b", Handler: "h", Attempts: 2},
		}}, []ExhaustedInvocation{{App: "b", Handler: "h", Attempts: 2}}},
		{"missing identity dropped", &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{Handler: "h", Attempts: 2},
		}}, nil},
		{"plain errors.New", errors.New("decode envelope value: boom"), nil},
		{"nil", nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := exhaustedInvocationsFromError(tt.err)
			if len(got) != len(tt.want) {
				t.Fatalf("exhaustedInvocationsFromError = %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i].App != tt.want[i].App || got[i].Handler != tt.want[i].Handler || got[i].Attempts != tt.want[i].Attempts {
					t.Fatalf("exhaustedInvocationsFromError[%d] = %+v, want %+v", i, got[i], tt.want[i])
				}
			}
		})
	}
}

// TestDLQEntrySpecs pins the expansion of the runner's exhaustion signal into
// DLQ entries: one entry per exhausted invocation with exact app/handler/
// attempt/reason, and a single placeholder entry (app/handler "-", 0
// attempts) when the error carries no typed invocation metadata (the malformed
// message path).
func TestDLQEntrySpecs(t *testing.T) {
	t.Run("multiple invocations", func(t *testing.T) {
		err := &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{App: "fnA", Handler: "index.run", Attempts: 2, Err: errors.New("first")},
			{App: "fnB", Handler: "jobs.clean", Attempts: 5, Err: errors.New("second")},
		}}
		specs := dlqEntrySpecs(err)
		if len(specs) != 2 {
			t.Fatalf("specs = %d, want 2", len(specs))
		}
		if specs[0].app != "fnA" || specs[0].handler != "index.run" || specs[0].attempts != 2 ||
			specs[0].invocation != "fnA/index.run" || !strings.Contains(specs[0].reason, "first") {
			t.Fatalf("specs[0] = %+v", specs[0])
		}
		if specs[1].app != "fnB" || specs[1].handler != "jobs.clean" || specs[1].attempts != 5 ||
			specs[1].invocation != "fnB/jobs.clean" || !strings.Contains(specs[1].reason, "second") {
			t.Fatalf("specs[1] = %+v", specs[1])
		}
		// Each reason carries exactly one sentinel prefix.
		for _, s := range specs {
			if n := strings.Count(s.reason, "invocation exhausted"); n != 1 {
				t.Fatalf("reason %q has %d sentinels, want 1", s.reason, n)
			}
		}
	})

	t.Run("malformed placeholder", func(t *testing.T) {
		specs := dlqEntrySpecs(errors.New("decode envelope value: boom"))
		if len(specs) != 1 {
			t.Fatalf("specs = %d, want 1 placeholder", len(specs))
		}
		if specs[0].app != dlq.NoHandler || specs[0].handler != dlq.NoHandler ||
			specs[0].attempts != 0 || specs[0].invocation != "" ||
			specs[0].reason != "decode envelope value: boom" {
			t.Fatalf("placeholder spec = %+v", specs[0])
		}
	})
}

// TestDLQEntrySpecsKeepsDistinctNamedRuleIdentities pins the settlement
// attribution for DISTINCT NAMED event rules that share one handler: each
// exhausted invocation carries its own InvocationKey, so the expansion emits
// one spec per rule with the full key — the shared app/handler must never
// collapse the two into a single dead letter. The stable row ID derived from
// that key is distinct per rule (one PostgreSQL row each), a repeated key
// still collapses, and a legacy invocation recorded without a key keeps the
// historical "<app>/<handler>" identity.
func TestDLQEntrySpecsKeepsDistinctNamedRuleIdentities(t *testing.T) {
	const (
		first  = "fn/event:handler:5:first"
		second = "fn/event:handler:6:second"
	)
	err := &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
		{App: "fn", Handler: "index.track", InvocationKey: first, Attempts: 1},
		{App: "fn", Handler: "index.track", InvocationKey: second, Attempts: 1},
	}}
	specs := dlqEntrySpecs(err)
	if len(specs) != 2 {
		t.Fatalf("specs = %d, want one per distinct named rule", len(specs))
	}
	if specs[0].invocation != first || specs[1].invocation != second {
		t.Fatalf("spec identities = %q, %q, want the named-rule InvocationKeys",
			specs[0].invocation, specs[1].invocation)
	}
	if specs[0].app != "fn" || specs[0].handler != "index.track" {
		t.Fatalf("handler attribution lost: %+v", specs[0])
	}
	for _, spec := range specs {
		if !strings.Contains(spec.reason, "index.track") {
			t.Fatalf("reason %q must keep the exact handler attribution", spec.reason)
		}
	}

	deliveryID := dlq.NewDeliveryID("events", "relay", "1-0")
	at := time.Date(2026, 12, 21, 8, 30, 0, 0, time.UTC)
	entry := dlqEntry(deliveryID, "events", "1-0", "relay", "worker-1",
		"-", nil, specs[0], 1, at)
	other := dlqEntry(deliveryID, "events", "1-0", "relay", "worker-1",
		"-", nil, specs[1], 1, at)
	if entry.ID == other.ID {
		t.Fatalf("named-rule entries share the ID %q; distinct InvocationKeys must yield distinct rows",
			entry.ID)
	}
	if entry.InvocationKey != first || other.InvocationKey != second {
		t.Fatalf("persisted invocation_key = %q, %q, want %q, %q",
			entry.InvocationKey, other.InvocationKey, first, second)
	}
	if entry.ID != dlq.NewIDForDelivery(deliveryID, first) {
		t.Fatalf("entry ID = %q, want derived from the named-rule key", entry.ID)
	}

	t.Run("repeated identity collapses", func(t *testing.T) {
		dup := dlqEntrySpecs(&HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{App: "fn", Handler: "index.track", InvocationKey: first, Attempts: 1},
			{App: "fn", Handler: "index.track", InvocationKey: first, Attempts: 1},
		}})
		if len(dup) != 1 {
			t.Fatalf("specs = %d, want the same InvocationKey to collapse to one entry", len(dup))
		}
	})

	t.Run("legacy identity falls back to app/handler", func(t *testing.T) {
		legacy := dlqEntrySpecs(&HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{App: "fn", Handler: "index.track", Attempts: 1},
		}})
		if len(legacy) != 1 || legacy[0].invocation != "fn/index.track" {
			t.Fatalf("legacy spec = %+v, want the historical fn/index.track identity", legacy)
		}
	})
}

// TestHandlerExhaustedErrorUnwrap pins that the typed exhaustion error keeps
// matching ErrInvocationExhausted through errors.Is (the DLQ routing predicate)
// while also exposing each invocation's wrapped cause.
func TestHandlerExhaustedErrorUnwrap(t *testing.T) {
	causeA := errors.New("boom-a")
	causeB := errors.New("boom-b")
	err := &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
		{App: "fnA", Handler: "h", Attempts: 2, Err: causeA},
		{App: "fnB", Handler: "h", Attempts: 4, Err: causeB},
	}}
	if !errors.Is(err, ErrInvocationExhausted) {
		t.Fatalf("errors.Is(err, ErrInvocationExhausted) = false, want true")
	}
	if !errors.Is(err, causeA) || !errors.Is(err, causeB) {
		t.Fatalf("errors.Is(err, cause) = false, want both wrapped causes exposed")
	}
	// Multi-error Unwrap ([]error) is consumed by errors.Is/As; errors.Unwrap
	// only follows the single-error form, so assert the exported chain directly.
	unwrapper := any(err).(interface{ Unwrap() []error })
	got := unwrapper.Unwrap()
	if len(got) != 3 || !errors.Is(got[0], ErrInvocationExhausted) {
		t.Fatalf("Unwrap() = %v, want [ErrInvocationExhausted, causeA, causeB]", got)
	}
}

// TestHandlerExhaustedErrorReasonConsistent pins the DLQ `reason` contract: the
// reason names the exact app/handler and the same attempt count the entry's
// handler_attempts carries, with exactly one `invocation exhausted:` sentinel
// prefix, never a bare/machine-only cause.
func TestHandlerExhaustedErrorReasonConsistent(t *testing.T) {
	tests := []struct {
		name string
		err  *HandlerExhaustedError
		want []int
	}{
		{
			name: "single invocation with cause",
			err: &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
				{App: "fn", Handler: "h", Attempts: 5, Err: errors.New("boom")},
			}},
			want: []int{5},
		},
		{
			name: "multiple invocations",
			err: &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
				{App: "fnA", Handler: "h", Attempts: 3},
				{App: "fnB", Handler: "h", Attempts: 7, Err: errors.New("boom")},
			}},
			want: []int{3, 7},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Build the DLQ entries exactly as routeToDLQ does, so the assertion
			// covers the reason/handler_attempts pairing that reaches Redis.
			specs := dlqEntrySpecs(tt.err)
			if len(specs) != len(tt.want) {
				t.Fatalf("specs = %d, want %d", len(specs), len(tt.want))
			}
			for i, spec := range specs {
				if n := strings.Count(spec.reason, "invocation exhausted"); n != 1 {
					t.Fatalf("reason = %q, want exactly one %q prefix, got %d", spec.reason, "invocation exhausted", n)
				}
				if !strings.HasPrefix(spec.reason, "invocation exhausted: ") {
					t.Fatalf("reason = %q, want prefix %q", spec.reason, "invocation exhausted: ")
				}
				wantCount := fmt.Sprintf("exhausted after %d handler attempts", tt.want[i])
				if !strings.Contains(spec.reason, wantCount) {
					t.Fatalf("reason = %q, want it to report %q", spec.reason, wantCount)
				}
				if spec.attempts != tt.want[i] {
					t.Fatalf("spec attempts = %v, want %d (reason and handler_attempts must agree)",
						spec.attempts, tt.want[i])
				}
			}
			if !errors.Is(tt.err, ErrInvocationExhausted) {
				t.Fatalf("errors.Is(err, ErrInvocationExhausted) = false, want true")
			}
		})
	}
}

// TestExhaustedValueGrammar pins the exhausted marker form.
func TestExhaustedValueGrammar(t *testing.T) {
	if v := exhaustedValue(InvocationClaim{Attempt: 3, Token: "ab12"}); v != "exhausted:3:ab12" {
		t.Fatalf("exhaustedValue(3) = %q", v)
	}
	kind, _, n, ok := parseInvocationState("exhausted:3:ab12")
	if !ok || kind != kindExhausted || n != 3 {
		t.Fatalf("parseInvocationState(exhausted:3:ab12) = kind %v n %d ok %v", kind, n, ok)
	}
	// A malformed marker does not parse: a missing/short token, a non-numeric
	// attempt, or a trailing legacy suffix (no compatibility is provided).
	for _, v := range []string{
		"exhausted:",
		"exhausted:0:ab12",
		"exhausted:abc:ab12",
		"exhausted:3:",
		"exhausted:3:ZZZZ",
		"exhausted:3:ab12:dlq",
		"exhausted:3:ab12:extra",
	} {
		if _, _, _, ok := parseInvocationState(v); ok {
			t.Errorf("parseInvocationState(%q) ok = true, want false", v)
		}
	}
}

// valueString never fails even when the value field is missing or non-string
// (used when building DLQ entries for malformed messages). The fallback is the
// "-" placeholder, matching the DLQ identity's malformed-body convention.
func TestValueStringFallback(t *testing.T) {
	if got := valueString(neutralValueMessage("1-0", `{"a":1}`)); got != `{"a":1}` {
		t.Fatalf("expected raw value string, got %q", got)
	}
	if got := valueString(neutralPresentMessage("1-0")); got != "-" {
		t.Fatalf("expected fallback '-', got %q", got)
	}
	malformed := neutralPresentMessage("1-0")
	malformed.Value = delivery.Field{State: delivery.FieldMalformed}
	if got := valueString(malformed); got != "-" {
		t.Fatalf("expected fallback '-' for non-string, got %q", got)
	}
}

// TestDLQTraceForReadsInvocationState pins the source of a DLQ entry's optional
// lineage: it is read from the invocation-state hash's reserved trace field,
// omitted for a placeholder invocation (empty ID), and degraded to empty (never
// an error) when the store read fails.
func TestDLQTraceForReadsInvocationState(t *testing.T) {
	const lineage = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	store := newFakeInvocationStore(nil)
	if err := store.recordTrace(context.Background(), "s", "g", "m-0", "fn/index.run", lineage); err != nil {
		t.Fatalf("recordTrace: %v", err)
	}
	c := newConsumer(ConsumerConfig{
		Stream: "s", Group: "g", Consumer: "c",
		Log: slog.New(slog.DiscardHandler),
	}, store)

	if got := c.dlqTraceFor(context.Background(), "m-0", "fn/index.run"); got != lineage {
		t.Fatalf("dlqTraceFor = %q, want %q", got, lineage)
	}
	// Unknown invocation: no lineage recorded.
	if got := c.dlqTraceFor(context.Background(), "m-0", "other/index.run"); got != "" {
		t.Fatalf("dlqTraceFor(unknown) = %q, want empty", got)
	}
	// Placeholder (no invocation): always empty, never a store read.
	if got := c.dlqTraceFor(context.Background(), "m-0", ""); got != "" {
		t.Fatalf("dlqTraceFor(placeholder) = %q, want empty", got)
	}
	// A read error degrades to empty rather than failing the DLQ write.
	store.readErr = errors.New("redis down")
	if got := c.dlqTraceFor(context.Background(), "m-0", "fn/index.run"); got != "" {
		t.Fatalf("dlqTraceFor(read error) = %q, want empty (best-effort)", got)
	}
}

// TestInvocationStoreTraceSiblingIsIndependent pins that the reserved trace
// field is a sibling of the lifecycle value: recording lineage never changes the
// invocation's eligibility/lifecycle marker, and reading it back ignores an
// unrelated lifecycle value.
func TestInvocationStoreTraceSiblingIsIndependent(t *testing.T) {
	const lineage = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	store := newFakeInvocationStore(map[string]string{"fn/index.run": runningValue(time.Now().Add(time.Minute), InvocationClaim{Attempt: 1, Token: "aa"})})
	c := newConsumer(ConsumerConfig{
		Stream: "s", Group: "g", Consumer: "c",
		Log: slog.New(slog.DiscardHandler),
	}, store)
	state := NewInvocationState(context.Background(), c.invStateStore, "s", "g", "m-0", c.log)

	before := store.fields["fn/index.run"]
	state.RecordTrace("fn/index.run", lineage)
	if got := store.fields["fn/index.run"]; got != before {
		t.Fatalf("lifecycle value changed by RecordTrace: %q, want %q", got, before)
	}
	if got := state.TraceReference("fn/index.run"); got != lineage {
		t.Fatalf("TraceReference = %q, want %q", got, lineage)
	}
	// A running marker is not terminal; the trace sibling must not affect it.
	if state.IsTerminal("fn/index.run") {
		t.Fatal("a running invocation must not become terminal by recording a trace")
	}
	kind, _, _, ok := parseInvocationState(store.fields["fn/index.run"])
	if !ok || kind != kindRunning {
		t.Fatalf("lifecycle value = %q, want a valid running marker", store.fields["fn/index.run"])
	}
}
