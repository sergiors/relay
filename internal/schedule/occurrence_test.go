//go:build !integration && !e2e

package schedule

import (
	"encoding/json"
	"testing"
	"time"
)

// Deterministic ID: the exact string is
// "schedule:<app>:<schedule name>:<UTC RFC3339>".
func TestOccurrenceIDDeterministic(t *testing.T) {
	inst := time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)
	o := Occurrence{App: "courses", Schedule: "cleanup", Handler: "jobs.cleanup.handler", ScheduledAt: inst}
	want := "schedule:courses:cleanup:" + inst.Format(time.RFC3339)
	if got := o.ID(); got != want {
		t.Fatalf("ID = %q, want %q", got, want)
	}
}

func jsonUnmarshal(data []byte, into any) error {
	return json.Unmarshal(data, into)
}

// A ScheduledAt in a fixed +02:00 offset (08:00 local) equals the UTC instant
// 06:00:00Z -> the same ID.
func TestOccurrenceIDOffsetIndependent(t *testing.T) {
	rome := time.FixedZone("Rome", 2*3600)
	local := time.Date(2026, 7, 1, 8, 0, 0, 0, rome)
	utc := time.Date(2026, 7, 1, 6, 0, 0, 0, time.UTC)
	a := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: local}
	b := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: utc}
	if a.ID() != b.ID() {
		t.Fatalf("IDs differ for equal instants: %q vs %q", a.ID(), b.ID())
	}
}

// Sub-second truncation: a ScheduledAt with .999ms jitter equals the truncated
// second, so worker-side evaluation jitter never splits an occurrence.
func TestOccurrenceIDTruncatesSubSecond(t *testing.T) {
	whole := time.Date(2026, 7, 1, 6, 0, 0, 0, time.UTC)
	jitter := time.Date(2026, 7, 1, 6, 0, 0, 999_000_000, time.UTC)
	a := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: whole}
	b := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: jitter}
	if a.ID() != b.ID() {
		t.Fatalf("IDs differ across sub-second jitter: %q vs %q", a.ID(), b.ID())
	}
}

// DST stability: the ID depends only on the absolute instant, never on the
// zone representation (an IANA zone vs UTC for the same instant -> same ID).
func TestOccurrenceIDDSTStable(t *testing.T) {
	rome, err := time.LoadLocation("Europe/Rome")
	if err != nil {
		t.Fatalf("load Europe/Rome: %v", err)
	}
	local := time.Date(2026, 7, 1, 8, 0, 0, 0, rome)   // CEST (+02:00)
	utc := time.Date(2026, 7, 1, 6, 0, 0, 0, time.UTC) // the same instant
	a := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: local}
	b := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: utc}
	if a.ID() != b.ID() {
		t.Fatalf("IDs differ for the same DST instant: %q vs %q", a.ID(), b.ID())
	}
}

// Identity distinguishes occurrences: different instants, different schedule
// names, or different apps never collide. The HANDLER is deliberately NOT
// part of the identity: a handler change under the same schedule keeps the same
// occurrence id (the occurrence is the schedule's, not the handler's).
func TestOccurrenceIDDistinct(t *testing.T) {
	t1 := time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)
	if a, b := (Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: t1}.ID()),
		(Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: t2}.ID()); a == b {
		t.Fatalf("distinct instants collided: %q", a)
	}
	if a, b := (Occurrence{App: "fn", Schedule: "s1", Handler: "h", ScheduledAt: t1}.ID()),
		(Occurrence{App: "fn", Schedule: "s2", Handler: "h", ScheduledAt: t1}.ID()); a == b {
		t.Fatalf("distinct schedule names collided: %q", a)
	}
	if a, b := (Occurrence{App: "fn1", Schedule: "s", Handler: "h", ScheduledAt: t1}.ID()),
		(Occurrence{App: "fn2", Schedule: "s", Handler: "h", ScheduledAt: t1}.ID()); a == b {
		t.Fatalf("distinct functions collided: %q", a)
	}
	// A handler change under the same schedule does NOT change the identity.
	if a, b := (Occurrence{App: "fn", Schedule: "s", Handler: "old", ScheduledAt: t1}.ID()),
		(Occurrence{App: "fn", Schedule: "s", Handler: "new", ScheduledAt: t1}.ID()); a != b {
		t.Fatalf("a handler change must not change the occurrence id: %q vs %q", a, b)
	}
}

// Identity is second-aligned: two occurrences in the SAME minute but different
// seconds are DISTINCT (the ID truncates only sub-second jitter, never whole
// seconds), so if a seconds schedule were ever admitted it could not collapse
// several per-minute firings onto one key.
func TestOccurrenceIDSecondsDistinct(t *testing.T) {
	base := time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)
	a := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: base}
	b := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: base.Add(30 * time.Second)}
	if a.ID() == b.ID() {
		t.Fatalf("occurrences 30s apart collided: %q", a.ID())
	}
	// Sub-second jitter within the same whole second still collapses.
	jitter := Occurrence{App: "fn", Schedule: "s", Handler: "h", ScheduledAt: base.Add(500 * time.Millisecond)}
	if a.ID() != jitter.ID() {
		t.Fatalf("sub-second jitter split one occurrence: %q vs %q", a.ID(), jitter.ID())
	}
}

// Envelope round-trip: ParseEnvelope(o.Envelope()) reconstructs the same
// Occurrence, with the ID recomputed from the fields.
func TestEnvelopeRoundTrip(t *testing.T) {
	o := Occurrence{App: "courses", Schedule: "cleanup", Handler: "jobs.cleanup.handler", ScheduledAt: time.Date(2026, 7, 1, 8, 0, 0, 500000000, time.UTC)}
	raw, err := o.Envelope()
	if err != nil {
		t.Fatalf("Envelope: %v", err)
	}
	got, err := ParseEnvelope(string(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope: %v", err)
	}
	if got.App != o.App || got.Schedule != o.Schedule || got.Handler != o.Handler {
		t.Fatalf("ParseEnvelope = %+v, want app/schedule/handler %q/%q/%q", got, o.App, o.Schedule, o.Handler)
	}
	// The parsed scheduled_at is truncated to the second (identity normalization);
	// the recomputed ID must equal the original's.
	if got.ID() != o.ID() {
		t.Fatalf("recomputed ID %q != original %q", got.ID(), o.ID())
	}
	if !got.ScheduledAt.Equal(o.ScheduledAt.UTC().Truncate(time.Second)) {
		t.Fatalf("ScheduledAt = %v, want truncated %v", got.ScheduledAt, o.ScheduledAt.UTC().Truncate(time.Second))
	}
}

// IsScheduleEvent recognizes structurally VALID schedule messages and ignores
// normal events and malformed claims. A marker with a missing/invalid field, or
// a mismatched occurrence_id, is NOT a valid schedule event: it is classified
// as an invalid envelope (see TestEnvelopeClassifyInvalid) so the stream
// dead-letters it instead of executing it as an ordinary event.
func TestIsScheduleEvent(t *testing.T) {
	o := Occurrence{App: "courses", Schedule: "cleanup", Handler: "jobs.cleanup.handler", ScheduledAt: time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)}
	raw, err := o.Envelope()
	if err != nil {
		t.Fatalf("Envelope: %v", err)
	}
	var event map[string]any
	if err := jsonUnmarshal(raw, &event); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	got, ok := IsScheduleEvent(event)
	if !ok {
		t.Fatal("schedule envelope not recognized")
	}
	if got.App != o.App || got.Schedule != o.Schedule || got.Handler != o.Handler {
		t.Fatalf("IsScheduleEvent = %+v, want %q/%q/%q", got, o.App, o.Schedule, o.Handler)
	}

	// A normal event is untouched.
	if _, ok := IsScheduleEvent(map[string]any{"event_name": "INSERT"}); ok {
		t.Fatal("normal event recognized as schedule")
	}

	// source==relay.schedule but missing required fields -> not a valid schedule.
	for _, missing := range []map[string]any{
		{"source": "relay.schedule", "app": "f", "schedule": "s", "handler": "h"},
		{"source": "relay.schedule", "app": "f", "schedule": "s", "scheduled_at": "2026-07-01T08:00:00Z"},
		{"source": "relay.schedule", "app": "f", "handler": "h", "scheduled_at": "2026-07-01T08:00:00Z"},
		{"source": "relay.schedule", "schedule": "s", "handler": "h", "scheduled_at": "2026-07-01T08:00:00Z"},
		{"source": "relay.schedule", "app": "", "schedule": "s", "handler": "h", "scheduled_at": "2026-07-01T08:00:00Z"},
		{"source": "relay.schedule", "app": "f", "schedule": "", "handler": "h", "scheduled_at": "2026-07-01T08:00:00Z"},
		{"source": "relay.schedule", "app": "f", "schedule": "s", "handler": "h", "scheduled_at": "not-a-date"},
	} {
		if _, ok := IsScheduleEvent(missing); ok {
			t.Fatalf("event with missing/invalid fields recognized as schedule: %+v", missing)
		}
	}

	// A tampered occurrence_id does not match the derived identity, so the claim
	// is invalid: identity is derived and cross-checked, never trusted.
	tampered := make(map[string]any, len(event))
	for k, v := range event {
		tampered[k] = v
	}
	tampered["occurrence_id"] = "schedule:evil:evil:2030-01-01T00:00:00Z"
	if _, ok := IsScheduleEvent(tampered); ok {
		t.Fatal("a mismatched occurrence_id must not be recognized as a valid schedule event")
	}
	occ, kind, err := ClassifyScheduleEnvelope(tampered)
	if kind != InvalidScheduleEnvelope || err == nil {
		t.Fatalf(
			"classification(mismatched id) = (%+v, %v, %v), want invalid envelope",
			occ, kind, err,
		)
	}
}

// Payload exposes exactly source and scheduled_at — never the internal
// coordination fields (app/schedule/handler/occurrence_id).
func TestOccurrencePayloadFields(t *testing.T) {
	o := Occurrence{App: "courses", Schedule: "cleanup", Handler: "jobs.cleanup.handler", ScheduledAt: time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)}
	var m map[string]any
	if err := jsonUnmarshal(o.Payload(), &m); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if len(m) != 2 {
		t.Fatalf("payload has %d fields, want exactly 2 (source, scheduled_at): %v", len(m), m)
	}
	if m["source"] != "relay.schedule" {
		t.Fatalf("source = %v, want relay.schedule", m["source"])
	}
	if m["scheduled_at"] != "2026-07-01T08:00:00Z" {
		t.Fatalf("scheduled_at = %v, want 2026-07-01T08:00:00Z", m["scheduled_at"])
	}
	for _, internal := range []string{"app", "schedule", "handler", "occurrence_id"} {
		if _, ok := m[internal]; ok {
			t.Fatalf("payload leaks %q; internal fields must not be exposed: %v", internal, m)
		}
	}
}
