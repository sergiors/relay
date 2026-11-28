//go:build !integration && !e2e

package runtime

import (
	"context"
	"testing"
)

// TestRunMetadataCarriesAppImageAndHost verifies that runLabels maps every
// RunMeta field to the exact diagnostic label keys, that empty values are
// preserved as empty labels (total, greppable set), and that no unexpected keys
// are introduced. The label set deliberately contains only bounded identifiers —
// never payload content.
func TestRunMetadataCarriesAppImageAndHost(t *testing.T) {
	meta := RunMeta{
		Type:      ContainerTypeEvent,
		App:       "user-events",
		Handler:   "events.created.handler",
		MessageID: "1791234567890-0",
		EventID:   "evt_123",
		EventName: "INSERT",
		NodeID:    "worker-1",
		Image:     "relay-app-user-events:632aca75fa306911",
	}
	got := runLabels(meta)

	want := map[string]string{
		labelType:      ContainerTypeEvent,
		labelApp:       "user-events",
		labelHandler:   "events.created.handler",
		labelMessageID: "1791234567890-0",
		labelEventID:   "evt_123",
		labelEventName: "INSERT",
		labelNodeID:    "worker-1",
		labelImage:     "relay-app-user-events:632aca75fa306911",
	}

	if len(got) != len(want) {
		t.Fatalf("label count = %d, want %d (%v)", len(got), len(want), got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("label %q = %q, want %q", k, got[k], v)
		}
	}
	// Reverse check: no unexpected keys.
	for k := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("unexpected label key %q", k)
		}
	}
}

// TestRunLabelsEmptyValues verifies empty RunMeta fields (including an empty
// Type) are still materialized as empty labels, so every Relay execution
// container carries the full label set even when a value is unavailable. This
// is what keeps the sweep's grep-ability and total set stable.
func TestRunLabelsEmptyValues(t *testing.T) {
	got := runLabels(RunMeta{})
	if len(got) != 8 {
		t.Fatalf("label count with empty meta = %d, want 8", len(got))
	}
	for _, k := range []string{
		labelType, labelApp, labelHandler, labelMessageID, labelEventID,
		labelEventName, labelNodeID, labelImage,
	} {
		if v, ok := got[k]; !ok || v != "" {
			t.Errorf("expected empty label %q, got %q (present=%v)", k, v, ok)
		}
	}
}

// TestRunMetaFromDefaults verifies RunMetaFrom is safe on a context without a
// RunMeta: it yields the zero value, never a panic.
func TestRunMetaFromDefaults(t *testing.T) {
	meta := RunMetaFrom(context.Background())
	if meta != (RunMeta{}) {
		t.Fatalf("RunMetaFrom(background) = %+v, want zero value", meta)
	}

	want := RunMeta{App: "f", NodeID: "h"}
	ctx := WithRunMeta(context.Background(), want)
	if got := RunMetaFrom(ctx); got != want {
		t.Fatalf("RunMetaFrom = %+v, want %+v", got, want)
	}
}
