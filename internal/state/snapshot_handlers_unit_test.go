//go:build !integration && !e2e

package state

import (
	"testing"
	"time"

	"relay/internal/app"
)

// Workflow destinations are matched but never dispatched as handlers, so they
// must not appear as persisted handler state. Only handler rules are snapshotted.
func TestSnapshotHandlersSkipsWorkflowDestinations(t *testing.T) {
	tmpl := &app.Template{Events: []app.EventRule{
		{Handler: "handlers.load", Timeout: 6 * time.Second, Retries: 2},
		{Workflow: "flow", Timeout: 6 * time.Second, Retries: 0},
		{Handler: "a.finish", Timeout: 3 * time.Second, Retries: 1},
	}}
	got := snapshotHandlers(tmpl)
	if len(got) != 2 {
		t.Fatalf("handlers = %+v, want only the two handler rules", got)
	}
	if got[0].Name != "a.finish" || got[1].Name != "handlers.load" {
		t.Fatalf("handler order = %q, %q, want name-ordered [a.finish handlers.load]",
			got[0].Name, got[1].Name)
	}
	if got[1].Timeout != 6*time.Second || got[1].Retries != 2 {
		t.Fatalf("handlers.load = %+v, want timeout 6s retries 2", got[1])
	}
}

// A template whose rules target only workflows snapshots no handlers at all.
func TestSnapshotHandlersWorkflowOnlyTemplateYieldsNoHandlers(t *testing.T) {
	tmpl := &app.Template{Events: []app.EventRule{{Workflow: "flow"}}}
	if got := snapshotHandlers(tmpl); len(got) != 0 {
		t.Fatalf("handlers = %+v, want none", got)
	}
}
