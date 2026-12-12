//go:build !integration && !e2e

package reconciler

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/runtime"
)

const validWorkflowTemplate = `runtime: nodejs24.x
events:
  - workflow: flow
    pattern:
      event_name: [INSERT]
workflows:
  - name: flow
    start: begin
    steps:
      - name: begin
        succeed: true
`

const invalidGraphWorkflowTemplate = `runtime: nodejs24.x
events:
  - workflow: flow
    pattern:
      event_name: [INSERT]
workflows:
  - name: flow
    start: ghost
    steps:
      - name: begin
        succeed: true
`

const unknownWorkflowDestinationTemplate = `runtime: nodejs24.x
events:
  - workflow: missing-flow
    pattern:
      event_name: [INSERT]
`

// TestReconcileInvalidWorkflowUpdateKeepsActiveApp pins that breaking only the
// Workflow definition of a live app — an invalid workflow graph or an event
// rule pointing at an unknown workflow — is an invalid desired definition, not
// a removal and not a replacement: the previously active valid generation keeps
// serving untouched, no new preparation starts, no pending desired rules are
// published, and no removal/schedule hook fires. The pass must surface the
// workflow validation failure while retaining the previous version. The
// PostgreSQL-backed status view (degraded/failed with a retained generation) is
// covered by the integration suite; without a state sink the observable
// diagnostic is the retained-version warning carrying the workflow error.
func TestReconcileInvalidWorkflowUpdateKeepsActiveApp(t *testing.T) {
	for _, tc := range []struct {
		name string
		tmpl string
	}{
		{name: "invalid workflow graph", tmpl: invalidGraphWorkflowTemplate},
		{name: "unknown workflow destination", tmpl: unknownWorkflowDestinationTemplate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := writeTemplateDirFor(t, root, "flow", validWorkflowTemplate)

			fn := runner.NewPrepared(
				app.App{Name: "flow", Dir: dir, Template: mustParse(validWorkflowTemplate)},
				&runtime.Prepared{Name: "flow", Image: "img-flow"},
				&fakeBuilder{},
			)
			b := &fakeBuilder{}
			var removals, schedules int
			r, reg := newTestReconciler(t, root, b, []*runner.PreparedApp{fn}, func(cfg *Config) {
				cfg.RemoveAppResources = func(string) { removals++ }
				cfg.RemoveServices = func(string, func()) { removals++ }
				cfg.UpdateSchedules = func(string, *app.Template) { schedules++ }
			})
			var logs bytes.Buffer
			r.log = slog.New(slog.NewTextHandler(&logs, nil))
			active := reg.GetByName("flow")
			if active == nil || active.Prepared() == nil {
				t.Fatalf("precondition: flow must start active and prepared, got %+v", active)
			}

			if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(tc.tmpl), 0o644); err != nil {
				t.Fatalf("write invalid workflow template: %v", err)
			}
			r.reconcileApp("flow")

			if b.prepares() != 0 {
				t.Fatalf("prepare calls = %d, want 0 (an invalid workflow update never builds)", b.prepares())
			}
			got := reg.GetByName("flow")
			if got == nil || got.Prepared() == nil {
				t.Fatal("an invalid workflow update must not drop the active app")
			}
			if got != active {
				t.Fatal("an invalid workflow update must not replace the active app")
			}
			if got.Prepared().Image != "img-flow" {
				t.Fatalf("active image = %q, want img-flow (previous generation retained)", got.Prepared().Image)
			}
			if wfs := got.App().Template.Workflows; len(wfs) != 1 || wfs[0].Name != "flow" {
				t.Fatalf("active workflows = %+v, want the previously valid flow", wfs)
			}
			if reg.HasPending("flow") {
				t.Fatal("an invalid desired definition must not publish pending rules")
			}
			if removals != 0 || schedules != 0 {
				t.Fatalf("removal hooks = %d, schedule updates = %d, want 0/0", removals, schedules)
			}
			out := logs.String()
			if !strings.Contains(out, "retaining previous version") {
				t.Fatalf("diagnostics = %q, want the retained-version warning", out)
			}
			if !strings.Contains(out, "workflow") {
				t.Fatalf("diagnostics = %q, want the workflow validation error", out)
			}
		})
	}
}
