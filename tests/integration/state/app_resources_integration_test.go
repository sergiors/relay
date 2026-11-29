//go:build integration

package state_test

import (
	"context"
	"testing"
	"time"
)

// TestAppSnapshotResourcesEffective pins that the persisted snapshot
// carries the app's EFFECTIVE per-container resource configuration (with
// defaults resolved) and round-trips through JSONB, so `relay app inspect`
// can render it from an offline state read.
func TestAppSnapshotResourcesEffective(t *testing.T) {
	c := openTestState(t)

	// Configured resources.
	tmpl := mustTemplate(t, `runtime: nodejs24.x
resources:
  memory: 512MiB
  cpus: 2.5
  pids: 96
events:
  - handler: index.run
    pattern:
      event_name: [INSERT]
`)
	fn := fnFor(t, "demo", tmpl)
	fencingToken := seedFencingToken(t, c, fn)
	if _, err := c.RecordReconcileSuccess(context.Background(), "demo", "img", "fp", time.Now(), fn, fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}

	detail, ok := c.GetApp("demo")
	if !ok {
		t.Fatal("expected demo")
	}
	if detail.Resources == nil {
		t.Fatal("resources must be persisted")
	}
	if detail.Resources.MemoryBytes != 512<<20 || detail.Resources.CPUs != 2.5 || detail.Resources.Pids != 96 {
		t.Fatalf("resources = %+v, want 512MiB/2.5CPU/96", *detail.Resources)
	}

	// Omitted resources persist the effective defaults.
	defaulted := fnFor(t, "defaulted", mustTemplate(t, `runtime: nodejs24.x
events:
  - handler: index.run
    pattern:
      event_name: [INSERT]
`))
	defaultedFencingToken := seedFencingToken(t, c, defaulted)
	if _, err := c.RecordReconcileSuccess(context.Background(), "defaulted", "img", "fp", time.Now(), defaulted, defaultedFencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}
	d2, ok := c.GetApp("defaulted")
	if !ok {
		t.Fatal("expected defaulted")
	}
	if d2.Resources == nil || d2.Resources.MemoryBytes != 128<<20 || d2.Resources.CPUs != 1 || d2.Resources.Pids != 128 {
		t.Fatalf("default resources = %+v, want 128MiB/1CPU/128", d2.Resources)
	}
}
