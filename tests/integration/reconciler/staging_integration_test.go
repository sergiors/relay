//go:build integration

package reconciler_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"relay/internal/reconciler"
	"relay/internal/state"
	"relay/internal/testutil"
)

// TestReconcileAppIgnoresStagingDir pins the defensive guard: even if a
// staging name reaches reconcileApp directly (a stale timer or a direct
// caller), it is inert — no prepare, no runtime registry entry, and no state row
// (neither a discovery nor an invalid desired definition). This is what stops a
// live sync's transient ".sync-*" directory from recording degraded/unavailable
// state. The exported Enqueue is the direct-caller path; the probe fence proves
// the staging reconcile ran to completion in the serial pump.
func TestReconcileAppIgnoresStagingDir(t *testing.T) {
	root := t.TempDir()
	writeStageDir(t, root, ".sync-123456")

	b := &fakeBuilder{}
	f := newFixture(t, root, b, nil, nil)
	f.start(t)

	mark := f.logMark()
	f.enqueueFence(t, ".sync-123456")

	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0 for a staging directory", b.prepares())
	}
	if f.reg.GetByName(".sync-123456") != nil {
		t.Fatal("a staging directory must never enter the runtime registry")
	}
	if _, ok := f.st.GetApp(".sync-123456"); ok {
		t.Fatal("a staging directory must never get a state row (not even invalid)")
	}
	if logs := f.log.String()[mark:]; strings.Contains(logs, ".sync-") {
		t.Fatalf("a staging directory must not be logged, logs = %q", logs)
	}
}

// TestReconcileAllIgnoresStagingDirKeepsNeighborAndInvalid pins the periodic
// backstop: while a staging directory exists, the periodic pass dispatches the
// valid neighbor (which rebuilds) and a genuinely invalid user directory (which
// still records its invalid desired state), but never the staging directory —
// no registry entry, no state row, no warning. The pass runs on a short
// Interval (the exported periodic cadence) instead of the private reconcileAll;
// within one pass the root enumeration visits bad-user and valid before the
// probe, so the probe's fingerprint call proves the whole pass completed.
func TestReconcileAllIgnoresStagingDirKeepsNeighborAndInvalid(t *testing.T) {
	root := t.TempDir()
	writeStageDir(t, root, ".sync-abc")
	writeFnDir(t, root, "valid")
	// A genuinely invalid user directory (bad template): must still be recorded.
	badDir := writeFnDir(t, root, "bad-user")
	if err := os.WriteFile(filepath.Join(badDir, "template.yaml"),
		[]byte("runtime: python9.9\n"), 0o644); err != nil {
		t.Fatalf("break bad-user template: %v", err)
	}

	b := &fakeBuilder{}
	f := newFixture(t, root, b, nil, func(cfg *reconciler.Config, _ *state.State) {
		cfg.Interval = 30 * time.Millisecond
	})
	mark := f.logMark()
	f.start(t)

	// One completed periodic pass: the probe is the last root entry the pass
	// dispatches (before an empty missing-name sweep), so its fingerprint call
	// proves valid and bad-user were dispatched and processed in that pass.
	probeBefore := f.probeCalls.Load()
	testutil.WaitFor(t, 5*time.Second, "periodic pass reaching the probe", func() bool {
		return f.probeCalls.Load() > probeBefore
	})

	if pf := f.reg.GetByName("valid"); pf == nil || pf.Prepared() == nil {
		t.Fatal("the valid neighbor must still be discovered by the periodic pass")
	}
	if f.reg.GetByName(".sync-abc") != nil {
		t.Fatal("the staging directory must never be dispatched into the registry")
	}
	if _, ok := f.st.GetApp(".sync-abc"); ok {
		t.Fatal("the staging directory must never get a state row")
	}
	// The genuinely invalid user directory keeps its invalid desired state.
	if got, ok := f.st.GetApp("bad-user"); !ok || got.Status != state.StatusUnavailable {
		t.Fatalf("bad-user = %+v ok=%v, want unavailable (invalid user behavior preserved)", got, ok)
	}
	if strings.Contains(f.log.String()[mark:], ".sync-") {
		t.Fatalf("a staging directory must not be logged, logs = %q", f.log.String())
	}
	if got := b.prepares(); got != 1 {
		t.Fatalf("prepares = %d, want exactly 1 (the valid neighbor)", got)
	}
}
