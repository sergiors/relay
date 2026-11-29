//go:build integration

package reconciler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"relay/internal/runner"
	"relay/internal/testutil"
)

// The reconcile-level and periodic staging guards live in
// tests/integration/reconciler; this watcher-level residual stays package-local
// because it asserts the private watch map (r.watches): that staging
// directories — and their descendants — are never installed into the watcher at
// all, a resource-level guarantee with no exported watcher introspection.

// TestWatcherIgnoresStagingDirEvents pins the live watcher path end to end with a
// real fsnotify watcher: creating and populating a staging directory directly
// under the root must not install watches, enqueue a reconcile, touch the
// registry, or write any state row. Ordering is event-driven, not sleep-based:
// once a LATER Create on the same root watch (a sentinel valid app) has been
// reconciled, the earlier stage events on that watch have necessarily been
// observed, so the absence assertion is deterministic.
func TestWatcherIgnoresStagingDirEvents(t *testing.T) {
	root := t.TempDir()
	realDir := writeFnDir(t, root, "real")

	// Seed "real" as an already-built, unchanged registry entry so it stays
	// quiet; any prepare counted would be staging-induced.
	var logs testutil.SyncBuffer
	b := &fakeBuilder{}
	r, reg, st := newTestStateReconcilerLogging(t, root, b,
		[]*runner.PreparedApp{initialFn("real", realDir)}, &logs)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Start(ctx)
	waitAllWatched(t, r, []string{root})

	// Create and populate a staging directory while the watcher is live.
	writeStageDir(t, root, ".sync-live")
	if err := os.WriteFile(filepath.Join(root, ".sync-live", "index.js"), []byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("rewrite stage index: %v", err)
	}
	// A sentinel valid app created AFTER the stage on the same root watch:
	// once it reconciles, eventLoop has already processed the stage's Create.
	writeFnDir(t, root, "zzz-sentinel")

	waitForPrepare(t, b, 1)

	if b.prepares() != 1 {
		t.Fatalf("prepares = %d, want exactly 1 (the sentinel; staging must not reconcile)", b.prepares())
	}
	if _, ok := r.watches.Load(filepath.Join(root, ".sync-live")); ok {
		t.Fatal("a staging directory must never be watched")
	}
	if _, ok := r.watches.Load(filepath.Join(root, ".sync-live", "index.js")); ok {
		t.Fatal("a staging descendant must never be watched")
	}
	if reg.GetByName(".sync-live") != nil {
		t.Fatal("a staging directory must never enter the runtime registry")
	}
	if _, ok := st.GetApp(".sync-live"); ok {
		t.Fatal("a staging directory must never get a state row")
	}
	if logs := logs.String(); strings.Contains(logs, ".sync-") {
		t.Fatalf("a staging directory must not be logged, logs = %q", logs)
	}
}
