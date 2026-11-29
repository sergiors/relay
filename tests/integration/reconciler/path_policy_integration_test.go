//go:build integration

package reconciler_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/state"
	"relay/internal/testutil"
)

// TestReconcileUnsupportedEntryRemovesStateRow pins that an unsupported root
// entry over a known app is a NORMAL removal for the persisted state view too:
// replacing a live app directory with a plain file deletes the app's row (the
// documented removal path) instead of retaining it as a degraded invalid desired
// state.
func TestReconcileUnsupportedEntryRemovesStateRow(t *testing.T) {
	root := t.TempDir()
	dir := writeFnDir(t, root, "filed-over")

	fn := initialFn("filed-over", dir)
	b := &fakeBuilder{}
	var removeApps []string
	f := newFixture(t, root, b, []*runner.PreparedApp{fn},
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.RemoveServices = func(name string, _ func()) { removeApps = append(removeApps, name) }
		})
	fencingToken := recordSuccess(t, f.st, "filed-over", "img-old", "fp-old", time.Now(), fn.App())
	f.r.SeedFencingToken("filed-over", fencingToken)

	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("remove dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "filed-over"), []byte("not an app\n"), 0o644); err != nil {
		t.Fatalf("write file over app dir: %v", err)
	}

	f.start(t)
	f.fence(t, "filed-over")

	if _, ok := f.st.GetApp("filed-over"); ok {
		t.Fatal("an unsupported entry over a known app must delete its state row (normal removal), not record an invalid desired view")
	}
	if pf := f.reg.GetByName("filed-over"); pf != nil {
		t.Fatalf("registry must drop the removed app, got %+v", pf)
	}
	if len(removeApps) != 1 || removeApps[0] != "filed-over" {
		t.Fatalf("RemoveApp calls = %v, want one normal removal", removeApps)
	}
	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0 (a removal never builds)", b.prepares())
	}
}

// TestReconcileUnknownUnsupportedEntryDoesNothing pins that reconciliation of a
// name that was never an app and whose root entry cannot be an app candidate
// (a plain file, a dangling link, or an absent path) is a no-op: no registry
// entry, no state row, no invalid desired write, no build. All three no-op
// reconciles queue ahead of the probe fence in the serial pump, so one fence
// covers them.
func TestReconcileUnknownUnsupportedEntryDoesNothing(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "stranger"), []byte("noise\n"), 0o644); err != nil {
		t.Fatalf("write stranger file: %v", err)
	}
	if err := os.Symlink(filepath.Join(root, "vanished-target"), filepath.Join(root, "dangling")); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}

	b := &fakeBuilder{}
	f := newFixture(t, root, b, nil, nil)
	f.start(t)

	probeBefore := f.probeCalls.Load()
	for _, name := range []string{"stranger", "dangling", "never-existed"} {
		f.r.Enqueue(name)
	}
	f.r.Enqueue(probeName)
	testutil.WaitFor(t, 5*time.Second, "probe fence behind the three no-op reconciles",
		func() bool { return f.probeCalls.Load() > probeBefore })

	for _, name := range []string{"stranger", "dangling", "never-existed"} {
		if pf := f.reg.GetByName(name); pf != nil {
			t.Errorf("an unknown unsupported entry %q must never enter the registry: %+v", name, pf)
		}
		if _, ok := f.st.GetApp(name); ok {
			t.Errorf("an unknown unsupported entry %q must not create a state row", name)
		}
	}
	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0", b.prepares())
	}
}

// TestWatcherIgnoresUnknownFileEvents pins the live watcher path end to end:
// unknown plain-file and dangling-symlink events directly under the apps root
// never enqueue a reconcile, touch the registry, or create a state row. Ordering
// is event-driven, not sleep-based: PrepareWatch installs the root watch
// synchronously before Start, and once a LATER valid app on the same root has
// reconciled, the earlier unsupported-entry events have necessarily been
// observed, so the absence assertions are deterministic.
func TestWatcherIgnoresUnknownFileEvents(t *testing.T) {
	root := t.TempDir()
	realDir := writeFnDir(t, root, "real")

	b := &fakeBuilder{}
	f := newFixture(t, root, b,
		[]*runner.PreparedApp{initialFn("real", realDir)}, nil)
	f.start(t)

	// Unsupported root entry created while the watcher is live. (A dangling
	// symlink is deliberately not exercised here: on macOS its creation makes
	// fsnotify stop delivering further events on the same watch, so the
	// sentinel-based observation below could never be deterministic.)
	if err := os.WriteFile(filepath.Join(root, "stranger"), []byte("noise\n"), 0o644); err != nil {
		t.Fatalf("write stranger file: %v", err)
	}
	// A sentinel valid app created AFTER the unsupported entry on the same
	// root watch: once it reconciles, eventLoop has already observed it.
	writeFnDir(t, root, "zzz-sentinel")

	testutil.WaitFor(t, 5*time.Second, "sentinel build", func() bool {
		return b.preparesOf("zzz-sentinel") >= 1
	})

	if got := b.prepares(); got != 1 {
		t.Fatalf("prepares = %d, want exactly 1 (the sentinel; unsupported entries must not reconcile)", got)
	}
	if f.reg.GetByName("stranger") != nil {
		t.Errorf("an unknown unsupported entry %q must never enter the registry", "stranger")
	}
	if _, ok := f.st.GetApp("stranger"); ok {
		t.Errorf("an unknown unsupported entry %q must never create a state row", "stranger")
	}
}
