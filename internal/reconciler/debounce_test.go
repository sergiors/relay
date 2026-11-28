//go:build !integration && !e2e

package reconciler

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"relay/internal/runner"
	"relay/internal/testutil"
)

// assertNoSpurious holds the observed prepare count at want across a bounded
// window (want*holdSeconds seconds, well past the 10ms test debounce) so an
// absence-assertion — "no spurious second reconcile" — is made deterministically
// rather than by a fixed soak sleep. It fails if the count ever exceeds want.
func assertNoSpurious(t *testing.T, b *fakeBuilder, want, holdSeconds int) {
	t.Helper()
	deadline := time.Now().Add(time.Duration(holdSeconds) * time.Second)
	for time.Now().Before(deadline) {
		if got := b.prepares(); got > want {
			t.Fatalf("prepare count exceeded %d (spurious reconcile) while asserting absence, got %d", want, got)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// Many quick Enqueue calls for the same app should fire exactly one
// reconcile (the pump consumes the debounced name once). Distinct apps
// queue independently.
func TestDebounceCoalescesRapidEvents(t *testing.T) {
	root := t.TempDir()
	writeFnDir(t, root, "coalesced")

	b := &fakeBuilder{}
	r, _ := newTestReconciler(t, root, b, nil, nil)

	// Seed a fingerprint so the very first reconcile for the pre-written dir
	// would be skipped (it was never built though). Instead we drive reconcile
	// through Enqueue only and count Prepare calls: a single successful prepare
	// per burst proves coalescing.
	launchSkeletonPump(t, r)

	// A burst of rapid events for the same app.
	for i := 0; i < 20; i++ {
		r.Enqueue("coalesced")
	}

	// Give the single debounce timer + pump enough time to run once.
	deadline := time.Now().Add(2 * time.Second)
	for b.prepares() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// Assert no spurious second reconcile: hold the count at 1 across a bounded
	// window well past the debounce (10ms) instead of a fixed 150ms soak. If a
	// second reconcile were to fire, it would do so within this window.
	assertNoSpurious(t, b, 1, 2)

	if got := b.prepares(); got != 1 {
		t.Fatalf("expected exactly 1 reconcile from a burst, got %d prepares", got)
	}
}

// Two apps each reconcile independently after their own debounce windows.
func TestDebounceDistinctAppsIndependent(t *testing.T) {
	root := t.TempDir()
	writeFnDir(t, root, "a")
	writeFnDir(t, root, "b")

	b := &fakeBuilder{}
	r, _ := newTestReconciler(t, root, b, nil, nil)
	launchSkeletonPump(t, r)

	r.Enqueue("a")
	r.Enqueue("b")
	r.Enqueue("a")

	deadline := time.Now().Add(2 * time.Second)
	for b.prepares() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// Assert no spurious third reconcile: hold the count at 2 across a bounded
	// window well past the debounce instead of a fixed 150ms soak.
	assertNoSpurious(t, b, 2, 2)
	// a: coalesced (2 events -> 1); b: 1. Total exactly 2.
	if got := b.prepares(); got != 2 {
		t.Fatalf("expected exactly 2 reconciles (a coalesced, b once), got %d", got)
	}
}

func TestAppForPath(t *testing.T) {
	root := filepath.Join(t.TempDir(), "functions")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	r := New(Config{Root: root}, nil, nil, testutil.DiscardLogger())

	cases := []struct {
		path string
		name string
		ok   bool
	}{
		{root + "/user-events/events/created.py", "user-events", true},
		{root + "/welcome/index.js", "welcome", true},
		{root + "/toplevel", "toplevel", true}, // new top-level dir
		{root, "", false},                      // the root itself
		{root + "/", "", false},
	}
	for _, c := range cases {
		name, ok := r.appForPath(c.path)
		if ok != c.ok || name != c.name {
			t.Errorf("appForPath(%q) = (%q,%v), want (%q,%v)", c.path, name, ok, c.name, c.ok)
		}
	}
}

// TestShouldEnqueueUsesTemplateCandidacy pins the watcher's debounce filter:
// edits under a directory that has never had template.yaml arm no timer, while
// creating template.yaml does, and a known app remains responsive to losing its
// template so the removal is observed. A fencing-token-only startup-invalid app
// is also responsive. Reserved staging paths stay filtered before candidacy is
// checked.
func TestShouldEnqueueUsesTemplateCandidacy(t *testing.T) {
	root := t.TempDir()

	// Never-app directory: unrelated edits are not worth a reconcile.
	draftDir := filepath.Join(root, "draft")
	if err := os.MkdirAll(draftDir, 0o755); err != nil {
		t.Fatalf("mkdir draft: %v", err)
	}
	if err := os.WriteFile(filepath.Join(draftDir, "README.md"), []byte("notes"), 0o644); err != nil {
		t.Fatalf("write unrelated file: %v", err)
	}
	r := New(Config{Root: root}, nil, nil, testutil.DiscardLogger())
	if r.shouldEnqueue("draft") {
		t.Fatal("an unrelated edit under a never-app directory must not enqueue")
	}

	// Creating the template makes the same name a candidate.
	if err := os.WriteFile(filepath.Join(draftDir, "template.yaml"), []byte(template), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if !r.shouldEnqueue("draft") {
		t.Fatal("creating template.yaml must enqueue the new app")
	}

	// A known app losing its template still enqueues, so removal is observed.
	knownDir := writeFnDir(t, root, "known")
	known := initialFn("known", knownDir)
	rKnown, _ := newTestReconciler(t, root, &fakeBuilder{}, []*runner.PreparedApp{known}, nil)
	if err := os.Remove(filepath.Join(knownDir, "template.yaml")); err != nil {
		t.Fatalf("remove known template: %v", err)
	}
	if !rKnown.shouldEnqueue("known") {
		t.Fatal("a known app's template removal must enqueue its removal")
	}

	// A fencing-token-only known name (startup invalid desired, no registry
	// entry) also stays responsive.
	rToken := New(Config{Root: root}, nil, nil, testutil.DiscardLogger())
	rToken.SeedFencingToken("startup-bad", 1)
	if !rToken.shouldEnqueue("startup-bad") {
		t.Fatal("a fencing-token-only known app must remain responsive to template removal")
	}

	// Reserved staging paths are filtered before candidacy.
	if name, ok := r.appForPath(filepath.Join(root, ".sync-1", "template.yaml")); ok {
		t.Fatalf("reserved staging path mapped to app %q, want filtered", name)
	}
}

// TestWatcherAddsNestedDirWatch uses a real fsnotify watcher on a temp dir to
// verify that creating a nested directory results in a watch that surfaces an
// event for a file written there later (proving recursive watch maintenance).
func TestWatcherAddsNestedDirWatch(t *testing.T) {
	root := t.TempDir()
	dir := writeFnDir(t, root, "base")

	// Register base as a healthy, seeded app so an unchanged base would not
	// rebuild; only the nested change forces a rebuild, proving the watcher saw it.
	b := &fakeBuilder{}
	r, _ := newTestReconciler(t, root, b, []*runner.PreparedApp{initialFn("base", dir)}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Start(ctx)
	// Wait until the watcher has installed the root watch rather than sleeping
	// a fixed amount, so the nested create below is guaranteed to be observed.
	waitAllWatched(t, r, []string{root})

	// Create a new nested subdirectory under an app.
	nested := filepath.Join(root, "base", "deep")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}

	// Wait until the reconciler has registered a watch on the nested dir (the
	// Create event is buffered by fsnotify and handled asynchronously). Only then
	// do we write, so the write is guaranteed to be observed.
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, ok := r.watches.Load(nested); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("nested dir watch never registered")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Write a file deep inside; the freshly added watch must see it.
	deepFile := filepath.Join(nested, "data.txt")
	if err := os.WriteFile(deepFile, []byte("content"), 0o644); err != nil {
		t.Fatalf("write deep file: %v", err)
	}

	// The debounced reconcile of base must fire because the fingerprint changed.
	deadline = time.Now().Add(3 * time.Second)
	for b.prepares() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if b.prepares() < 1 {
		t.Fatalf("expected nested file change to trigger a reconcile, got %d prepares", b.prepares())
	}
}
