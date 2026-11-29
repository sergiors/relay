//go:build integration

package reconciler

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/state"
)

// The reconcile-level invalid-desired contracts live in
// tests/integration/reconciler. The three residuals below stay package-local
// because each asserts the private local fencing-token index (r.fencingTokens
// under r.mu): that removal forgets the token, that a never-app directory never
// allocates one, and that a token-only (startup invalid-desired) name is swept.
// The index drives the missing-name sweep and has no exported reader, and no
// exported observation distinguishes its presence or removal — the behavioral
// consequences (state-row deletion, no registry entry) are covered by the
// physical suite, while these pin the index lifecycle itself.

// overDeepPatternTemplate builds a template whose single event pattern is one
// field level over app.MaxPatternDepth.
func overDeepPatternTemplate() string {
	var b strings.Builder
	b.WriteString("runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n")
	indent := "      "
	for i := 1; i <= app.MaxPatternDepth; i++ {
		fmt.Fprintf(&b, "%sf%d:\n", indent, i)
		indent += "  "
	}
	b.WriteString(indent + "leaf: [x]\n")
	return b.String()
}

// TestReconcileTemplateRemovalRemovesKnownApp pins that losing template.yaml —
// whether deleted or renamed away — means a previously-known app is no longer a
// candidate and follows the normal removal path: active and pending registry
// entries are dropped, the generation-fenced state row and app_stats are
// deleted, and the service/schedule hooks converge like any removal.
func TestReconcileTemplateRemovalRemovesKnownApp(t *testing.T) {
	root := t.TempDir()
	dir := writeFnDir(t, root, "known")

	fn := initialFn("known", dir)
	var events []string
	b := &fakeBuilder{}
	r, reg, st := newTestStateReconciler(t, root, b, []*runner.PreparedApp{fn}, func(cfg *Config, _ *state.State) {
		cfg.RemoveAppResources = func(name string) {
			events = append(events, "remove-resources "+name)
		}
		cfg.RemoveServices = func(name string, _ func()) {
			events = append(events, "remove-services "+name)
		}
		cfg.UpdateSchedules = func(name string, _ *app.Template) {
			events = append(events, "update-schedules "+name)
		}
	})

	// An in-preparation desired generation and prior activity must be cleaned up
	// by the same removal.
	reg.SetPending("known", fn.App())
	st.RecordAppStats(state.AppStats{App: "known", EventsMatchedTotal: 3})

	if err := os.Rename(filepath.Join(dir, "template.yaml"), filepath.Join(dir, "template.yaml.old")); err != nil {
		t.Fatalf("rename template: %v", err)
	}
	r.reconcileApp("known")

	if pf := reg.GetByName("known"); pf != nil {
		t.Fatal("an app that lost its template must leave the active registry")
	}
	if reg.HasPending("known") {
		t.Fatal("an app that lost its template must clear its pending desired entry")
	}
	if _, ok := st.GetApp("known"); ok {
		t.Fatal("a removed app's state row must be deleted")
	}
	if _, ok := st.AppStats("known"); ok {
		t.Fatal("a removed app's app_stats must be deleted")
	}
	want := []string{"remove-resources known", "remove-services known"}
	if len(events) != len(want) {
		t.Fatalf("removal hooks = %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("removal hooks = %v, want %v", events, want)
		}
	}
	if b.prepares() != 0 {
		t.Fatalf("prepare calls = %d, want 0 (removal never builds)", b.prepares())
	}
	r.mu.Lock()
	_, fencingTokenHeld := r.fencingTokens["known"]
	r.mu.Unlock()
	if fencingTokenHeld {
		t.Fatal("removal must forget the app's transition fencing token")
	}
}

// TestReconcileUnknownTemplateLessDirIsNoOp pins that a directory that was
// never an app cannot cause state or registry churn: reconciling it writes no
// state row, allocates no transition fencing token, and performs no build.
func TestReconcileUnknownTemplateLessDirIsNoOp(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "unrelated")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir unrelated: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("notes"), 0o644); err != nil {
		t.Fatalf("write unrelated file: %v", err)
	}

	b := &fakeBuilder{}
	r, reg, st := newTestStateReconciler(t, root, b, nil, nil)

	r.reconcileApp("unrelated")

	if pf := reg.GetByName("unrelated"); pf != nil {
		t.Fatal("a never-app directory must not enter the registry")
	}
	if _, ok := st.GetApp("unrelated"); ok {
		t.Fatal("a never-app directory must not create a state row")
	}
	if _, ok := st.AppStats("unrelated"); ok {
		t.Fatal("a never-app directory must not create app_stats")
	}
	if b.prepares() != 0 {
		t.Fatalf("prepare calls = %d, want 0", b.prepares())
	}
	r.mu.Lock()
	_, fencingTokenHeld := r.fencingTokens["unrelated"]
	r.mu.Unlock()
	if fencingTokenHeld {
		t.Fatal("a never-app directory must not allocate a transition fencing token")
	}
}

// TestReconcileAllRemovesFencingTokenOnlyTemplateLessApp pins the startup-only
// case: an app that only ever persisted an invalid desired row (a fencing token
// but no registry entry) is still swept once its directory loses template.yaml,
// so its stale state cannot outlive the definition.
func TestReconcileAllRemovesFencingTokenOnlyTemplateLessApp(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "startup-bad")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir startup-bad: %v", err)
	}

	b := &fakeBuilder{}
	r, reg, st := newTestStateReconciler(t, root, b, nil, nil)
	templatePath := filepath.Join(dir, "template.yaml")
	if err := os.WriteFile(templatePath, []byte("runtime: python9.9\n"), 0o644); err != nil {
		t.Fatalf("write invalid template: %v", err)
	}
	fencingToken, err := st.RecordInvalidDesired(context.Background(), "startup-bad", errBoom)
	if err != nil {
		t.Fatalf("record invalid desired: %v", err)
	}
	if fencingToken <= 0 {
		t.Fatalf("record invalid desired fencing token = %d, want positive", fencingToken)
	}
	r.SeedFencingToken("startup-bad", fencingToken)
	if err := os.Remove(templatePath); err != nil {
		t.Fatalf("remove template: %v", err)
	}

	launchSkeletonPump(t, r)
	r.reconcileAll()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := st.GetApp("startup-bad"); !ok {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, ok := st.GetApp("startup-bad"); ok {
		t.Fatal("a fencing-token-only app must be removed when its template is absent")
	}
	if reg.GetByName("startup-bad") != nil {
		t.Fatal("a fencing-token-only app must not remain in the registry")
	}
	r.mu.Lock()
	_, fencingTokenHeld := r.fencingTokens["startup-bad"]
	r.mu.Unlock()
	if fencingTokenHeld {
		t.Fatal("removal must forget the fencing-token-only app's transition fencing token")
	}
}
