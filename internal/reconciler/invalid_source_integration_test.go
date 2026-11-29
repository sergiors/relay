//go:build integration

package reconciler

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/state"
	"relay/internal/testutil"
)

// The live invalid-source transitions live in tests/integration/reconciler.
// The residuals below stay package-local because each asserts the private local
// fencing-token index (r.fencingTokens): that a first invalid observation
// mirrors the persisted token, that an unchanged invalid rescan leaves it and
// the row untouched, that a failed observation clears it, and that deleting the
// template forgets it. The index has no exported reader; the persisted-token
// and row-level halves of the same guarantees are covered by the physical
// suite.

const (
	invalidTemplateA = "runtime: python9.9\n"
	invalidTemplateB = "events: [unclosed\n"
)

// invalidIdentity is the deterministic content identity the reconciler must
// persist for these exact bytes.
func invalidIdentity(data string) string {
	return app.TemplateIdentity([]byte(data))
}

func persistedObservation(t *testing.T, st *state.State, name string) state.AppObservation {
	t.Helper()
	observation, err := st.ObserveApp(context.Background(), name)
	if err != nil {
		t.Fatalf("ObserveApp(%q): %v", name, err)
	}
	return observation
}

func localFencingToken(t *testing.T, r *Reconciler, name string) state.FencingToken {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fencingTokens[name]
}

func writeInvalidTemplate(t *testing.T, dir, data string) {
	t.Helper()
	if err := os.RemoveAll(filepath.Join(dir, "template.yaml")); err != nil {
		t.Fatalf("remove template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(data), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
}

// TestReconcileInvalidSourceFirstObservationPersistsIdentity pins the live first
// observation: the deterministic invalid bytes persist their exact identity and
// diagnostic, a fresh app is unavailable (nothing ever served), the registry
// stays empty, and no build is attempted.
func TestReconcileInvalidSourceFirstObservationPersistsIdentity(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "broken")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir broken: %v", err)
	}
	writeInvalidTemplate(t, dir, invalidTemplateA)

	b := &fakeBuilder{}
	r, reg, st := newTestStateReconciler(t, root, b, nil, nil)

	r.reconcileApp("broken")

	detail, ok := st.GetApp("broken")
	if !ok {
		t.Fatal("a first invalid template must persist a visible row")
	}
	if want := invalidIdentity(invalidTemplateA); detail.InvalidSource != want {
		t.Fatalf("invalid_source = %q, want %q", detail.InvalidSource, want)
	}
	if detail.Status != state.StatusUnavailable {
		t.Fatalf("status = %q, want unavailable (no usable generation)", detail.Status)
	}
	if detail.LastReconcileStatus != state.ReconcileFailed || detail.LastError == "" {
		t.Fatalf("outcome = %q/%q, want failed with a diagnostic", detail.LastReconcileStatus, detail.LastError)
	}
	if detail.Image != "" || detail.Fingerprint != "" {
		t.Fatalf("fresh invalid app must have no active generation: %q/%q", detail.Image, detail.Fingerprint)
	}
	if pf := reg.GetByName("broken"); pf != nil {
		t.Fatal("an invalid template must never enter the live registry")
	}
	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0", b.prepares())
	}

	observation := persistedObservation(t, st, "broken")
	if observation.FencingToken <= 0 {
		t.Fatalf("persisted token = %d, want positive", observation.FencingToken)
	}
	if got := localFencingToken(t, r, "broken"); got != observation.FencingToken {
		t.Fatalf("local token = %d, want the persisted %d", got, observation.FencingToken)
	}
}

// TestReconcileInvalidSourceUnchangedBytesSkipsWriteAndKeepsActive pins the
// idempotent live path: rescanning the exact same invalid bytes allocates no new
// state token, changes no field, performs no build, and keeps the previously
// active runtime in the registry.
func TestReconcileInvalidSourceUnchangedBytesSkipsWriteAndKeepsActive(t *testing.T) {
	root := t.TempDir()
	dir := writeFnDir(t, root, "guarded")

	fn := initialFn("guarded", dir)
	b := &fakeBuilder{}
	r, reg, st := newTestStateReconciler(t, root, b, []*runner.PreparedApp{fn}, nil)

	fencingToken := recordSuccess(t, st, "guarded", "img-old", "fp-old", time.Now(), fn.App())
	r.SeedFencingToken("guarded", fencingToken)

	writeInvalidTemplate(t, dir, invalidTemplateA)
	r.reconcileApp("guarded")

	first, ok := st.GetApp("guarded")
	if !ok {
		t.Fatal("invalid template must keep the row")
	}
	if first.Status != state.StatusDegraded || first.InvalidSource != invalidIdentity(invalidTemplateA) {
		t.Fatalf("state = %+v, want degraded with the invalid identity", first)
	}
	if first.Image != "img-old" || first.Fingerprint != "fp-old" {
		t.Fatalf("active generation = %q/%q, want preserved", first.Image, first.Fingerprint)
	}
	tokenAfterFirst := persistedObservation(t, st, "guarded").FencingToken
	if tokenAfterFirst <= fencingToken {
		t.Fatalf("invalid transition token = %d, want it to advance past %d", tokenAfterFirst, fencingToken)
	}

	r.reconcileApp("guarded") // exact same bytes

	second, ok := st.GetApp("guarded")
	if !ok {
		t.Fatal("repeat must keep the row")
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("repeat changed the row:\n before: %+v\n  after: %+v", first, second)
	}
	tokenAfterSecond := persistedObservation(t, st, "guarded").FencingToken
	if tokenAfterSecond != tokenAfterFirst {
		t.Fatalf("repeat token = %d, want unchanged %d", tokenAfterSecond, tokenAfterFirst)
	}
	if got := localFencingToken(t, r, "guarded"); got != tokenAfterFirst {
		t.Fatalf("local token = %d, want the unchanged %d", got, tokenAfterFirst)
	}
	if pf := reg.GetByName("guarded"); pf == nil || pf.Prepared() == nil {
		t.Fatal("the previously active runtime must keep serving after an unchanged invalid scan")
	}
	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0", b.prepares())
	}
}

// TestReconcileInvalidSourceObservationReadFailureFailsClosed pins that a
// failed pre-read observation is not an absent row: the reconciler still keeps
// the active runtime serving but does not write an invalid state view without
// concurrency authority.
func TestReconcileInvalidSourceObservationReadFailureFailsClosed(t *testing.T) {
	dsn := testutil.NewStateDSN(t)
	st := testutil.OpenState(t, dsn)
	root := t.TempDir()
	dir := writeFnDir(t, root, "guarded")
	fn := initialFn("guarded", dir)

	b := &fakeBuilder{}
	r, reg := newTestReconciler(t, root, b, []*runner.PreparedApp{fn}, func(cfg *Config) {
		cfg.State = st
	})
	fencingToken := recordSuccess(t, st, "guarded", "img-old", "fp-old", time.Now(), fn.App())
	r.SeedFencingToken("guarded", fencingToken)
	writeInvalidTemplate(t, dir, invalidTemplateA)

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("raw open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `ALTER TABLE apps RENAME TO apps_unreadable`); err != nil {
		t.Fatalf("make apps unreadable: %v", err)
	}
	r.reconcileApp("guarded")
	if _, err := db.ExecContext(ctx, `ALTER TABLE apps_unreadable RENAME TO apps`); err != nil {
		t.Fatalf("restore apps table: %v", err)
	}

	if got := localFencingToken(t, r, "guarded"); got != 0 {
		t.Fatalf("local token = %d, want cleared when the observation is unavailable", got)
	}
	if pf := reg.GetByName("guarded"); pf == nil || pf.Prepared() == nil {
		t.Fatal("a failed observation must leave the active runtime serving")
	}
	detail, ok := st.GetApp("guarded")
	if !ok {
		t.Fatal("expected the previously seeded row to survive")
	}
	if detail.Status != state.StatusReady || detail.InvalidSource != "" ||
		detail.Image != "img-old" {
		t.Fatalf("row = %+v, want the prior ready generation untouched", detail)
	}
	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0", b.prepares())
	}
}

// TestReconcileInvalidSourceTemplateDeletionRemovesRow pins that persisted
// invalid identity never outlives its definition: once template.yaml is deleted,
// the app is a removal (not an invalid desired state) and its row and local
// transition token disappear.
func TestReconcileInvalidSourceTemplateDeletionRemovesRow(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "removed-after-invalid")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	writeInvalidTemplate(t, dir, invalidTemplateA)

	var removed []string
	b := &fakeBuilder{}
	r, reg, st := newTestStateReconciler(t, root, b, nil, func(cfg *Config, _ *state.State) {
		cfg.RemoveServices = func(name string, _ func()) {
			removed = append(removed, name)
		}
	})

	r.reconcileApp("removed-after-invalid")
	if _, ok := st.GetApp("removed-after-invalid"); !ok {
		t.Fatal("precondition: invalid row must exist")
	}
	if localFencingToken(t, r, "removed-after-invalid") <= 0 {
		t.Fatal("precondition: invalid transition must hold a local token")
	}

	if err := os.Remove(filepath.Join(dir, "template.yaml")); err != nil {
		t.Fatalf("remove template: %v", err)
	}
	r.reconcileApp("removed-after-invalid")

	if _, ok := st.GetApp("removed-after-invalid"); ok {
		t.Fatal("deleting template.yaml must remove the invalid row, not retain it")
	}
	if reg.GetByName("removed-after-invalid") != nil {
		t.Fatal("deleted template must not leave a registry entry")
	}
	if got := localFencingToken(t, r, "removed-after-invalid"); got != 0 {
		t.Fatalf("local token = %d, want cleared on removal", got)
	}
	if len(removed) != 1 || removed[0] != "removed-after-invalid" {
		t.Fatalf("RemoveApp calls = %v, want one removal", removed)
	}
}
