//go:build integration

package reconciler_test

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/source"
	"relay/internal/state"
)

func persistedObservation(t *testing.T, st *state.State, name string) state.AppObservation {
	t.Helper()
	observation, err := st.ObserveApp(context.Background(), name)
	if err != nil {
		t.Fatalf("ObserveApp(%q): %v", name, err)
	}
	return observation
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

// TestReconcileInvalidSourceChangedBytesAdvanceTransition pins that different
// invalid bytes are a new transition: the state token advances and the recorded
// identity/diagnostic are replaced while the active generation still serves.
func TestReconcileInvalidSourceChangedBytesAdvanceTransition(t *testing.T) {
	root := t.TempDir()
	dir := writeFnDir(t, root, "changing-bad")

	fn := initialFn("changing-bad", dir)
	b := &fakeBuilder{}
	f := newFixture(t, root, b, []*runner.PreparedApp{fn}, nil)
	fencingToken := recordSuccess(t, f.st, "changing-bad", "img-old", "fp-old", time.Now(), fn.App())
	f.r.SeedFencingToken("changing-bad", fencingToken)

	writeInvalidTemplate(t, dir, invalidTemplateA)
	f.start(t)
	f.fence(t, "changing-bad")
	firstToken := persistedObservation(t, f.st, "changing-bad").FencingToken
	first, _ := f.st.GetApp("changing-bad")

	writeInvalidTemplate(t, dir, invalidTemplateB)
	f.fence(t, "changing-bad")

	secondToken := persistedObservation(t, f.st, "changing-bad").FencingToken
	if secondToken <= firstToken {
		t.Fatalf("changed-bytes token = %d, want it to advance past %d", secondToken, firstToken)
	}
	second, ok := f.st.GetApp("changing-bad")
	if !ok {
		t.Fatal("expected row")
	}
	if want := invalidIdentity(invalidTemplateB); second.InvalidSource != want {
		t.Fatalf("invalid_source = %q, want changed identity %q", second.InvalidSource, want)
	}
	if second.LastError == first.LastError {
		t.Fatal("changed invalid bytes must record their new diagnostic")
	}
	if second.Image != "img-old" || second.Fingerprint != "fp-old" {
		t.Fatalf("active generation = %q/%q, want preserved", second.Image, second.Fingerprint)
	}
}

// invalidIdentity is the deterministic content identity the reconciler must
// persist for these exact bytes.
func invalidIdentity(data string) string {
	return app.TemplateIdentity([]byte(data))
}

// TestReconcileInvalidSourceValidCorrectionClearsIdentity pins recovery through
// the live rebuild path: a valid correction clears the invalid identity and a
// successful build replaces the degraded view with ready.
func TestReconcileInvalidSourceValidCorrectionClearsIdentity(t *testing.T) {
	root := t.TempDir()
	dir := writeFnDir(t, root, "recovers")

	fn := initialFn("recovers", dir)
	b := &fakeBuilder{}
	f := newFixture(t, root, b, []*runner.PreparedApp{fn}, nil)
	fencingToken := recordSuccess(t, f.st, "recovers", "img-v1", "fp-v1", time.Now(), fn.App())
	f.r.SeedFencingToken("recovers", fencingToken)

	writeInvalidTemplate(t, dir, invalidTemplateA)
	f.start(t)
	f.fence(t, "recovers")
	invalidToken := persistedObservation(t, f.st, "recovers").FencingToken
	if got, _ := f.st.GetApp("recovers"); got.InvalidSource == "" {
		t.Fatal("precondition: invalid identity must be recorded")
	}

	writeFnDir(t, root, "recovers") // restore a valid template and source
	f.fence(t, "recovers")

	recovered, ok := f.st.GetApp("recovers")
	if !ok {
		t.Fatal("expected row after recovery")
	}
	if recovered.Status != state.StatusReady {
		t.Fatalf("status = %q, want ready after a valid successful correction", recovered.Status)
	}
	if recovered.InvalidSource != "" {
		t.Fatalf("invalid_source = %q, want cleared by a valid correction", recovered.InvalidSource)
	}
	if recovered.LastError != "" || recovered.LastReconcileStatus != state.ReconcileSuccess {
		t.Fatalf("outcome = %q/%q, want success with no error", recovered.LastReconcileStatus, recovered.LastError)
	}
	if recovered.Image != "img-recovers" {
		t.Fatalf("image = %q, want the newly prepared img-recovers", recovered.Image)
	}
	if recoveredToken := persistedObservation(t, f.st, "recovers").FencingToken; recoveredToken <= invalidToken {
		t.Fatalf("recovery token = %d, want it to advance past the invalid %d", recoveredToken, invalidToken)
	}
	if b.prepares() != 1 {
		t.Fatalf("prepares = %d, want exactly the recovery build", b.prepares())
	}
}

// TestReconcileInvalidSourceFingerprintFailureClearsIdentityAndRetries pins the
// operational-failure boundary on the live path: a fingerprint failure carries no
// invalid identity, clears the prior one so the app stays retryable, and a later
// successful fingerprint recovers without any edit to the template. The
// overridden Config.Fingerprint seam disables the probe fence's default path,
// so each step drives with an explicit enqueue and awaits its persisted write
// (the branch's last state effect) as the barrier. The seam toggle is atomic
// because the pump goroutine reads it.
func TestReconcileInvalidSourceFingerprintFailureClearsIdentityAndRetries(t *testing.T) {
	root := t.TempDir()
	dir := writeFnDir(t, root, "retryable")

	fn := initialFn("retryable", dir)
	b := &fakeBuilder{}
	var failFingerprint atomic.Bool
	f := newFixture(t, root, b, []*runner.PreparedApp{fn}, func(cfg *reconciler.Config, _ *state.State) {
		cfg.Fingerprint = func(dir string, tmpl *app.Template) (*source.Selection, string, error) {
			if failFingerprint.Load() {
				return nil, "", errBoom
			}
			return app.SelectAndFingerprintApp(dir, tmpl)
		}
	})
	fencingToken := recordSuccess(t, f.st, "retryable", "img-old", "fp-old", time.Now(), fn.App())
	f.r.SeedFencingToken("retryable", fencingToken)

	writeInvalidTemplate(t, dir, invalidTemplateA)
	f.start(t)
	f.r.Enqueue("retryable")
	f.awaitState(t, "invalid transition recorded", "retryable",
		func(d state.Detail) bool { return d.InvalidSource != "" })
	invalidToken := persistedObservation(t, f.st, "retryable").FencingToken

	// Valid bytes now, but the identity resolver fails operationally.
	writeFnDir(t, root, "retryable")
	failFingerprint.Store(true)
	f.r.Enqueue("retryable")
	failed := f.awaitState(t, "fingerprint failure outcome", "retryable",
		func(d state.Detail) bool {
			return d.LastReconcileStatus == state.ReconcileFailed && d.InvalidSource == ""
		})

	if failed.Status != state.StatusDegraded {
		t.Fatalf("state = %q/%q, want degraded/failed", failed.Status, failed.LastReconcileStatus)
	}
	if failed.Image != "img-old" {
		t.Fatalf("image = %q, want the active generation retained", failed.Image)
	}
	failedToken := persistedObservation(t, f.st, "retryable").FencingToken
	if failedToken <= invalidToken {
		t.Fatalf("fingerprint failure token = %d, want it to advance past %d", failedToken, invalidToken)
	}
	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0 on a fingerprint failure", b.prepares())
	}

	// The transient failure clears: the next pass retries and recovers with no
	// template edit.
	failFingerprint.Store(false)
	f.r.Enqueue("retryable")
	recovered := f.awaitState(t, "retry recovery", "retryable",
		func(d state.Detail) bool { return d.Status == state.StatusReady })

	if recovered.InvalidSource != "" || recovered.LastError != "" {
		t.Fatalf("recovered state = %+v, want ready with no invalid identity/error", recovered)
	}
	if b.prepares() != 1 {
		t.Fatalf("prepares = %d, want the retry build", b.prepares())
	}
}

// TestReconcileInvalidSourceReadFailureClearsIdentityAndRetries pins the
// transient-read branch: an unreadable template carries no identity, clears the
// previously persisted identity, keeps the active runtime, and retries once the
// file becomes readable again.
func TestReconcileInvalidSourceReadFailureClearsIdentityAndRetries(t *testing.T) {
	root := t.TempDir()
	dir := writeFnDir(t, root, "flaky")

	fn := initialFn("flaky", dir)
	b := &fakeBuilder{}
	f := newFixture(t, root, b, []*runner.PreparedApp{fn}, nil)
	fencingToken := recordSuccess(t, f.st, "flaky", "img-old", "fp-old", time.Now(), fn.App())
	f.r.SeedFencingToken("flaky", fencingToken)

	writeInvalidTemplate(t, dir, invalidTemplateA)
	f.start(t)
	f.fence(t, "flaky")
	invalidToken := persistedObservation(t, f.st, "flaky").FencingToken

	// The template path is still present (so this is not a removal) but cannot be
	// read: replace the file with a directory of the same name.
	templatePath := filepath.Join(dir, "template.yaml")
	if err := os.Remove(templatePath); err != nil {
		t.Fatalf("remove template: %v", err)
	}
	if err := os.Mkdir(templatePath, 0o755); err != nil {
		t.Fatalf("mkdir template path: %v", err)
	}
	f.fence(t, "flaky")

	failed := f.awaitState(t, "read failure outcome", "flaky",
		func(d state.Detail) bool {
			return d.LastReconcileStatus == state.ReconcileFailed &&
				d.InvalidSource == ""
		})
	if failed.InvalidSource != "" {
		t.Fatalf("invalid_source = %q, want cleared by an operational read failure", failed.InvalidSource)
	}
	if failed.Status != state.StatusDegraded || failed.Image != "img-old" {
		t.Fatalf("state = %q/%q, want degraded with the active generation retained", failed.Status, failed.Image)
	}
	if failed.LastError == "" {
		t.Fatal("outcome must carry the read diagnostic")
	}
	failedToken := persistedObservation(t, f.st, "flaky").FencingToken
	if failedToken <= invalidToken {
		t.Fatalf("read failure token = %d, want it to advance past %d", failedToken, invalidToken)
	}
	if pf := f.reg.GetByName("flaky"); pf == nil || pf.Prepared() == nil {
		t.Fatal("a read failure must leave the active runtime serving")
	}
	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0 on a read failure", b.prepares())
	}

	if err := os.Remove(templatePath); err != nil {
		t.Fatalf("remove template dir: %v", err)
	}
	writeFnDir(t, root, "flaky")
	f.fence(t, "flaky")
	recovered := f.awaitState(t, "retry recovery", "flaky",
		func(d state.Detail) bool { return d.Status == state.StatusReady })

	if recovered.InvalidSource != "" || recovered.LastError != "" {
		t.Fatalf("recovered state = %+v, want ready with no invalid identity/error", recovered)
	}
	if b.prepares() != 1 {
		t.Fatalf("prepares = %d, want the retry build", b.prepares())
	}
}

// TestReconcileUnreadableAppDirRetainsActiveAndRetries pins the operational
// failure boundary of the live read with REAL permission bits (chmod, the
// portable way to induce a genuine filesystem error): a present app directory
// the process cannot search is an ambiguous observation — the active generation
// is retained, no deterministic identity is claimed, no build runs, and the
// read is retryable (a later readable pass rebuilds the same bytes and replaces
// the failure view without any edit).
func TestReconcileUnreadableAppDirRetainsActiveAndRetries(t *testing.T) {
	skipWithoutPosixPermissions(t)

	root := t.TempDir()
	dir := writeFnDir(t, root, "locked")

	fn := initialFn("locked", dir)
	b := &fakeBuilder{}
	f := newFixture(t, root, b, []*runner.PreparedApp{fn}, nil)
	fencingToken := recordSuccess(t, f.st, "locked", "img-old", "fp-old", time.Now(), fn.App())
	f.r.SeedFencingToken("locked", fencingToken)

	if err := os.Chmod(dir, 0o000); err != nil {
		t.Fatalf("chmod app dir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	f.start(t)
	f.r.Enqueue("locked")
	detail := f.awaitState(t, "flaky read outcome", "locked",
		func(d state.Detail) bool {
			return d.LastReconcileStatus == state.ReconcileFailed
		})

	if detail.Status != state.StatusDegraded || detail.InvalidSource != "" {
		t.Fatalf("state = %+v, want degraded with NO invalid identity (operational)", detail)
	}
	if detail.Image != "img-old" || detail.Fingerprint != "fp-old" {
		t.Fatalf("active generation = %q/%q, want preserved", detail.Image, detail.Fingerprint)
	}
	if pf := f.reg.GetByName("locked"); pf == nil || pf.Prepared() == nil {
		t.Fatal("a flaky read must leave the active runtime serving")
	}
	if b.prepares() != 0 {
		t.Fatalf("prepares = %d, want 0 on an unreadable app dir", b.prepares())
	}

	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("restore app dir: %v", err)
	}
	f.fence(t, "locked")
	recovered := f.awaitState(t, "read recovery", "locked",
		func(d state.Detail) bool { return d.Status == state.StatusReady })

	if recovered.InvalidSource != "" || recovered.LastError != "" {
		t.Fatalf("recovered state = %+v, want ready with no error", recovered)
	}
	if b.prepares() != 1 {
		t.Fatalf("prepares = %d, want the recovery build", b.prepares())
	}
}
