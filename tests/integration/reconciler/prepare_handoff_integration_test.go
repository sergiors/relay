//go:build integration

package reconciler_test

import (
	"context"
	"path/filepath"
	"testing"

	"relay/internal/app"
	"relay/internal/runtime"
	"relay/internal/source"
)

// selectionSpyBuilder records the fingerprint and selection the reconciler
// hands to the selection-aware Prepare. It implements BOTH Builder and the
// optional selectionPreparer, so it stands in for the runtime Manager and lets a
// test prove the reconciler passes through the identity it already computed.
// Fence-app calls are excluded so exact counts stay scoped to the app under test.
type selectionSpyBuilder struct {
	selectionCalls int
	gotFingerprint string
	gotName        string
	// builtFingerprint, when non-empty, is returned as Prepared.Fingerprint
	// instead of echoing the supplied value. It stands in for the snapshot-derived
	// identity the real Manager returns, so a test can prove the reconciler
	// records and seeds the BUILT identity rather than the pre-build scan.
	builtFingerprint string
}

func (s *selectionSpyBuilder) Prepare(_ context.Context, fn app.App) (*runtime.Prepared, error) {
	return &runtime.Prepared{Name: fn.Name, Image: "img-" + fn.Name}, nil
}

func (s *selectionSpyBuilder) PrepareWithFingerprintAndSelection(
	_ context.Context,
	fn app.App,
	fingerprint string,
	selection *source.Selection,
) (*runtime.Prepared, error) {
	if !isFenceApp(fn.Name) {
		s.selectionCalls++
		s.gotName = fn.Name
		s.gotFingerprint = fingerprint
	}
	built := fingerprint
	if s.builtFingerprint != "" {
		built = s.builtFingerprint
	}
	return &runtime.Prepared{Name: fn.Name, Image: "img-" + fn.Name, Fingerprint: built}, nil
}

func (s *selectionSpyBuilder) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	return runtime.ExecutionResult{}, nil
}

// RefreshRuntimeImageSelections and PublishPrepared complete the fenced seam so
// the spy exercises the same deferred-prepare / fenced-publication pair as the
// production Manager.
func (s *selectionSpyBuilder) RefreshRuntimeImageSelections(context.Context) ([]string, error) {
	return nil, nil
}

func (s *selectionSpyBuilder) PublishPrepared(
	_ context.Context, _ *runtime.Prepared, publish func() error,
) error {
	return publish()
}

// TestReconcileRecordsBuiltIdentityNotPreBuildScan pins the live-reconcile half
// of the startup/live contract: when the builder returns the identity it actually
// built from (which can differ from the pre-build scan if the source mutated
// during the build), the reconciler records THAT identity in state and as its
// skip key. Persisting the stale pre-build scan instead would silently mark the
// mutated tree as current; recording the built value makes the next audit
// compare against what is really baked and rebuild the drift.
func TestReconcileRecordsBuiltIdentityNotPreBuildScan(t *testing.T) {
	root := t.TempDir()
	writeFnDir(t, root, "drift")

	const builtIdentity = "snapshot-built-identity"
	b := &selectionSpyBuilder{builtFingerprint: builtIdentity}
	f := newFixture(t, root, b, nil, nil)

	// Seed a prior successful row so the rebuild is observed as a desired change.
	if _, err := f.st.RecordDiscovered(context.Background(),
		app.App{Name: "drift", Dir: filepath.Join(root, "drift"), Template: mustParse(template)}); err != nil {
		t.Errorf("state write error: %v", err)
	}

	f.start(t)
	f.fence(t, "drift")

	if b.selectionCalls != 1 {
		t.Fatalf("selection-aware Prepare calls = %d, want 1", b.selectionCalls)
	}
	if b.gotFingerprint == builtIdentity {
		t.Fatal("fixture precondition: the reconciler must supply the pre-build scan, not the built identity")
	}
	detail, ok := f.st.GetApp("drift")
	if !ok {
		t.Fatal("expected a drift row")
	}
	if detail.Fingerprint != builtIdentity {
		t.Fatalf("persisted active fingerprint = %q, want the built identity %q (not the pre-build scan %q)",
			detail.Fingerprint, builtIdentity, b.gotFingerprint)
	}
	if detail.DesiredFingerprint != builtIdentity {
		t.Fatalf("desired fingerprint = %q, want the built identity %q", detail.DesiredFingerprint, builtIdentity)
	}

	// Because the live scan differs from the recorded built identity, a second
	// reconcile of the same tree rebuilds again: the drift is continuously
	// re-detected until the tree is restored or the image rebuilds from it. This
	// is the behavior that closes the TOCTOU window (an image is never treated as
	// current for bytes it did not bake).
	f.fence(t, "drift")
	if b.selectionCalls != 2 {
		t.Fatalf("selection-aware Prepare calls after the second reconcile = %d, want 2", b.selectionCalls)
	}
}
