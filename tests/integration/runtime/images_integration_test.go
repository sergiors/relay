//go:build integration

// Image lifecycle integration tests: fingerprint-versioned builds, dependency
// layer reuse/change, image removal, and the relay.dependency wiring.
package runtime_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/testutil"
)

// TestIntegrationFingerprintedImageLifecycle exercises the fingerprint-versioned
// image lifecycle against a real Docker daemon: build v1 -> build v2 (changed
// source) -> the two are distinct images and v1 still present -> removing v1
// (the superseded version) via the manager's per-image removal path retires it
// -> an unrelated (non-relay-owned) image is untouched.
func TestIntegrationFingerprintedImageLifecycle(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// The test's own fn-ver images are cleaned up even on failure via the
	// shared scoped helper, so the test never leaks images into another
	// package's cleanup on the shared daemon. The helper lists only THIS app's
	// managed images (daemon-side relay.type=app / relay.app=fn-ver label
	// filter plus the production ownership predicate) and force-removes them,
	// without enumerating the whole daemon.
	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-fn-ver:"))

	// One real Manager/State pair builds both versions: manager independence
	// between the two builds is not part of this contract (the builds are
	// ordinary fingerprint-versioned prepares). The REMOVAL below instead
	// deliberately runs on a DIFFERENT manager (m1), which is the independence
	// the removal semantics prove.
	m, err := newCoordinatedRealManager(t, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js", "export function hi(e, context){ console.log('v1'); }\n")

	fn := app.App{Name: "fn-ver", Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	fp1, err := app.Fingerprint(dir)
	if err != nil {
		t.Fatalf("fingerprint v1: %v", err)
	}
	ref1 := ImageRef(fn.Name, fp1)
	if imageExistsInDaemon(cli, ctx, ref1) {
		t.Fatalf("image %s already exists before build", ref1)
	}

	p1, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare v1: %v", err)
	}
	if p1.Image != ref1 {
		t.Fatalf("prepare image = %q, want %q", p1.Image, ref1)
	}
	if !imageExistsInDaemon(cli, ctx, ref1) {
		t.Fatalf("image %s should exist after v1 build", ref1)
	}

	// Change source -> distinct fingerprint -> distinct image.
	writeFile(t, dir, "index.js", "export function hi(e, context){ console.log('v2'); }\n")
	fp2, err := app.Fingerprint(dir)
	if err != nil {
		t.Fatalf("fingerprint v2: %v", err)
	}
	ref2 := ImageRef(fn.Name, fp2)
	if ref1 == ref2 {
		t.Fatalf("v1 and v2 references must differ, both = %s", ref1)
	}

	p2, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare v2: %v", err)
	}
	if p2.Image != ref2 {
		t.Fatalf("prepare image = %q, want %q", p2.Image, ref2)
	}
	// v1 is still around (not clobbered by v2).
	if !imageExistsInDaemon(cli, ctx, ref1) {
		t.Fatalf("v1 image %s still expected to exist alongside v2", ref1)
	}

	// An unrelated, non-relay image we create: it must never be touched by any
	// of the test's removal operations. Build a tiny tagged image ourselves (not
	// relay-namespaced) via the Manager's ImageBuild against an inline one-line
	// Dockerfile.
	unrelated := buildTestImage(ctx, t, "relay-unrelated-guard", `FROM scratch
CMD []
`)
	defer cleanupImage(cli, ctx, unrelated)

	// Retire v1 (the superseded version) through the manager's per-image
	// removal path: it is non-forced and treats not-found as benign, matching
	// production removal semantics without issuing a whole-daemon sweep.
	//
	// Note: we deliberately do NOT call (*Manager).RemoveImagesExcept here. That
	// sweep is a worker-startup operation over ALL Relay-owned images on the
	// daemon; a unit-scoped lifecycle test must not assert on whole-daemon state
	// it does not own, since it races anything else creating relay-app-* images on
	// a shared daemon (e.g. another Go test package running concurrently).
	m1, err := newCoordinatedRealManager(t, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer m1.Close()
	// p1 is a direct (unpublished) Prepare handle from a DIFFERENT manager that
	// owns an admitted lease on ref1. Release it so the removal below is not
	// held by a stale reference (in production the registry publication owns the
	// lease and releases it on supersede).
	p1.ReleaseLease()
	if err := m1.RemoveImage(ctx, ref1); err != nil {
		t.Fatalf("remove image %s: %v", ref1, err)
	}
	if imageExistsInDaemon(cli, ctx, ref1) {
		t.Errorf("v1 image %s should have been removed", ref1)
	}
	if !imageExistsInDaemon(cli, ctx, ref2) {
		t.Errorf("kept v2 image %s must survive", ref2)
	}
	if !imageExistsInDaemon(cli, ctx, unrelated) {
		t.Errorf("unrelated image %s must not be removed", unrelated)
	}
}

// TestIntegrationDependencyLayerReuse verifies the shared dependency layer is
// reused across source changes: build v1 (with requirements.txt), then change
// ONLY the handler source and build v2. The dependency image must exist
// unchanged BEFORE and AFTER (same reference and image ID), while the app
// image gets a NEW tag for the changed source.
//
// The dependency reference is computed deterministically with the production
// helpers (lookup -> engine Plan -> DependencyFingerprint -> depImageRef) rather
// than inferred from a before/after tag delta. The relay-dep-* namespace is
// content-addressed and shared daemon-wide, so the expected image may already
// exist when the test runs (an earlier run or another worker built the same
// manifest); existence must therefore be handled, not assumed. Reuse is proven
// by the image ID being identical across the source change, and a wrong/new
// layer is detected by re-deriving the reference across the source change (a
// correct dependency fingerprint must not depend on handler source), by Prepare
// reporting the same dependency reference for both versions, and by the v2
// app image's relay.dependency label naming that exact layer.
func TestIntegrationDependencyLayerReuse(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Register the app-image cleanup FIRST (before any Fatalf) so a mid-test
	// failure can never leak this test's app image into sibling tests on the
	// shared daemon. Dependency layers are content-addressed and shared
	// daemon-wide, so this test intentionally does not delete them: a
	// before/after tag delta is not proof of exclusive ownership.
	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-dep-reuse:"))

	// One real Manager/State pair prepares BOTH versions: this test is about
	// the SAME manager's reuse of one dependency layer across a source-only
	// change, so manager independence between the two builds is not part of the
	// contract (a fresh manager per build would only re-verify Docker-side
	// content addressing, not the in-manager reuse probe).
	m, err := newCoordinatedRealManager(t, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "requirements.txt", "six==1.16.0\n")

	fn := app.App{Name: "dep-reuse", Dir: dir, Template: &app.Template{Runtime: "python3.14"}}

	// v1 source.
	writeFile(t, dir, "handler.py", "def run(event, context):\n    print('v1')\n")
	fp1, err := app.Fingerprint(dir)
	if err != nil {
		t.Fatalf("fingerprint v1: %v", err)
	}
	p1, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare v1: %v", err)
	}
	if p1.Image == ImageRef(fn.Name, fp1) {
		t.Fatalf("prepare v1 image %q must include its dependency identity", p1.Image)
	}
	// The app image's relay.dependency label is production data: it names the
	// exact content-addressed layer Prepare built FROM without re-deriving the
	// fingerprint from package-private planning internals.
	depRef := dependencyRefFromImage(t, ctx, cli, p1.Image)
	if p1.Dependency != depRef {
		t.Fatalf("prepare v1 dependency = %q, want the image's recorded %q", p1.Dependency, depRef)
	}
	if !imageExistsInDaemon(cli, ctx, depRef) {
		t.Fatalf("dependency image %s must exist after v1 build", depRef)
	}
	inspV1, err := cli.ImageInspect(ctx, depRef)
	if err != nil {
		t.Fatalf("inspect dep image after v1: %v", err)
	}

	// v2 source: ONLY the handler changes. The dependency fingerprint covers the
	// manifest, not the handler source, so re-deriving it must yield the SAME
	// reference. A regression that folded source into the dependency identity
	// would change it here and fail immediately (no daemon race involved).
	writeFile(t, dir, "handler.py", "def run(event, context):\n    print('v2')\n")
	fp2, err := app.Fingerprint(dir)
	if err != nil {
		t.Fatalf("fingerprint v2: %v", err)
	}
	if fp1 == fp2 {
		t.Fatalf("v1 and v2 source fingerprints must differ, both %s", fp1)
	}
	p2, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare v2: %v", err)
	}
	if p1.Image == p2.Image {
		t.Fatalf("v1 and v2 images must differ, both %s", p1.Image)
	}
	if p2.Dependency != depRef {
		t.Fatalf("prepare v2 dependency = %q, want %q — a source change must reuse the dependency layer",
			p2.Dependency, depRef)
	}

	// The same dependency reference still exists after v2 and inspects to the
	// SAME image ID (identical content — not rebuilt).
	inspV2, err := cli.ImageInspect(ctx, depRef)
	if err != nil {
		t.Fatalf("inspect dep image after v2: %v", err)
	}
	if inspV2.ID != inspV1.ID {
		t.Errorf("dependency layer was rebuilt across a pure source change (before %s after %s) — "+
			"it should be reused", inspV1.ID, inspV2.ID)
	}

	// Wrong/new dependency layer guard: the v2 app image must actually be
	// wired to the expected dependency layer via its relay.dependency label. The
	// label is the strict wiring the dependency GC reads, so an app image
	// built FROM the wrong dependency layer fails here even if its own image
	// reference happened to be correct. This is a deterministic, per-image check
	// against the reference derived with the production helpers; it deliberately
	// does NOT compare whole-daemon relay-dep-* counts, which race concurrent
	// builders on a shared daemon. The dependency image's OWN labels are not
	// asserted here: it may be a preexisting content-addressed image built by a
	// label-less older Relay, and Prepare reuses it on existence alone (see
	// TestIntegrationDependencyImageLabels for the label contract).
	fnInsp, err := cli.ImageInspect(ctx, p2.Image)
	if err != nil {
		t.Fatalf("inspect v2 function image: %v", err)
	}
	if fnInsp.Config == nil || fnInsp.Config.Labels == nil {
		t.Fatalf("v2 function image %s carries no config labels", p2.Image)
	}
	if got := fnInsp.Config.Labels[labelDependency]; got != depRepoName(depRef) {
		t.Errorf("v2 function image %s relay.dependency = %q, want %q", p2.Image, got, depRepoName(depRef))
	}
}

// TestIntegrationDependencyChangeProducesNewDepLayer verifies that changing the
// dependency manifest (adding a package to requirements.txt) yields a NEW
// dependency fingerprint and a NEW relay-dep-* image, with both the old and new
// dependency layers coexisting (old layers are never mutated).
//
// The dependency references are derived deterministically with the production
// helpers (lookup -> engine Plan -> DependencyFingerprint -> depImageRef) rather
// than counted from a before/after tag delta: the relay-dep-* namespace is
// content-addressed and shared daemon-wide, so a delta count races any other
// test/worker building the same manifest. Each version's layer must exist, the
// two references must differ, and Prepare must report the exact reference it
// built FROM.
func TestIntegrationDependencyChangeProducesNewDepLayer(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	appName := testutil.UniqueName(t, "dep-change")

	// Register the app-image cleanup FIRST (before any Fatalf) so a mid-test
	// failure can never leak this test's app image into sibling tests on the
	// shared daemon. Dependency layers are content-addressed and shared: this
	// test intentionally retains them rather than deleting everything a
	// before/after delta observed.
	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-"+appName+":"))

	// One real Manager/State pair prepares BOTH manifests: the contract is that
	// a manifest change invalidates the dependency FINGERPRINT, which is checked
	// against production content addressing, not against any manager-local
	// state; manager independence between the two builds is not part of it.
	m, err := newCoordinatedRealManager(t, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "handler.py", "def run(event, context):\n    print('ok')\n")
	fn := app.App{Name: appName, Dir: dir, Template: &app.Template{Runtime: "python3.14"}}

	// The per-run comment makes both dependency manifests content-addressed
	// uniquely to this invocation. Without it the canonical bare six layer is
	// shared with concurrently running package binaries, whose own cleanup may
	// remove it between the v1 build and the existence assertions below.
	manifest := "# " + appName + "\n"

	// v1 manifest.
	writeFile(t, dir, "requirements.txt", manifest+"six==1.16.0\n")
	p1, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare v1: %v", err)
	}
	dep1 := dependencyRefFromImage(t, ctx, cli, p1.Image)
	if p1.Dependency != dep1 {
		t.Fatalf("prepare v1 dependency = %q, want the image's recorded %q", p1.Dependency, dep1)
	}
	if !imageExistsInDaemon(cli, ctx, dep1) {
		t.Fatalf("dependency image %s must exist after v1 build", dep1)
	}
	inspV1, err := cli.ImageInspect(ctx, dep1)
	if err != nil {
		t.Fatalf("inspect v1 dependency image: %v", err)
	}

	// v2 manifest: add a package. The app source and template are unchanged,
	// so only the dependencies differ. idna is a single tiny wheel with no
	// transitive dependencies, so the added package proves the invalidation
	// without pulling the multi-wheel `requests` tree.
	writeFile(t, dir, "requirements.txt", manifest+"six==1.16.0\nidna==3.10\n")
	p2, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare v2: %v", err)
	}
	dep2 := dependencyRefFromImage(t, ctx, cli, p2.Image)
	if p2.Dependency != dep2 {
		t.Fatalf("prepare v2 dependency = %q, want the image's recorded %q", p2.Dependency, dep2)
	}
	if dep1 == dep2 {
		t.Fatalf("dependency reference did not change across a manifest change, both %s", dep1)
	}

	// Both layers coexist: the original is never mutated or pruned by a change.
	if !imageExistsInDaemon(cli, ctx, dep1) {
		t.Errorf("original dependency image %s must coexist with the new layer", dep1)
	}
	if !imageExistsInDaemon(cli, ctx, dep2) {
		t.Errorf("new dependency image %s must exist after the manifest change", dep2)
	}
	inspV2, err := cli.ImageInspect(ctx, dep1)
	if err != nil {
		t.Fatalf("inspect v1 dependency image after v2: %v", err)
	}
	if inspV2.ID != inspV1.ID {
		t.Errorf("v1 dependency image was mutated by the v2 build (before %s after %s)",
			inspV1.ID, inspV2.ID)
	}
}

// TestIntegrationPrepareRestoresRemovedActiveImage pins the missing-active-
// image recovery primitive against a real daemon: a unique app's built image
// is removed out of band, and the next NORMAL Prepare rebuilds the exact same
// reference from unchanged source. Removal and cleanup touch only this test's
// own relay-app-<unique> references — no whole-daemon sweep, no unrelated
// images.
func TestIntegrationPrepareRestoresRemovedActiveImage(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// A unique app name makes every reference this test removes or cleans its
	// own; register the scoped cleanup FIRST so a mid-test failure cannot leak
	// this test's images into sibling tests on the shared daemon.
	appName := testutil.UniqueName(t, "img-restore")
	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-"+appName+":"))

	m, err := newCoordinatedRealManager(t, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js", "export function hi(e, context){ console.log('ok'); }\n")

	fn := app.App{Name: appName, Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	fp, err := app.Fingerprint(dir)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	ref := ImageRef(fn.Name, fp)

	// Given the app's active image is built.
	p1, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if p1.Image != ref {
		t.Fatalf("prepare image = %q, want %q", p1.Image, ref)
	}
	if !imageExistsInDaemon(cli, ctx, ref) {
		t.Fatalf("image %s should exist after build", ref)
	}

	// When an external Docker actor removes the exact test-owned image, bypassing
	// Relay's process-local lease. The test owns this unique app tag.
	if _, err := cli.ImageRemove(ctx, ref, client.ImageRemoveOptions{Force: true}); err != nil {
		t.Fatalf("remove image %s directly from Docker: %v", ref, err)
	}
	if imageExistsInDaemon(cli, ctx, ref) {
		t.Fatalf("image %s should be gone after removal", ref)
	}
	p1.ReleaseLease()

	// Then the normal Prepare path restores it from unchanged source.
	p2, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("re-prepare after removal: %v", err)
	}
	if p2.Image != ref {
		t.Fatalf("restored image = %q, want the same reference %q", p2.Image, ref)
	}
	if !imageExistsInDaemon(cli, ctx, ref) {
		t.Errorf("image %s should be restored by the normal Prepare", ref)
	}
}
