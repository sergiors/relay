//go:build integration

// Docker-backed runtime image-pin coverage: a REAL build from a pinned
// multi-platform index reference. The pin digest comes from daemon-local image
// metadata with Docker's DistributionInspect as the registry-side fallback.
// The tests observe the pinned identity through Prepared fields, image labels,
// platform, and behavioral reuse; the exact tag-folding algorithm remains
// covered by the package-local unit tests.
package runtime_test

import (
	"context"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/testutil"
)

// pinnedIndexDigest resolves the multi-platform index digest the test pins for
// baseRef, preferring the local image descriptor and falling back to the
// daemon's distribution inspect.
func pinnedIndexDigest(
	t *testing.T, ctx context.Context, cl *client.Client, baseRef string,
) string {
	t.Helper()
	if insp, err := cl.ImageInspect(ctx, baseRef); err == nil &&
		insp.Descriptor != nil && insp.Descriptor.Digest != "" {
		if mediaType := string(insp.Descriptor.MediaType); mediaType != "" &&
			!isIndexMediaType(mediaType) {
			t.Fatalf("local descriptor of %s is %q rather than an image index",
				baseRef, mediaType)
		}
		return string(insp.Descriptor.Digest)
	}
	dist, err := cl.DistributionInspect(ctx, baseRef,
		client.DistributionInspectOptions{})
	if err != nil {
		t.Fatalf("resolve the pinned index digest for %s: %v", baseRef, err)
	}
	return string(dist.Descriptor.Digest)
}

// assertPinnedImageLabels asserts the provenance + ownership labels of a
// managed image built under a pin.
func assertPinnedImageLabels(
	t *testing.T, labels map[string]string,
	runtimeName, sourceImage, digest, platform string,
) {
	t.Helper()
	if labels[labelProvenanceRuntime] != runtimeName {
		t.Errorf("relay.provenance.runtime = %q, want %q",
			labels[labelProvenanceRuntime], runtimeName)
	}
	if labels[labelProvenanceSourceImage] != sourceImage {
		t.Errorf("relay.provenance.source_image = %q, want the configured ref %q",
			labels[labelProvenanceSourceImage], sourceImage)
	}
	if labels[labelProvenanceDigest] != digest {
		t.Errorf("relay.provenance.digest = %q, want the selected index digest %q",
			labels[labelProvenanceDigest], digest)
	}
	if labels[labelProvenancePlatform] != platform {
		t.Errorf("relay.provenance.platform = %q, want the explicit target %q",
			labels[labelProvenancePlatform], platform)
	}
}

func pinnedNodeApp(t *testing.T, name string) (string, app.App) {
	t.Helper()
	dir := t.TempDir()
	fn := newAppFromTemplate(t, name, dir, `
runtime: nodejs24.x
events:
  - handler: index.handler
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "index.js",
		"export function handler(event, context) { return 1; }\n")
	return dir, fn
}

func pinnedPythonApp(t *testing.T, name string, withDeps bool) app.App {
	t.Helper()
	dir := t.TempDir()
	fn := newAppFromTemplate(t, name, dir, `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "handler.py", "def run(event, context):\n    print('ok')\n")
	if withDeps {
		writeFile(t, dir, "requirements.txt", "six==1.16.0\n")
	}
	return fn
}

// TestIntegrationPinnedAppBuildUsesPinnedIndexRefAndPlatform proves a pinned
// no-dependency app builds a REAL image FROM the pinned index reference: the
// build succeeds, the image inspects with the explicit target platform, its
// labels carry the provenance plus the untouched ownership classification, and
// the pinned tag is behaviorally distinct from the unpinned source tag.
func TestIntegrationPinnedAppBuildUsesPinnedIndexRefAndPlatform(t *testing.T) {
	cl := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	t.Cleanup(cleanupImagePrefixes(cl, "relay-app-pin-no-deps-e2e:"))

	digest := pinnedIndexDigest(t, ctx, cl, "node:24-alpine")
	pin := RuntimeImageSelection{
		RuntimeID: "nodejs24.x", SourceImage: "node:24-alpine", Digest: digest,
	}

	dir, fn := pinnedNodeApp(t, "pin-no-deps-e2e")
	mgr, _ := newManagerWithOptions(t,
		WithRuntimeImageSelections([]RuntimeImageSelection{pin}))
	prepared, err := mgr.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("pinned prepare: %v", err)
	}

	sourceFP, err := app.Fingerprint(dir)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	if prepared.Fingerprint != sourceFP {
		t.Fatalf("Prepared.Fingerprint = %q, want the source-only %q",
			prepared.Fingerprint, sourceFP)
	}

	// The pinned identity is behaviorally distinct from the plain source tag
	// and stable across repeated preparation.
	unpinnedRef := ImageRef(fn.Name, sourceFP)
	if prepared.Image == unpinnedRef {
		t.Fatalf("pinned Prepared.Image = %q, want a pin-folded reference distinct from %q",
			prepared.Image, unpinnedRef)
	}
	again, err := mgr.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("re-prepare under the same pin: %v", err)
	}
	if again.Image != prepared.Image {
		t.Errorf("re-prepare image = %q, want the stable pinned %q",
			again.Image, prepared.Image)
	}

	// A manager without the pin resolves the plain source tag.
	unpinnedMgr, _ := newManagerWithOptions(t)
	unpinnedPrepared, err := unpinnedMgr.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("unpinned prepare: %v", err)
	}
	if unpinnedPrepared.Image != unpinnedRef {
		t.Errorf("unpinned image = %q, want %q",
			unpinnedPrepared.Image, unpinnedRef)
	}

	insp, err := cl.ImageInspect(ctx, prepared.Image)
	if err != nil {
		t.Fatalf("inspect the pinned-built image: %v", err)
	}
	assertBuiltPlatform(t, insp.Os, insp.Architecture)
	if insp.Config == nil || insp.Config.Labels == nil {
		t.Fatalf("pinned-built image %s carries no config labels", prepared.Image)
	}
	labels := insp.Config.Labels
	if labels[labelType] != "app" || labels[labelApp] != fn.Name {
		t.Fatalf("ownership labels changed under a pin: type=%q app=%q",
			labels[labelType], labels[labelApp])
	}
	if labels[labelFingerprint] != sourceFP {
		t.Errorf("relay.fingerprint = %q, want the source fingerprint %q",
			labels[labelFingerprint], sourceFP)
	}
	if labels[labelBootstrap] == "" {
		t.Errorf("relay.bootstrap = %q, want the bootstrap identity to survive the pin",
			labels[labelBootstrap])
	}
	assertPinnedImageLabels(t, labels, "nodejs24.x", "node:24-alpine", digest,
		runtimePlatformLabel())
}

// TestIntegrationPinnedDependencyBuildUsesPinnedIndexRefAndSharesLayer proves a
// pinned dependency-bearing app builds its relay-dep-* layer FROM the pinned
// index reference, the layer is content-addressed and shared across identical
// manifests under the same pin (reused by ID), and the pin changes the layer
// identity versus an unpinned manager.
func TestIntegrationPinnedDependencyBuildUsesPinnedIndexRefAndSharesLayer(t *testing.T) {
	cl := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	t.Cleanup(cleanupImagePrefixes(cl,
		"relay-app-pin-deps-e2e:", "relay-app-pin-deps-second:"))

	digest := pinnedIndexDigest(t, ctx, cl, "python:3.14-slim")
	pin := RuntimeImageSelection{
		RuntimeID: "python3.14", SourceImage: "python:3.14-slim", Digest: digest,
	}

	fn := pinnedPythonApp(t, "pin-deps-e2e", true)
	mgr, err := newCoordinatedRealManager(t, testutil.DiscardLogger(), nil,
		WithRuntimeImageSelections([]RuntimeImageSelection{pin}))
	if err != nil {
		t.Fatalf("new pinned manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	prepared, err := mgr.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("pinned prepare: %v", err)
	}

	pinnedDep := prepared.Dependency
	if pinnedDep == "" {
		t.Fatal("pinned dependency-bearing prepare produced no dependency layer")
	}
	depInsp, err := cl.ImageInspect(ctx, pinnedDep)
	if err != nil {
		t.Fatalf("inspect the pinned dependency layer %s: %v", pinnedDep, err)
	}
	assertBuiltPlatform(t, depInsp.Os, depInsp.Architecture)
	if depInsp.Config == nil || depInsp.Config.Labels == nil {
		t.Fatalf("pinned dependency layer %s carries no config labels", pinnedDep)
	}
	depLabels := depInsp.Config.Labels
	if depLabels[labelType] != "dependency" ||
		depLabels[labelRuntime] != "python3.14" {
		t.Fatalf("dependency ownership labels changed under a pin: type=%q runtime=%q",
			depLabels[labelType], depLabels[labelRuntime])
	}
	assertPinnedImageLabels(t, depLabels, "python3.14", "python:3.14-slim",
		digest, runtimePlatformLabel())

	appInsp, err := cl.ImageInspect(ctx, prepared.Image)
	if err != nil {
		t.Fatalf("inspect the pinned-built app image: %v", err)
	}
	assertBuiltPlatform(t, appInsp.Os, appInsp.Architecture)
	if appInsp.Config == nil || appInsp.Config.Labels == nil {
		t.Fatalf("pinned-built app image %s carries no config labels",
			prepared.Image)
	}
	appLabels := appInsp.Config.Labels
	if appLabels[labelType] != "app" || appLabels[labelApp] != fn.Name {
		t.Fatalf("app ownership labels changed under a pin: type=%q app=%q",
			appLabels[labelType], appLabels[labelApp])
	}
	if appLabels[labelDependency] != pinnedDep {
		t.Errorf("app relay.dependency = %q, want the pinned layer %q",
			appLabels[labelDependency], pinnedDep)
	}
	assertPinnedImageLabels(t, appLabels, "python3.14", "python:3.14-slim",
		digest, runtimePlatformLabel())

	// A second app with identical manifests under the same pin resolves the
	// SAME layer and reuses it (no rebuild).
	firstDepID := depInsp.ID
	fn2 := pinnedPythonApp(t, "pin-deps-second", true)
	mgr2, err := newCoordinatedRealManager(t, testutil.DiscardLogger(), nil,
		WithRuntimeImageSelections([]RuntimeImageSelection{pin}))
	if err != nil {
		t.Fatalf("new second pinned manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr2.Close() })
	prepared2, err := mgr2.Prepare(ctx, fn2)
	if err != nil {
		t.Fatalf("second pinned prepare: %v", err)
	}
	if prepared2.Dependency != pinnedDep {
		t.Fatalf("second Prepared.Dependency = %q, want the shared %q",
			prepared2.Dependency, pinnedDep)
	}
	reinsp, err := cl.ImageInspect(ctx, pinnedDep)
	if err != nil {
		t.Fatalf("re-inspect the pinned dependency layer: %v", err)
	}
	if reinsp.ID != firstDepID {
		t.Errorf("the pinned layer was rebuilt instead of reused (before %s after %s)",
			firstDepID, reinsp.ID)
	}

	// The pin participates in the layer identity: an unpinned manager over the
	// same manifests resolves a DIFFERENT dependency reference.
	unpinnedMgr, err := newCoordinatedRealManager(
		t, testutil.DiscardLogger(), nil)
	if err != nil {
		t.Fatalf("new unpinned manager: %v", err)
	}
	t.Cleanup(func() { _ = unpinnedMgr.Close() })
	unpinnedPrepared, err := unpinnedMgr.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("unpinned prepare: %v", err)
	}
	if unpinnedPrepared.Dependency == pinnedDep {
		t.Fatalf("unpinned prepare reused the pinned layer %q; the pin must "+
			"change the dependency identity", pinnedDep)
	}
	if !imageExistsInDaemon(cl, ctx, unpinnedPrepared.Dependency) {
		t.Fatalf("unpinned dependency image %q must exist",
			unpinnedPrepared.Dependency)
	}
}
