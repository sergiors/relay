//go:build integration

// Cache mount regressions against a real daemon: the scoped build cache ids
// the renderer stamps are STABLE across revisions of the same app (so an
// invalidated dependency install re-runs against the previously populated
// mount), app-scoped (so two apps never read or write each other's caches),
// while the content-addressed dependency image stays shared across apps with
// identical manifests. A uniquely named app always starts with a cache mount
// id no earlier build populated, so the first build doubles as the
// empty-cache correctness case: the install must succeed with nothing cached
// and produce a workload whose runtime imports resolve.
//
// The suite taps the real BuildKit response of every ImageBuild (buildTap) and
// asserts on the vertex stream, so the mount flags observed are the ones the
// daemon actually built with. It requires a Docker daemon reachable via
// client.FromEnv and observes workloads by running the built image directly
// (same contract as source_only_cache_reuse_integration_test.go).
package runtime

import (
	"context"
	"strings"
	"testing"
	"time"

	"relay/internal/testutil"
)

// cacheMountScopedID returns the exact rendered cache mount id for one build
// role of this app: base + app namespace + target arch, exactly what
// renderCommandCacheMounts stamps onto every install RUN.
func cacheMountScopedID(t *testing.T, specName, appName, role string) string {
	t.Helper()
	spec, err := lookup(specName)
	if err != nil {
		t.Fatalf("lookup %s: %v", specName, err)
	}
	return spec.CacheIDBase(role) + "-" + cacheNamespace(appName) + "-" + arch
}

// cacheMountFlag renders the exact RUN flag fragment the trace must carry for
// the given mount id and target.
func cacheMountFlag(id, target, sharing string) string {
	return "--mount=type=cache,id=" + id + ",target=" + target + ",sharing=" + sharing
}

// TestIntegrationCacheMountPersistsAcrossInvalidatedDependencyBuilds pins the
// uv cache mount lifecycle end to end:
//
//   - Given a uniquely named Python app, the first dependency build runs
//     against an empty cache mount (unique namespace) and must succeed,
//     producing a workload that imports the installed dependency.
//   - When the manifest content changes (command unchanged), the dependency
//     fingerprint rotates and the install RUN executes again — against the SAME
//     scoped mount id, demonstrating the mount persists across invalidated
//     builds.
//   - The managed app-image install uses the role-distinct install id of the
//     same app scope.
func TestIntegrationCacheMountPersistsAcrossInvalidatedDependencyBuilds(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	appName := testutil.UniqueName(t, "cache-py")
	t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+appName))

	dir := t.TempDir()
	fn := newAppFromTemplate(t, appName, dir, `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "requirements.txt", "# "+appName+"\nsix==1.16.0\n")
	writeFile(t, dir, "handler.py",
		"import six\n"+
			"\n"+
			"def run(event, context):\n"+
			"    print('six ' + six.__version__)\n")

	depsID := cacheMountScopedID(t, "python3.14", appName, "deps")
	installID := cacheMountScopedID(t, "python3.14", appName, "install")
	depsMount := cacheMountFlag(depsID, "/root/.cache/uv", "shared")
	installMount := cacheMountFlag(installID, "/root/.cache/uv", "shared")

	m, tap := newTappedBuildManager(t)

	// Empty-cache correctness: this namespace was never built before, so the
	// dependency install executes against an empty mount and must succeed.
	first, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("first prepare: %v", err)
	}
	if !strings.HasPrefix(first.Dependency, "relay-dep-") {
		t.Fatalf("dependency = %q, want a relay-dep-* layer", first.Dependency)
	}
	// Content-addressed dependency layers are retained: they may be shared
	// with concurrent package binaries, so this test removes only its own app
	// images (registered above).

	verts := buildVertices(t, tap.snapshots())
	depVertex := findVertex(t, verts, "uv pip install", "-r requirements.txt")
	if !strings.Contains(depVertex.Name, depsMount) {
		t.Errorf("dependency install vertex must carry the app-scoped deps mount %q:\n  %s",
			depsMount, truncateName(depVertex.Name))
	}
	if depVertex.Cached {
		t.Errorf("a uniquely named app must build against an empty (never-cached) mount, "+
			"but the dependency install vertex was cached:\n  %s", truncateName(depVertex.Name))
	}
	installVertex := findVertex(t, verts, "uv pip install", "opentelemetry")
	if !strings.Contains(installVertex.Name, installMount) {
		t.Errorf("managed install vertex must carry the role-distinct install mount %q:\n  %s",
			installMount, truncateName(installVertex.Name))
	}
	if strings.Contains(installVertex.Name, depsMount) {
		t.Errorf("managed install vertex mixes in the dependency-role mount id:\n  %s",
			truncateName(installVertex.Name))
	}
	if depsID == installID {
		t.Fatalf("deps and install roles share the scoped id %q", depsID)
	}

	out := runWorkloadProbe(t, ctx, first.Image, []string{
		"python", "-c", "import six; print('six ' + six.__version__)",
	})
	if !strings.Contains(out, "six 1.16.0") {
		t.Fatalf("empty-cache build workload output = %q, want the installed six import", out)
	}

	// When: manifest content changes while the install command stays identical,
	// the dependency fingerprint rotates and the install runs again — against
	// the same persisted mount id.
	writeFile(t, dir, "requirements.txt", "# "+appName+"-edit\nsix==1.16.0\n")
	tap.reset()

	second, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("second prepare: %v", err)
	}
	if second.Dependency == first.Dependency {
		t.Fatalf("dependency ref did not rotate on a manifest edit: %q", first.Dependency)
	}

	verts = buildVertices(t, tap.snapshots())
	rebuilt := findVertex(t, verts, "uv pip install", "-r requirements.txt")
	if rebuilt.Cached {
		t.Errorf("the rotated dependency install must re-execute, but its vertex was cached:\n  %s",
			truncateName(rebuilt.Name))
	}
	if !strings.Contains(rebuilt.Name, depsMount) {
		t.Errorf("the invalidated rebuild must reuse the SAME scoped mount id %q:\n  %s",
			depsMount, truncateName(rebuilt.Name))
	}

	out = runWorkloadProbe(t, ctx, second.Image, []string{
		"python", "-c", "import six; print('six ' + six.__version__)",
	})
	if !strings.Contains(out, "six 1.16.0") {
		t.Fatalf("rebuilt workload output = %q, want the installed six import", out)
	}
}

// TestIntegrationAppCacheIsolationSharesDependencyImage pins both sides of the
// isolation contract at once: two apps with byte-identical dependency
// manifests resolve ONE shared content-addressed dependency image (the cache
// namespace is deliberately absent from the dependency fingerprint), while
// each app's managed install runs under its OWN app-scoped cache id, so neither
// app's install cache is readable or writable by the other.
func TestIntegrationAppCacheIsolationSharesDependencyImage(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	appA := testutil.UniqueName(t, "cache-iso-a")
	appB := testutil.UniqueName(t, "cache-iso-b")
	t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+appA))
	t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+appB))

	nsA := cacheNamespace(appA)
	nsB := cacheNamespace(appB)
	if nsA == nsB {
		t.Fatalf("two app names collided in the cache namespace: %q", nsA)
	}
	installIDA := cacheMountScopedID(t, "python3.14", appA, "install")
	installIDB := cacheMountScopedID(t, "python3.14", appB, "install")

	template := `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`
	// A per-run manifest marker keeps this shared dependency image unique to
	// this invocation. The canonical bare "six==1.16.0" layer is shared with
	// sibling package binaries running concurrently on the same daemon, so it
	// must not be built (or later removed) here unless both apps agree on the
	// exact same marked bytes.
	manifest := "# " + appA + "-" + appB + "\nsix==1.16.0\n"
	handler := "import six\n\ndef run(event, context):\n    print('six ' + six.__version__)\n"

	dirA := t.TempDir()
	fnA := newAppFromTemplate(t, appA, dirA, template)
	writeFile(t, dirA, "requirements.txt", manifest)
	writeFile(t, dirA, "handler.py", handler)

	dirB := t.TempDir()
	fnB := newAppFromTemplate(t, appB, dirB, template)
	writeFile(t, dirB, "requirements.txt", manifest)
	writeFile(t, dirB, "handler.py", handler)

	m, tap := newTappedBuildManager(t)

	prepA, err := m.Prepare(ctx, fnA)
	if err != nil {
		t.Fatalf("prepare app A: %v", err)
	}
	vertsA := buildVertices(t, tap.snapshots())
	vertexA := findVertex(t, vertsA, "uv pip install", "opentelemetry")

	tap.reset()
	prepB, err := m.Prepare(ctx, fnB)
	if err != nil {
		t.Fatalf("prepare app B: %v", err)
	}
	vertsB := buildVertices(t, tap.snapshots())
	vertexB := findVertex(t, vertsB, "uv pip install", "opentelemetry")

	// Identical manifests share one content-addressed dependency image even
	// though the two apps mount caches under different namespaces.
	if prepA.Dependency != prepB.Dependency {
		t.Errorf("identical manifests must share the dependency image: %q vs %q",
			prepA.Dependency, prepB.Dependency)
	}

	// Each managed install carries only its own app-scoped id.
	if !strings.Contains(vertexA.Name, installIDA) {
		t.Errorf("app A managed install missing its scoped id %q:\n  %s",
			installIDA, truncateName(vertexA.Name))
	}
	if strings.Contains(vertexA.Name, nsB) {
		t.Errorf("app A managed install carries app B's namespace %q:\n  %s",
			nsB, truncateName(vertexA.Name))
	}
	if !strings.Contains(vertexB.Name, installIDB) {
		t.Errorf("app B managed install missing its scoped id %q:\n  %s",
			installIDB, truncateName(vertexB.Name))
	}
	if strings.Contains(vertexB.Name, nsA) {
		t.Errorf("app B managed install carries app A's namespace %q:\n  %s",
			nsA, truncateName(vertexB.Name))
	}

	// Both workloads still run with their shared dependency layer.
	for _, tc := range []struct {
		image string
	}{{prepA.Image}, {prepB.Image}} {
		out := runWorkloadProbe(t, ctx, tc.image, []string{
			"python", "-c", "import six; print('six ' + six.__version__)",
		})
		if !strings.Contains(out, "six 1.16.0") {
			t.Errorf("workload on %s output = %q, want the installed six import", tc.image, out)
		}
	}
}
