//go:build integration

// Node dependency integration tests for the pnpm-only install path: the built
// image carries NO pnpm (the toolchain is build-only), a committed
// pnpm-lock.yaml installs the dependency tree frozen, a missing or
// unsupported lock fails Prepare with an actionable error (no npm fallback),
// and a description-only manifest edit rotates the dependency layer so the
// frozen install runs again.
package runtime_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

// pnpmDependencyHandler imports the fixture dependency and prints its effect, so
// a successful Execute proves the dependency was installed into
// /app/node_modules by pnpm and resolves at runtime.
const pnpmDependencyHandler = `import colors from "picocolors";
export function run(event, context) {
  console.log(colors.red("pnpm dep " + event.event_id));
}
`

// newPnpmNodeApp builds a Node app directory whose handler imports picocolors,
// with the given manifests written into it.
func newPnpmNodeApp(t *testing.T, name string, manifests map[string]string) app.App {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "handler.js", pnpmDependencyHandler)
	for fileName, content := range manifests {
		writeFile(t, dir, fileName, content)
	}
	return app.App{Name: name, Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
}

// TestIntegrationNodeNoDepsImageCarriesNoPnpm verifies the pnpm toolchain is
// absent from a Node runtime image even when the app declares no dependencies:
// the image is built through the real path and a one-off container proves
// pnpm is not at its old materialized path, not on PATH, and no toolchain
// directory exists — the builds consume pnpm through a read-only mount only.
// It also asserts Node 24 (the base-image interpreter) is present alongside.
//
// The pinned pnpm release itself is still a statically linked musl standalone
// binary downloaded from the checksum-pinned archive at build time; it is
// materialized in the build-only toolchain stage, never in the workload image.
func TestIntegrationNodeNoDepsImageCarriesNoPnpm(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	appName := "pnpm-nodeps-" + runtime.GOARCH
	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-"+appName+":"))

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "handler.js", "export function run(event, context) { console.log('ok'); }\n")
	fn := app.App{Name: appName, Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}

	m, _ := newManager(t)
	p, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	insp, err := cli.ImageInspect(ctx, p.Image)
	if err != nil {
		t.Fatalf("inspect prepared image: %v", err)
	}
	assertBuiltPlatform(t, insp.Os, insp.Architecture)
	if p.Dependency != "" {
		t.Errorf("a function with no deps must have no dependency layer, got %q", p.Dependency)
	}

	// pnpm is build-only: the image must not carry it, any toolchain path, or
	// a resolvable binary — while node itself (the upstream base-image
	// interpreter) remains present, asserted next.
	out, err := runImageCommand(ctx, t, p.Image, []string{
		"sh", "-c",
		"test ! -x /usr/local/bin/pnpm && test ! -e /relay-tools &&" +
			" test ! -e /run/relay-tools && ! command -v pnpm",
	})
	if err != nil {
		t.Fatalf("tool-absence probe failed: %v (output: %q)", err, out)
	}

	nodeOut, err := runImageCommand(ctx, t, p.Image, []string{"node", "--version"})
	if err != nil {
		t.Fatalf("run node --version: %v", err)
	}
	if !strings.Contains(nodeOut, "v24.") {
		t.Errorf("expected node v24 in the image, got: %q", nodeOut)
	}
}

// TestIntegrationNodePnpmInstallsDependencyAndExecutes verifies the pnpm
// dependency path end to end: package.json + a committed pnpm-lock.yaml build a
// frozen dependency layer, and the handler imports the dependency at runtime.
func TestIntegrationNodePnpmInstallsDependencyAndExecutes(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Dependency layers are content-addressed and shared daemon-wide, so they
	// are intentionally retained; only this test's app image is test-specific.
	appName := "pnpm-dep-" + runtime.GOARCH
	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-"+appName+":"))

	fn := newPnpmNodeApp(t, appName, map[string]string{
		"package.json":   `{"type":"module","dependencies":{"picocolors":"^1.0.0"}}`,
		"pnpm-lock.yaml": nodePnpmLockPicocolors,
	})
	m, _ := newCoordinatedManager(t)

	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	insp, err := cli.ImageInspect(ctx, prepared.Image)
	if err != nil {
		t.Fatalf("inspect prepared image: %v", err)
	}
	assertBuiltPlatform(t, insp.Os, insp.Architecture)
	if !strings.HasPrefix(prepared.Dependency, depRepoPrefix) {
		t.Fatalf("dependency = %q, want a relay-dep-* layer", prepared.Dependency)
	}
	if _, err := m.Execute(ctx, prepared, "handler.run", []byte(`{"status":"COMPLETED","event_id":"42"}`), nil, false); err != nil {
		t.Fatalf("execute: %v", err)
	}
	awaitAppLogsFor(t, ctx, cli, fn.Name, "pnpm dep 42")

	// The application's dependency (picocolors) executed above through the real
	// handler; pnpm itself is build-only and must be absent from the app image,
	// its PATH, and every Relay toolchain path — in both the app image and the
	// dependency image it is built FROM.
	for label, image := range map[string]string{
		"app":        prepared.Image,
		"dependency": prepared.Dependency,
	} {
		pnpmOut, err := runImageCommand(ctx, t, image, []string{
			"sh", "-c",
			"test ! -x /usr/local/bin/pnpm && test ! -e /relay-tools &&" +
				" test ! -e /run/relay-tools && ! command -v pnpm",
		})
		if err != nil {
			t.Fatalf("tool-absence probe in %s image %s failed: %v (output: %q)",
				label, image, err, pnpmOut)
		}
	}
}

// TestIntegrationNodeMissingPnpmLockFailsPrepare pins the actionable
// missing-lock error: a package.json without pnpm-lock.yaml fails Prepare (there
// is no npm fallback).
func TestIntegrationNodeMissingPnpmLockFailsPrepare(t *testing.T) {
	testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	fn := newPnpmNodeApp(t, "pnpm-missing-lock", map[string]string{
		"package.json": `{"type":"module","dependencies":{"picocolors":"^1.0.0"}}`,
	})
	m, _ := newManager(t)
	_, err := m.Prepare(ctx, fn)
	if err == nil {
		t.Fatal("expected Prepare to fail for a missing pnpm-lock.yaml")
	}
	if !strings.Contains(err.Error(), "pnpm-lock.yaml") {
		t.Errorf("error = %v, want it to name pnpm-lock.yaml", err)
	}
}

// TestIntegrationNodeRejectsPackageLock pins that an npm package-lock.json is
// rejected rather than used, even alongside a valid pnpm lock.
func TestIntegrationNodeRejectsPackageLock(t *testing.T) {
	testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	fn := newPnpmNodeApp(t, "pnpm-reject-npm-lock", map[string]string{
		"package.json":      `{"type":"module","dependencies":{"picocolors":"^1.0.0"}}`,
		"pnpm-lock.yaml":    nodePnpmLockPicocolors,
		"package-lock.json": `{}`,
	})
	m, _ := newManager(t)
	_, err := m.Prepare(ctx, fn)
	if err == nil {
		t.Fatal("expected Prepare to reject package-lock.json")
	}
	if !strings.Contains(err.Error(), "package-lock.json") {
		t.Errorf("error = %v, want it to name package-lock.json", err)
	}
}

// depTagSetHasRepo reports whether a dep-tag snapshot names the given bare
// repository: RepoTags are "repo:tag" while Prepared.Dependency is the bare
// repo, so the tag suffix is cut before comparing.
func depTagSetHasRepo(set map[string]bool, repo string) bool {
	for tag := range set {
		if name, _, _ := strings.Cut(tag, ":"); name == repo {
			return true
		}
	}
	return false
}

// TestIntegrationNodePnpmManifestEditForcesDependencyReinstall measures the
// incremental Node dependency install path: a first Prepare builds the frozen
// picocolors lock into a fresh dependency image, then a description-only
// package.json edit — identical dependency set, byte-identical pnpm-lock.yaml —
// advances both the source fingerprint and the dependency fingerprint, so a
// rotated relay-dep-* layer must run the pnpm install again. A per-run unique
// description keeps both dependency refs disjoint from every shared
// relay-dep-* fixture in the daemon, so neither Prepare can be satisfied by an
// already-present image. Per-Prepare elapsed durations are logged for
// baseline/after comparison; no wall-clock threshold is asserted.
func TestIntegrationNodePnpmManifestEditForcesDependencyReinstall(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	runID := rand.Uint32()
	appName := fmt.Sprintf("pnpm-incr-%08x", runID)
	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-"+appName+":"))

	beforeFirst := depTagSet(ctx, cli)

	fn := newPnpmNodeApp(t, appName, map[string]string{
		"package.json": fmt.Sprintf(
			`{"type":"module","description":"pnpm-incr-%08x baseline","dependencies":{"picocolors":"^1.0.0"}}`,
			runID,
		),
		"pnpm-lock.yaml": nodePnpmLockPicocolors,
	})
	m, _ := newCoordinatedManager(t)

	prepareStart := time.Now()
	first, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare baseline: %v", err)
	}
	t.Logf("Prepare #1 baseline (frozen picocolors lock) elapsed: %s",
		time.Since(prepareStart))

	if !strings.HasPrefix(first.Dependency, depRepoPrefix) {
		t.Fatalf("dependency = %q, want a relay-dep-* layer", first.Dependency)
	}
	if depTagSetHasRepo(beforeFirst, first.Dependency) {
		t.Fatalf(
			"unique dependency content collided with existing image %q; the baseline install would be skipped",
			first.Dependency,
		)
	}
	if !imageExistsInDaemon(cli, ctx, first.Dependency) {
		t.Fatalf("baseline dependency image %q was not built", first.Dependency)
	}
	firstImg, err := cli.ImageInspect(ctx, first.Image)
	if err != nil {
		t.Fatalf("inspect baseline image: %v", err)
	}
	assertBuiltPlatform(t, firstImg.Os, firstImg.Architecture)

	writeFile(t, fn.Dir, "package.json", fmt.Sprintf(
		`{"type":"module","description":"pnpm-incr-%08x after-edit","dependencies":{"picocolors":"^1.0.0"}}`,
		runID,
	))

	beforeSecond := depTagSet(ctx, cli)

	prepareStart = time.Now()
	second, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare after description-only edit: %v", err)
	}
	t.Logf("Prepare #2 after description-only package.json edit elapsed: %s",
		time.Since(prepareStart))

	if second.Fingerprint == first.Fingerprint {
		t.Fatal("a package.json edit must advance the source fingerprint")
	}
	if second.Dependency == first.Dependency {
		t.Fatalf(
			"dependency ref must rotate on a manifest edit: both %q",
			first.Dependency,
		)
	}
	if depTagSetHasRepo(beforeSecond, second.Dependency) {
		t.Fatalf(
			"rotated dependency ref %q pre-existed; the dependency install would not run again",
			second.Dependency,
		)
	}
	if !imageExistsInDaemon(cli, ctx, second.Dependency) {
		t.Fatalf("rotated dependency image %q was not built", second.Dependency)
	}
	if second.Image == first.Image {
		t.Fatalf(
			"source fingerprint advanced but the app image ref did not rotate: %q",
			first.Image,
		)
	}
	secondImg, err := cli.ImageInspect(ctx, second.Image)
	if err != nil {
		t.Fatalf("inspect rebuilt image: %v", err)
	}
	assertBuiltPlatform(t, secondImg.Os, secondImg.Architecture)

	if _, err := m.Execute(ctx, second, "handler.run",
		[]byte(`{"status":"COMPLETED","event_id":"99"}`), nil, false); err != nil {
		t.Fatalf("execute: %v", err)
	}
	awaitAppLogsFor(t, ctx, cli, fn.Name, "pnpm dep 99")
}
