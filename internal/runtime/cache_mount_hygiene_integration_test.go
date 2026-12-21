//go:build integration

// Package-cache hygiene regressions against a real daemon:
//
//   - Per-layer exclusion: NO committed layer of any representative image may
//     carry payload under a BuildKit cache-mount target (/root/.cache/uv,
//     /root/.cache/pnpm, /tmp/relay-pnpm-store, /tmp/relay-pnpm-cache,
//     /tmp/relay-esbuild) and no image config may bake
//     the cache environment (UV_CACHE_DIR, UV_LINK_MODE, PNPM_STORE_DIR) —
//     while the installed dependency payload (site-packages, the pnpm virtual
//     store) stays present and the workloads import it. Baked TypeScript keeps
//     its ephemeral /tmp/relay-esbuild out of every layer; a HOT_RELOAD
//     TypeScript image keeps its persistent /relay/esbuild binary.
//   - Concurrent same-app scoped installs: two builds of the SAME app cache
//     scope (same app name, different manifests so dependency refs differ and
//     never contend on one dep-image lease) run concurrently through the real
//     Manager -> BuildKit path; both dependency install vertices must EXECUTE
//     (BuildKit Cached=false) against the exact same app-scoped mount id —
//     shared for uv, locked for pnpm (where the store lock may serialize the
//     two installs; that is expected and logged, not asserted) — and both
//     workloads must import their dependencies afterwards.
//
// The suite observes BuildKit's own vertex verdicts through the tapped /build
// response (see source_only_cache_reuse_integration_test.go) and reads
// committed layers straight from ImageSave archives. It requires a Docker
// daemon reachable via client.FromEnv; no PostgreSQL or control-network route
// proof is needed (alwaysGrantDepCoordinator).
package runtime

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/testutil"
)

// --- Per-layer image scanning ------------------------------------------------

// imageLayerEntry is one committed tar entry of one image layer: the layer's
// position in manifest order, its normalized path (no leading "./" or "/"),
// and whether it is a directory entry (an empty cache mountpoint directory
// alone is not payload).
type packageCacheLayerEntry struct {
	layer int
	path  string
	isDir bool
}

type layerScanManifest struct {
	Config string   `json:"Config"`
	Layers []string `json:"Layers"`
}

type layerScanImageConfig struct {
	Config struct {
		Env []string `json:"Env"`
	} `json:"config"`
}

// packageCacheTargets are the in-image paths of every BuildKit cache mount
// Relay stamps on its install RUNs. Their content lives on persistent cache
// mounts and must never reach a committed layer.
var packageCacheTargets = []string{
	"root/.cache/uv",
	"root/.cache/pnpm",
	"tmp/relay-pnpm-store",
	"tmp/relay-pnpm-cache",
	"tmp/relay-esbuild",
}

// cacheEnvKeys are the environment variables that would betray a baked cache
// location instead of a RUN-scoped mount.
var cacheEnvKeys = map[string]bool{
	"UV_CACHE_DIR":     true,
	"UV_LINK_MODE":     true,
	"PNPM_STORE_DIR":   true,
	"npm_config_cache": true,
	"NPM_CONFIG_CACHE": true,
}

// normalizeLayerPath strips the "./" prefix layer tars carry and any leading
// "/", so directory-relative entries compare against absolute image paths.
func normalizeLayerPath(name string) string {
	p := strings.TrimPrefix(name, "./")
	p = strings.TrimPrefix(p, "/")
	if p == "." {
		return ""
	}
	return p
}

// imageFailureDetailLimit bounds every diagnostic list so a daemon with many
// images or labels cannot flood the failure output.
const imageFailureDetailLimit = 8

// imageSaveFailureDetails describes the image state behind a failed ImageSave.
// It is best-effort and diagnostic only: the save error stays authoritative.
// When the exact ref cannot be inspected, it lists surviving Relay dependency
// images so a deleted tag is distinguishable from an unresponsive image store.
func imageSaveFailureDetails(
	ctx context.Context, cli *client.Client, ref string,
) string {
	// The save may have failed because the test context expired; give the
	// diagnostics their own bounded context so they can still report state.
	diagCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), 5*time.Second,
	)
	defer cancel()

	var details strings.Builder
	fmt.Fprintf(&details, "\n  requested ref: %s", ref)

	insp, inspectErr := cli.ImageInspect(diagCtx, ref)
	if inspectErr != nil {
		fmt.Fprintf(&details, "\n  image inspect error: %v", inspectErr)
		appendDependencyCandidates(&details, diagCtx, cli)
		return details.String()
	}

	fmt.Fprintf(&details, "\n  image ID: %s", insp.ID)
	fmt.Fprintf(&details, "\n  repo tags: %s", boundedStrings(insp.RepoTags))
	var labels map[string]string
	if insp.Config != nil {
		labels = insp.Config.Labels
	}
	fmt.Fprintf(&details, "\n  labels: %s", boundedLabels(labels))
	return details.String()
}

// appendDependencyCandidates adds a bounded, label-scoped snapshot of the
// Relay dependency images still present on the daemon.
func appendDependencyCandidates(
	details *strings.Builder, ctx context.Context, cli *client.Client,
) {
	filters := make(client.Filters).
		Add("label", labelType+"="+ImageTypeDependency)
	list, err := cli.ImageList(ctx, client.ImageListOptions{Filters: filters})
	if err != nil {
		fmt.Fprintf(details, "\n  dependency candidate list error: %v", err)
		return
	}

	var candidates []string
	for _, img := range list.Items {
		candidates = append(candidates, fmt.Sprintf(
			"id=%s tags=%s labels=%s",
			img.ID, boundedStrings(img.RepoTags), boundedLabels(img.Labels),
		))
	}
	slices.Sort(candidates)
	fmt.Fprintf(details, "\n  dependency candidates: %s",
		boundedStrings(candidates))
}

// boundedStrings renders at most imageFailureDetailLimit values.
func boundedStrings(values []string) string {
	if len(values) == 0 {
		return "(none)"
	}
	shown := values
	omitted := 0
	if len(shown) > imageFailureDetailLimit {
		omitted = len(shown) - imageFailureDetailLimit
		shown = shown[:imageFailureDetailLimit]
	}
	parts := make([]string, 0, len(shown)+1)
	for _, value := range shown {
		parts = append(parts, truncateName(value))
	}
	if omitted > 0 {
		parts = append(parts, fmt.Sprintf("...%d more", omitted))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// boundedLabels renders sorted image labels, capped like boundedStrings.
func boundedLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return "(none)"
	}
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	shown := keys
	omitted := 0
	if len(shown) > imageFailureDetailLimit {
		omitted = len(shown) - imageFailureDetailLimit
		shown = shown[:imageFailureDetailLimit]
	}
	parts := make([]string, 0, len(shown)+1)
	for _, key := range shown {
		parts = append(parts, fmt.Sprintf("%s=%q", key, truncateName(labels[key])))
	}
	if omitted > 0 {
		parts = append(parts, fmt.Sprintf("...%d more", omitted))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// imageLayerEntries saves ref through the daemon and walks EVERY committed
// layer's tar, returning every entry plus the image config's Env. Unlike
// saveImageLayers it applies no path-prefix filter, so cache-mount targets
// outside app/ and relay/ are visible.
func imageLayerEntries(
	t *testing.T, ctx context.Context, cli *client.Client, ref string,
) (entries []packageCacheLayerEntry, configEnv []string) {
	t.Helper()

	archive, err := cli.ImageSave(ctx, []string{ref})
	if err != nil {
		t.Fatalf("save image %s: %v%s", ref, err,
			imageSaveFailureDetails(ctx, cli, ref))
	}
	defer archive.Close()

	root := t.TempDir()
	outer := tar.NewReader(archive)
	for {
		header, err := outer.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read image archive %s: %v", ref, err)
		}
		if header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeRegA {
			continue
		}
		if header.Name != "manifest.json" &&
			!strings.HasPrefix(header.Name, "blobs/") {
			continue
		}
		target := filepath.Join(root, filepath.FromSlash(header.Name))
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			t.Fatalf("create archive path: %v", err)
		}
		file, err := os.OpenFile(
			target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600,
		)
		if err != nil {
			t.Fatalf("create archive file %s: %v", header.Name, err)
		}
		_, copyErr := io.CopyN(file, outer, header.Size)
		closeErr := file.Close()
		if copyErr != nil {
			t.Fatalf("save archive file %s: %v", header.Name, copyErr)
		}
		if closeErr != nil {
			t.Fatalf("close archive file %s: %v", header.Name, closeErr)
		}
	}

	manifestBytes, err := os.ReadFile(filepath.Join(root, "manifest.json"))
	if err != nil {
		t.Fatalf("read image manifest for %s: %v", ref, err)
	}
	var manifests []layerScanManifest
	if err := json.Unmarshal(manifestBytes, &manifests); err != nil {
		t.Fatalf("decode image manifest for %s: %v", ref, err)
	}
	if len(manifests) != 1 {
		t.Fatalf("image %s manifest entries = %d, want one", ref, len(manifests))
	}

	configBytes, err := os.ReadFile(filepath.Join(
		root, filepath.FromSlash(manifests[0].Config),
	))
	if err != nil {
		t.Fatalf("read image config for %s: %v", ref, err)
	}
	var cfg layerScanImageConfig
	if err := json.Unmarshal(configBytes, &cfg); err != nil {
		t.Fatalf("decode image config for %s: %v", ref, err)
	}
	configEnv = cfg.Config.Env

	for layerIndex, name := range manifests[0].Layers {
		layerPath := filepath.Join(root, filepath.FromSlash(name))
		layerFile, err := os.Open(layerPath)
		if err != nil {
			t.Fatalf("open image layer %s of %s: %v", name, ref, err)
		}
		layerReader := bufio.NewReader(layerFile)
		peek, err := layerReader.Peek(2)
		if err != nil && err != io.EOF {
			_ = layerFile.Close()
			t.Fatalf("inspect image layer %s of %s: %v", name, ref, err)
		}
		var content io.Reader = layerReader
		var compressed *gzip.Reader
		if len(peek) == 2 && peek[0] == 0x1f && peek[1] == 0x8b {
			compressed, err = gzip.NewReader(layerReader)
			if err != nil {
				_ = layerFile.Close()
				t.Fatalf("open compressed layer %s of %s: %v", name, ref, err)
			}
			content = compressed
		}
		layerTar := tar.NewReader(content)
		walkErr := func() error {
			for {
				header, err := layerTar.Next()
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				path := normalizeLayerPath(header.Name)
				if path == "" {
					continue
				}
				entries = append(entries, packageCacheLayerEntry{
					layer: layerIndex,
					path:  path,
					isDir: header.Typeflag == tar.TypeDir,
				})
			}
		}()
		if compressed != nil {
			_ = compressed.Close()
		}
		_ = layerFile.Close()
		if walkErr != nil {
			t.Fatalf("walk layer %s of %s: %v", name, ref, walkErr)
		}
	}
	return entries, configEnv
}

// assertNoPackageCachePayload fails when any committed layer carries anything
// but a directory entry under a package cache target: a mountpoint directory
// alone is not payload, while files, symlinks, or whiteouts under the target
// prove cache content was committed. The prefix match cannot touch installed
// payload such as app/node_modules/.pnpm or relay/otel/node_modules/.pnpm.
func assertNoPackageCachePayload(
	t *testing.T, ref string, entries []packageCacheLayerEntry,
) {
	t.Helper()
	for _, e := range entries {
		for _, target := range packageCacheTargets {
			if e.path != target && !strings.HasPrefix(e.path, target+"/") {
				continue
			}
			if e.isDir {
				continue
			}
			t.Errorf("image %s layer %d commits package-cache payload %q "+
				"(cache target %s/ must stay mount-only)",
				ref, e.layer, e.path, target)
		}
	}
}

// assertNoCacheEnv fails when the image config itself carries a package-cache
// environment variable: caches belong on RUN-scoped mounts, never on the
// image's runtime environment.
func assertNoCacheEnv(t *testing.T, ref string, env []string) {
	t.Helper()
	for _, kv := range env {
		key, _, _ := strings.Cut(kv, "=")
		if cacheEnvKeys[key] {
			t.Errorf("image %s config env carries package-cache variable %q",
				ref, kv)
		}
	}
}

// auditImageLayers scans every committed layer of ref and returns the entries
// for further presence assertions.
func auditImageLayers(
	t *testing.T, ctx context.Context, cli *client.Client, ref string,
) []packageCacheLayerEntry {
	t.Helper()
	entries, env := imageLayerEntries(t, ctx, cli, ref)
	assertNoPackageCachePayload(t, ref, entries)
	assertNoCacheEnv(t, ref, env)
	return entries
}

// containsLayerPath reports whether any entry path contains want.
func containsLayerPath(entries []packageCacheLayerEntry, want string) bool {
	for _, e := range entries {
		if strings.Contains(e.path, want) {
			return true
		}
	}
	return false
}

// --- Shared scenario helpers -------------------------------------------------

// auditedPrepared is one built app plus the scanned entries of both its
// images.
type auditedPrepared struct {
	prepared   *Prepared
	depEntries []packageCacheLayerEntry
	appEntries []packageCacheLayerEntry
}

// prepareAndAudit builds fn through the given manager, registers app-image
// cleanup, and audits BOTH the dependency image (when the app declares one)
// and the app image for cache-mount payload and baked cache env.
//
// Dependency refs are content-addressed and therefore shared with concurrent
// tests in other packages; they are deliberately left in place so a peer's
// audit cannot lose its image mid-scan.
func prepareAndAudit(
	t *testing.T, ctx context.Context, cli *client.Client,
	m *Manager, fn app.App,
) auditedPrepared {
	t.Helper()
	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare %s: %v", fn.Name, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, prepared.Image)
	})
	t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+fn.Name))

	out := auditedPrepared{prepared: prepared}
	if prepared.Dependency != "" {
		out.depEntries = auditImageLayers(
			t, ctx, cli, prepared.Dependency,
		)
	}
	out.appEntries = auditImageLayers(t, ctx, cli, prepared.Image)
	return out
}

// --- Per-layer exclusion -----------------------------------------------------

// TestIntegrationPackageCacheNeverCommittedToImageLayers proves, on saved
// per-layer archives, that representative images commit NO payload under the
// package cache targets while their dependencies remain installed and
// importable:
//
//   - Given a uniquely named app built through the real Manager, when its
//     dependency and app images are saved, then every committed layer carries
//     only legitimate payload (site-packages / the pnpm virtual store), never
//     /root/.cache/uv, /root/.cache/pnpm, /tmp/relay-pnpm-store,
//     /tmp/relay-pnpm-cache, or /tmp/relay-esbuild, and the image config env
//     carries no cache variable.
//   - A baked TypeScript image additionally keeps its ephemeral
//     /tmp/relay-esbuild out of every layer, while a HOT_RELOAD TypeScript
//     image keeps its persistent /relay/esbuild/node_modules/.bin/esbuild.
func TestIntegrationPackageCacheNeverCommittedToImageLayers(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	pythonTemplate := `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`
	nodeTemplate := `
runtime: nodejs24.x
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`

	t.Run("python-requirements", func(t *testing.T) {
		appName := testutil.UniqueName(t, "hyg-py-req")
		dir := t.TempDir()
		fn := newAppFromTemplate(t, appName, dir, pythonTemplate)
		writeFile(t, dir, "requirements.txt", "# "+appName+"\nsix==1.16.0\n")
		writeFile(t, dir, "handler.py",
			"import six\n"+
				"\n"+
				"def run(event, context):\n"+
				"    print('six ' + six.__version__)\n")

		m, _ := newTappedBuildManager(t)
		out := prepareAndAudit(t, ctx, cli, m, fn)
		if !containsLayerPath(out.depEntries, "site-packages/six") {
			t.Errorf("dependency image carries no installed six payload; "+
				"the layer scan saw %d entries", len(out.depEntries))
		}
		got := runWorkloadProbe(t, ctx, out.prepared.Image, []string{
			"python", "-c", "import six; print('six ' + six.__version__)",
		})
		if !strings.Contains(got, "six 1.16.0") {
			t.Errorf("workload output = %q, want the installed six import", got)
		}
	})

	t.Run("python-native-uv", func(t *testing.T) {
		appName := testutil.UniqueName(t, "hyg-py-native")
		dir := t.TempDir()
		fn := newAppFromTemplate(t, appName, dir, pythonTemplate)
		for _, name := range []string{"pyproject.toml", "uv.lock"} {
			content, err := os.ReadFile(filepath.Join(
				"../../examples/apps/fastapi-service", name,
			))
			if err != nil {
				t.Fatalf("read fixture %s: %v", name, err)
			}
			writeFile(t, dir, name, string(content))
		}
		writeFile(t, dir, "handler.py",
			"import fastapi\n"+
				"\n"+
				"def run(event, context):\n"+
				"    print('fastapi ' + fastapi.__version__)\n")

		m, _ := newTappedBuildManager(t)
		out := prepareAndAudit(t, ctx, cli, m, fn)
		if !containsLayerPath(out.depEntries, "site-packages/fastapi") {
			t.Errorf("native-uv dependency image carries no installed fastapi "+
				"payload; the layer scan saw %d entries", len(out.depEntries))
		}
		got := runWorkloadProbe(t, ctx, out.prepared.Image, []string{
			"python", "-c", "import fastapi; print('fastapi ' + fastapi.__version__)",
		})
		if !strings.Contains(got, "fastapi ") {
			t.Errorf("workload output = %q, want the installed fastapi import", got)
		}
	})

	t.Run("node-dependency-and-app", func(t *testing.T) {
		appName := testutil.UniqueName(t, "hyg-node-js")
		dir := t.TempDir()
		fn := newAppFromTemplate(t, appName, dir, nodeTemplate)
		writeFile(t, dir, "package.json",
			`{"type":"module","relay-test-nonce":"`+appName+`",`+
				`"dependencies":{"picocolors":"^1.0.0"}}`)
		writeFile(t, dir, "pnpm-lock.yaml", nodePnpmLockPicocolors)
		writeFile(t, dir, "handler.js",
			"import colors from \"picocolors\";\n"+
				"\n"+
				"export function run(event, context) {\n"+
				"  console.log(colors.red(\"js-hyg-ok\"));\n"+
				"}\n")

		m, _ := newTappedBuildManager(t)
		out := prepareAndAudit(t, ctx, cli, m, fn)
		// The installed virtual store is legitimate payload: it must be
		// present while the store itself stays on the cache mount.
		if !containsLayerPath(out.depEntries, "app/node_modules/.pnpm/") {
			t.Errorf("dependency image carries no node_modules/.pnpm payload; "+
				"the layer scan saw %d entries", len(out.depEntries))
		}
		got := runWorkloadProbe(t, ctx, out.prepared.Image, []string{
			"node", "--input-type=module", "-e",
			`const m = await import("/app/handler.js");` +
				` await m.run({event_id: "1"}, {});`,
		})
		if !strings.Contains(got, "js-hyg-ok") {
			t.Errorf("workload output = %q, want the picocolors import marker", got)
		}
	})

	t.Run("node-typescript-baked", func(t *testing.T) {
		appName := testutil.UniqueName(t, "hyg-node-ts")
		dir := t.TempDir()
		fn := newAppFromTemplate(t, appName, dir, nodeTemplate)
		writeFile(t, dir, "package.json",
			`{"type":"module","relay-test-nonce":"`+appName+`",`+
				`"dependencies":{"picocolors":"^1.0.0"}}`)
		writeFile(t, dir, "pnpm-lock.yaml", nodePnpmLockPicocolors)
		writeFile(t, dir, "handler.ts",
			"import colors from \"picocolors\";\n"+
				"\n"+
				"export function run(event: unknown, _context: unknown): void {\n"+
				"  console.log(colors.red(\"ts-hyg-ok\"));\n"+
				"}\n")

		m, _ := newTappedBuildManager(t)
		out := prepareAndAudit(t, ctx, cli, m, fn)
		// The ephemeral esbuild tree is created and removed in ONE RUN, so no
		// layer may carry it (the shared scan already asserts this), and the
		// baked shape must not persist the mounted esbuild either.
		if containsLayerPath(out.appEntries, "relay/esbuild") {
			t.Errorf("baked TypeScript image persists the mounted esbuild tree " +
				"at relay/esbuild")
		}
		got := runWorkloadProbe(t, ctx, out.prepared.Image, tsEvalProbe())
		if !strings.Contains(got, "ts-hyg-ok") {
			t.Errorf("workload output = %q, want the compiled TypeScript marker", got)
		}
	})

	t.Run("node-typescript-hot-reload", func(t *testing.T) {
		appName := testutil.UniqueName(t, "hyg-node-ts-hot")
		dir := t.TempDir()
		fn := newAppFromTemplate(t, appName, dir, nodeTemplate)
		writeFile(t, dir, "package.json",
			`{"type":"module","relay-test-nonce":"`+appName+`",`+
				`"dependencies":{"picocolors":"^1.0.0"}}`)
		writeFile(t, dir, "pnpm-lock.yaml", nodePnpmLockPicocolors)
		writeFile(t, dir, "handler.ts",
			"import colors from \"picocolors\";\n"+
				"\n"+
				"export function run(event: unknown, _context: unknown): void {\n"+
				"  console.log(colors.red(\"ts-hot-ok\"));\n"+
				"}\n")

		m, _ := newTappedBuildManager(t)
		m.sourceMount = true
		out := prepareAndAudit(t, ctx, cli, m, fn)
		// The HOT_RELOAD image PERSISTS esbuild at /relay/esbuild (the
		// bootstrap bundles TypeScript at container startup) while its pnpm
		// store stays on the cache mount.
		if !containsLayerPath(
			out.appEntries, "relay/esbuild/node_modules/.bin/esbuild",
		) {
			t.Errorf("HOT_RELOAD image does not carry " +
				"relay/esbuild/node_modules/.bin/esbuild")
		}
		got := runWorkloadProbe(t, ctx, out.prepared.Image, []string{
			"/relay/esbuild/node_modules/.bin/esbuild", "--version",
		})
		if strings.TrimSpace(got) == "" {
			t.Errorf("persisted esbuild produced no version output")
		}
	})
}

// --- Concurrent same-app scoped installs -------------------------------------

// concurrentPrepares runs two Prepare calls against separate managers (each
// with its own build tap, because both builds emit byte-identical vertex
// names) and returns their outcomes.
func concurrentPrepares(
	ctx context.Context,
	runA, runB func() (*Prepared, error),
) (a, b *Prepared, errA, errB error) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		a, errA = runA()
	}()
	go func() {
		defer wg.Done()
		b, errB = runB()
	}()
	wg.Wait()
	return a, b, errA, errB
}

// TestIntegrationConcurrentSameAppScopedCacheInstalls drives two concurrent
// preparations of the SAME app cache scope whose manifests differ (so the
// dependency refs differ and the two builds never contend on one dep-image
// lease) and pins both sides of the scoped-cache contract:
//
//   - Given a uniquely named app whose manifest is edited into two revisions,
//     when both revisions build concurrently through the real Manager, then
//     each BuildKit dependency install vertex EXECUTES (Cached=false — the
//     unique namespace and the rotated fingerprint leave nothing to reuse)
//     against the exact same app-scoped mount id, for uv sharing=shared and
//     pnpm sharing=locked alike.
//   - Then the dependency refs and image refs of the two revisions differ and
//     both workloads import their installed dependencies.
//
// Wall-clock overlap is NOT asserted: BuildKit may schedule the two builds
// serially, and with sharing=locked pnpm's store lock deliberately serializes
// concurrent store users (expected; logged).
func TestIntegrationConcurrentSameAppScopedCacheInstalls(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	pythonTemplate := `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`
	nodeTemplate := `
runtime: nodejs24.x
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`

	t.Run("python-uv-shared", func(t *testing.T) {
		appName := testutil.UniqueName(t, "conc-py")
		t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+appName))

		handler := "import six\n\n" +
			"def run(event, context):\n" +
			"    print('six ' + six.__version__)\n"
		dirA, dirB := t.TempDir(), t.TempDir()
		fnA := newAppFromTemplate(t, appName, dirA, pythonTemplate)
		writeFile(t, dirA, "requirements.txt", "# "+appName+"-a\nsix==1.16.0\n")
		writeFile(t, dirA, "handler.py", handler)
		fnB := newAppFromTemplate(t, appName, dirB, pythonTemplate)
		writeFile(t, dirB, "requirements.txt", "# "+appName+"-b\nsix==1.16.0\n")
		writeFile(t, dirB, "handler.py", handler)

		mA, tapA := newTappedBuildManager(t)
		mB, tapB := newTappedBuildManager(t)
		t.Logf("uv cache sharing=shared: both installs may overlap on scope %s",
			cacheNamespace(appName))

		prepA, prepB, errA, errB := concurrentPrepares(ctx,
			func() (*Prepared, error) { return mA.Prepare(ctx, fnA) },
			func() (*Prepared, error) { return mB.Prepare(ctx, fnB) },
		)
		if errA != nil {
			t.Fatalf("prepare revision A: %v", errA)
		}
		if errB != nil {
			t.Fatalf("prepare revision B: %v", errB)
		}
		if prepA.Dependency == "" || prepB.Dependency == "" {
			t.Fatalf("missing dependency image: A=%q B=%q",
				prepA.Dependency, prepB.Dependency)
		}
		if prepA.Dependency == prepB.Dependency {
			t.Errorf("distinct manifests must resolve distinct dependency refs, "+
				"both got %q", prepA.Dependency)
		}
		if prepA.Image == prepB.Image {
			t.Errorf("distinct manifests must build distinct image refs, both got %q",
				prepA.Image)
		}

		depsID := cacheMountScopedID(t, "python3.14", appName, "deps")
		depsMount := cacheMountFlag(depsID, "/root/.cache/uv", "shared")
		for _, tc := range []struct {
			side string
			tap  *buildTap
		}{{"A", tapA}, {"B", tapB}} {
			verts := buildVertices(t, tc.tap.snapshots())
			vertex := findVertex(t, verts, "uv pip install", "-r requirements.txt")
			if vertex.Cached {
				t.Errorf("side %s: the dependency install must execute, but its "+
					"vertex was cached:\n  %s", tc.side, truncateName(vertex.Name))
			}
			// Exact flag match pins the scope: same app, same deps role, no
			// other app's namespace.
			if !strings.Contains(vertex.Name, depsMount) {
				t.Errorf("side %s: dependency install missing the app-scoped "+
					"mount %q:\n  %s", tc.side, depsMount,
					truncateName(vertex.Name))
			}
		}

		for _, p := range []*Prepared{prepA, prepB} {
			got := runWorkloadProbe(t, ctx, p.Image, []string{
				"python", "-c", "import six; print('six ' + six.__version__)",
			})
			if !strings.Contains(got, "six 1.16.0") {
				t.Errorf("workload on %s output = %q, want the installed six import",
					p.Image, got)
			}
		}
	})

	t.Run("node-pnpm-locked", func(t *testing.T) {
		appName := testutil.UniqueName(t, "conc-node")
		t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+appName))

		handler := "import colors from \"picocolors\";\n\n" +
			"export function run(event, context) {\n" +
			"  console.log(colors.red(\"js-conc-ok\"));\n" +
			"}\n"
		dirA, dirB := t.TempDir(), t.TempDir()
		fnA := newAppFromTemplate(t, appName, dirA, nodeTemplate)
		writeFile(t, dirA, "package.json",
			`{"type":"module","relay-test-nonce":"`+appName+`-a",`+
				`"dependencies":{"picocolors":"^1.0.0"}}`)
		writeFile(t, dirA, "pnpm-lock.yaml", nodePnpmLockPicocolors)
		writeFile(t, dirA, "handler.js", handler)
		fnB := newAppFromTemplate(t, appName, dirB, nodeTemplate)
		writeFile(t, dirB, "package.json",
			`{"type":"module","relay-test-nonce":"`+appName+`-b",`+
				`"dependencies":{"picocolors":"^1.0.0"}}`)
		writeFile(t, dirB, "pnpm-lock.yaml", nodePnpmLockPicocolors)
		writeFile(t, dirB, "handler.js", handler)

		mA, tapA := newTappedBuildManager(t)
		mB, tapB := newTappedBuildManager(t)
		t.Logf("pnpm store sharing=locked: concurrent installs on scope %s may "+
			"serialize on the store lock (expected)", cacheNamespace(appName))

		prepA, prepB, errA, errB := concurrentPrepares(ctx,
			func() (*Prepared, error) { return mA.Prepare(ctx, fnA) },
			func() (*Prepared, error) { return mB.Prepare(ctx, fnB) },
		)
		if errA != nil {
			t.Fatalf("prepare revision A: %v", errA)
		}
		if errB != nil {
			t.Fatalf("prepare revision B: %v", errB)
		}
		if prepA.Dependency == "" || prepB.Dependency == "" {
			t.Fatalf("missing dependency image: A=%q B=%q",
				prepA.Dependency, prepB.Dependency)
		}
		if prepA.Dependency == prepB.Dependency {
			t.Errorf("distinct manifests must resolve distinct dependency refs, "+
				"both got %q", prepA.Dependency)
		}
		if prepA.Image == prepB.Image {
			t.Errorf("distinct manifests must build distinct image refs, both got %q",
				prepA.Image)
		}

		depsID := cacheMountScopedID(t, "nodejs24.x", appName, "deps")
		depsMount := cacheMountFlag(depsID, "/tmp/relay-pnpm-store", "locked")
		for _, tc := range []struct {
			side string
			tap  *buildTap
		}{{"A", tapA}, {"B", tapB}} {
			verts := buildVertices(t, tc.tap.snapshots())
			vertex := findVertex(t, verts,
				"pnpm install --prod", "--frozen-lockfile")
			if vertex.Cached {
				t.Errorf("side %s: the dependency install must execute, but its "+
					"vertex was cached:\n  %s", tc.side, truncateName(vertex.Name))
			}
			if !strings.Contains(vertex.Name, depsMount) {
				t.Errorf("side %s: dependency install missing the app-scoped "+
					"mount %q:\n  %s", tc.side, depsMount,
					truncateName(vertex.Name))
			}
		}

		for _, p := range []*Prepared{prepA, prepB} {
			got := runWorkloadProbe(t, ctx, p.Image, []string{
				"node", "--input-type=module", "-e",
				`const m = await import("/app/handler.js");` +
					` await m.run({event_id: "1"}, {});`,
			})
			if !strings.Contains(got, "js-conc-ok") {
				t.Errorf("workload on %s output = %q, want the picocolors import "+
					"marker", p.Image, got)
			}
		}
	})
}
