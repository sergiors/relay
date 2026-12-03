//go:build integration

// Source-only cache reuse regression: a rebuild that changes ONLY the app
// source must keep every source-independent build layer cached — most
// importantly the managed OTel install — while rebuilding the source COPY and
// everything after it, reusing the exact content-addressed dependency image,
// and still producing a workload that runs the edited source.
//
// The suite taps the REAL BuildKit response of every ImageBuild the Manager
// issues (response-hook tee on the Manager's own Docker client) and decodes the
// moby.buildkit.trace vertex stream, so "cached" is BuildKit's own verdict
// rather than an inference from timing. Layer history is asserted in parallel:
// the managed install's diffID must be reused while the source layer's must
// change.
//
// The tests require a Docker daemon reachable via client.FromEnv (run them
// against an isolated DinD daemon with DOCKER_HOST, exactly like the CI `ci`
// service does). Manager.Execute is deliberately not used: the control-network
// route proof only holds for a process co-located with the daemon, so the
// workload result is observed by running the built image directly.
package runtime

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	bkcontrol "github.com/moby/buildkit/api/services/control"
	"github.com/moby/moby/api/types/jsonstream"
	"github.com/moby/moby/client"

	"relay/internal/testutil"
)

// --- BuildKit response tap ---------------------------------------------------

// buildTap records the raw response stream of every ImageBuild the Manager
// issues. It installs itself through the Docker client's response hook by
// wrapping the /build response body, so the bytes observed are exactly what
// drainBuildResponse consumes in production — no production code is involved.
type buildTap struct {
	mu    sync.Mutex
	blobs []*bytes.Buffer
}

func (bt *buildTap) hook(resp *http.Response) {
	if resp == nil || resp.Request == nil || resp.Body == nil {
		return
	}
	if !strings.HasSuffix(resp.Request.URL.Path, "/build") {
		return
	}
	buf := &bytes.Buffer{}
	bt.mu.Lock()
	bt.blobs = append(bt.blobs, buf)
	bt.mu.Unlock()
	resp.Body = &teeReadCloser{src: resp.Body, buf: buf}
}

// reset drops everything tapped so far, so the next captured set belongs to
// exactly one Prepare.
func (bt *buildTap) reset() {
	bt.mu.Lock()
	bt.blobs = nil
	bt.mu.Unlock()
}

func (bt *buildTap) snapshots() [][]byte {
	bt.mu.Lock()
	defer bt.mu.Unlock()
	out := make([][]byte, len(bt.blobs))
	for i, b := range bt.blobs {
		out[i] = append([]byte(nil), b.Bytes()...)
	}
	return out
}

// teeReadCloser copies every byte the build drain reads into buf while
// returning them to the caller unchanged.
type teeReadCloser struct {
	src io.ReadCloser
	buf *bytes.Buffer
}

func (t *teeReadCloser) Read(p []byte) (int, error) {
	n, err := t.src.Read(p)
	if n > 0 {
		t.buf.Write(p[:n])
	}
	return n, err
}

func (t *teeReadCloser) Close() error { return t.src.Close() }

// alwaysGrantDepCoordinator is a process-local DependencyImageCoordinator: it
// grants every use lease and never runs GC. Dependency-image CROSS-PROCESS
// coordination through PostgreSQL is covered by the state/runtime coordination
// suites; this regression runs against an isolated Docker daemon with no shared
// database, and its contract is about BuildKit layer caching, not lease
// fencing.
type alwaysGrantDepCoordinator struct{}

func (alwaysGrantDepCoordinator) AcquireUse(
	context.Context, string,
) (DependencyImageLease, error) {
	return alwaysGrantDepLease{}, nil
}

func (alwaysGrantDepCoordinator) TryAcquireGC(
	context.Context, string,
) (DependencyImageLease, bool, error) {
	return nil, false, nil
}

type alwaysGrantDepLease struct{}

func (alwaysGrantDepLease) Verify(context.Context) error { return nil }
func (alwaysGrantDepLease) Release() error               { return nil }

// newTappedBuildManager constructs a production Manager (same client options
// NewManager installs, including the 100-continue expectation) and swaps in an
// otherwise identical client carrying the response-hook tap, so every build
// this Manager issues is observable. The original client is closed by cleanup.
func newTappedBuildManager(t *testing.T) (*Manager, *buildTap) {
	t.Helper()
	m, err := NewManager(testutil.DiscardLogger(), nil, "test-host",
		WithDependencyImageCoordinator(alwaysGrantDepCoordinator{}))
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	original := m.cli
	tap := &buildTap{}
	hooked, err := client.New(client.FromEnv,
		client.WithHTTPHeaders(map[string]string{"Expect": "100-continue"}),
		client.WithResponseHook(tap.hook))
	if err != nil {
		_ = m.Close()
		_ = original.Close()
		t.Fatalf("tapped docker client: %v", err)
	}
	m.cli = hooked
	t.Cleanup(func() {
		_ = m.Close()
		_ = original.Close()
	})
	return m, tap
}

// buildVertices decodes every moby.buildkit.trace aux message across the
// tapped /build response streams and merges the vertex updates (later updates
// refine the same digest; the Cached flag is sticky once set). It fails when no
// trace was captured at all, so a tap that silently observed nothing can never
// satisfy the cached-layer assertions.
func buildVertices(t *testing.T, blobs [][]byte) []*bkcontrol.Vertex {
	t.Helper()
	if len(blobs) == 0 {
		t.Fatal("no /build response was tapped for this build")
	}
	merged := make(map[string]*bkcontrol.Vertex)
	var order []string
	sawTrace := false

	readers := make([]io.Reader, 0, len(blobs))
	for _, b := range blobs {
		readers = append(readers, bytes.NewReader(b))
	}
	dec := json.NewDecoder(io.MultiReader(readers...))
	for {
		var msg jsonstream.Message
		if err := dec.Decode(&msg); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decode tapped build response: %v", err)
		}
		if msg.ID != "moby.buildkit.trace" || msg.Aux == nil {
			continue
		}
		sawTrace = true
		var payload string
		if err := json.Unmarshal(*msg.Aux, &payload); err != nil {
			t.Fatalf("decode buildkit trace aux wrapper: %v", err)
		}
		raw, err := base64.StdEncoding.DecodeString(payload)
		if err != nil {
			t.Fatalf("base64-decode buildkit trace: %v", err)
		}
		var status bkcontrol.StatusResponse
		if err := status.UnmarshalVT(raw); err != nil {
			t.Fatalf("unmarshal buildkit trace StatusResponse: %v", err)
		}
		for _, v := range status.Vertexes {
			if v == nil || v.Digest == "" {
				continue
			}
			cur, ok := merged[v.Digest]
			if !ok {
				merged[v.Digest] = v
				order = append(order, v.Digest)
				continue
			}
			if v.Name != "" {
				cur.Name = v.Name
			}
			if v.Cached {
				cur.Cached = true
			}
			if v.Completed != nil {
				cur.Completed = v.Completed
			}
			if v.Error != "" {
				cur.Error = v.Error
			}
		}
	}
	if !sawTrace {
		t.Fatalf("no BuildKit trace messages in %d tapped build response(s); "+
			"the tap did not observe a real BuildKit build", len(blobs))
	}
	out := make([]*bkcontrol.Vertex, 0, len(order))
	for _, digest := range order {
		out = append(out, merged[digest])
	}
	if len(out) == 0 {
		t.Fatal("BuildKit trace contained no vertices")
	}
	return out
}

// findVertex returns the single vertex whose name contains every fragment,
// failing with the full vertex list when it is missing (ambiguous matches fail
// too, so a fragment can never silently point at the wrong step).
func findVertex(t *testing.T, verts []*bkcontrol.Vertex, want ...string) *bkcontrol.Vertex {
	t.Helper()
	var found *bkcontrol.Vertex
	for _, v := range verts {
		match := true
		for _, w := range want {
			if !strings.Contains(v.Name, w) {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		if found != nil {
			t.Fatalf("multiple BuildKit vertices match %q:\n%s\n%s",
				want, truncateName(found.Name), truncateName(v.Name))
		}
		found = v
	}
	if found == nil {
		t.Fatalf("no BuildKit vertex whose name contains all of %q; vertices:\n%s",
			want, dumpVertexNames(verts))
	}
	return found
}

func dumpVertexNames(verts []*bkcontrol.Vertex) string {
	var b strings.Builder
	for _, v := range verts {
		b.WriteString("  - ")
		b.WriteString(truncateName(v.Name))
		if v.Cached {
			b.WriteString(" [cached]")
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func truncateName(name string) string {
	const max = 200
	if len(name) <= max {
		return name
	}
	return name[:max] + "...[truncated]"
}

// --- Image layer history -----------------------------------------------------

// imageLayerStep is one layer-carrying history entry of a built image, in
// BUILD order (oldest first), identified by its exact diffID.
type imageLayerStep struct {
	id        string
	createdBy string
}

// sourceReuseImageConfig is the subset of the image configuration docker save
// embeds: the chronological instruction history (with empty-layer metadata
// entries flagged) and the ordered rootfs diff_ids. The ImageHistory endpoint
// reports "<missing>" for BuildKit layer identities, so the saved config is the
// only place where a CreatedBy string and a concrete layer diffID line up.
type sourceReuseImageConfig struct {
	History []struct {
		CreatedBy  string `json:"created_by"`
		EmptyLayer bool   `json:"empty_layer"`
	} `json:"history"`
	RootFS struct {
		DiffIDs []string `json:"diff_ids"`
	} `json:"rootfs"`
}

// imageLayerSteps maps every non-empty history entry to its rootfs diffID
// through the saved image config, returning the steps in build order.
func imageLayerSteps(
	t *testing.T, ctx context.Context, cli *client.Client, ref string,
) []imageLayerStep {
	t.Helper()
	save, err := cli.ImageSave(ctx, []string{ref})
	if err != nil {
		t.Fatalf("save image %s: %v", ref, err)
	}
	defer save.Close()

	// Keep only small archive members: the manifest and the image config are
	// kilobytes, while layer blobs stream past untouched.
	const maxSmallFile = 4 << 20
	small := make(map[string][]byte)
	tr := tar.NewReader(save)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read image archive %s: %v", ref, err)
		}
		if hdr.Size > maxSmallFile {
			continue
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("read %s from image archive %s: %v", hdr.Name, ref, err)
		}
		small[hdr.Name] = data
	}

	manifestData, ok := small["manifest.json"]
	if !ok {
		t.Fatalf("image %s archive has no manifest.json", ref)
	}
	var manifests []savedImageManifest
	if err := json.Unmarshal(manifestData, &manifests); err != nil || len(manifests) == 0 {
		t.Fatalf("decode image %s manifest: %v", ref, err)
	}
	configData, ok := small[manifests[0].Config]
	if !ok {
		t.Fatalf("image %s archive misses its config %q", ref, manifests[0].Config)
	}
	var cfg sourceReuseImageConfig
	if err := json.Unmarshal(configData, &cfg); err != nil {
		t.Fatalf("decode image %s config: %v", ref, err)
	}

	steps := make([]imageLayerStep, 0, len(cfg.History))
	layer := 0
	for _, h := range cfg.History {
		if h.EmptyLayer {
			continue
		}
		if layer >= len(cfg.RootFS.DiffIDs) {
			t.Fatalf("image %s history has more layer entries than diff_ids", ref)
		}
		steps = append(steps, imageLayerStep{
			id:        cfg.RootFS.DiffIDs[layer],
			createdBy: h.CreatedBy,
		})
		layer++
	}
	if layer != len(cfg.RootFS.DiffIDs) {
		t.Fatalf("image %s pairs %d history layers with %d diff_ids",
			ref, layer, len(cfg.RootFS.DiffIDs))
	}
	return steps
}

// findLayerStep returns the index of the single layer whose CreatedBy contains
// every fragment.
func findLayerStep(t *testing.T, steps []imageLayerStep, want []string) int {
	t.Helper()
	found := -1
	for i, s := range steps {
		match := true
		for _, w := range want {
			if !strings.Contains(s.createdBy, w) {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		if found >= 0 {
			t.Fatalf("multiple layers match %q:\n%s\n%s",
				want, steps[found].createdBy, s.createdBy)
		}
		found = i
	}
	if found < 0 {
		var b strings.Builder
		for _, s := range steps {
			b.WriteString("  - ")
			b.WriteString(truncateName(s.createdBy))
			b.WriteByte('\n')
		}
		t.Fatalf("no layer whose history contains all of %q; history:\n%s", want, b.String())
	}
	return found
}

func imageIDAt(t *testing.T, ctx context.Context, cli *client.Client, ref string) string {
	t.Helper()
	insp, err := cli.ImageInspect(ctx, ref)
	if err != nil {
		t.Fatalf("inspect %s: %v", ref, err)
	}
	if insp.ID == "" {
		t.Fatalf("inspect %s: daemon returned no image ID", ref)
	}
	return insp.ID
}

// --- Shared scenario assertions ---------------------------------------------

// sourceOnlyReuseExpectations names the build steps one runtime's source-only
// rebuild must partition: the managed install (cached across the rebuild) and
// the source-sensitive steps (rebuilt).
type sourceOnlyReuseExpectations struct {
	// managedTrace/managedHistory identify the managed install step in the
	// BuildKit vertex stream and in the image history.
	managedTrace   []string
	managedHistory []string
	// sourceHistory identifies the whole-tree source COPY layer.
	sourceHistory []string
	// postSourceTrace/postSourceHistory identify steps that must be rebuilt
	// because they read (or follow) the copied source.
	postSourceTrace   [][]string
	postSourceHistory [][]string
}

// assertSourceOnlyCacheReuse is the shared Then: the source-only edit advanced
// the fingerprint, the dependency image kept its exact reference AND image ID,
// the managed install layer and its BuildKit vertex are reused from the first
// build, every source-sensitive layer changed, and the second build's trace
// reports the source-dependent steps as not cached.
func assertSourceOnlyCacheReuse(
	t *testing.T,
	ctx context.Context,
	cli *client.Client,
	tap *buildTap,
	first, second *Prepared,
	depIDAfterFirst string,
	want sourceOnlyReuseExpectations,
) {
	t.Helper()

	if second.Fingerprint == first.Fingerprint {
		t.Fatal("source-only edit did not advance the content fingerprint")
	}
	if first.Dependency == "" {
		t.Fatal("first preparation resolved no dependency image")
	}
	if second.Dependency != first.Dependency {
		t.Fatalf("dependency reference moved across a source-only edit: %q -> %q",
			first.Dependency, second.Dependency)
	}
	if got := imageIDAt(t, ctx, cli, second.Dependency); got != depIDAfterFirst {
		t.Fatalf("dependency image %s changed identity: %s -> %s",
			second.Dependency, depIDAfterFirst, got)
	}

	// Layer history, in build order: the managed install layer must come
	// BEFORE the source COPY layer, must be the exact reused layer from the
	// first build, and every source-sensitive layer must be new.
	firstSteps := imageLayerSteps(t, ctx, cli, first.Image)
	secondSteps := imageLayerSteps(t, ctx, cli, second.Image)
	firstIDs := make(map[string]bool, len(firstSteps))
	for _, s := range firstSteps {
		firstIDs[s.id] = true
	}

	managedIdx := findLayerStep(t, secondSteps, want.managedHistory)
	sourceIdx := findLayerStep(t, secondSteps, want.sourceHistory)
	if managedIdx > sourceIdx {
		t.Errorf("managed install layer (build index %d, %q) must precede the source "+
			"COPY layer (index %d, %q) so a source-only edit can keep it cached",
			managedIdx, secondSteps[managedIdx].createdBy,
			sourceIdx, secondSteps[sourceIdx].createdBy)
	}
	if !firstIDs[secondSteps[managedIdx].id] {
		t.Errorf("managed install layer %s was not reused from the first build "+
			"(first build layers: %d); it reinstalled after a source-only edit:\n%s",
			secondSteps[managedIdx].id, len(firstSteps), secondSteps[managedIdx].createdBy)
	}
	if firstIDs[secondSteps[sourceIdx].id] {
		t.Errorf("source COPY layer %s was reused although the source changed: %s",
			secondSteps[sourceIdx].id, secondSteps[sourceIdx].createdBy)
	}
	for _, fragments := range want.postSourceHistory {
		idx := findLayerStep(t, secondSteps, fragments)
		if idx == sourceIdx {
			t.Errorf("post-source step %q resolved to the source COPY layer itself", fragments)
		}
		if firstIDs[secondSteps[idx].id] {
			t.Errorf("source-sensitive layer %s was reused although the source changed: %s",
				secondSteps[idx].id, secondSteps[idx].createdBy)
		}
	}

	// BuildKit's own verdict on the SECOND (app-image) build: the managed
	// install vertex completed from cache, and each source-dependent vertex did
	// not. tap was reset before the second Prepare, so these blobs are that
	// build alone.
	verts := buildVertices(t, tap.snapshots())
	managedVertex := findVertex(t, verts, want.managedTrace...)
	if !managedVertex.Cached {
		t.Errorf("managed install vertex was not cached after a source-only edit:\n  %s",
			truncateName(managedVertex.Name))
	}
	for _, fragments := range want.postSourceTrace {
		v := findVertex(t, verts, fragments...)
		if v.Cached {
			t.Errorf("source-dependent vertex served from cache after a source-only edit:\n  %s",
				truncateName(v.Name))
		}
	}
}

// runWorkloadProbe runs cmd in a one-off container from image and returns its
// combined output, failing the test on a non-zero exit.
func runWorkloadProbe(
	t *testing.T, ctx context.Context, image string, cmd []string,
) string {
	t.Helper()
	out, err := runImageCommand(ctx, t, image, cmd)
	if err != nil {
		t.Fatalf("workload probe on %s failed: %v\noutput:\n%s", image, err, out)
	}
	return out
}

// --- Python ------------------------------------------------------------------

// TestIntegrationSourceOnlyEditReusesManagedInstallPython is the Python
// regression for the baked-source build order. Given a Python app with a real
// dependency layer and the full managed OTel install, when a source-only edit
// triggers a rebuild through the real Manager.Prepare -> BuildKit path, then
// the dependency image is byte-identical, the managed install layer is served
// from cache (BuildKit trace and reused diffID), the source COPY layer and the
// plan-file layers after it are rebuilt, and the workload runs the edited
// source with its managed install intact.
func TestIntegrationSourceOnlyEditReusesManagedInstallPython(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	nonce := strconv.FormatInt(time.Now().UnixNano(), 36)
	appName := testutil.UniqueName(t, "src-only-py")
	t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+appName))

	dir := t.TempDir()
	fn := newAppFromTemplate(t, appName, dir, `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	// The nonce (app name comment + handler marker) keeps this run's dependency
	// fingerprint and app fingerprint unique, so both builds execute real work
	// even against a warm daemon: the first build's managed-install vertex has a
	// dependency base no earlier run produced.
	writeFile(t, dir, "requirements.txt", "# "+appName+"-"+nonce+"\nsix==1.16.0\n")
	writePythonHandler := func(marker string) {
		writeFile(t, dir, "handler.py",
			"import six\n"+
				"import opentelemetry.sdk\n"+
				"\n"+
				"def run(event, context):\n"+
				"    print('"+marker+" six ' + six.__version__)\n")
	}
	writePythonHandler("py V1-" + nonce)

	expectations := sourceOnlyReuseExpectations{
		managedTrace:   []string{"uv pip install --system --no-cache", "opentelemetry"},
		managedHistory: []string{"uv pip install --system --no-cache", "opentelemetry"},
		sourceHistory:  []string{"--chown=10001:10001 . /app"},
		postSourceHistory: [][]string{
			{"COPY", "relay/bootstrap.py"},
		},
	}

	m, tap := newTappedBuildManager(t)

	// First build.
	first, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("first prepare: %v", err)
	}
	if !strings.HasPrefix(first.Dependency, "relay-dep-") {
		t.Fatalf("dependency = %q, want a relay-dep-* layer", first.Dependency)
	}
	depRef := first.Dependency
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, depRef)
	})
	depIDAfterFirst := imageIDAt(t, ctx, cli, depRef)
	firstSteps := imageLayerSteps(t, ctx, cli, first.Image)
	findLayerStep(t, firstSteps, expectations.managedHistory)
	findLayerStep(t, firstSteps, expectations.sourceHistory)
	firstVerts := buildVertices(t, tap.snapshots())
	managedFirst := findVertex(t, firstVerts, expectations.managedTrace...)
	t.Logf("first build managed install vertex cached=%v (unique dependency base %s)",
		managedFirst.Cached, depRef)

	// The workload must run the v1 source before the edit, proving the probe
	// really executes this image.
	out := runWorkloadProbe(t, ctx, first.Image, []string{
		"python", "-c",
		"import handler; handler.run({'status': 'COMPLETED'}, None)",
	})
	if !strings.Contains(out, "py V1-"+nonce) || !strings.Contains(out, "six 1.16.0") {
		t.Fatalf("first workload output = %q, want the v1 marker and the six dependency", out)
	}

	// Source-only edit: only handler.py changes; manifests stay byte-identical.
	writePythonHandler("py V2-" + nonce)
	tap.reset()

	second, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("second prepare: %v", err)
	}
	assertSourceOnlyCacheReuse(t, ctx, cli, tap, first, second,
		depIDAfterFirst, expectations)

	out = runWorkloadProbe(t, ctx, second.Image, []string{
		"python", "-c",
		"import handler; handler.run({'status': 'COMPLETED'}, None)",
	})
	if !strings.Contains(out, "py V2-"+nonce) || !strings.Contains(out, "six 1.16.0") {
		t.Fatalf("second workload output = %q, want the edited v2 marker and the six dependency",
			out)
	}
}

// --- Node.js -----------------------------------------------------------------

// TestIntegrationSourceOnlyEditReusesManagedInstallNodeJS is the Node
// JavaScript counterpart. The frozen private OTel tree install (and its staged
// manifest/lock) must stay cached across a source-only edit, while the /app
// API link — which must run after the source COPY so a vendored node_modules
// cannot win — is rebuilt with the source. The workload statically imports
// @opentelemetry/api through the post-source link, proving the split install
// still resolves at runtime.
func TestIntegrationSourceOnlyEditReusesManagedInstallNodeJS(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	nonce := strconv.FormatInt(time.Now().UnixNano(), 36)
	appName := testutil.UniqueName(t, "src-only-node-js")
	t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+appName))

	dir := t.TempDir()
	fn := newAppFromTemplate(t, appName, dir, `
runtime: nodejs24.x
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	// A per-run unique manifest field keeps this run's dependency fingerprint
	// unique, so the first build owns a dependency base no earlier run produced
	// and both builds' managed-install vertices are attributable to THIS run.
	// pnpm ignores unknown package.json fields, and the lock stays valid.
	writeFile(t, dir, "package.json",
		`{"type":"module","relay-test-nonce":"`+nonce+`","dependencies":{"picocolors":"^1.0.0"}}`)
	writeFile(t, dir, "pnpm-lock.yaml", nodePnpmLockPicocolors)
	writeNodeHandler := func(marker string) {
		writeFile(t, dir, "handler.js",
			"import colors from \"picocolors\";\n"+
				"import { context as otelContext } from \"@opentelemetry/api\";\n"+
				"\n"+
				"export function run(event, context) {\n"+
				"  console.log(colors.red(\""+marker+" otel \" + typeof otelContext));\n"+
				"}\n")
	}
	writeNodeHandler("js V1-" + nonce)

	expectations := sourceOnlyReuseExpectations{
		managedTrace:   []string{"pnpm install -C /relay/otel", "--frozen-lockfile"},
		managedHistory: []string{"pnpm install -C /relay/otel", "--frozen-lockfile"},
		sourceHistory:  []string{"--chown=10001:10001 . /app"},
		postSourceTrace: [][]string{
			{"ln -s /relay/otel"},
		},
		postSourceHistory: [][]string{
			{"COPY", "relay/bootstrap.mjs"},
			{"ln -s /relay/otel"},
		},
	}

	m, tap := newTappedBuildManager(t)

	first, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("first prepare: %v", err)
	}
	if !strings.HasPrefix(first.Dependency, "relay-dep-") {
		t.Fatalf("dependency = %q, want a relay-dep-* layer", first.Dependency)
	}
	depRef := first.Dependency
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, depRef)
	})
	depIDAfterFirst := imageIDAt(t, ctx, cli, depRef)
	firstSteps := imageLayerSteps(t, ctx, cli, first.Image)
	findLayerStep(t, firstSteps, expectations.managedHistory)
	findLayerStep(t, firstSteps, expectations.sourceHistory)
	firstVerts := buildVertices(t, tap.snapshots())
	managedFirst := findVertex(t, firstVerts, expectations.managedTrace...)
	t.Logf("first build managed install vertex cached=%v (unique dependency base %s)",
		managedFirst.Cached, depRef)

	out := runWorkloadProbe(t, ctx, first.Image, nodeEvalProbe())
	assertNodeWorkloadOutput(t, out, "js V1-"+nonce)

	writeNodeHandler("js V2-" + nonce)
	tap.reset()

	second, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("second prepare: %v", err)
	}
	assertSourceOnlyCacheReuse(t, ctx, cli, tap, first, second,
		depIDAfterFirst, expectations)

	out = runWorkloadProbe(t, ctx, second.Image, nodeEvalProbe())
	assertNodeWorkloadOutput(t, out, "js V2-"+nonce)
}

// nodeEvalProbe runs the image's own runtime against the baked handler: the
// handler's static imports resolve picocolors from the dependency layer and
// @opentelemetry/api through the managed post-source link, and its console
// output carries the version marker plus the imported API's type.
func nodeEvalProbe() []string {
	return []string{
		"node", "--input-type=module", "-e",
		`const m = await import("/app/handler.js"); await m.run({event_id: "1"}, {});`,
	}
}

func assertNodeWorkloadOutput(t *testing.T, out, marker string) {
	t.Helper()
	if !strings.Contains(out, marker) {
		t.Errorf("workload output = %q, want marker %q", out, marker)
	}
	if !strings.Contains(out, "otel object") {
		t.Errorf("workload output = %q, want the managed @opentelemetry/api import "+
			"(\"otel object\") resolved through the post-source link", out)
	}
}

// --- TypeScript --------------------------------------------------------------

// TestIntegrationSourceOnlyEditReusesManagedInstallTypeScript adds the
// TypeScript shape: the baked esbuild install/compile RUN reads the copied
// source, so it must rebuild after a source-only edit while the managed OTel
// install still comes from cache. The workload runs the build-time-generated
// .mjs handler, proving the post-source compile output ships in the image.
func TestIntegrationSourceOnlyEditReusesManagedInstallTypeScript(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	nonce := strconv.FormatInt(time.Now().UnixNano(), 36)
	appName := testutil.UniqueName(t, "src-only-node-ts")
	t.Cleanup(cleanupImagePrefixes(cli, relayRepoPrefix+appName))

	dir := t.TempDir()
	fn := newAppFromTemplate(t, appName, dir, `
runtime: nodejs24.x
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "package.json",
		`{"type":"module","relay-test-nonce":"`+nonce+`","dependencies":{"picocolors":"^1.0.0"}}`)
	writeFile(t, dir, "pnpm-lock.yaml", nodePnpmLockPicocolors)
	writeTSHandler := func(marker string) {
		writeFile(t, dir, "handler.ts",
			"import colors from \"picocolors\";\n"+
				"\n"+
				"export function run(event: unknown, _context: unknown): void {\n"+
				"  console.log(colors.red(\""+marker+"\"));\n"+
				"}\n")
	}
	writeTSHandler("ts V1-" + nonce)

	expectations := sourceOnlyReuseExpectations{
		managedTrace:   []string{"pnpm install -C /relay/otel", "--frozen-lockfile"},
		managedHistory: []string{"pnpm install -C /relay/otel", "--frozen-lockfile"},
		sourceHistory:  []string{"--chown=10001:10001 . /app"},
		postSourceTrace: [][]string{
			{"ln -s /relay/otel"},
			{"pnpm add -C /tmp/relay-esbuild"},
		},
		postSourceHistory: [][]string{
			{"COPY", "relay/bootstrap.mjs"},
			{"pnpm add -C /tmp/relay-esbuild"},
		},
	}

	m, tap := newTappedBuildManager(t)

	first, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("first prepare: %v", err)
	}
	if !strings.HasPrefix(first.Dependency, "relay-dep-") {
		t.Fatalf("dependency = %q, want a relay-dep-* layer", first.Dependency)
	}
	depRef := first.Dependency
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, depRef)
	})
	depIDAfterFirst := imageIDAt(t, ctx, cli, depRef)
	firstSteps := imageLayerSteps(t, ctx, cli, first.Image)
	findLayerStep(t, firstSteps, expectations.managedHistory)
	findLayerStep(t, firstSteps, expectations.sourceHistory)
	findLayerStep(t, firstSteps, []string{"pnpm add -C /tmp/relay-esbuild"})
	firstVerts := buildVertices(t, tap.snapshots())
	managedFirst := findVertex(t, firstVerts, expectations.managedTrace...)
	t.Logf("first build managed install vertex cached=%v (unique dependency base %s)",
		managedFirst.Cached, depRef)

	out := runWorkloadProbe(t, ctx, first.Image, tsEvalProbe())
	if !strings.Contains(out, "ts V1-"+nonce) {
		t.Fatalf("first workload output = %q, want the v1 TypeScript marker", out)
	}

	writeTSHandler("ts V2-" + nonce)
	tap.reset()

	second, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("second prepare: %v", err)
	}
	assertSourceOnlyCacheReuse(t, ctx, cli, tap, first, second,
		depIDAfterFirst, expectations)

	out = runWorkloadProbe(t, ctx, second.Image, tsEvalProbe())
	if !strings.Contains(out, "ts V2-"+nonce) {
		t.Fatalf("second workload output = %q, want the edited v2 TypeScript marker", out)
	}
}

// tsEvalProbe imports the build-time-generated .mjs beside handler.ts (the
// bootstrap's extension order prefers it), exercising the post-source esbuild
// compile output plus the dependency-layer import.
func tsEvalProbe() []string {
	return []string{
		"node", "--input-type=module", "-e",
		`const m = await import("/app/handler.mjs"); await m.run({event_id: "1"}, {});`,
	}
}
