//go:build integration

package runtime

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/source"
	"relay/internal/testutil"
)

type savedImageManifest struct {
	Config string   `json:"Config"`
	Layers []string `json:"Layers"`
}

type savedImageConfig struct {
	History []savedImageHistory `json:"history"`
}

type savedImageHistory struct {
	CreatedBy  string `json:"created_by"`
	EmptyLayer bool   `json:"empty_layer"`
}

type savedImageLayerSummary struct {
	names                      []string
	files                      map[string]map[string]int64
	layerArchiveBytes          int64
	ownershipLayerBytes        int64
	ownershipRepeatedFiles     int
	ownershipRepeatedFileBytes int64
}

func TestManagedNodeImageDoesNotDuplicateDependencyPayload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeOwnershipAuditFile(t, dir, "template.yaml", `runtime: nodejs24.x
events:
  - handler: index.run
    pattern:
      event: [audit]
`)
	writeOwnershipAuditFile(t, dir, "index.js", `
import Fastify from "fastify";

export function run() {
  return Fastify().version;
}
`)
	privateDir := filepath.Join(dir, "private")
	if err := os.Mkdir(privateDir, 0o700); err != nil {
		t.Fatalf("create restrictive source directory: %v", err)
	}
	nestedDir := filepath.Join(privateDir, "nested")
	if err := os.Mkdir(nestedDir, 0o750); err != nil {
		t.Fatalf("create nested source directory: %v", err)
	}
	if err := os.Mkdir(filepath.Join(nestedDir, "volume"), 0o750); err != nil {
		t.Fatalf("create source volume destination: %v", err)
	}
	if err := os.WriteFile(
		filepath.Join(nestedDir, "secret.js"),
		[]byte("export const secret = 'readable';\n"),
		0o600,
	); err != nil {
		t.Fatalf("write restrictive source file: %v", err)
	}
	for _, name := range []string{"package.json", "pnpm-lock.yaml"} {
		content, err := os.ReadFile(filepath.Join(
			"../../examples/apps/users-api-node", name,
		))
		if err != nil {
			t.Fatalf("read fixture %s: %v", name, err)
		}
		writeOwnershipAuditFile(t, dir, name, string(content))
	}

	appName := testutil.UniqueName(t, "own-layer-node")
	fn := app.App{
		Name: appName,
		Dir:  dir,
		Template: &app.Template{
			Runtime: "nodejs24.x",
			Events:  []app.EventRule{{Handler: "index.run"}},
		},
	}
	coord := stateDepCoordinator{st: testutil.OpenState(
		t, testutil.NewStateDSN(t),
	)}
	manager, err := NewManager(
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		nil,
		"ownership-layer-test",
		WithDependencyImageCoordinator(coord),
		WithLifecycleContext(ctx),
	)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	prepared, err := manager.Prepare(ctx, fn)
	if err != nil {
		_ = manager.Close()
		t.Fatalf("prepare managed Node image: %v", err)
	}
	defer func() {
		prepared.ReleaseLease()
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer cleanupCancel()
		cleanupImage(manager.cli, cleanupCtx, prepared.Image)
		// The relay-dep-* dependency image is shared by content fingerprint
		// across tests and workers; it stays cached under the dependency
		// lease instead of being removed here.
		if err := manager.Close(); err != nil {
			t.Errorf("close manager: %v", err)
		}
	}()
	runNodeImageAsReadOnlyUser(t, ctx, manager.cli, prepared.Image)

	if prepared.Dependency == "" {
		t.Fatal("Node fixture did not produce a dependency image")
	}
	dependency := saveImageLayers(
		t, ctx, manager, prepared.Dependency, nil,
	)
	if len(dependency.names) == 0 {
		t.Fatal("dependency image has no layers")
	}
	t.Logf("dependency pnpm payload paths=%d", len(dependency.files))
	foundFastify := false
	for name := range dependency.files {
		if strings.Contains(name, "/node_modules/.pnpm/fastify@") {
			foundFastify = true
			break
		}
	}
	if !foundFastify {
		t.Fatal("dependency image did not contain the Fastify fixture")
	}

	spec, err := lookup(fn.Template.Runtime)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := engineFor(spec)
	if err != nil {
		t.Fatal(err)
	}
	baselinePlan, err := engine.Plan(spec, dir, templateHandlers(fn))
	if err != nil {
		t.Fatalf("plan former-ownership baseline: %v", err)
	}
	baselinePlan.BaseImage = prepared.Dependency
	baselinePlan.TargetArch = arch
	// The baseline reuses the engine's cache mounts, which the renderer only
	// emits with an app-scoped namespace; use the same namespace production
	// derives so the baseline differs from the optimized image only in ownership.
	baselinePlan.CacheNamespace = cacheNamespace(appName)
	// The dependency image no longer carries uv/pnpm, so the baseline keeps the
	// engine's tool declarations (and their toolchain stage) exactly as
	// production does; it differs from the optimized image only in ownership.
	baselinePlan.ToolchainBaseImage = spec.BaseImage
	baselinePlan.CopyOwner = ""
	baselinePlan.Install = append(
		baselinePlan.Install,
		"chown -R 10001:10001 /app /relay",
	)
	if !strings.Contains(strings.Join(baselinePlan.Install, "\n"),
		"chown -R 10001:10001 /app /relay") {
		t.Fatal("baseline does not restore the former ownership behavior")
	}
	baselineRef := fmt.Sprintf(
		"relay-audit-phase2-node:%d", time.Now().UnixNano(),
	)
	selection, err := source.ForDir(dir)
	if err != nil {
		t.Fatalf("select source: %v", err)
	}
	snapshot, err := app.CaptureSourceSnapshotIn(
		manager.buildTempParent(), selection,
	)
	if err != nil {
		t.Fatalf("capture baseline source: %v", err)
	}
	defer snapshot.Discard()
	_, err = manager.runImageBuild(
		ctx,
		appName,
		baselineRef,
		func(buildCtx context.Context, sessionID string) error {
			return buildImage(
				buildCtx,
				manager.cli,
				appName,
				baselinePlan,
				baselineRef,
				nil,
				snapshot,
				nil,
				true,
				sessionID,
			)
		},
	)
	if err != nil {
		t.Fatalf("build former-ownership baseline: %v", err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer cleanupCancel()
		cleanupImage(manager.cli, cleanupCtx, baselineRef)
	}()

	optimized := saveImageLayers(
		t, ctx, manager, prepared.Image, dependency.names,
	)
	baseline := saveImageLayers(
		t, ctx, manager, baselineRef, dependency.names,
	)
	duplicates := 0
	var duplicateBytes int64
	for name, hashes := range optimized.files {
		for hash, size := range hashes {
			if _, found := dependency.files[name][hash]; found {
				duplicates++
				duplicateBytes += size
			}
		}
	}
	if duplicates != 0 {
		t.Fatalf(
			"application layers repeat %d unchanged regular dependency files (%d bytes)",
			duplicates, duplicateBytes,
		)
	}
	baselineDuplicates := 0
	var baselineDuplicateBytes int64
	for name, hashes := range baseline.files {
		for hash, size := range hashes {
			if _, found := dependency.files[name][hash]; found {
				baselineDuplicates++
				baselineDuplicateBytes += size
			}
		}
	}
	if baselineDuplicates == 0 {
		t.Fatal("former ownership baseline did not repeat dependency payload")
	}
	if baseline.ownershipLayerBytes == 0 {
		t.Fatal("former ownership baseline has no ownership layer")
	}
	if optimized.ownershipLayerBytes != 0 {
		t.Fatalf(
			"optimized image has an ownership layer of %d bytes",
			optimized.ownershipLayerBytes,
		)
	}
	if baseline.ownershipRepeatedFiles == 0 {
		t.Fatal("baseline ownership layer repeated no /app or /relay payload")
	}
	if optimized.ownershipRepeatedFiles != 0 {
		t.Fatalf(
			"optimized image repeats %d /app or /relay files (%d bytes) in an ownership layer",
			optimized.ownershipRepeatedFiles,
			optimized.ownershipRepeatedFileBytes,
		)
	}
	baselineInspect, err := manager.cli.ImageInspect(ctx, baselineRef)
	if err != nil {
		t.Fatalf("inspect former-ownership image: %v", err)
	}
	optimizedInspect, err := manager.cli.ImageInspect(ctx, prepared.Image)
	if err != nil {
		t.Fatalf("inspect optimized image: %v", err)
	}
	history, err := manager.cli.ImageHistory(ctx, baselineRef)
	if err != nil {
		t.Fatalf("read former-ownership image history: %v", err)
	}
	for _, layer := range history.Items {
		if strings.Contains(
			layer.CreatedBy, "chown -R 10001:10001 /app /relay",
		) {
			t.Logf("former ownership history layer size=%d", layer.Size)
		}
	}
	t.Logf(
		"dependency layers=%d; baseline logical size=%d app-only layers=%d app-only layer bytes=%d ownership layer bytes=%d ownership repeated files=%d ownership repeated payload bytes=%d repeated dependency files=%d repeated dependency payload bytes=%d; optimized logical size=%d app-only layers=%d app-only layer bytes=%d ownership layer bytes=%d ownership repeated files=%d ownership repeated payload bytes=%d repeated dependency files=%d repeated dependency payload bytes=%d",
		len(dependency.names),
		baselineInspect.Size, len(baseline.names),
		baseline.layerArchiveBytes, baseline.ownershipLayerBytes,
		baseline.ownershipRepeatedFiles, baseline.ownershipRepeatedFileBytes,
		baselineDuplicates, baselineDuplicateBytes,
		optimizedInspect.Size, len(optimized.names),
		optimized.layerArchiveBytes, optimized.ownershipLayerBytes,
		optimized.ownershipRepeatedFiles,
		optimized.ownershipRepeatedFileBytes,
		duplicates, duplicateBytes,
	)
}

func TestManagedPythonImageOwnershipMeasurement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeOwnershipAuditFile(t, dir, "template.yaml", `runtime: python3.14
events:
  - handler: handler.run
    pattern:
      event: [audit]
`)
	writeOwnershipAuditFile(t, dir, "handler.py", `
import requests

def run(event, context):
    return requests.__version__
`)
	writeOwnershipAuditFile(t, dir, "requirements.txt", "requests==2.32.5\n")

	appName := testutil.UniqueName(t, "own-layer-python")
	fn := app.App{
		Name: appName,
		Dir:  dir,
		Template: &app.Template{
			Runtime: "python3.14",
			Events:  []app.EventRule{{Handler: "handler.run"}},
		},
	}
	coord := stateDepCoordinator{st: testutil.OpenState(
		t, testutil.NewStateDSN(t),
	)}
	manager, err := NewManager(
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		nil,
		"ownership-layer-test",
		WithDependencyImageCoordinator(coord),
		WithLifecycleContext(ctx),
	)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	prepared, err := manager.Prepare(ctx, fn)
	if err != nil {
		_ = manager.Close()
		t.Fatalf("prepare managed Python image: %v", err)
	}
	defer func() {
		prepared.ReleaseLease()
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer cleanupCancel()
		cleanupImage(manager.cli, cleanupCtx, prepared.Image)
		// The relay-dep-* dependency image is shared by content fingerprint
		// across tests and workers; it stays cached under the dependency
		// lease instead of being removed here.
		if err := manager.Close(); err != nil {
			t.Errorf("close manager: %v", err)
		}
	}()
	runPythonImageAsReadOnlyUser(t, ctx, manager.cli, prepared.Image)

	spec, err := lookup(fn.Template.Runtime)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := engineFor(spec)
	if err != nil {
		t.Fatal(err)
	}
	baselinePlan, err := engine.Plan(spec, dir, templateHandlers(fn))
	if err != nil {
		t.Fatalf("plan former-ownership baseline: %v", err)
	}
	baselinePlan.BaseImage = prepared.Dependency
	baselinePlan.TargetArch = arch
	// The baseline reuses the engine's cache mounts, which the renderer only
	// emits with an app-scoped namespace; use the same namespace production
	// derives so the baseline differs from the optimized image only in ownership.
	baselinePlan.CacheNamespace = cacheNamespace(appName)
	// The dependency image no longer carries uv/pnpm, so the baseline keeps the
	// engine's tool declarations (and their toolchain stage) exactly as
	// production does; it differs from the optimized image only in ownership.
	baselinePlan.ToolchainBaseImage = spec.BaseImage
	baselinePlan.CopyOwner = ""
	baselinePlan.Install = append(
		baselinePlan.Install,
		"chown -R 10001:10001 /app /relay",
	)
	if !strings.Contains(strings.Join(baselinePlan.Install, "\n"),
		"chown -R 10001:10001 /app /relay") {
		t.Fatal("baseline does not restore the former ownership behavior")
	}
	baselineRef := fmt.Sprintf(
		"relay-audit-phase2-python:%d", time.Now().UnixNano(),
	)
	selection, err := source.ForDir(dir)
	if err != nil {
		t.Fatalf("select source: %v", err)
	}
	snapshot, err := app.CaptureSourceSnapshotIn(
		manager.buildTempParent(), selection,
	)
	if err != nil {
		t.Fatalf("capture baseline source: %v", err)
	}
	defer snapshot.Discard()
	_, err = manager.runImageBuild(
		ctx,
		appName,
		baselineRef,
		func(buildCtx context.Context, sessionID string) error {
			return buildImage(
				buildCtx,
				manager.cli,
				appName,
				baselinePlan,
				baselineRef,
				nil,
				snapshot,
				nil,
				true,
				sessionID,
			)
		},
	)
	if err != nil {
		t.Fatalf("build former-ownership baseline: %v", err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer cleanupCancel()
		cleanupImage(manager.cli, cleanupCtx, baselineRef)
	}()

	dependency := saveImageLayers(
		t, ctx, manager, prepared.Dependency, nil,
	)
	baseline := saveImageLayers(
		t, ctx, manager, baselineRef, dependency.names,
	)
	optimized := saveImageLayers(
		t, ctx, manager, prepared.Image, dependency.names,
	)
	if baseline.ownershipLayerBytes == 0 {
		t.Fatal("former ownership baseline has no ownership layer")
	}
	if optimized.ownershipLayerBytes != 0 {
		t.Fatalf(
			"optimized image has an ownership layer of %d bytes",
			optimized.ownershipLayerBytes,
		)
	}
	if baseline.ownershipRepeatedFiles == 0 {
		t.Fatal("baseline ownership layer repeated no /app or /relay payload")
	}
	if optimized.ownershipRepeatedFiles != 0 {
		t.Fatalf(
			"optimized image repeats %d /app or /relay files (%d bytes) in an ownership layer",
			optimized.ownershipRepeatedFiles,
			optimized.ownershipRepeatedFileBytes,
		)
	}
	baselineInspect, err := manager.cli.ImageInspect(ctx, baselineRef)
	if err != nil {
		t.Fatalf("inspect former-ownership image: %v", err)
	}
	optimizedInspect, err := manager.cli.ImageInspect(ctx, prepared.Image)
	if err != nil {
		t.Fatalf("inspect optimized image: %v", err)
	}
	t.Logf(
		"dependency layers=%d; baseline logical size=%d app-only layers=%d app-only layer bytes=%d ownership layer bytes=%d ownership repeated files=%d ownership repeated payload bytes=%d; optimized logical size=%d app-only layers=%d app-only layer bytes=%d ownership layer bytes=%d ownership repeated files=%d ownership repeated payload bytes=%d",
		len(dependency.names),
		baselineInspect.Size, len(baseline.names),
		baseline.layerArchiveBytes, baseline.ownershipLayerBytes,
		baseline.ownershipRepeatedFiles, baseline.ownershipRepeatedFileBytes,
		optimizedInspect.Size, len(optimized.names),
		optimized.layerArchiveBytes, optimized.ownershipLayerBytes,
		optimized.ownershipRepeatedFiles,
		optimized.ownershipRepeatedFileBytes,
	)
}

func runNodeImageAsReadOnlyUser(
	t *testing.T,
	ctx context.Context,
	cli *client.Client,
	image string,
) {
	t.Helper()
	created, err := cli.ContainerCreate(ctx, client.ContainerCreateOptions{
		Config: &container.Config{
			Image:      image,
			User:       "10001:10001",
			WorkingDir: "/app",
			Entrypoint: []string{"node"},
			Cmd: []string{"-e", "Promise.all([" +
				"import('fastify'),import('./private/nested/secret.js')," +
				"import('node:fs')" +
				"]).then(([{default: Fastify},{secret},{writeFileSync," +
				"accessSync,constants}]) => {" +
				"if (secret !== 'readable' || !Fastify || " +
				"process.getuid() !== 10001) process.exit(1);" +
				"accessSync('/relay/bootstrap.mjs', constants.R_OK);" +
				"for (const path of ['/tmp','/run','/var/cache'," +
				"'/app/private/nested/volume']) {" +
				"writeFileSync(path + '/phase2', 'ok')" +
				"}" +
				"})"},
		},
		HostConfig: &container.HostConfig{
			ReadonlyRootfs: true,
			NetworkMode:    "none",
			CapDrop:        []string{"ALL"},
			SecurityOpt:    []string{"no-new-privileges:true"},
			Mounts: []mount.Mount{
				{Type: mount.TypeVolume, Target: "/tmp"},
				{Type: mount.TypeVolume, Target: "/run"},
				{Type: mount.TypeVolume, Target: "/var/cache"},
				{
					Type:   mount.TypeVolume,
					Target: "/app/private/nested/volume",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("create read-only non-root probe: %v", err)
	}
	defer func() { _ = removeContainer(cli, created.ID) }()
	if _, err := cli.ContainerStart(
		ctx, created.ID, client.ContainerStartOptions{},
	); err != nil {
		t.Fatalf("start read-only non-root probe: %v", err)
	}
	wait := cli.ContainerWait(ctx, created.ID, client.ContainerWaitOptions{
		Condition: container.WaitConditionNotRunning,
	})
	select {
	case result := <-wait.Result:
		if result.Error != nil {
			t.Fatalf("read-only non-root probe: %s", result.Error.Message)
		}
		if result.StatusCode != 0 {
			logs, _ := readContainerLogs(ctx, cli, created.ID)
			t.Fatalf(
				"read-only non-root probe exited %d: %s",
				result.StatusCode, logs,
			)
		}
	case err := <-wait.Error:
		t.Fatalf("wait for read-only non-root probe: %v", err)
	case <-ctx.Done():
		t.Fatalf("read-only non-root probe: %v", ctx.Err())
	}
}

func runPythonImageAsReadOnlyUser(
	t *testing.T,
	ctx context.Context,
	cli *client.Client,
	image string,
) {
	t.Helper()
	created, err := cli.ContainerCreate(ctx, client.ContainerCreateOptions{
		Config: &container.Config{
			Image:      image,
			User:       "10001:10001",
			WorkingDir: "/app",
			Entrypoint: []string{"python"},
			Cmd: []string{"-c", "import os, pathlib, requests; " +
				"assert os.getuid() == 10001; " +
				"assert requests.__version__ == '2.32.5'; " +
				"pathlib.Path('/relay/bootstrap.py').read_text(); " +
				"[pathlib.Path(p, 'phase2').write_text('ok') for p in " +
				"('/tmp', '/run', '/var/cache')]"},
		},
		HostConfig: &container.HostConfig{
			ReadonlyRootfs: true,
			NetworkMode:    "none",
			CapDrop:        []string{"ALL"},
			SecurityOpt:    []string{"no-new-privileges:true"},
			Mounts: []mount.Mount{
				{Type: mount.TypeVolume, Target: "/tmp"},
				{Type: mount.TypeVolume, Target: "/run"},
				{Type: mount.TypeVolume, Target: "/var/cache"},
			},
		},
	})
	if err != nil {
		t.Fatalf("create Python read-only non-root probe: %v", err)
	}
	defer func() { _ = removeContainer(cli, created.ID) }()
	if _, err := cli.ContainerStart(
		ctx, created.ID, client.ContainerStartOptions{},
	); err != nil {
		t.Fatalf("start Python read-only non-root probe: %v", err)
	}
	wait := cli.ContainerWait(ctx, created.ID, client.ContainerWaitOptions{
		Condition: container.WaitConditionNotRunning,
	})
	select {
	case result := <-wait.Result:
		if result.Error != nil {
			t.Fatalf("Python read-only non-root probe: %s", result.Error.Message)
		}
		if result.StatusCode != 0 {
			logs, _ := readContainerLogs(ctx, cli, created.ID)
			t.Fatalf(
				"Python read-only non-root probe exited %d: %s",
				result.StatusCode, logs,
			)
		}
	case err := <-wait.Error:
		t.Fatalf("wait for Python read-only non-root probe: %v", err)
	case <-ctx.Done():
		t.Fatalf("Python read-only non-root probe: %v", ctx.Err())
	}
}

func saveImageLayers(
	t *testing.T,
	ctx context.Context,
	manager *Manager,
	image string,
	inheritedLayers []string,
) savedImageLayerSummary {
	t.Helper()

	archive, err := manager.cli.ImageSave(ctx, []string{image})
	if err != nil {
		t.Fatalf("save image %s: %v", image, err)
	}
	defer archive.Close()

	root, err := os.MkdirTemp("", "relay-layer-audit-")
	if err != nil {
		t.Fatalf("create image archive directory: %v", err)
	}
	defer os.RemoveAll(root)

	outer := tar.NewReader(archive)
	for {
		header, err := outer.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read image archive: %v", err)
		}
		if header.Typeflag != tar.TypeReg &&
			header.Typeflag != tar.TypeRegA {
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
		t.Fatalf("read image manifest: %v", err)
	}
	var manifests []savedImageManifest
	if err := json.Unmarshal(manifestBytes, &manifests); err != nil {
		t.Fatalf("decode image manifest: %v", err)
	}
	if len(manifests) != 1 {
		t.Fatalf("image manifest entries = %d, want one", len(manifests))
	}
	layerNames := manifests[0].Layers
	layerPaths := make(map[string]string, len(layerNames))
	for _, name := range layerNames {
		layerPaths[name] = name
	}
	appOnlyLayers := layerNames
	if len(inheritedLayers) > 0 {
		if len(layerNames) <= len(inheritedLayers) {
			t.Fatalf(
				"application layer count %d does not exceed dependency count %d",
				len(layerNames), len(inheritedLayers),
			)
		}
		for i, inherited := range inheritedLayers {
			if layerNames[i] != inherited {
				t.Fatalf(
					"application layer %d = %q, want inherited dependency layer %q",
					i, layerNames[i], inherited,
				)
			}
		}
		appOnlyLayers = layerNames[len(inheritedLayers):]
	}
	configBytes, err := os.ReadFile(filepath.Join(
		root, filepath.FromSlash(manifests[0].Config),
	))
	if err != nil {
		t.Fatalf("read image config: %v", err)
	}
	var imageConfig savedImageConfig
	if err := json.Unmarshal(configBytes, &imageConfig); err != nil {
		t.Fatalf("decode image config: %v", err)
	}
	var ownershipLayerBytes int64
	ownershipLayerIndex := -1
	layerIndex := 0
	for _, entry := range imageConfig.History {
		if entry.EmptyLayer {
			continue
		}
		if strings.Contains(
			entry.CreatedBy, "chown -R 10001:10001 /app /relay",
		) && layerIndex < len(layerNames) {
			info, err := os.Stat(filepath.Join(
				root, filepath.FromSlash(layerPaths[layerNames[layerIndex]]),
			))
			if err != nil {
				t.Fatalf("stat ownership layer: %v", err)
			}
			ownershipLayerBytes = info.Size()
			ownershipLayerIndex = layerIndex
		}
		layerIndex++
	}
	files := make(map[string]map[string]int64)
	previous := make(map[string]map[string]bool)
	var appLayerBytes int64
	var ownershipRepeatedFiles int
	var ownershipRepeatedFileBytes int64
	appOnly := make(map[string]bool, len(appOnlyLayers))
	for _, name := range appOnlyLayers {
		appOnly[name] = true
	}
	for index, name := range layerNames {
		layerPath := filepath.Join(
			root, filepath.FromSlash(layerPaths[name]),
		)
		layerFile, err := os.Open(layerPath)
		if err != nil {
			t.Fatalf("open image layer %s: %v", name, err)
		}
		layerReader := bufio.NewReader(layerFile)
		layerInfo, err := layerFile.Stat()
		if err != nil {
			_ = layerFile.Close()
			t.Fatalf("stat image layer %s: %v", name, err)
		}
		if appOnly[name] {
			appLayerBytes += layerInfo.Size()
		}
		peek, err := layerReader.Peek(2)
		if err != nil && err != io.EOF {
			_ = layerFile.Close()
			t.Fatalf("inspect image layer %s: %v", name, err)
		}
		var content io.Reader = layerReader
		var compressed *gzip.Reader
		if len(peek) == 2 && peek[0] == 0x1f && peek[1] == 0x8b {
			compressed, err = gzip.NewReader(layerReader)
			if err != nil {
				_ = layerFile.Close()
				t.Fatalf("open compressed layer %s: %v", name, err)
			}
			content = compressed
		}
		layerFiles := make(map[string]map[string]int64)
		if err := collectAppRuntimePayloads(t, content, layerFiles); err != nil {
			_ = layerFile.Close()
			t.Fatalf("inspect layer %s: %v", name, err)
		}
		if _, err := io.Copy(io.Discard, content); err != nil {
			_ = layerFile.Close()
			t.Fatalf("drain layer %s: %v", name, err)
		}
		if compressed != nil {
			if err := compressed.Close(); err != nil {
				_ = layerFile.Close()
				t.Fatalf("close compressed layer %s: %v", name, err)
			}
		}
		if err := layerFile.Close(); err != nil {
			t.Fatalf("close image layer %s: %v", name, err)
		}

		if appOnly[name] {
			for path, hashes := range layerFiles {
				if !strings.HasPrefix(path, "app/node_modules/.pnpm/") {
					continue
				}
				if files[path] == nil {
					files[path] = make(map[string]int64)
				}
				for hash, size := range hashes {
					files[path][hash] = size
				}
			}
		}
		if index == ownershipLayerIndex {
			for path, hashes := range layerFiles {
				for hash, size := range hashes {
					if previous[path][hash] {
						ownershipRepeatedFiles++
						ownershipRepeatedFileBytes += size
					}
				}
			}
		}
		for path, hashes := range layerFiles {
			if previous[path] == nil {
				previous[path] = make(map[string]bool)
			}
			for hash := range hashes {
				previous[path][hash] = true
			}
		}
	}
	return savedImageLayerSummary{
		names:                      appOnlyLayers,
		files:                      files,
		layerArchiveBytes:          appLayerBytes,
		ownershipLayerBytes:        ownershipLayerBytes,
		ownershipRepeatedFiles:     ownershipRepeatedFiles,
		ownershipRepeatedFileBytes: ownershipRepeatedFileBytes,
	}
}

func collectAppRuntimePayloads(
	t *testing.T,
	reader io.Reader,
	files map[string]map[string]int64,
) error {
	t.Helper()

	layers := tar.NewReader(reader)
	for {
		header, err := layers.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name := strings.TrimPrefix(header.Name, "./")
		if header.Typeflag != tar.TypeReg &&
			header.Typeflag != tar.TypeRegA {
			continue
		}
		if !strings.HasPrefix(name, "app/") &&
			!strings.HasPrefix(name, "relay/") {
			continue
		}
		hash := sha256.New()
		size, err := io.Copy(hash, layers)
		if err != nil {
			return err
		}
		if files[name] == nil {
			files[name] = make(map[string]int64)
		}
		files[name][hex.EncodeToString(hash.Sum(nil))] = size
	}
}

func writeOwnershipAuditFile(
	t *testing.T,
	dir string,
	name string,
	content string,
) {
	t.Helper()
	target := filepath.Join(dir, name)
	if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", target, err)
	}
}
