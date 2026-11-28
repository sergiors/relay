//go:build !integration && !e2e

package runtime

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"relay/internal/app"
	"relay/internal/testutil"
)

// archiveEntry is one tar header used to build an image layer fixture. A zero
// Typeflag is written as a regular file; file contents are not needed because
// the validator inspects headers only.
type archiveEntry struct {
	name     string
	typ      byte
	linkname string
}

// archiveLayer is one layer in a Docker/OCI save fixture. gzip models the
// containerd image store's compressed blobs; an uncompressed layer models a
// legacy Docker archive.
type archiveLayer struct {
	name string
	body []byte
	gzip bool
}

func layerTar(t *testing.T, entries ...archiveEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, entry := range entries {
		hdr := &tar.Header{
			Name: entry.name,
			Mode: 0o755,
		}
		hdr.Typeflag = entry.typ
		if hdr.Typeflag == 0 {
			hdr.Typeflag = tar.TypeReg
		}
		if hdr.Typeflag == tar.TypeSymlink {
			hdr.Linkname = entry.linkname
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write layer header %q: %v", entry.name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close layer tar: %v", err)
	}
	return buf.Bytes()
}

// imageSaveBody builds the archive returned by Docker's ImageSave API. Layers
// precede manifest.json, matching the real daemon's order, so the production
// parser must retain per-layer mutations until it learns their order. The
// config blob is content-addressed, as the daemon's is, so the parser can verify
// the identity the manifest names.
func imageSaveBody(t *testing.T, layers ...archiveLayer) string {
	t.Helper()
	return imageSaveArchive(t, false, layers...)
}

// imageSaveBodyAddressed is imageSaveBody with each layer named by the digest
// of its stored bytes, matching containerd-store OCI blobs. It lets cache tests
// exercise the pre-known-digest reuse path.
func imageSaveBodyAddressed(t *testing.T, layers ...archiveLayer) string {
	t.Helper()
	return imageSaveArchive(t, true, layers...)
}

func imageSaveArchive(t *testing.T, addressed bool, layers ...archiveLayer) string {
	t.Helper()
	var outer bytes.Buffer
	tw := tar.NewWriter(&outer)
	config := []byte(`{"architecture":"amd64","os":"linux"}`)
	configSum := sha256.Sum256(config)
	configName := fmt.Sprintf("blobs/sha256/%x", configSum)
	if err := tw.WriteHeader(&tar.Header{
		Name: configName, Typeflag: tar.TypeReg, Mode: 0o644,
		Size: int64(len(config)),
	}); err != nil {
		t.Fatalf("write config header: %v", err)
	}
	if _, err := tw.Write(config); err != nil {
		t.Fatalf("write config: %v", err)
	}
	names := make([]string, 0, len(layers))
	for _, layer := range layers {
		body := layer.body
		if layer.gzip {
			var compressed bytes.Buffer
			zw := gzip.NewWriter(&compressed)
			if _, err := zw.Write(body); err != nil {
				t.Fatalf("compress layer %q: %v", layer.name, err)
			}
			if err := zw.Close(); err != nil {
				t.Fatalf("close compressed layer %q: %v", layer.name, err)
			}
			body = compressed.Bytes()
		}
		name := layer.name
		if addressed {
			sum := sha256.Sum256(body)
			name = fmt.Sprintf("blobs/sha256/%x", sum)
		}
		if err := tw.WriteHeader(&tar.Header{
			Name: name, Typeflag: tar.TypeReg, Mode: 0o644,
			Size: int64(len(body)),
		}); err != nil {
			t.Fatalf("write layer %q: %v", name, err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatalf("write layer body %q: %v", name, err)
		}
		names = append(names, name)
	}
	manifest, err := json.Marshal([]imageSaveManifestEntry{{
		Config: configName,
		Layers: names,
	}})
	if err != nil {
		t.Fatalf("marshal image manifest: %v", err)
	}
	if err := tw.WriteHeader(&tar.Header{
		Name: "manifest.json", Typeflag: tar.TypeReg, Mode: 0o644,
		Size: int64(len(manifest)),
	}); err != nil {
		t.Fatalf("write image manifest header: %v", err)
	}
	if _, err := tw.Write(manifest); err != nil {
		t.Fatalf("write image manifest: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close image archive: %v", err)
	}
	return outer.String()
}

func imageSaveRoute(body string) dockerRoute {
	return dockerRoute{
		method: http.MethodGet,
		path:   "/images/get",
		body:   body,
	}
}

// imageSaveRouteCounting serves body for ImageSave while counting requests, so
// tests can pin exactly how often an image archive was streamed.
func imageSaveRouteCounting(body string, saves *int) dockerRoute {
	return dockerRoute{
		method: http.MethodGet,
		path:   "/images/get",
		body:   body,
		onMatch: func() {
			*saves++
		},
	}
}

func TestValidateImageEphemeralTargetsRejectsSymlinkRedirection(t *testing.T) {
	tests := []struct {
		name   string
		layers []archiveLayer
		target string
		want   string
	}{
		{
			name: "var cache points at etc",
			layers: []archiveLayer{{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t,
					archiveEntry{name: "var", typ: tar.TypeDir},
					archiveEntry{
						name: "var/cache", typ: tar.TypeSymlink,
						linkname: "/etc",
					},
				),
			}},
			target: "/var/cache/nginx",
			want:   `symlink "/var/cache"`,
		},
		{
			name: "run points at etc",
			layers: []archiveLayer{{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t,
					archiveEntry{name: "run", typ: tar.TypeSymlink, linkname: "/etc"},
				),
			}},
			target: "/run/cache",
			want:   `symlink "/run"`,
		},
		{
			name: "var points at etc",
			layers: []archiveLayer{{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t,
					archiveEntry{
						name: "var", typ: tar.TypeSymlink,
						linkname: "/etc",
					},
				),
			}},
			target: "/var/cache/nginx",
			want:   `symlink "/var"`,
		},
		{
			name: "target itself is a symlink",
			layers: []archiveLayer{{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t,
					archiveEntry{name: "var", typ: tar.TypeDir},
					archiveEntry{name: "var/cache", typ: tar.TypeDir},
					archiveEntry{
						name: "var/cache/nginx", typ: tar.TypeSymlink,
						linkname: "/etc",
					},
				),
			}},
			target: "/var/cache/nginx",
			want:   `symlink "/var/cache/nginx"`,
		},
		{
			name: "ancestor is a regular file",
			layers: []archiveLayer{{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t,
					archiveEntry{name: "run", typ: tar.TypeReg},
				),
			}},
			target: "/run/cache",
			want:   `non-directory component "/run"`,
		},
		{
			// An opaque whiteout clears children of its directory, not the
			// directory itself, so it must not hide an ancestor symlink.
			name: "opaque whiteout does not hide symlink ancestor",
			layers: []archiveLayer{
				{
					name: "blobs/sha256/layer0", gzip: true,
					body: layerTar(t,
						archiveEntry{
							name: "run", typ: tar.TypeSymlink,
							linkname: "/etc",
						},
					),
				},
				{
					name: "blobs/sha256/layer1", gzip: true,
					body: layerTar(t,
						archiveEntry{
							name: "run/.wh..wh..opq",
							typ:  tar.TypeReg,
						},
					),
				},
			},
			target: "/run/cache",
			want:   `symlink "/run"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cli := newScriptedDockerClient(t, imageSaveRoute(
				imageSaveBody(t, tc.layers...)))
			err := validateImageEphemeralTargets(
				context.Background(), cli, "sha256:test-image",
				[]string{tc.target})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestValidateImageEphemeralTargetsAllowsSafeLayouts(t *testing.T) {
	targetExists := []archiveLayer{{
		name: "blobs/sha256/layer0", gzip: true,
		body: layerTar(t,
			archiveEntry{name: "run", typ: tar.TypeDir},
			archiveEntry{name: "var", typ: tar.TypeDir},
			archiveEntry{name: "var/cache", typ: tar.TypeDir},
			archiveEntry{name: "var/cache/nginx", typ: tar.TypeDir},
		),
	}}
	targetMissing := []archiveLayer{{
		name: "blobs/sha256/layer0", gzip: true,
		body: layerTar(t,
			archiveEntry{name: "run", typ: tar.TypeDir},
			archiveEntry{name: "var", typ: tar.TypeDir},
			archiveEntry{name: "var/cache", typ: tar.TypeDir},
		),
	}}
	symlinkReplacedByDirectory := []archiveLayer{
		{
			name: "blobs/sha256/layer0", gzip: true,
			body: layerTar(t,
				archiveEntry{
					name: "run", typ: tar.TypeSymlink, linkname: "/etc",
				},
			),
		},
		{
			name: "blobs/sha256/layer1", gzip: true,
			body: layerTar(t,
				archiveEntry{name: ".wh.run", typ: tar.TypeReg},
				archiveEntry{name: "run", typ: tar.TypeDir},
				archiveEntry{name: "run/cache", typ: tar.TypeDir},
			),
		},
	}
	legacyUncompressed := []archiveLayer{{
		name: "abc/layer.tar",
		body: layerTar(t,
			archiveEntry{name: "run", typ: tar.TypeDir},
			archiveEntry{name: "run/cache", typ: tar.TypeDir},
		),
	}}
	for _, tc := range []struct {
		name   string
		layers []archiveLayer
		target string
	}{
		{"existing target", targetExists, "/var/cache/nginx"},
		{"symlink replaced by directory", symlinkReplacedByDirectory, "/run/cache"},
		{"legacy uncompressed layer", legacyUncompressed, "/run/cache"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := newScriptedDockerClient(t, imageSaveRoute(
				imageSaveBody(t, tc.layers...)))
			if err := validateImageEphemeralTargets(
				context.Background(), cli, "sha256:safe", []string{tc.target},
			); err != nil {
				t.Fatalf("safe image rejected: %v", err)
			}
		})
	}

	cli := newScriptedDockerClient(t, imageSaveRoute(
		imageSaveBody(t, targetMissing...)))
	err := validateImageEphemeralTargets(
		context.Background(), cli, "sha256:safe", []string{"/var/cache/nginx"})
	if err == nil || !strings.Contains(err.Error(), "must already exist as a directory") {
		t.Fatalf("missing target error = %v, want a required-directory rejection", err)
	}
}

func TestReadImageFilesystemBoundsRelevantRecordsAcrossLayers(t *testing.T) {
	const layers = maxImageArchiveRelevantRecords/maxImageLayerRecords + 1
	entries := make([]archiveEntry, maxImageLayerRecords-1)
	for i := range entries {
		entries[i] = archiveEntry{name: "run", typ: tar.TypeDir}
	}
	body := layerTar(t, entries...)
	imageLayers := make([]archiveLayer, layers)
	for i := range imageLayers {
		imageLayers[i] = archiveLayer{
			name: "blobs/sha256/layer" + strconv.Itoa(i),
			body: body,
		}
	}

	_, err := readImageFilesystem(
		context.Background(),
		strings.NewReader(imageSaveBody(t, imageLayers...)),
		map[string]struct{}{"run": {}},
	)
	if err == nil || !strings.Contains(err.Error(), errImageArchiveTooManyRecords.Error()) {
		t.Fatalf("readImageFilesystem error = %v, want aggregate record-limit failure", err)
	}
}

func TestReadImageFilesystemBoundsRelevantRecordsWithinLayer(t *testing.T) {
	entries := make([]archiveEntry, maxImageLayerRecords+1)
	for i := range entries {
		entries[i] = archiveEntry{name: "run", typ: tar.TypeDir}
	}
	archive := imageSaveBody(t, archiveLayer{
		name: "blobs/sha256/layer0", body: layerTar(t, entries...),
	})
	_, err := readImageFilesystem(
		context.Background(),
		strings.NewReader(archive),
		map[string]struct{}{"run": {}},
	)
	if err == nil || !strings.Contains(err.Error(), errImageLayerTooManyRecords.Error()) {
		t.Fatalf("readImageFilesystem error = %v, want the per-layer record bound", err)
	}
}

// TestReadImageFilesystemRejectsUnsafeEntryNames pins that untrusted archive
// input fails closed wherever a `..` or absolute component appears: in an
// outer entry, inside a layer tar (even for a path irrelevant to the
// validation), and in the manifest's layer list. Parser and daemon semantics
// must never disagree about which filesystem path an entry names.
func TestReadImageFilesystemRejectsUnsafeEntryNames(t *testing.T) {
	relevant := map[string]struct{}{"run": {}}

	t.Run("outer archive entry", func(t *testing.T) {
		var archive bytes.Buffer
		tw := tar.NewWriter(&archive)
		if err := tw.WriteHeader(&tar.Header{
			Name: "../evil", Typeflag: tar.TypeReg, Mode: 0o644, Size: 0,
		}); err != nil {
			t.Fatal(err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		_, err := readImageFilesystem(
			context.Background(), bytes.NewReader(archive.Bytes()), relevant)
		if err == nil || !strings.Contains(err.Error(), "unsafe path") {
			t.Fatalf("error = %v, want an unsafe-entry rejection", err)
		}
	})

	t.Run("entry inside a layer", func(t *testing.T) {
		archive := imageSaveBody(t, archiveLayer{
			name: "blobs/sha256/layer0",
			body: layerTar(t,
				archiveEntry{name: "run", typ: tar.TypeDir},
				archiveEntry{name: "usr/../../evil", typ: tar.TypeReg},
			),
		})
		_, err := readImageFilesystem(
			context.Background(), strings.NewReader(archive), relevant)
		if err == nil || !strings.Contains(err.Error(), "unsafe path") {
			t.Fatalf("error = %v, want an unsafe-entry rejection", err)
		}
	})

	t.Run("layer listed by the manifest", func(t *testing.T) {
		var archive bytes.Buffer
		tw := tar.NewWriter(&archive)
		body := layerTar(t, archiveEntry{name: "run", typ: tar.TypeDir})
		if err := tw.WriteHeader(&tar.Header{
			Name: "blobs/sha256/layer0", Typeflag: tar.TypeReg,
			Mode: 0o644, Size: int64(len(body)),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatal(err)
		}
		manifest := []byte(
			`[{"Config":"blobs/sha256/config","Layers":["../layer0"]}]`)
		if err := tw.WriteHeader(&tar.Header{
			Name: "manifest.json", Typeflag: tar.TypeReg,
			Mode: 0o644, Size: int64(len(manifest)),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(manifest); err != nil {
			t.Fatal(err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		_, err := readImageFilesystem(
			context.Background(), bytes.NewReader(archive.Bytes()), relevant)
		if err == nil || !strings.Contains(err.Error(), "unsafe path") {
			t.Fatalf("error = %v, want an unsafe manifest-layer rejection", err)
		}
	})
}

func TestValidateImageEphemeralTargetsFailsClosed(t *testing.T) {
	t.Run("image save failure", func(t *testing.T) {
		cli := newScriptedDockerClient(t, dockerRoute{
			method: http.MethodGet, path: "/images/get",
			status: http.StatusInternalServerError,
			body:   `{"message":"daemon unavailable"}`,
		})
		err := validateImageEphemeralTargets(
			context.Background(), cli, "sha256:test", []string{"/run/cache"})
		if err == nil || !strings.Contains(err.Error(), "inspect image filesystem") {
			t.Fatalf("error = %v, want a filesystem-inspection failure", err)
		}
	})
	t.Run("missing manifest", func(t *testing.T) {
		var archive bytes.Buffer
		tw := tar.NewWriter(&archive)
		body := layerTar(t, archiveEntry{name: "run", typ: tar.TypeDir})
		if err := tw.WriteHeader(&tar.Header{
			Name: "blobs/sha256/layer0", Typeflag: tar.TypeReg,
			Size: int64(len(body)),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatal(err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		cli := newScriptedDockerClient(t,
			imageSaveRoute(archive.String()))
		err := validateImageEphemeralTargets(
			context.Background(), cli, "sha256:test", []string{"/run/cache"})
		if err == nil || !strings.Contains(err.Error(), "manifest") {
			t.Fatalf("error = %v, want a missing-manifest failure", err)
		}
	})
	t.Run("missing immutable ID", func(t *testing.T) {
		cli := newScriptedDockerClient(t)
		err := validateImageEphemeralTargets(
			context.Background(), cli, "", []string{"/run/cache"})
		if err == nil || !strings.Contains(err.Error(), "immutable image ID") {
			t.Fatalf("error = %v, want a missing-image-ID failure", err)
		}
	})
}

func TestStartServiceRejectsSymlinkedEphemeralTargetBeforeCreate(t *testing.T) {
	const image = "registry.example/service:symlink"
	creates := 0
	cli := newScriptedDockerClient(t,
		dockerRoute{
			method: http.MethodGet, path: "/images/" + image + "/json",
			body: `{"Id":"sha256:with-symlink","Config":{}}`,
		},
		imageSaveRoute(imageSaveBody(t, archiveLayer{
			name: "blobs/sha256/layer0", gzip: true,
			body: layerTar(t,
				archiveEntry{name: "tmp", typ: tar.TypeDir},
				archiveEntry{name: "var", typ: tar.TypeDir},
				archiveEntry{
					name: "var/cache", typ: tar.TypeSymlink,
					linkname: "/etc",
				},
			),
		})),
		dockerRoute{
			method: http.MethodPost, path: "/containers/create",
			body: `{"Id":"unexpected"}`,
			onMatch: func() {
				creates++
			},
		},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}
	_, err := m.StartService(context.Background(), ServiceSpec{
		App: "fn", Name: "svc", SourceRef: image, Image: image, Port: 8080,
		Ephemeral: []string{"/var/cache/nginx"},
	}, 0)
	if err == nil || !strings.Contains(err.Error(),
		`redirected through symlink "/var/cache"`) {
		t.Fatalf("StartService error = %v, want the /var/cache symlink rejection", err)
	}
	if creates != 0 {
		t.Fatalf("Docker ContainerCreate calls = %d, want none", creates)
	}
}

// TestStartServiceValidatesBaselineTmpWithoutConfiguredEphemeral proves the
// baseline /tmp volume is image-filesystem-validated on EVERY service create:
// even a service with no configured ephemeral destinations streams its image
// archive once, and the create is reached only after that validation passes.
func TestStartServiceValidatesBaselineTmpWithoutConfiguredEphemeral(t *testing.T) {
	const image = "registry.example/service:no-ephemeral"
	saves := 0
	cli := newScriptedDockerClient(t,
		dockerRoute{
			method: http.MethodGet, path: "/images/" + image + "/json",
			body: `{"Id":"sha256:no-ephemeral","Config":{}}`,
		},
		dockerRoute{
			method: http.MethodGet, path: "/images/get",
			body:    safeWritableTargetsArchive(t),
			onMatch: func() { saves++ },
		},
		dockerRoute{
			method: http.MethodPost, path: "/containers/create",
			status: http.StatusInternalServerError,
			body:   `{"message":"scripted create failure"}`,
		},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}
	_, err := m.StartService(context.Background(), ServiceSpec{
		App: "fn", Name: "svc", SourceRef: image, Image: image, Port: 8080,
	}, 0)
	if err == nil || !strings.Contains(err.Error(), "scripted create failure") {
		t.Fatalf("StartService error = %v, want the create to be reached "+
			"after baseline /tmp validation", err)
	}
	if saves != 1 {
		t.Fatalf("ImageSave calls = %d, want 1 (baseline /tmp is always validated)",
			saves)
	}
}

// TestStartServiceRejectsSymlinkedOrMissingTmpBeforeCreate pins the baseline
// /tmp volume against the same image-filesystem proof as configured ephemeral
// targets, on a service that declares NO ephemeral destinations: a rootfs
// symlink at /tmp would let Docker mount the anonymous volume over /etc despite
// ReadonlyRootfs, and a missing /tmp would leave a root-owned volume the
// non-root image user cannot write. Both fail closed before ContainerCreate.
func TestStartServiceRejectsSymlinkedOrMissingTmpBeforeCreate(t *testing.T) {
	const image = "registry.example/service:hostile-tmp"
	for _, tc := range []struct {
		name        string
		archiveBody string
		want        string
	}{
		{
			name: "symlinked /tmp",
			archiveBody: imageSaveBody(t, archiveLayer{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t,
					archiveEntry{name: "etc", typ: tar.TypeDir},
					archiveEntry{
						name: "tmp", typ: tar.TypeSymlink, linkname: "/etc",
					},
				),
			}),
			want: `redirected through symlink "/tmp"`,
		},
		{
			name: "file at /tmp",
			archiveBody: imageSaveBody(t, archiveLayer{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeReg}),
			}),
			want: `writable destination "/tmp" has non-directory component "/tmp"`,
		},
		{
			name: "missing /tmp",
			archiveBody: imageSaveBody(t, archiveLayer{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t, archiveEntry{name: "run", typ: tar.TypeDir}),
			}),
			want: `writable destination "/tmp" must already exist as a directory`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			creates := 0
			cli := newScriptedDockerClient(t,
				dockerRoute{
					method: http.MethodGet, path: "/images/" + image + "/json",
					body: `{"Id":"sha256:hostile-tmp","Config":{}}`,
				},
				imageSaveRoute(tc.archiveBody),
				dockerRoute{
					method: http.MethodPost, path: "/containers/create",
					body:    `{"Id":"unexpected"}`,
					onMatch: func() { creates++ },
				},
			)
			m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}
			_, err := m.StartService(context.Background(), ServiceSpec{
				App: "fn", Name: "svc", SourceRef: image, Image: image, Port: 8080,
			}, 0)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("StartService error = %v, want it to contain %q",
					err, tc.want)
			}
			if creates != 0 {
				t.Fatalf("Docker ContainerCreate calls = %d, want none", creates)
			}
		})
	}
}

// newExecutionCreateTestSUT wires a Manager for execution-create unit tests:
// a provisioned control network, scripted image inspects for the ref and its
// pinned content ID, and a container-create route that fails after recording
// the attempt. Extra routes (typically an explicit ImageSave answer) are
// matched before the scripted daemon's defaults.
func newExecutionCreateTestSUT(
	t *testing.T, image string, routes ...dockerRoute,
) (*Manager, *int) {
	t.Helper()
	creates := 0
	control := controlNetworkName("unit-node")
	all := append([]dockerRoute{
		imageWithoutDeclaredVolumesRoute(image),
		imageWithoutDeclaredVolumesRoute("sha256:clean"),
		networkInspectRoute("/networks/"+control,
			defaultControlNetFixture(control, "unit-node", "172.30.0.0/16").json(t)),
	}, routes...)
	all = append(all, dockerRoute{
		method: http.MethodPost, path: "/containers/create",
		status:  http.StatusInternalServerError,
		body:    `{"message":"scripted create failure"}`,
		onMatch: func() { creates++ },
	})
	m := &Manager{
		cli:            newScriptedDockerClient(t, all...),
		log:            testutil.DiscardLogger(),
		nodeID:         "unit-node",
		controlNetwork: control,
	}
	return m, &creates
}

// startTestExecutionCreate drives the production execution create entry.
func startTestExecutionCreate(m *Manager, image string) error {
	_, err := m.createExecutionContainer(context.Background(),
		containerOps{controlNetwork: controlNetworkName("unit-node")},
		m.cli, m.log, "fn", image, nil, nil,
		app.ResourceLimits{}, RunMeta{}, "", "")
	return err
}

// seedExecutionTmpValidation records the preparation-time /tmp validation for
// an immutable image ID exactly as Prepare's seam does, for tests whose subject
// is the create path rather than Prepare itself.
func seedExecutionTmpValidation(t *testing.T, m *Manager, imageID string) {
	t.Helper()
	if err := m.validateImageEphemeralTargetsCached(
		context.Background(), imageID, []string{tmpVolumeTarget},
	); err != nil {
		t.Fatalf("seed preparation-time /tmp validation for %s: %v", imageID, err)
	}
}

// TestExecutionCreateRejectsSymlinkedOrMissingTmpBeforeCreate pins the baseline
// /tmp proof for execution containers under preparation-time validation: each
// hostile image is rejected while the Prepare-time seam streams the archive —
// before any container exists — and because a failed validation is never
// cached, the subsequent create fails closed on the missing cache entry without
// streaming the archive itself or reaching ContainerCreate. A final subtest
// pins the positive path: a validated image reaches ContainerCreate and the
// create does NOT re-scan the archive.
func TestExecutionCreateRejectsSymlinkedOrMissingTmpBeforeCreate(t *testing.T) {
	const image = "executor:hostile-tmp"
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		archiveBody string
		want        string
	}{
		{
			name: "symlinked /tmp",
			archiveBody: imageSaveBody(t, archiveLayer{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t,
					archiveEntry{name: "etc", typ: tar.TypeDir},
					archiveEntry{
						name: "tmp", typ: tar.TypeSymlink, linkname: "/etc",
					},
				),
			}),
			want: `redirected through symlink "/tmp"`,
		},
		{
			name: "file at /tmp",
			archiveBody: imageSaveBody(t, archiveLayer{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeReg}),
			}),
			want: `writable destination "/tmp" has non-directory component "/tmp"`,
		},
		{
			name: "missing /tmp",
			archiveBody: imageSaveBody(t, archiveLayer{
				name: "blobs/sha256/layer0", gzip: true,
				body: layerTar(t, archiveEntry{name: "run", typ: tar.TypeDir}),
			}),
			want: `writable destination "/tmp" must already exist as a directory`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saves := 0
			m, creates := newExecutionCreateTestSUT(t, image,
				imageSaveRouteCounting(tc.archiveBody, &saves))
			// The preparation-time seam (what Prepare calls) streams the
			// archive and rejects the hostile /tmp target.
			err := m.validatePreparedExecutionImage(ctx, "fn", image)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validatePreparedExecutionImage error = %v, want it to contain %q",
					err, tc.want)
			}
			if saves != 1 {
				t.Fatalf("ImageSave calls = %d, want 1 from the preparation-time scan", saves)
			}
			// A failed validation is never cached, so the create must refuse
			// closed WITHOUT streaming the archive itself.
			err = startTestExecutionCreate(m, image)
			if err == nil || !strings.Contains(err.Error(),
				"has no completed preparation-time /tmp validation") {
				t.Fatalf("createExecutionContainer error = %v, want the fail-closed refusal", err)
			}
			if *creates != 0 {
				t.Fatalf("Docker ContainerCreate calls = %d, want none", *creates)
			}
			if saves != 1 {
				t.Fatalf("ImageSave calls after create = %d, want 1 (create must never stream)", saves)
			}
		})
	}

	t.Run("image with a real /tmp reaches create without a rescan", func(t *testing.T) {
		saves := 0
		m, creates := newExecutionCreateTestSUT(t, image,
			imageSaveRouteCounting(safeWritableTargetsArchive(t), &saves))
		// Preparation validates and seeds the cache...
		if err := m.validatePreparedExecutionImage(ctx, "fn", image); err != nil {
			t.Fatalf("validatePreparedExecutionImage: %v", err)
		}
		if saves != 1 {
			t.Fatalf("ImageSave calls after preparation = %d, want 1", saves)
		}
		// ...and the create consumes the cached result without re-streaming.
		err := startTestExecutionCreate(m, image)
		if err == nil || !strings.Contains(err.Error(), "scripted create failure") {
			t.Fatalf("createExecutionContainer error = %v, want the create to be reached", err)
		}
		if *creates != 1 {
			t.Fatalf("Docker ContainerCreate calls = %d, want 1", *creates)
		}
		if saves != 1 {
			t.Fatalf("ImageSave calls = %d, want 1 (the create must not rescan a prepared image)", saves)
		}
	})
}

// TestExecutionCreateFailsClosedForUnvalidatedImageID pins the cache-only
// create contract: an image whose exact content was never validated (a fresh
// manager, or a tag retagged to new bytes after preparation) is refused before
// ContainerCreate, and the refusal never falls back to streaming the archive —
// the scan that must stay off the handler invocation deadline.
func TestExecutionCreateFailsClosedForUnvalidatedImageID(t *testing.T) {
	t.Run("no preparation-time validation", func(t *testing.T) {
		const image = "executor:unvalidated"
		saves := 0
		m, creates := newExecutionCreateTestSUT(t, image,
			imageSaveRouteCounting(safeWritableTargetsArchive(t), &saves))
		err := startTestExecutionCreate(m, image)
		if err == nil || !strings.Contains(err.Error(),
			"has no completed preparation-time /tmp validation") {
			t.Fatalf("createExecutionContainer error = %v, want the fail-closed refusal", err)
		}
		if *creates != 0 {
			t.Fatalf("Docker ContainerCreate calls = %d, want none", *creates)
		}
		if saves != 0 {
			t.Fatalf("ImageSave calls = %d, want 0 (an unvalidated create must never stream)", saves)
		}
	})
	t.Run("validated for different image content", func(t *testing.T) {
		const image = "executor:retagged"
		saves := 0
		m, creates := newExecutionCreateTestSUT(t, image,
			imageSaveRouteCounting(safeWritableTargetsArchive(t), &saves))
		// Preparation validated one immutable content...
		seedExecutionTmpValidation(t, m, "sha256:validated-content")
		if saves != 1 {
			t.Fatalf("ImageSave calls after seed = %d, want 1", saves)
		}
		// ...but the ref now resolves to different bytes (sha256:clean), whose
		// cache entry is absent: fail closed instead of trusting the stale pass.
		err := startTestExecutionCreate(m, image)
		if err == nil || !strings.Contains(err.Error(),
			"has no completed preparation-time /tmp validation") {
			t.Fatalf("createExecutionContainer error = %v, want the fail-closed refusal", err)
		}
		if *creates != 0 {
			t.Fatalf("Docker ContainerCreate calls = %d, want none", *creates)
		}
		if saves != 1 {
			t.Fatalf("ImageSave calls = %d, want 1 (the create must not rescan the retagged image)", saves)
		}
	})
}

// TestPrepareValidatesBaselineTmpOnBuildAndReusePaths pins that BOTH branches
// of Prepare run the /tmp image-filesystem validation — the freshly built image
// and a reused local image (the earlier-process case no in-memory cache covers)
// — so a valid cache entry always exists before any execution create.
func TestPrepareValidatesBaselineTmpOnBuildAndReusePaths(t *testing.T) {
	ctx := context.Background()
	builtTags := &builtTagSet{}
	var bootstrapLabel string
	builds := 0
	saves := 0
	cli := newScriptedDockerClient(t,
		dockerRoute{
			method: http.MethodGet, path: "/json",
			serve: builtImageInspectServe(builtTags, func() map[string]string {
				return map[string]string{labelBootstrap: bootstrapLabel}
			}),
		},
		dockerRoute{
			method: http.MethodPost, path: "/build", body: `{"stream":"ok"}`,
			onRequest: func(r *http.Request) {
				builds++
				registerBuiltTag(builtTags, r)
				// The build's labels query carries the bootstrap identity the
				// reuse probe must later match.
				if raw := r.URL.Query().Get("labels"); raw != "" {
					var labels map[string]string
					if err := json.Unmarshal([]byte(raw), &labels); err != nil {
						t.Errorf("decode build labels %q: %v", raw, err)
						return
					}
					bootstrapLabel = labels[labelBootstrap]
				}
			},
		},
		imageSaveRouteCounting(safeWritableTargetsArchive(t), &saves),
	)
	_, fn := nodeHandlerFixture(t, "prepare-tmp-validation")

	// Build path: no local image exists, so Prepare builds it and then
	// validates the new image's /tmp target.
	m1 := newLifecycleManager(t, cli, ctx)
	prepared1, err := m1.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare (build path): %v", err)
	}
	if builds != 1 || saves != 1 {
		t.Fatalf("after build path: builds=%d ImageSave=%d, want 1 and 1",
			builds, saves)
	}

	// Reuse path: a FRESH manager — an earlier worker process with a cold
	// cache — finds the local image present with its current bootstrap label,
	// so Prepare reuses it and must still stream the validation once.
	m2 := newLifecycleManager(t, cli, ctx)
	prepared2, err := m2.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare (reuse path): %v", err)
	}
	if builds != 1 {
		t.Fatalf("builds = %d after the reuse prepare, want 1 (reuse, not rebuild)",
			builds)
	}
	if saves != 2 {
		t.Fatalf("ImageSave calls = %d, want 2 (the reuse path validated too)", saves)
	}
	if prepared2.Image != prepared1.Image {
		t.Fatalf("reuse prepared image = %q, want the same identity %q",
			prepared2.Image, prepared1.Image)
	}
}

func TestImageEphemeralValidationCacheKeysByImageAndTargetSet(t *testing.T) {
	var cache imageEphemeralValidationCache
	var calls atomic.Int32
	fn := func(context.Context) error {
		calls.Add(1)
		return nil
	}
	key := func(imageID string, destinations ...string) ephemeralImageValidationKey {
		return ephemeralImageValidationKey{
			imageID: imageID,
			targets: ephemeralTargetsKey(destinations),
		}
	}
	// A successful validation is reused for the same image and target set.
	for range 2 {
		if err := cache.validate(
			context.Background(),
			key("sha256:one", "/run/cache"), fn,
		); err != nil {
			t.Fatalf("same key: %v", err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("same key invoked validation %d times, want 1", got)
	}
	// Target declaration order is not part of the identity.
	if err := cache.validate(
		context.Background(),
		key("sha256:one", "/run/b", "/run/a"), fn,
	); err != nil {
		t.Fatal(err)
	}
	if err := cache.validate(
		context.Background(),
		key("sha256:one", "/run/a", "/run/b"), fn,
	); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("order-insensitive key invoked validation %d times, want 2", got)
	}
	// Different image content is a different validation even for the same set.
	if err := cache.validate(
		context.Background(),
		key("sha256:two", "/run/cache"), fn,
	); err != nil {
		t.Fatal(err)
	}
	// A different target set is a different validation for the same image.
	if err := cache.validate(
		context.Background(),
		key("sha256:one", "/var/cache/data"), fn,
	); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 4 {
		t.Fatalf("distinct keys invoked validation %d times, want 4", got)
	}
}

func TestImageEphemeralValidationCacheCoalescesConcurrentCallers(t *testing.T) {
	var cache imageEphemeralValidationCache
	key := ephemeralImageValidationKey{
		imageID: "sha256:same",
		targets: ephemeralTargetsKey([]string{"/run/cache"}),
	}
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	fn := func(context.Context) error {
		calls.Add(1)
		startOnce.Do(func() { close(started) })
		<-release
		return nil
	}

	const callers = 8
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			errs <- cache.validate(context.Background(), key, fn)
		}()
	}
	<-started
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent validation: %v", err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("concurrent callers invoked validation %d times, want 1", got)
	}
}

func TestImageEphemeralValidationCacheDoesNotRetainFailure(t *testing.T) {
	var cache imageEphemeralValidationCache
	key := ephemeralImageValidationKey{
		imageID: "sha256:flaky",
		targets: ephemeralTargetsKey([]string{"/run/cache"}),
	}
	transient := errors.New("transient image save failure")
	var calls atomic.Int32
	fn := func(context.Context) error {
		if calls.Add(1) == 1 {
			return transient
		}
		return nil
	}
	if err := cache.validate(
		context.Background(), key, fn,
	); !errors.Is(err, transient) {
		t.Fatalf("first validation error = %v, want %v", err, transient)
	}
	if err := cache.validate(context.Background(), key, fn); err != nil {
		t.Fatalf("validation after a failure: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("failed validation was reused: %d invocations, want 2", got)
	}
}

// TestImageEphemeralValidationCacheValidatedLookup pins the cache-only
// create's lookup contract: only a COMPLETED successful validation counts —
// an absent, in-flight, or failed entry must all report false so an execution
// create either waits at Prepare or fails closed, never mid-scan.
func TestImageEphemeralValidationCacheValidatedLookup(t *testing.T) {
	const imageID = "sha256:lookup"
	targets := []string{tmpVolumeTarget}
	key := ephemeralImageValidationKey{
		imageID: imageID,
		targets: ephemeralTargetsKey(targets),
	}

	var cache imageEphemeralValidationCache
	if cache.validated(imageID, targets) {
		t.Fatal("absent entry reported as validated")
	}

	// In-flight: not valid until the scan completes successfully.
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- cache.validate(context.Background(), key,
			func(context.Context) error {
				close(started)
				<-release
				return nil
			})
	}()
	<-started
	if cache.validated(imageID, targets) {
		t.Fatal("in-flight validation reported as validated")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("validation: %v", err)
	}
	if !cache.validated(imageID, targets) {
		t.Fatal("completed successful validation not reported as validated")
	}

	// A failed validation is never reported as validated.
	var failing imageEphemeralValidationCache
	transient := errors.New("transient scan failure")
	if err := failing.validate(context.Background(), key,
		func(context.Context) error { return transient },
	); !errors.Is(err, transient) {
		t.Fatalf("failing validation error = %v, want %v", err, transient)
	}
	if failing.validated(imageID, targets) {
		t.Fatal("failed validation reported as validated")
	}
}

func TestValidateImageEphemeralTargetsCachedFailsClosedWithoutImageID(t *testing.T) {
	m := &Manager{log: testutil.DiscardLogger()}
	err := m.validateImageEphemeralTargetsCached(
		context.Background(), "", []string{"/run/cache"})
	if err == nil || !strings.Contains(err.Error(), "immutable image ID") {
		t.Fatalf("error = %v, want a missing-image-ID failure", err)
	}
}

// TestStartServiceReusesImageEphemeralValidationAcrossReplicas proves the
// Manager-scoped reuse against the real create path: replicas of one image and
// one target set stream the image archive once, while a different target set
// is validated separately.
func TestStartServiceReusesImageEphemeralValidationAcrossReplicas(t *testing.T) {
	const image = "registry.example/service:cached"
	saves := 0
	cli := newScriptedDockerClient(t,
		imageWithoutDeclaredVolumesRoute(image),
		dockerRoute{
			method: http.MethodGet, path: "/images/get",
			body:    safeWritableTargetsArchive(t),
			onMatch: func() { saves++ },
		},
		dockerRoute{
			method: http.MethodPost, path: "/containers/create",
			body: `{"Id":"cid-1"}`,
		},
		dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
		dockerRoute{
			method: http.MethodGet, path: "/containers/cid-1/json",
			body: `{"Id":"cid-1","State":{"Running":true}}`,
		},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}
	for replica := 0; replica < 2; replica++ {
		if _, err := m.StartService(context.Background(), ServiceSpec{
			App: "fn", Name: "svc", SourceRef: image, Image: image, Port: 8080,
			Ephemeral: []string{"/run/cache"},
		}, replica); err != nil {
			t.Fatalf("replica %d: %v", replica, err)
		}
	}
	if saves != 1 {
		t.Fatalf("ImageSave calls = %d, want 1 for repeated replicas", saves)
	}
	if _, err := m.StartService(context.Background(), ServiceSpec{
		App: "fn", Name: "svc", SourceRef: image, Image: image, Port: 8080,
		Ephemeral: []string{"/var/cache/data"},
	}, 2); err != nil {
		t.Fatalf("different target set: %v", err)
	}
	if saves != 2 {
		t.Fatalf("ImageSave calls = %d, want 2 for a distinct target set", saves)
	}
}

// TestStartServiceImageEphemeralValidationDistinguishesImageIDs pins that moving
// external content is validated again under its new immutable ID, never served
// from the previous ID's success entry.
func TestStartServiceImageEphemeralValidationDistinguishesImageIDs(t *testing.T) {
	const image = "registry.example/service:moving"
	saves := 0
	cli := newScriptedDockerClient(t,
		dockerRoute{
			method: http.MethodGet, path: "/images/sha256:one/json",
			body: `{"Id":"sha256:one","Config":{}}`,
		},
		dockerRoute{
			method: http.MethodGet, path: "/images/sha256:two/json",
			body: `{"Id":"sha256:two","Config":{}}`,
		},
		dockerRoute{
			method: http.MethodGet, path: "/images/get",
			body:    safeWritableTargetsArchive(t),
			onMatch: func() { saves++ },
		},
		dockerRoute{
			method: http.MethodPost, path: "/containers/create",
			body: `{"Id":"cid-1"}`,
		},
		dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
		dockerRoute{
			method: http.MethodGet, path: "/containers/cid-1/json",
			body: `{"Id":"cid-1","State":{"Running":true}}`,
		},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}
	for _, id := range []string{"sha256:one", "sha256:two"} {
		if _, err := m.StartService(context.Background(), ServiceSpec{
			App: "fn", Name: "svc", SourceRef: image, Image: image, ImageID: id,
			Port: 8080, Ephemeral: []string{"/run/cache"},
		}, 0); err != nil {
			t.Fatalf("image %s: %v", id, err)
		}
	}
	if saves != 2 {
		t.Fatalf("ImageSave calls = %d, want 2 for distinct image IDs", saves)
	}
}

// TestStartServiceRetriesImageEphemeralValidationAfterFailure proves a failed
// archive inspection is not cached: the next create retries and succeeds.
func TestStartServiceRetriesImageEphemeralValidationAfterFailure(t *testing.T) {
	const image = "registry.example/service:transient"
	saves := 0
	cli := newScriptedDockerClient(t,
		imageWithoutDeclaredVolumesRoute(image),
		dockerRoute{
			method: http.MethodGet, path: "/images/get",
			body: safeWritableTargetsArchive(t),
			serve: func(*http.Request) (int, string) {
				saves++
				if saves == 1 {
					return http.StatusInternalServerError,
						`{"message":"transient image save failure"}`
				}
				return 0, ""
			},
		},
		dockerRoute{
			method: http.MethodPost, path: "/containers/create",
			body: `{"Id":"cid-1"}`,
		},
		dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
		dockerRoute{
			method: http.MethodGet, path: "/containers/cid-1/json",
			body: `{"Id":"cid-1","State":{"Running":true}}`,
		},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}
	if _, err := m.StartService(context.Background(), ServiceSpec{
		App: "fn", Name: "svc", SourceRef: image, Image: image, Port: 8080,
		Ephemeral: []string{"/run/cache"},
	}, 0); err == nil ||
		!strings.Contains(err.Error(), "inspect image filesystem") {
		t.Fatalf("first StartService error = %v, want an inspection failure", err)
	}
	if _, err := m.StartService(context.Background(), ServiceSpec{
		App: "fn", Name: "svc", SourceRef: image, Image: image, Port: 8080,
		Ephemeral: []string{"/run/cache"},
	}, 0); err != nil {
		t.Fatalf("StartService after a validation failure: %v", err)
	}
	if saves != 2 {
		t.Fatalf("ImageSave calls = %d, want 2 (a failure must not be reused)", saves)
	}
}

// safeWritableTargetsArchive is an image archive whose /tmp, /run, and
// /var/cache trees are ordinary directories, so validating any path Relay
// mounts an anonymous volume over against it succeeds. It doubles as the
// scripted daemon's default ImageSave answer (see newScriptedDockerClient).
func safeWritableTargetsArchive(t *testing.T) string {
	t.Helper()
	return imageSaveBody(t, archiveLayer{
		name: "blobs/sha256/layer0", gzip: true,
		body: layerTar(t,
			archiveEntry{name: "tmp", typ: tar.TypeDir},
			archiveEntry{name: "run", typ: tar.TypeDir},
			archiveEntry{name: "run/cache", typ: tar.TypeDir},
			archiveEntry{name: "var", typ: tar.TypeDir},
			archiveEntry{name: "var/cache", typ: tar.TypeDir},
			archiveEntry{name: "var/cache/data", typ: tar.TypeDir},
		),
	})
}
