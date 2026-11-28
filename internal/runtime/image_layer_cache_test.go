//go:build !integration && !e2e

package runtime

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
)

// archiveFile is one regular entry in a hand-built Docker save archive.
type archiveFile struct {
	name string
	body []byte
}

func buildImageArchive(t *testing.T, files ...archiveFile) string {
	t.Helper()
	var outer bytes.Buffer
	tw := tar.NewWriter(&outer)
	for _, file := range files {
		if err := tw.WriteHeader(&tar.Header{
			Name: file.name, Typeflag: tar.TypeReg, Mode: 0o644,
			Size: int64(len(file.body)),
		}); err != nil {
			t.Fatalf("write entry %q: %v", file.name, err)
		}
		if _, err := tw.Write(file.body); err != nil {
			t.Fatalf("write entry body %q: %v", file.name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close archive: %v", err)
	}
	return outer.String()
}

func imageManifestJSON(t *testing.T, config string, layers ...string) []byte {
	t.Helper()
	body, err := json.Marshal([]imageSaveManifestEntry{{
		Config: config,
		Layers: layers,
	}})
	if err != nil {
		t.Fatalf("marshal image manifest: %v", err)
	}
	return body
}

// imageConfigFixture returns a small config blob and its digest-addressed name.
func imageConfigFixture() (string, []byte) {
	body := []byte(`{"architecture":"amd64","os":"linux"}`)
	sum := sha256.Sum256(body)
	return fmt.Sprintf("blobs/sha256/%x", sum), body
}

func digestOf(body []byte) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(body))
}

func layerCacheStats(cache *imageLayerScanCache) (entries, records int) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	return len(cache.entries), cache.records
}

func TestImageLayerScanCacheReusesCompletedScan(t *testing.T) {
	cache := newImageLayerScanCache(8, 32)
	key := imageLayerScanKey{digest: "sha256:one", relevant: "tmp"}
	scan := &imageLayerScan{entries: []imageLayerEntry{
		{path: "tmp", kind: imageFSDir},
	}}

	_, _, hit, pending, leader := cache.acquire(key)
	if hit || !leader || pending == nil {
		t.Fatalf("first acquire: hit=%v leader=%v pending=%v", hit, leader, pending)
	}
	cache.complete(key, pending, scan, 1)

	got, records, hit, pending, leader := cache.acquire(key)
	if !hit || leader || pending != nil {
		t.Fatalf("second acquire: hit=%v leader=%v pending=%v", hit, leader, pending)
	}
	if got != scan {
		t.Fatal("cache returned a different scan pointer")
	}
	if records != 1 {
		t.Fatalf("cached records = %d, want 1", records)
	}

	other := imageLayerScanKey{digest: "sha256:one", relevant: "var"}
	if _, _, hit, _, leader := cache.acquire(other); hit || !leader {
		t.Fatalf("different relevant set: hit=%v leader=%v, want a miss", hit, leader)
	}
}

func TestImageLayerScanCacheDoesNotRetainFailure(t *testing.T) {
	cache := newImageLayerScanCache(8, 32)
	key := imageLayerScanKey{digest: "sha256:flaky", relevant: "tmp"}
	_, _, _, pending, leader := cache.acquire(key)
	if !leader {
		t.Fatal("first acquire was not leadership")
	}
	failure := errors.New("corrupt layer")
	cache.fail(key, pending, failure)
	if _, _, hit, _, leader := cache.acquire(key); hit || !leader {
		t.Fatalf("after failure: hit=%v leader=%v, want a fresh leader", hit, leader)
	}
}

func TestImageLayerScanCacheCoalescesConcurrentAcquirers(t *testing.T) {
	cache := newImageLayerScanCache(8, 32)
	key := imageLayerScanKey{digest: "sha256:shared", relevant: "tmp"}
	scan := &imageLayerScan{entries: []imageLayerEntry{
		{path: "tmp", kind: imageFSDir},
	}}

	// The main goroutine is the leader and has not completed yet, so every
	// concurrent acquisition must join the in-flight scan.
	_, _, _, leaderPending, leader := cache.acquire(key)
	if !leader {
		t.Fatal("main acquire was not leadership")
	}

	const waiters = 8
	acquired := make(chan *imageLayerScanPending, waiters)
	finished := make(chan error, waiters)
	var wg sync.WaitGroup
	wg.Add(waiters)
	for range waiters {
		go func() {
			defer wg.Done()
			_, _, hit, pending, isLeader := cache.acquire(key)
			if hit || isLeader || pending == nil {
				acquired <- nil
				return
			}
			acquired <- pending
			<-pending.done
			finished <- pending.err
		}()
	}
	for range waiters {
		if pending := <-acquired; pending == nil {
			t.Fatal("concurrent acquirer did not join the in-flight scan")
		}
	}
	cache.complete(key, leaderPending, scan, 1)
	wg.Wait()
	close(finished)
	for err := range finished {
		if err != nil {
			t.Fatalf("waiter observed %v", err)
		}
	}
	if entries, records := layerCacheStats(cache); entries != 1 || records != 1 {
		t.Fatalf("cache bounds = (%d, %d), want (1, 1)", entries, records)
	}
}

func TestImageLayerScanCacheBoundsRetainedEntriesAndRecords(t *testing.T) {
	cache := newImageLayerScanCache(2, 3)
	for i := 0; i < 5; i++ {
		key := imageLayerScanKey{
			digest:   fmt.Sprintf("sha256:%d", i),
			relevant: "tmp",
		}
		_, _, _, pending, _ := cache.acquire(key)
		cache.complete(key, pending, &imageLayerScan{}, 1)
	}
	entries, records := layerCacheStats(cache)
	if entries > 2 || records > 3 {
		t.Fatalf("cache bounds = (%d, %d), want entries <= 2 and records <= 3",
			entries, records)
	}

	// An entry whose records exceed the whole record budget is not retained.
	oversized := newImageLayerScanCache(2, 3)
	key := imageLayerScanKey{digest: "sha256:oversized", relevant: "tmp"}
	_, _, _, pending, _ := oversized.acquire(key)
	oversized.complete(key, pending, &imageLayerScan{}, 4)
	if _, _, hit, _, leader := oversized.acquire(key); hit || !leader {
		t.Fatalf("oversized entry: hit=%v leader=%v, want a miss", hit, leader)
	}
}

func TestScanImageLayerContentReusesKnownDigest(t *testing.T) {
	cache := newImageLayerScanCache(8, 32)
	relevant := map[string]struct{}{"tmp": {}}
	key := imageLayerScanKey{relevant: relevantPathsKey(relevant)}
	body := layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeDir})
	digest := digestOf(body)

	var firstRecords int
	first, err := scanImageLayerContent(
		context.Background(), cache, key, digest,
		bytes.NewReader(body), relevant, &firstRecords,
	)
	if err != nil {
		t.Fatalf("first scan: %v", err)
	}
	if firstRecords != 1 {
		t.Fatalf("first archive records = %d, want 1", firstRecords)
	}

	var secondRecords int
	second, err := scanImageLayerContent(
		context.Background(), cache, key, digest,
		bytes.NewReader(body), relevant, &secondRecords,
	)
	if err != nil {
		t.Fatalf("second scan: %v", err)
	}
	if second != first {
		t.Fatal("known-digest second scan was not reused from the cache")
	}
	if secondRecords != 1 {
		t.Fatalf("second archive records = %d, want 1", secondRecords)
	}

	otherRelevant := map[string]struct{}{"var": {}}
	otherKey := imageLayerScanKey{relevant: relevantPathsKey(otherRelevant)}
	var otherRecords int
	third, err := scanImageLayerContent(
		context.Background(), cache, otherKey, digest,
		bytes.NewReader(body), otherRelevant, &otherRecords,
	)
	if err != nil {
		t.Fatalf("different relevant set: %v", err)
	}
	if third == first {
		t.Fatal("a different relevant set reused the wrong scan")
	}
}

func TestReadImageArchiveReusesSharedLayerWithCorrectLayerOrder(t *testing.T) {
	cache := newImageLayerScanCache(8, 32)
	relevant := map[string]struct{}{"run": {}}
	base := layerTar(t, archiveEntry{
		name: "run", typ: tar.TypeSymlink, linkname: "/etc",
	})
	replacement := layerTar(t,
		archiveEntry{name: ".wh.run", typ: tar.TypeReg},
		archiveEntry{name: "run", typ: tar.TypeDir},
	)
	baseOnly := imageSaveBodyAddressed(t,
		archiveLayer{body: base, gzip: true})
	replaced := imageSaveBodyAddressed(t,
		archiveLayer{body: base, gzip: true},
		archiveLayer{body: replacement, gzip: true})

	read := func(archive string) map[string]imageFSEntryKind {
		t.Helper()
		state, _, err := readImageArchiveWithCache(
			context.Background(), strings.NewReader(archive), relevant, cache)
		if err != nil {
			t.Fatalf("read archive: %v", err)
		}
		return state
	}

	if got := read(baseOnly)["run"]; got != imageFSSymlink {
		t.Fatalf("base-only /run kind = %v, want symlink", got)
	}
	if got := read(replaced)["run"]; got != imageFSDir {
		t.Fatalf("replaced /run kind = %v, want directory", got)
	}
	// Re-reading the first archive must replay the cached per-layer mutation,
	// not a final state captured from the second archive.
	if got := read(baseOnly)["run"]; got != imageFSSymlink {
		t.Fatalf("re-read base-only /run kind = %v, want symlink", got)
	}
}

func TestReadImageArchiveRejectsLayerDigestMismatch(t *testing.T) {
	body := layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeDir})
	wrong := fmt.Sprintf("blobs/sha256/%064x", 1)
	archive := imageSaveBody(t, archiveLayer{name: wrong, body: body})
	_, err := readImageFilesystem(
		context.Background(), strings.NewReader(archive),
		map[string]struct{}{"tmp": {}})
	if err == nil || !strings.Contains(err.Error(),
		"does not match declared digest") {
		t.Fatalf("error = %v, want a declared-digest mismatch", err)
	}
}

func TestReadImageArchiveRejectsConfigDigestMismatch(t *testing.T) {
	configName, _ := imageConfigFixture()
	layerBody := layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeDir})
	layerName := fmt.Sprintf("blobs/sha256/%x", sha256.Sum256(layerBody))
	archive := buildImageArchive(t,
		archiveFile{name: configName, body: []byte(`{"tampered":true}`)},
		archiveFile{name: layerName, body: layerBody},
		archiveFile{
			name: "manifest.json",
			body: imageManifestJSON(t, configName, layerName),
		},
	)
	_, err := readImageFilesystem(
		context.Background(), strings.NewReader(archive),
		map[string]struct{}{"tmp": {}})
	if err == nil || !strings.Contains(err.Error(),
		"image config content does not match declared digest") {
		t.Fatalf("error = %v, want a config-digest mismatch", err)
	}
}

func TestReadImageArchiveRejectsMissingConfig(t *testing.T) {
	layerBody := layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeDir})
	layerName := fmt.Sprintf("blobs/sha256/%x", sha256.Sum256(layerBody))
	configName := fmt.Sprintf("blobs/sha256/%064x", 2)
	archive := buildImageArchive(t,
		archiveFile{name: layerName, body: layerBody},
		archiveFile{
			name: "manifest.json",
			body: imageManifestJSON(t, configName, layerName),
		},
	)
	_, err := readImageFilesystem(
		context.Background(), strings.NewReader(archive),
		map[string]struct{}{"tmp": {}})
	if err == nil || !strings.Contains(err.Error(),
		"missing config blob") {
		t.Fatalf("error = %v, want a missing-config failure", err)
	}
}

func TestReadImageArchiveRejectsDuplicateLayerEntry(t *testing.T) {
	configName, configBody := imageConfigFixture()
	layerBody := layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeDir})
	layerName := fmt.Sprintf("blobs/sha256/%x", sha256.Sum256(layerBody))
	archive := buildImageArchive(t,
		archiveFile{name: configName, body: configBody},
		archiveFile{name: layerName, body: layerBody},
		archiveFile{name: layerName, body: layerBody},
		archiveFile{
			name: "manifest.json",
			body: imageManifestJSON(t, configName, layerName),
		},
	)
	_, err := readImageFilesystem(
		context.Background(), strings.NewReader(archive),
		map[string]struct{}{"tmp": {}})
	if err == nil || !strings.Contains(err.Error(),
		"duplicate entry") {
		t.Fatalf("error = %v, want a duplicate-entry failure", err)
	}
}

func TestReadImageArchiveRejectsCorruptReferencedLayer(t *testing.T) {
	body := []byte("not a tar or gzip stream")
	archive := imageSaveBodyAddressed(t,
		archiveLayer{body: body})
	_, err := readImageFilesystem(
		context.Background(), strings.NewReader(archive),
		map[string]struct{}{"tmp": {}})
	if err == nil || !strings.Contains(err.Error(),
		"inspect image layer") {
		t.Fatalf("error = %v, want a corrupt-layer failure", err)
	}
}

func TestReadImageArchiveWithCacheHandlesConcurrentReaders(t *testing.T) {
	cache := newImageLayerScanCache(16, 1024)
	relevant := map[string]struct{}{"tmp": {}, "run": {}}
	archive := imageSaveBodyAddressed(t,
		archiveLayer{
			body: layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeDir}),
			gzip: true,
		},
		archiveLayer{
			body: layerTar(t, archiveEntry{name: "run", typ: tar.TypeDir}),
			gzip: true,
		},
	)

	const readers = 8
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	wg.Add(readers)
	for range readers {
		go func() {
			defer wg.Done()
			state, _, err := readImageArchiveWithCache(
				context.Background(), strings.NewReader(archive),
				relevant, cache)
			if err != nil {
				errs <- err
				return
			}
			if state["tmp"] != imageFSDir || state["run"] != imageFSDir {
				errs <- fmt.Errorf("unexpected state %v", state)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent reader: %v", err)
	}
	if entries, _ := layerCacheStats(cache); entries != 2 {
		t.Fatalf("cached entries = %d, want the two shared layers", entries)
	}
}

func TestImageArchiveIdentityValidatesImageID(t *testing.T) {
	configDigest := "sha256:" + strings.Repeat("a", 64)
	indexDigest := "sha256:" + strings.Repeat("b", 64)
	other := "sha256:" + strings.Repeat("c", 64)

	oci := imageArchiveIdentity{
		configDigest: configDigest,
		hasIndex:     true,
		indexDigests: []string{indexDigest},
	}
	for _, id := range []string{configDigest, indexDigest} {
		if err := oci.validateImageID(id); err != nil {
			t.Fatalf("OCI identity rejected %s: %v", id, err)
		}
	}
	if err := oci.validateImageID(other); err == nil {
		t.Fatal("OCI identity accepted an unrelated image ID")
	}

	legacy := imageArchiveIdentity{
		configDigest: configDigest,
		legacyConfig: true,
	}
	if err := legacy.validateImageID(configDigest); err != nil {
		t.Fatalf("legacy identity rejected its config digest: %v", err)
	}
	if err := legacy.validateImageID(other); err == nil {
		t.Fatal("legacy identity accepted an unrelated image ID")
	}
}

func TestReadImageArchiveParsesOCIIndexIdentity(t *testing.T) {
	configName, configBody := imageConfigFixture()
	layerBody := layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeDir})
	layerName := fmt.Sprintf("blobs/sha256/%x", sha256.Sum256(layerBody))
	indexDigest := "sha256:" + strings.Repeat("e", 64)
	indexBody := []byte(
		`{"schemaVersion":2,"manifests":[{"digest":"` + indexDigest + `"}]}`)
	archive := buildImageArchive(t,
		archiveFile{name: configName, body: configBody},
		archiveFile{name: layerName, body: layerBody},
		archiveFile{
			name: "manifest.json",
			body: imageManifestJSON(t, configName, layerName),
		},
		archiveFile{name: "index.json", body: indexBody},
	)
	_, identity, err := readImageArchive(
		context.Background(), strings.NewReader(archive),
		map[string]struct{}{"tmp": {}})
	if err != nil {
		t.Fatalf("read archive: %v", err)
	}
	if !identity.hasIndex {
		t.Fatal("OCI index identity was not recorded")
	}
	if err := identity.validateImageID(indexDigest); err != nil {
		t.Fatalf("index digest rejected: %v", err)
	}
	if err := identity.validateImageID(
		"sha256:" + strings.Repeat("f", 64),
	); err == nil {
		t.Fatal("archive accepted an image ID its index does not describe")
	}
}

func TestReadImageArchiveParsesLegacyConfigIdentity(t *testing.T) {
	configBody := []byte(`{"legacy":true}`)
	sum := sha256.Sum256(configBody)
	configDigest := fmt.Sprintf("sha256:%x", sum)
	configName := fmt.Sprintf("%x.json", sum)
	layerBody := layerTar(t, archiveEntry{name: "tmp", typ: tar.TypeDir})
	layerName := "legacy/layer.tar"
	archive := buildImageArchive(t,
		archiveFile{name: configName, body: configBody},
		archiveFile{name: layerName, body: layerBody},
		archiveFile{
			name: "manifest.json",
			body: imageManifestJSON(t, configName, layerName),
		},
	)
	_, identity, err := readImageArchive(
		context.Background(), strings.NewReader(archive),
		map[string]struct{}{"tmp": {}})
	if err != nil {
		t.Fatalf("read archive: %v", err)
	}
	if !identity.legacyConfig {
		t.Fatal("legacy config identity was not recorded")
	}
	if err := identity.validateImageID(configDigest); err != nil {
		t.Fatalf("legacy config digest rejected: %v", err)
	}
	if err := identity.validateImageID(
		"sha256:" + strings.Repeat("a", 64),
	); err == nil {
		t.Fatal("legacy archive accepted an unrelated image ID")
	}
}

func TestParseImageIndexDigests(t *testing.T) {
	digest := "sha256:" + strings.Repeat("d", 64)
	digests, err := parseImageIndexDigests([]byte(
		`{"schemaVersion":2,"manifests":[{"digest":"` + digest + `"}]}`))
	if err != nil {
		t.Fatalf("parse index: %v", err)
	}
	if len(digests) != 1 || digests[0] != digest {
		t.Fatalf("index digests = %v, want [%s]", digests, digest)
	}
	if _, err := parseImageIndexDigests([]byte(
		`{"manifests":[{"digest":"sha256:short"}]}`)); err == nil {
		t.Fatal("index parser accepted a malformed digest")
	}
	if _, err := parseImageIndexDigests([]byte(`{"manifests":[]}`)); err == nil {
		t.Fatal("index parser accepted an empty manifest list")
	}
}
