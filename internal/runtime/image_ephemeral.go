package runtime

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/moby/moby/client"
)

// ephemeralImageInspectTimeout bounds the ImageSave stream used to prove a
// service ephemeral target is safe. The image archive can be large, so the bound
// is deliberately generous; a daemon that cannot deliver it in time fails the
// create closed rather than letting the check block indefinitely.
const ephemeralImageInspectTimeout = 5 * time.Minute

// maxImageManifestBytes bounds the in-memory image manifest read from a Docker
// image archive. Real manifests are a few KiB; anything larger is malformed or
// hostile.
const maxImageManifestBytes = 1 << 20

// maxImageArchiveLayers, maxImageLayerRecords, and
// maxImageArchiveRelevantRecords bound the state retained while replaying an
// untrusted image archive. Real images have far fewer layers and relevant path
// entries; a higher count fails the inspection closed.
const (
	maxImageArchiveLayers          = 4096
	maxImageLayerRecords           = 4096
	maxImageArchiveRelevantRecords = 65536
)

// Image config and OCI index blobs are metadata, not filesystem layers, and are
// always tiny in a real save. They are buffered so their content digests can be
// verified after manifest.json (which may appear last) identifies them. The
// entry and byte bounds keep a hostile archive from turning that capture into
// unbounded memory.
const (
	maxImageMetadataBlobBytes       = 1 << 20
	maxImageCapturedMetadataBytes   = 8 << 20
	maxImageCapturedMetadataEntries = 128
)

// errImageLayerTooManyRecords fails closed when a layer repeats relevant paths
// beyond the inspection bound. Real layers have only a handful.
var errImageLayerTooManyRecords = fmt.Errorf(
	"image layer exceeds %d ephemeral-relevant entries", maxImageLayerRecords)

var errImageArchiveTooManyRecords = fmt.Errorf(
	"image archive exceeds %d ephemeral-relevant entries",
	maxImageArchiveRelevantRecords)

// layerRecordLimitReached reports whether one layer's retained records have hit
// the inspection bound.
func layerRecordLimitReached(scan *imageLayerScan) bool {
	return len(scan.entries)+len(scan.removals) >= maxImageLayerRecords
}

// imageFSEntryKind is the only filesystem information Relay needs about the
// components leading to a service ephemeral target.
type imageFSEntryKind uint8

const (
	imageFSDir imageFSEntryKind = iota + 1
	imageFSSymlink
	imageFSOther
)

// imageLayerEntry is one relevant path set by a layer.
type imageLayerEntry struct {
	path string
	kind imageFSEntryKind
}

// imageLayerRemoval is an OCI whiteout that removes lower-layer paths.
type imageLayerRemoval struct {
	path   string
	opaque bool
}

// imageLayerScan records the relevant mutations of one layer, before the
// archive's manifest (which may appear after the layers) establishes layer
// order.
type imageLayerScan struct {
	entries  []imageLayerEntry
	removals []imageLayerRemoval
	err      error
}

// imageSaveManifestEntry is the subset of Docker's manifest.json Relay needs.
type imageSaveManifestEntry struct {
	Config string   `json:"Config"`
	Layers []string `json:"Layers"`
}

// validateImageEphemeralTargets proves, using the exact immutable image content
// ID and BEFORE any workload ContainerCreate, that every writable volume target
// (Relay's implicit /tmp and configured service ephemeral destinations) and each
// parent component is not a symlink, and that every existing component is a
// directory. Docker follows symlinks in the container rootfs when applying mount
// destinations; without this check an image containing `/tmp -> /etc` or
// `/var/cache -> /etc` could turn Relay's writable volume into a writable mount
// over `/etc`, defeating ReadonlyRootfs.
//
// The image filesystem is inspected from its Docker save archive. No image code
// is executed: Relay only reads layer tar headers and rejects any symlink or
// non-directory component on the path. The target itself must already exist as a
// directory: an anonymous volume inherits the destination directory's owner and
// mode only when Docker can copy it from the image, so a missing target would
// remain a root-owned volume that the image's non-root user cannot write. An
// archive that cannot be read or decoded fails closed.
func validateImageEphemeralTargets(
	ctx context.Context,
	cli *client.Client,
	imageID string,
	destinations []string,
) error {
	if len(destinations) == 0 {
		return nil
	}
	if strings.TrimSpace(imageID) == "" {
		return errors.New("writable mount validation: immutable image ID is missing")
	}
	relevant := ephemeralRelevantPaths(destinations)

	inspectCtx, cancel := context.WithTimeout(
		ctx, ephemeralImageInspectTimeout)
	defer cancel()
	saved, err := cli.ImageSave(inspectCtx, []string{imageID})
	if err != nil {
		return fmt.Errorf("inspect image filesystem %q: %w", imageID, err)
	}
	defer saved.Close()
	state, identity, err := readImageArchive(inspectCtx, saved, relevant)
	if err != nil {
		return fmt.Errorf("inspect image filesystem %q: %w", imageID, err)
	}
	// The validation is cached by imageID, and the layer cache is keyed by
	// layer content digests. When the archive exposes an immutable identity
	// (OCI index or legacy config), prove that it describes the ID the caller
	// pinned instead of trusting a mismatched archive.
	if err := identity.validateImageID(imageID); err != nil {
		return fmt.Errorf("inspect image filesystem %q: %w", imageID, err)
	}
	for _, destination := range destinations {
		for _, component := range ephemeralPathAndAncestors(destination) {
			kind, ok := state[component]
			if !ok {
				// Missing ancestors cannot redirect anything; the final
				// component is checked separately below because the volume
				// must inherit a real directory's ownership and mode.
				continue
			}
			display := "/" + component
			switch kind {
			case imageFSSymlink:
				return fmt.Errorf(
					"writable destination %q is redirected through symlink %q "+
						"in image %q",
					destination, display, imageID)
			case imageFSDir:
			default:
				return fmt.Errorf(
					"writable destination %q has non-directory component %q "+
						"in image %q",
					destination, display, imageID)
			}
		}
		target := strings.TrimPrefix(path.Clean(destination), "/")
		if _, ok := state[target]; !ok {
			return fmt.Errorf(
				"writable destination %q must already exist as a directory "+
					"in image %q so its ownership and mode can be copied into "+
					"the anonymous volume",
				destination, imageID)
		}
	}
	return nil
}

// ephemeralImageValidationKey identifies one reusable image-filesystem validation.
// Both fields are required: the same image validated for one destination set
// says nothing about another set, and the same set against different image
// content says nothing about that content. targets is a NUL-joined, sorted copy
// of the destinations; a NUL cannot occur in a container path, so components
// cannot run together across the join.
type ephemeralImageValidationKey struct {
	imageID string
	targets string
}

// ephemeralImageValidation is one in-flight or completed validation. done is closed
// after err is set. A successful validation stays in the cache; a failed one is
// removed so the next request re-inspects. Waiters already holding a pointer to
// a removed entry still observe its result.
type ephemeralImageValidation struct {
	done chan struct{}
	err  error
}

// imageEphemeralValidationCache coalesces concurrent validations of the same
// (immutable image ID, destination set) and reuses successful outcomes for the
// life of the Manager. It is deliberately in-memory only: an image ID is
// content-addressed, so an entry can never describe different bytes, and a
// worker restart simply validates again once.
type imageEphemeralValidationCache struct {
	mu      sync.Mutex
	entries map[ephemeralImageValidationKey]*ephemeralImageValidation
}

// validate runs fn unless a successful validation for key is already known, and
// coalesces concurrent callers onto one invocation. fn runs on the leader's
// context; a waiter honors its own cancellation. A failure is reported to every
// caller coalesced onto it and is then forgotten, never reused.
func (c *imageEphemeralValidationCache) validate(
	ctx context.Context,
	key ephemeralImageValidationKey,
	fn func(context.Context) error,
) error {
	c.mu.Lock()
	if entry, ok := c.entries[key]; ok {
		c.mu.Unlock()
		select {
		case <-entry.done:
			return entry.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	entry := &ephemeralImageValidation{done: make(chan struct{})}
	if c.entries == nil {
		c.entries = make(map[ephemeralImageValidationKey]*ephemeralImageValidation)
	}
	c.entries[key] = entry
	c.mu.Unlock()

	err := fn(ctx)

	c.mu.Lock()
	entry.err = err
	if err != nil {
		// A failure (including a cancelled inspection) must never be reused:
		// the next request has to retry against the daemon.
		delete(c.entries, key)
	}
	close(entry.done)
	c.mu.Unlock()
	return err
}

// validated reports whether a successful validation for the exact image ID and
// target set is already known. An in-flight validation is NOT treated as valid:
// callers that must fail closed before a create cannot wait on or bypass a
// validation that has not completed.
func (c *imageEphemeralValidationCache) validated(
	imageID string,
	destinations []string,
) bool {
	key := ephemeralImageValidationKey{
		imageID: imageID,
		targets: ephemeralTargetsKey(destinations),
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return false
	}
	select {
	case <-entry.done:
		return entry.err == nil
	default:
		return false
	}
}

// validateImageEphemeralTargetsCached is the Manager-scoped form of
// validateImageEphemeralTargets used by preparation and service creates.
// Successful validations are reused per immutable image content ID and exact
// destination set, and concurrent requests for the same pair coalesce onto one
// archive read, so repeated replicas do not each stream the same image. It is
// also the seeding point for execution creates: they only consult the cached
// success and never scan on the invocation context. Failures are never reused,
// and a missing immutable ID still fails closed before any cache lookup.
func (m *Manager) validateImageEphemeralTargetsCached(
	ctx context.Context,
	imageID string,
	destinations []string,
) error {
	if len(destinations) == 0 {
		return nil
	}
	if strings.TrimSpace(imageID) == "" {
		return errors.New("writable mount validation: immutable image ID is missing")
	}
	key := ephemeralImageValidationKey{
		imageID: imageID,
		targets: ephemeralTargetsKey(destinations),
	}
	return m.ephemeralChecks.validate(
		ctx, key, func(validateCtx context.Context) error {
			return validateImageEphemeralTargets(
				validateCtx, m.cli, imageID, destinations)
		})
}

// ephemeralTargetsKey renders the exact destination set as a cache-key component.
// Sorting removes declaration-order sensitivity; NUL joining keeps ["/a",
// "/b"] distinct from ["/a/b"]. It does not deduplicate: an invalid duplicate
// is rejected before this point, and preserving it means the key never hides a
// caller's input.
func ephemeralTargetsKey(destinations []string) string {
	sorted := append([]string(nil), destinations...)
	sort.Strings(sorted)
	return strings.Join(sorted, "\x00")
}

// ephemeralRelevantPaths returns the container path components (without leading
// slash) whose final image filesystem type can affect a configured ephemeral volume
// target: every target and each of its ancestors.
func ephemeralRelevantPaths(destinations []string) map[string]struct{} {
	relevant := make(map[string]struct{}, len(destinations)*4)
	for _, destination := range destinations {
		for _, component := range ephemeralPathAndAncestors(destination) {
			relevant[component] = struct{}{}
		}
	}
	return relevant
}

// ephemeralPathAndAncestors returns the slash-separated components of a canonical
// absolute container path, from the first component through the target itself.
// The root component is omitted because it is always a directory.
func ephemeralPathAndAncestors(containerPath string) []string {
	trimmed := strings.TrimPrefix(path.Clean(containerPath), "/")
	if trimmed == "" || trimmed == "." {
		return nil
	}
	parts := strings.Split(trimmed, "/")
	out := make([]string, 0, len(parts))
	current := ""
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if current == "" {
			current = part
		} else {
			current += "/" + part
		}
		out = append(out, current)
	}
	return out
}

// readImageFilesystem reads a Docker save archive and returns the FINAL type of
// every relevant path. It is the test-facing form of readImageArchive; callers
// that need the archive's self-declared identity use that function directly.
func readImageFilesystem(
	ctx context.Context,
	archive io.Reader,
	relevant map[string]struct{},
) (map[string]imageFSEntryKind, error) {
	state, _, err := readImageArchive(ctx, archive, relevant)
	return state, err
}

// imageArchiveIdentity is the immutable identity an archive declares for itself.
// configDigest is the config blob's verified content digest; legacyConfig marks
// the legacy `<config-hex>.json` naming. hasIndex and indexDigests describe an
// OCI layout's top-level index, whose manifest list is what Docker pins as the
// containerd-store image ID.
type imageArchiveIdentity struct {
	configDigest string
	legacyConfig bool
	hasIndex     bool
	indexDigests []string
}

// validateImageID proves that the archive describes the image ID the caller
// pinned. OCI archives are checked against their index; legacy archives against
// their config digest. An archive that exposes neither form is still safe to
// scan because every cached layer is keyed by the digest of its actual bytes,
// but there is no image-ID claim to compare in that case.
func (id imageArchiveIdentity) validateImageID(imageID string) error {
	if id.hasIndex {
		if imageID == id.configDigest {
			return nil
		}
		for _, digest := range id.indexDigests {
			if imageID == digest {
				return nil
			}
		}
		return fmt.Errorf(
			"image archive index does not describe image %q", imageID)
	}
	if id.legacyConfig && imageID != id.configDigest {
		return fmt.Errorf(
			"image archive config %s does not match image %q",
			id.configDigest, imageID)
	}
	return nil
}

// readImageArchive reads a Docker save archive and returns the final type of
// every relevant path plus the archive's verified identity. Docker's save format
// is either a legacy Docker archive (`<id>/layer.tar`) or, with the containerd
// image store, an OCI layout (`blobs/sha256/...`); both carry a Docker-style
// manifest.json listing layer order. Layers may be uncompressed or
// gzip-compressed.
//
// The manifest can appear after the layers, so per-layer relevant mutations are
// collected by outer archive name and replayed in manifest order. Only relevant
// paths are retained, and archive file contents are never written or executed.
func readImageArchive(
	ctx context.Context,
	archive io.Reader,
	relevant map[string]struct{},
) (map[string]imageFSEntryKind, imageArchiveIdentity, error) {
	return readImageArchiveWithCache(
		ctx, archive, relevant, processImageLayerScanCache)
}

// readImageArchiveWithCache is readImageArchive with an explicit layer-scan
// cache. Production uses the process-wide cache; tests use a fresh one to
// isolate reuse from earlier archives.
//
// Metadata blobs small enough to be a config or OCI manifest are captured up to
// a bounded budget, because manifest.json may name them only after they have
// streamed past. Layer scans are reused only under the digest of the layer's
// actual bytes: a digest-named blob is verified against its name, and an
// unnamed legacy layer is keyed by the hash computed while scanning it. Archive
// file contents are never written or executed.
func readImageArchiveWithCache(
	ctx context.Context,
	archive io.Reader,
	relevant map[string]struct{},
	cache *imageLayerScanCache,
) (map[string]imageFSEntryKind, imageArchiveIdentity, error) {
	relevantKey := relevantPathsKey(relevant)
	tr := tar.NewReader(archive)
	scans := make(map[string]*imageLayerScan)
	captured := make(map[string][]byte)
	capturedBytes := 0
	seen := make(map[string]struct{})
	var manifestJSON, indexJSON []byte
	var seenManifest, seenIndex bool
	archiveRecords := 0

	for {
		if err := ctx.Err(); err != nil {
			return nil, imageArchiveIdentity{}, err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, imageArchiveIdentity{},
				fmt.Errorf("read image archive: %w", err)
		}
		name, err := cleanArchiveEntryName(hdr.Name)
		if err != nil {
			return nil, imageArchiveIdentity{}, err
		}
		if name == "manifest.json" {
			if seenManifest {
				return nil, imageArchiveIdentity{}, errors.New(
					"image archive has duplicate manifest.json")
			}
			seenManifest = true
			data, err := readBoundedImageMetadata(tr, "manifest")
			if err != nil {
				return nil, imageArchiveIdentity{}, err
			}
			manifestJSON = data
			continue
		}
		if name == "index.json" {
			if seenIndex {
				return nil, imageArchiveIdentity{}, errors.New(
					"image archive has duplicate index.json")
			}
			seenIndex = true
			data, err := readBoundedImageMetadata(tr, "index")
			if err != nil {
				return nil, imageArchiveIdentity{}, err
			}
			indexJSON = data
			continue
		}
		if !isImageMetadataCandidate(name) {
			continue
		}
		if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeRegA {
			continue
		}
		if _, ok := seen[name]; ok {
			return nil, imageArchiveIdentity{}, fmt.Errorf(
				"image archive contains duplicate entry %q", name)
		}
		if len(seen) >= maxImageArchiveLayers {
			return nil, imageArchiveIdentity{}, fmt.Errorf(
				"image archive exceeds %d layers", maxImageArchiveLayers)
		}
		seen[name] = struct{}{}
		if canCaptureImageMetadata(
			hdr.Size, len(captured), capturedBytes,
		) {
			data, err := readImageMetadataEntry(tr, hdr.Size)
			if err != nil {
				return nil, imageArchiveIdentity{}, err
			}
			if isImageLayerCandidate(name) && !looksLikeJSONBlob(data) {
				// Small layer blobs are scanned here instead of being
				// retained, so many of them cannot consume the bounded
				// metadata budget before the config is seen.
				declaredDigest, _ := imageArchiveBlobDigest(name)
				scan, err := scanImageLayerContent(
					ctx, cache,
					imageLayerScanKey{relevant: relevantKey},
					declaredDigest, bytes.NewReader(data), relevant,
					&archiveRecords,
				)
				if err != nil {
					return nil, imageArchiveIdentity{}, err
				}
				if errors.Is(scan.err, errImageArchiveTooManyRecords) {
					return nil, imageArchiveIdentity{}, scan.err
				}
				scans[name] = scan
				continue
			}
			captured[name] = data
			capturedBytes += len(data)
			continue
		}
		if !isImageLayerCandidate(name) {
			continue
		}
		declaredDigest, _ := imageArchiveBlobDigest(name)
		scan, err := scanImageLayerContent(
			ctx, cache,
			imageLayerScanKey{relevant: relevantKey},
			declaredDigest, tr, relevant, &archiveRecords,
		)
		if err != nil {
			return nil, imageArchiveIdentity{}, err
		}
		if errors.Is(scan.err, errImageArchiveTooManyRecords) {
			return nil, imageArchiveIdentity{}, scan.err
		}
		scans[name] = scan
	}

	if len(manifestJSON) == 0 {
		return nil, imageArchiveIdentity{},
			errors.New("image archive has no manifest.json")
	}
	var manifest []imageSaveManifestEntry
	if err := json.Unmarshal(manifestJSON, &manifest); err != nil {
		return nil, imageArchiveIdentity{},
			fmt.Errorf("decode image manifest: %w", err)
	}
	if len(manifest) != 1 {
		return nil, imageArchiveIdentity{}, fmt.Errorf(
			"image archive describes %d images, want exactly one",
			len(manifest))
	}
	if len(manifest[0].Layers) == 0 {
		return nil, imageArchiveIdentity{},
			errors.New("image archive declares no layers")
	}

	layerNames := make([]string, 0, len(manifest[0].Layers))
	for _, layerName := range manifest[0].Layers {
		name, err := cleanArchiveEntryName(layerName)
		if err != nil {
			return nil, imageArchiveIdentity{}, err
		}
		layerNames = append(layerNames, name)
	}

	identity, err := imageArchiveIdentityFromConfig(manifest[0].Config, captured)
	if err != nil {
		return nil, imageArchiveIdentity{}, err
	}
	if len(indexJSON) > 0 {
		digests, err := parseImageIndexDigests(indexJSON)
		if err != nil {
			return nil, imageArchiveIdentity{}, err
		}
		identity.hasIndex = true
		identity.indexDigests = digests
	}

	state := make(map[string]imageFSEntryKind)
	for _, name := range layerNames {
		if err := ctx.Err(); err != nil {
			return nil, imageArchiveIdentity{}, err
		}
		scan, ok := scans[name]
		if !ok {
			data, capturedLayer := captured[name]
			if !capturedLayer {
				return nil, imageArchiveIdentity{}, fmt.Errorf(
					"image archive is missing layer %q", name)
			}
			declaredDigest, _ := imageArchiveBlobDigest(name)
			scan, err = scanImageLayerContent(
				ctx, cache,
				imageLayerScanKey{relevant: relevantKey},
				declaredDigest, bytes.NewReader(data), relevant,
				&archiveRecords,
			)
			if err != nil {
				return nil, imageArchiveIdentity{}, err
			}
			if errors.Is(scan.err, errImageArchiveTooManyRecords) {
				return nil, imageArchiveIdentity{}, scan.err
			}
			scans[name] = scan
		}
		if scan.err != nil {
			return nil, imageArchiveIdentity{}, fmt.Errorf(
				"inspect image layer %q: %w", name, scan.err)
		}
		applyImageLayer(state, scan)
	}
	return state, identity, nil
}

// isImageMetadataCandidate identifies entries whose bytes may be needed after
// manifest.json is read: layer candidates plus JSON metadata such as a legacy
// Docker config (`<config-hex>.json`).
func isImageMetadataCandidate(name string) bool {
	return isImageLayerCandidate(name) || strings.HasSuffix(name, ".json")
}

func canCaptureImageMetadata(size int64, entries, bytes int) bool {
	return size >= 0 && size <= maxImageMetadataBlobBytes &&
		entries < maxImageCapturedMetadataEntries &&
		bytes+int(size) <= maxImageCapturedMetadataBytes
}

func readImageMetadataEntry(r io.Reader, size int64) ([]byte, error) {
	if size < 0 || size > maxImageMetadataBlobBytes {
		return nil, fmt.Errorf(
			"image archive entry size %d exceeds metadata bound", size)
	}
	data := make([]byte, int(size))
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, fmt.Errorf("read image archive entry: %w", err)
	}
	return data, nil
}

// looksLikeJSONBlob distinguishes metadata blobs (config, OCI index, image
// manifest) from tar or gzip layer blobs. A false negative only changes when a
// layer is scanned, never how it is interpreted; a false positive only retains
// a layer within the bounded metadata budget until the manifest orders it.
func looksLikeJSONBlob(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	return len(trimmed) > 0 && trimmed[0] == '{'
}

// imageArchiveIdentityFromConfig verifies that the manifest's config entry was
// captured and that its content matches the digest its archive name declares.
func imageArchiveIdentityFromConfig(
	configName string,
	captured map[string][]byte,
) (imageArchiveIdentity, error) {
	if strings.TrimSpace(configName) == "" {
		return imageArchiveIdentity{},
			errors.New("image archive declares no config")
	}
	name, err := cleanArchiveEntryName(configName)
	if err != nil {
		return imageArchiveIdentity{}, err
	}
	data, ok := captured[name]
	if !ok {
		return imageArchiveIdentity{}, fmt.Errorf(
			"image archive is missing config blob %q", name)
	}
	sum := sha256.Sum256(data)
	content := fmt.Sprintf("sha256:%x", sum)
	if digest, ok := imageArchiveBlobDigest(name); ok {
		if digest != content {
			return imageArchiveIdentity{}, fmt.Errorf(
				"image config content does not match declared digest %s",
				digest)
		}
		return imageArchiveIdentity{configDigest: digest}, nil
	}
	stem, ok := strings.CutSuffix(name, ".json")
	if ok && isLowerHexDigest(path.Base(stem)) {
		legacy := "sha256:" + path.Base(stem)
		if legacy != content {
			return imageArchiveIdentity{}, fmt.Errorf(
				"image config content does not match %q", name)
		}
		return imageArchiveIdentity{
			configDigest: legacy,
			legacyConfig: true,
		}, nil
	}
	return imageArchiveIdentity{}, fmt.Errorf(
		"image archive config entry %q has no verifiable digest", name)
}

func parseImageIndexDigests(data []byte) ([]string, error) {
	var index struct {
		Manifests []struct {
			Digest string `json:"digest"`
		} `json:"manifests"`
	}
	if err := json.Unmarshal(data, &index); err != nil {
		return nil, fmt.Errorf("decode image index: %w", err)
	}
	if len(index.Manifests) == 0 {
		return nil, errors.New("image index declares no manifests")
	}
	digests := make([]string, 0, len(index.Manifests))
	for _, manifest := range index.Manifests {
		digest, ok := normalizeImageDigest(manifest.Digest)
		if !ok {
			return nil, fmt.Errorf(
				"image index has invalid manifest digest %q",
				manifest.Digest)
		}
		digests = append(digests, digest)
	}
	return digests, nil
}

const imageArchiveSHA256Prefix = "blobs/sha256/"

// imageArchiveBlobDigest returns the content digest an OCI blob name declares.
func imageArchiveBlobDigest(name string) (string, bool) {
	digest, ok := strings.CutPrefix(name, imageArchiveSHA256Prefix)
	if !ok || !isLowerHexDigest(digest) {
		return "", false
	}
	return "sha256:" + digest, true
}

func normalizeImageDigest(raw string) (string, bool) {
	digest, ok := strings.CutPrefix(raw, "sha256:")
	if !ok || !isLowerHexDigest(digest) {
		return "", false
	}
	return "sha256:" + digest, true
}

func isLowerHexDigest(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func relevantPathsKey(relevant map[string]struct{}) string {
	paths := make([]string, 0, len(relevant))
	for p := range relevant {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return strings.Join(paths, "\x00")
}

func imageLayerRecordCount(scan *imageLayerScan) int {
	return len(scan.entries) + len(scan.removals)
}

func addImageArchiveRecords(archiveRecords *int, records int) error {
	if records < 0 || records > maxImageArchiveRelevantRecords ||
		*archiveRecords > maxImageArchiveRelevantRecords-records {
		return errImageArchiveTooManyRecords
	}
	*archiveRecords += records
	return nil
}

// scanImageLayerContent returns the relevant mutations of one layer, reusing a
// cached scan when the blob's declared content digest is already known. A
// digest-named layer is always re-hashed before reuse, so a corrupt or
// mismatched archive cannot inherit another image's scan. A layer whose archive
// name carries no digest (legacy Docker layers) is scanned first and only then
// keyed by the digest of its actual bytes.
func scanImageLayerContent(
	ctx context.Context,
	cache *imageLayerScanCache,
	key imageLayerScanKey,
	declaredDigest string,
	content io.Reader,
	relevant map[string]struct{},
	archiveRecords *int,
) (*imageLayerScan, error) {
	if declaredDigest == "" {
		scan, digest, err := scanAndHashImageLayer(
			ctx, content, relevant, archiveRecords, "")
		if err != nil {
			return nil, err
		}
		if scan.err == nil {
			key.digest = digest
			cache.store(key, scan, imageLayerRecordCount(scan))
		}
		return scan, nil
	}
	key.digest = declaredDigest
	for {
		scan, records, hit, pending, leader := cache.acquire(key)
		if hit {
			if err := verifyImageLayerDigest(content, declaredDigest); err != nil {
				return nil, err
			}
			if err := addImageArchiveRecords(archiveRecords, records); err != nil {
				return nil, err
			}
			return scan, nil
		}
		if leader {
			return scanImageLayerAsLeader(
				ctx, cache, key, declaredDigest, content, relevant,
				archiveRecords, pending,
			)
		}
		select {
		case <-pending.done:
			if pending.err != nil {
				// The leader's failure can be specific to its archive (its
				// aggregate bound) or its context. Retry with this archive's
				// bytes and context rather than inheriting that outcome.
				continue
			}
			if err := verifyImageLayerDigest(content, declaredDigest); err != nil {
				return nil, err
			}
			if err := addImageArchiveRecords(
				archiveRecords, imageLayerRecordCount(pending.scan),
			); err != nil {
				return nil, err
			}
			return pending.scan, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func scanImageLayerAsLeader(
	ctx context.Context,
	cache *imageLayerScanCache,
	key imageLayerScanKey,
	declaredDigest string,
	content io.Reader,
	relevant map[string]struct{},
	archiveRecords *int,
	pending *imageLayerScanPending,
) (*imageLayerScan, error) {
	scan, _, err := scanAndHashImageLayer(
		ctx, content, relevant, archiveRecords, declaredDigest)
	if err != nil {
		cache.fail(key, pending, err)
		return nil, err
	}
	if scan.err != nil {
		// A per-layer failure (or a cancelled scan) is not reusable: wake
		// waiters so each retries against its own bytes and context.
		cache.fail(key, pending, scan.err)
		return scan, nil
	}
	cache.complete(key, pending, scan, imageLayerRecordCount(scan))
	return scan, nil
}

// scanAndHashImageLayer scans a layer while hashing its exact bytes. The raw
// reader is always drained so the digest covers the whole blob, including bytes
// the tar or gzip reader did not need to reach layer EOF.
func scanAndHashImageLayer(
	ctx context.Context,
	content io.Reader,
	relevant map[string]struct{},
	archiveRecords *int,
	declaredDigest string,
) (*imageLayerScan, string, error) {
	hasher := sha256.New()
	scan := &imageLayerScan{}
	scan.err = scanImageLayer(
		ctx, io.TeeReader(content, hasher), relevant, scan, archiveRecords)
	_, drainErr := io.Copy(io.Discard, content)
	digest := fmt.Sprintf("sha256:%x", hasher.Sum(nil))
	if declaredDigest != "" && digest != declaredDigest {
		return nil, "", fmt.Errorf(
			"image layer content does not match declared digest %s",
			declaredDigest)
	}
	if scan.err != nil {
		return scan, digest, nil
	}
	if drainErr != nil {
		return nil, "", fmt.Errorf("read image archive: %w", drainErr)
	}
	return scan, digest, nil
}

func verifyImageLayerDigest(
	content io.Reader,
	declaredDigest string,
) error {
	hasher := sha256.New()
	if _, err := io.Copy(hasher, content); err != nil {
		return fmt.Errorf("read image archive: %w", err)
	}
	digest := fmt.Sprintf("sha256:%x", hasher.Sum(nil))
	if digest != declaredDigest {
		return fmt.Errorf(
			"image layer content does not match declared digest %s",
			declaredDigest)
	}
	return nil
}

// readBoundedImageMetadata reads a manifest or index blob without allowing an
// unbounded in-memory allocation.
func readBoundedImageMetadata(r io.Reader, label string) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxImageManifestBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read image %s: %w", label, err)
	}
	if len(data) > maxImageManifestBytes {
		return nil, fmt.Errorf(
			"image %s exceeds %d bytes", label, maxImageManifestBytes)
	}
	return data, nil
}

// cleanArchiveEntryName normalizes an archive entry name and rejects absolute
// paths and any parent component. Image archives are untrusted input; a `..`
// component is rejected rather than normalized so parser and daemon semantics
// can never disagree about which filesystem path an entry names.
func cleanArchiveEntryName(name string) (string, error) {
	trimmed := strings.TrimPrefix(name, "./")
	if path.IsAbs(trimmed) ||
		strings.Contains("/"+trimmed+"/", "/../") {
		return "", fmt.Errorf("image archive contains unsafe path %q", name)
	}
	clean := path.Clean(trimmed)
	if clean == "." || clean == "" {
		return "", nil
	}
	return clean, nil
}

// isImageLayerCandidate identifies outer archive entries that can carry a layer
// tarball. OCI layouts keep every blob under blobs/, including the (non-layer)
// config blob; a scan error there is ignored because the manifest does not list
// it as a layer. Legacy Docker archives name each layer .../layer.tar.
func isImageLayerCandidate(name string) bool {
	return strings.HasPrefix(name, "blobs/") ||
		name == "layer.tar" || strings.HasSuffix(name, "/layer.tar")
}

// scanImageLayer collects relevant entries and whiteouts from one layer tar.
// File contents are skipped by tar.Reader; only headers matter.
func scanImageLayer(
	ctx context.Context,
	content io.Reader,
	relevant map[string]struct{},
	scan *imageLayerScan,
	archiveRecords *int,
) error {
	br := bufio.NewReaderSize(content, 32*1024)
	magic, err := br.Peek(2)
	if err != nil {
		return fmt.Errorf("read layer header: %w", err)
	}
	var layer io.Reader = br
	if magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(br)
		if err != nil {
			return fmt.Errorf("open gzip layer: %w", err)
		}
		defer gz.Close()
		layer = gz
	}
	tr := tar.NewReader(layer)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		name, err := cleanArchiveEntryName(hdr.Name)
		if err != nil {
			return err
		}
		if name == "" {
			continue
		}
		dir, base := path.Split(name)
		if strings.HasPrefix(base, ".wh.") {
			if base == ".wh..wh..opq" {
				opaqueDir := strings.TrimSuffix(dir, "/")
				if _, ok := relevant[opaqueDir]; ok {
					if layerRecordLimitReached(scan) {
						return errImageLayerTooManyRecords
					}
					if *archiveRecords >= maxImageArchiveRelevantRecords {
						return errImageArchiveTooManyRecords
					}
					scan.removals = append(scan.removals,
						imageLayerRemoval{path: opaqueDir, opaque: true})
					(*archiveRecords)++
				}
				continue
			}
			removed := path.Join(
				dir, strings.TrimPrefix(base, ".wh."))
			if _, ok := relevant[removed]; ok {
				if layerRecordLimitReached(scan) {
					return errImageLayerTooManyRecords
				}
				if *archiveRecords >= maxImageArchiveRelevantRecords {
					return errImageArchiveTooManyRecords
				}
				scan.removals = append(scan.removals,
					imageLayerRemoval{path: removed})
				(*archiveRecords)++
			}
			continue
		}
		if _, ok := relevant[name]; !ok {
			continue
		}
		if layerRecordLimitReached(scan) {
			return errImageLayerTooManyRecords
		}
		if *archiveRecords >= maxImageArchiveRelevantRecords {
			return errImageArchiveTooManyRecords
		}
		scan.entries = append(scan.entries,
			imageLayerEntry{path: name, kind: imageEntryKind(hdr)})
		(*archiveRecords)++
	}
}

// imageEntryKind classifies a tar header for the only distinction Relay needs:
// a directory, a symlink, or anything else (which cannot be a mountpoint
// ancestor).
func imageEntryKind(hdr *tar.Header) imageFSEntryKind {
	switch hdr.Typeflag {
	case tar.TypeDir:
		return imageFSDir
	case tar.TypeSymlink:
		return imageFSSymlink
	default:
		return imageFSOther
	}
}

// applyImageLayer replays one layer's relevant whiteouts and entries. Whiteouts
// apply to lower layers only, so they are processed before the layer's own
// entries; a layer may delete a path and provide its replacement.
func applyImageLayer(state map[string]imageFSEntryKind, scan *imageLayerScan) {
	for _, removal := range scan.removals {
		prefix := removal.path + "/"
		for current := range state {
			if current == removal.path {
				// An opaque whiteout keeps the directory itself; a named
				// whiteout removes the path and everything beneath it.
				if !removal.opaque {
					delete(state, current)
				}
				continue
			}
			if strings.HasPrefix(current, prefix) {
				delete(state, current)
			}
		}
	}
	for _, entry := range scan.entries {
		state[entry.path] = entry.kind
	}
}
