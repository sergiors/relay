// Package plan holds the concrete, shared types that describe a runtime and
// its build plan. It lives between the runtime package (which orchestrates
// Prepare/Execute) and the language-specific engines so an engine can build a
// plan without importing the package that dispatches to it, avoiding an import
// cycle.
package plan

import (
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"unicode"
)

type Engine string

const (
	EnginePython Engine = "python"
	EngineNode   Engine = "node"
)

type Spec struct {
	Name   string
	Engine Engine
	// BaseImage is the base reference the image is built FROM: the configured
	// base image for an unpinned runtime, or the configured reference pinned to
	// the selected multi-platform index digest ("<ref>@sha256:<hex>") when the
	// caller captured a pin. The engine records it verbatim in the generated
	// runtime metadata, so a caller must pass the EFFECTIVE reference.
	BaseImage string
	// MountableSource reports whether this runtime's dependency layout lets the
	// app source be bind-mounted read-only instead of baked (HOT_RELOAD)
	// WITHOUT hiding installed dependencies. It is true for Python (whose
	// dependencies live outside the workdir, in the system site-packages) and for
	// Node (whose dependencies stay under the workdir while the live source is
	// mounted at a distinct path OUTSIDE the dependency tree; see
	// BuildPlan.SourceMountTarget). A false value means the source is always
	// copied into the image, exactly as when HOT_RELOAD is disabled.
	MountableSource bool
	// SourceMounted is the RESOLVED per-preparation HOT_RELOAD decision: the
	// global switch is enabled AND this runtime is MountableSource. It is set by
	// the caller (runtime.Manager.prepare) on the plan's value copy and lets an
	// engine shape a source-mounted image (e.g. Node persists its pinned esbuild
	// for runtime TypeScript transpilation instead of transpiling at build time).
	// A false value means the historical baked-source image, byte-for-byte.
	SourceMounted bool
	// PythonZuvloop is the RESOLVED worker-global PYTHON_ZUVLOOP decision for a
	// Python preparation. It is set by the caller (runtime.Manager.prepare) on
	// the plan's value copy and is ignored by every other engine. The Python
	// engine uses it only together with a non-empty handler list: an app with
	// at least one event or schedule handler gets the zuvloop loop factory and
	// its managed install, while a service-only app keeps the standard asyncio
	// bootstrap and installs nothing extra. It never changes a managed service's
	// command or event loop.
	PythonZuvloop bool
	// RuntimeTools are the external tools this runtime's builds require (e.g. a
	// pinned binary such as uv or pnpm). A RuntimeTool is an external dependency
	// of the runtime, not a Dockerfile concept; the builder materializes each one
	// in a build-only toolchain stage (as an image COPY or, for a remote archive,
	// a download/verify/extract RUN — an implementation detail) and the type
	// names the tool's source and destination. They are declared for BOTH the app
	// image and its dependency base image, because the dependency image is built
	// FROM BaseImage (not from the app image) and still needs the tool to run its
	// install. Empty when the runtime needs no external tool.
	RuntimeTools []RuntimeTool
	// CacheCompatibility is the runtime's package-manager build-cache identity:
	// runtime version, package manager and its pinned version, and the base
	// image's libc. It names the per-runtime part of a cache mount id so a uv
	// cache, a pnpm cache, and a cache produced by a different runtime version
	// can never be mixed. It is performance-only and never part of an image
	// identity or a dependency fingerprint.
	CacheCompatibility string
	// CacheNamespace is the app-scoped build-cache namespace for this
	// preparation, derived by the caller from the app name. The renderer appends
	// it to every cache mount id, so one app's dependency and managed-install
	// caches cannot be read or written by another app. It is performance-only
	// and never part of an image identity or a dependency fingerprint.
	CacheNamespace string
}

// CacheIDBase returns the app-independent BuildKit cache id base for a build
// role (e.g. "deps" or "install"). The plan renderer appends the app cache
// namespace and target architecture; the base itself must contain only runtime
// identity so a changed runtime, package manager, or version never reuses an
// incompatible cache. A spec without a compatibility identity falls back to its
// runtime name.
func (s Spec) CacheIDBase(role string) string {
	compat := s.CacheCompatibility
	if compat == "" {
		compat = s.Name
	}
	if compat == "" {
		compat = "runtime"
	}
	return "relay-" + compat + "-" + role
}

// File is a file the builder mirrors into the build context: Path is the
// canonical absolute POSIX destination in the image (e.g. "/relay/bootstrap.py"),
// and the Dockerfile renders a COPY that writes it there. Runtime validation
// (internal/runtime/plan_files.go) rejects non-canonical paths and characters
// active in the Dockerfile parser; accepted paths use a conservative safe
// character allowlist so staging and COPY parsing agree.
type File struct {
	Path    string
	Content []byte
	Mode    fs.FileMode
	// BeforeSource marks a generated file whose COPY runs before the baked app
	// source COPY. Only a file the engine reads during a source-independent
	// build step (e.g. the Node private OTel manifest and lock consumed by its
	// managed install) belongs here, so a source-only edit does not re-stage
	// that file in a later layer. A baked plan must place it outside WorkDir:
	// the source COPY into WorkDir could otherwise overwrite it. It is ignored
	// for a source-mounted plan, which has no source COPY and emits every file
	// in plan order.
	BeforeSource bool
}

// RuntimeTool is an external tool a runtime requires in its images (e.g. the
// pinned uv binary or the pinned pnpm binary). It is how a runtime acquires a
// versioned external tool without changing its base image. A tool is expressed
// in exactly one of two forms, and the single generic Dockerfile renderer
// materializes it (an implementation detail of the builder rather than part of
// the type's meaning), so engines express the tool as plan data rather than a
// Dockerfile:
//
//   - an image copy (From/Source set): the tool already exists in a pinned
//     external image and is copied out of it (uv);
//   - a remote archive artifact (Artifact set): the tool is a file inside a
//     pinned, checksummed archive downloaded at build time (pnpm's standalone
//     musl binary). Artifact is per-architecture because the archive differs by
//     target GOARCH.
//
// Destination is common to both forms: the absolute path that names the tool
// (e.g. "/usr/local/bin/uv"). It is part of the tool's content address. The
// builder materializes the tool in a build-only toolchain stage under
// ToolchainDir using the destination's base name, and mounts that directory
// read-only for the RUN steps that use the tool; Destination itself is not a
// path in the workload image.
type RuntimeTool struct {
	// From is the source image reference the tool is taken from in the image-copy
	// form. Callers should pin it (tag or digest); a moving tag would make
	// otherwise identical builds differ. Empty in the artifact form.
	From string
	// Source is the path copied out of From in the image-copy form (e.g. "/uv").
	// Empty in the artifact form.
	Source string
	// Destination names the tool and is part of its resolved identity
	// (e.g. "/usr/local/bin/uv"). Only its base name is used for the
	// build-only toolchain path.
	Destination string
	// Artifact, when non-nil, is the remote-archive form: a pinned archive per
	// target architecture whose Member is extracted to the toolchain path.
	// Mutually exclusive with From/Source.
	Artifact *RuntimeArtifact
}

// ValidateForm reports whether the tool is expressed in exactly one of its two
// forms: an image copy (From/Source set, Artifact nil) or a remote archive
// artifact (Artifact set, From/Source empty). A tool that sets both forms — or
// neither — is rejected rather than one form silently winning. It is checked
// everywhere a tool is resolved (rendering, dependency fingerprinting, and the
// bootstrap identity hash), so a malformed tool can never be rendered with one
// form while it is hashed as another.
func (t RuntimeTool) ValidateForm() error {
	hasImage := t.From != "" || t.Source != ""
	switch {
	case t.Artifact != nil && hasImage:
		return fmt.Errorf("runtime tool %q: From/Source and Artifact are mutually exclusive", t.Destination)
	case t.Artifact == nil && !hasImage:
		return fmt.Errorf("runtime tool %q: one of From/Source or Artifact must be set", t.Destination)
	}
	return nil
}

// RuntimeArtifact is the remote-archive form of a RuntimeTool: a pinned archive
// per target architecture, downloaded and checksum-verified at image-build time.
// The archive is a gzip-compressed tar (`.tar.gz`) and only its named Member is
// extracted to the tool's path in the toolchain stage; the builder's renderer
// invokes `tar -xzf`, so a plain (uncompressed) tar is not accepted.
type RuntimeArtifact struct {
	// Variants are the per-architecture artifacts, in plan order. Exactly one
	// must match the build's target GOARCH; a tool with no matching variant
	// fails the build (never silently omitted).
	Variants []ArtifactVariant
}

// ArtifactVariant is one architecture's pinned archive artifact.
type ArtifactVariant struct {
	// Arch is the target GOARCH this variant serves (e.g. "amd64", "arm64").
	Arch string
	// URL is the pinned download URL of the archive. It should be immutable
	// (a versioned release asset), because SHA256 is the integrity check.
	URL string
	// SHA256 is the lowercase hex SHA-256 of the downloaded archive. The build
	// verifies it and fails closed on a mismatch.
	SHA256 string
	// Member is the path of the file to extract from the archive, relative to
	// the archive root (e.g. "pnpm"). It must be a clean relative path; the
	// renderer rejects traversal, absolute, and option-like members.
	Member string
	// Fallbacks are ordered alternate sources for the same tool/archive layout.
	// Each source has an independent checksum and member because alternate
	// registries may package identical binaries in a different archive format.
	Fallbacks []ArtifactSource
}

// ArtifactSource is an alternate pinned archive source for an artifact
// variant. Its digest keys the verified BuildKit cache independently from the
// primary source and every other fallback.
type ArtifactSource struct {
	URL    string
	SHA256 string
	Member string
}

// VariantForArch returns the artifact variant for arch, reporting false when the
// artifact declares none (an unsupported target architecture the caller must
// fail on rather than build a wrong-architecture image).
func (a *RuntimeArtifact) VariantForArch(arch string) (ArtifactVariant, bool) {
	if a == nil {
		return ArtifactVariant{}, false
	}
	for _, v := range a.Variants {
		if v.Arch == arch {
			return v, true
		}
	}
	return ArtifactVariant{}, false
}

// ToolchainDir is the directory inside a build-only toolchain stage that holds
// every runtime tool, and ToolchainMountDir is where a tool-using RUN mounts it
// read-only. Both are fixed: the stage contains only tools, never plan files,
// install output, user setup, or an entrypoint, so the mount can be attached to
// any RUN that needs a tool without changing the workload image.
const (
	ToolchainDir      = "/relay-tools"
	ToolchainMountDir = "/run/relay-tools"
)

// CacheMount is one BuildKit cache mount a dependency or managed-install RUN
// uses. The cache is a build-time performance optimization only: it never
// changes the produced layer, so its contents and availability are deliberately
// excluded from image identity and dependency fingerprints.
type CacheMount struct {
	// ID is the app-independent cache identity base (see Spec.CacheIDBase). The
	// renderer appends the plan's CacheNamespace and TargetArch, so the resolved
	// id is scoped to the app and architecture even though this base is shared.
	ID string
	// Target is the absolute in-container directory the cache is mounted at
	// (e.g. "/root/.cache/uv"). It must be a clean absolute path.
	Target string
	// Sharing is BuildKit's sharing mode: "shared", "private", or "locked". A
	// package manager whose cache is safe for concurrent use is shared; one with
	// no lock-free format is locked.
	Sharing string
}

// Validate rejects a cache mount whose data could break the rendered RUN flag or
// silently mount an unintended path.
func (c CacheMount) Validate() error {
	if err := ValidateCacheMountID(c.ID); err != nil {
		return err
	}
	if err := validateCacheMountTarget(c.Target); err != nil {
		return err
	}
	switch c.Sharing {
	case "shared", "private", "locked":
	default:
		return fmt.Errorf(
			"cache mount %q: sharing %q must be shared, private, or locked", c.ID, c.Sharing,
		)
	}
	return nil
}

// ValidateCacheMountID rejects an empty id or one containing bytes that could
// terminate the Dockerfile RUN flag or its comma-separated options.
func ValidateCacheMountID(id string) error {
	if id == "" {
		return fmt.Errorf("cache mount id is empty")
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == '-':
		default:
			return fmt.Errorf("cache mount id %q contains unsafe character %q", id, c)
		}
	}
	return nil
}

// validateCacheMountTarget requires a clean absolute path whose bytes cannot
// split the Dockerfile RUN or the comma-separated mount options.
func validateCacheMountTarget(target string) error {
	if target == "" {
		return fmt.Errorf("cache mount target is empty")
	}
	if !path.IsAbs(target) || path.Clean(target) != target {
		return fmt.Errorf("cache mount target %q must be an absolute clean path", target)
	}
	if target == "/" {
		return fmt.Errorf("cache mount target %q must not be the container root", target)
	}
	if strings.IndexFunc(target, unicode.IsControl) >= 0 {
		return fmt.Errorf("cache mount target %q must not contain control characters", target)
	}
	if strings.ContainsAny(target, " \t,\"'`\\") {
		return fmt.Errorf("cache mount target %q contains unsafe characters", target)
	}
	return nil
}

// BuildPlan is how an app directory becomes an image. Engines answer "what
// does this runtime need?" by producing a plan; the Docker builder answers "how
// do I build the image?" by rendering it into a single generic Dockerfile.
// Deps describes the app's dependencies as a reusable layer: the manifest
// files the engine reads (paths relative to the app dir), the install
// command, and the directory the dependencies land in. Zero value = no deps.
type Deps struct {
	// Files are the dependency manifest files, RELATIVE to the app dir
	// (e.g. "requirements.txt"; node: "package.json", "pnpm-lock.yaml").
	Files []string
	// Install is the shell command that installs the dependencies from the
	// manifest files into InstallDir, run inside the dependency-image build.
	Install string
	// Dir is the absolute path the dependencies are installed into (the layer's
	// payload; e.g. /app). It must equal the app image's WorkDir so a
	// FROM of the dependency image inherits everything in place.
	Dir string
	// CacheMounts are the BuildKit cache mounts the Install command uses. They
	// are performance-only: the dependency fingerprint and the produced layer do
	// not depend on them, so a missing or empty cache reuses the same image
	// identity.
	CacheMounts []CacheMount
}

// IsZero reports whether no dependency layer is declared. Files is the driving
// field (an install into an empty manifest set is meaningless); it also lets
// callers compare a Deps value without relying on slice comparability.
func (d Deps) IsZero() bool {
	return len(d.Files) == 0
}

// Equal reports whether two Deps describe the same dependency layer. It exists
// because Deps contains slices, which Go cannot compare with ==; tests and
// callers use it instead.
func (d Deps) Equal(o Deps) bool {
	if d.Install != o.Install || d.Dir != o.Dir ||
		len(d.Files) != len(o.Files) || len(d.CacheMounts) != len(o.CacheMounts) {
		return false
	}
	for i := range d.Files {
		if d.Files[i] != o.Files[i] {
			return false
		}
	}
	for i := range d.CacheMounts {
		if d.CacheMounts[i] != o.CacheMounts[i] {
			return false
		}
	}
	return true
}

type BuildPlan struct {
	BaseImage string
	// ToolchainBaseImage is the base reference the build-only toolchain stage is
	// built FROM. It is the runtime's configured or pinned base image, kept
	// separate from BaseImage because an app image with dependencies is built
	// FROM a content-addressed dependency reference while its toolchain must
	// remain app- and dependency-independent. Empty falls back to BaseImage.
	ToolchainBaseImage string
	WorkDir            string
	// CopyOwner, when non-empty, is the numeric user:group (e.g.
	// "10001:10001") rendered as COPY --chown for the baked app source and
	// every generated plan file. It gives the runtime user ownership of the
	// files this plan copies without a separate recursive chown that would
	// rewrite the ownership of every copied file AND every dependency payload
	// inherited from a dependency image (duplicating that payload in a new
	// layer). Permissions are still the source's; COPY --chown changes only
	// owner/group. Empty renders a plain COPY (the dependency base image and
	// synthetic plans keep their historical root-owned content).
	CopyOwner string
	// TargetArch is the GOARCH the image is built for (e.g. "amd64", "arm64").
	// It selects a RuntimeTool's artifact variant, scopes cache mount ids, and is
	// passed to the Docker build as the target platform, so an arch-specific tool,
	// cache, and the image it is baked into can never disagree. Empty is allowed
	// only for plans without runtime tools or cache mounts: the renderer needs it
	// to address a toolchain stage and to scope a cache.
	TargetArch string
	// Files are additional files for the builder to write (the bootstrap, an
	// injected package.json, etc.).
	Files []File
	// Deps is the app's reusable dependency layer (manifest files +
	// install command + install directory). When non-zero, the builder renders
	// a separate dependency image whose contents are installed into Deps.Dir,
	// and the app image's Dockerfile builds FROM that dependency image
	// instead of BaseImage. Zero value = no dependency layer.
	Deps Deps
	// CacheNamespace is the app-scoped build-cache namespace set on the plan's
	// value copy by the caller. The renderer appends it to every cache mount id,
	// so an app's caches are stable across revisions but isolated from another
	// app's. It is performance-only: no image identity or dependency fingerprint
	// includes it. Empty leaves cache ids without an app scope.
	CacheNamespace string
	// InstallCacheMounts are the BuildKit cache mounts applied to the app
	// image's BeforeSourceInstall and Install command runs (the managed runtime
	// installs). Like Deps.CacheMounts they never affect image identity.
	InstallCacheMounts []CacheMount
	// Install are shell commands run inside the image at build time after the
	// baked app source (if any) is copied. With the dependency install moved
	// into Deps, engines that have no dependency stage leave this empty; it
	// remains for build steps that read the app source, such as Node TypeScript
	// transpilation.
	Install []string
	// BeforeSourceInstall are shell commands run inside the image before the
	// baked app source COPY. They must be independent of the app source: the
	// runtime tools and every BeforeSource plan file are already present, but
	// no app files are. Keeping them here lets a source-only edit reuse their
	// layer (e.g. the Python managed OTel/zuvloop installs or the Node private
	// OTel package install). A source-mounted plan has no source COPY, so the
	// renderer emits these before Install in their historical position.
	BeforeSourceInstall []string
	// UserSetup is a single RUN command that creates the runtime user and
	// prepares the writable paths it needs (e.g. "groupadd ... && useradd ...
	// && chown ..."). In a baked image it runs as root before the source COPY
	// and before any Install step, so it must not depend on copied app content.
	// A source-mounted plan has no source COPY and keeps the historical position
	// after Install. Empty when the image should keep its default user.
	UserSetup string
	// User is the USER instruction rendered after UserSetup (e.g. "10001:10001").
	// Empty when no USER line should be emitted (back-compat with unhardened
	// plans).
	User string
	// Env are environment variables applied to the execution container at
	// runtime (not build time). They are merged after the base RELAY_HANDLER
	// variable. Empty when the runtime needs no extra environment.
	Env []string
	// RuntimeTools are the external tools this image's builds require (see
	// Spec.RuntimeTools). The builder materializes them once in a leading,
	// content-addressed toolchain stage and attaches that stage read-only to
	// exactly the RUN steps declared in ToolCommands; the tools never enter the
	// workload image. Empty when the image needs no external tool.
	RuntimeTools []RuntimeTool
	// ToolCommands are the exact command values from BeforeSourceInstall,
	// Install, or a dependency plan's Install that invoke at least one
	// RuntimeTool. The renderer attaches the read-only toolchain mount and puts
	// it on PATH only for those RUN steps, so an unrelated install command (for
	// example a plain link step) keeps its historical RUN form even when the
	// plan declares tools. Empty when no command uses a tool.
	ToolCommands []string
	// Entrypoint is the container entrypoint as a JSON-array ENTRYPOINT.
	Entrypoint []string
	// SourceMountTarget, when non-empty, is the in-container path a HOT_RELOAD
	// bind of the live app source is mounted at, distinct from WorkDir when the
	// runtime keeps dependencies (and generated files) under WorkDir so the
	// mount cannot hide them (Node mounts the source at WorkDir/src while
	// /app/node_modules stays visible). Empty means the source is mounted at
	// WorkDir (Python) or baked, depending on the caller's HOT_RELOAD
	// decision.
	SourceMountTarget string
	// SourceMountWorkDir, when non-empty, is the in-container working directory
	// a HOT_RELOAD container runs with, so process.cwd() and relative
	// filesystem operations see the app's SOURCE ROOT. It is set only when that
	// root differs from the image WorkDir (Node's source root is /app/src);
	// empty preserves the image WorkDir (Python, whose source root equals its
	// workdir, and every baked image).
	SourceMountWorkDir string
	// SourceMountMasks are in-container paths masked with an empty, read-only
	// filesystem for a HOT_RELOAD container, so a bind of the live app
	// directory can never shadow a path the image itself owns. Node masks
	// <SourceMountTarget>/node_modules when the host already carries it, as
	// best-effort defense-in-depth; the shared resolve hook (written to
	// node.ResolveHookPath and preloaded by the bootstrap and by a mounted Node
	// entrypoint service) is the unconditional guarantee that bare imports and
	// requires resolve from the dependency image's /app/node_modules, so a host
	// node_modules that appears only after preparation cannot shadow it either.
	// Empty means no mask.
	SourceMountMasks []string
}

// UsesRuntimeTools reports whether command is declared as requiring the plan's
// runtime tools. The match is exact: a command's need for tools is plan data,
// not inferred from its text, so the renderer never guesses from substrings and
// an unrelated command with a similar name is not mounted.
func (p BuildPlan) UsesRuntimeTools(command string) bool {
	return slices.Contains(p.ToolCommands, command)
}
