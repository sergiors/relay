// Package python is the Python runtime engine. It holds the language-specific
// preparation knowledge for Python apps: the embedded bootstrap, the
// dependency handling (requirements.txt and native uv projects), and the
// container entrypoint. It does NOT run docker build or generate Dockerfiles; it
// produces a generic runtime.BuildPlan that the Docker builder renders.
//
// Dependencies are installed with the uv binary (mounted read-only from the
// pinned official uv image only for the install RUNs; see the runtime registry)
// rather than with pip, so both the classic requirements.txt path and a native
// uv project use the same fast, locked installer and land in the system
// site-packages the runtime entrypoint already uses.
//
// The optional, worker-global PYTHON_ZUVLOOP setting is also build knowledge:
// for an app image that serves event or schedule handlers the engine injects a
// bootstrap variant and a managed install of the pinned zuvloop package, so the
// warm invocation process selects that loop once at startup. It is never applied
// to a service-only image, and services keep their own command and loop. The
// related slow-callback settings are runtime configuration applied per
// invocation by the bootstrap, not build inputs.
//
// Invocation result capture is opt-in. Captured values must be plain
// JSON-compatible values (None, booleans, finite numbers, strings, lists,
// tuples, and dictionaries with string keys) and fit within the 1 MiB response
// frame. Unlike JavaScript, Python integers keep their full precision.
package python

import (
	"bytes"
	"embed"
	_ "embed"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"relay/internal/runtime/plan"
)

const (
	// bootstrapFile is the embedded bootstrap module. Every other embedded .py
	// module is its sibling under relayDir, so relative imports resolve inside
	// the image.
	bootstrapFile = "bootstrap.py"
	// healthcheckFile is the service health probe. It is embedded so Relay's
	// healthcheck can execute it, but it is never written into an image: the
	// Docker healthcheck passes its source to `python -c` (see
	// runtime.serviceHealthConfig).
	healthcheckFile = "healthcheck.py"
	// relayDir is the in-image directory holding the embedded runtime modules.
	relayDir = "/relay"
)

//go:embed bootstrap.py
var bootstrap []byte

// runtimeModules embeds every Python module in this package directory, so the
// runtime ships the bootstrap together with the internal modules it imports. The
// glob keeps the Go side in step with the bootstrap's own file set: a module
// added beside the bootstrap is embedded and written into every image without a
// second list that could silently omit it. The service health probe is embedded
// too but is never part of the shipped module set (see runtimeFiles).
//
//go:embed *.py
var runtimeModules embed.FS

// The embedded bootstrap is the standard-asyncio variant. When PYTHON_ZUVLOOP
// applies to an image, bootstrapFor replaces the exact build-time marker line
// with an import of the pinned package and an enabled flag; the bootstrap's
// main() then selects the loop once at process startup. A marker that is
// missing or ambiguous is an error rather than a silently unmodified bootstrap.
const (
	zuvloopBootstrapMarker  = "\nZUVLOOP_ENABLED = False\n"
	zuvloopBootstrapEnabled = "\nimport zuvloop\n\nZUVLOOP_ENABLED = True\n"
)

// Bootstrap exposes the embedded standard-asyncio bootstrap so tests can verify
// its content and run it as a live process.
var Bootstrap = bootstrap

// bootstrapFor returns the bootstrap content for the resolved loop mode. The
// disabled variant is the embedded file byte-for-byte; the enabled variant
// imports zuvloop at module load (so a missing package fails process startup)
// and calls asyncio.run with zuvloop's loop factory. It never falls back.
func bootstrapFor(zuvloop bool) ([]byte, error) {
	if !zuvloop {
		return bootstrap, nil
	}
	if bytes.Count(bootstrap, []byte(zuvloopBootstrapMarker)) != 1 {
		return nil, fmt.Errorf(
			"python bootstrap: expected exactly one %q marker", zuvloopBootstrapMarker,
		)
	}
	return bytes.Replace(
		bootstrap, []byte(zuvloopBootstrapMarker), []byte(zuvloopBootstrapEnabled), 1,
	), nil
}

// runtimeFiles returns the embedded Python runtime modules as plan files: the
// RESOLVED bootstrap content (the embedded standard variant or its zuvloop form)
// plus every other embedded .py module except the service health probe, each at
// its path under relayDir. The returned order is the glob's sorted file order,
// so the bootstrap identity hash is stable across builds.
func runtimeFiles(bootstrapContent []byte) ([]plan.File, error) {
	entries, err := fs.ReadDir(runtimeModules, ".")
	if err != nil {
		return nil, fmt.Errorf("python runtime modules: %w", err)
	}
	files := make([]plan.File, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".py") || name == healthcheckFile {
			continue
		}
		content := bootstrapContent
		if name != bootstrapFile {
			content, err = runtimeModules.ReadFile(name)
			if err != nil {
				return nil, fmt.Errorf("python runtime module %s: %w", name, err)
			}
		}
		files = append(files, plan.File{
			Path:    path.Join(relayDir, name),
			Content: content,
			Mode:    fs.FileMode(0o644),
		})
	}
	return files, nil
}

type Engine struct{}

// entrypoint runs the bootstrap unbuffered (-u): handler output should reach the
// container's native Docker logs live while the reused container stays running,
// instead of block-buffering for its lifetime. Relay itself does not read or
// forward that output.
var entrypoint = []string{"python", "-u", "/relay/bootstrap.py"}

const (
	workDir = "/app"
	// requirementsFile is the classic pip-style manifest, still fully supported.
	requirementsFile = "requirements.txt"
	// pyprojectFile and uvLockFile are the native uv project pair. A committed
	// uv.lock selects the native path deterministically and is never resolved
	// fresh (see plan): both files must be present together.
	pyprojectFile = "pyproject.toml"
	uvLockFile    = "uv.lock"
	// exportedRequirements is the transient path the native workflow exports
	// the locked requirements to before installing them. Relay owns the name;
	// the install command removes it again.
	exportedRequirements = "/tmp/uv-requirements.txt"
	// uvCacheDir is the persistent BuildKit cache mount target for uv. The
	// install RUNs mount a cache here instead of committing it to an image layer,
	// so a rebuild reuses resolved wheels and metadata. UV_LINK_MODE=copy makes
	// uv copy files out of the cache instead of hardlinking across the mount
	// filesystem (which differs from the layered site-packages filesystem).
	uvCacheDir = "/root/.cache/uv"
	uvCacheEnv = "UV_CACHE_DIR=" + uvCacheDir + " UV_LINK_MODE=copy"
)

// Managed OpenTelemetry packages installed into every Python runtime image (see
// otelInstall). The API is always present for per-invocation trace-context
// propagation; the SDK and both OTLP exporters let the managed invocation
// bootstrap own a process-lifetime provider for app tracing.
//
// They are floor RANGES rather than exact pins on purpose: the Python packages
// are version-coupled (the SDK requires a matching API, and each exporter a
// matching SDK), so an exact pin could silently replace a user's compatible
// versions and leave the set mismatched. uv resolves the four together and keeps
// an already-satisfying user install. The floor is the first release that
// imports without `pkg_resources` (gone from python:3.14-slim and python:3.15-slim),
// which the bootstrap needs; the <2 cap refuses a future major Relay has not
// validated. The official wheels cover the managed Linux amd64/arm64 runtimes.
const (
	otelAPIFloor          = "opentelemetry-api>=1.16,<2"
	otelSDKFloor          = "opentelemetry-sdk>=1.16,<2"
	otelGRPCExporterFloor = "opentelemetry-exporter-otlp-proto-grpc>=1.16,<2"
	otelHTTPExporterFloor = "opentelemetry-exporter-otlp-proto-http>=1.16,<2"
)

// zuvloopVersion is the exact pinned release installed when PYTHON_ZUVLOOP
// applies to a Python app image. zuvloop requires Python 3.14+, which both
// managed Python runtimes (3.14 and 3.15) satisfy, and publishes prebuilt
// Linux amd64/arm64 wheels.
// The pin is exact (no range) so an image cannot change loop behavior when a
// new release appears.
const zuvloopVersion = "0.0.17"

// install commands (run with uv mounted read-only from the build-only toolchain
// stage).
// Dependency installs land in the SYSTEM site-packages (--system) so the
// existing `python -u /relay/bootstrap.py` entrypoint sees the packages; no
// project-local .venv is created, keeping runtime execution and the dependency
// image's FROM-inheritance unchanged.
const (
	// requirementsInstall installs a plain requirements.txt with uv's pip
	// interface. The persistent cache mount keeps resolved wheels across builds
	// without committing the cache to the image layer.
	requirementsInstall = uvCacheEnv + " uv pip install --system -r " + requirementsFile

	// otelAPIInstall installs only the OpenTelemetry API. It runs in EVERY
	// Python app image, preserving the long-standing per-invocation trace-context
	// propagation floor for both invocation and service images.
	otelAPIInstall = uvCacheEnv + " uv pip install --system '" + otelAPIFloor + "'"

	// otelInstall installs the full managed OpenTelemetry set (API, SDK, and
	// both OTLP exporters) for an image that actually serves event/schedule
	// invocations via the _relay_server bootstrap. The specs are single-quoted
	// because the version ranges' < and > are shell redirection operators.
	// Installing them together lets uv resolve one compatible set and preserve a
	// user-installed version that already satisfies the ranges. A service-only
	// image keeps only otelAPIInstall: it never runs the invocation provider, so
	// it pays no SDK/exporter image size and implies no service tracing support.
	// Both commands run in the app image (not the shared dependency layer) so
	// they never enter the content-addressed dependency fingerprint; being build
	// Install commands, they are covered by the relay.bootstrap label, so images
	// pick them up on the next reconcile.
	otelInstall = uvCacheEnv + " uv pip install --system '" + otelAPIFloor + "' '" +
		otelSDKFloor + "' '" + otelGRPCExporterFloor + "' '" + otelHTTPExporterFloor + "'"

	// zuvloopPackage is the exact package spec installed for PYTHON_ZUVLOOP,
	// and zuvloopInstall is its managed uv install. Like otelInstall it runs in
	// the app image (never the shared dependency layer), so the dependency
	// image identity is unchanged whether the loop is enabled or not, and only
	// an image that actually serves event/schedule handlers pays for the
	// install. The spec is single-quoted like otelInstall (the pin is exact,
	// but the quoting keeps the managed-install form consistent).
	zuvloopPackage = "zuvloop==" + zuvloopVersion
	zuvloopInstall = uvCacheEnv + " uv pip install --system '" + zuvloopPackage + "'"

	// nativeInstall exports the locked dependency set from the native uv project
	// and installs it, without re-resolving: `--locked` asserts the committed
	// uv.lock is up to date and fails the build if it is not, `--no-dev` drops
	// development groups, and `--no-emit-project` excludes the project itself
	// (Relay only installs the project's dependencies into the base layer; the
	// app's own source is copied by the app image). The export goes to
	// a file (not a pipe) and is chained with && so an export failure aborts the
	// build instead of silently installing an empty set. Both uv invocations use
	// the same persistent cache mount.
	nativeInstall = uvCacheEnv + " uv export --locked --no-dev --no-emit-project -o " + exportedRequirements +
		" && " + uvCacheEnv + " uv pip install --system -r " + exportedRequirements +
		" && rm -f " + exportedRequirements
)

// The runtime user is a fixed numeric identity (10001:10001) shared by every
// Relay app so the container never runs as root and the identity is stable
// across images and rebuilds; the numeric id is what the kernel enforces, so the
// user/group name is cosmetic. The managed python:3.14-slim and
// python:3.15-slim images (Debian) have no pre-created user, so the Dockerfile
// creates one at build time via UserSetup.
const (
	userID   = "10001:10001"
	userName = "app"
	// Create the non-root runtime user and pre-create the writable roots Relay
	// may mount an anonymous volume over. Docker copies a mount target's
	// ownership and mode into an empty volume, so these directories must exist
	// and be writable by the runtime user before the container starts. Copied
	// application files get their runtime-user ownership from COPY --chown
	// (BuildPlan.CopyOwner) instead: a recursive chown here would also rewrite
	// the lower dependency layer's payload into a new layer.
	userSetup = "groupadd -g 10001 app && useradd -u 10001 -g 10001 -m -d /home/app -s /usr/sbin/nologin app" +
		" && mkdir -p /tmp /run /var/cache" +
		" && chmod 1777 /tmp" +
		" && chown 10001:10001 /run /var/cache" +
		" && chmod 0775 /run /var/cache"
	// Disable Python bytecode writes because /app runs on a read-only rootfs.
	noBytecodeEnv = "PYTHONDONTWRITEBYTECODE=1"
)

// Plan returns the generic build plan for a Python app. It only inspects
// fnDir (for the dependency manifests) and never writes into it.
//
// Dependency detection is deterministic:
//
//   - uv.lock + pyproject.toml: the native uv path, installed from the committed
//     lock via `uv export --locked` + `uv pip install` (no re-resolution).
//     requirements.txt is ignored in this case: a committed lock is the
//     strongest, most specific statement of the dependency set.
//   - uv.lock without pyproject.toml: an error — a lock alone cannot be
//     validated or exported.
//   - requirements.txt (with or without an unrelated pyproject.toml): the
//     classic path, installed with `uv pip install -r`.
//   - pyproject.toml without uv.lock: an error — Relay never resolves a fresh
//     set, so a native project whose lock is missing cannot be installed
//     deterministically. Commit the lock (or use requirements.txt).
//   - none: no dependency layer.
//
// handlers is the app's handler MODULE parts, collected from its event rules and
// cron schedules. The Node engine uses it to transpile TypeScript at build time.
// The Python engine uses only its EMPTINESS: a non-empty list means this image
// will serve at least one event or schedule invocation, so PYTHON_ZUVLOOP may
// apply. A service-only app therefore keeps the standard asyncio bootstrap and
// installs nothing extra even when the worker-global setting is enabled.
func (Engine) Plan(spec plan.Spec, fnDir string, handlers []string) (plan.BuildPlan, error) {
	// The loop mode is a build input, not a runtime environment probe: enabling
	// it changes the injected bootstrap and adds the managed install, both of
	// which participate in the relay.bootstrap label. A service-only app has no
	// invocation handlers, so it stays byte-identical to the disabled mode.
	zuvloop := spec.PythonZuvloop && len(handlers) > 0
	bootstrapContent, err := bootstrapFor(zuvloop)
	if err != nil {
		return plan.BuildPlan{}, err
	}
	files, err := runtimeFiles(bootstrapContent)
	if err != nil {
		return plan.BuildPlan{}, err
	}
	metadata, err := plan.RuntimeMetadataFile(spec)
	if err != nil {
		return plan.BuildPlan{}, err
	}
	files = append(files, metadata)

	deps, err := dependencyPlan(spec, fnDir)
	if err != nil {
		return plan.BuildPlan{}, err
	}

	// The managed OpenTelemetry API is installed in the APP image (not the
	// shared dependency layer): it must be present in every Python runtime even
	// when the app declares no dependencies, and keeping it out of Deps leaves
	// the content-addressed dependency fingerprint untouched. Only an image that
	// serves event/schedule invocations gets the SDK and OTLP exporters, so a
	// persistent service image does not pay for or imply function-invocation
	// tracing support. Both commands run after the dependency image's FROM has
	// already provided the user's packages, so a user SDK that pinned its own
	// matching versions is not disturbed (see otelAPIFloor). uv is available to
	// these RUNs through the build-only toolchain mount in both a no-deps app
	// image and an app image built FROM a dependency image.
	//
	// They are source-independent: they install into the system site-packages
	// without reading the app directory, so the builder runs them before the
	// baked source COPY and a source-only edit keeps their layer cached. A
	// source-mounted plan has no source COPY and the renderer keeps their
	// historical position.
	install := []string{otelAPIInstall}
	if len(handlers) > 0 {
		install[0] = otelInstall
	}
	if zuvloop {
		// The pinned zuvloop package joins the same app-image managed-install
		// path. Keeping it out of Deps leaves the dependency fingerprint and
		// the shared dependency layer unchanged; a service-only image and a
		// disabled worker install nothing extra.
		install = append(install, zuvloopInstall)
	}
	return plan.BuildPlan{
		BaseImage:           spec.BaseImage,
		WorkDir:             workDir,
		CopyOwner:           userID,
		Files:               files,
		Deps:                deps,
		InstallCacheMounts:  uvCacheMounts(spec, "install"),
		BeforeSourceInstall: install,
		RuntimeTools:        spec.RuntimeTools,
		// Every Python managed install invokes uv; no other step needs it.
		ToolCommands: install,
		UserSetup:    userSetup,
		User:         userID,
		Env:          []string{noBytecodeEnv},
		Entrypoint:   entrypoint,
	}, nil
}

// uvCacheMounts returns the persistent uv cache mount for one build role. The
// dependency layer and the app image's managed installs use distinct id bases so
// an app's dependency cache is never mixed with Relay-managed install caches;
// uv's cache is safe for concurrent use, so both share it.
func uvCacheMounts(spec plan.Spec, role string) []plan.CacheMount {
	return []plan.CacheMount{{
		ID:      spec.CacheIDBase(role),
		Target:  uvCacheDir,
		Sharing: "shared",
	}}
}

// dependencyPlan resolves fnDir's dependency manifests into a Deps value (zero
// when the app declares none) or a detection error. It is split out so the
// detection rules above are readable in one place and unit-testable without a
// plan.Spec.
func dependencyPlan(spec plan.Spec, fnDir string) (plan.Deps, error) {
	hasLock, err := fileExists(fnDir, uvLockFile)
	if err != nil {
		return plan.Deps{}, err
	}
	hasPyproject, err := fileExists(fnDir, pyprojectFile)
	if err != nil {
		return plan.Deps{}, err
	}
	hasRequirements, err := fileExists(fnDir, requirementsFile)
	if err != nil {
		return plan.Deps{}, err
	}

	switch {
	case hasLock && hasPyproject:
		// A native uv project: both files are listed so a change to either the
		// declared dependencies or the resolved lock re-fingerprints the layer.
		return plan.Deps{
			Files:       []string{pyprojectFile, uvLockFile},
			Install:     nativeInstall,
			Dir:         workDir,
			CacheMounts: uvCacheMounts(spec, "deps"),
		}, nil
	case hasLock:
		return plan.Deps{}, fmt.Errorf(
			"native uv project is incomplete: %s is present without %s; commit both files together",
			uvLockFile, pyprojectFile,
		)
	case hasRequirements:
		// Requirements-only remains valid, including alongside an unrelated
		// pyproject.toml (e.g. tool configuration), which is left to the
		// app's source.
		return plan.Deps{
			Files:       []string{requirementsFile},
			Install:     requirementsInstall,
			Dir:         workDir,
			CacheMounts: uvCacheMounts(spec, "deps"),
		}, nil
	case hasPyproject:
		return plan.Deps{}, fmt.Errorf(
			"native uv project is incomplete: %s is present without %s; Relay installs only from a committed lock (run `uv lock`), or use %s",
			pyprojectFile, uvLockFile, requirementsFile,
		)
	default:
		return plan.Deps{}, nil
	}
}

// fileExists reports whether name exists in fnDir. A stat error other than
// not-exist (e.g. a permission problem) is surfaced rather than mistaken for
// absence, so dependency detection never silently degrades.
func fileExists(fnDir, name string) (bool, error) {
	_, err := os.Stat(filepath.Join(fnDir, name))
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, fmt.Errorf("stat %s: %w", name, err)
}
