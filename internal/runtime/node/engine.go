// Package node is the Node.js runtime engine. It holds the language-specific
// preparation knowledge for Node.js (ESM) apps: the embedded bootstrap,
// the dependency handling (package.json / pnpm-lock.yaml, installed with pnpm),
// the TypeScript handler transpilation, and the container entrypoint. It does
// NOT run docker build or generate Dockerfiles; it produces a generic
// runtime.BuildPlan that the Docker builder renders.
package node

import (
	"embed"
	_ "embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"relay/internal/runtime/plan"
)

const (
	// resolveHookFile is the shared resolve hook module. It is embedded like
	// every other module but written into the image only for a source-mounted
	// app (see ResolveHookPath); a baked image must not carry it.
	resolveHookFile = "resolve-hook.mjs"
	// healthcheckFile is the service health probe. It is embedded so Relay's
	// healthcheck can execute it, but it is never written into an image: the
	// Docker healthcheck passes its source to `node -e` (see
	// runtime.serviceHealthConfig).
	healthcheckFile = "healthcheck.mjs"
	// relayDir is the in-image directory holding the embedded runtime modules.
	relayDir = "/relay"
)

//go:embed bootstrap.mjs
var bootstrap []byte

// runtimeModules embeds every ESM module in this package directory, so the
// runtime ships the bootstrap together with the protocol, handler, invocation,
// and lifecycle modules it imports. The glob keeps the Go side in step with the
// bootstrap's own file set: a module added beside the bootstrap is embedded and
// written into every image without a second list that could silently omit it.
// The resolve hook is embedded too but planned per image, and the service health
// probe is embedded for Relay itself; neither is part of the shipped module set
// (see runtimeFiles).
//
//go:embed *.mjs
var runtimeModules embed.FS

// Bootstrap exposes the embedded bootstrap so tests can verify its content.
var Bootstrap = bootstrap

//go:embed resolve-hook.mjs
var resolveHook []byte

// ResolveHook exposes the embedded shared resolve hook module (ESM and
// CommonJS) so tests can verify its content and the plan writes it into a
// source-mounted image.
var ResolveHook = resolveHook

// ResolveHookPath is the in-image path of the shared resolve hook module
// (see resolve-hook.mjs). The mounted plan writes the embedded ResolveHook here;
// the bootstrap dynamically imports it (./resolve-hook.mjs, relative to
// /relay/bootstrap.mjs) and a mounted Node entrypoint service preloads it with
// `node --import <ResolveHookPath>`. It is present ONLY in a source-mounted
// image; a baked image has no mount and never receives the file.
const ResolveHookPath = "/relay/resolve-hook.mjs"

type Engine struct{}

var entrypoint = []string{"node", "/relay/bootstrap.mjs"}

const workDir = "/app"
const pkgFile = "package.json"
const pnpmLockFile = "pnpm-lock.yaml"

// npmLockFile is the npm lockfile. Relay installs Node dependencies with pnpm
// only, so its presence is an error (see dependencyPlan): silently ignoring it
// would let an app believe its pinned npm tree was installed when Relay would
// instead install a pnpm tree it never resolved.
const npmLockFile = "package-lock.json"

// tsconfigFile is the optional TypeScript compiler configuration esbuild reads
// when it is present in the app directory. Relay never type-checks; the
// file only supplies compilerOptions (strict, experimentalDecorators, paths,
// ...) that shape the transpilation.
const tsconfigFile = "tsconfig.json"

// esbuildVersion pins the esbuild the Node engine transpiles TypeScript
// handlers with. Package constant like runtime.PnpmVersion: upgrades are a
// one-line change, never a floating "latest". Relay installs it per build with
// pnpm into an ephemeral layer (removed again), so the user's package.json never
// needs esbuild and the tooling stays out of the final execution layer.
const esbuildVersion = "0.28.2"

// The bootstrap and user instrumentation must resolve the same API singleton
// from /app so a user-installed SDK observes the managed invocation context.
// 1.10.0 is the first API release accepted by the current trace SDK and
// exporter peer ranges (>=1.10.0 <1.11.0 and ^1.10.0) while staying on the
// stable 1.x API line.
const otelAPIVersion = "1.10.0"

// The managed trace stack is installed only into invocation images from the
// Relay-owned private manifest (otel/package.json) and committed pnpm lock
// (otel/pnpm-lock.yaml), staged at otelProjectDir. The exact direct set is API
// 1.10.0, sdk-trace 3.1.1, context-async-hooks/core/resources 3.1.1, and the
// OTLP gRPC/proto exporters 0.301.2. Those are exactly the modules the runtime
// imports. The direct set is trace-only: it replaces sdk-node's broad
// logs/metrics/Zipkin/auto-instrumentation graph with the trace components the
// runtime actually uses. The OTLP transformer still brings sdk-logs and
// sdk-metrics transitively, but the runtime creates no LoggerProvider,
// MeterProvider, or instrumentation pipeline. The frozen lock pins every
// transitive version and integrity hash, so rebuilds never re-resolve the tree.
// Service-only images stage neither file and install only the API.
//
// Node 24/26 satisfy the packages' Node >=22.15 engine requirement. Regenerate
// the lock from this directory with the runtime's pinned pnpm when changing the
// set.
//
//go:embed otel/package.json
var otelPackageJSON []byte

//go:embed otel/pnpm-lock.yaml
var otelLockfile []byte

// otelTracePackages is the test-visible expectation for the direct dependency
// set in otel/package.json. The embedded manifest and frozen lock are the
// install authority; this list is not used to construct the install command.
var otelTracePackages = []string{
	"@opentelemetry/context-async-hooks@3.1.1",
	"@opentelemetry/core@3.1.1",
	"@opentelemetry/exporter-trace-otlp-grpc@0.301.2",
	"@opentelemetry/exporter-trace-otlp-proto@0.301.2",
	"@opentelemetry/resources@3.1.1",
	"@opentelemetry/sdk-trace@3.1.1",
}

// pnpmStoreDir is the content-addressable store every pnpm install uses. The
// install RUNs mount a persistent BuildKit cache here instead of committing the
// store to an image layer: pnpm reads and writes it across builds, while
// --package-import-method=copy makes the installed node_modules real copies
// rather than hardlinks into the mounted store filesystem.
const pnpmStoreDir = "/tmp/relay-pnpm-store"

// pnpmCacheDir is pnpm's package cache (registry metadata and install
// verification results), kept separate from the content-addressable store. It
// is also mounted as a BuildKit cache because pnpm writes it on every install
// even with an explicit --store-dir; without the mount the metadata lands in
// the workload layer. The path is build-only and never a runtime location.
const pnpmCacheDir = "/tmp/relay-pnpm-cache"

// pnpmCacheArgs tells every pnpm invocation where its store and cache live.
// --config.cache-dir is pnpm's supported escape hatch for the cacheDir setting;
// unlike the store, the cache is not relocated by --store-dir alone.
const pnpmCacheArgs = " --store-dir " + pnpmStoreDir +
	" --config.cache-dir=" + pnpmCacheDir +
	" --package-import-method=copy"

// otelProjectDir is the private pnpm project the managed OpenTelemetry packages
// are installed into. It is kept separate from /app so the managed install never
// rewrites the app's package.json or pnpm-lock.yaml. A service-only image creates
// an API-only manifest here; an invocation image stages the committed private
// manifest and lock, installs the frozen tree, and links this project's API into
// /app/node_modules. The runtime resolves the trace packages directly from here,
// leaving the application's own OTel dependencies alone.
const otelProjectDir = "/relay/otel"

// pnpmCommand is how every build step invokes pnpm. The binary is mounted
// read-only from the build-only toolchain stage and put on PATH for the RUN, so
// it is never present in the workload image.
const pnpmCommand = "pnpm"

// pnpmInstall installs an app's production dependency tree from the committed
// pnpm lock, in the DEPENDENCY image (and in a no-dependency app image, where
// the same build-mounted pnpm is available). --frozen-lockfile fails the
// build if package.json and pnpm-lock.yaml disagree instead of silently
// re-resolving, and --prod drops devDependencies.
// --config.dangerouslyAllowAllBuilds=true restores npm's long-standing behavior
// of running dependency lifecycle (build) scripts: pnpm blocks them by default
// (ERR_PNPM_IGNORED_BUILDS), which would leave any dependency with a
// native/install step broken. The store lives on the persistent cache mount and
// is never committed to the layer; --package-import-method=copy is required
// because node_modules and the mounted store are on different filesystems.
const pnpmInstall = pnpmCommand + " install --prod --frozen-lockfile --config.dangerouslyAllowAllBuilds=true" +
	pnpmCacheArgs

// Ephemeral build-tooling path. It lives under /tmp and is created AND removed
// in the same RUN, so the pinned esbuild never becomes part of the execution
// image. The pnpm store is not under this path: it lives on the persistent cache
// mount.
const (
	esbuildPrefix = "/tmp/relay-esbuild"
	esbuildBin    = esbuildPrefix + "/node_modules/.bin/esbuild"
)

// Source-mount (HOT_RELOAD) layout for Node.
//
// The live app source is bind-mounted read-only at SourceMountTarget, a
// subdirectory of the image workdir, so /app/node_modules (installed by the
// dependency image and the app image's managed API install) stays VISIBLE
// underneath it: Node resolves a bare import from the mounted handler by walking
// up to /app/node_modules. The distinct target is what lets Node be mountable at
// all (mounting the source over /app would hide the dependencies).
//
// The whole app directory is mounted, so a host node_modules would sit at
// SourceMountTarget/node_modules and Node would search it BEFORE /app/node_modules,
// shadowing the dependency image. The unconditional guarantee is the shared
// synchronous resolve hook in resolve-hook.mjs (written to ResolveHookPath only
// for a source-mounted image): it re-anchors bare specifiers whose parent module
// lives under the mount (or under the generated TypeScript overlay) to
// /app/node_modules — through Node's own resolver for an ESM import, and through
// a dependency-root require() for a CommonJS require, because Node's default
// require resolver ignores a re-anchored parentURL — so a host node_modules that
// appears AFTER preparation — and therefore carries no mask — cannot shadow the
// dependency image. The one exception is the app's own package self-reference
// (a manifest with name+exports), which is resolved through the MOUNTED
// /app/src/package.json with native semantics, because its exports targets are
// app source paths under the mount rather than dependency-tree paths. The same module
// is consumed by both the pooled invocation bootstrap (dynamically imported when
// mounted) and a mounted Node entrypoint service, which never runs the bootstrap
// and instead preloads the hook with `node --import /relay/resolve-hook.mjs`. In
// addition, Relay masks that one bounded path (SourceMountNodeModules) with an
// empty read-only filesystem whenever the host app root already carries it; the
// mask is best-effort defense-in-depth for resolution paths the hook cannot
// intercept, but it can only be created when the path exists at prepare time
// because Docker cannot create a mountpoint inside the read-only source bind.
// Relay runs the container with SourceMountTarget as its working directory so
// process.cwd() and relative paths see the app root.
//
// The bootstrap learns it is mounted from the --source-mount flag the plan puts
// on the image ENTRYPOINT (argv, not environment, so a template env value can
// never redirect module resolution), resolves handlers from SourceMountTarget,
// and bundles any TypeScript handler at container startup with the same pinned
// esbuild the baked build used. That is why the mounted image PERSISTS esbuild at
// mountedEsbuildPrefix instead of removing it in the build layer.
const (
	// sourceMountFlag marks a source-mounted image's bootstrap invocation.
	sourceMountFlag = "--source-mount"
	// SourceMountTarget is where a HOT_RELOAD bind mounts the app source.
	SourceMountTarget = "/app/src"
	// SourceMountNodeModules is the path masked with an empty read-only
	// filesystem under HOT_RELOAD WHEN the host already carries it at prepare
	// time. The host app directory is mounted whole at SourceMountTarget, so a
	// host node_modules would sit at /app/src/node_modules and Node's module
	// resolution would find it BEFORE /app/node_modules, letting host modules
	// shadow the dependency image. The mask is best-effort defense-in-depth for
	// resolution paths outside the hook; the shared resolve hook
	// (resolve-hook.mjs) already re-anchors bare imports AND requires to
	// /app/node_modules whether or not a mask exists, so a host node_modules
	// created after preparation cannot shadow the dependency image either.
	SourceMountNodeModules = SourceMountTarget + "/node_modules"
	// mountedEsbuildPrefix is the persistent image path the pinned esbuild is
	// installed into for a source-mounted app.
	mountedEsbuildPrefix = "/relay/esbuild"
	// mountedEsbuildBin is the esbuild executable the bootstrap runs.
	mountedEsbuildBin = mountedEsbuildPrefix + "/node_modules/.bin/esbuild"
)

// otelInstall is the source-independent managed OpenTelemetry API install for a
// SERVICE-ONLY Node image (mounted or baked) so user modules resolve one shared
// API singleton from /app/node_modules. Invocation images use the frozen private
// trace manifest instead (see otelInvocationInstall), which installs the API in
// the same tree.
//
// It installs with pnpm into a PRIVATE project (otelProjectDir) rather than
// running `pnpm add` in /app: pnpm add always saves, so installing in /app
// would rewrite the app's package.json and pnpm-lock.yaml. @opentelemetry/api
// has no dependencies, so linking the private package is the whole API install.
// The store lives on the persistent cache mount. This preserves the previous npm
// `--no-save` behavior (the managed version wins over a declared one) without
// touching the app's manifest. It invokes the standalone pnpm binary that the
// build-only toolchain mount puts on PATH.
//
// The /app link is a separate, source-dependent step (otelAPILink) so a
// vendored node_modules in the app source cannot override the managed API.
const otelServiceInstallPrefix = "mkdir -p " + otelProjectDir +
	" && printf '%s' '{\"name\":\"relay-otel\",\"private\":true}' > " +
	otelProjectDir + "/package.json" +
	" && pnpm add -C " + otelProjectDir + pnpmCacheArgs +
	" --save-exact @opentelemetry/api@" + otelAPIVersion

// otelAPILink points /app/node_modules/@opentelemetry/api at the managed
// package in otelProjectDir. It runs AFTER the baked source COPY so a vendored
// real directory cannot win. The target package path is removed before the link
// is created: `ln -sfn` treats an existing real directory as a destination to
// link INSIDE (creating .../api/api or failing) rather than replacing it.
// Removing only the package path (never the parent @opentelemetry scope, which
// may hold other packages) makes the managed version win unconditionally.
// `rm -rf` does not follow a symlink, so it is also correct when a previous
// install already left a link there.
const otelAPILink = "mkdir -p " + workDir + "/node_modules/@opentelemetry" +
	" && rm -rf " + workDir + "/node_modules/@opentelemetry/api" +
	" && ln -s " + otelProjectDir + "/node_modules/@opentelemetry/api " +
	workDir + "/node_modules/@opentelemetry/api"

// otelInstall is the source-independent half of the service-only install: it
// creates the private project and installs the pinned API. A baked image runs it
// before the app source; a source-mounted image uses otelInstallWithAPILink
// instead, which keeps the pre-split command sequence.
const otelInstall = otelServiceInstallPrefix

// otelInstallWithAPILink is the historical combined command: the private
// project install followed by the /app link in one RUN. A source-mounted image
// has no source COPY, so it has nothing to protect and keeps this exact form
// (and therefore its image identity).
const otelInstallWithAPILink = otelServiceInstallPrefix + " && " + otelAPILink

// otelInvocationInstall is the source-independent half of the INVOCATION image
// install. It installs the managed trace stack from the staged private manifest
// and committed lock. --frozen-lockfile is what makes every transitive version
// and integrity hash reproducible: the install never resolves a floating
// dependency on rebuild. --prod excludes any development tree, and
// --allow-build=protobufjs ensures the postinstall the locked OTLP transformer
// needs actually runs; without it pnpm may omit the dependency build script, or
// reject it when strict build handling is enabled. The store lives on the
// persistent cache mount.
//
// No trace package is linked into /app: the runtime resolves them directly from
// otelProjectDir, leaving an application's own declared OTel packages alone.
// The API itself is linked by otelAPILink after the source COPY.
const otelInvocationInstallPrefix = "pnpm install -C " + otelProjectDir +
	" --frozen-lockfile --prod" + pnpmCacheArgs +
	" --allow-build=protobufjs"

const otelInvocationInstall = otelInvocationInstallPrefix

// otelInvocationInstallWithAPILink is the historical combined invocation
// command, kept for a source-mounted image that has no source COPY to protect.
const otelInvocationInstallWithAPILink = otelInvocationInstallPrefix +
	" && " + otelAPILink

// The runtime user is a fixed numeric identity (10001:10001) shared by every
// Relay app so the container never runs as root and the identity is stable
// across images and rebuilds; the numeric id is what the kernel enforces, so the
// user/group name is cosmetic. The node:24-alpine and node:26-alpine images
// (BusyBox) have no pre-created user, so the Dockerfile creates one at build time
// via UserSetup. Node needs only read access to /app (ESM modules are read, not
// compiled to a cache by default), which the COPY --chown ownership conversion
// provides without rewriting the dependency layer. The read-only rootfs is never
// written at runtime.
const (
	userID   = "10001:10001"
	userName = "app"
	// userSetup runs as root at build time. /relay holds the bootstrap, which the
	// user only needs to read. The writable roots Relay may mount an anonymous
	// volume over are pre-created with runtime-user ownership: Docker copies a
	// mount target's mode and ownership into an empty volume, so a missing
	// directory would leave a root-owned, non-writable volume. Copied application
	// files get their runtime-user ownership from COPY --chown
	// (BuildPlan.CopyOwner); a recursive chown here would duplicate the
	// dependency layer's node_modules payload into a new layer.
	userSetup = "addgroup -g 10001 app && adduser -D -u 10001 -G app -h /home/app -s /sbin/nologin app" +
		" && mkdir -p /tmp /run /var/cache" +
		" && chmod 1777 /tmp" +
		" && chown 10001:10001 /run /var/cache" +
		" && chmod 0775 /run /var/cache"
)

// esmPackageJSON is a minimal package.json injected when the app has none,
// so that .js files are interpreted as ESM.
var esmPackageJSON = func() []byte {
	b, err := json.Marshal(map[string]string{"type": "module"})
	if err != nil {
		panic(err) // static construction; cannot fail
	}
	return b
}()

// handlerSource is one handler module resolved to the file the runtime will
// load. A JS source is executed by the bootstrap unchanged; a TS source must be
// transpiled to a generated .mjs beside it at build time.
type handlerSource struct {
	// rel is the resolved source path relative to fnDir, slash separated, e.g.
	// "src/order.ts" or "src/order/index.mts".
	rel string
	// ts reports whether rel needs esbuild transpilation.
	ts bool
}

// srcPath is the absolute path of the source inside the image (WorkDir is
// /app, and the builder stages the selected sources there).
func (s handlerSource) srcPath() string { return path.Join(workDir, s.rel) }

// outPath is the absolute path of the generated .mjs. It mirrors srcPath with
// the TypeScript extension replaced by .mjs, so it lands next to the source and
// the bootstrap's standard extension order (.mjs before .js) finds it first.
func (s handlerSource) outPath() string {
	ext := path.Ext(s.rel)
	return path.Join(workDir, strings.TrimSuffix(s.rel, ext)+".mjs")
}

// runtimeFiles returns the embedded Node runtime modules as plan files, each at
// its path under relayDir. The shared resolve hook is deliberately excluded: it
// belongs to a source-mounted image only (Plan appends it explicitly), so a
// baked image keeps the historical file set.
func runtimeFiles() ([]plan.File, error) {
	entries, err := fs.ReadDir(runtimeModules, ".")
	if err != nil {
		return nil, fmt.Errorf("node runtime modules: %w", err)
	}
	files := make([]plan.File, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".mjs") ||
			name == resolveHookFile || name == healthcheckFile {
			continue
		}
		content, err := runtimeModules.ReadFile(name)
		if err != nil {
			return nil, fmt.Errorf("node runtime module %s: %w", name, err)
		}
		files = append(files, plan.File{
			Path:    path.Join(relayDir, name),
			Content: content,
			Mode:    fs.FileMode(0o644),
		})
	}
	return files, nil
}

// Plan returns the generic build plan for a Node.js app. It only inspects
// fnDir (for package.json, pnpm-lock.yaml, tsconfig.json, and the handler
// sources) and never writes into it; any injected file is returned for the
// builder to write.
//
// Dependency detection is deterministic and pnpm-only (see dependencyPlan):
// package.json + pnpm-lock.yaml install with pnpm; a package.json without a
// pnpm lock, a pnpm lock without a package.json, or any package-lock.json are
// errors with actionable messages. No npm fallback exists.
//
// handlers are the handler MODULE parts declared by the app's template
// (sorted and deduped by the caller). Each is resolved to a source file under
// fnDir; a TypeScript source is transpiled to a generated .mjs at BUILD time
// with a pinned esbuild, and the existing bootstrap then executes the generated
// file unchanged. A JavaScript source needs no build work, so an app with no
// TypeScript handlers produces no Install step at all. A module that resolves to
// neither a JS nor a TS source — or to both — fails Plan, turning what would be a
// per-invocation "module not found" into a deterministic build-time error.
//
// A baked plan marks the private OTel manifest and lock BeforeSource and puts
// the frozen private-project install in BeforeSourceInstall, so both are cached
// across source-only edits. The /app API link stays in Install, after the source
// COPY, so a vendored node_modules cannot override the managed API. TypeScript
// transpilation also stays in Install because it reads the copied source.
//
// When spec.SourceMounted is set the plan instead describes a
// source-independent image: no source is baked (the caller omits the COPY), the
// live source is mounted at SourceMountTarget, the shared resolve hook is
// written to ResolveHookPath (the bootstrap imports it and a mounted Node
// entrypoint service preloads it), and the pinned esbuild is
// installed PERSISTENTLY so the bootstrap can bundle TypeScript handlers at
// container startup (a source edit is not a rebuild). Handler resolution still
// runs at plan time, so a missing or ambiguous module fails the build before any
// container starts. The mounted plan is a deterministic function of non-source
// inputs only, so a source-only edit reuses the same image tag.
func (Engine) Plan(spec plan.Spec, fnDir string, handlers []string) (plan.BuildPlan, error) {
	files, err := runtimeFiles()
	if err != nil {
		return plan.BuildPlan{}, err
	}
	metadata, err := plan.RuntimeMetadataFile(spec)
	if err != nil {
		return plan.BuildPlan{}, err
	}
	files = append(files, metadata)

	// The app's dependency layer is derived from its manifests. dependencyPlan
	// enforces the pnpm-only policy: a package.json must ship a pnpm-lock.yaml,
	// and any package-lock.json is rejected. When the app declares neither a
	// package.json nor a lock, a minimal ESM package.json is injected so .js
	// files are treated as ESM and there is no dependency image.
	deps, err := dependencyPlan(spec, fnDir)
	if err != nil {
		return plan.BuildPlan{}, err
	}
	if deps.IsZero() && !fileExists(fnDir, pkgFile) {
		files = append(files, plan.File{
			Path:    path.Join(workDir, pkgFile),
			Content: esmPackageJSON,
			Mode:    fs.FileMode(0o644),
		})
	}

	// Resolve every handler module so a missing or ambiguous module fails the
	// build now. For a baked image the TypeScript ones are collected into ONE
	// combined install/compile RUN (esbuild is installed exactly once regardless
	// of handler count); for a source-mounted image the same resolution is a pure
	// validation step because transpilation happens at container startup.
	tsSources, err := handlerSources(fnDir, handlers)
	if err != nil {
		return plan.BuildPlan{}, err
	}

	// An invocation image stages the Relay-owned private manifest and lock so
	// its trace stack install is frozen and reproducible. They are marked
	// BeforeSource because the source-independent invocation install reads them;
	// a service-only image stages neither file and never installs the trace
	// tree.
	if len(handlers) > 0 {
		files = append(files,
			plan.File{
				Path:         path.Join(otelProjectDir, pkgFile),
				Content:      otelPackageJSON,
				Mode:         fs.FileMode(0o644),
				BeforeSource: true,
			},
			plan.File{
				Path:         path.Join(otelProjectDir, pnpmLockFile),
				Content:      otelLockfile,
				Mode:         fs.FileMode(0o644),
				BeforeSource: true,
			},
		)
	}

	// entry is the image ENTRYPOINT. A source-mounted image adds the
	// --source-mount flag so the bootstrap resolves from the mounted root and
	// bundles TypeScript on demand; a baked image keeps the two-element form
	// byte-for-byte.
	entry := entrypoint
	// mountTarget is the in-container path a HOT_RELOAD bind targets (empty for
	// a baked image, where the caller mounts nothing).
	var mountTarget string
	// mountWorkDir is the working directory a HOT_RELOAD container runs with so
	// process.cwd() and relative paths see the app root (empty preserves the
	// image workdir).
	var mountWorkDir string
	// mountMasks are the bounded in-container paths masked with an empty,
	// read-only filesystem so the whole-directory bind cannot shadow them.
	var mountMasks []string
	// The build-only toolchain mount puts the standalone pnpm binary on PATH for
	// any Install RUN. An invocation image installs the frozen private trace
	// tree; a service-only image installs only the managed API and pays for
	// neither the SDK, the exporters, nor the private lock tree.
	//
	// A baked image splits the private-project install from the /app API link:
	// the install is source-independent and runs before the source COPY, while
	// the link runs after it so a vendored node_modules cannot override the
	// managed API. A source-mounted image has no source COPY, so it keeps the
	// historical combined RUN and its exact image identity.
	beforeSourceInstall := make([]string, 0, 1)
	install := make([]string, 0, 2)
	// toolCommands marks exactly the RUN steps that invoke pnpm. The managed
	// OpenTelemetry API link is plain `ln -s` and must not be mounted.
	toolCommands := make([]string, 0, 3)
	if spec.SourceMounted {
		if len(handlers) > 0 {
			install = append(install, otelInvocationInstallWithAPILink)
			toolCommands = append(toolCommands, otelInvocationInstallWithAPILink)
		} else {
			install = append(install, otelInstallWithAPILink)
			toolCommands = append(toolCommands, otelInstallWithAPILink)
		}
	} else {
		if len(handlers) > 0 {
			beforeSourceInstall = append(beforeSourceInstall, otelInvocationInstall)
			toolCommands = append(toolCommands, otelInvocationInstall)
		} else {
			beforeSourceInstall = append(beforeSourceInstall, otelInstall)
			toolCommands = append(toolCommands, otelInstall)
		}
		install = append(install, otelAPILink)
	}

	if spec.SourceMounted {
		entry = []string{"node", "/relay/bootstrap.mjs", sourceMountFlag}
		mountTarget = SourceMountTarget
		mountWorkDir = SourceMountTarget
		// The shared resolve hook is written into the image ONLY for a
		// source-mounted app: the bootstrap imports it and a mounted Node
		// entrypoint service preloads it, and a baked image has no mount so it
		// must never carry the file (it would otherwise change the baked plan).
		files = append(files, plan.File{
			Path:    ResolveHookPath,
			Content: resolveHook,
			Mode:    fs.FileMode(0o644),
		})
		// Mask the host node_modules only when it exists: the whole-directory bind
		// already carries the mountpoint in that case, whereas Docker cannot create
		// a mountpoint inside the read-only bind when the path is absent. This is
		// best-effort defense-in-depth for resolution paths outside the hook; the
		// shared resolve hook is the unconditional guarantee for bare import and
		// require resolution, so a host node_modules created after this plan
		// cannot shadow the dependency image for an invocation or an entrypoint
		// service.
		if dirExists(fnDir, "node_modules") {
			mountMasks = []string{SourceMountNodeModules}
		}
		cmd := mountedEsbuildInstall()
		install = append(install, cmd)
		toolCommands = append(toolCommands, cmd)
	} else if len(tsSources) > 0 {
		cmd := esbuildCommand(spec, tsSources, fileExists(fnDir, tsconfigFile))
		install = append(install, cmd)
		toolCommands = append(toolCommands, cmd)
	}

	return plan.BuildPlan{
		BaseImage:           spec.BaseImage,
		WorkDir:             workDir,
		CopyOwner:           userID,
		Files:               files,
		Deps:                deps,
		InstallCacheMounts:  pnpmCacheMounts(spec, "install"),
		BeforeSourceInstall: beforeSourceInstall,
		Install:             install,
		RuntimeTools:        spec.RuntimeTools,
		ToolCommands:        toolCommands,
		UserSetup:           userSetup,
		User:                userID,
		Entrypoint:          entry,
		SourceMountTarget:   mountTarget,
		SourceMountWorkDir:  mountWorkDir,
		SourceMountMasks:    mountMasks,
	}, nil
}

// pnpmCacheMounts returns the persistent pnpm store and package-cache mounts
// for one build role. The two caches have distinct id bases so a store can
// never be reused as metadata (or the reverse), and the dependency layer and
// the app image's managed installs use distinct role ids so an app's dependency
// caches are never mixed with its Relay-managed install caches. pnpm is not
// documented as safe for concurrent shared use of either directory, so both
// mounts are locked.
func pnpmCacheMounts(spec plan.Spec, role string) []plan.CacheMount {
	return []plan.CacheMount{
		{
			ID:      spec.CacheIDBase(role),
			Target:  pnpmStoreDir,
			Sharing: "locked",
		},
		{
			ID:      spec.CacheIDBase(role + "-cache"),
			Target:  pnpmCacheDir,
			Sharing: "locked",
		},
	}
}

// dependencyPlan resolves fnDir's Node dependency manifests into a Deps value
// (zero when the app declares none) or an actionable error. Node dependencies
// are installed with pnpm only:
//
//   - package.json + pnpm-lock.yaml: a frozen production install from the
//     committed lock. Both files are listed so a change to either the declared
//     dependency set or the resolved lock re-fingerprints the layer.
//   - package.json without pnpm-lock.yaml: an error — Relay never resolves a
//     fresh tree, so the app must commit a pnpm lock.
//   - pnpm-lock.yaml without package.json: an error — a lock alone cannot be
//     installed.
//   - package-lock.json (npm), with or without a pnpm lock: an error — npm is
//     not a supported package manager for Relay-managed Node apps, and silently
//     ignoring an npm lock would let an app believe its pinned tree was used.
//   - none: no dependency layer (Plan injects an ESM package.json).
func dependencyPlan(spec plan.Spec, fnDir string) (plan.Deps, error) {
	pkg := fileExists(fnDir, pkgFile)
	pnpmLock := fileExists(fnDir, pnpmLockFile)
	npmLock := fileExists(fnDir, npmLockFile)

	if npmLock {
		if pnpmLock {
			return plan.Deps{}, fmt.Errorf(
				"%s is not supported: Relay installs Node dependencies with pnpm. Remove %s and keep only %s (run `pnpm install --lockfile-only`)",
				npmLockFile, npmLockFile, pnpmLockFile)
		}
		return plan.Deps{}, fmt.Errorf(
			"%s is not supported: Relay installs Node dependencies with pnpm. Remove it and commit a %s (run `pnpm install --lockfile-only`)",
			npmLockFile, pnpmLockFile)
	}

	switch {
	case pkg && pnpmLock:
		return plan.Deps{
			Files:       []string{pkgFile, pnpmLockFile},
			Install:     pnpmInstall,
			Dir:         workDir,
			CacheMounts: pnpmCacheMounts(spec, "deps"),
		}, nil
	case pkg:
		return plan.Deps{}, fmt.Errorf(
			"%s is present but %s is missing: Relay installs Node dependencies only from a committed pnpm lock. Run `pnpm install --lockfile-only` and commit %s",
			pkgFile, pnpmLockFile, pnpmLockFile)
	case pnpmLock:
		return plan.Deps{}, fmt.Errorf(
			"%s is present without %s: commit both files together (run `pnpm install --lockfile-only`)",
			pnpmLockFile, pkgFile)
	default:
		return plan.Deps{}, nil
	}
}

// pnpmEsbuildAdd returns the command that installs the pinned esbuild into
// prefix with pnpm. prefix is created first because pnpm's --dir requires an
// existing directory, and --allow-build=esbuild lets esbuild's install script
// validate its prebuilt platform binary (pnpm blocks dependency build scripts by
// default). --save-exact pins the installed version. The store lives on the
// persistent cache mount; --package-import-method=copy keeps the prefix a real
// installed tree rather than hardlinks into the mount.
func pnpmEsbuildAdd(prefix string) string {
	return "mkdir -p " + shellQuoteArg(prefix) +
		" && pnpm add -C " + shellQuoteArg(prefix) + pnpmCacheArgs +
		" --save-exact --allow-build=esbuild esbuild@" + shellQuoteArg(esbuildVersion)
}

// mountedEsbuildInstall returns the single RUN that installs the pinned esbuild
// into the image's PERSISTENT path (mountedEsbuildPrefix) for a source-mounted
// app. Unlike the baked build, the tool is deliberately NOT removed: the
// bootstrap runs it at container startup to bundle TypeScript handlers from the
// live mount. The pnpm store stays on the persistent cache mount, outside the
// image layer.
func mountedEsbuildInstall() string {
	return pnpmEsbuildAdd(mountedEsbuildPrefix)
}

// handlerSources resolves every handler module and returns the TypeScript ones
// (in the caller's canonical order), or an error naming the first module that is
// missing, ambiguous, or invalid. JavaScript handlers are validated but produce
// no build work.
func handlerSources(fnDir string, handlers []string) ([]handlerSource, error) {
	var ts []handlerSource
	for _, module := range handlers {
		src, err := resolveHandlerSource(fnDir, module)
		if err != nil {
			return nil, err
		}
		if src.ts {
			ts = append(ts, src)
		}
	}
	return ts, nil
}

// resolveHandlerSource resolves a handler module part to the source file the
// runtime bootstrap would load. The JavaScript candidate order is EXACTLY the
// bootstrap's (see bootstrap.mjs resolveModulePath): base+".mjs", base+".js",
// base+"/index.mjs", base+"/index.js", and a found JavaScript candidate is used
// unchanged — preserving existing behavior including the .mjs-over-.js
// precedence.
//
// TypeScript candidates are probed in the engine's fixed precedence
// base+".mts", base+".ts", base+"/index.mts", base+"/index.ts" (.mts outranks
// .ts, mirroring .mjs over .js). A TypeScript source is selected only when the
// module has NO JavaScript candidate. When BOTH a JavaScript and a TypeScript
// candidate exist the resolution is ambiguous and is an error rather than a
// silent pick: the generated .mjs output would shadow or confuse the bootstrap's
// resolution, so the author must remove one. A module with neither is also an
// error — a deterministic build-time failure instead of a per-invocation
// module-not-found.
func resolveHandlerSource(fnDir, module string) (handlerSource, error) {
	if err := validateHandlerModule(module); err != nil {
		return handlerSource{}, err
	}
	base := strings.ReplaceAll(module, ".", "/")

	js := firstExisting(fnDir, jsCandidates(base))
	ts := firstExisting(fnDir, tsCandidates(base))
	switch {
	case js != "" && ts != "":
		return handlerSource{}, fmt.Errorf(
			"ambiguous handler module %q: both %s and %s exist; remove one or delete the stale transpiled file",
			module, js, ts,
		)
	case js != "":
		return handlerSource{rel: js}, nil
	case ts != "":
		return handlerSource{rel: ts, ts: true}, nil
	default:
		return handlerSource{}, fmt.Errorf(
			"handler module %q does not exist under /app (no .mjs, .js, .mts, or .ts source)", module)
	}
}

// validateHandlerModule rejects a module part that could escape the app
// directory when its dots are turned into path separators. Every dot-separated
// segment must be non-empty and must not be "." or "..". (A literal ".." always
// yields an empty segment under this split, so the rule covers traversal forms
// such as "../../etc" as well as the bare "."/".." tokens.) A module MAY itself
// contain "/" — the runtime accepts the slash form (src/order.handler -> module
// "src/order") — and the subsequent filepath/path joins are lexical, so a
// leading slash cannot escape /app either. Validation runs BEFORE any filesystem
// access so a crafted handler can never make the generated Dockerfile RUN address
// a path outside /app.
func validateHandlerModule(module string) error {
	for seg := range strings.SplitSeq(module, ".") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("invalid handler module %q", module)
		}
	}
	return nil
}

// jsCandidates returns the module's JavaScript candidate paths (fnDir-relative,
// slash separated) in the bootstrap's exact resolution order.
func jsCandidates(base string) []string {
	var out []string
	for _, ext := range []string{".mjs", ".js"} {
		out = append(out, base+ext, base+"/index"+ext)
	}
	return out
}

// tsCandidates returns the module's TypeScript candidate paths in the engine's
// defined precedence order: a file candidate outranks its index fallback, and
// .mts outranks .ts.
func tsCandidates(base string) []string {
	return []string{
		base + ".mts",
		base + ".ts",
		base + "/index.mts",
		base + "/index.ts",
	}
}

// firstExisting returns the first candidate that is an existing regular file
// relative to fnDir, or "" when none is. A stat error other than not-exist is
// treated as absent: the resolver reports the module missing/ambiguous, which is
// the deterministic surface, rather than propagating a transient stat error.
func firstExisting(fnDir string, candidates []string) string {
	for _, rel := range candidates {
		info, err := os.Stat(filepath.Join(fnDir, filepath.FromSlash(rel)))
		if err == nil && info.Mode().IsRegular() {
			return rel
		}
	}
	return ""
}

// esbuildTarget returns the esbuild --target for a managed Node spec. The
// template's runtime identifier is not an esbuild target: identifiers such as
// nodejs24.x and nodejs26.x must target the Node major of the pinned official
// base image (node:26-alpine → node26), never the raw identifier. A spec that
// does not use the managed base-image shape keeps the historical behavior of
// targeting its name.
func esbuildTarget(spec plan.Spec) string {
	tag, ok := strings.CutPrefix(spec.BaseImage, "node:")
	if !ok {
		return spec.Name
	}
	major, _, _ := strings.Cut(tag, "-")
	n, err := strconv.Atoi(major)
	if err != nil || n <= 0 {
		return spec.Name
	}
	return "node" + strconv.Itoa(n)
}

// esbuildCommand builds ONE RUN command that installs the pinned esbuild into an
// ephemeral /tmp prefix with pnpm, transpiles every TypeScript handler, then
// removes the tooling in the SAME layer. A single install serves every handler,
// and the cleanup keeps the build tooling out of the final execution layer. The
// pnpm store lives on the persistent cache mount, so it is not removed here.
// Paths are absolute in the image and esbuild is invoked with its own
// flag=value syntax (esbuild rejects the space-separated form).
//
// Flags: --bundle follows the user's local .ts module graph; --packages=external
// keeps bare node_modules imports out of the bundle so they resolve at runtime
// from the dependency layer; --format=esm and the .mjs output make the result
// unconditionally ESM, which the bootstrap imports dynamically; --target is the
// managed Node major version so the emitted syntax matches the interpreter.
// --tsconfig is added only when the app ships a tsconfig.json.
//
// Shell safety: every value interpolated into the RUN is passed through
// shellQuoteArg, so a handler-derived path (a user may name a source file with
// shell metacharacters, e.g. "o$rder.ts" or "a;b.ts") is always a single
// argument and is never expanded, split, or executed by the build shell. The
// fixed prefixes/stores/versions are constants and pass through quoted-or-bare
// like any other value.
func esbuildCommand(spec plan.Spec, sources []handlerSource, tsconfig bool) string {
	parts := []string{pnpmEsbuildAdd(esbuildPrefix)}
	tsconfigFlag := ""
	if tsconfig {
		tsconfigFlag = " --tsconfig=" + shellQuoteArg(path.Join(workDir, tsconfigFile))
	}
	target := esbuildTarget(spec)
	for _, s := range sources {
		parts = append(parts, fmt.Sprintf(
			"%s --bundle %s --outfile=%s --format=esm --platform=node --target=%s --packages=external%s --log-level=warning",
			shellQuoteArg(esbuildBin),
			shellQuoteArg(s.srcPath()),
			shellQuoteArg(s.outPath()),
			shellQuoteArg(target),
			tsconfigFlag,
		))
	}
	parts = append(parts, "rm -rf "+shellQuoteArg(esbuildPrefix))
	return strings.Join(parts, " && ")
}

// shellQuoteArg renders s as exactly one POSIX shell word. A string made only of
// unambiguously safe bytes (ASCII letters/digits and the conservative set
// "_@%+=:,./-") is emitted bare so ordinary absolute paths keep their familiar,
// readable form; ANY other byte — every shell metacharacter ("$", backtick,
// ";", "|", "&", "(", ")", "<", ">", "*", "?", "[", "]", "{", "}", "!", "~",
// "#", double quote, single quote, backslash, whitespace, and every non-ASCII
// byte) — forces POSIX single-quote quoting. The only escape needed inside a
// single-quoted word is for an embedded single quote. Inside single quotes the
// shell performs no expansion, splitting, or command substitution, so the value
// can never escape its argument position.
func shellQuoteArg(s string) string {
	if s == "" {
		return "''"
	}
	if isShellSafeArg(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// isShellSafeArg reports whether every byte of s is in the conservative
// shell-safe set. It is deliberately strict: a byte outside the set always
// triggers quoting rather than relying on positional shell behavior.
func isShellSafeArg(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '_', c == '@', c == '%', c == '+', c == '=', c == ':', c == ',', c == '.', c == '/', c == '-':
		default:
			return false
		}
	}
	return true
}

// fileExists reports whether name exists in fnDir as a regular file.
func fileExists(fnDir, name string) bool {
	info, err := os.Stat(filepath.Join(fnDir, name))
	return err == nil && info.Mode().IsRegular()
}

// dirExists reports whether name exists in fnDir as a directory (following
// symlinks). It is used to decide whether the whole-directory HOT_RELOAD bind
// carries a node_modules that could shadow the dependency image; a non-directory
// entry is not a shadowing tree.
func dirExists(fnDir, name string) bool {
	info, err := os.Stat(filepath.Join(fnDir, name))
	return err == nil && info.IsDir()
}
