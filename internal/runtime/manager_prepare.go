package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/codes"

	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
	"relay/internal/runtime/node"
	"relay/internal/runtime/plan"
	"relay/internal/runtime/python"
	"relay/internal/source"
)

// engineFor returns the engine that prepares a spec. A single engine serves
// every version registered for its language. The handler-module list is passed
// to Plan so the Node engine can transpile TypeScript handlers at build time;
// the Python engine ignores it.
func engineFor(spec plan.Spec) (interface {
	Plan(plan.Spec, string, []string) (plan.BuildPlan, error)
}, error) {
	switch spec.Engine {
	case plan.EnginePython:
		return python.Engine{}, nil
	case plan.EngineNode:
		return node.Engine{}, nil
	default:
		return nil, fmt.Errorf("runtime %q: no engine for %q", spec.Name, spec.Engine)
	}
}

// engineUsesManagedOtel reports whether the runtime's invocation bootstrap
// supports Relay's managed process-lifetime OpenTelemetry provider. Only an
// image that serves event or schedule handlers resolves this configuration; a
// service-only image never runs the invocation bootstrap.
func engineUsesManagedOtel(engine plan.Engine) bool {
	return engine == plan.EnginePython || engine == plan.EngineNode
}

// pythonLoopEnv formats the worker-level zuvloop slow-callback baseline as
// execution-container environment entries. FormatFloat with -1 precision
// preserves the exact configured value round-trip (including 0.1) without a
// lossy fixed precision.
func pythonLoopEnv(durationSeconds float64, cpuEnabled bool) []string {
	return []string{
		pythonZuvloopSlowCallbackDurationEnv + "=" +
			strconv.FormatFloat(durationSeconds, 'g', -1, 64),
		pythonZuvloopSlowCallbackCPUEnv + "=" + strconv.FormatBool(cpuEnabled),
	}
}

// errBuildSlotWait marks a build that never started because the caller's
// context was cancelled before a permit became available. Shared dependency
// builds use it to distinguish "the leader never built" (safe to retry) from a
// genuine build failure (whose outcome every waiter must observe).
var errBuildSlotWait = errors.New("wait for build slot")

// buildLimiter is the per-Manager counting semaphore that bounds how many
// image builds run concurrently. It is a plain buffered channel of permits,
// mirroring the runner's invocation semaphore. A permit is acquired immediately
// before a dependency-image or app-image build and released when that build
// returns, so non-build preparation (source selection/snapshot, dependency
// snapshot, and reuse probes) never occupies a build slot. Dependency and app
// sub-builds of one preparation are still sequential because they run in the
// same preparation goroutine. Capacity is immutable after construction; a
// Manager owns exactly one limiter, so the bound is per worker, never global
// across workers.
type buildLimiter struct {
	permits chan struct{}
}

// newBuildLimiter returns a limiter with capacity n. The caller normalizes n to
// be positive (DefaultMaxConcurrentBuilds at minimum), so the channel is never
// zero-capacity/unbounded.
func newBuildLimiter(n int) *buildLimiter {
	return &buildLimiter{permits: make(chan struct{}, n)}
}

// acquire takes one build permit, blocking until a permit frees or ctx is done.
// On success the caller MUST release exactly once. On cancellation it returns
// ctx.Err() and holds no permit, so a cancelled build never enters the bounded
// section and never needs a release.
//
// Cancellation is preferred even when a permit is free: the pre-select ctx.Err
// check and the post-send re-check make a cancelled waiter lose deterministically
// instead of letting select choose pseudo-randomly between a ready permit and a
// ready ctx.Done. The re-check hands the just-taken permit straight back, so a
// cancellation racing a freed slot still leaks no capacity.
func (l *buildLimiter) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case l.permits <- struct{}{}:
		if err := ctx.Err(); err != nil {
			// Both arms were ready and select picked the permit. Release it so
			// the cancellation path holds no slot and the caller never starts.
			l.release()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// release returns one build permit. It must be called exactly once per
// successful acquire.
func (l *buildLimiter) release() {
	<-l.permits
}

// buildLimiterFor returns the Manager's build limiter, lazily creating a
// default-capacity one only for a Manager constructed directly (tests) that
// never went through NewManager. The sync.Once makes the fallback race-safe, so
// concurrent builds cannot each create their own limiter, and the limiter is
// stored in an atomic pointer so a racing initialization can also be read
// safely. Capacity is immutable once created.
func (m *Manager) buildLimiterFor() *buildLimiter {
	if l := m.buildLimit.Load(); l != nil {
		return l
	}
	m.buildLimitInit.Do(func() {
		capacity := m.maxConcurrentBuilds
		if capacity < 1 {
			capacity = DefaultMaxConcurrentBuilds
		}
		m.buildLimit.Store(newBuildLimiter(capacity))
	})
	return m.buildLimit.Load()
}

// MaxConcurrentBuilds returns the effective per-worker cap on concurrent image
// builds. Startup preparation uses it to size its bounded worker pool: at most
// this many preparations run at once, while only the actual dependency/app
// builds take a limiter slot. A Manager constructed directly (tests) with no
// configured value reports DefaultMaxConcurrentBuilds, exactly like its build
// limiter, so startup never launches an unbounded goroutine per app.
func (m *Manager) MaxConcurrentBuilds() int {
	return cap(m.buildLimiterFor().permits)
}

// Prepared is an app whose image has been built.
type Prepared struct {
	Name string
	// Image is the mutable app image reference Prepare resolved and admitted.
	// A baked-source image normally embeds Fingerprint, but a Python invocation
	// image built with PYTHON_ZUVLOOP uses a mode-scoped tag: two workers sharing
	// a daemon must not retag one reference and silently flip a warm handler
	// between loops. Image is therefore not a function of Fingerprint alone.
	Image string
	// Fingerprint is the real app-source content identity — never a mode-scoped
	// image tag. The reconciler compares and persists it, and it remains the
	// HOT_RELOAD generation identity even when Image is derived from non-source
	// build inputs.
	Fingerprint string
	// Runtime is the template runtime identifier this image was built for, or ""
	// for a no-runtime app. Publication uses it to take the authoritative
	// per-runtime selection lock.
	Runtime string
	// ImageSelection is the captured runtime base-image selection identity
	// (configured source reference plus selected digest) this image was built
	// from, or "" when the runtime was unpinned. It is deliberately DISTINCT
	// from Fingerprint and is compared with the authoritative persisted row at
	// publication time; a mismatch makes the preparation stale.
	ImageSelection string
	// Env are the runtime environment variables the app's engine requires
	// (e.g. PYTHONDONTWRITEBYTECODE for Python). They are applied to every
	// execution container and managed service container for this app, after the
	// base RELAY_HANDLER var. Managed tracing configuration is deliberately NOT
	// part of this value: it belongs only to the invocation bootstrap (see
	// execEnv).
	Env []string
	// execEnv is the environment for EXECUTION containers only: Env plus the
	// allowlisted non-secret OpenTelemetry process configuration for a managed
	// Python or Node invocation image, and the worker-level zuvloop
	// slow-callback baseline for an eligible Python handler image. It is nil
	// when neither applies, in which case Execute uses Env. Keeping it separate
	// is what stops Relay's tracing and loop configuration from being inherited
	// by service processes or service-only images. An app's per-invocation
	// template env stays in the request frame and overrides these baselines.
	execEnv []string
	// Concurrency is the app's EFFECTIVE per-app concurrency: the
	// template's resolved `concurrency` clipped to the worker-global
	// MAX_CONCURRENT_INVOCATIONS (see Manager.effectiveConcurrency). It is the bound on the
	// app's warm container pool: at most this many containers are kept and
	// leased concurrently. It intentionally matches the runner's per-app
	// semaphore (also clipped to the global cap) so the pool is not a second
	// limiter in the runner path; direct Execute callers that bypass the runner
	// are bounded by it. Because MAX_CONCURRENT_INVOCATIONS is startup configuration, a
	// global change requires a worker restart; a hot-swapped template
	// `concurrency` is re-clipped live on each successful Prepare.
	Concurrency int
	// Dependency is the full "relay-dep-*" reference this app image was
	// built FROM, or "" when the app declares no dependency layer. It is
	// the app image's parent, so a caller (the runner) knows which
	// dependency image this app version pulls its payload from — the input
	// to dependency garbage collection. It is populated on BOTH the build and
	// reuse paths.
	Dependency string
	// lease is the admitted reference to the app image (or dependency
	// image for a dependency-only handle) that Prepare acquired. It is the
	// ownership authority for the image: the caller must transfer it to the
	// registry publication (runner.NewPrepared → Registry) or release it. It is
	// nil for a no-runtime app and for hand-built Prepared values.
	lease *ImageLease
	// resources is the template's resolved per-container resource limits,
	// captured for publication-time warm-pool activation. Resource limits are
	// not image inputs.
	resources app.ResourceLimits
	// sourceMount is the captured live-source mount to publish when this
	// generation is accepted, or nil to clear any stale mount. It is carried
	// from the same preparation that staged the build, so activation never
	// re-resolves daemon paths or the source policy.
	sourceMount *SourceMount
	// otelConfig is the in-memory identity of the managed app's effective
	// OpenTelemetry process configuration, or "" when the runtime has no
	// managed provider. It participates in the warm-pool generation key (with
	// the resource fingerprint) so a changed process-lifetime trace config
	// rotates containers before the next invocation instead of mutating a
	// running provider. It is never persisted or exposed on a container.
	otelConfig string
	// otelInheritedTraceSpecific is the preparation-time provenance of
	// trace-specific OTel values inherited from the worker. It lets Execute add
	// an explicit empty override when an app-tier generic value (for example a
	// secret endpoint) is visible only per invocation. It contains names only,
	// never values.
	otelInheritedTraceSpecific []string
}

// HasManagedInvocationConfig reports whether this prepared handle belongs to a
// managed invocation runtime whose process-lifetime OTel configuration
// participates in the warm generation identity. It never exposes the private
// configuration fingerprint.
func (p *Prepared) HasManagedInvocationConfig() bool {
	return p != nil && p.otelConfig != ""
}

// Lease returns the admitted image lease Prepare acquired for this handle, or
// nil for a no-runtime app and hand-built handles. Ownership transfers to
// whoever publishes the handle (the runner registry); an unpublished handle
// must be released by calling ReleaseLease.
func (p *Prepared) Lease() *ImageLease {
	if p == nil {
		return nil
	}
	return p.lease
}

// ReleaseLease drops the handle's owned image lease, if any. It is idempotent
// and nil-safe, so a caller that discards a Prepared without publishing it
// (or publishes it and later supersedes it) never strands the image.
func (p *Prepared) ReleaseLease() {
	if p == nil || p.lease == nil {
		return
	}
	p.lease.Release()
}

// TakeLease transfers ownership of the handle's image lease to the caller and
// clears the handle's own reference, so the handle can no longer release it.
// It is the seam runner.NewPrepared uses to move the build's admitted reference
// into the registry publication without a double release. It returns nil for a
// no-runtime app or an already-transferred handle.
func (p *Prepared) TakeLease() *ImageLease {
	if p == nil || p.lease == nil {
		return nil
	}
	lease := p.lease
	p.lease = nil
	return lease
}

// Prepare builds exactly ONE image for the app's current content (never per
// handler or event), then returns a handle for executing invocations against it.
// It captures the app's selected source into one immutable snapshot and
// derives the content fingerprint, the image tag, and the staged build context
// from that single capture, so the tag can never describe one set of bytes while
// the image bakes another.
//
// The image reference is derived from that content fingerprint, so the same
// source always maps to the same fingerprinted image. If that image is already
// present locally (an earlier build or previous boot produced it), the build is
// skipped and the existing image reused — restart-without-changes is cheap. A
// fingerprint error fails Prepare: the reconciler already computes the
// fingerprint before calling Prepare and retains the previous version on error,
// and for startup a fingerprint failure marks the app unavailable, which is
// consistent with the existing build-failure handling.
//
// A successful Prepare (re)activates the app in the warm-container cache,
// clearing any prior removal mark and un-retiring THIS exact image so a
// removed-then-recreated app warms again. Activation is deliberately NOT
// done up front: a failed prepare must not lift a removal, or a stale acquire
// could warm an app the reconciler has not actually reconciled.
func (m *Manager) Prepare(ctx context.Context, fn app.App) (*Prepared, error) {
	return m.prepare(ctx, fn, "", nil, true)
}

// PrepareWithFingerprint is Prepare with a caller-supplied content fingerprint.
// The worker's startup path computes each loaded app's fingerprint exactly
// once (before the state phase) and passes it here so Prepare does not rescan the
// tree it already hashed. The supplied value is the identity the CALLER compared
// to decide a rebuild was needed; Prepare still captures the selected source once
// and tags the image from that capture, returning it as Prepared.Fingerprint. If
// the source mutated between the caller's scan and the capture, the capture wins
// (coherent tag and bytes) and the caller persists the RETURNED value, so the
// built generation is never mislabeled.
//
// An empty fingerprint means "not supplied" and falls back to computing one
// internally, so direct and test callers that have no ready fingerprint keep the
// exact Prepare behavior. For a runtime-backed app the source selection must
// still be resolved (the build context is staged from it). A no-runtime app
// takes no filesystem walk at all: its fingerprint is template-only by
// construction (see FingerprintApp).
//
// Correctness of the supplied value at startup is preserved by the caller's
// ordering: the reconciler's watcher is established BEFORE the supplied
// fingerprint is seeded (see reconciler.PrepareWatch/Seed), and a change landing
// between the fingerprint scan and the build is still caught by the first
// reconcile's own rescan, because the supplied seed is the older value.
func (m *Manager) PrepareWithFingerprint(
	ctx context.Context,
	fn app.App,
	fingerprint string,
) (*Prepared, error) {
	return m.prepare(ctx, fn, fingerprint, nil, true)
}

// PrepareWithFingerprintAndSelection is Prepare with BOTH a caller-supplied
// content fingerprint and the already-resolved source selection that fingerprint
// was computed from. The reconciler computes the fingerprint to decide whether a
// rebuild is needed, resolving the selection once (app.SelectAndFingerprintApp),
// and passes BOTH here so the build re-derives neither the policy nor the hash.
// Prepare then captures one immutable snapshot of that selection and derives the
// tag, the staged context, and the returned identity from that single capture, so
// a concurrent edit can no longer make the tag and the baked bytes disagree.
//
// A nil selection falls back to resolving one here (matching PrepareWithFingerprint).
// A no-runtime app ignores both: it builds no image and its template-only
// fingerprint is used verbatim when supplied.
//
// This is the publication-aware preparation used by the worker's startup pass
// and by live reconciliation. It deliberately does NOT mutate the warm pool,
// source mount, or live resource limits: those side effects belong to
// PublishPrepared (or ActivatePrepared for an embedding caller that publishes
// itself), which runs only after the generation is accepted. A stale generation
// therefore leaves the active app untouched.
func (m *Manager) PrepareWithFingerprintAndSelection(
	ctx context.Context,
	fn app.App,
	fingerprint string,
	selection *source.Selection,
) (*Prepared, error) {
	return m.prepare(ctx, fn, fingerprint, selection, false)
}

// buildTempParent returns the directory a preparation's private source and
// dependency snapshot roots are created under: the Manager's build-temp session
// when one was established, or "" (the historical os.TempDir location) when it
// was not. It is read-only after construction, so it needs no lock.
func (m *Manager) buildTempParent() string {
	if m.buildTemp == nil {
		return ""
	}
	return m.buildTemp.Dir()
}

// prepare is the shared implementation behind Prepare,
// PrepareWithFingerprint, and PrepareWithFingerprintAndSelection. fingerprint is
// the caller-supplied content fingerprint, or "" to compute one here.
// suppliedSelection is the caller's already-resolved source selection for a
// runtime-backed app, or nil to resolve one here. activate applies the legacy
// immediate warm-state side effects: the plain Prepare entry points keep them
// for direct callers, while publication-aware callers defer them until the
// generation is accepted (see PublishPrepared).
func (m *Manager) prepare(
	ctx context.Context,
	fn app.App,
	fingerprint string,
	suppliedSelection *source.Selection,
	activate bool,
) (*Prepared, error) {
	// Gate the whole preparation as one Manager-owned Docker operation: the
	// reuse probes (imageExists/bootstrapLabelMatches), the self-mount inspect,
	// and the build's Docker calls all run inside it, so a preparation that
	// overlaps Manager shutdown is cancelled and joined before the Docker client
	// closes. The build itself keeps its own lifecycle-rooted buildTimeout
	// context (see buildContext); this admission only tracks/authorizes the
	// preparation, it does not shorten a legitimate build.
	opCtx, release, err := m.beginDockerOp(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	ctx = opCtx

	// A template that needs no runtime (its services all use the external
	// `image` source, and it has no events or schedules) has no app image
	// to build: the services bring their own images. Prepare still succeeds so
	// the app is available for service convergence, returning a handle with
	// no image — no entrypoint service exists to consume it. The fingerprint is
	// still recorded so template changes gate reconciliation exactly as for a
	// runtime-backed app, but it is computed over template.yaml ALONE
	// (FingerprintApp): no app source is ever baked into an image, so
	// scanning the tree would read files nothing depends on. A caller-supplied
	// fingerprint (the worker's startup path) is used verbatim, so even the
	// template read is skipped.
	if !fn.Template.NeedsRuntime() {
		fp := fingerprint
		if fp == "" {
			var err error
			fp, err = app.FingerprintApp(fn.Dir, fn.Template)
			if err != nil {
				return nil, fmt.Errorf("app %q: fingerprint: %w", fn.Name, err)
			}
		}
		m.log.Debug("App: no runtime required; services bring their own images",
			"app", fn.Name)
		prepared := &Prepared{
			Name:        fn.Name,
			Fingerprint: fp,
			Concurrency: m.effectiveConcurrency(fn),
			resources:   fn.Template.ResourceLimits(),
		}
		if activate {
			// A no-runtime app has no app image and no source to mount; activation
			// clears a stale mount record from a previous runtime-backed version.
			m.activatePrepared(prepared)
		}
		return prepared, nil
	}

	// Resolve the source-selection policy ONCE. The policy (the app's
	// .gitignore rules) decides which files are source, and a single resolved
	// Selection keeps the capture below from disagreeing with the caller about
	// it. A caller that already resolved it for the fingerprint it supplies (the
	// reconciler, the worker startup pass) passes it in rather than making us
	// re-read the policy.
	selection := suppliedSelection
	if selection == nil {
		var err error
		selection, err = source.ForDir(fn.Dir)
		if err != nil {
			return nil, fmt.Errorf("app %q: select sources: %w", fn.Name, err)
		}
	}

	// Capture ONE immutable snapshot of the selected source. The fingerprint, the
	// image tag, and the staged build context ALL derive from this single read, so
	// the tag can never describe one set of bytes while the image bakes another
	// (the fingerprint-then-stage TOCTOU this replaces). The snapshot is owned by
	// this preparation and released by the deferred Discard below on every path:
	// success, error, and cancellation. A read failure is fatal to the prepare —
	// there is deliberately no fallback that would stage live files under an
	// identity that was never verified against them.
	sourceSnapshot, err := app.CaptureSourceSnapshotIn(m.buildTempParent(), selection)
	if err != nil {
		return nil, fmt.Errorf("app %q: snapshot source: %w", fn.Name, err)
	}
	defer sourceSnapshot.Discard()
	if m.afterSourceSnapshot != nil {
		// Test-only seam: a test can mutate the on-disk source at exactly this
		// boundary to prove the tag and the staged bytes still come from the one
		// captured snapshot, or retain the snapshot to observe its release. Nil in
		// production.
		m.afterSourceSnapshot(sourceSnapshot)
	}
	fp := sourceSnapshot.Fingerprint()
	if fp == "" {
		// CaptureSourceSnapshot always yields a 64-hex digest, so an empty value
		// would mean the identity is unavailable; never build under it.
		return nil, fmt.Errorf("app %q: empty source fingerprint", fn.Name)
	}
	if fingerprint != "" && fingerprint != fp {
		// The caller's pre-computed fingerprint (the value it compared to decide a
		// rebuild was needed) no longer matches the captured bytes: the source
		// mutated between the caller's read and this capture. The snapshot is
		// authoritative — the image is tagged with and built from exactly its
		// bytes — and the caller persists the RETURNED fingerprint, so the built
		// generation is never mislabeled. The next reconcile/audit observes the
		// caller's now-stale value and rebuilds.
		m.log.Debug("App: source changed before snapshot; using snapshot identity",
			"app", fn.Name,
			"supplied_fingerprint", fingerprint,
			"snapshot_fingerprint", fp,
		)
	}

	spec, err := lookup(fn.Template.Runtime)
	if err != nil {
		return nil, fmt.Errorf("app %q: %w", fn.Name, err)
	}
	// Capture ONE runtime image selection for this preparation. This local copy is
	// carried through the dependency fingerprint/build, the app Dockerfile, the
	// image identity, and the provenance labels so every one of them observes the
	// same pin even if a reconciliation pass refreshes the Manager snapshot
	// concurrently. The captured identity is also recorded on Prepared and
	// revalidated at publication. A zero selection means the runtime is unpinned
	// and every historical path below is byte-for-byte unchanged.
	runtimeSelection := m.imageSelectionFor(spec.Name)

	// mountSource is the HOT_RELOAD decision for THIS app: enabled globally and
	// permitted by the runtime's dependency layout. It is resolved BEFORE Plan so
	// the engine can shape a source-mounted image (Node persists its pinned
	// esbuild for runtime TypeScript transpilation instead of baking generated
	// files). Only when it is true is the live source bind-mounted and the image
	// built without baking it.
	mountSource := m.sourceMount && spec.MountableSource
	spec.SourceMounted = mountSource

	// pythonZuvloop is the resolved PYTHON_ZUVLOOP decision passed to the
	// engine. Like SourceMounted it is a per-preparation value stamped on the
	// plan's spec copy. It is set only for the Python engine, and that engine
	// applies it only when templateHandlers below is non-empty (an event or
	// schedule handler exists); Node never sees a loop-selection input.
	if spec.Engine == plan.EnginePython {
		spec.PythonZuvloop = m.pythonZuvloop
	}

	// buildSpec is the runtime spec the IMAGE builds use. A pinned runtime builds
	// FROM configured-ref@digest — the multi-platform index digest exactly as
	// selected, with no registry/child-digest lookup — while the dependency
	// fingerprint below deliberately keeps the configured tag as its input and
	// hashes the immutable selection separately. The explicit target platform is
	// carried by buildTargetPlatform on every build. The engine plans THIS spec,
	// so the plan's base reference and the generated runtime metadata record
	// exactly the reference the image is built FROM.
	buildSpec := spec
	if runtimeSelection.pinned() {
		buildSpec.BaseImage = runtimeSelection.baseImage()
	}
	// The build-cache namespace is app-scoped and stable across revisions, so an
	// app's dependency and managed-install caches are isolated from every other
	// app's. It is performance-only: no image identity or dependency fingerprint
	// hashes it. It is carried on the spec so the synthetic dependency plan
	// builder in buildDependencyImage can use the same value.
	buildSpec.CacheNamespace = cacheNamespace(fn.Name)

	// sourceHostPath is the path the Docker daemon must be given for the live
	// source bind. Under the bundled Compose layout Relay runs in a container
	// whose /apps is a host bind mount, so fn.Dir (/apps/foo) is NOT
	// daemon-visible; daemonSourcePath maps it to the inspected mount's Source
	// plus the relative path. Native-host Relay and every unmappable case keep
	// fn.Dir, and Docker's own source validation is still the final authority.
	sourceHostPath := fn.Dir
	if mountSource {
		sourceHostPath = m.daemonSourcePath(ctx, fn.Dir)
	}

	eng, err := engineFor(spec)
	if err != nil {
		return nil, fmt.Errorf("app %q: %w", fn.Name, err)
	}

	handlers := templateHandlers(fn)
	// The zuvloop slow-callback baseline is an invocation-execution setting:
	// it applies only to the exact image shape the engine gives the zuvloop
	// bootstrap (a Python app with event/schedule handlers and the worker-global
	// switch on). It is written into the execution container's Config.Env
	// (execEnv), so services and non-zuvloop images cannot inherit it. The
	// per-invocation request frame carries only the app's template override.
	var loopEnv []string
	if spec.Engine == plan.EnginePython && spec.PythonZuvloop && len(handlers) > 0 {
		loopEnv = pythonLoopEnv(m.pythonSlowCallbackDuration, m.pythonSlowCallbackCPU)
	}
	// Managed function execution for every invocation-capable engine gets
	// Relay's worker-inherited OpenTelemetry defaults plus the app-name service
	// default. The app's own OTEL values stay on the normal per-invocation
	// frame; only a private identity merges them, so a template change still
	// rotates warm processes. Services and service-only images never receive
	// execEnv and get no managed provider.
	managedOtel := tracing.ManagedAppConfig{}
	if len(handlers) > 0 && engineUsesManagedOtel(spec.Engine) {
		var appEnv map[string]string
		if fn.Template != nil {
			appEnv = fn.Template.Env
		}
		managedOtel = tracing.ResolveManagedAppConfig(fn.Name, appEnv)
	}
	planResult, err := eng.Plan(buildSpec, fn.Dir, handlers)
	if err != nil {
		return nil, fmt.Errorf("app %q: plan: %w", fn.Name, err)
	}
	// Stamp the resolved target architecture onto the plan. It selects a
	// per-architecture artifact RuntimeTool variant and is passed to the Docker
	// build as the target platform, so an unsupported architecture fails here
	// (see the bootstrap hash and the renderer, which both resolve the tools)
	// rather than baking a wrong-architecture tool.
	planResult.TargetArch = arch
	planResult.CacheNamespace = buildSpec.CacheNamespace
	// The toolchain stage is built FROM the runtime's own base, never from an
	// app-specific dependency image, so its content address stays app- and
	// dependency-independent. The workload image mounts it read-only for the
	// tool-using RUN steps; the tools never enter the workload image.
	planResult.ToolchainBaseImage = buildSpec.BaseImage

	// mountTarget is the in-container path the live source is mounted at. An
	// engine may place it OUTSIDE the workdir when dependencies or generated
	// files live under the workdir (Node mounts at /app/src so /app/node_modules
	// stays visible); an empty target falls back to the workdir (Python).
	mountTarget := planResult.SourceMountTarget
	if mountTarget == "" {
		mountTarget = planResult.WorkDir
	}

	// bootstrapHash pins the runtime-injected bootstrap content (the engine's
	// embedded plan files) plus the entrypoint onto the image as a label. The
	// fingerprint above covers ONLY the app dir, so the label is what
	// lets the reuse path below detect an image built with a stale bootstrap
	// (e.g. by an older Relay version) under the exact same tag. It also covers
	// the RESOLVED runtime tools (the artifact variant selected for this target
	// architecture), so a tool change re-fingerprints the image even when the
	// app source is unchanged; an unsupported target architecture is an error.
	bootstrapLabelHash, err := bootstrapHash(planResult, arch)
	if err != nil {
		return nil, fmt.Errorf("app %q: %w", fn.Name, err)
	}

	// The dependency manifest snapshot is captured ONCE when the app declares
	// deps, so the dependency fingerprint and the bytes staged into the
	// dependency image come from the same read. It is computed BEFORE the app
	// image reference because the app image's FROM is the dependency reference:
	// a manifest-content change (a new dependency fingerprint/tag) must produce a
	// new app tag and rebuild the app image even when the app source is
	// unchanged, or the reuse probe would serve a stale app image.
	var depSnap dependencySnapshot
	// depFingerprint is the content address computed ONCE from the immutable
	// snapshot. It names the tag (depRef) and is stamped as the image's label,
	// so computing it once and passing it to ensureDependencyImage keeps the
	// tag, the label, and the staged bytes from ever disagreeing.
	var depFingerprint string
	// depRef names the dependency image this app image is built FROM ("" when
	// the app declares no deps).
	var depRef string
	// The dependency snapshot's private root (the relay-dep-build-* context) is
	// removed on success, failure, and cancellation. The release is deferred
	// BEFORE the block so a fingerprint failure after a successful capture still
	// removes it; release is nil-safe on the zero snapshot.
	defer depSnap.release()
	if !planResult.Deps.IsZero() {
		depSnap, err = snapshotDependencyIn(m.buildTempParent(), fn.Dir, planResult.Deps)
		if err != nil {
			return nil, fmt.Errorf("app %q: %w", fn.Name, fmt.Errorf("dependency fingerprint: %w", err))
		}
		depFingerprint, err = m.dependencyFingerprint(arch, platform, spec, planResult.Deps, depSnap, runtimeSelection)
		if err != nil {
			return nil, fmt.Errorf("app %q: dependency fingerprint: %w", fn.Name, err)
		}
		depRef = depImageRef(depFingerprint)
	}

	// planResult.BaseImage is the app image's FROM for a dependency-less build.
	// With deps it is replaced by the dependency reference below; the rendered
	// Dockerfile for HOT_RELOAD hashes whichever base is in effect here plus the
	// dependency reference passed separately.
	planResult.BaseImage = buildSpec.BaseImage

	// The app image reference. For a baked-source image the tag embeds the
	// source fingerprint, so every source version is a distinct image. A Python
	// invocation image built with PYTHON_ZUVLOOP instead uses a mode-scoped
	// digest: its bootstrap and managed install differ from the standard-asyncio
	// image, and two workers sharing a Docker daemon must not alternately retag
	// one mutable reference (Execute resolves the tag's current content, so a
	// warm handler could silently switch loops). Service-only apps and the
	// disabled/default mode keep ImageRef(name, fp) unchanged.
	//
	// A PINNED runtime folds the immutable source-ref@digest identity into the
	// image identity, so a pin change always produces a new tag for every baked
	// mode (with or without deps, and zuvloop mode) and one app reference can
	// never be retagged for two pins. HOT_RELOAD already hashes the rendered
	// Dockerfile, whose FROM is ref@digest (or the pin-derived dependency
	// reference), so it changes with the pin without an extra fold.
	//
	// Under HOT_RELOAD the live source is bind-mounted instead of baked, so the
	// tag is derived from the non-source inputs (runtime, dependency, bootstrap,
	// and the rendered mode-specific install) and a source-only change reuses
	// the same image; the reconciler advances the warm/service generation from
	// the source fingerprint instead (see Prepared.Fingerprint).
	imageFingerprint := imageIdentityWithSelection(fp, runtimeSelection, depRef)
	switch {
	case mountSource:
		rendered, rerr := renderSourceMountIdentityDockerfile(planResult)
		if rerr != nil {
			return nil, fmt.Errorf("app %q: render dockerfile: %w", fn.Name, rerr)
		}
		imageFingerprint = sourceMountImageFingerprint(spec.Name, depRef, rendered)
	case spec.Engine == plan.EnginePython && spec.PythonZuvloop && len(handlers) > 0:
		// The engine's exact gate: only an enabled Python app that actually
		// serves event/schedule handlers has the zuvloop bootstrap and install.
		// Mode-scoping here, rather than in the engine, keeps Prepared.Fingerprint
		// the real source identity while making the two builds distinct images.
		// The pin fold is applied to the mode hash so a pinned zuvloop image also
		// changes identity with the selected digest.
		imageFingerprint = imageIdentityWithSelection(
			zuvloopImageFingerprint(fp), runtimeSelection, depRef,
		)
	}
	image := ImageRef(fn.Name, imageFingerprint)

	// Worker-inherited OTel values and the zuvloop slow-callback baseline are
	// applied only to execution containers (never baked, never in labels, never
	// to services), after the plan's own runtime environment. They are
	// non-secret by construction: the application's own values and exporter
	// authentication stay on the per-invocation frame.
	var execEnv []string
	if len(managedOtel.Env) > 0 || len(loopEnv) > 0 {
		execEnv = append([]string(nil), planResult.Env...)
		execEnv = append(execEnv, managedOtel.Env...)
		execEnv = append(execEnv, loopEnv...)
	}

	prepared := &Prepared{
		Name:                       fn.Name,
		Image:                      image,
		Fingerprint:                fp,
		Runtime:                    spec.Name,
		ImageSelection:             runtimeSelection.identity(),
		Env:                        planResult.Env,
		execEnv:                    execEnv,
		otelConfig:                 managedOtel.Fingerprint,
		otelInheritedTraceSpecific: managedOtel.InheritedTraceSpecific,
		Concurrency:                m.effectiveConcurrency(fn),
		// The dependency image the app image is built FROM (both paths); it is
		// the input to dependency garbage collection.
		Dependency:  depRef,
		resources:   fn.Template.ResourceLimits(),
		sourceMount: nil,
	}
	if mountSource {
		prepared.sourceMount = &SourceMount{
			HostPath: sourceHostPath,
			Target:   mountTarget,
			WorkDir:  planResult.SourceMountWorkDir,
			Masks:    planResult.SourceMountMasks,
			Identity: fp,
		}
	}

	// Admit the app image reference BEFORE any probe or build. Holding this
	// lease from here until the handle is published (or discarded) closes the
	// TOCTOU window where an image could be committed to removal between the
	// existence probe and its use. A retirement in progress rejects the new
	// lease with ErrImageRetiring, which the caller retries.
	funcLease, err := m.AcquireImageLease(image)
	if err != nil {
		return nil, fmt.Errorf("app %q: %w", fn.Name, err)
	}
	// The app lease is transferred to the returned Prepared on success;
	// until then every failure path releases it so a failed Prepare never pins
	// the image.
	leaseTransferred := false
	defer func() {
		if !leaseTransferred {
			funcLease.Release()
		}
	}()
	prepared.lease = funcLease

	var depLease *ImageLease
	// depProtection is the cross-process SHARED use lease for depRef. It is what
	// keeps the dependency layer from being garbage-collected by another manager
	// or another Relay process while this preparation probes, builds, and then
	// consumes it via FROM; the local depLease above only protects this Manager's
	// own view. It is admitted on the build path (the reuse path never touches the
	// dependency) and released on every path, including explicitly before the
	// failed-build dependency GC.
	var depProtection DependencyImageLease
	// releaseDep releases the dependency image lease (if admitted). The dependency
	// snapshot root is released by the deferred depSnap.release above. It is
	// deferred so the lease is dropped on success, failure, and cancellation.
	releaseDep := func() {
		if depLease != nil {
			depLease.Release()
			depLease = nil
		}
	}
	// releaseDepProtection drops the cross-process shared protection. It is
	// idempotent (a released lease ignores a second Release), so the deferred call
	// and the explicit failed-build call cannot double-release. A release failure
	// is logged, not returned: it can only leave the layer pinned (fail-safe)
	// until the coordination session ends, and it must never replace the
	// preparation outcome the caller needs.
	releaseDepProtection := func() {
		if depProtection != nil {
			if err := depProtection.Release(); err != nil {
				m.log.Debug("App: dependency image protection release failed",
					"app", fn.Name, "dep_image", depRef, "error", err)
			}
			depProtection = nil
		}
	}
	// The dependency lease is held from its admission below through the ACTUAL
	// dependency build (ensureDependencyImage, when the layer is absent) and the
	// app image build that consumes the layer via FROM, so dependency GC
	// cannot remove the layer between its existence probe and its consumption.
	// The lease therefore spans the whole dependency use in Prepare, not merely
	// the probe. See TestPrepareDependencyLeaseSpansBuildVsGC.
	defer releaseDep()
	defer releaseDepProtection()
	if depRef != "" {
		// Admit the dependency layer BEFORE its own reuse/existence probe, the
		// dependency image build, and the app image build below, so
		// dependency GC's retirement gate cannot remove the layer between the
		// probe and the FROM consumption.
		depLease, err = m.AcquireImageLease(depRef)
		if err != nil {
			return nil, fmt.Errorf("app %q: dependency %s: %w", fn.Name, depRef, err)
		}
	}

	// Reuse an existing local image when present. The fingerprinted reference is
	// the identity: an image carrying this exact tag was necessarily built from
	// identical source (the tag embeds the fingerprint prefix), so no content
	// comparison is needed. The inspect duration is logged at Debug on BOTH
	// outcomes below, so the reuse-probe cost (up to two daemon round trips) is
	// visible during startup triage whether the app reuses or builds,
	// without a benchmark and without a line per content file.
	reuseStart := time.Now()
	if m.imageExists(ctx, image) && m.bootstrapLabelMatches(ctx, image, bootstrapLabelHash) {
		m.log.Debug(
			"App: image exists; reusing",
			"app", fn.Name,
			"image", image,
			"inspect_duration", time.Since(reuseStart),
		)
		// Reuse during a real preparation is a deployment transition, so it is
		// visible at Info with the image and the desired identity it serves. The
		// periodic no-op reconciliation never reaches Prepare, so unchanged
		// ticks stay quiet.
		reuseAttrs := []any{
			"app", fn.Name,
			"image", image,
			"fingerprint", fp,
			"outcome", "reused",
		}
		if depRef != "" {
			reuseAttrs = append(reuseAttrs, "dependency", depRef)
		}
		m.log.Info("App: image reused", reuseAttrs...)
		// The image may be reused from an earlier process or an earlier build.
		// Validate its immutable execution writable targets NOW, while the
		// preparation context (not a handler invocation deadline) is active, so
		// the first warm-container create never streams the image archive. The
		// validation is cached by exact image ID and [/tmp] for that create.
		if err := m.validatePreparedExecutionImage(ctx, fn.Name, image); err != nil {
			return nil, err
		}
		// The prepare succeeded (the image is present and current). Plain Prepare
		// callers activate it immediately; publication-aware callers activate only
		// after the generation is accepted.
		if activate {
			m.activatePrepared(prepared)
		}
		leaseTransferred = true
		return prepared, nil
	}
	// The reuse probe missed: the tag is absent locally or its bootstrap label is
	// stale, so Prepare will (re)build. Log the miss with the SAME inspection
	// timing shape as the hit so both branches make the daemon probe cost
	// observable during startup triage; the following build has its own
	// duration/result logging.
	m.log.Debug(
		"App: image absent or stale; building",
		"app", fn.Name,
		"image", image,
		"inspect_duration", time.Since(reuseStart),
	)

	// When the app declares a dependency layer, ensure the dependency image
	// exists first and build the app image FROM it. The dependency image is
	// content-addressed (no app name): it is shared across every app
	// and every version with identical (runtime + arch + manifest + install), so
	// a changed requirements.txt yields a NEW tag and an unchanged one reuses the
	// existing layer with no rebuild (even when the app's source changed).
	if !planResult.Deps.IsZero() {
		// Take the cross-process shared use protection BEFORE the dependency
		// probe/build. It is held through the app-image build below, so no GC pass
		// in any process can untag the layer between its probe and its FROM
		// consumption. It is deliberately acquired only on this build path: a
		// reused app image never consumes the dependency, so it needs no
		// cross-process protection.
		depProtection, err = m.acquireDependencyImageUse(ctx, depRef)
		if err != nil {
			return nil, fmt.Errorf("app %q: dependency %s: %w", fn.Name, depRef, err)
		}
		depRef, err = m.ensureDependencyImage(
			ctx, fn, buildSpec, planResult.Deps, depSnap, depFingerprint, depRef,
			runtimeSelection,
		)
		if err != nil {
			return nil, fmt.Errorf("app %q: %w", fn.Name, err)
		}
		// The app image inherits every layer of the dependency image, so
		// its Dockerfile's FROM is the dependency reference rather than the raw
		// base image. User dependency installs live in Deps; managed
		// BuildPlan.Install steps (e.g. OTel, zuvloop, esbuild) still run in the
		// app image, along with UserSetup/User/Env/Entrypoint, on top of the
		// dependency layer. The dependency image no longer carries uv/pnpm:
		// the app image mounts the same app-independent toolchain stage for its
		// own tool-using RUN steps.
		planResult.BaseImage = depRef
	}

	// The build runs on an independent, lifecycle-rooted buildTimeout context,
	// NOT on the caller's ctx. In production the reconciler and the startup
	// preparation both pass the worker LIFECYCLE context (Prepare is a seam
	// embedders and tests may also call), so a slow image build must not depend
	// on the caller's deadline being long, while still being cancelled at Relay
	// shutdown via the manager lifecycle. The reuse probes above deliberately
	// keep using the caller's ctx — they are quick and must honor its
	// cancellation.
	//
	// runImageBuild acquires a build slot, fires notifyAppBuild only at the
	// point a build is actually issued, and opens the runtime.build span. A
	// reused image never flashes building or occupies a slot.
	// The managed-image relay.fingerprint label. For a baked-source image it is
	// the source fingerprint the tag embeds. For a HOT_RELOAD image it is
	// deliberately EMPTY: the image is source-independent, and Execute derives
	// the warm generation identity from Prepared.Fingerprint (the live source
	// fingerprint) by falling back to it when no label is present. Stamping the
	// build-time fingerprint would freeze the generation identity at build time
	// and a later source-only change would not recycle the warm containers.
	//
	// The label is stamped as an explicit EMPTY string rather than omitted: a
	// source-mounted app image is built FROM a dependency image, and Docker
	// INHERITS labels through FROM, so an omitted label would surface the
	// dependency image's own relay.fingerprint (the constant dependency
	// fingerprint) and freeze the warm generation. The empty value CLEARS the
	// inherited label, so inspection yields "" and the Prepared fingerprint is
	// used.
	appLabels := appImageLabels(fn.Name, fp, depRef, bootstrapLabelHash)
	provenanceFor(spec, runtimeSelection).apply(appLabels)
	if mountSource {
		appLabels[labelFingerprint] = ""
	}
	// Re-prove the cross-process dependency protection immediately before the
	// build that consumes the layer via FROM. A lease lost while the dependency
	// was being ensured (a dropped database session) means another process may
	// have been able to remove the layer, so the build must not proceed.
	if err := verifyDependencyImageUse(ctx, depProtection, depRef); err != nil {
		return nil, fmt.Errorf("app %q: %w", fn.Name, err)
	}
	buildElapsed, buildErr := m.runImageBuild(
		ctx, fn.Name, image, func(buildCtx context.Context, sessionID string,
		) error {
			return buildImage(
				buildCtx, m.cli, fn.Name, planResult, image, appLabels,
				sourceSnapshot, m.metrics, !mountSource, sessionID,
			)
		}, fp)
	if buildErr != nil {
		elapsed := buildElapsed
		m.metrics.ObserveDurationLabels(metrics.MetricAppBuild, []metrics.Label{
			{Name: "app", Value: fn.Name},
		}, elapsed)
		m.metrics.IncLabels(metrics.MetricAppBuildFailures, []metrics.Label{
			{Name: "app", Value: fn.Name},
		})
		// The issued build's outcome is logged by runImageBuild at the exact
		// build boundary. This preparation does not repeat it as a second
		// failure summary: the error is returned and the deployment owner
		// reports the terminal failure once.
		// The app image build failed AFTER this preparation admitted (and
		// possibly built) its dependency layer. Release the cross-process shared
		// protection and this Manager's local dependency lease FIRST, then run the
		// lifecycle-driven dependency GC: while either is held the layer is
		// deliberately unremovable, so releasing first is what lets the GC observe
		// a layer THIS failed preparation uniquely consumed as unreferenced and
		// prune it. Releasing the shared protection before GC is also what keeps
		// this call from deadlocking against its own protection: GC takes the
		// exclusive view, which cannot be granted while this session still holds
		// the shared one. Another concurrent preparation holding its OWN protection
		// on the same content-addressed layer still keeps it (the GC's exclusive
		// acquisition is refused and the candidate is skipped), and any app image
		// that still references the layer keeps it too (the authoritative
		// label-derived referenced set). The call is best-effort: a cleanup error
		// must NEVER replace the build error the caller needs to classify and
		// report, and a layer skipped here is retried at the next natural lifecycle
		// point. Only a preparation that actually consumed a dependency layer runs
		// it: a dependency-less app has nothing this failure could orphan.
		releaseDepProtection()
		releaseDep()
		if depRef != "" {
			if _, cerr := m.CleanupUnusedDependencies(ctx); cerr != nil {
				m.log.Debug(
					"App: dependency image cleanup after failed build left layers for a later pass",
					"app", fn.Name,
					"dep_image", depRef,
					"error", cerr,
				)
			}
		}
		return nil, buildErr
	}
	// The build consumed the protected layer via FROM. Re-prove the protection
	// AFTER it: if the coordination session lost the lease while the build ran,
	// this generation was built while another process was free to remove the
	// layer, so it must not be published. Fail closed and let the reconciler
	// retry; the content-addressed image is reused by the retry when it is still
	// valid. The deferred release still runs on this path.
	if err := verifyDependencyImageUse(ctx, depProtection, depRef); err != nil {
		return nil, fmt.Errorf("app %q: %w", fn.Name, err)
	}
	elapsed := buildElapsed
	m.metrics.ObserveDurationLabels(metrics.MetricAppBuild,
		[]metrics.Label{{Name: "app", Value: fn.Name}}, elapsed)
	// The build's completion is logged by runImageBuild; this preparation
	// continues with the dependency-protection re-proof and then returns the
	// accepted handle. The deployment owner records the published/ready
	// transitions.
	//
	// Validate the freshly built execution image's immutable writable targets
	// here, while the preparation context (not a handler invocation deadline) is
	// active. The image lease is still held, so validation and the later create
	// cannot be separated by a retirement. The Manager cache is seeded by exact
	// image ID and [/tmp], so warm-container creates only do a cache lookup.
	if err := m.validatePreparedExecutionImage(ctx, fn.Name, image); err != nil {
		return nil, err
	}
	// The build succeeded. Plain Prepare callers activate the exact image now;
	// publication-aware callers do so only after acceptance, so a generation
	// rejected by the selection fence never touches the live warm pool.
	if activate {
		m.activatePrepared(prepared)
	}
	leaseTransferred = true
	prepared.Dependency = depRef
	return prepared, nil
}

// validatePreparedExecutionImage validates, once per preparation, the image
// policy an execution container will depend on: no uncovered image-declared
// VOLUME and an existing, non-symlink /tmp rootfs directory. It resolves the
// reference to its immutable content ID and seeds the Manager-scoped target
// cache for exactly that ID and [/tmp]. The preparation context is used
// deliberately: this scan must not run on a handler invocation deadline (the
// default is 6s, while an image archive scan can take longer). Service-only
// images and external service images keep their own StartService validation.
func (m *Manager) validatePreparedExecutionImage(
	ctx context.Context,
	appName, image string,
) error {
	if _, err := m.validateExecutionImage(ctx, image); err != nil {
		return fmt.Errorf("app %q: validate execution image: %w", appName, err)
	}
	return nil
}

// activatePrepared applies a prepared generation's warm-container side effects:
// it clears any removal mark for the exact image, propagates the reconciled
// concurrency and resource limits, and publishes (or clears) the live source
// mount. It runs only for an ACCEPTED generation — plain Prepare (direct
// callers), the worker's startup publication, and PublishPrepared after its
// authoritative selection check. It is idempotent and safe to call more than
// once for the same handle.
func (m *Manager) activatePrepared(prepared *Prepared) {
	if m == nil || prepared == nil {
		return
	}
	m.containers.setAppManagedConfig(prepared.Name, prepared.otelConfig)
	m.containers.activateApp(prepared.Name, prepared.Image)
	m.containers.setAppConcurrency(prepared.Name, prepared.Concurrency)
	m.containers.setAppResources(prepared.Name, prepared.resources)
	if prepared.sourceMount != nil {
		m.setSourceMount(prepared.Name, *prepared.sourceMount)
		return
	}
	m.clearSourceMount(prepared.Name)
}

// ActivatePrepared publishes a prepared generation's warm-container state. It is
// the explicit activation step for an embedding caller that uses the
// publication-aware PrepareWithFingerprintAndSelection but manages its own
// registry publication; the worker uses PublishPrepared for both startup and live
// reconciliation, which activates only after the fenced registry swap. It is
// nil-safe and idempotent.
func (m *Manager) ActivatePrepared(prepared *Prepared) {
	m.activatePrepared(prepared)
}

// zuvloopImageFingerprint derives the baked-source app image identity for a
// Python invocation image built with PYTHON_ZUVLOOP. The standard mode keeps
// ImageRef(name, sourceFingerprint); only the enabled invocation image needs a
// distinct tag, because its bootstrap and managed install differ from the
// standard-asyncio image and two workers with different settings can share one
// Docker daemon. Hashing the FULL source fingerprint with a fixed discriminator
// happens before ImageRef's 16-character truncation, so the mode distinction
// survives the short tag. It is deterministic: the same source and mode always
// produce the same reference, while enabling or disabling the setting produces
// two immutable tags instead of one reference retagged back and forth.
func zuvloopImageFingerprint(sourceFingerprint string) string {
	h := sha256.New()
	_, _ = h.Write([]byte("relay-python-zuvloop"))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(sourceFingerprint))
	return hex.EncodeToString(h.Sum(nil))
}

// templateHandlers returns the app's handler MODULE parts (the portion of
// each `module.function` handler before the LAST dot), collected from the
// template's event rules and cron schedules, sorted and deduped. Only the module
// part is needed: it identifies the source file the engine must resolve (and, for
// the Node engine, transpile when it is TypeScript). A nil template, a malformed
// handler without a dot, and an empty module are skipped: template validation
// already rejects them on the parse path, and this keeps Prepare total for
// hand-built templates used by tests and direct callers.
func templateHandlers(fn app.App) []string {
	if fn.Template == nil {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	add := func(handler string) {
		idx := strings.LastIndex(handler, ".")
		if idx <= 0 {
			return
		}
		module := handler[:idx]
		if module == "" || seen[module] {
			return
		}
		seen[module] = true
		out = append(out, module)
	}
	for _, ev := range fn.Template.Events {
		add(ev.Handler)
	}
	for _, s := range fn.Template.Schedules {
		add(s.Handler)
	}
	sort.Strings(out)
	return out
}

// resolveConcurrency returns the app's resolved per-app concurrency
// for the warm container pool. It reads the template's parsed value, defaulting
// a zero value (an app built without parsing, or a nil template) to
// app.DefaultConcurrency — the same fallback the runner applies to its
// per-app semaphore, so the pool's bound and the runner's bound agree.
func resolveConcurrency(fn app.App) int {
	if fn.Template == nil || fn.Template.Concurrency < 1 {
		return app.DefaultConcurrency
	}
	return fn.Template.Concurrency
}

// effectiveConcurrency returns the app's EFFECTIVE per-app
// concurrency for the warm container pool: the template's resolved concurrency
// clipped to the worker-global MAX_CONCURRENT_INVOCATIONS. When the template asks for more
// than the global cap (e.g. concurrency 15 with MAX_CONCURRENT_INVOCATIONS=8), the pool
// warms, reports, and admits only the cap's worth — the effective intersection
// of the two limits the README documents, matching the runner's clipped
// per-app semaphore.
func (m *Manager) effectiveConcurrency(fn app.App) int {
	return m.clipConcurrency(resolveConcurrency(fn))
}

// clipConcurrency clips an already-resolved per-app concurrency to the
// worker-global MAX_CONCURRENT_INVOCATIONS. A value below 1 is treated as
// app.DefaultConcurrency first, and a zero Manager.maxConcurrentInvocations (a
// Manager constructed directly by tests) is treated as DefaultMaxConcurrentInvocations,
// never "uncapped". It is the single clipping rule applied by Prepare and
// Execute, so a hand-built Prepared (direct/integration callers) can never
// warm a pool larger than the worker-global cap.
func (m *Manager) clipConcurrency(n int) int {
	if n < 1 {
		n = app.DefaultConcurrency
	}
	limit := m.maxConcurrentInvocations
	if limit < 1 {
		limit = DefaultMaxConcurrentInvocations
	}
	if n > limit {
		return limit
	}
	return n
}

// dependencyFingerprint computes a dependency layer's content address from the
// snapshot Prepare captured, using the injected seam when set (tests) and the
// production dependencyFingerprintFrom otherwise. Prepare calls it exactly once
// per dependency-bearing prepare. selection is the one immutable runtime pin
// captured for this preparation; the production path hashes it into the digest,
// and the test seam's result is folded with the same identity so a pinned
// dependency layer still gets a distinct content address.
func (m *Manager) dependencyFingerprint(
	arch, platform string, spec plan.Spec, deps plan.Deps, snap dependencySnapshot,
	selection imageSelection,
) (string, error) {
	if m.depFingerprint != nil {
		fingerprint, err := m.depFingerprint(arch, platform, spec, deps, snap)
		if err != nil {
			return "", err
		}
		return foldDependencySelection(fingerprint, selection), nil
	}
	return dependencyFingerprintFrom(arch, platform, spec, deps, snap, selection)
}

// ensureDependencyImage builds the dependency image for the app's
// dependency manifest set, returning the dependency image reference. It is a
// no-op (returns the existing reference) when the dependency image is already
// present locally — the content address makes existence the correctness test,
// since the tag embeds the fingerprint over every relevant input. If the
// dependency build fails, Prepare fails: there is no fallback to the old
// single-stage build, because the app image's Dockerfile inherits its
// dependency layers via FROM and cannot be built without them.
//
// depFingerprint is the content address the caller already computed from snap;
// it names the tag and is stamped as the image's label. depRef is the reference
// derived from it (so a build failure is attributable, and the caller has it in
// hand even for the reuse case). Both are passed in so this method never
// rehashes the snapshot: the tag, the label, and the staged bytes all come from
// the ONE immutable read.
func (m *Manager) ensureDependencyImage(
	ctx context.Context,
	fn app.App,
	spec plan.Spec,
	deps plan.Deps,
	snap dependencySnapshot,
	depFingerprint string,
	depRef string,
	selections ...imageSelection,
) (string, error) {
	if depRef == "" {
		depRef = depImageRef(depFingerprint)
	}
	var provenance imageProvenance
	if len(selections) > 0 {
		provenance = provenanceFor(spec, selections[0])
	}
	// The inspect duration is logged at Debug on BOTH outcomes below, mirroring
	// Prepare's app-image reuse probe, so the dependency probe's daemon
	// round trip is visible during startup triage whether the layer is reused
	// or built — without a line per staged manifest.
	depReuseStart := time.Now()
	if m.imageExists(ctx, depRef) {
		m.log.Debug(
			"Dependency image exists; reusing",
			"dep_image", depRef,
			"inspect_duration", time.Since(depReuseStart),
		)
		m.logReusedDependency(fn.Name, depRef, depFingerprint)
		return depRef, nil
	}

	// Content-addressed dependency layers are shared by every app that declares
	// the same manifest inputs. Concurrent preparations therefore claim at most
	// ONE build per reference: the first caller builds, the rest wait for its
	// outcome instead of issuing the same expensive install again. A waiter
	// holds no build permit while it waits.
	err := m.buildDependencyOnce(ctx, depRef, func() error {
		// The layer may have appeared while this preparation resolved its own
		// inputs and claimed the build. Re-probe before spending a slot.
		reprobeStart := time.Now()
		if m.imageExists(ctx, depRef) {
			m.log.Debug(
				"Dependency image exists; reusing",
				"dep_image", depRef,
				"inspect_duration", time.Since(reprobeStart),
			)
			m.logReusedDependency(fn.Name, depRef, depFingerprint)
			return nil
		}
		m.log.Debug(
			"Dependency image absent; building",
			"dep_image", depRef,
			"inspect_duration", time.Since(reprobeStart),
		)

		elapsed, buildErr := m.runImageBuild(ctx, fn.Name, depRef, func(
			buildCtx context.Context, sessionID string,
		) error {
			// As in Prepare's app-image build, the dependency build uses an
			// independent lifecycle-rooted buildTimeout context rather than the
			// caller's ctx, so a slow install step is never cut off by a short
			// reconcile budget while still being cancelled at Relay shutdown.
			return buildDependencyImage(
				buildCtx, m.cli, spec, deps, snap, depRef, depFingerprint,
				arch, m.metrics, sessionID, provenance,
			)
		}, depFingerprint)
		if buildErr != nil {
			// Dependency-image build failures count as app build failures so the
			// existing failure metric/label surface stays the single
			// observability contract for "this app could not be prepared".
			// runImageBuild logs the failed build once at the build boundary;
			// the error is returned to every waiter and reported once per app
			// by the deployment owner.
			m.metrics.IncLabels(metrics.MetricAppBuildFailures, []metrics.Label{
				{Name: "app", Value: fn.Name},
			})
			return buildErr
		}
		m.metrics.ObserveDurationLabels(metrics.MetricAppBuild,
			[]metrics.Label{{Name: "app", Value: fn.Name}}, elapsed)
		return nil
	})
	if err != nil {
		return "", err
	}
	return depRef, nil
}

// dependencyBuild is one in-flight dependency-image build that concurrent
// preparations with the same content-addressed reference may wait on.
type dependencyBuild struct {
	done chan struct{}
	// err is written before done is closed and read only after receiving from
	// done, so the channel close provides the happens-before edge.
	err error
}

// buildDependencyOnce runs build for depRef unless an identical build is
// already in flight, in which case it waits for that build's outcome instead.
// It is the per-Manager deduplication point for shared dependency layers: a
// parallel startup or live reconcile can resolve the same layer from several
// apps at once, but the expensive install runs at most once per in-flight
// generation.
//
// Waiting is cancellable by the caller's ctx without cancelling the leader's
// build. If the leader was cancelled while waiting for a build slot, its build
// never started (errBuildSlotWait); a caller whose own context is still live
// then retries as the new leader rather than inheriting an unrelated
// cancellation. A genuine build failure — including an actual build cut off by
// the manager lifecycle or the build timeout — is returned to every waiter and
// is never retried here.
func (m *Manager) buildDependencyOnce(
	ctx context.Context, depRef string, build func() error,
) error {
	for {
		m.depBuildMu.Lock()
		if m.depBuilds == nil {
			m.depBuilds = make(map[string]*dependencyBuild)
		}
		if inflight, ok := m.depBuilds[depRef]; ok {
			m.depBuildMu.Unlock()
			// The leader owns the build-boundary and progress lines; a waiter
			// only records that it is sharing that in-flight layer, so a
			// deduplicated build is not mistaken for a stalled preparation.
			m.log.Debug("Dependency build already in flight; waiting",
				"dep_image", depRef)
			// Test-only seam: fires exactly when this caller JOINED the
			// in-flight build rather than claiming it, before it blocks on the
			// leader's outcome. Nil in production, never called then.
			if m.afterDependencyJoin != nil {
				m.afterDependencyJoin(depRef)
			}
			select {
			case <-inflight.done:
				if inflight.err == nil {
					return nil
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if errors.Is(inflight.err, errBuildSlotWait) {
					continue
				}
				return inflight.err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		inflight := &dependencyBuild{done: make(chan struct{})}
		m.depBuilds[depRef] = inflight
		m.depBuildMu.Unlock()

		err := build()

		m.depBuildMu.Lock()
		delete(m.depBuilds, depRef)
		inflight.err = err
		close(inflight.done)
		m.depBuildMu.Unlock()
		return err
	}
}

// Bounded progress for an ACTIVE managed image build. The cadence is time
// based on purpose: Docker's build output can be silent for minutes during a
// single install step, and deriving progress from the stream would tie
// operator-visible logging to daemon message shape. One timer and one goroutine
// per active build report at a bounded RATE for as long as the build runs, so a
// long install stays observable without turning the log into a second progress
// stream.
const (
	defaultBuildProgressInitialDelay = 30 * time.Second
	defaultBuildProgressInterval     = 60 * time.Second
)

// buildProgressCadence returns the effective progress timing for this Manager.
// The Manager-scoped values exist only as test seams, so a zero value always
// falls back to the production cadence instead of disabling progress.
func (m *Manager) buildProgressCadence() (initialDelay, interval time.Duration) {
	initialDelay = m.buildProgressInitialDelay
	if initialDelay <= 0 {
		initialDelay = defaultBuildProgressInitialDelay
	}
	interval = m.buildProgressInterval
	if interval <= 0 {
		interval = defaultBuildProgressInterval
	}
	return initialDelay, interval
}

// imageBuildLog identifies one issued managed image build for its lifecycle
// lines. kind distinguishes an app image from a shared dependency layer;
// dependency images are identified by their repository prefix, so the
// classification needs no extra state. fingerprint is the desired content
// identity of the artifact this build produces — the app source fingerprint for
// an app image and the dependency layer's content address for a dependency
// image — and is empty only for a call that has no identity to report.
type imageBuildLog struct {
	app         string
	image       string
	kind        string
	fingerprint string
}

// attrs returns the correlation attributes shared by this build's lifecycle and
// progress lines. It carries no fencing token or other generation authority.
func (b imageBuildLog) attrs() []any {
	attrs := []any{
		"app", b.app,
		"image", b.image,
		"kind", b.kind,
	}
	if b.fingerprint != "" {
		attrs = append(attrs, "fingerprint", b.fingerprint)
	}
	return attrs
}

// buildKind classifies a managed image reference as an app or dependency build.
func buildKind(image string) string {
	if isDepRepo(image) {
		return "dependency"
	}
	return "app"
}

// logReusedDependency records that a real preparation reused an existing
// content-addressed dependency layer instead of building it. Reuse means an
// app is being prepared without a dependency rebuild, which is deployment-visible
// at Info; the probe timing stays on the adjacent Debug line.
func (m *Manager) logReusedDependency(appName, depRef, depFingerprint string) {
	m.log.Info("Dependency image reused",
		"app", appName,
		"dep_image", depRef,
		"fingerprint", depFingerprint,
		"outcome", "reused",
	)
}

// startBuildProgress starts the progress reporter for one active build and
// returns an idempotent stop that joins it before returning. The reporter is
// rooted in the build context, so build timeout or manager shutdown ends it even
// if the caller forgets to stop. It never reads the Docker output stream. The
// cadence comes from the Manager (production default unless a test overrides
// it); the RATE is bounded, not the number of reports, because the build context
// already bounds the build's lifetime.
func (m *Manager) startBuildProgress(
	ctx context.Context,
	build imageBuildLog,
	start time.Time,
) func() {
	if m.log == nil {
		return func() {}
	}
	initialDelay, interval := m.buildProgressCadence()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTimer(initialDelay)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-timer.C:
				m.log.Info("Build: progress",
					append(build.attrs(), "elapsed", time.Since(start))...)
			}
			timer.Reset(interval)
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(stop)
			<-done
		})
	}
}

// runImageBuild executes one dependency-image or app-image build under the
// Manager's shared MAX_CONCURRENT_BUILDS limiter and the lifecycle-bounded
// build context. The permit is acquired only for the build itself, so source
// selection/snapshot, dependency snapshots, and reuse probes never occupy a
// slot. notifyAppBuild and the runtime.build span fire only once the slot is
// held and a build is actually issued; a reused image does neither. The
// returned duration measures the issued build (including the BuildKit session
// handshake), excluding any wait for a slot.
//
// An optional desired fingerprint identifies the content the build was issued
// for; preparation always supplies it, while a direct caller that holds only a
// reference (in-package and integration tests) omits it and the lifecycle lines
// then carry no fingerprint. It is never a fencing token or other authority.
//
// The started/progress/completed lines are emitted here because this is the one
// boundary every app and dependency build crosses after acquiring a permit. The
// progress reporter is stopped before the outcome line, so a build never reports
// progress after its outcome. Failures are classified by cause: a timeout is
// distinct from an ordinary build failure, and a lifecycle cancellation is a
// shutdown transition rather than a failure to act on.
//
// A BuildKit session is attached for exactly the life of the build: the
// Engine API build path needs it to resolve base-image metadata (see
// buildSession). It is started after the permit so waiting for a slot never
// holds a hijacked daemon connection, and closed before the permit is released
// so the next build starts with a fresh session.
func (m *Manager) runImageBuild(
	ctx context.Context,
	appName string,
	image string,
	build func(context.Context, string) error,
	fingerprint ...string,
) (time.Duration, error) {
	buildLog := imageBuildLog{
		app:   appName,
		image: image,
		kind:  buildKind(image),
	}
	if len(fingerprint) > 0 {
		buildLog.fingerprint = fingerprint[0]
	}
	limit := m.buildLimiterFor()
	if err := limit.acquire(ctx); err != nil {
		return 0, fmt.Errorf("app %q: %w: %w", buildLog.app, errBuildSlotWait, err)
	}
	defer limit.release()
	if m.afterBuildPermit != nil {
		// Test-only seam: fires immediately after the permit is acquired and
		// before the build runs, so a test can hold a build inside the bounded
		// section without sleeps. Nil in production.
		m.afterBuildPermit()
	}

	start := time.Now()
	notifyAppBuild(ctx)
	buildCtx, buildCancel := m.buildContext()
	defer buildCancel()
	_, buildSpan := startRuntimeSpan(ctx, "runtime.build", buildLog.app, buildLog.image)
	m.log.Info("Build: started", buildLog.attrs()...)
	stopProgress := m.startBuildProgress(buildCtx, buildLog, start)
	defer stopProgress()
	err := m.buildWithSession(buildCtx, buildLog.app, build)
	stopProgress()
	elapsed := time.Since(start)
	if err != nil {
		buildSpan.RecordError(err)
		buildSpan.SetStatus(codes.Error, err.Error())
		switch {
		case errors.Is(err, context.Canceled):
			// Relay shutdown cancels the lifecycle-rooted build context. That
			// is an expected transition, not a build failure, so it does not
			// raise a warning the operator would have to triage.
			m.log.Debug("Build: cancelled",
				append(buildLog.attrs(),
					"duration", elapsed,
					"outcome", "cancelled")...)
		case errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(buildCtx.Err(), context.DeadlineExceeded):
			// The bounded build context expired: the build did not fail on its
			// own, it ran out of time. The distinct outcome lets an operator
			// tell a slow install from a broken one.
			m.log.Warn("Build: timed out",
				append(buildLog.attrs(),
					"duration", elapsed,
					"timeout", buildTimeout,
					"outcome", "timeout")...)
		default:
			// The error is returned to the deployment owner, which reports the
			// terminal failure once with its full context. This line records
			// the build outcome itself without duplicating that Error-level
			// summary.
			m.log.Warn("Build: failed",
				append(buildLog.attrs(),
					"duration", elapsed,
					"outcome", "failed")...)
		}
	} else {
		m.log.Info("Build: completed",
			append(buildLog.attrs(),
				"duration", elapsed,
				"outcome", "success")...)
	}
	buildSpan.End()
	return elapsed, err
}

// buildWithSession attaches the BuildKit session one build requires and passes
// its ID to build. A directly constructed Manager (in-package tests) has no
// session hook and builds without one, because its scripted daemon cannot
// perform the /session hijack; NewManager always sets connectBuildSession.
func (m *Manager) buildWithSession(
	ctx context.Context, appName string, build func(context.Context, string) error,
) error {
	if m.startBuildSessionFn == nil {
		return build(ctx, "")
	}
	sess, err := m.startBuildSessionFn(ctx, m.cli)
	if err != nil {
		return fmt.Errorf("app %q: docker build session: %w", appName, err)
	}
	if sess == nil {
		return build(ctx, "")
	}
	defer func() { _ = sess.Close() }()
	return build(ctx, sess.ID())
}
