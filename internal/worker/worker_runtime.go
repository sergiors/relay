package worker

import (
	"context"
	"log/slog"

	"relay/internal/config"
	"relay/internal/observability/metrics"
	"relay/internal/runtime"
	"relay/internal/state"
)

// openRuntimeManager constructs the Docker runtime manager and registers its
// context-aware cleanup immediately on a successful open. It is the
// preflight's OpenManager step: the manager is opened with deferred maintenance
// so no manager background loop runs before the control network and NETWORKS are
// ready, and its cleanup step is registered BEFORE runExternalPreflight returns
// so a later preflight failure still converges through the deferred shutdown.
//
// st is the REQUIRED state handle opened earlier in Run. The manager's
// cross-process dependency-image coordination is built on it: dependency layers
// live on the Docker daemon, which may be shared by several Relay processes, so
// the only authority that can make a layer unremovable across them is the
// database they share. A nil handle leaves the manager uncoordinated (a build
// that consumes a dependency image and GC fail closed); Run always passes the
// opened handle.
//
// lifecycle is the worker's context, not the preflight step's span context:
// builds and the startup ping must follow caller cancellation, while the
// startup span is used only for the preflight's phase span.
func openRuntimeManager(
	lifecycle context.Context,
	logger *slog.Logger,
	metricsInstance *metrics.Registry,
	cfg config.Config,
	st *state.State,
	runtimeSelections []state.RuntimeImageSelection,
	shutdown *shutdownRegistry,
) (*runtime.Manager, error) {
	manager, err := runtime.NewManager(
		logger,
		metricsInstance,
		cfg.NodeID,
		runtime.WithWarmContainerIdleTimeout(cfg.WarmContainerIdleTimeout),
		// RUNTIME_SHUTDOWN_GRACE_PERIOD is the cleanup opportunity offered to an
		// idle execution bootstrap during Manager shutdown. The shutdown step's
		// own cap is derived below, so this window is not halved by the step.
		runtime.WithShutdownGrace(cfg.RuntimeShutdownGrace),
		// The SAME MAX_CONCURRENT_INVOCATIONS the runner's global semaphore uses:
		// the runtime clips each app's effective per-app
		// concurrency to it, so a template asking for more than the
		// worker-global cap (e.g. 15 with MAX_CONCURRENT_INVOCATIONS=8) warms,
		// reports, and admits only the cap's worth. It is startup
		// configuration; a global change requires a worker restart.
		runtime.WithMaxConcurrentInvocations(cfg.MaxConcurrentInvocations),
		// The per-worker cap (MAX_CONCURRENT_BUILDS) on dependency and app
		// image builds running concurrently. It is held only while a build
		// actually runs, so non-build preparation (source
		// selection/snapshot, dependency snapshot, reuse probes) does not
		// consume a slot. The same Manager limiter bounds both startup and
		// live reconcile preparations, independent of invocation concurrency
		// and of the local event buffer. It is startup configuration; a
		// change requires a worker restart.
		runtime.WithMaxConcurrentBuilds(cfg.MaxConcurrentBuilds),
		// The worker-global hard bound (MAX_WARM_CONTAINERS) on warm
		// EXECUTION containers this worker keeps across all apps. It
		// bounds the pooled execution-container population (idle + busy),
		// independent of invocation concurrency; persistent service
		// containers are outside it. It is startup configuration; a
		// change requires a worker restart.
		runtime.WithMaxWarmContainers(cfg.MaxWarmContainers),
		// The OPTIONAL worker-global Docker networks (NETWORKS) every
		// execution container joins for application connectivity, in
		// addition to the internally owned control network. They are
		// verified by a later preflight step before any app is prepared
		// or any container created. Empty NETWORKS is valid.
		runtime.WithNetworks(cfg.Networks),
		// HOT_RELOAD: bind-mount the live app source read-only for a
		// runtime whose dependency layout permits it (Python and Node),
		// instead of baking it into the image, so a source-only edit
		// takes effect without rebuilding. It is the public trigger for
		// the runtime's internal source-mount mechanism. Startup
		// configuration; a change requires a worker restart.
		runtime.WithSourceMount(cfg.HotReload),
		// PYTHON_ZUVLOOP: run Python event and schedule handler
		// invocations on the zuvloop event loop instead of the standard
		// asyncio loop, installing the pinned package into the app image
		// through the managed uv path. It is Python-only and applies only
		// to an app with event/schedule handlers; managed services and
		// service-only images keep their existing startup and loop. Startup
		// configuration; a change requires a worker restart.
		runtime.WithPythonZuvloop(cfg.PythonZuvloop),
		// The worker-level zuvloop slow-callback baseline. It is written into
		// the Config.Env of execution containers for an eligible Python handler
		// image (PYTHON_ZUVLOOP applies to an app with event/schedule handlers),
		// never into services or non-zuvloop images. An app overrides either
		// value per invocation through the request frame; startup configuration.
		runtime.WithPythonZuvloopSlowCallback(
			cfg.PythonZuvloopSlowCallbackDuration,
			cfg.PythonZuvloopSlowCallbackCPU,
		),
		// Runtime base-image pin snapshot read from PostgreSQL after the state
		// handle opened. The Manager validates each pin against the runtime
		// registry and rejects a malformed or mismatched selection for a known
		// runtime. A missing selection means the runtime is unpinned and keeps its
		// historical configured-tag behavior.
		runtime.WithRuntimeImageSelections(toRuntimeImageSelections(runtimeSelections)),
		// The shared authoritative selection source. The reconciler refreshes the
		// complete snapshot from it once per periodic pass, and live publication
		// revalidates the captured selection under the same per-runtime advisory
		// lock every selection CAS write takes. A read/validation failure keeps the
		// last-known-good snapshot.
		runtime.WithRuntimeImageSelectionStore(newStateRuntimeImageSelectionStore(st)),
		// Root Dockerfile builds in the WORKER LIFECYCLE (lifecycle), not the
		// startup-span context: they get an independent 10m bound
		// (runtime.buildTimeout) but are still cancelled when Relay shuts
		// down. Builds must NOT inherit the short 30s reconcile budget
		// the worker uses for normal service operations.
		runtime.WithLifecycleContext(lifecycle),
		// Cross-process dependency-image coordination. The per-Manager lease
		// coordinator only protects this process's own uses; a dependency layer
		// lives on the Docker daemon, which several Relay processes may share, so
		// the shared state database is the only place a cross-process shared
		// use / exclusive GC decision can be made. Any Relay processes sharing one
		// Docker daemon must therefore use the same DATABASE_URL database (see
		// README/docs/operations.md).
		runtime.WithDependencyImageCoordinator(newStateDependencyImageCoordinator(st)),
		// Do NOT start the warm-container maintenance loop in the
		// constructor: the manager is opened before the control network
		// and NETWORKS are ready, and the request is that every
		// prerequisite validate before ANY background loop starts. The
		// loop is started by the final preflight step (StartMaintenance)
		// only after provisioning and verification succeed; if either
		// fails, the manager (and its Docker client) is still torn down by
		// the registered shutdown step with no loop ever started.
		runtime.WithDeferredMaintenance(),
	)
	if err != nil {
		return nil, err
	}
	// Manager cleanup is context-aware, so the Docker client is only
	// closed after every worker-owned goroutine has stopped and every
	// warm container has been torn down (in parallel, bounded) or the
	// step's finite bound expires. The cap includes the configured idle
	// graceful window plus a termination margin; the registry's aggregate
	// budget can still shorten the effective window, which is exactly what
	// the bootstrap is told over the authenticated channel.
	shutdown.register(shutdownStep{
		name:    shutdownStepManager,
		timeout: runtime.ShutdownStepTimeout(cfg.RuntimeShutdownGrace),
		run:     manager.CloseContext,
	})
	return manager, nil
}

// toRuntimeImageSelections converts the state package's startup read model into
// the runtime Manager's option type. The two packages deliberately stay
// independent (state must not import runtime), so the narrow conversion lives at
// the worker boundary. A nil input stays nil, preserving the unpinned behavior.
func toRuntimeImageSelections(selections []state.RuntimeImageSelection) []runtime.RuntimeImageSelection {
	if len(selections) == 0 {
		return nil
	}
	out := make([]runtime.RuntimeImageSelection, 0, len(selections))
	for _, selection := range selections {
		out = append(out, runtime.RuntimeImageSelection{
			RuntimeID:   selection.RuntimeID,
			SourceImage: selection.SourceImage,
			Digest:      selection.Digest,
			Generation:  selection.Generation,
			SelectedAt:  selection.SelectedAt,
		})
	}
	return out
}

// stateRuntimeImageSelectionStore adapts the State-backed runtime selection API
// to the runtime's refresh/publication-fence seam. State owns the PostgreSQL
// transaction-scoped advisory lock and the authoritative row read; runtime owns
// when a reconciliation pass refreshes and when a preparation may publish. The
// adapter only bridges the two structurally identical read models.
type stateRuntimeImageSelectionStore struct {
	st *state.State
}

func newStateRuntimeImageSelectionStore(st *state.State) runtime.RuntimeImageSelectionStore {
	if st == nil {
		return nil
	}
	return stateRuntimeImageSelectionStore{st: st}
}

// ReadRuntimeImageSelections returns the complete current snapshot.
func (s stateRuntimeImageSelectionStore) ReadRuntimeImageSelections(
	ctx context.Context,
) ([]runtime.RuntimeImageSelection, error) {
	selections, err := s.st.ReadRuntimeImageSelections(ctx)
	if err != nil {
		return nil, err
	}
	return toRuntimeImageSelections(selections), nil
}

// WithRuntimeImageSelectionLock runs fn under the authoritative per-runtime
// selection lock, converting the current row (nil when absent) to the runtime
// read model.
func (s stateRuntimeImageSelectionStore) WithRuntimeImageSelectionLock(
	ctx context.Context,
	runtimeID string,
	fn func(context.Context, *runtime.RuntimeImageSelection) error,
) error {
	return s.st.WithRuntimeImageSelectionLock(ctx, runtimeID,
		func(ctx context.Context, current *state.RuntimeImageSelection) error {
			var converted *runtime.RuntimeImageSelection
			if current != nil {
				rows := toRuntimeImageSelections([]state.RuntimeImageSelection{*current})
				converted = &rows[0]
			}
			return fn(ctx, converted)
		})
}
