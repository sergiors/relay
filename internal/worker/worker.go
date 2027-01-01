// Package worker is the long-running Relay runtime, started via `relay start`.
// It loads apps, builds their images, reconciles them live, and consumes
// events from the configured broker (Redis Streams or NATS JetStream), blocking
// until its lifecycle context is cancelled.
// Configuration comes entirely from the environment.
//
// Startup opens the configured broker backend, then opens the required
// PostgreSQL state database (which takes an exclusive per-NODE_ID PostgreSQL
// session advisory lock), then runs an explicit external-dependency preflight
// (see runExternalPreflight) BEFORE any
// app is loaded or fingerprinted, and before the runtime socket, services,
// sweeps, preparation, listener starts, background loops, scheduler, and
// reconciler. The fixed preflight order is: broker source/consumer-group
// readiness, Docker runtime-manager readiness, control-network provisioning
// and self-attachment, verification of the configured NETWORKS set, then the
// runtime manager's own background maintenance loop is started. A failure at
// any step short-circuits every later phase; a lifecycle cancellation during
// the preflight is a graceful shutdown.
//
// Immediately after the state database is opened (and before the preflight) the
// worker starts an ownership monitor that re-verifies that lock on its pinned
// connection; if the lock is lost while the process keeps running, the monitor
// cancels the lifecycle, clears readiness, and the worker exits with an
// ownership-loss error after skipping identity-scoped cleanup. The same
// pinned-connection proof is re-run once after the monitor joins at shutdown
// and again immediately before each identity-scoped cleanup, so a loss missed
// between polls still fails closed — see internal/worker/ownership.go and
// internal/state/ownership.go.
//
// Its in-memory accounting registry is always created and
// is the single source of truth for the operational counters; the Prometheus
// /metrics HTTP endpoint (see internal/observability/metrics) is an optional
// exposition of that same registry, gated on the METRICS_ADDR environment
// variable. The worker flushes the registry into the local state database on a
// fixed 5-second cadence independent of METRICS_ADDR: stats accumulate in
// memory, Prometheus (when exposed) reflects them immediately, and PostgreSQL
// receives the current absolute snapshot every interval. The stats flusher
// (which serializes the flush and the reset) lets the socket's `reset stats`
// command restart the
// persisted totals from zero by capturing a worker-owned baseline, without ever
// mutating the monotonic Prometheus counters. The cron scheduler (internal/cron)
// joins the same lifecycle: constructed, seeded from the loaded schedules,
// started, and stopped on shutdown. Schedules are coordinated through Redis:
// every worker evaluates the cron locally but publishes one stream entry per
// occurrence cluster-wide (atomic publish-if-new), and the consumer group
// delivers that single entry to exactly one worker for execution (at-least-once).
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/codes"

	"relay/internal/app"
	"relay/internal/bytesize"
	"relay/internal/config"
	"relay/internal/deployment"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/secrets"
	"relay/internal/state"
)

// reconcileTimeout bounds every bounded service-reconcile daemon operation:
// the startup orphan container sweep, the startup image keep-set list, the
// coordinator's per-removal operation context (EnqueueRemove and
// RemoveAndWait), the Docker-owned convergence-marker list/write/delete calls,
// and — injected into the ServiceReconciler — each normal pre-resolution and
// post-resolution Docker operation inside a per-app Apply. Each such
// operation gets its own fresh bound so one slow Docker call cannot consume the
// budget of the calls
// that follow. It deliberately does NOT bound Dockerfile builds: a build is
// bounded by runtime.buildTimeout (10m) on a context rooted in the worker
// lifecycle, so a slow image build can never be cut off by this short reconcile
// budget. Apply receives the worker lifecycle context (NOT this constant wrapped
// around the whole pass) and the reconciler derives the per-operation bounds
// from it. The 5s shutdown step bounds are a separate, deliberately shorter
// bound (shutdownStepTimeout), not this constant.
const reconcileTimeout = 30 * time.Second

// effectiveMaxConcurrentInvocations mirrors the runner's
// SetMaxConcurrentInvocations normalization
// (<1 → runner.DefaultMaxConcurrentInvocations) so the "Concurrency limits" log reflects
// the value actually enforced regardless of the configured raw value.
func effectiveMaxConcurrentInvocations(n int) int {
	if n < 1 {
		return runner.DefaultMaxConcurrentInvocations
	}
	return n
}

// effectiveMaxConcurrentBuilds mirrors the runtime's WithMaxConcurrentBuilds
// normalization (<1 → runtime.DefaultMaxConcurrentBuilds) so the "Concurrency
// limits" log reflects the value actually enforced.
func effectiveMaxConcurrentBuilds(n int) int {
	if n < 1 {
		return runtime.DefaultMaxConcurrentBuilds
	}
	return n
}

// effectiveMaxBuffered mirrors the consumer's MaxBufferedEvents normalization
// (<1 → config.DefaultMaxBufferedEvents) so the "Concurrency limits" log reflects
// the value actually enforced.
func effectiveMaxBuffered(n int) int {
	if n < 1 {
		return config.DefaultMaxBufferedEvents
	}
	return n
}

// effectiveMaxEventBytes mirrors the consumer's MaxEventBytes normalization
// (<1 → config.DefaultMaxEventBytes) so the "Concurrency limits" log reflects the
// value actually enforced.
func effectiveMaxEventBytes(n int) int {
	if n < 1 {
		return config.DefaultMaxEventBytes
	}
	return n
}

// logConcurrencyLimits emits the startup "Concurrency limits" summary. Each
// value is the one actually enforced: the invocation/build/buffered limits go
// through the same <1 normalization their consumers apply, max_warm_containers
// is used verbatim, and max_event_bytes is rendered as a human-readable binary
// size (via bytesize.Format) so the enforced 256 KiB default logs as
// "256KiB" rather than its raw 262144 byte count. It is split out of Run so the
// emitted summary is testable without exercising the full worker startup.
func logConcurrencyLimits(logger *slog.Logger, cfg config.Config) {
	logger.Info(
		"Concurrency limits",
		"max_concurrent_invocations", effectiveMaxConcurrentInvocations(cfg.MaxConcurrentInvocations),
		"max_concurrent_builds", effectiveMaxConcurrentBuilds(cfg.MaxConcurrentBuilds),
		"max_warm_containers", cfg.MaxWarmContainers,
		"max_buffered_events", effectiveMaxBuffered(cfg.MaxBufferedEvents),
		"max_event_bytes", bytesize.Format(int64(effectiveMaxEventBytes(cfg.MaxEventBytes))),
	)
}

// newSecretProvider constructs the single worker-wide secret resolver selected
// by SECRETS_PROVIDER. An empty value is treated as the local default so a
// programmatically built Config still behaves like Load's default; any other
// unknown value is rejected rather than silently falling back. It delegates to
// secrets.NewProvider so the worker and the standalone CLI share one selection
// and validation path. Provider construction validates configuration only (no
// network login), so startup stays resilient to a temporarily unavailable
// Infisical.
func newSecretProvider(cfg config.Config) (secrets.Provider, error) {
	provider := cfg.Secrets.Provider
	if provider == "" {
		provider = config.SecretsProviderLocal
	}
	return secrets.NewProvider(secrets.ProviderOptions{
		Provider: provider,
		LocalDir: secrets.SecretsDir,
		Infisical: secrets.InfisicalOptions{
			SiteURL:      cfg.Secrets.Infisical.SiteURL,
			ProjectID:    cfg.Secrets.Infisical.ProjectID,
			Environment:  cfg.Secrets.Infisical.Environment,
			SecretPath:   cfg.Secrets.Infisical.SecretPath,
			ClientID:     cfg.Secrets.Infisical.ClientID,
			ClientSecret: cfg.Secrets.Infisical.ClientSecret,
		},
	})
}

// errStartupInterrupted marks a fallible startup operation that failed only
// because the worker lifecycle was cancelled (SIGTERM/SIGINT) while it was in
// flight. Run converts it to a nil return: the process is shutting down anyway,
// the deferred cleanup converges every resource, and a cancelled startup is a
// graceful shutdown, not a startup failure. It is never returned to the CLI.
var errStartupInterrupted = errors.New("startup interrupted by shutdown")

// startupInterrupted reports whether a fallible startup operation failed only
// because the worker lifecycle was cancelled (or its deadline elapsed) rather
// than for a genuine reason. The stream and runtime layers wrap the parent
// context error, so errors.Is is the reliable predicate; an operation error that
// merely races cancellation without being a context error is still treated as
// genuine and surfaced. It deliberately requires ctx.Err() != nil so a stray
// context.Canceled from an unrelated child context is never misclassified.
func startupInterrupted(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// logStartupCleanupFailure logs a non-fatal startup cleanup failure at Warn, or
// at Debug when the lifecycle is being cancelled: a sweep interrupted by
// shutdown is the normal path and must not pollute the shutdown trace with
// warnings (the barrier already skips sweeps wholesale on a cancelled
// lifecycle; this covers a cancellation landing mid-pass). The message is
// identical in both cases so a genuine failure stays recognisable.
func logStartupCleanupFailure(
	ctx context.Context, logger *slog.Logger, msg string, err error,
) {
	if startupInterrupted(ctx, err) {
		logger.Debug(msg, "error", err)
		return
	}
	logger.Warn(msg, "error", err)
}

// startupResult converts the errStartupInterrupted sentinel into a nil return so
// Run reports a cancelled startup as a graceful success, while any genuine
// startup failure is returned unchanged. It is the single place the conversion
// is decided, so the "cancellation is not a failure" contract is unit-testable
// without exercising Run's full resource wiring.
func startupResult(err error) error {
	if errors.Is(err, errStartupInterrupted) {
		return nil
	}
	return err
}

// RunPhase classifies where a worker run failed, so the process boundary can
// report a startup failure differently from a runtime stop without inspecting
// argv or error text. It is set at the ready-to-consume boundary: every failure
// before it is startup, and every failure after it is runtime.
type RunPhase string

const (
	// RunPhaseStartup covers configuration, PostgreSQL, Redis, Docker, network,
	// app-loading, and every other failure before the worker is ready to consume.
	RunPhaseStartup RunPhase = "startup"
	// RunPhaseRuntime covers failures after the ready-to-consume boundary.
	RunPhaseRuntime RunPhase = "runtime"
)

// RunError adds the phase to a worker failure while preserving the wrapped
// error's identity and message (Unwrap/Error delegate to it). Run never logs
// this; the process boundary decides how to report it.
type RunError struct {
	Phase RunPhase
	Err   error
}

func (e *RunError) Error() string { return e.Err.Error() }
func (e *RunError) Unwrap() error { return e.Err }

// RunPhaseOf reports the phase carried by a worker Run error. It returns false
// for errors that did not originate from worker.Run (including CLI setup
// failures and administrative commands).
func RunPhaseOf(err error) (RunPhase, bool) {
	if runErr, ok := errors.AsType[*RunError](err); ok {
		return runErr.Phase, true
	}
	return "", false
}

// preflightDeps is the explicit ordering seam for the worker's
// external-dependency preflight. Production Run wires the four real
// operations; a test wires spies, so the fixed order and the
// stop-at-first-failure boundary are provable without Redis or Docker. It is
// deliberately a plain struct of four named steps, not a generic framework:
// the ordering is the point, and it must stay visible in one place.
type preflightDeps struct {
	// EnsureGroup establishes broker source/consumer-group readiness through
	// the configured broker backend.
	EnsureGroup func(ctx context.Context) error
	// OpenManager establishes Docker readiness and returns the runtime manager
	// every later phase uses. The implementation registers the manager's
	// deferred shutdown before returning, and opens it with deferred
	// maintenance so no manager background loop runs before the control network
	// and configured NETWORKS are ready.
	OpenManager func(ctx context.Context) (*runtime.Manager, error)
	// EnsureControlNetwork provisions, discovers, validates, and (for a
	// containerized Relay) attaches this node's persistent internal control
	// network. It runs after NODE_ID ownership is held and AFTER the manager is
	// opened, but BEFORE any background loop, app preparation, readiness, or
	// event consumption. A conflict, an unsafe configuration, or an
	// unverifiable self route fails startup closed.
	EnsureControlNetwork func(ctx context.Context, manager *runtime.Manager) error
	// VerifyNetworks verifies the configured NETWORKS set against the manager:
	// each network must exist and satisfy the workload-safe policy every create
	// applies. The internal control network is managed separately and is never
	// passed here.
	VerifyNetworks func(ctx context.Context, manager *runtime.Manager) error
	// StartMaintenance starts the runtime manager's deferred background
	// maintenance loop. It is the LAST preflight step, reached only after
	// NETWORKS verification succeeds, so no manager background loop runs while
	// the worker's prerequisites are still unproven. It is infallible: a
	// second call is a no-op, and a manager whose loop was never deferred is
	// already running, so the call is safe for every caller.
	StartMaintenance func(manager *runtime.Manager)
}

// runExternalPreflight runs the worker's external-dependency preflight in the
// fixed order broker source/group readiness -> Docker runtime-manager readiness
// -> control-network provisioning -> configured NETWORKS verification ->
// manager maintenance start. It runs after the required state database is
// opened, and BEFORE any app is loaded or fingerprinted and before the runtime
// socket, services, sweeps, preparation, listener starts, background loops,
// scheduler, and reconciler are touched. A failure at any step short-circuits
// every later step and is returned so Run unwinds through its deferred
// shutdown; a failure that only reflects the lifecycle being cancelled is
// classified as errStartupInterrupted for a graceful nil return, and a genuine
// failure is wrapped with its step's context.
//
// The manager is opened with deferred maintenance, and its single background
// maintenance loop is started only as the final step — after the control
// network and NETWORKS verification succeed — so no manager loop runs while a
// prerequisite is still unproven. If a step fails, no loop was ever started and
// Run's deferred shutdown still closes the manager (and its Docker client)
// cleanly.
//
// The context argument is the startup trace root (a child of the worker
// lifecycle), so each step's span is parented correctly, and a cancellation of
// the lifecycle is observable through it.
func runExternalPreflight(
	ctx context.Context,
	logger *slog.Logger,
	deps preflightDeps,
) (*runtime.Manager, error) {
	_, redisSpan := tracing.Start(ctx, "redis.consumer_group")
	if err := deps.EnsureGroup(ctx); err != nil {
		interrupted := startupInterrupted(ctx, err)
		if !interrupted {
			redisSpan.RecordError(err)
			redisSpan.SetStatus(codes.Error, err.Error())
		}
		redisSpan.End()
		if interrupted {
			logger.Info("Startup: consumer group creation interrupted by shutdown", "error", err)
			return nil, errStartupInterrupted
		}
		return nil, fmt.Errorf("ensure consumer group failed: %w", err)
	}
	redisSpan.End()

	_, managerSpan := tracing.Start(ctx, "runtime.initialize")
	manager, err := deps.OpenManager(ctx)
	if err != nil {
		managerSpan.RecordError(err)
		managerSpan.SetStatus(codes.Error, err.Error())
		managerSpan.End()
		// A lifecycle cancellation during the bounded startup ping is a
		// shutdown, not a daemon failure: classify it like every other fallible
		// startup step so a graceful stop is not reported as an error.
		if startupInterrupted(ctx, err) {
			logger.Info("Startup: runtime manager initialization interrupted by shutdown", "error", err)
			return nil, errStartupInterrupted
		}
		// The runtime manager owns container execution, which the worker cannot
		// serve without. Run's deferred cleanup closes the broker backend.
		return nil, fmt.Errorf("runtime: new manager failed: %w", err)
	}
	managerSpan.End()

	// Provision/discover this node's persistent control network and, when Relay
	// itself is a container, attach it before any workload exists. A conflicting
	// network, an unverifiable self route, or a failed attach is fatal startup.
	if deps.EnsureControlNetwork != nil {
		_, controlSpan := tracing.Start(ctx, "network.control")
		if err := deps.EnsureControlNetwork(ctx, manager); err != nil {
			controlSpan.RecordError(err)
			controlSpan.SetStatus(codes.Error, err.Error())
			controlSpan.End()
			if startupInterrupted(ctx, err) {
				logger.Info("Startup: control network provisioning interrupted by shutdown", "error", err)
				return nil, errStartupInterrupted
			}
			return nil, err
		}
		controlSpan.End()
	}

	_, networkSpan := tracing.Start(ctx, "network.verify")
	if err := deps.VerifyNetworks(ctx, manager); err != nil {
		networkSpan.RecordError(err)
		networkSpan.SetStatus(codes.Error, err.Error())
		networkSpan.End()
		// A lifecycle cancellation during verification is a shutdown, not a
		// network failure: classify it like every other fallible startup step.
		if startupInterrupted(ctx, err) {
			logger.Info("Startup: NETWORKS verification interrupted by shutdown", "error", err)
			return nil, errStartupInterrupted
		}
		return nil, err
	}
	networkSpan.End()

	// Last: start the manager's deferred maintenance loop. It is deliberately
	// after control-network provisioning and NETWORKS verification so no
	// manager background loop ran while the preflight's prerequisites were still
	// unproven; only now, when every external dependency is ready, does the
	// warm-container eviction ticker begin. The step is infallible and
	// idempotent.
	if deps.StartMaintenance != nil {
		deps.StartMaintenance(manager)
	}

	return manager, nil
}

// Run wires the whole worker: startup state, then the reconciler and stream
// consumer. The caller owns parentCtx; Run derives a worker-owned lifecycle
// context from it so an ownership loss or terminal reconciler failure can
// cancel every bounded startup operation and background loop. It blocks in
// Consume until that lifecycle is cancelled, then runs graceful shutdown. It
// returns an error and never calls os.Exit: the CLI
// boundary owns process exit, and every post-resource startup or runtime failure
// converges through the SAME deferred cleanup as a normal shutdown, rather than
// abandoning live servers, goroutines, containers, and the state DB to process
// exit.
//
// Errors are returned through the named runErr so the ownership-loss override
// (registered before the shutdown defer, and therefore run after it) can join
// errOwnershipLost into whatever the deferred teardown path returned; see
// internal/worker/ownership.go. Every non-nil result carries a RunPhase so the
// process boundary can distinguish a startup failure from a runtime stop; Run
// itself never logs the returned error.
func Run(parentCtx context.Context, logger *slog.Logger) (runErr error) {
	// Phase is startup until the ready-to-consume boundary. The defer is
	// registered FIRST so it runs LAST, after the shutdown and ownership-error
	// defers have finalized runErr, and wraps the final result for the process
	// boundary. It adds no logging and preserves the error's identity/message.
	phase := RunPhaseStartup
	defer func() {
		if runErr != nil {
			runErr = &RunError{Phase: phase, Err: runErr}
		}
	}()

	// A caller that cancelled before startup began is already shutting down:
	// report a graceful stop without loading configuration or acquiring Redis,
	// PostgreSQL, or Docker resources.
	if parentCtx.Err() != nil {
		return nil
	}

	cfg, err := config.Load(logger)
	// Cancellation during configuration loading is a graceful shutdown; it
	// must not surface an unrelated validation error or start any resource.
	if parentCtx.Err() != nil {
		return nil
	}
	if err != nil {
		// Pre-resource failures: nothing owns cleanup yet, so return for the CLI.
		return fmt.Errorf("invalid configuration: %w", err)
	}
	backend, err := openBroker(cfg, logger)
	if parentCtx.Err() != nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("broker config invalid: %w", err)
	}

	// The worker lifecycle owns every bounded startup operation, Dockerfile
	// builds, and reconciler hook. It is a child of the caller's context, so
	// caller cancellation propagates, while the cancel func lets internal
	// failures (ownership loss, terminal reconciler error) stop the same work.
	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	// Tracing is optional observability: setup always returns a usable provider,
	// and a setup failure leaves the worker running untraced.
	tracerProvider, tracerErr := tracing.Setup(ctx, logger)
	if tracerErr != nil {
		logger.Warn("Tracing: setup failed; continuing without tracing", "error", tracerErr)
	}

	// Startup trace root. The deferred End below covers every early return; the
	// explicit End at the ready boundary closes it before consumption starts.
	startupCtx, startupSpan := tracing.Start(ctx, "relay.startup")

	// The accounting registry always exists for the persistent PostgreSQL stats
	// flush; only the /metrics HTTP exposition is opt-in (server nil when
	// METRICS_ADDR is unset). The server starts later, after wiring completes.
	metricsInstance, metricsServer := setupMetrics(cfg, logger)

	// Every return path converges through this ordered teardown. Steps register
	// as resources are acquired but run in shutdownStepOrder (Redis FIRST in,
	// LAST out), and the defer is installed before the first fallible resource
	// so an early failure still releases everything acquired. Barriers
	// (scheduler, reconciler, housekeeping, services-join, loops) are strictly
	// joined before a later step closes the dependency they use.
	shutdown := &shutdownRegistry{}
	// A terminal reconciler failure cancels the lifecycle, but Consume reports
	// that cancellation as nil. The shutdown defer drains this after the
	// reconciler barrier has joined its Start goroutine.
	reconcilerFailures := make(chan error, 1)
	// Latched by the ownership monitor and read by readiness, identity-scoped
	// shutdown guards, and the override below.
	ownership := &ownershipLoss{}
	// Registered BEFORE the shutdown defer so it runs AFTER teardown (LIFO):
	// a detected loss turns the final result into a distinctive error.
	defer func() {
		runErr = ownershipRunError(ownership, runErr)
	}()
	// Starts false; set only at the ready-to-consume boundary and cleared as the
	// first shutdown instruction. Bound to the lifecycle so a cancellation that
	// precedes that clear still reports not-ready.
	workerReady := newReadiness(ctx)
	// The broker backend is acquired first and released last.
	shutdown.register(shutdownStep{
		name:    shutdownStepBroker,
		timeout: 5 * time.Second,
		run:     func(context.Context) error { return backend.Close() },
	})
	// Tracing stops last, after every span producer has stopped.
	shutdown.register(shutdownStep{
		name:    shutdownStepTracing,
		timeout: 5 * time.Second,
		run:     tracerProvider.Shutdown,
	})

	// Shutdown order is load-bearing: readiness clears FIRST, then the lifecycle
	// is cancelled, the root span ends, and only then does ordered teardown run.
	defer func() {
		workerReady.setNotReady()
		cancel()
		startupSpan.End()
		shutdown.run(logger)
		runErr = reconcilerRunResult(runErr, reconcilerFailures)
	}()

	// The state DB is a REQUIRED dependency (operator view, stats snapshots,
	// schedule outbox) and is opened before preflight or any app work. A failure
	// is fatal; the deferred shutdown releases everything acquired so far.
	st, err := openWorkerState(startupCtx, logger, cfg, metricsInstance)
	if err != nil {
		return startupResult(err)
	}
	// Track ownership immediately after open so a lock lost during startup still
	// cancels the lifecycle; its barrier is registered here so an early failure
	// joins the monitor before the state handle closes.
	//
	// The once-only loss action and the fail-closed proof are ONE seam, so a
	// loss detected by the monitor, the final barrier check, or an
	// identity-cleanup guard latches and skips identity-scoped work identically.
	onOwnershipLost := ownershipLossAction(
		ownership, workerReady, logger, cfg.NodeID, cfg.InstanceID, cancel,
	)
	proof := startOwnershipTracking(
		ctx, st, ownership, onOwnershipLost, logger, shutdown,
	)
	// Registered before further startup gives an early failure and a normal
	// shutdown the same state release; scheduler work is joined before it.
	shutdown.register(shutdownStep{
		name:    shutdownStepState,
		timeout: 10 * time.Second,
		run:     func(context.Context) error { return st.Close() },
	})
	// Global node registration/lease. It starts immediately after state
	// ownership is established and runs for EVERY worker, including an
	// event-only deployment or one with host publication disabled. The service
	// endpoint publisher consumes this lease; it never owns a heartbeat.
	nodeReg := startNodeRegistry(ctx, logger, cfg, st, shutdown)

	// Load the initial runtime base-image pin snapshot directly after the state
	// database opens and before any app is loaded, fingerprinted, or prepared.
	// The runtime Manager receives this validated startup snapshot plus the
	// authoritative store the reconciler refreshes once per periodic pass. A read
	// failure is fatal: treating it as "everything unpinned" could build from a
	// moving tag when a pin is stored.
	runtimeSelections, err := st.ReadRuntimeImageSelections(startupCtx)
	if err != nil {
		if startupInterrupted(startupCtx, err) {
			logger.Debug(
				"Startup: runtime image selection load interrupted by shutdown",
				"error", err)
			return startupResult(errStartupInterrupted)
		}
		return fmt.Errorf("load runtime image selections: %w", err)
	}
	logger.Debug("Startup: runtime image selections loaded", "count", len(runtimeSelections))

	// Fixed external-dependency order: broker source/group, Docker manager, this node's
	// control network, NETWORKS, then the manager's deferred maintenance loop.
	// Any failure short-circuits every later phase; a cancellation here is a
	// graceful shutdown.
	manager, err := runExternalPreflight(startupCtx, logger, preflightDeps{
		EnsureGroup: func(ctx context.Context) error {
			return backend.EnsureGroup(ctx)
		},
		// Root the manager in the worker lifecycle, not the preflight span, so
		// builds and the startup ping observe SIGTERM/SIGINT.
		OpenManager: func(_ context.Context) (*runtime.Manager, error) {
			return openRuntimeManager(
				ctx, logger, metricsInstance, cfg, st, runtimeSelections, shutdown)
		},
		// The control network is created/reused and (when Relay is a container)
		// self-attached before any app is prepared or any execution container
		// exists. Relay owns this network; it is not the operator NETWORKS set.
		EnsureControlNetwork: func(ctx context.Context, m *runtime.Manager) error {
			return ensureNodeControlNetwork(ctx, m)
		},
		VerifyNetworks: func(ctx context.Context, m *runtime.Manager) error {
			// NETWORKS is optional application connectivity, verified
			// separately from the internal control network: existence plus the
			// same workload-safe policy as creates. Any failure must stop
			// startup before a container exists.
			return verifyConfiguredNetworks(ctx, m, cfg.Networks)
		},
		// Last: start the deferred warm-container eviction loop only after the
		// control network and NETWORKS succeed. Infallible and idempotent.
		StartMaintenance: func(m *runtime.Manager) {
			m.StartMaintenance()
		},
	})
	if err != nil {
		return startupResult(err)
	}
	logger.Info("Startup: external dependencies ready",
		"broker", cfg.Broker,
		"stream", backend.Stream(),
		"group", backend.Group(),
		"networks", len(cfg.Networks),
	)

	// Best-effort reclaim of private build-temp sessions a previous process
	// abandoned. Runs after the manager session exists and before any app work;
	// a session is removed only when its owner lock is acquirable.
	scavengeCtx, scavengeCancel := context.WithTimeout(startupCtx, reconcileTimeout)
	scavenged, scavengeErr := manager.ScavengeBuildRoots(scavengeCtx)
	scavengeCancel()
	if scavengeErr != nil {
		logStartupCleanupFailure(
			ctx, logger, "Startup: build temp scavenge failed", scavengeErr,
		)
	} else if scavenged > 0 {
		logger.Info(
			"Startup: removed abandoned build temp sessions from a previous relay process",
			"count", scavenged)
	}

	// One shared secrets provider for the webhook, services, and runner. A
	// missing secret surfaces per invocation; a configuration error is fatal.
	secretProvider, err := newSecretProvider(cfg)
	if err != nil {
		return fmt.Errorf("secrets: %w", err)
	}
	logger.Info("Startup: secrets provider ready", "provider", cfg.Secrets.Provider)

	// Source classification and coordinator construction live in
	// newDeploymentCoordinator; nil means the local-/apps mode.
	deploymentCoordinator, err := newDeploymentCoordinator(logger, cfg, st)
	if err != nil {
		return err
	}

	// Optional Git webhook, gated on GIT_WEBHOOK_ADDR; nil means disabled.
	// Run only starts it later and registers its teardown.
	gitWebhookServer := newGitWebhookServer(
		logger, cfg, secretProvider, st, deploymentCoordinator,
	)

	// On a coordinator-active worker observe and materialize the shared revision
	// BEFORE the startup app load, so the discovery/fingerprint/prepare path runs
	// against the authorized tree. A network/auth failure is reported per node
	// and non-fatal: the previous materialized generation keeps serving and the
	// background coordinator retries.
	deploymentSnapshot := deployment.Snapshot{}
	if deploymentCoordinator != nil {
		deploymentSnapshot, err = deploymentCoordinator.ObserveStartup(startupCtx)
		if err != nil {
			if startupInterrupted(startupCtx, err) {
				return startupResult(errStartupInterrupted)
			}
			return fmt.Errorf("deployment: observe desired revision: %w", err)
		}
	}

	startupSet, err := loadStartupAppsChecked(
		startupCtx, logger, st, app.Dir, metricsInstance,
		deploymentSnapshot.Generation,
		deploymentSnapshot.Fingerprints,
		deploymentSnapshot.Invalid,
		// Cluster mode is authoritative even before a revision is published or
		// materialized: with no authorized fingerprint set, no local app is
		// prepared. This is what makes a local /apps edit inert rather than a
		// desired generation.
		deploymentSnapshot.Authoritative || deploymentCoordinator != nil,
		// Validate the recovered authorization against the SAME scan this load
		// consumes, before authorization filtering, discovery persistence,
		// preparation, or Consume. A source edit therefore cannot slip between a
		// separate validation scan and the consumed tree.
		deploymentStartupValidation(
			startupCtx, deploymentSnapshot, deploymentCoordinator != nil),
	)
	if err != nil {
		if startupInterrupted(startupCtx, err) {
			return startupResult(errStartupInterrupted)
		}
		return startupResult(err)
	}
	if deploymentCoordinator != nil {
		// Startup publication uses the same check-and-swap boundary as the live
		// reconciler: the registry add runs while holding PublishDeploymentDesired's
		// advisory lock, so a newer durable revision cannot slip in between the row
		// check and activation. With no authorized generation, the coordinator
		// publishes no startup candidate at all.
		generation := deploymentSnapshot.Generation
		startupSet.publicationFence = func(fctx context.Context, publish func()) error {
			if generation <= 0 {
				return deployment.ErrDesiredGenerationChanged
			}

			err := st.WithDeploymentDesiredLock(fctx, func(
				desired state.DeploymentDesired, found bool,
			) error {
				if !found || desired.Generation != generation {
					return deployment.ErrDesiredGenerationChanged
				}
				publish()
				return nil
			})

			if err != nil && !errors.Is(err, deployment.ErrDesiredGenerationChanged) {
				return fmt.Errorf("%w: %v", deployment.ErrDesiredGenerationChanged, err)
			}

			return err
		}
	}
	apps := startupSet.loaded
	fingerprints := startupSet.fingerprints

	// Single owner of registry-to-PostgreSQL stats writes. Its mutex spans
	// snapshot capture and write, so a socket reset can never be overwritten by
	// a flush holding pre-reset values; shared by the loop, final flush, and
	// socket reset command.
	statsFlusher := newStatsFlusher(
		st, metricsInstance, startupSet.statsRestore.Generations,
	)
	statsFlusher.retention = cfg.StatsRetention
	statsFlusher.log = logger
	shutdown.register(shutdownStep{
		name:    shutdownStepStatsFlush,
		timeout: 2 * time.Second,
		// Identity-scoped: skip once ownership is lost so this worker's stale
		// totals cannot overwrite a replacement's row. The guard re-proves the
		// lock immediately before the flush.
		run: guardIdentityCleanup(proof, logger, shutdownStepStatsFlush,
			func(stepCtx context.Context) error {
				finalStatsFlush(stepCtx, statsFlusher)
				return nil
			}),
	})

	// The live runtime-pool query socket; its readiness checker stays not-ready
	// until the ready-to-consume boundary installs the live probe.
	rtSocket, err := startRuntimeSocket(
		startupCtx, logger, manager, statsFlusher, workerReady,
		cfg.ServiceBindAddr, cfg.ServiceAdvertiseAddr, shutdown,
	)
	if err != nil {
		return err
	}

	// Persistent service controller/coordinator; see startServiceConvergence.
	svcCtrl, services, healthObserver := startServiceConvergence(
		ctx, logger, cfg, manager, secretProvider, proof, metricsInstance, shutdown,
	)

	// Remove execution containers a previous process on this node identity
	// left behind before preparing any app.
	sweepStartupExecutionOrphans(
		ctx, startupCtx, logger, manager, cfg.NodeID, proof,
	)

	// The live runner (and its registry) exists BEFORE preparation so each
	// accepted startup generation is added to the SAME registry atomically with
	// its authoritative selection check. It is wired for consumption only after
	// the registry population is complete.
	runWorker := newWorkerRunnerShell(logger, metricsInstance)
	// Endpoint publication participates only when host-port publication is
	// configured. It consumes the global node lease and starts before
	// preparation, so a restart republishes the exact current batch as soon as
	// templates and Docker-owned commit markers are visible; it never blocks or
	// influences startup convergence.
	startServiceEndpointPublisher(
		ctx, logger, cfg, st, manager, runWorker.Registry(), nodeReg, shutdown,
	)
	prepared, retryStartup := prepareAndStartApps(
		ctx, startupCtx, logger, manager, runWorker, st, startupSet,
		services, svcCtrl, proof, shutdown,
	)
	// Start health observation only after preparation has installed the accepted
	// generations' source-mount state. Its startup recovery excludes
	// source-mounted (HOT_RELOAD) apps, so a reused container's stale
	// relay.healthcheck label can never re-register a health-driven gate or retry.
	healthObserver.Start(ctx)
	wireWorkerRunner(runWorker, cfg, secretProvider, rtSocket)

	// Runner before consumer: the consumer wires it as its ScheduleRunner seam.
	consumer := newStreamConsumer(
		backend, logger, cfg, metricsInstance, st, runWorker, deploymentCoordinator != nil)
	// The durable DLQ lives in PostgreSQL, so its depth gauge is sampled from
	// the state handle on the consumer's existing periodic gauge refresher.
	consumer.AddGaugeSource(&dlqDepthGauge{st: st, metrics: metricsInstance, log: logger})

	// Optional metrics and webhook servers bind synchronously; a bind failure is
	// fatal and each teardown step registers only after a successful Start.
	metricsLoggerDone, err := startMetricsServer(
		ctx, logger, cfg, metricsInstance, metricsServer, shutdown,
	)
	if err != nil {
		return err
	}
	if err := startWebhookServer(logger, cfg, gitWebhookServer, shutdown); err != nil {
		return err
	}
	if err := startDiscoveryServer(logger, cfg, st, shutdown); err != nil {
		return err
	}

	startBackgroundLoops(
		ctx, logger, cfg, backend, st, statsFlusher, metricsLoggerDone, shutdown,
	)

	sched := newWorkerScheduler(
		ctx, startupCtx, logger, cfg, backend, st, metricsInstance,
		consumer, apps, shutdown,
	)
	// Emitted after the scheduler's own startup lines to preserve log order.
	logConcurrencyLimits(logger, cfg)

	// Watch /apps and reconcile live. Callback wiring lives in
	// appReconcilerConfig; startAppReconciler owns watch/seed/start ordering.
	rec := reconciler.New(
		appReconcilerConfig(
			app.Dir, st, runWorker, metricsInstance,
			statsFlusher, manager, sched, services, deploymentCoordinator,
		),
		runWorker.Registry(),
		manager,
		logger,
	)
	// A published image removed out of band is invisible to an unchanged
	// reconciler skip. The runner reports execution-time not-found failures as
	// hints into the same serialized pump, which recovers through the normal
	// prepare/publication path.
	runWorker.SetImageNotFoundNotifier(rec.HintImageNotFound)
	// Cluster reconciliation is authorized ONLY for the materialized generation.
	// Install this before the watch starts so a local edit arriving immediately
	// after startup can never be treated as desired.
	if deploymentCoordinator != nil {
		rec.SetDeploymentAuthorizationWithInvalid(
			deploymentSnapshot.Generation,
			deploymentSnapshot.Fingerprints,
			deploymentSnapshot.TemplateIdentities,
			deploymentSnapshot.Invalid,
			deploymentSnapshot.InvalidTemplates,
			deploymentSnapshot.Removed,
		)
		// Startup validation proved the loaded tree matches this materialized
		// generation, and startup publication populated the registry from it, so
		// the matching view may already be attested for retirement. Live
		// generation transitions clear this again until their required apps
		// reconcile.
		rec.MarkDeploymentMatchingReady(deploymentSnapshot.Generation)
	}
	_, reconcilerSpan := tracing.Start(startupCtx, "reconciler.start")
	startAppReconciler(
		ctx, logger, reconcilerSpan, rec, apps, fingerprints,
		startupSet.fencingTokens, prepared, shutdown,
		func(err error) {
			reportReconcilerFailure(ctx, cancel, reconcilerFailures, err)
		},
	)
	if deploymentCoordinator != nil {
		// Give the coordinator's independent drift backstop the reconciler's
		// verification ledger before the loop starts: it then hashes only apps the
		// serial reconcile pump has not verified recently, so a long build cannot
		// delay drift detection and the steady state never hashes twice per
		// cadence.
		deploymentCoordinator.SetVerificationLedger(rec.VerifiedSince)
		// The convergence loop only reads PostgreSQL and materializes into
		// /apps; it never publishes desired state. Join it before the state DB
		// closes (see shutdownStepDeployment).
		deploymentDone := deploymentCoordinator.Start(
			ctx,
			func(snapshot deployment.Snapshot) {
				rec.SetDeploymentAuthorizationWithInvalid(
					snapshot.Generation, snapshot.Fingerprints,
					snapshot.TemplateIdentities, snapshot.Invalid,
					snapshot.InvalidTemplates, snapshot.Removed)
			},
			rec.Enqueue,
		)
		shutdown.register(deploymentBarrierStep(deploymentDone))
		// Optional database hint path: a LISTEN supervisor wakes the loop
		// without forcing a rematerialization. It is started only after the
		// convergence loop exists, and it issues a normal wake on every
		// subscription so a publication that raced startup is still observed.
		startDeploymentListener(ctx, logger, st, deploymentCoordinator, shutdown)
	}
	// A startup preparation rejected by the selection fence is represented in
	// the registry by an unavailable placeholder. Promptly re-drive exactly those
	// apps once the watcher/pump is live, against the snapshot refreshed by the
	// publication pass, instead of waiting for the periodic backstop. The
	// placeholder keeps events matched-but-unavailable in the meantime.
	if ctx.Err() == nil {
		for _, name := range retryStartup {
			rec.Enqueue(name)
		}
	}
	if ctx.Err() != nil {
		// A failed watch setup latches its error and cancels the lifecycle. A
		// signal during startup is also cancellation, but is otherwise graceful;
		// in either case let the deferred shutdown finish before returning rather
		// than starting the scheduler or claiming readiness.
		reconcilerSpan.End()
		return nil
	}

	// Start the scheduler only after the reconciler watches and joins, so seeded
	// jobs fire on their first tick and live changes converge immediately. Its
	// shutdown barrier was registered at construction.
	sched.Start()
	reconcilerSpan.End()

	// The startup root ends here; consumption establishes its own spans.
	startupSpan.End()

	// Ready-to-consume boundary: the LAST step before Consume. It deliberately
	// does not wait on asynchronous services/housekeeping, optional tracing,
	// PostgreSQL, or per-app success.
	workerReady.startReady(consumer, manager, cfg.Networks)
	// Startup is complete: any failure from here on is a runtime failure.
	phase = RunPhaseRuntime
	logger.Info("Worker ready to consume")

	// Stats rows are keyed by node identity; the instance id fences a stale
	// incarnation of the same node out of the row.
	logger.Info("Node stats identity",
		"node_id", cfg.NodeID,
		"instance_id", cfg.InstanceID,
	)

	logger.Info("Consuming stream",
		"stream", backend.Stream(),
		"group", backend.Group(),
		"consumer", cfg.NodeID,
	)
	var consumeErr error
	if err := consumer.Consume(ctx, runWorker.Handle); err != nil {
		// A Consume error means the loop stopped. A cancelled lifecycle returns
		// nil here, so this is a genuine failure; teardown still runs in order.
		// It is returned (and finally reported once by the process boundary),
		// never logged here.
		consumeErr = fmt.Errorf("consume failed: %w", err)
	}

	// All teardown is owned by the registry registered at the top.
	return consumeErr
}

// *runtime.Manager must always implement the reconciler's optional
// shutdown-scoped Docker capability. The reconciler type-asserts the
// configured Docker for it and otherwise silently falls back to the ordinary
// (lifecycle-refused) methods, so this compile-time assertion keeps a
// production regression from degrading graceful service cleanup without
// failing the build. It is always compiled, unlike the capability tests.
var _ reconciler.ShutdownDocker = (*runtime.Manager)(nil)

// setupMetrics constructs the metrics components. The accounting registry is
// ALWAYS constructed — it is the single source of truth for the counters the
// persistent PostgreSQL snapshot flushes, so it must exist even when HTTP
// exposition is disabled. Only the /metrics HTTP server is opt-in: it is nil
// when METRICS_ADDR is unset. It only CREATES them; STARTING the server happens
// later in Run once the startup wiring is complete (the server binds
// synchronously, well after ctx setup). When the address is configured the
// returned server is non-nil, which is also the gate for the periodic snapshot
// logger; the registry itself is never nil.
func setupMetrics(cfg config.Config, logger *slog.Logger) (*metrics.Registry, *metrics.Server) {
	metricsInstance := metrics.New()
	if cfg.MetricsAddr == "" {
		return metricsInstance, nil
	}
	metricsServer := metrics.NewServer(cfg.MetricsAddr, metricsInstance.Handler(), logger)
	return metricsInstance, metricsServer
}

// wireStatusObserver installs the state status observer that projects every
// persisted lifecycle transition onto the one-hot app_status gauge. An
// EMPTY status is the removal/prune signal and deletes the app's status
// series; every other status is written one-hot. It is nil-safe on both the
// state handle and the registry, so a failed state open (or a nil registry in a
// test) is a silent no-op. It centralizes the state→metrics bridge in one
// closure so startup discovery, the reconciler's status writes, and the service
// callbacks all stay in sync without state importing metrics.
//
// When the state handle is nil, no status is projected: every state status write
// is nil-guarded elsewhere, so there is no authoritative status to observe, and
// synthesizing one would invent a value the worker does not actually know. The
// gauge is simply absent in that degraded mode, which is preferable to a wrong
// one.
func wireStatusObserver(st *state.State, metricsInstance *metrics.Registry) {
	if st == nil {
		return
	}
	st.SetStatusObserver(func(name, status string) {
		if status == "" {
			metricsInstance.RemoveAppStatus(name)
			return
		}
		metricsInstance.SetAppStatus(name, status)
	})
}
