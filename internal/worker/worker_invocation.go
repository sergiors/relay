package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"relay/internal/app"
	broker "relay/internal/broker"
	"relay/internal/config"
	"relay/internal/observability/metrics"
	"relay/internal/runner"
	"relay/internal/secrets"
	"relay/internal/state"
)

// newWorkerRunnerShell constructs the live runner with an EMPTY registry. The
// worker builds this shell before startup preparation so each accepted startup
// generation can be added to the SAME registry atomically with its authoritative
// runtime-selection check (see runtime.Manager.PublishPrepared). A rejected
// generation is never added as available; it is replaced with an unavailable
// placeholder by the startup publication pass.
func newWorkerRunnerShell(
	logger *slog.Logger,
	metricsInstance *metrics.Registry,
) *runner.Runner {
	return runner.NewWithMetrics(nil, logger, metricsInstance)
}

// wireWorkerRunner installs every worker-owned runner setting before the
// consumer can dispatch to it: the stable NODE_ID as the execution-container
// node identity, the shared secrets provider, the handler-timeout cap, and the
// global invocation concurrency bound. It also exposes the live runner to the
// manual-invocation and DLQ-replay socket commands; both setters are safe to
// call after the socket exists because the socket guards its invoker/replayer
// under a mutex, so a command racing the wiring answers unavailable rather than
// observing a torn value. It is separate from construction because the registry
// must exist (and be populated through fenced publication) before consumption
// starts.
func wireWorkerRunner(
	runWorker *runner.Runner,
	cfg config.Config,
	secretProvider secrets.Provider,
	rtSocket *SocketServer,
) {
	// Stamp the relay.node_id label (the node/consumer identity) on every
	// execution container, so all invocations carry it.
	runWorker.SetNodeID(cfg.NodeID)
	// Wire the shared secrets provider; a missing secret surfaces per-invocation,
	// never at startup.
	runWorker.SetSecretProvider(secretProvider)
	// Cap every rule's handler timeout at the value template validation enforces
	// (app.MaxTimeout). Defense in depth: a misconfigured or hot-swapped
	// template can never run a handler past the cap.
	runWorker.SetMaxHandlerTimeout(app.MaxTimeout)
	// Bound the number of invocations executing concurrently
	// (MAX_CONCURRENT_INVOCATIONS); a value < 1 falls back to the runner's
	// default.
	runWorker.SetMaxConcurrentInvocations(cfg.MaxConcurrentInvocations)

	// Expose the live runner to the manual-invocation socket command. It was
	// wired after the socket was created (the runner is built later, once images
	// and services are prepared), so a `relay app invoke` that races the
	// wiring answers invoke_unavailable rather than a torn value. This is what
	// lets the CLI run handlers against the live runtime pool without ever
	// instantiating Docker/runtime in the CLI process. The same runner also
	// serves the `relay dlq replay` semantic command, which re-executes one DLQ
	// entry's exact recorded app/handler once against the current registry.
	rtSocket.SetInvoker(runWorker)
	rtSocket.SetReplayer(runWorker)
}

// runnerShutdownStep is the runner lifecycle barrier: it cancels pending
// admission, stops the shared scheduler, and joins every coordinator/worker and
// admitted invocation before the runtime manager, state DB, or broker closes.
// The step is a barrier so a missed bound is cancelled and then strictly
// joined, mirroring the other resource-holding joins.
func runnerShutdownStep(runWorker *runner.Runner) shutdownStep {
	return shutdownStep{
		name:    shutdownStepRunner,
		timeout: 30 * time.Second,
		barrier: true,
		run: func(stepCtx context.Context) error {
			return barrierJoin(stepCtx, func(joinCtx context.Context) error {
				return runWorker.CloseContext(joinCtx)
			})
		},
	}
}

// newStreamConsumer constructs the broker consumer after the runner so its
// ScheduleRunner seam can route schedule occurrences directly to the runner,
// bypassing event matching. The backend owns the connection and consumer
// construction; the worker only supplies its broker-neutral settings.
// deploymentDesiredLocker is the narrow state seam the settlement fence needs.
// *state.State implements it with the SHARED transaction-scoped advisory lock on
// the desired revision, so independent settlements commit concurrently while an
// exclusive desired publication cannot commit during a validated settlement.
type deploymentDesiredLocker interface {
	WithDeploymentDesiredSharedLock(
		ctx context.Context,
		fn func(desired state.DeploymentDesired, found bool) error,
	) error
}

var _ deploymentDesiredLocker = (*state.State)(nil)

// newDeploymentSettlementFence builds the broker settlement generation fence.
// Nil in standalone mode. For coordinated deployments it holds the shared-mode
// desired-revision advisory lock across the broker's atomic settlement commit
// and applies the commit only when the snapshot generation is still the shared
// desired generation. The commit must not perform PostgreSQL work: each shared
// holder retains a pool connection across the callback, so another PostgreSQL
// acquisition could starve a waiting publisher or deadlock the pool.
func newDeploymentSettlementFence(
	locker deploymentDesiredLocker,
	enabled bool,
) broker.DeploymentSettlementFence {
	if !enabled || locker == nil {
		return nil
	}
	return func(
		ctx context.Context,
		generation int64,
		commit func() error,
	) (bool, error) {
		if commit == nil {
			return false, errors.New("deployment settlement fence: commit is nil")
		}
		if generation <= 0 {
			return false, nil
		}
		applied := false
		err := locker.WithDeploymentDesiredSharedLock(ctx, func(
			desired state.DeploymentDesired, found bool,
		) error {
			if !found || desired.Generation != generation {
				return nil
			}
			applied = true
			return commit()
		})
		if err != nil {
			return false, err
		}
		return applied, nil
	}
}

func newStreamConsumer(
	backend broker.Backend,
	logger *slog.Logger,
	cfg config.Config,
	metricsInstance *metrics.Registry,
	st *state.State,
	runWorker *runner.Runner,
	deploymentEnabled bool,
) broker.Consumer {
	return backend.NewConsumer(broker.ConsumerConfig{
		Consumer:          cfg.NodeID,
		Log:               logger,
		Metrics:           metricsInstance,
		MaxBufferedEvents: cfg.MaxBufferedEvents,
		MaxEventBytes:     cfg.MaxEventBytes,
		// PostgreSQL is the durable DLQ store. An entry is written before the
		// source delivery is acknowledged.
		DLQStore: st,
		// Terminal invocation-state retention (cfg.InvocationRetention from
		// REDIS_INVOCATION_RETENTION, default 48h; unset/empty/zero/negative
		// behavior is resolved by config.Load). Passed as an explicit pointer so
		// an operator's disable (0) is honored verbatim and never defaulted back
		// to 48h by the backend. It is the TTL the consumer applies to a
		// message's invocation-state hash only AFTER it leaves the PEL; while
		// recoverable the hash stays persistent.
		InvocationRetention: &cfg.InvocationRetention,
		// Schedule occurrences route directly to the runner, bypassing event
		// matching; the runner validates the occurrence against the current
		// template and resolves the handler timeout from it, and stamps the
		// message's real source ID.
		ScheduleRunner: runWorker.InvokeOccurrence,
		// Coordinated deployments fence snapshot-based settlement with the shared
		// desired revision while the broker's atomic ACK/settlement authorization
		// commits; standalone mode has no deployment generation to verify.
		SettlementFence: newDeploymentSettlementFence(st, deploymentEnabled),
	})
}
