package worker

import (
	"context"
	"log/slog"
	"time"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/config"
	"relay/internal/state"
)

type invocationStateCleaner interface {
	CleanupInvocationState(context.Context) (brokernats.StateCleanup, error)
}

func invocationStateCleanupLoop(
	ctx context.Context,
	cleaner invocationStateCleaner,
	retention time.Duration,
	logger *slog.Logger,
) {
	interval := retentionTickInterval(retention)
	logger.Info("Invocation state cleanup: starting", "window", retention, "tick", interval)
	tick := func() {
		cleanupCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		result, err := cleaner.CleanupInvocationState(cleanupCtx)
		if err != nil {
			if ctx.Err() != nil {
				logger.Debug("Invocation state cleanup: interrupted by shutdown", "error", err)
				return
			}
			logger.Warn("Invocation state cleanup: pass failed; will retry next tick", "error", err)
			return
		}
		logger.Debug("Invocation state cleanup: pass complete",
			"scanned", result.Scanned,
			"deleted", result.Deleted,
			"retained", result.Retained,
			"preserved", result.Preserved,
			"purged", result.Purged,
		)
	}
	tick()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tick()
		}
	}
}

// startBackgroundLoops launches the worker-owned background loops and registers
// the loops shutdown barrier. Every loop is tracked by a done channel so the
// barrier can join it before the state DB, runtime manager, and broker backend
// close — a loop must never touch a closed resource.
//
// metricsLoggerDone is the metrics snapshot logger's done channel from
// startMetricsServer; it is nil when METRICS_ADDR is unset. The stats flush
// loop always runs because the registry always exists: persistent stats must
// keep flushing when HTTP exposition is disabled. Source-stream retention runs
// only when its configured window is positive; durable DLQ settlement
// reconciliation always runs, and durable DLQ retention runs only when its
// window is positive.
func startBackgroundLoops(
	ctx context.Context,
	logger *slog.Logger,
	cfg config.Config,
	backend broker.Backend,
	st *state.State,
	statsFlusher *statsFlusher,
	metricsLoggerDone <-chan struct{},
	shutdown *shutdownRegistry,
) {
	var loopDones []<-chan struct{}
	if metricsLoggerDone != nil {
		loopDones = append(loopDones, metricsLoggerDone)
	}

	// Flush the registry into the state database on the fixed cadence. A nil
	// state handle parks the loop until shutdown (nothing to snapshot), keeping
	// shutdown ordering uniform.
	statsDone := make(chan struct{})
	loopDones = append(loopDones, statsDone)
	go func() {
		defer close(statsDone)
		statsLoop(ctx, statsFlusher, statsFlushInterval)
	}()

	// Optional internal source retention (cfg.StreamRetention from
	// REDIS_STREAM_RETENTION, default 24h; unset/empty/zero/negative behavior is
	// resolved by config.Load): a single goroutine periodically trims the
	// configured source with XTRIM MINID ~ ... ACKED so entries older than the
	// window are removed only once every consumer group has acknowledged them.
	// Completely separate from ACK/retry/DLQ semantics. The Relay group is bound
	// into the backend trimmer: group existence and the trim are one atomic
	// script, and a missing group skips the tick rather than letting retention
	// recreate it. On a server that does not support ACKED (pre-8.2) the loop
	// logs and disables itself rather than trimming unsafely.
	if cfg.StreamRetention > 0 {
		retentionDone := make(chan struct{})
		loopDones = append(loopDones, retentionDone)
		go func() {
			defer close(retentionDone)
			// Bind the Relay group in the backend trimmer: it verifies the group
			// and trims in one atomic script, so retention never trims a source
			// whose group was removed between a check and the trim.
			retentionLoop(ctx,
				backend.NewTrimmer(),
				backend.Stream(), cfg.StreamRetention, logger)
		}()
	}

	if cfg.InvocationRetention > 0 {
		if cleaner, ok := backend.(invocationStateCleaner); ok {
			cleanupDone := make(chan struct{})
			loopDones = append(loopDones, cleanupDone)
			go func() {
				defer close(cleanupDone)
				invocationStateCleanupLoop(ctx, cleaner, cfg.InvocationRetention, logger)
			}()
		}
	}

	// Bounded ACK/settlement reconciliation always runs: a crash between a
	// successful source ACK and the PostgreSQL settlement update leaves otherwise
	// undeletable rows behind, so this cannot be gated on DLQ_RETENTION.
	if st != nil {
		settlementDone := make(chan struct{})
		loopDones = append(loopDones, settlementDone)
		go func() {
			defer close(settlementDone)
			dlqSettlementLoop(ctx, st, backend.NewDeliveryInspector(), logger)
		}()
	}

	// Optional durable DLQ retention (cfg.DLQRetention from DLQ_RETENTION,
	// default 7 days; unset/empty/zero/negative behavior is resolved by
	// config.Load): a separate goroutine deletes DLQ rows older than the window
	// from PostgreSQL in bounded batches. It never touches the source stream and
	// never affects ACK-before-DLQ ordering.
	if cfg.DLQRetention > 0 && st != nil {
		dlqRetentionDone := make(chan struct{})
		loopDones = append(loopDones, dlqRetentionDone)
		go func() {
			defer close(dlqRetentionDone)
			dlqRetentionLoop(ctx, st, cfg.DLQRetention, logger)
		}()
	}

	// Join every worker-owned background loop before the resources they use
	// (state DB, runtime manager, broker backend) are closed. A barrier step: once
	// its bound expires it is cancelled and then joined for real, so a loop
	// cannot touch a closed resource even if it ignores cancellation promptly.
	shutdown.register(loopsBarrierStep(loopDones))
}
