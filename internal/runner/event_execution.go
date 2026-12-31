package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"time"

	"relay/internal/app"
	invstate "relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/runtime"
)

// eventDelivery carries the per-delivery inputs shared by event preparation,
// single-handler execution, and outcome aggregation. One value is created per
// Handle call and copied by value across the stages; it is immutable after
// construction. The event map is shared read-only by every concurrently
// dispatched rule: no Runner stage mutates it, and handlers receive marshaled
// bytes rather than the map itself.
type eventDelivery struct {
	ctx             context.Context
	msgID           string
	event           map[string]any
	deliveryAttempt int64
	invState        invstate.State
	hasState        bool
}

// ruleExecutionResult is the single-handler execution stage's observation for
// one matched invocation. It classifies the outcome, carries the error the
// aggregation stage may surface, and records any exhaustion metadata observed
// on a terminal skip (an invocation already exhausted by an earlier delivery).
type ruleExecutionResult struct {
	outcome      invocationOutcome
	err          error
	exhausted    invstate.ExhaustedInvocation
	hasExhausted bool
}

// admissionOutcome classifies a failed pre-claim capacity admission. Parent
// cancellation is an explicit cancellation outcome so no-state aggregation
// cannot settle with unstarted matched work; a genuine slot timeout or
// warm-budget saturation remains an ordinary pending capacity skip.
func admissionOutcome(ctx context.Context) invocationOutcome {
	if lifecycleCancelled(ctx) {
		return outcomeCanceled
	}
	return outcomePendingSkip
}

// executeEventRule runs one matched event rule's single invocation while
// holding a reference to the app's image for the duration of the invocation.
// It reserves and releases the per-app and worker-global concurrency slots and
// its own warm-container permit within THIS call, so a multi-rule message never
// accumulates them across rules. The invocation is claimed only after capacity
// admission, and its outcome is returned for aggregation after the full
// matched-task dispatch rather than returned as a message-level error here.
func (r *Runner) executeEventRule(
	dispatch eventDelivery,
	pf *PreparedApp,
	rule app.EventRule,
	invocation string,
	timeout time.Duration,
	lease *runtime.ImageLease,
) ruleExecutionResult {
	ctx := dispatch.ctx
	msgID := dispatch.msgID
	deliveryAttempt := dispatch.deliveryAttempt
	invState := dispatch.invState
	hasState := dispatch.hasState

	// The per-invocation handler attempt/claim. With invocation state it comes
	// from TryStart (Redis-backed: the persisted attempt advances at the
	// confirmed claim, with a fresh opaque token; execution and its metrics
	// normally follow, but a post-claim crash can spend a claim unexecuted).
	// Without invocation state there is no persisted handler attempt, so it
	// stays the zero claim (explicitly not attributed): the delivery count is
	// NOT reused as a handler attempt count, because deliveries count
	// redeliveries, not executions. The no-state path never calls
	// recordFailure, so it never fabricates an exhaustion/DLQ attribution
	// either.
	var claim invstate.Claim
	// A canceled parent/lifecycle context must stop admitting new work. Check
	// before capacity acquisition because the semaphore's immediate fast path
	// does not consult ctx; return the cancellation outcome without fabricating
	// a handler failure so failure identity is unchanged. This applies to
	// no-state callers too, not only the durable claim path.
	if lifecycleCancelled(ctx) {
		r.log.Debug("App handler: lifecycle canceled before admission; leaving pending",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
			"delivery_attempt", int(deliveryAttempt),
		)
		return ruleExecutionResult{outcome: outcomeCanceled}
	}
	// Reserve the per-app and worker-global concurrency slots BEFORE TryStart,
	// so a blocked invocation is never counted as an attempt and does not
	// persist state. reserveSlots acquires the per-app semaphore first and the
	// global semaphore second, each with its own up-to-slotWait wait, so a
	// waiter for one app's capacity holds no global slot; warm admission can
	// then add warmAdmitWait, so the total wait may approach 60s + the warm
	// wait —
	// enough to overlap MinPendingIdle and let a reclaim redeliver this
	// still-waiting message. That overlap is safe: TryStart is the only
	// admission point and runs AFTER capacity is reserved, and invocation state
	// prevents a concurrent second execution, so a reclaim cannot run the
	// invocation while this delivery still waits. On a timeout this path claims
	// nothing (pre-claim): it records no retry, ACKs nothing, and leaves the
	// message pending in the PEL for reclaim. The slots are released via defer
	// as soon as THIS invocation finishes.
	releaseSlots, waited := r.reserveSlots(
		ctx, pf.fn.Name, pf.fn.Template.Concurrency,
	)
	if releaseSlots == nil {
		// No slot freed in time: skip this invocation without marking it
		// failed, leave the message pending (reclaim replays it later).
		r.log.Debug("App handler: concurrency slot wait timed out; leaving pending",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
			"delivery_attempt", int(deliveryAttempt),
		)
		return ruleExecutionResult{outcome: admissionOutcome(ctx)}
	}
	if waited {
		r.log.Debug("App handler: waiting for concurrency slot",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
			"delivery_attempt", int(deliveryAttempt),
		)
	}
	defer releaseSlots()
	// Pre-admit the worker-global warm-container budget (MAX_WARM_CONTAINERS)
	// BEFORE TryStart, so a saturated warm budget leaves the invocation pending
	// (backpressure) without claiming a handler attempt or charging a retry.
	// The permit is consumed by the container Execute creates (released on its
	// discard) or released unused here when Execute reuses an idle container;
	// the deferred Release below is the safety net for the paths that do not
	// reach Execute.
	warmCtx, warmOK := r.admitWarm(ctx, pf)
	if !warmOK {
		r.log.Debug("App handler: warm-container budget saturated; leaving pending",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
			"delivery_attempt", int(deliveryAttempt),
		)
		return ruleExecutionResult{outcome: admissionOutcome(ctx)}
	}
	warmPermit := runtime.WarmPermitFrom(warmCtx)
	defer warmPermit.Release()
	// A lifecycle cancellation that landed while this invocation waited for
	// capacity must not claim an attempt or start a handler: with no claim there
	// is no retry budget or exhaustion to charge, and the message is left
	// pending for a live consumer after restart (satisfying "shutdown leaves
	// messages pending, not counted as attempts"). The concurrency slots and
	// warm permit acquired above are released by the deferred releases on this
	// return path. This check is deliberately BEFORE TryStart: a cancellation
	// that races an already-confirmed claim is PRESERVED (the claim is spent,
	// never rolled back) and handled by recordFailure's cancellation gate below.
	// It applies without invocation state too, so a canceled parent context
	// never starts handler work even when admission raced the cancellation.
	if lifecycleCancelled(ctx) {
		r.log.Debug("App handler: lifecycle canceled before claim; leaving pending without claiming an attempt",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
			"delivery_attempt", int(deliveryAttempt),
		)
		return ruleExecutionResult{outcome: outcomeCanceled}
	}
	// Claim the invocation for this execution before running it. TryStart
	// atomically persists an absolute running deadline (the claim protection
	// horizon: handler timeout plus Relay's bounded preparation), the attempt,
	// and a fresh claim token, and returns started=false when the invocation is
	// already complete (handled above), exhausted, or protected by an active
	// attempt deadline or a retry backoff — this or another replica may be
	// executing it, or it is waiting out its backoff, so we must not run it
	// concurrently. The IsComplete check above is the fast path that avoids a
	// script call on completed invocations; TryStart's own read also covers
	// "ok" and the same case, so the two are consistent.
	if hasState {
		started, startClaim, wait, startErr := invState.TryStart(
			invocation, claimProtectionHorizon(timeout),
		)
		if startErr != nil {
			// The claim outcome is unknown (Redis/transport or
			// token-generation error): do NOT run the handler (an ambiguous
			// claim could race a replica that won the same claim) and leave the
			// message pending so a later delivery retries the claim. No handler
			// attempt was confirmed, so the claim stays zero and no
			// retry/exhaustion accounting happens here. The returned error wraps
			// ErrInvocationNotEligible (the stream's pending/no-ACK contract)
			// plus the distinct ErrInvocationClaimUnconfirmed sentinel so the
			// aggregate can surface a claim failure separately from an ordinary
			// protected skip.
			r.log.Warn("App handler: claim failed (outcome unknown); leaving pending without executing",
				"app", pf.fn.Name,
				"handler", rule.Handler,
				"message_id", msgID,
				"error", startErr,
			)
			return ruleExecutionResult{
				outcome: outcomePendingSkip,
				err: fmt.Errorf("%w: %v: %w: %w",
					invstate.ErrInvocationNotEligible, invocation,
					invstate.ErrInvocationClaimUnconfirmed, startErr),
			}
		}
		if !started {
			// The slot is released by the deferred releaseSlots before the next
			// rule acquires.
			if wait > 0 {
				// Protected by an active running deadline or a retry backoff.
				// The message must stay pending (the protected invocation may
				// still complete or fail on its own), so this is a "not
				// eligible" skip, not a completion.
				r.log.Debug("App handler: not eligible for event (running or waiting for retry); leaving pending",
					"app", pf.fn.Name,
					"handler", rule.Handler,
					"message_id", msgID,
					"handler_attempt", startClaim.Attempt,
					"next_attempt_in", wait,
				)
				return ruleExecutionResult{outcome: outcomePendingSkip}
			}
			// Terminal (complete or exhausted): never execute again. An
			// exhausted invocation must still drive the message-level DLQ
			// decision, so a redelivery after a failed DLQ write or XACK routes
			// to the DLQ again instead of being acknowledged as complete.
			result := ruleExecutionResult{outcome: outcomeTerminalSkip}
			if startClaim.Attempt > 0 {
				result.exhausted = invstate.ExhaustedInvocation{
					App:      pf.fn.Name,
					Handler:  rule.Handler,
					Attempts: startClaim.Attempt,
				}
				result.hasExhausted = true
			}
			r.log.Debug("App handler: terminal for event; skipping",
				"app", pf.fn.Name,
				"handler", rule.Handler,
				"message_id", msgID,
				"handler_attempt", startClaim.Attempt,
			)
			return result
		}
		claim = startClaim
	}
	return r.executeClaimedEventRule(
		dispatch, pf, rule, invocation, timeout, lease, warmCtx,
		hasState, claim, nil, false, nil,
	)
}

// executeClaimedEventRule performs the post-claim portion of one event rule:
// it opens the invocation wall scope, serializes the event, resolves (or uses
// pre-resolved) per-invocation env, runs the handler inside the panic boundary,
// and records completion/failure. The caller owns every admission resource
// (slots, runtime reservation, warm permit, image lease) and releases it.
func (r *Runner) executeClaimedEventRule(
	dispatch eventDelivery,
	pf *PreparedApp,
	rule app.EventRule,
	invocation string,
	timeout time.Duration,
	lease *runtime.ImageLease,
	invokeParent context.Context,
	hasState bool,
	claim invstate.Claim,
	preResolvedEnv []string,
	hasPreResolvedEnv bool,
	preEnvErr error,
) ruleExecutionResult {
	ctx := dispatch.ctx
	msgID := dispatch.msgID
	event := dispatch.event
	deliveryAttempt := dispatch.deliveryAttempt
	invState := dispatch.invState
	handlerAttempt := claim.Attempt
	// Start the invocation's single bounded wall scope immediately after the
	// confirmed claim, BEFORE Relay resolves the per-invocation env/secrets.
	// Secret resolution is Relay-owned preparation and runs inside this scope's
	// infrastructure allowance, so a stalled provider is cancelled by the same
	// horizon the claim protects; the handler's own clock still starts only at
	// dispatch.
	invokeCtx, cancel := invocationExecutionContext(invokeParent, timeout)
	defer cancel()
	// The claimed attempt has begun: the TryStart above (or the absence of
	// invocation state, for direct callers) claimed it and the slots are held.
	// The persisted attempt advances at that claim; execution normally follows
	// immediately, but a crash (or the create-time budget race) after the claim
	// can leave it spent unexecuted. This is where last_execution_at is stamped
	// — once per claimed attempt, retries included — and the skip branches
	// returned above never reach it.
	r.metrics.SetAppTimestamp(pf.fn.Name, metrics.AppTimestampExecution, time.Now().Unix())
	r.log.Debug("App rule: matched event",
		handlerLogFields(
			hasState, pf.fn.Name, rule.Handler, msgID, handlerAttempt,
			deliveryAttempt,
		)...,
	)
	eventJSON, err := json.Marshal(event)
	if err != nil {
		// The invocation was already claimed (deferred-released) but will not
		// execute: this is a failed attempt, so count the handler failure,
		// schedule a retry (or exhaust), then CONTINUE to the next matching
		// rule so each independent invocation gets its own failed attempt. The
		// failure telemetry is charged only for a CONFIRMED claim (hasState): a
		// no-state caller never claimed an attempt, so its marshal failure stays
		// telemetry-free.
		if hasState {
			r.recordHandlerFailure(pf.fn.Name, rule.Handler, 0)
			outcome, failErr := r.recordFailure(
				ctx, invState, invocation, claim, rule.Retries,
				pf.fn.Name, rule.Handler, msgID, err,
			)
			return ruleExecutionResult{outcome: outcome, err: failErr}
		}
		return ruleExecutionResult{
			outcome: outcomeRetryable,
			err: fmt.Errorf("app %q handler %q: marshal event: %w",
				pf.fn.Name, rule.Handler, err),
		}
	}
	// Resolve the template's env values and secret references into the
	// per-invocation extra env, immediately before container creation and
	// inside the invocation wall scope. Secret values are resolved per
	// execution (never cached on Prepared, never in the fingerprint), so
	// rotating a secret value never requires a rebuild. The resolution has its
	// own bounded preparation deadline (cancelled with the wall scope), so a
	// stalled provider cannot outlive the claim horizon or consume the
	// handler's clock. A resolution failure is a failed attempt (the invocation
	// was already claimed by TryStart), so it flows through the same
	// retry/exhaustion machinery as an execution failure and, like marshal
	// failures, does not short-circuit the remaining rules. The error names the
	// secret REFERENCE only — never any value.
	extraEnv := preResolvedEnv
	if preEnvErr != nil {
		// A claimed attempt whose pre-resolved managed invocation environment
		// failed (for example a missing secret or a stalled provider) keeps the
		// exact failed-attempt semantics: a confirmed claim is charged once with
		// zero execution time and routed through retry/exhaustion. The error
		// names the secret reference only.
		if hasState {
			r.recordHandlerFailure(pf.fn.Name, rule.Handler, 0)
			outcome, failErr := r.recordFailure(
				ctx, invState, invocation, claim, rule.Retries,
				pf.fn.Name, rule.Handler, msgID, preEnvErr,
			)
			return ruleExecutionResult{outcome: outcome, err: failErr}
		}
		return ruleExecutionResult{
			outcome: outcomeRetryable,
			err: fmt.Errorf("app %q handler %q: %w",
				pf.fn.Name, rule.Handler, preEnvErr),
		}
	}
	if !hasPreResolvedEnv {
		extraEnv, err = r.resolveInvocationExtraEnv(invokeCtx, pf.fn.Template)
		if err != nil {
			// A claimed attempt that cannot resolve its env/secret references is a
			// failed attempt with zero execution time: count the handler failure
			// (only for a confirmed claim, as above), then drive the same
			// retry/exhaustion machinery as an execution failure.
			if hasState {
				r.recordHandlerFailure(pf.fn.Name, rule.Handler, 0)
				outcome, failErr := r.recordFailure(
					ctx, invState, invocation, claim, rule.Retries,
					pf.fn.Name, rule.Handler, msgID, err,
				)
				return ruleExecutionResult{outcome: outcome, err: failErr}
			}
			return ruleExecutionResult{
				outcome: outcomeRetryable,
				err: fmt.Errorf("app %q handler %q: %w",
					pf.fn.Name, rule.Handler, err),
			}
		}
	}
	// Stamp the invocation's diagnostic metadata into the context so the
	// executor can attach it as container labels. This keeps the Executor
	// interface (and every test fake) unchanged.
	eventID, eventName := eventFields(event)
	invokeCtx = runtime.WithRunMeta(invokeCtx, runtime.RunMeta{
		Type:      runtime.ContainerTypeEvent,
		App:       pf.fn.Name,
		Handler:   rule.Handler,
		MessageID: msgID,
		EventID:   eventID,
		EventName: eventName,
		NodeID:    r.nodeID,
		Image:     toImage(pf),
	})
	// Stamp the handler-visible execution identity. Any source broker
	// message ID anchors a deterministic request ID, so it survives retries,
	// redeliveries, and restarts even when this delivery has no invocation
	// state; only an execution without a broker identity gets a fresh ID. The
	// attempt is the confirmed claim and stays 1 without one (the Redis
	// delivery count is never an attempt), while maxAttempts is the rule's
	// configured initial-plus-retries budget.
	requestID := stateFreeRequestID()
	if msgID != "" {
		requestID = brokerRequestID(requestIDSourceEvent, msgID, pf.fn.Name, rule.Handler)
	}
	attempt := handlerAttempt
	if !hasState {
		attempt = 1
	}
	invokeCtx = runtime.WithHandlerContext(invokeCtx, newHandlerContext(
		requestID, pf.fn.Name, rule.Handler, msgID,
		attempt, 1+rule.Retries,
	))
	start := time.Now()
	panicked, panicValue, err := r.runInvocation(
		pf, invokeCtx, cancel, rule.Handler, eventJSON, extraEnv, lease,
		invocationTrace{
			state:      invState,
			invocation: invocation,
			attempt:    handlerAttempt,
		},
	)
	elapsed := time.Since(start)
	if panicked {
		// A panicking execution is a misbehaving handler, not a healthy
		// failure: log the panic value and the full stack so the bug is visible
		// and attributable, then funnel it through the SAME failure branch
		// below (metrics + recordFailure) so retry and exhaustion accounting
		// stay per-invocation.
		r.log.Error("App handler: PANICKED for event",
			append(handlerLogFields(
				hasState, pf.fn.Name, rule.Handler, msgID,
				handlerAttempt, deliveryAttempt,
			),
				"panic_value", fmt.Sprintf("%v", panicValue),
				"stack", string(debug.Stack()),
			)...,
		)
	}
	if warmSaturated(err) {
		// The container could not be created because the global warm budget
		// saturated at create time (a race between admission and the actual
		// create). This is BACKPRESSURE, not a handler failure: no failure,
		// retry, or DLQ accounting is charged and the message stays pending.
		// The attempt claimed by TryStart above IS nonetheless spent — this is
		// the accepted claim-before-execute window (the same one a crash
		// between the claim and the handler start falls in): the claimed
		// running marker's deadline simply elapses, and a later delivery claims
		// the NEXT attempt. Pre-claim backpressure (a slot timeout or a
		// saturated warm-budget admission above) never reaches a claim and so
		// spends nothing. Nothing here exhausts: the eventual DLQ still needs a
		// later attempt to actually run and fail.
		r.log.Debug("App handler: warm-container budget saturated at create; leaving pending",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
		)
		return ruleExecutionResult{outcome: outcomePendingSkip}
	}
	if reservationLost(err) {
		// The runtime reservation was invalidated or did not match the target
		// resolved after the claim (for example the tag moved between admission
		// and execution). No container was evicted or reused: the claim is spent
		// and left recoverable, and no handler failure/retry is charged.
		r.log.Debug("App handler: execution reservation invalidated; leaving pending",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
		)
		return ruleExecutionResult{outcome: outcomePendingSkip}
	}
	if err != nil {
		// Count the failed attempt through the shared helper (elapsed execution
		// time), so this path attributes exactly the same metrics as the
		// schedule/manual invocation paths.
		r.recordHandlerFailure(pf.fn.Name, rule.Handler, elapsed)
		r.log.Warn("App handler: execution failed for event",
			append(handlerLogFields(
				hasState, pf.fn.Name, rule.Handler, msgID,
				handlerAttempt, deliveryAttempt,
			),
				"duration", elapsed,
				"reason", err,
			)...,
		)
		// Record the failure and decide retry vs exhaustion. This is the
		// per-invocation retry driver: a retryable failure schedules a backoff
		// and counts function_retries_total; an exhausted attempt marks the
		// invocation terminal and counts function_dlq_total. The message-level
		// DLQ decision (whether EVERY matched invocation is terminal) is left
		// to Handle's end-of-loop aggregate, so an invocation may exhaust while
		// others still run.
		if hasState {
			outcome, failErr := r.recordFailure(
				ctx, invState, invocation, claim, rule.Retries,
				pf.fn.Name, rule.Handler, msgID, err,
			)
			return ruleExecutionResult{outcome: outcome, err: failErr}
		}
		// No invocation state (direct callers/tests): every failure counts as a
		// retry driver, but there is no Redis-backed attempt count to decide
		// exhaustion — so no DLQ attribution here either. The DLQ metric is
		// only meaningful with invocation state, where exhaustion is actually
		// persisted and observable.
		r.metrics.IncLabels(metrics.MetricFunctionRetries,
			[]metrics.Label{{Name: "app", Value: pf.fn.Name}})
		return ruleExecutionResult{outcome: outcomeRetryable, err: err}
	}
	// Record the invocation as completed so a redelivery skips it. This happens
	// BEFORE the success metrics so a crash between the side effect and
	// MarkComplete re-runs the handler (at-least-once; the handler must remain
	// idempotent). The completion is CASed on this attempt's claim; a refusal
	// (the marker was re-claimed by a newer token, or is already terminal
	// exhausted) means this delivery does not own the invocation's resolution,
	// so treat it as unresolved: leave the message pending (never ACK a
	// superseded claim's outcome) and let the newer claim or terminal state
	// drive the decision on a later delivery.
	if hasState {
		if !invState.MarkComplete(invocation, claim) {
			r.log.Warn("App handler: completion superseded; leaving pending",
				"app", pf.fn.Name,
				"handler", rule.Handler,
				"message_id", msgID,
				"handler_attempt", handlerAttempt,
			)
			return ruleExecutionResult{outcome: outcomePendingSkip}
		}
	}
	r.recordHandlerSuccess(pf.fn.Name, rule.Handler, elapsed)
	r.log.Info("App handler: executed for event",
		append(handlerLogFields(
			hasState, pf.fn.Name, rule.Handler, msgID, handlerAttempt,
			deliveryAttempt),
			"duration", elapsed,
		)...,
	)
	return ruleExecutionResult{outcome: outcomeExecuted}
}

// executeEventTasks is the shared worker-pool execution entry for one
// scheduling-admitted event task. The scheduler has already reserved the
// task's logical slots and, when the executor supports it, exact runtime
// capacity; the worker performs any legacy warm admission, checks cancellation
// and the real admission deadline, claims the durable attempt via the existing
// TryStart, and executes inside the single panic boundary. The worker's defer
// releases every admission resource, including an unused replacement
// reservation that must never evict before Execute consumes it.
func (r *Runner) executeEventTasks(task *eventTask) ruleExecutionResult {
	dispatch := task.batch.dispatch
	ctx := dispatch.ctx
	msgID := dispatch.msgID
	invState := dispatch.invState
	hasState := dispatch.hasState
	pf := task.pf
	rule := task.rule
	invocation := task.invocation
	timeout := task.timeout

	if lifecycleCancelled(ctx) || r.isClosed() {
		r.log.Debug("App handler: lifecycle canceled before admission; leaving pending",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
			"delivery_attempt", int(dispatch.deliveryAttempt),
		)
		return ruleExecutionResult{outcome: outcomeCanceled}
	}
	if task.expired(time.Now()) {
		return ruleExecutionResult{outcome: outcomePendingSkip}
	}

	invokeParent := ctx
	if task.reservation == nil && task.reserver == nil {
		// Legacy/fake executors receive the original blocking warm-budget
		// admission inside the worker after logical slots are held, bounded by
		// the task's real admission deadline.
		warmParent := ctx
		var cancelAdmission context.CancelFunc
		if deadline := task.currentDeadline(); !deadline.IsZero() {
			warmParent, cancelAdmission = context.WithDeadline(ctx, deadline)
		} else {
			warmParent, cancelAdmission = context.WithCancel(ctx)
		}
		defer cancelAdmission()
		warmCtx, warmOK := r.admitWarm(warmParent, pf)
		if !warmOK {
			if lifecycleCancelled(ctx) || r.isClosed() {
				return ruleExecutionResult{outcome: outcomeCanceled}
			}
			r.log.Debug("App handler: warm-container budget saturated; leaving pending",
				"app", pf.fn.Name,
				"handler", rule.Handler,
				"message_id", msgID,
				"delivery_attempt", int(dispatch.deliveryAttempt),
			)
			return ruleExecutionResult{outcome: outcomePendingSkip}
		}
		// The admission deadline bounds only the warm-permit wait. Re-attach
		// the acquired permit to the original delivery context so the
		// post-claim invocation wall scope derives from the delivery/handler
		// timeout, never from the shorter admission deadline.
		invokeParent = ctx
		if permit := runtime.WarmPermitFrom(warmCtx); permit != nil {
			defer permit.Release()
			invokeParent = runtime.WithWarmPermit(ctx, permit)
		}
		// A lifecycle cancellation or deadline that landed while waiting for
		// warm admission must not claim an attempt.
		if lifecycleCancelled(ctx) || r.isClosed() {
			return ruleExecutionResult{outcome: outcomeCanceled}
		}
		if task.expired(time.Now()) {
			return ruleExecutionResult{outcome: outcomePendingSkip}
		}
	} else if task.reservation != nil {
		invokeParent = runtime.WithExecutionReservation(ctx, task.reservation)
	}

	if lifecycleCancelled(ctx) || r.isClosed() {
		r.log.Debug("App handler: lifecycle canceled before claim; leaving pending without claiming an attempt",
			"app", pf.fn.Name,
			"handler", rule.Handler,
			"message_id", msgID,
			"delivery_attempt", int(dispatch.deliveryAttempt),
		)
		return ruleExecutionResult{outcome: outcomeCanceled}
	}
	if task.expired(time.Now()) {
		return ruleExecutionResult{outcome: outcomePendingSkip}
	}

	var claim invstate.Claim
	if hasState {
		started, startClaim, wait, startErr := invState.TryStart(
			invocation, claimProtectionHorizon(timeout))
		if startErr != nil {
			r.log.Warn("App handler: claim failed (outcome unknown); leaving pending without executing",
				"app", pf.fn.Name,
				"handler", rule.Handler,
				"message_id", msgID,
				"error", startErr,
			)
			return ruleExecutionResult{
				outcome: outcomePendingSkip,
				err: fmt.Errorf("%w: %v: %w: %w",
					invstate.ErrInvocationNotEligible, invocation,
					invstate.ErrInvocationClaimUnconfirmed, startErr),
			}
		}
		if !started {
			if wait > 0 {
				r.log.Debug("App handler: not eligible for event (running or waiting for retry); leaving pending",
					"app", pf.fn.Name,
					"handler", rule.Handler,
					"message_id", msgID,
					"handler_attempt", startClaim.Attempt,
					"next_attempt_in", wait,
				)
				return ruleExecutionResult{outcome: outcomePendingSkip}
			}
			result := ruleExecutionResult{outcome: outcomeTerminalSkip}
			if startClaim.Attempt > 0 {
				result.exhausted = invstate.ExhaustedInvocation{
					App:      pf.fn.Name,
					Handler:  rule.Handler,
					Attempts: startClaim.Attempt,
				}
				result.hasExhausted = true
			}
			r.log.Debug("App handler: terminal for event; skipping",
				"app", pf.fn.Name,
				"handler", rule.Handler,
				"message_id", msgID,
				"handler_attempt", startClaim.Attempt,
			)
			return result
		}
		claim = startClaim
	}

	return r.executeClaimedEventRule(
		dispatch, pf, rule, invocation, timeout, task.lease, invokeParent,
		hasState, claim, task.extraEnv, task.envPrepared, task.envErr,
	)
}
