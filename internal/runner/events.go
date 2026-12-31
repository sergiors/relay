package runner

import (
	"context"
	"fmt"
	"time"

	"relay/internal/delivery"
	invstate "relay/internal/invocation"
	"relay/internal/runtime"
)

// invocationOutcome classifies what one delivery round did for a single matched
// invocation. The single-handler execution stage returns one of these per
// invocation so Handle can aggregate the per-invocation outcomes AFTER all
// matched work is dispatched and joined (see Handle's doc comment), rather than
// fail-fast on the first failure on the state-carrying path. outcomeRetryable and outcomeExhausted are produced by
// recordFailure; the skip outcomes are produced by the TryStart/slot paths and
// terminal checks.
type invocationOutcome int

const (
	// outcomeExecuted means the handler ran and returned success (the invocation
	// was marked complete).
	outcomeExecuted invocationOutcome = iota
	// outcomeTerminalSkip means the invocation was skipped because it is already
	// terminal: complete or exhausted (never eligible again). Exhausted skips are
	// distinguishable from complete skips by the existing marker's attempt
	// count (>0).
	outcomeTerminalSkip
	// outcomePendingSkip means the invocation was skipped because it is protected
	// (running or waiting out a retry backoff) or its concurrency slot timed out:
	// it is unresolved, so the message must stay pending (never ACKed).
	outcomePendingSkip
	// outcomeCanceled means the parent/lifecycle context was canceled before the
	// invocation was admitted or started. It is unresolved and leaves the message
	// pending; unlike a capacity pending skip, it takes precedence over prior
	// successes so a canceled delivery never settles with matched tasks unstarted.
	outcomeCanceled
	// outcomeRetryable means the invocation failed a retryable attempt: a retry
	// backoff was scheduled and the message must stay pending for a later retry.
	outcomeRetryable
	// outcomeExhausted means the invocation failed its last attempt: it was
	// marked exhausted (terminal) and, if every other matched invocation is also
	// terminal, the message routes to the DLQ.
	outcomeExhausted
)

// runInvocation runs one rule's handler while holding a reference to the
// app's image for the duration of the invocation, converting an
// executor/runtime panic into a failed-attempt error instead of letting it
// escape Handle and kill the worker. This is the single panic boundary for
// message processing: panics inside executor/runtime code are a misbehaving
// execution (isolated, retried via the normal pending/reclaim flow), while
// panics elsewhere (startup, reconciler, Redis client) stay fatal and visible.
//
// The invocation context's cancel is deferred here so it always runs, even when
// the executor panics: without this, a panic that unwinds past the call site
// would skip the explicit cancel() and leak the context's timer until it fired
// on its own. executeWithRefs's own defers (image refcount release) run during
// panic unwinding BEFORE the recover here, so the image reference is never
// leaked; the returned panic value is logged by the caller.
func (r *Runner) runInvocation(
	pf *PreparedApp,
	invokeCtx context.Context,
	cancel context.CancelFunc,
	handler string,
	eventJSON []byte,
	extraEnv []string,
	lease *runtime.ImageLease,
	trace invocationTrace,
) (panicked bool, panicValue any, err error) {
	// The end-to-end invocation span, shared by the event-rule, schedule, and
	// manual paths (all funnel through here). It is a child of the delivery
	// (or replay/manual operation) context, and its span context is propagated
	// into the executor so the runtime's runtime.execute/acquire/invoke children
	// nest beneath it. RunMeta and the timeout already stamped on invokeCtx are
	// inherited.
	//
	// Retry lineage: a new attempt links to the PREVIOUS attempt's stored span
	// reference (when one was persisted) and then records its own span context
	// so a later retry, even after a worker restart, can link back to it. The
	// link is not a parent: every attempt is a distinct function.invoke span
	// (usually sharing the original upstream trace through the delivery context)
	// while the link records the causal retry chain across attempts. Recording
	// only ever persists the compact traceparent/tracestate lineage, never
	// baggage, and a state-free caller (manual/replay) records nothing.
	var runtimeName string
	if pf != nil && pf.fn.Template != nil {
		runtimeName = pf.fn.Template.Runtime
	}
	var fnName string
	if pf != nil {
		fnName = pf.fn.Name
	}
	spanCtx, span := startInvocationSpan(
		invokeCtx, fnName, handler, runtimeName, trace.spanOpts()...)
	trace.record(span.SpanContext())
	defer func() {
		if panicked {
			finishInvocationSpan(span, fmt.Errorf("executor panic: %v", panicValue))
			return
		}
		finishInvocationSpan(span, err)
	}()
	defer cancel()
	defer func() {
		if pv := recover(); pv != nil {
			panicked = true
			panicValue = pv
			err = fmt.Errorf("executor panic: %v", pv)
		}
	}()

	return false, nil, r.executeWithRefs(
		pf, spanCtx, handler, eventJSON, extraEnv, lease)
}

// Handle evaluates the event against all loaded apps and executes every
// matching rule's handler. It returns nil only when every invocation succeeded
// (or nothing matched); otherwise it returns an error so the stream layer does
// not acknowledge the message.
//
// At-least-once semantics: Handle returns an error after partial successes, so
// a retried message re-runs the handlers that already succeeded. The event
// classification counters (events_received/matched/unmatched_total) are NOT
// delivery-attempt counters: each logical event is classified exactly once
// across redeliveries/retries via an atomic claim in the message's
// invocation-state hash (see invstate.State.ClaimClassification). A
// handler failure stays in the matched class. Handle does NOT claim
// exactly-once execution: redeliveries re-run whatever is not yet recorded as
// complete, and the handlers must stay idempotent.
//
// Aggregate, per-invocation semantics: a single Redis message can match multiple
// "<app>/<handler>" invocations, and each is tracked independently in the
// per-message invocation-state hash. Every eligible matching invocation gets its
// own attempt on each delivery regardless of the others' outcomes: a failure in one
// handler does NOT prevent other matching handlers from running. With invocation
// state, multiple matched rules execute through a bounded per-event concurrent
// dispatcher (bounded by the worker-global invocation cap, never one goroutine
// per match); a single match takes a direct fast path and zero matches remain
// unchanged. The event payload and pinned snapshot are shared read-only across
// dispatches. Each task's result is written to its own index and all started
// work is joined before outcomes are aggregated in original match order,
// independent of completion order. Without invocation state, direct callers keep
// the sequential fail-fast path (the first retryable failure returns immediately
// and later handlers do not start); parent cancellation stops admission and
// keeps the delivery pending. Handle then aggregates the per-invocation
// outcomes into the message-level return contract below.
//
// Invocation state: when the stream layer injects an InvocationState into ctx
// (see invocation.WithState), Handle skips any matching invocation whose
// "<app>/<handler>" ID is already recorded as completed on a previous
// delivery, is protected by an active attempt deadline or a retry backoff (a
// running or next_attempt_at marker whose persisted deadline has not yet passed
// — this or another replica may be executing it, or it is waiting out its
// backoff), or is exhausted (terminal). Skipped invocations are not executions:
// they do not touch the handler_* or function_* metrics.
// app_events_matched_total still counts the app as engaged (it
// matched), which is attribution, not execution counting. When no invocation
// state is present (direct Handle callers/tests, or invocation tracking
// disabled) Handle keeps the sequential fail-fast path: it runs matching
// handlers in match order and returns the first failure's plain error
// immediately, with no invocation wrapping or DLQ attribution. Parent
// cancellation stops admission of later handlers and keeps the delivery
// pending.
//
// The per-invocation attempt is claimed (TryStart) only AFTER the concurrency
// slots and the warm-container budget are admitted, so a capacity rejection
// spends no attempt. The claim is the persisted attempt boundary: a crash after
// a confirmed claim but before the handler runs spends that attempt when its
// running deadline later elapses. The configured retry budget bounds normal
// failing executions but does not cap admitted claims across repeated crashes, so
// the persisted count can exceed 1+retries before any real failure (see
// internal/broker/redis/doc.go). TryStart itself never exhausts, though: exhaustion is
// recorded here only when a later attempt actually runs and fails with the
// persisted count already at or above 1+retries, so a crash alone cannot DLQ a
// message.
//
// Pending desired generations: the registry can hold, beside the active set, a
// PENDING desired template for a valid generation that is being prepared but is
// not yet runnable (see Registry.SetPending). Pending rules are MATCHED — they
// engage their app and keep the message pending as unavailable — but they never
// execute, claim a TryStart, exhaust, ACK, or DLQ. This closes the event-loss
// window during preparation: a delivery that matches ONLY a pending rule (a
// brand-new app before its first image, or a new rule not yet in the active
// generation) is matched-but-unavailable rather than unmatched, so it is never
// ACKed away. A pending rule whose invocation is ALSO matched by the active
// generation is deduped by "<app>/<handler>": the active generation executes it
// and it is not separately held. When the new generation is installed (or the
// app is removed/invalidated) the pending entry is cleared atomically with the
// registry mutation.
//
// Return contract (with invocation state, aggregated after dispatched work joins),
// in precedence order:
//   - a wrapped invstate.ErrInvocationNotEligible containing
//     invstate.ErrInvocationClaimUnconfirmed when any matched invocation's
//     TryStart claim outcome was unknown (a store/transport error). The claim
//     failure is surfaced ahead of every other outcome: the handler did not
//     run, no retry accounting happened, and the message stays pending (never
//     ACKed or DLQ'd).
//   - a plain (retryable) error when any matched invocation had a retryable
//     failure this delivery — regardless of other invocations' outcomes — so
//     the message stays pending and is retried. The first such error is returned.
//   - a wrapped runner.ErrAppUnavailable when at least one MATCHED
//     invocation belongs to a configured app whose image is not currently
//     built and that invocation has not already completed. Such an event is
//     MATCHED, never unmatched, but the invocation cannot run this delivery: the
//     message stays pending (not ACKed, and not DLQ'd solely for
//     unavailability). No handler attempt is claimed and no handler counter is
//     touched, because no handler ran. A later delivery — once the app is
//     rebuilt and available again — completes the outstanding invocation.
//   - a wrapped invstate.ErrInvocationNotEligible when any matched invocation
//     was skipped pending this delivery — protected (running or waiting out a
//     retry backoff), rejected for capacity before TryStart (per-app slot
//     timeout or saturated warm-container budget), superseded by a newer claim,
//     or lifecycle-cancelled before claim — OR when exhaustion was observed but
//     its terminal verification or metadata is incomplete (allMatchedTerminal
//     could not confirm terminal state, or no complete exhaustion metadata was
//     collected). A pending skip keeps the message pending even when other
//     invocations executed successfully this same call: an unresolved
//     invocation must never be ACKed or dead-lettered with partial metadata.
//     The stream layer treats this as no ACK and no DLQ; leave the message
//     pending so a later delivery can resolve every invocation.
//   - a wrapped invstate.ErrInvocationExhausted (as
//     *invstate.HandlerExhaustedError with non-empty Invocations) only when no
//     claim failure, retryable failure, outstanding unavailable match, or
//     pending skip occurred this delivery, EVERY invocation in the CURRENT
//     matched set is terminal (complete or exhausted), and complete exhaustion
//     metadata was collected for the exhausted invocations. The whole message
//     is terminal, so the stream layer routes it to the DLQ with one
//     correctly-attributed entry per exhausted invocation. This also covers a
//     redelivery whose matched invocation is already marked exhausted by an
//     earlier delivery (e.g. a failed DLQ write or post-DLQ XACK left the
//     message pending): TryStart reports the terminal marker, its metadata is
//     collected from the current match, and the message is re-routed rather
//     than returned nil and ACKed without a DLQ entry. Exhaustion metadata is
//     collected only from the CURRENT matched set; a prior marker for an app or
//     handler no longer matched is not enumerated here. The shared processing
//     path performs one bounded historical exhaustion recovery pass over durable
//     invocation state before settlement and merges uncovered terminal exhausted
//     obligations into the dead-letter set; unresolved or malformed state keeps
//     the delivery pending.
//   - nil when every matched invocation is complete (or nothing matched), so the
//     stream layer ACKs the message.
//
// Matching eligibility: after matching, Handle records the current matched set
// (active, unavailable, and pending-desired rules all included) on the delivery
// context. The broker adapter applies this snapshot atomically at settlement to
// retire elapsed complete or unprotected markers for invocations no longer
// matched. Absence from the snapshot never infers removal from absent execution;
// an entry without evaluable rules marks the snapshot incomplete so nothing is
// retired, and protected claims plus exhausted obligations are preserved. The
// snapshot also carries the registry deployment generation and its convergence
// attestation; TryStart stamps the admitting generation into durable marker
// state so settlement can refuse cross-generation retirement from a stale node.
//
// Panic boundary: each invocation's execution runs inside runInvocation, which
// recovers an executor/runtime panic and converts it into a normal failed
// attempt (see runInvocation). A panicking execution is therefore isolated and
// retried via the same failure/backoff/exhaustion machinery as any other
// failure — it never escapes Handle to kill the worker. The image refcount is
// still released (executeWithRefs's defer runs during unwinding) and the
// invocation's context cancel is deferred so no timer leaks. Panics elsewhere
// (startup, reconciler, Redis client) are not recovered here and stay fatal.
func (r *Runner) Handle(
	ctx context.Context, msgID string, event map[string]any,
) error {
	// Best-effort delivery attempt, defaulting to 1 when the stream did not set
	// it (e.g. when the runner is driven directly in tests). It is the delivery
	// attempt used for logging; without invocation state the handler attempt is
	// unknown, so the delivery attempt is logged instead.
	deliveryAttempt := delivery.AttemptFrom(ctx)
	// Best-effort invocation state, absent when the stream did not inject it
	// (direct Handle callers/tests, or invocation tracking disabled).
	invState, hasState := invstate.StateFrom(ctx)
	dispatch := eventDelivery{
		ctx:             ctx,
		msgID:           msgID,
		event:           event,
		deliveryAttempt: deliveryAttempt,
		invState:        invState,
		hasState:        hasState,
	}

	// Take one consistent snapshot for the whole call so a concurrent registry
	// swap mid-execution cannot reorder or drop apps under us, and PIN each
	// published app's image while the registry lock still protects its entry.
	// The pins are held until Handle returns, so an image published at snapshot
	// time cannot be removed out from under this delivery even if the entry is
	// superseded concurrently; each matching execution carries its app's pin
	// into Manager.Execute. The pins are shares of the published lease, so a
	// retirement in progress never blocks an already-admitted delivery.
	snap := r.reg.snapshotPinned()
	defer snap.release()

	// Stage 1: prepare the event from the pinned snapshot (match active and
	// pending desired rules, record the settlement snapshot, classify metrics).
	prepared := r.prepareEvent(dispatch, snap)

	// Stage 2: collect the matched available rules in deterministic match order
	// (registry app order, then rule declaration order). Complete invocations
	// are skipped before dispatch exactly as before. A matched rule's
	// invocation identity is stable across restarts and config reloads as long
	// as the rule still exists: the app name and the rule handler string.
	// Renaming either invalidates old invocation state — old entries simply
	// never match, and the msg-level set of required invocations is recomputed
	// each delivery from current templates, so a rule removed from the template
	// no longer gates the ACK.
	tasks := make([]eventRuleTask, 0)
	for _, pf := range snap.fns {
		if !pf.available {
			continue
		}
		rules := snap.matchingRules(pf, event)
		for _, rule := range rules {
			invocation := pf.fn.Name + "/" + rule.Handler
			if hasState && invState.IsComplete(invocation) {
				r.log.Debug("App handler: already succeeded for event; skipping",
					"app", pf.fn.Name,
					"handler", rule.Handler,
					"message_id", msgID,
					"delivery_attempt", deliveryAttempt,
				)
				continue
			}
			// Cap the rule timeout at the configured maximum (defense in depth;
			// template validation enforces the cap at load). This guarantees a
			// handler can never run longer than the stream layer's MaxRuleTimeout.
			// The capped value is the handler's own wall time; the claim's
			// persisted protection horizon additionally covers Relay's bounded
			// preparation/teardown (see claimProtectionHorizon), so a reclaim never
			// redelivers while a container is still being prepared.
			timeout := rule.Timeout
			if cap := time.Duration(r.maxHandlerTimeout.Load()); cap > 0 &&
				timeout > cap {
				timeout = cap
			}
			tasks = append(tasks, eventRuleTask{
				pf:         pf,
				rule:       rule,
				invocation: invocation,
				timeout:    timeout,
				lease:      snap.pinFor(pf),
			})
		}
	}

	// Stage 3: execute the matched tasks and aggregate their outcomes in
	// original match order. Zero matches remain unchanged. Without invocation
	// state (direct callers/tests) preserve the old fail-fast behavior exactly
	// — run sequentially and return the first failure's plain error immediately
	// without running later handlers. With state, one match takes a direct fast
	// path and multiple matches use the bounded per-event dispatcher.
	var outcomes eventOutcomeAggregate
	if len(tasks) == 0 {
		return outcomes.result(dispatch, prepared)
	}
	if !hasState {
		for _, task := range tasks {
			if lifecycleCancelled(dispatch.ctx) {
				outcomes.record(ruleExecutionResult{outcome: outcomeCanceled})
				break
			}
			ruleResult := r.executeEventRule(
				dispatch, task.pf, task.rule, task.invocation,
				task.timeout, task.lease,
			)
			if ruleResult.outcome == outcomeRetryable {
				return ruleResult.err
			}
			outcomes.record(ruleResult)
		}
		return outcomes.result(dispatch, prepared)
	}
	// With invocation state the complete batch enters the Runner's shared
	// scheduler. Combine the caller's delivery context with the Runner's
	// explicit lifecycle so Close/CloseContext cancels admission and running
	// work, while parent cancellation still propagates. The AfterFunc is
	// removed when Handle returns, so temporary Runners that are never closed
	// leak no callback or goroutine.
	deliveryCtx, cancelDelivery := context.WithCancel(ctx)
	stopLifecycle := func() bool { return false }
	if r.lifecycleCtx != nil {
		if r.lifecycleCtx.Err() != nil {
			cancelDelivery()
		} else {
			stopLifecycle = context.AfterFunc(r.lifecycleCtx, cancelDelivery)
		}
	}
	defer func() {
		stopLifecycle()
		cancelDelivery()
	}()
	dispatch.ctx = deliveryCtx
	for _, result := range r.executeEventBatch(dispatch, tasks, cancelDelivery) {
		outcomes.record(result)
	}
	return outcomes.result(dispatch, prepared)
}
