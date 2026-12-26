package runner

import (
	"errors"
	"fmt"
	"strings"

	invstate "relay/internal/invocation"
)

// eventOutcomeAggregate collects the per-invocation results of the matched-task
// dispatch and decides the single message-level error only after every matched
// invocation has had its attempt. Keeping the aggregation deterministic and
// separate from execution preserves the invariant that a failure in one handler
// never prevents other matching handlers from running; results are recorded in
// original match order regardless of completion order, and the final return
// contract's precedence is applied in result().
type eventOutcomeAggregate struct {
	skippedPending bool
	// firstErr holds the first plain retryable failure in original match order.
	firstErr error
	// claimErr records the first ambiguous-claim failure (a TryStart store
	// error) seen this delivery. It is kept separate from firstErr because a
	// claim failure is NOT a failed attempt (no handler ran, no
	// retry/exhaustion accounting); it must stay pending, and it is surfaced
	// (wrapping ErrInvocationNotEligible) so the cause is distinguishable from
	// an ordinary protected skip.
	claimErr error
	// exhaustedInvocations collects EVERY exhausted matched invocation: the
	// typed metadata of one that exhausted this delivery, or one synthesized
	// from a terminal-skip of an invocation already marked exhausted on a
	// previous delivery (so a redelivery after a failed DLQ write re-routes
	// instead of ACKing). The aggregate returns them all on a
	// *invstate.HandlerExhaustedError, so each exhausted app/handler gets its
	// own DLQ entry with its own attempt count.
	exhaustedInvocations []invstate.ExhaustedInvocation
	anyExhausted         bool
	// executed tracks whether any invocation actually executed, for the
	// no-state (direct caller/test) path, which preserves the old fail-fast
	// tail exactly. With invocation state it is unused (the aggregate uses the
	// per-invocation outcomes instead).
	executed bool
	// canceled records that parent/lifecycle cancellation prevented a matched
	// invocation from being admitted or started. In the no-state path it takes
	// precedence over executed: a canceled delivery must stay pending rather
	// than settle after later matched tasks were left unstarted.
	canceled bool
}

// record folds one single-handler execution result into the delivery
// aggregate. It performs no side effects on the store or metrics; those belong
// to the execution stage.
func (a *eventOutcomeAggregate) record(result ruleExecutionResult) {
	switch result.outcome {
	case outcomeExecuted:
		a.executed = true
	case outcomePendingSkip:
		// Every pending skip (protected invocation, slot timeout, claim
		// failure, or a superseded stale transition) leaves the message
		// unresolved: it must never be ACKed. A claim failure is additionally
		// remembered via its distinguishable error so the aggregate can surface
		// its cause.
		a.skippedPending = true
		if result.err != nil && errors.Is(
			result.err, invstate.ErrInvocationClaimUnconfirmed,
		) && a.claimErr == nil {
			a.claimErr = result.err
		}
	case outcomeCanceled:
		a.canceled = true
		a.skippedPending = true
	case outcomeRetryable:
		if a.firstErr == nil {
			a.firstErr = result.err
		}
	case outcomeExhausted:
		a.anyExhausted = true
		// recordFailure returns a *invstate.HandlerExhaustedError carrying
		// exactly one exhausted invocation; collect it so the aggregate reports
		// every exhausted app/handler with its own attempt count. A non-typed
		// error is ignored here (it cannot happen in production) and the
		// terminal-skip metadata still drives the aggregate.
		if typed, ok := errors.AsType[*invstate.HandlerExhaustedError](
			result.err,
		); ok {
			a.exhaustedInvocations = append(
				a.exhaustedInvocations, typed.Invocations...)
		}
	case outcomeTerminalSkip:
		// A terminal skip of an invocation already exhausted on an earlier
		// delivery still contributes its persisted exhaustion metadata so a
		// redelivery after a failed DLQ write re-routes every exhausted
		// invocation. A complete terminal skip contributes nothing.
		if result.hasExhausted {
			a.anyExhausted = true
			a.exhaustedInvocations = append(
				a.exhaustedInvocations, result.exhausted)
		}
	}
}

// result determines the single message-level return value from the complete
// aggregate. With invocation state the precedence is fixed — claim failure,
// retryable failure, unresolved unavailable match, pending skip, then terminal
// exhaustion handed to the shared recovery pass, then nil — regardless of the
// order in which invocations produced those outcomes. Without invocation state
// it preserves the legacy fail-fast tail.
func (a *eventOutcomeAggregate) result(
	dispatch eventDelivery,
	prepared preparedEvent,
) error {
	if dispatch.hasState {
		// 0. An ambiguous claim failure (a TryStart store error) is surfaced
		//    first: the claim outcome is unknown, so the message stays pending
		//    with no handler execution and no retry accounting, and the distinct
		//    sentinel keeps the cause visible even when another invocation also
		//    failed this delivery.
		if a.claimErr != nil {
			return a.claimErr
		}
		// 1. Any retryable failure this delivery → the message stays pending
		//    (retryable): return the first such failure, even if other
		//    invocations succeeded or are otherwise still running.
		if a.firstErr != nil {
			return a.firstErr
		}
		// 2. A matched-but-unavailable invocation is unresolved (it matched and
		//    has not already completed) → the message stays pending and is NOT
		//    ACKed, and it is NOT dead-lettered solely for unavailability. No
		//    handler attempt was claimed and no handler counter was touched for
		//    it (no handler ran). Returning the retryable ErrAppUnavailable
		//    makes the stream leave the message pending (an ordinary retryable
		//    error), exactly like the schedule path's unavailable handling, so
		//    a later delivery — after the app is rebuilt and available again —
		//    completes the outstanding work. This is checked BEFORE the DLQ
		//    decision so an exhausted sibling can never dead-letter a message
		//    whose unavailable invocation is still outstanding.
		if len(prepared.unresolvedUnavailable) > 0 {
			return unavailableMatchError(prepared.unresolvedUnavailable)
		}
		// 3. Any matched invocation was skipped pending (protected, capacity
		//    rejected, claim failure, or superseded transition) → the message
		//    stays pending with NO retry accounting. This is checked BEFORE the
		//    DLQ decision: a pending skip may have skipped an invocation whose
		//    metadata was never collected (e.g. a capacity rejection before
		//    TryStart of an already-exhausted invocation), so routing to the DLQ
		//    now would return a partial aggregate and lose that invocation's
		//    dead letter before the ACK. A later delivery with capacity free
		//    collects every exhausted marker and routes the complete DLQ.
		if a.skippedPending {
			return invstate.ErrInvocationNotEligible
		}
		// 4. Every matched invocation is terminal (complete or exhausted) AND
		//    at least one exhausted → the message is terminal; route it to the
		//    DLQ. allMatchedTerminal fails open to false on a read error; an
		//    unresolved terminal verification or missing exhaustion metadata
		//    must keep the message pending rather than DLQ'ing it. The aggregate
		//    error carries EVERY exhausted invocation's exact
		//    app/handler/attempt metadata and wraps
		//    invstate.ErrInvocationExhausted, so the stream layer writes one
		//    correctly-attributed DLQ entry per exhausted invocation.
		if a.anyExhausted {
			exhausted := dedupeExhausted(a.exhaustedInvocations)
			if len(exhausted) > 0 &&
				allMatchedTerminal(dispatch.invState, prepared.matched) {
				return &invstate.HandlerExhaustedError{
					Invocations: exhausted,
				}
			}
			// A read error, an unresolved sibling, or empty exhaustion metadata
			// cannot safely produce a terminal DLQ result (it could ACK with
			// missing dead letters). Stay pending instead.
			return invstate.ErrInvocationNotEligible
		}
		// 5. Every matched invocation is complete (or nothing matched) → ACK.
		return nil
	}
	// No invocation state: preserve the old fail-fast tail — nil when something
	// executed successfully (or nothing matched); ErrInvocationNotEligible when
	// nothing executed and at least one invocation was protected- or
	// slot-timeout-skipped (so the stream leaves the message pending). A
	// matched-but-unavailable invocation is likewise unresolved: it is reported
	// (never silently treated as unmatched/complete) so the caller leaves the
	// message pending. With no state there is no terminal marker to consult, so
	// any unavailable match counts as unresolved. Parent cancellation is
	// explicitly unresolved and takes precedence over executed: a canceled
	// delivery never settles while later matched tasks were left unstarted.
	if len(prepared.unresolvedUnavailable) > 0 {
		return unavailableMatchError(prepared.unresolvedUnavailable)
	}
	if a.canceled {
		return invstate.ErrInvocationNotEligible
	}
	if a.executed {
		return nil
	}
	if a.skippedPending {
		return invstate.ErrInvocationNotEligible
	}
	return nil
}

// unavailableMatchError reports the matched-but-unavailable invocations of a
// message as a retryable error wrapping ErrAppUnavailable. An unavailable
// app's event is MATCHED (not unmatched) and must keep the message pending
// without being dead-lettered for unavailability alone, so the stream layer
// treats this exactly like any other retryable failure. The invocation IDs are
// included so the log line names the outstanding app/handler.
func unavailableMatchError(invocations []string) error {
	return fmt.Errorf(
		"%w: matched but unavailable: %s",
		ErrAppUnavailable, strings.Join(invocations, ", "))
}

// dedupeExhausted returns the exhausted invocations deduplicated by
// "<app>/<handler>", preserving first-seen order. This is a defensive
// backstop: a parsed template rejects duplicate event handlers, so the same
// invocation should not appear twice in the aggregate, but hand-built
// templates and legacy aggregates may still carry duplicate metadata; the DLQ
// contract is one entry per exhausted invocation, so it is collapsed here.
func dedupeExhausted(
	invocations []invstate.ExhaustedInvocation,
) []invstate.ExhaustedInvocation {
	if len(invocations) < 2 {
		return invocations
	}
	seen := make(map[string]bool, len(invocations))
	out := make([]invstate.ExhaustedInvocation, 0, len(invocations))
	for _, iv := range invocations {
		inv := iv.Invocation()
		if seen[inv] {
			continue
		}
		seen[inv] = true
		out = append(out, iv)
	}
	return out
}

// allMatchedTerminal reports whether every matched invocation is terminal
// (complete or exhausted). It is used to decide whether a message whose last
// failing invocation just exhausted has any runnable invocation left: if none,
// the message is terminal and must be routed to the DLQ. A read error fails
// open to false (not terminal), so the message is conservatively left pending.
func allMatchedTerminal(invState invstate.State, matched []string) bool {
	for _, inv := range matched {
		if !invState.IsTerminal(inv) {
			return false
		}
	}
	return true
}
