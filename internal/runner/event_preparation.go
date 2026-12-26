package runner

import (
	invstate "relay/internal/invocation"
	"relay/internal/observability/metrics"
)

// preparedEvent is the event preparation stage's immutable result: the matched
// invocation identities and the matched-but-unavailable invocations that are
// still unresolved for this delivery. Preparation also records the settlement
// matching snapshot and classifies the logical event before any execution.
type preparedEvent struct {
	matched               []string
	unresolvedUnavailable []string
}

// prepareEvent takes the authoritative matching view from one pinned registry
// snapshot, records it for settlement convergence, and classifies the logical
// event exactly once. It is pure matching plus the classification side effect:
// no handler attempt is claimed and no handler counter is touched here.
func (r *Runner) prepareEvent(
	dispatch eventDelivery,
	snap *pinnedSnapshot,
) preparedEvent {
	ctx := dispatch.ctx
	event := dispatch.event
	invState := dispatch.invState
	hasState := dispatch.hasState
	snapshot := snap.fns

	// Pre-pass: collect every matched invocation ID so an exhausted attempt can
	// decide whether the whole message is terminal (all matched invocations
	// complete or exhausted), and collect the engaged app names. The registry
	// snapshot holds one entry per app, so an app with several matching rules
	// is appended once here (deduped by construction). This must be complete
	// before any execution, because a rule that exhausts early must still see
	// the full set of matched invocations (including ones that sort later).
	// Matching is pure; a panic here is a programming error that escapes and no
	// counter has been touched yet.
	//
	// Matching includes configured apps whose image is not currently built
	// (available == false): an event matching ONLY such an app is MATCHED, not
	// unmatched, so it is classified matched and the app is counted as engaged.
	// Skipping unavailable apps here (the previous behavior) both mis-classified
	// those events as unmatched and let a mixed message ACK without running the
	// unavailable app's share. unavailableMatched records the invocations that
	// matched but cannot run this delivery; an unresolved one keeps the message
	// pending rather than ACKed or DLQ'd for unavailability alone (see the
	// aggregate below). A nil Template (only reachable from a hand-built
	// unavailable entry, never from the loader) cannot match and is skipped.
	var matched []string
	var matchedFns []string
	var unavailableMatched []string
	snapshotComplete := true
	for _, pf := range snapshot {
		if pf == nil || pf.fn.Template == nil {
			snapshotComplete = false
			continue
		}
		rules := snap.matchingRules(pf, event)
		if len(rules) == 0 {
			continue
		}
		matchedFns = append(matchedFns, pf.fn.Name)
		for _, rule := range rules {
			invocation := pf.fn.Name + "/" + rule.Handler
			matched = append(matched, invocation)
			if !pf.available {
				unavailableMatched = append(unavailableMatched, invocation)
			}
		}
	}

	// Pending desired matches: a valid generation being PREPARED but not yet
	// runnable contributes its desired invocations as matched-but-unavailable,
	// so a delivery arriving during preparation stays pending instead of being
	// acknowledged as unmatched (the new-app / new-rule event-loss gap this
	// closes). Pending entries are non-runnable placeholders (no image, no
	// executor): they are matched here for CLASSIFICATION and holding only and
	// are deliberately absent from the execution loop below. Dedupe by
	// invocation identity against the active matches: a rule that is active in
	// v1 and also present in pending v2 is executed by the active path and must
	// not be separately held. A pending-only invocation still counts as matched
	// and engages its app, but its non-terminal (unresolved) state keeps the
	// message pending — it never executes, claims a TryStart, exhausts, ACKs, or
	// DLQs.
	matchedSet := make(map[string]struct{}, len(matched))
	for _, inv := range matched {
		matchedSet[inv] = struct{}{}
	}
	matchedFnSet := make(map[string]struct{}, len(matchedFns))
	for _, fnName := range matchedFns {
		matchedFnSet[fnName] = struct{}{}
	}
	for _, pf := range snap.pending {
		if pf == nil || pf.fn.Template == nil {
			snapshotComplete = false
			continue
		}
		rules := snap.matchingPendingRules(pf, event)
		if len(rules) == 0 {
			continue
		}
		engaged := false
		for _, rule := range rules {
			invocation := pf.fn.Name + "/" + rule.Handler
			if _, dup := matchedSet[invocation]; dup {
				// Already matched (and executable) through the active
				// generation: do not separately hold the same invocation.
				continue
			}
			matchedSet[invocation] = struct{}{}
			matched = append(matched, invocation)
			unavailableMatched = append(unavailableMatched, invocation)
			engaged = true
		}
		if engaged {
			if _, dup := matchedFnSet[pf.fn.Name]; !dup {
				matchedFnSet[pf.fn.Name] = struct{}{}
				matchedFns = append(matchedFns, pf.fn.Name)
			}
		}
	}

	// Publish the authoritative matching snapshot for settlement convergence.
	// Active, unavailable, and pending-desired matches are all included, so an
	// invocation that matched but could not execute is never mistaken for a
	// removed one. If any snapshot entry lacked rules, absence from the set
	// proves nothing and Complete is false.
	matchedInvocations := make([]string, 0, len(matchedSet))
	for invocation := range matchedSet {
		matchedInvocations = append(matchedInvocations, invocation)
	}
	invstate.RecordMatchingEligibility(ctx, invstate.MatchingEligibility{
		Complete:             snapshotComplete,
		Matched:              matchedInvocations,
		DeploymentEnabled:    snap.deploymentEnabled,
		DeploymentGeneration: snap.deploymentGeneration,
		DeploymentAttested:   snap.deploymentAttested,
	})

	// An unavailable matched invocation is UNRESOLVED unless it already
	// COMPLETED for this message: a complete marker means the invocation's work
	// here is settled (it ran before this worker lost/never had the app), so it
	// does not hold the message pending. Anything else — never ran, or exhausted
	// awaiting a DLQ re-route whose attempt count only the available path can
	// read back — is unresolved, and the message must stay pending: it must
	// neither be ACKed (which could drop an outstanding execution or an
	// unpersisted DLQ entry) nor be dead-lettered solely for unavailability. The
	// exhausted case is deliberately included: this worker cannot attribute the
	// exhausted attempt count from an unavailable entry, and ACKing would race
	// another replica's DLQ write, so the safe choice is to hold pending until
	// the app is available again and the normal path surfaces the exhaustion
	// with correct metadata. With no invocation state there is no marker to
	// consult, so any unavailable match is treated as unresolved (the fail-safe
	// direction). This is read-only: no attempt is claimed and no counter is
	// touched for an unavailable app.
	var unresolvedUnavailable []string
	if len(unavailableMatched) > 0 {
		if hasState {
			for _, invocation := range unavailableMatched {
				if !invState.IsComplete(invocation) {
					unresolvedUnavailable = append(
						unresolvedUnavailable, invocation)
				}
			}
		} else {
			unresolvedUnavailable = unavailableMatched
		}
	}

	// Classify the logical event exactly once (received == matched +
	// unmatched), regardless of delivery attempt. With invocation state the
	// stream-injected handle claims the classification atomically in the
	// message's invocation-state hash: only the first delivery across
	// redeliveries, reclaims, and replicas wins, so retries never double-count.
	// A claim error counts nothing (classification is a partition, so a missed
	// count is preferable to a double count). Without invocation state (direct
	// Handle callers/tests) there is no dedup channel, so each call is treated
	// as a distinct logical event.
	//
	// A handler failure does NOT move the event out of the matched class: the
	// classification is decided from matching alone, before any execution.
	// Unmatched events are acknowledged and never retried.
	classify := true
	if hasState {
		claimed, err := invState.ClaimClassification()
		if err != nil {
			classify = false
		} else {
			classify = claimed
		}
	}
	if classify {
		r.metrics.Inc(metrics.MetricEventsReceived)
		if len(matchedFns) > 0 {
			r.metrics.Inc(metrics.MetricEventsMatched)
			// An app is "engaged" by an event when at least one of its
			// rules matches, regardless of whether the execution later fails:
			// an event matching two apps counts once per app here,
			// while MetricEventsMatched counts it once globally.
			for _, fnName := range matchedFns {
				r.metrics.IncLabels(metrics.MetricAppEventsMatched,
					[]metrics.Label{{Name: "app", Value: fnName}})
			}
		} else {
			r.metrics.Inc(metrics.MetricEventsUnmatched)
		}
	}

	return preparedEvent{
		matched:               matched,
		unresolvedUnavailable: unresolvedUnavailable,
	}
}
