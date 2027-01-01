package redis

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"relay/internal/invocation"
)

// InvocationState is the Redis adapter's name for the broker-neutral
// invocation lifecycle contract. The concrete Redis handle implements it; the
// runner consumes invocation.State directly.
type InvocationState = invocation.State

// ExhaustedInvocation is the Redis adapter's name for the broker-neutral
// exhausted-invocation attribution.
type ExhaustedInvocation = invocation.ExhaustedInvocation

// HandlerExhaustedError is the Redis adapter's name for the broker-neutral
// runner exhaustion signal.
type HandlerExhaustedError = invocation.HandlerExhaustedError

// Stream-facing names for the broker-neutral invocation sentinels. They are the
// same values, so errors.Is keeps matching across the boundary.
var (
	ErrInvocationNotEligible      = invocation.ErrInvocationNotEligible
	ErrInvocationClaimUnconfirmed = invocation.ErrInvocationClaimUnconfirmed
	ErrInvocationExhausted        = invocation.ErrInvocationExhausted
	ErrInvocationObsolete         = invocation.ErrInvocationObsolete
	ErrScheduleInvalid            = invocation.ErrScheduleInvalid
)

// WithInvocationState returns a child of ctx carrying the per-message
// InvocationState. It delegates to the broker-neutral context contract so the
// runner and the stream adapter share one key and one masking rule.
func WithInvocationState(ctx context.Context, state InvocationState) context.Context {
	return invocation.WithState(ctx, state)
}

// WithoutInvocationState returns a child of ctx that reports no InvocationState
// from InvocationStateFrom, even if an ancestor carried one.
func WithoutInvocationState(ctx context.Context) context.Context {
	return invocation.WithoutState(ctx)
}

// InvocationStateFrom returns the InvocationState carried in ctx, or (nil,
// false) if absent.
func InvocationStateFrom(ctx context.Context) (InvocationState, bool) {
	return invocation.StateFrom(ctx)
}

// Option configures an invocationState built by NewInvocationState. Options are
// test hooks; production passes none and uses the real clock.
type Option func(*invocationState)

// WithClock overrides the clock used for deadline comparisons and computation.
// It lets tests freeze or advance time without changing production semantics;
// production passes no option, so the real time.Now is used.
func WithClock(next func() time.Time) Option {
	return func(state *invocationState) { state.now = next }
}

// NewInvocationState builds the concrete per-message InvocationState handle the
// stream layer injects. It binds an invocationStateStore to one (stream, group,
// msgID) and captures the delivery context so the runner's calls hit the right
// key. Reads are lazy per-invocation (one HGET per call).
func NewInvocationState(
	ctx context.Context,
	store invocationStateStore,
	stream,
	group,
	msgID string,
	log *slog.Logger,
	opts ...Option,
) InvocationState {
	if log == nil {
		panic("redis: invocation state logger is required")
	}
	state := &invocationState{
		ctx:    ctx,
		store:  store,
		stream: stream,
		group:  group,
		msgID:  msgID,
		log:    log,
		now:    time.Now,
	}
	for _, opt := range opts {
		opt(state)
	}
	return state
}

// invocationState is the concrete per-message handle the stream layer injects.
type invocationState struct {
	ctx    context.Context
	store  invocationStateStore
	stream string
	group  string
	msgID  string
	log    *slog.Logger
	now    func() time.Time
}

// IsComplete treats a Redis read error as not completed (fail-open): the runner
// re-runs the invocation, preserving at-least-once semantics.
func (state *invocationState) IsComplete(invocation string) bool {
	done, err := state.store.completed(state.ctx, state.stream, state.group, state.msgID, invocation)
	if err != nil {
		state.log.Debug("Invocation state: read failed; treating as not completed", "invocation", invocation, "error", err)
		return false
	}
	return done
}

// IsTerminal reports whether the invocation is terminal (complete or exhausted).
// A Redis read error fails open to false (not terminal), so the message is
// conservatively left pending rather than DLQ'd.
func (state *invocationState) IsTerminal(invocation string) bool {
	terminal, err := state.store.terminal(state.ctx, state.stream, state.group, state.msgID, invocation)
	if err != nil {
		state.log.Debug("Invocation state: read failed; treating as not terminal", "invocation", invocation, "error", err)
		return false
	}
	return terminal
}

// ClaimClassification atomically claims this message's one-time logical-event
// classification and reports whether this delivery won the claim. A store error
// is not fail-open here: classification counters must be exact, so the error is
// logged and (false, err) returned so the caller counts nothing.
func (state *invocationState) ClaimClassification() (bool, error) {
	claimed, err := state.store.claimClassification(state.ctx, state.stream, state.group, state.msgID)
	if err != nil {
		state.log.Debug("Invocation state: classification claim failed; not counting event", "error", err)
		return false, err
	}
	return claimed, nil
}

// TraceReference returns the compact trace lineage recorded by the invocation's
// most recent attempt, or "" when none is recorded. A read error is logged and
// degrades to no reference (best-effort lineage must never fail an invocation).
func (state *invocationState) TraceReference(invocation string) string {
	lineage, err := state.store.traceReference(state.ctx, state.stream, state.group, state.msgID, invocation)
	if err != nil {
		state.log.Debug("Invocation state: trace reference read failed; no link",
			"invocation", invocation, "error", err)
		return ""
	}
	return lineage
}

// RecordTrace persists the invocation's current-attempt trace lineage so a later
// retry can link back to it. A write error is logged only: lineage is diagnostic
// and must never fail an invocation.
func (state *invocationState) RecordTrace(invocation, lineage string) {
	if err := state.store.recordTrace(state.ctx, state.stream, state.group, state.msgID, invocation, lineage); err != nil {
		state.log.Debug("Invocation state: trace record failed; retry will not link",
			"invocation", invocation, "error", err)
	}
}

// MarkComplete CASes the caller's claim (attempt + token) against the active
// marker and records completion. It returns true when the invocation is
// complete (written, or already "ok"), false when the claim is stale or the
// marker is terminal exhausted. A false result is an explicit stale/refused
// outcome, not an error. A write error is logged and returns false: the message
// will simply be re-run later, preserving at-least-once semantics. State
// bookkeeping must never become a new failure source.
func (state *invocationState) MarkComplete(invocation string, claim InvocationClaim) bool {
	ok, err := state.store.markComplete(state.ctx, state.stream, state.group, state.msgID, invocation, claim)
	if err != nil {
		state.log.Warn("Invocation state: mark failed; message will be re-run later", "invocation", invocation, "error", err)
		return false
	}
	if !ok {
		state.log.Debug("Invocation state: completion refused; claim stale or exhausted",
			"invocation", invocation, "attempt", claim.Attempt)
	}
	return ok
}

// TryStart attempts to claim the invocation for a new execution, persisting the
// claim's absolute deadline (now + protectionHorizon), attempt, and fresh
// opaque token as the running marker via one atomic script. It returns started
// true (with the
// confirmed InvocationClaim) when the caller should execute, false when the
// invocation is already complete, exhausted, or protected by an active attempt
// deadline or retry backoff (this or another replica). When not started,
// claim.Attempt is the existing marker's attempt (0 for complete) and wait is
// the duration until the invocation becomes eligible again (0 for terminal
// complete/exhausted).
//
// On a Redis error it returns the error (NOT failed open): the claim outcome is
// unknown, so the runner must leave the message pending and not run the handler
// on this delivery. Running an ambiguous duplicate could race another replica
// that won the same claim. A malformed event-path marker likewise returns an
// error without writing: the runner leaves the message pending and never
// executes the handler. The returned claim is the zero value on the error path
// and must not be used to advance handler-attempt accounting.
func (state *invocationState) TryStart(invocationID string, protectionHorizon time.Duration) (started bool, claim InvocationClaim, wait time.Duration, err error) {
	now := state.now()
	generation := int64(0)
	coordinated := false
	if snapshot, ok := invocation.MatchingEligibilityFrom(state.ctx); ok {
		generation = snapshot.DeploymentGeneration
		coordinated = snapshot.DeploymentEnabled || generation > 0
	}
	started, claim, wait, err = state.store.tryStart(
		withClaimGeneration(state.ctx, generation, coordinated),
		state.stream, state.group, state.msgID, invocationID, now, now.Add(protectionHorizon))
	if err != nil {
		state.log.Debug("Invocation state: try-start failed; claim not confirmed; leaving pending",
			"invocation", invocationID, "error", err)
		return false, InvocationClaim{}, 0, err
	}
	return started, claim, wait, nil
}

// ScheduleDescriptor returns the descriptor pinned for this message's schedule
// occurrence, or ok=false when none is pinned (or the value is unreadable). A
// read error fails open to (zero, false): the runner then resolves the current
// template by name, and the atomic TryStartScheduled still guarantees exactly one
// descriptor wins.
func (state *invocationState) ScheduleDescriptor() (ScheduleDescriptor, bool) {
	desc, ok, err := state.store.scheduleDescriptor(state.ctx, state.stream, state.group, state.msgID)
	if err != nil {
		state.log.Debug("Invocation state: schedule descriptor read failed; resolving current template", "error", err)
		return ScheduleDescriptor{}, false
	}
	return desc, ok
}

// ScheduleRejection reads the persisted terminal schedule rejection kind
// without claiming or writing anything. A missing field is ScheduleRejectionNone;
// a read error or unrecognized stored kind is returned so the caller leaves the
// message pending.
func (state *invocationState) ScheduleRejection() (ScheduleRejection, error) {
	kind, err := state.store.scheduleRejection(state.ctx, state.stream, state.group, state.msgID)
	if err != nil {
		state.log.Debug("Invocation state: schedule rejection read failed; leaving pending", "error", err)
		return ScheduleRejectionNone, err
	}
	return kind, nil
}

// TryStartScheduled is the schedule-occurrence admission boundary. It atomically
// pins the descriptor (only when none is pinned) and claims the invocation,
// retrying with the winning descriptor if the message already carries one it did
// not have. When the caller can propose nothing (a non-none rejection) it instead
// atomically RESERVES the terminal rejection — refusing it if the occurrence was
// already admitted — so a rejection can never cancel a live admission and an
// admission can never follow a reservation. See InvocationState.TryStartScheduled
// for the contract.
func (state *invocationState) TryStartScheduled(
	desc ScheduleDescriptor,
	protectionMargin time.Duration,
	rejection ScheduleRejection,
	invocationFor func(ScheduleDescriptor) string,
) (ScheduleAdmission, error) {
	for range maxScheduleAdoptionAttempts {
		// Rejection path: the caller can propose nothing. Reserve the terminal
		// rejection atomically, or adopt a descriptor an earlier delivery pinned.
		if rejection != ScheduleRejectionNone {
			rr, err := state.store.reserveScheduleRejection(
				state.ctx, state.stream, state.group, state.msgID, rejection,
			)
			if err != nil {
				// The reservation outcome is unknown: do NOT disposition a
				// rejection on an ambiguous result. Leave the message pending.
				state.log.Debug("Invocation state: schedule rejection reservation failed; leaving pending", "error", err)
				return ScheduleAdmission{}, err
			}
			switch rr.outcome {
			case scheduleRejectionReserved, scheduleRejectionAlreadyReserved:
				return ScheduleAdmission{Rejected: true, Rejection: rr.kind}, nil
			case scheduleRejectionTerminal:
				// The message's hash is terminal-retained (its message already left
				// the PEL): nothing to reject. Report terminal so the stream ACKs
				// idempotently.
				return ScheduleAdmission{}, nil
			case scheduleRejectionAdmitted:
				// Admission-first: another delivery admitted the occurrence before
				// this rejection. An active admission always beats a rejection, so
				// adopt the pinned descriptor and run the normal admission (the
				// present-app path re-reads the descriptor's invocation marker in
				// tryStartScheduled, which already handles a terminal marker).
				if !rr.hasPinned {
					return ScheduleAdmission{}, fmt.Errorf(
						"invocation state: rejected admission without a pinned descriptor for %q", state.msgID)
				}
				desc = rr.pinned
				rejection = ScheduleRejectionNone
				continue
			default:
				return ScheduleAdmission{}, fmt.Errorf("invocation state: unexpected schedule rejection outcome %d", rr.outcome)
			}
		}

		invocationID := invocationFor(desc)
		now := state.now()
		// Derive the horizon from the descriptor that will actually execute
		// (which an adoption may have replaced), so a pinned timeout change on
		// another replica cannot leave the claim under-protected.
		generation := int64(0)
		coordinated := false
		if snapshot, ok := invocation.MatchingEligibilityFrom(state.ctx); ok {
			generation = snapshot.DeploymentGeneration
			coordinated = snapshot.DeploymentEnabled || generation > 0
		}
		res, err := state.store.tryStartScheduled(
			withClaimGeneration(state.ctx, generation, coordinated), state.stream, state.group, state.msgID, invocationID,
			now, now.Add(saturatingDurationAdd(desc.Timeout, protectionMargin)), desc, true,
		)
		if err != nil {
			// The claim outcome is unknown: do NOT execute and leave the message
			// pending. No attempt was confirmed, so no retry/exhaustion accounting.
			state.log.Debug("Invocation state: scheduled try-start failed; claim not confirmed; leaving pending",
				"invocation", invocationID, "error", err)
			return ScheduleAdmission{}, err
		}
		switch res.outcome {
		case scheduleStartStarted:
			d, _ := pinnedOr(res, desc)
			return ScheduleAdmission{
				Started:    true,
				Claim:      res.claim,
				Descriptor: d,
			}, nil
		case scheduleStartProtected:
			d, _ := pinnedOr(res, desc)
			return ScheduleAdmission{
				Claim:      res.claim,
				Wait:       res.wait,
				Descriptor: d,
			}, nil
		case scheduleStartTerminal:
			d, _ := pinnedOr(res, desc)
			return ScheduleAdmission{
				Claim:      res.claim,
				Descriptor: d,
			}, nil
		case scheduleStartRejected:
			// A terminal pre-admission rejection was reserved by an earlier
			// delivery: no proposal may pin or claim it. Report the reserved kind
			// so the caller dispositions the occurrence deterministically.
			return ScheduleAdmission{Rejected: true, Rejection: res.rejection}, nil
		case scheduleStartNoAdmission:
			// Unreachable from this loop: a proposal is always supplied here. A
			// script reply of no-admission would mean a protocol violation.
			return ScheduleAdmission{}, fmt.Errorf("invocation state: unexpected no-admission with a proposal for %q", state.msgID)
		case scheduleStartConflict:
			// The message carries a descriptor the caller did not supply: adopt it
			// and retry. A pinned descriptor is immutable while the message is
			// recoverable, so the retry observes it as the winner and cannot loop.
			if !res.hasPinned {
				return ScheduleAdmission{}, fmt.Errorf(
					"invocation state: schedule conflict without a pinned descriptor for %q", state.msgID)
			}
			desc = res.pinned
			continue
		default:
			return ScheduleAdmission{}, fmt.Errorf(
				"invocation state: unexpected schedule outcome %d", res.outcome)
		}
	}
	return ScheduleAdmission{}, fmt.Errorf(
		"invocation state: schedule admission did not converge for %q", invocationFor(desc))
}

// pinnedOr returns the pinned descriptor when the script reported one, otherwise
// the fallback (the caller's own proposal). The pinned descriptor always wins on
// a successful admission because it is the one the script persisted.
func pinnedOr(res scheduleStartResult, fallback ScheduleDescriptor) (ScheduleDescriptor, bool) {
	if res.hasPinned {
		return res.pinned, true
	}
	return fallback, false
}

// ReserveScheduleRejection is the reserve-only pre-admission rejection boundary.
// It never claims or starts an invocation: it atomically reserves the caller's
// terminal rejection (refusing it if the occurrence was already admitted) and
// reports the disposition. See InvocationState.ReserveScheduleRejection for the
// contract. It is used by a replica whose app is absent and therefore cannot
// execute an adopted descriptor, so the caller must never be handed a Started
// admission: a pinned descriptor's invocation marker is resolved here (active →
// pending, complete → ACK, exhausted → DLQ then ACK) rather than adopted.
func (state *invocationState) ReserveScheduleRejection(kind ScheduleRejection) (ScheduleAdmission, error) {
	rr, err := state.store.reserveScheduleRejection(state.ctx, state.stream, state.group, state.msgID, kind)
	if err != nil {
		// The reservation outcome is unknown: do NOT disposition a rejection on an
		// ambiguous result. Leave the message pending.
		state.log.Debug("Invocation state: schedule rejection reservation failed; leaving pending", "error", err)
		return ScheduleAdmission{}, err
	}
	switch rr.outcome {
	case scheduleRejectionReserved, scheduleRejectionAlreadyReserved:
		// The reservation is in force (this call wrote it, or an earlier delivery
		// did): the stored kind is authoritative.
		return ScheduleAdmission{Rejected: true, Rejection: rr.kind}, nil
	case scheduleRejectionTerminal:
		// The message's hash is terminal-retained (its message already left the
		// PEL): nothing to reject. A zero admission tells the caller to ACK
		// idempotently.
		return ScheduleAdmission{}, nil
	case scheduleRejectionAdmitted:
		// An admitted invocation exists (a pinned descriptor and/or an invocation
		// marker). This caller cannot execute an adopted descriptor (its app is
		// absent), so complete the marker's real disposition: active/no marker →
		// pending; exhausted → the still-owed invocations (DLQ then ACK); complete
		// → the success tail (ACK).
		return markerAdmission(rr.markerKind, rr.markers), nil
	default:
		return ScheduleAdmission{}, fmt.Errorf(
			"invocation state: unexpected schedule rejection outcome %d", rr.outcome)
	}
}

// markerAdmission maps a reserve scan's marker classification to the runner's
// disposition, shared by the pinned-descriptor and no-descriptor reserve paths so
// both resolve a terminal marker identically. An ACTIVE marker (or none, i.e. a
// pinned descriptor whose attempt has not reached a terminal marker) keeps the
// message PENDING; an exhausted marker reports the still-owed invocations (or
// pending when the identity is unattributable); a complete marker is the success
// tail (a zero admission → ACK).
func markerAdmission(kind scheduleMarkerKind, markers []scheduleMarker) ScheduleAdmission {
	switch kind {
	case scheduleMarkerExhausted:
		if ex := exhaustedInvocationsFromMarkers(markers); len(ex) > 0 {
			return ScheduleAdmission{ExhaustedInvocations: ex}
		}
		return ScheduleAdmission{InFlight: true}
	case scheduleMarkerComplete:
		return ScheduleAdmission{}
	default: // scheduleMarkerActive or scheduleMarkerNone
		return ScheduleAdmission{InFlight: true}
	}
}

// exhaustedInvocationsFromMarkers converts the reserve scan's exhausted markers
// into the runner's per-invocation exhaustion metadata. Each marker's invocation
// is the "<app>/<handler>" hash field it was recorded under; a field without a
// separator (or an empty component, or a non-positive attempt) is not a real
// invocation identity, so it is skipped rather than dead-lettered as an
// unattributable entry. The caller falls back to pending when nothing remains.
func exhaustedInvocationsFromMarkers(markers []scheduleMarker) []ExhaustedInvocation {
	out := make([]ExhaustedInvocation, 0, len(markers))
	for _, m := range markers {
		app, handler, ok := strings.Cut(m.Invocation, "/")
		if !ok || app == "" || handler == "" || m.Attempt < 1 {
			continue
		}
		out = append(out, ExhaustedInvocation{App: app, Handler: handler, Attempts: m.Attempt})
	}
	return out
}

// RecordFailure persists a failed attempt's retry backoff so a later delivery
// is gated until now+backoff, returning whether the transition applied. The
// claim is the one this caller confirmed via TryStart; the store CASes
// attempt+token against the active marker so a stale owner cannot overwrite a
// newer claim's marker. A refused (stale/terminal) result is logged at debug and
// is not an error. A write error is logged and returns false: if the marker is
// lost, the invocation becomes eligible immediately (at-least-once), and the
// message stays pending for a later delivery regardless.
func (state *invocationState) RecordFailure(invocation string, claim InvocationClaim, backoff time.Duration) bool {
	ok, err := state.store.finishFailure(state.ctx, state.stream, state.group, state.msgID, invocation, claim, backoff, state.now())
	if err != nil {
		state.log.Warn("Invocation state: record failure failed; leaving field as-is (eligible immediately)",
			"invocation", invocation, "error", err)
		return false
	}
	if !ok {
		// The marker was terminal (ok/exhausted) or owned by a newer claim: no
		// state was written (correctly), so nothing to schedule.
		state.log.Debug("Invocation state: failure not recorded; invocation terminal or superseded",
			"invocation", invocation, "attempt", claim.Attempt)
		return false
	}
	state.log.Debug("Invocation state: failure recorded; next attempt eligible",
		"invocation", invocation, "next", state.now().Add(backoff))
	return true
}

// MarkExhausted records that the invocation's attempts are exhausted, making it
// terminal, CASed on the caller's claim (attempt + token), returning whether the
// transition applied. A refused (stale/terminal) result is logged at debug. A
// write error is logged and returns false: if the marker is lost, a later
// delivery may re-run the invocation once (at-least-once), which is safe.
func (state *invocationState) MarkExhausted(invocation string, claim InvocationClaim) bool {
	ok, err := state.store.markExhausted(state.ctx, state.stream, state.group, state.msgID, invocation, claim)
	if err != nil {
		state.log.Warn("Invocation state: mark exhausted failed", "invocation", invocation, "error", err)
		return false
	}
	if !ok {
		state.log.Debug("Invocation state: exhaustion refused; claim stale or terminal",
			"invocation", invocation, "attempt", claim.Attempt)
	}
	return ok
}

// saturatingDurationAdd adds two non-negative durations without overflowing.
// Handler timeouts and the Relay-owned protection margin are far below the
// overflow point, but admission derives a persisted deadline from them, so the
// arithmetic is defensive.
func saturatingDurationAdd(a, b time.Duration) time.Duration {
	if a < 0 {
		a = 0
	}
	if b < 0 {
		b = 0
	}
	if a > time.Duration(math.MaxInt64)-b {
		return time.Duration(math.MaxInt64)
	}
	return a + b
}
