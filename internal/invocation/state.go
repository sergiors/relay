package invocation

import (
	"context"
	"time"
)

// State is the read/write view of a single message's invocation state, carried
// in the delivery context so the runner can decide whether to execute an
// invocation. The invocation argument is the full "<app>/<handler>" ID; the
// broker adapter never parses it.
//
// The lifecycle of a single invocation's field value (deadlines are integer
// Unix milliseconds; tokens are opaque claim identities):
//
//	attempt starts  → "running:<deadline_ms>:<n>:<token>"   (TryStart, atomic claim)
//	completes       → "ok"                                  (MarkComplete, CASed on the claim)
//	fails (retry)   → "next_attempt_at:<deadline_ms>:<n>:<token>" (RecordFailure, same claim)
//	exhausted       → "exhausted:<n>:<token>"               (MarkExhausted, CASed on the claim; the broker adapter validates it before the PostgreSQL DLQ write)
//
// A crash mid-attempt leaves "running:<deadline_ms>:<n>:<token>", whose deadline
// simply elapses (the persistent state keeps the marker; nothing expires it);
// recovery waits it out (bounded staleness of at most one timeout) and then
// reclaims it as attempt n+1 with a FRESH token. A failed attempt's
// "next_attempt_at" marker behaves the same way: if the worker crashes before
// the message is reclaimed, the marker's deadline elapses and the invocation
// becomes eligible again. Terminal "ok" and exhausted markers are never
// re-opened, and every transition that originates from an active claim CASes
// BOTH the attempt and the token, so a stale owner can never overwrite a newer
// claim's marker even if the attempt count happens to match. Malformed values
// fail closed for event delivery claims and schedule admission.
//
// Lifetime: none of these writes sets a TTL. While the message is recoverable
// (still pending in its consumer group) the state is PERSISTENT, so a
// redelivery always observes the marker regardless of how long the message sat
// pending. Only after the message leaves the pending set does the adapter switch
// the state to terminal retention (the configured invocation retention) via the
// reserved terminal marker.
type State interface {
	IsComplete(invocation string) bool
	// MarkComplete records the invocation complete, CASed on the claim returned
	// by the successful TryStart. It returns true when the invocation is
	// complete (written, or already "ok"), false when the claim is stale (a newer
	// claim owns the marker) or the marker is terminal exhausted (success must
	// never downgrade an exhaustion). A false result is NOT an error: the caller
	// treats the invocation as unresolved (leave the message pending) rather than
	// resolve it on a superseded claim's behalf.
	MarkComplete(invocation string, claim Claim) bool
	// TryStart claims the invocation for a new execution. It returns started
	// true (with the confirmed Claim) when the caller should execute, false
	// otherwise. When not started, claim.Attempt is the existing marker's attempt
	// (0 for complete, the exhausted attempt for exhausted) and wait is the
	// duration until the invocation becomes eligible again: wait > 0 means it is
	// protected by an active running deadline or a retry backoff (this or another
	// replica), and wait == 0 means it is terminal (complete or exhausted) and
	// will never be eligible again.
	//
	// protectionHorizon is the running-marker horizon persisted for a winning
	// claim: it must cover the handler timeout PLUS Relay's bounded
	// infrastructure preparation (and teardown) window, so a reclaim cannot
	// consider the invocation eligible while its container is still being
	// prepared or its handler is executing. It is a claim-protection window, not
	// the handler timeout the handler itself observes.
	//
	// It is the persisted handler-attempt boundary: the runner calls it only after
	// the concurrency and warm-budget capacity gates, so a pre-claim capacity
	// rejection spends no attempt. A crash after a confirmed claim but before the
	// caller executes leaves the running marker, whose deadline elapses and yields
	// the NEXT attempt on a later delivery — so the claimed attempt is spent even
	// though the handler never ran (the accepted at-least-once window). TryStart
	// CLAIMS but does not EXHAUST: it never writes a terminal marker and has no
	// retry budget, so a crash alone cannot dead-letter; the exhausted marker is
	// written only by MarkExhausted after a later real failed attempt.
	//
	// An error means the claim outcome is UNKNOWN (a store/transport error, or a
	// failure to generate the claim token): the caller MUST leave the message
	// pending and MUST NOT execute the handler on this delivery. It is
	// deliberately not failed open, because an ambiguous claim could run a
	// duplicate of an invocation another replica just claimed.
	TryStart(invocation string, protectionHorizon time.Duration) (started bool, claim Claim, wait time.Duration, err error)
	// ScheduleDescriptor returns the immutable admission descriptor pinned for
	// this message's schedule occurrence, or ok=false when none is pinned yet.
	// While no descriptor is pinned the occurrence resolves the CURRENT template
	// by schedule NAME on every delivery; once pinned the descriptor is the
	// single source of truth (handler, capped timeout, retries) and survives the
	// schedule's removal. A read error fails open to (zero, false): the caller
	// then resolves the current template, and the atomic admission below still
	// guarantees a single winning descriptor.
	ScheduleDescriptor() (ScheduleDescriptor, bool)
	// ScheduleRejection returns the terminal pre-admission rejection kind
	// persisted for this message's schedule occurrence, or ScheduleRejectionNone
	// when none was reserved. It is a READ-ONLY check: it never claims an
	// invocation and never writes or reserves a rejection. A read or decode
	// error (including an unknown stored kind) is returned as an error so the
	// caller keeps the message pending instead of guessing a disposition.
	ScheduleRejection() (ScheduleRejection, error)
	// TryStartScheduled is the schedule-occurrence admission boundary. It
	// atomically pins the caller's proposed descriptor (only when none is pinned)
	// and claims the invocation, so the descriptor, the attempt, and the claim
	// token become visible together and exactly one of two racing proposals wins.
	//
	// protectionMargin is the Relay-owned allowance added to the descriptor's
	// handler timeout to form the persisted running-marker horizon. It covers
	// bounded infrastructure preparation and teardown, so a reclaim cannot
	// consider the invocation eligible while its container is still being
	// prepared or its handler is executing. It is a margin, not the handler
	// timeout itself, so it stays correct when a lost descriptor race adopts
	// another replica's timeout.
	//
	// rejection==ScheduleRejectionNone means the caller has a PROPOSAL (desc
	// resolved from the CURRENT template by schedule NAME). A non-none rejection
	// (obsolete or invalid) means the caller can PROPOSE NOTHING and the
	// occurrence is terminally rejected: desc is ignored, and the rejection is
	// atomically RESERVED in the invocation state before it is reported — so a
	// rejection can never race a concurrent admission. If the occurrence
	// was already ADMITTED (another replica pinned a descriptor first), the
	// rejection is refused and the pinned descriptor adopted, so an active
	// admission always beats a rejection.
	//
	// invocationFor maps a descriptor to its "<app>/<handler>" invocation ID: on a
	// lost race the winning descriptor owns the message and its handler (not the
	// caller's) is invoked, so the callback is re-evaluated for the adopted
	// descriptor. The loop is bounded and terminates because a pinned descriptor is
	// immutable while the message is recoverable.
	//
	// It returns a ScheduleAdmission. Rejected is true only when the occurrence was
	// terminally rejected before admission (nothing was ever pinned and nothing
	// ever will be); Rejection distinguishes obsolete (ACK) from invalid (DLQ).
	// InFlight is true when an admitted invocation is still pending, and
	// ExhaustedInvocations is set when an exhausted marker must be dead-lettered
	// (the caller routes the missing DLQ entries then the
	// broker adapter ACKs). An error is a store/transport failure (or token-
	// generation failure): the claim outcome is unknown, so the caller leaves the
	// message pending and does not execute.
	TryStartScheduled(desc ScheduleDescriptor, protectionMargin time.Duration, rejection ScheduleRejection, invocationFor func(ScheduleDescriptor) string) (ScheduleAdmission, error)
	// ReserveScheduleRejection is the RESERVE-ONLY pre-admission rejection
	// boundary for a replica that can neither propose a descriptor nor execute an
	// adopted one (its app is absent from the registry). Unlike
	// TryStartScheduled, it NEVER claims or starts an invocation: it only reserves
	// the caller's terminal rejection, atomically and exactly once, and refuses it
	// when the occurrence was already admitted.
	//
	// It returns a ScheduleAdmission with Rejected true (Rejection is the
	// authoritative reserved kind: the caller's, or the one an earlier delivery
	// stored) when the reservation is in force; a zero admission when the state is
	// terminal-retained OR a terminal "ok" marker is present (the admitted
	// invocation already succeeded: the caller ACKs idempotently); InFlight true
	// when an ACTIVE marker exists, or when a descriptor is pinned with no
	// terminal marker (another replica admitted and may still be running it), so
	// the caller keeps the message PENDING; and ExhaustedInvocations set when an
	// exhausted marker owns the message, so the caller routes each listed invocation's missing DLQ entry
	// (idempotently) and the message is then ACKed. An error means the reservation
	// outcome is UNKNOWN: the caller leaves the message pending and dispositions
	// nothing.
	ReserveScheduleRejection(kind ScheduleRejection) (ScheduleAdmission, error)
	// RecordFailure persists a failed attempt's retry backoff so the invocation
	// is gated until now+backoff. The claim is the one this caller confirmed via
	// TryStart; the store CASes attempt+token against the active marker so a
	// stale owner cannot overwrite a newer claim's marker. It returns true when
	// the backoff marker was written; a false result means the claim is stale or
	// the marker is terminal (an explicit result, NOT an error), in which case the
	// message still stays pending for a later delivery to resolve. A write error
	// is logged only: if the marker is lost, the invocation becomes eligible
	// immediately (at-least-once).
	RecordFailure(invocation string, claim Claim, backoff time.Duration) bool
	// MarkExhausted records that the invocation's attempts are exhausted, making
	// it terminal (skipped like complete on redelivery), CASed on the claim
	// confirmed by the successful TryStart. It returns true when the terminal
	// marker was written; false when the claim is stale or the marker is already
	// terminal (an explicit result, NOT an error), so the caller can refuse a
	// superseded exhaustion and wait for a later delivery instead of
	// dead-lettering on a stale claim's behalf.
	MarkExhausted(invocation string, claim Claim) bool
	// IsTerminal reports whether the invocation is terminal: complete or
	// exhausted (never eligible again). It is a read-only check the runner uses
	// to decide whether a message whose last failing invocation just exhausted
	// has any runnable invocation left (if none, the message is routed to the
	// DLQ). A store read error fails open to false (not terminal), so the
	// message is conservatively left pending rather than DLQ'd.
	IsTerminal(invocation string) bool
	// ClaimClassification atomically claims this message's one-time logical
	// event classification. It returns true only for the first delivery
	// (across redeliveries and replicas) of the message; every later delivery
	// returns false. A store error returns (false, err) so the caller counts
	// nothing rather than risk a double count.
	ClaimClassification() (bool, error)
	// TraceReference returns the compact trace lineage (traceparent[|tracestate])
	// recorded for the invocation by its most recent attempt, or "" when none
	// was ever recorded. It is a best-effort durable reference used to link a
	// retry's function.invoke span back to the previous attempt; a read error
	// or an unknown/malformed value degrades to no reference, never an error.
	TraceReference(invocation string) string
	// RecordTrace persists the compact trace lineage of the invocation's current
	// attempt so a later retry (even on a restarted worker) can link back to it.
	// It is best-effort: a write error is logged and never fails the invocation,
	// and an empty lineage is a no-op. Only the trace identity and tracestate
	// are ever persisted — never baggage.
	RecordTrace(invocation, lineage string)
}

// stateContextKey is the context key carrying the per-message State into the
// Handler. It is unexported so the neutral package owns the contract; the runner
// reads it best-effort via StateFrom.
type stateContextKey struct{}

// WithState returns a child of ctx carrying the per-message State. The broker
// adapter sets this before invoking the Handler so the runner can skip
// already-completed or in-flight invocations without changing the Handler
// signature.
func WithState(ctx context.Context, state State) context.Context {
	return context.WithValue(ctx, stateContextKey{}, state)
}

// noStateKey is a marker value that masks any State already carried by a
// context. It lets a caller explicitly opt OUT of the broker lifecycle for one
// invocation (e.g. a DLQ replay), which context.WithValue cannot otherwise
// express: there is no way to remove another package's context value.
type noStateKey struct{}

// WithoutState returns a child of ctx that reports no State from StateFrom, even
// if an ancestor carried one. It is the explicit "this invocation must not
// participate in the broker lifecycle" opt-out: the runner's DLQ replay uses it
// so InvokeHandler always takes its state-free single-attempt path, regardless
// of the caller's context.
func WithoutState(ctx context.Context) context.Context {
	return context.WithValue(ctx, noStateKey{}, true)
}

// StateFrom returns the State carried in ctx, or (nil, false) if absent. A
// context marked by WithoutState always reports (nil, false), masking any state
// inherited from an ancestor. Callers must treat the value as best-effort
// context: it never panics and returns false when no invocation state was
// injected (e.g. when the runner is driven directly in tests).
func StateFrom(ctx context.Context) (State, bool) {
	if ctx.Value(noStateKey{}) != nil {
		return nil, false
	}
	state, ok := ctx.Value(stateContextKey{}).(State)
	return state, ok
}
