package redis

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/invocation"
)

// newClaimToken returns a fresh opaque claim token. A failure is returned (never
// a panic) so the caller can fail the claim closed.
func newClaimToken() (string, error) {
	return NewOpaqueToken("invocation claim")
}

// scheduleStartOutcome classifies one evaluation of the schedule admission
// boundary. It is internal: the conflict case is resolved by the
// InvocationState.TryStartScheduled adoption loop and never reaches the runner.
type scheduleStartOutcome int

const (
	// scheduleStartStarted means the invocation was claimed for a new attempt.
	scheduleStartStarted scheduleStartOutcome = iota
	// scheduleStartProtected means the invocation is protected by an active
	// running deadline or retry backoff (this or another replica).
	scheduleStartProtected
	// scheduleStartTerminal means the invocation is complete, exhausted, or its
	// hash is terminal-retained: never eligible again.
	scheduleStartTerminal
	// scheduleStartConflict means the caller's proposed descriptor differs from
	// one already pinned by another delivery; no claim was made. The caller must
	// adopt the returned pinned descriptor and retry within the same store call.
	scheduleStartConflict
	// scheduleStartNoAdmission means no descriptor is pinned AND the caller
	// proposed none (its schedule NAME is gone): the occurrence was never
	// admitted, so it is obsolete.
	scheduleStartNoAdmission
	// scheduleStartRejected means a TERMINAL pre-admission rejection was already
	// RESERVED for this message by an earlier delivery: no descriptor may ever be
	// pinned and no invocation may be claimed. The reserved kind (invalid or
	// obsolete) is carried on the result so the caller dispositions the
	// occurrence exactly as the first delivery decided, even if the current
	// template has since changed.
	scheduleStartRejected
)

// scheduleRejectionOutcome classifies one evaluation of the rejection-reservation
// boundary (see invocationStore.reserveScheduleRejection). It is the
// disposition-side companion of scheduleStartOutcome.
type scheduleRejectionOutcome int

const (
	// scheduleRejectionReserved means this call atomically wrote the reservation:
	// the occurrence is now terminally rejected and no admission can follow.
	scheduleRejectionReserved scheduleRejectionOutcome = iota
	// scheduleRejectionAlreadyReserved means a reservation already existed (a
	// redelivery after a crash, or a concurrent replica): the stored kind is
	// authoritative and this call wrote nothing.
	scheduleRejectionAlreadyReserved
	// scheduleRejectionAdmitted means a descriptor is already pinned: another
	// delivery ADMITTED the occurrence first, so the rejection is refused and the
	// caller must adopt the pinned descriptor instead. This is the admission-first
	// outcome that stops a rejection from cancelling a live admission.
	scheduleRejectionAdmitted
	// scheduleRejectionInFlight means an ACTIVE invocation marker (running / retry
	// backoff) exists for the message but no descriptor is pinned: the occurrence
	// WAS admitted by a delivery whose descriptor is not readable (a legacy/
	// pre-pinning claim, or a hand-built hash) and that attempt may still complete.
	// The rejection is refused and NO write happens; the caller keeps the message
	// PENDING (never ACK/DLQ) so the in-flight attempt is not cancelled.
	scheduleRejectionInFlight
	// scheduleRejectionExhausted means a no-descriptor TERMINAL exhausted marker
	// ("exhausted:<n>:<token>") owns the message: a legacy/pre-pinning
	// admitted invocation already exhausted and its DLQ disposition is still owed.
	// The rejection is refused and NO write happens; the caller validates each
	// invocation's marker and persists its PostgreSQL DLQ row idempotently, then
	// ACKs. It never overwrites the exhausted marker.
	scheduleRejectionExhausted
	// scheduleRejectionComplete means a no-descriptor TERMINAL "ok" marker owns the
	// message: a legacy/pre-pinning admitted invocation already succeeded. The
	// rejection is refused and NO write happens; the caller ACKs the message
	// idempotently.
	scheduleRejectionComplete
	// scheduleRejectionTerminal means the message's hash is terminal-retained
	// (its message already left the PEL): there is nothing to reject and no
	// admission can follow.
	scheduleRejectionTerminal
)

// scheduleMarker identifies ONE legacy/pre-pinning admitted invocation found by
// the reserve-only rejection scan: the hash field it was recorded under (the
// "<app>/<handler>" invocation ID) and, for an exhausted marker, its retained
// attempt count. Only exhausted markers need this identity (to dead-letter the
// invocation); active/complete markers carry no per-invocation attribution.
type scheduleMarker struct {
	// Invocation is the "<app>/<handler>" hash field the marker was found under.
	Invocation string
	// Attempt is the exhausted marker's retained attempt count (>=1).
	Attempt int
}

// scheduleMarkerKind classifies the invocation marker(s) found by the reserve
// scan, with the fixed precedence active > exhausted > complete > none. It is
// the same classification for a pinned descriptor (a current-version delivery
// pinned + claimed, then completed/exhausted) and for a no-descriptor legacy
// marker, so both callers share one disposition.
type scheduleMarkerKind int

const (
	// scheduleMarkerNone means no invocation marker was found: for a pinned
	// descriptor the caller must keep the message pending (admitted, no
	// disposition yet); with no descriptor the reservation may be written.
	scheduleMarkerNone scheduleMarkerKind = iota
	// scheduleMarkerActive means a running / retry-backoff marker exists: the
	// attempt may still complete, so the message stays pending.
	scheduleMarkerActive
	// scheduleMarkerExhausted means a terminal exhausted marker exists: each
	// listed invocation still owes a per-invocation DLQ entry.
	scheduleMarkerExhausted
	// scheduleMarkerComplete means a terminal "ok" marker exists: the admitted
	// invocation already succeeded (ACK).
	scheduleMarkerComplete
)

// scheduleRejectionResult is the store-level result of one reserveScheduleRejection
// evaluation. kind is the authoritative rejection (the stored one on
// alreadyReserved, the requested one on reserved); pinned is set on admitted;
// markerKind/markers classify the invocation marker(s) found by the scan (for the
// admitted outcome and the no-descriptor marker outcomes).
type scheduleRejectionResult struct {
	outcome    scheduleRejectionOutcome
	kind       ScheduleRejection
	pinned     ScheduleDescriptor
	hasPinned  bool
	markerKind scheduleMarkerKind
	markers    []scheduleMarker
}

// scheduleStartResult is the store-level result of ONE atomic schedule-admission
// attempt (see invocationStore.tryStartScheduled). hasPinned distinguishes a
// genuinely pinned descriptor from "none pinned" even when the descriptor's
// schedule name is empty (the state-free fallback path).
type scheduleStartResult struct {
	outcome   scheduleStartOutcome
	claim     InvocationClaim
	wait      time.Duration
	pinned    ScheduleDescriptor
	hasPinned bool
	// rejection is set only for scheduleStartRejected: the reserved terminal
	// rejection kind (invalid or obsolete) that owns the message.
	rejection ScheduleRejection
}

// maxScheduleAdoptionAttempts bounds the descriptor adoption loop: at most one
// conflict can be observed because the pinned descriptor is immutable while the
// message is recoverable, so two rounds always suffice. The bound is defensive.
const maxScheduleAdoptionAttempts = 4

// ttlMillis converts a TTL to integer milliseconds for the PEXPIRE argument.
func ttlMillis(d time.Duration) int64 {
	return int64(d / time.Millisecond)
}

// terminalField records that this message's invocation disposition is final.
// The ACK script stages it persistently before XACK, so it can remain present
// while a failed ACK leaves the source in the PEL; AckReceiptField, not this
// marker, proves ACK settlement. While terminalField is present, lifecycle
// scripts are inert and cannot reopen a completed/exhausted invocation. Like
// classificationField and traceFieldPrefix it cannot collide with a real
// invocation ID (a leading "__" is not a legal app name).
const terminalField = "__terminal"

// generationFieldPrefix is the reserved invocation-state hash field prefix
// recording the deployment generation that admitted an invocation's marker.
// It is a sibling of the lifecycle value so every existing marker grammar stays
// unchanged; a leading "__" prevents collision with a real invocation ID.
const generationFieldPrefix = "__generation:"

func generationField(invocation string) string {
	return generationFieldPrefix + invocation
}

// claimGenerationKey carries the deployment generation of the matching view
// that admitted one claim, from the invocation state handle into the store's
// tryStart script without widening the store interface.
type claimGenerationKey struct{}

func withClaimGeneration(ctx context.Context, generation int64) context.Context {
	return context.WithValue(ctx, claimGenerationKey{}, generation)
}

func claimGenerationFrom(ctx context.Context) int64 {
	generation, _ := ctx.Value(claimGenerationKey{}).(int64)
	if generation < 0 {
		return 0
	}
	return generation
}

// retentionTTLMillis returns the terminal retention TTL in integer milliseconds
// for the PEXPIRE argument passed to the retain script. Zero means terminal
// retention is DISABLED: the retain script still writes the terminal marker
// atomically but leaves the hash persistent (no expiry), so terminal/stale-
// transition guards are unchanged while no TTL is applied.
func retentionTTLMillis(retention time.Duration) int64 {
	return ttlMillis(retention)
}

// invocationKind is the parsed lifecycle state of a single invocation's field
// value. It is the discriminated union the store reads back from the value
// string.
type invocationKind int

const (
	// kindEligible means the field is absent or unparseable by the generic
	// parser. Event TryStart fails closed on a present unparseable value instead
	// of executing; schedule admission retains its unparseable-as-eligible
	// semantics.
	kindEligible invocationKind = iota
	// kindComplete means the invocation succeeded on a previous delivery.
	kindComplete
	// kindRunning means an attempt is (or was) executing, protected until its
	// deadline.
	kindRunning
	// kindNextAttempt means a failed attempt is waiting out its retry backoff,
	// protected until its deadline.
	kindNextAttempt
	// kindExhausted means the invocation's attempts are exhausted: it is
	// terminal and never eligible again (skipped like complete, but distinct so
	// the runner can tell a message whose invocations are all terminal).
	kindExhausted
)

// deliveryDisposition classifies a source delivery after the atomic ACK script
// inspected the group, PEL, and source entry. Only dispositionSettled may be
// treated as acknowledged.
type deliveryDisposition uint8

const (
	// dispositionUnknown means the body is gone and no ACK receipt proves
	// settlement. Missing data is not success, so the delivery stays unresolved.
	// It is the zero value so an uninitialized result is conservative.
	dispositionUnknown deliveryDisposition = iota
	// dispositionSettled means the delivery is resolved: it was pending under
	// this consumer and removed, an extant body is past last-delivered, or a
	// receipt proves a bodyless delivery was acknowledged.
	dispositionSettled
	// dispositionUnread means the recreated group has not delivered the entry
	// yet (the body exists); it will be replayed, so it must not be ACKed.
	dispositionUnread
	// dispositionForeignOwner means the entry is pending under another consumer
	// (a reclaim or another node's live delivery); it must not be ACKed.
	dispositionForeignOwner
	// dispositionStaleGeneration means another process recreated the group after
	// this delivery was read or claimed; it must not be ACKed.
	dispositionStaleGeneration
	// dispositionUnresolvedState means the ACK script refused complete atomic
	// invocation coverage: the hash still holds unresolved nonterminal or
	// malformed invocation state, or a supplied/missing covered obligation is
	// inconsistent. No write or XACK occurred; the delivery remains pending.
	dispositionUnresolvedState
	// dispositionUncoveredExhaustions means the ACK script refused before any
	// write or XACK because canonical exhausted markers were not covered by the
	// supplied obligations. It returns those bounded uncovered obligations so the
	// caller can persist their dead letters and revalidate settlement once.
	dispositionUncoveredExhaustions
	// dispositionDeploymentSuperseded means the settlement fence observed that
	// the shared deployment desired generation advanced beyond the matching
	// snapshot generation, so the ACK script was not run and the delivery stays
	// pending.
	dispositionDeploymentSuperseded
)

func (d deliveryDisposition) String() string {
	switch d {
	case dispositionSettled:
		return "settled"
	case dispositionUnread:
		return "unread"
	case dispositionForeignOwner:
		return "foreign_owner"
	case dispositionStaleGeneration:
		return "stale_generation"
	case dispositionUnresolvedState:
		return "unresolved_state"
	case dispositionUncoveredExhaustions:
		return "uncovered_exhaustions"
	case dispositionDeploymentSuperseded:
		return "deployment_superseded"
	default:
		return "unknown"
	}
}

// terminalAckResult is the unambiguous outcome of ackAndRetainTerminal,
// reported from ONE atomic operation: whether the message left the group PEL
// and whether its invocation-state hash was switched to terminal retention.
type terminalAckResult struct {
	// Settled reports that the source delivery is knowingly resolved in the
	// consumer group: XACK removed it, an extant body is past last-delivered, or
	// an ACK receipt proves a bodyless delivery was previously acknowledged.
	// false means the entry may still be replayed — unread because the group was
	// recreated after this delivery was read, stale because its captured group
	// token no longer matches, pending under another consumer, or unknown because
	// the body is absent with no ACK receipt.
	// The caller MUST leave it pending. A false Settled is never an error.
	Settled bool
	// Disposition explains a non-settled result and is dispositionSettled
	// whenever Settled is true. It is diagnostic only: callers must key the
	// control decision on Settled.
	Disposition deliveryDisposition
	// Removed is true when the XACK removed the message from the group PEL.
	// false means the message was not pending at ACK time (already gone, or
	// never delivered to the current group).
	Removed bool
	// Retained is true when the invocation-state hash carries terminal state;
	// DLQ-tracked ACKs also retain their ACK receipt in that hash.
	Retained bool
	// RefusalCode and RefusalField describe a status-5 invocation-state refusal:
	// a fixed low-cardinality reason and the invocation field (never a token or
	// marker value) for an actionable diagnostic.
	RefusalCode  string
	RefusalField string
	// UncoveredExhaustions lists bounded uncovered canonical exhausted
	// obligations returned by a status-6 refusal. No write or XACK occurred.
	UncoveredExhaustions []invocation.ExhaustedInvocation
}

// maxAckCoverageObligations bounds the uncovered obligations one atomic ACK
// refusal may return for shared recovery; exceeding it refuses without metadata.
const maxAckCoverageObligations = 1024

// invocationStateStore is the per-message invocation-state persistence seam:
// the concrete *invocationStore implements it against Redis; tests may
// substitute a fake. Every active-claim-originated transition takes the
// InvocationClaim returned by tryStart and CASes attempt+token against the
// current ACTIVE marker; a mismatch is returned as an explicit stale result
// (false), never a Redis error.
type invocationStateStore interface {
	// ackAndRetainTerminal acknowledges the message AND switches its
	// invocation-state hash to terminal retention in ONE Lua script, so the
	// post-XACK orphan window (a hash whose message left the PEL but never got a
	// terminal marker/TTL) cannot exist. It is the production ACK
	// boundary: the success, obsolete-schedule, malformed/DLQ, and
	// missing-payload paths all acknowledge through it, never a separate
	// XAck + retainTerminal pair.
	//
	// Terminal state is PERSISTed before XACK whenever the delivery is in the
	// PEL, including an already-terminal replay, so a failed ACK never leaves
	// expiring state on a pending message. After confirmed XACK, the script
	// writes an ACK receipt only when trackReceipt is true or a terminal hash
	// lacks its receipt, then starts retention afresh. Ordinary stateless ACKs
	// create no hash. An already-settled no-op preserves a positive TTL;
	// retention <=0 PERSISTs the settled hash.
	// trackReceipt is set for DLQ disposition ACKs, including placeholder and
	// missing-payload cases that may have unsettled rows to reconcile.
	// The delivery's shared consumer-group generation must be bound in ctx; the
	// script compares it before any terminal-state write, receipt, or XACK.
	// Missing or stale generation metadata resolves as unsettled, never success.
	// A complete, attested matching snapshot on ctx retires complete and elapsed
	// unprotected markers for unmatched invocations in the same script only when
	// the marker's admitting deployment generation is no newer than the
	// snapshot's; incomplete/unattested snapshots retire nothing and exhausted
	// obligations remain. A configured settlement fence additionally holds the
	// shared deployment desired lock across the atomic ACK script and verifies
	// the snapshot generation is still the shared desired generation.
	//
	// The result's Settled distinguishes a resolved delivery from one that is
	// still replayable: an entry that is not pending because the group was
	// recreated at ID 0 (unread), is pending under another consumer, or is
	// absent with no ACK receipt (unknown) is NOT acknowledged and
	// gets no terminal retention, so the caller MUST leave it pending even
	// though no error was returned.
	//
	// A returned error means the caller did not confirm the ACK (a wrong-type
	// state key refused before any write, or a Redis/transport failure); a
	// transport error may have happened after the script ran, so reconciliation
	// uses the receipt to determine the outcome. The caller MUST leave the DLQ
	// row unsettled. Only a confirmed NOGROUP means the group
	// disappeared mid-flight and the shared recovery path must recreate it; any
	// other error (WRONGTYPE, ACL, protocol) remains a generic failure.
	ackAndRetainTerminal(
		ctx context.Context,
		stream, group, msgID string,
		retention time.Duration,
		trackReceipt bool,
	) (terminalAckResult, error)
	completed(ctx context.Context, stream, group, msgID, invocation string) (bool, error)
	// tryStart atomically claims the invocation for a new execution when
	// eligible. On success it returns (started=true, claim) where claim carries
	// the confirmed attempt and a fresh opaque token. When not started, claim is
	// the existing marker's attempt (0 for "ok", the exhausted attempt for an
	// exhausted marker) and wait>0 while the invocation is protected by an active
	// deadline (0 when terminal).
	tryStart(
		ctx context.Context,
		stream, group, msgID, invocation string,
		now, deadline time.Time,
	) (started bool, claim InvocationClaim, wait time.Duration, err error)
	// tryStartScheduled is the schedule-path admission: it atomically pins the
	// caller's descriptor (when none is pinned) and claims the invocation in one
	// script. desc is the descriptor the caller would execute under; known reports
	// whether the caller actually knows a descriptor (false when it could neither
	// read a pinned one nor resolve a current schedule). When known is false the
	// invocation string is ignored and the script either hands back the pinned
	// descriptor to adopt (conflict) or reports no admission (obsolete). A message
	// that already carries a RESERVED pre-admission rejection reports
	// scheduleStartRejected and never pins or claims, so a reserved rejection can
	// never be raced into an admission. It returns the raw scheduleStartResult for
	// ONE script evaluation; the InvocationState handle wraps it in the bounded
	// adoption loop. A store/transport error is returned (NOT failed open) so no
	// handler runs on an ambiguous claim.
	tryStartScheduled(
		ctx context.Context,
		stream, group, msgID, invocation string,
		now, deadline time.Time,
		desc ScheduleDescriptor,
		known bool,
	) (scheduleStartResult, error)
	// reserveScheduleRejection atomically reserves a TERMINAL pre-admission
	// rejection (invalid or obsolete) for a schedule occurrence, but only when the
	// occurrence was never admitted (see reserveScheduleRejectionScript). It is the
	// disposition half of the admission boundary: a no-admission observation
	// (tryStartScheduled report 4) is completed by this call, which either writes
	// the reservation (so every later admission refuses) or reports that the
	// occurrence was ADMITTED first (so the caller adopts the pinned descriptor
	// instead of rejecting). The invocation marker(s) are classified with a fixed
	// precedence (active > exhausted > complete > none), for a pinned descriptor and
	// a no-descriptor legacy marker alike: scheduleRejectionAdmitted carries the
	// pinned descriptor plus the classification, scheduleRejectionInFlight keeps the
	// message pending, scheduleRejectionExhausted carries each still-owed invocation
	// (DLQ then ACK), and scheduleRejectionComplete is the success tail (ACK). A
	// store/transport error is returned (NOT failed open) so no rejection is
	// dispositioned on an ambiguous outcome.
	reserveScheduleRejection(
		ctx context.Context,
		stream, group, msgID string,
		kind ScheduleRejection,
	) (scheduleRejectionResult, error)
	// finishFailure CASes the caller's claim against the current active marker
	// and, on a match, writes the retry backoff marker at now+backoff. It returns
	// ok=false (an explicit stale/terminal result, never an error) when the claim
	// no longer owns the marker.
	finishFailure(
		ctx context.Context,
		stream, group, msgID, invocation string,
		claim InvocationClaim,
		backoff time.Duration,
		now time.Time,
	) (ok bool, err error)
	// markComplete CASes the caller's claim against the current active marker
	// and, on a match, writes the terminal "ok". It returns false (an explicit
	// stale/refused result, never an error) when the marker is no longer owned
	// by the claim or is already exhausted.
	markComplete(ctx context.Context, stream, group, msgID, invocation string, claim InvocationClaim) (bool, error)
	// markExhausted CASes the caller's claim against the current active marker
	// and, on a match, writes "exhausted:<attempt>:<token>" (the claim identity
	// is retained so the later PostgreSQL DLQ write can validate it). It returns
	// false when the marker is not owned by the claim.
	markExhausted(ctx context.Context, stream, group, msgID, invocation string, claim InvocationClaim) (bool, error)
	// exhaustedClaim reads the invocation's exhausted marker, returning its
	// retained claim identity (attempt + token) and whether a well-formed
	// exhausted marker is present. redis.Nil (field absent) and any
	// non-exhausted marker return ok=false.
	//
	// It is the validation boundary before a PostgreSQL dead-letter write: the
	// caller refuses to persist an entry unless the invocation still holds the
	// exact terminal attempt it attributed. Exhausted markers are terminal and
	// immutable, so a validated identity cannot be superseded; the token is
	// checked for well-formedness but is never persisted or logged. A read error
	// returns (zero, false, err), and the caller leaves the source pending.
	exhaustedClaim(ctx context.Context, stream, group, msgID, invocation string) (claim InvocationClaim, ok bool, err error)
	terminal(ctx context.Context, stream, group, msgID, invocation string) (bool, error)
	// claimClassification atomically claims the one-time event classification
	// for this message (an atomic Lua HSETNX on a reserved field). It returns
	// true only for the first caller across redeliveries and replicas.
	claimClassification(ctx context.Context, stream, group, msgID string) (bool, error)
	// traceReference returns the compact trace lineage persisted for this
	// invocation by its most recent attempt (see RecordTrace), or "" when none
	// was ever recorded. redis.Nil (field absent) is ("", nil).
	traceReference(ctx context.Context, stream, group, msgID, invocation string) (string, error)
	// scheduleDescriptor reads the message's pinned schedule admission descriptor
	// from the reserved scheduleField, or ok=false when none is pinned or the
	// value does not decode. redis.Nil (field absent) is (zero, false, nil).
	scheduleDescriptor(ctx context.Context, stream, group, msgID string) (ScheduleDescriptor, bool, error) // recordTrace atomically persists the compact trace lineage of this
	// invocation's most recent attempt under a reserved sibling field, clearing
	// any legacy TTL in the same script. It never disturbs the invocation's
	// lifecycle value, and it is inert once the hash is terminal-retained.
	recordTrace(ctx context.Context, stream, group, msgID, invocation, lineage string) error
	// retainTerminal switches the message's invocation-state hash to terminal
	// retention: it writes the reserved terminal marker and applies the retention
	// TTL in one atomic step. It must be called only AFTER the message is no
	// longer recoverable (a successful XACK, or a cleared missing-payload PEL
	// reference), because retention removes recoverability. It is monotonic and
	// never re-extends an already-terminal hash. A retention failure is logged,
	// never fatal: the hash is simply left persistent (a leak, never a premature
	// loss).
	//
	// It is the NON-XACK retention path: a missing-payload PEL reference the
	// server already purged (so there is no ACK to run), plus store-level tests.
	// Every production path that ACKs uses ackAndRetainTerminal instead, which
	// performs the ACK and the retention in a single script.
	//
	// retention is the resolved terminal window: a positive value applies that
	// PEXPIRE TTL, while zero (or negative) DISABLES retention — the marker is
	// still written atomically but the hash is left PERSISTENT instead of
	// expiring. The caller owns the resolved value (the consumer carries it from
	// ConsumerConfig.InvocationRetention), so an explicit operator disable is
	// never silently replaced by a default.
	retainTerminal(ctx context.Context, stream, group, msgID string, retention time.Duration) error
	// makeRecoverable clears any legacy/recoverable-time TTL from an EXISTING
	// invocation-state hash so it is PERSISTENT for as long as its message is
	// pending. It is called at the start of processing a delivery, before the
	// state is relied on, so a hash written by a pre-persistence Relay (with the
	// old fixed TTL) cannot expire under a redelivery. It is a no-op for a
	// missing hash and — critically — for an already terminal-retained hash (it
	// must never remove terminal retention).
	//
	// An error is a Redis-state failure, not a best-effort migration: the hash
	// may still carry its old TTL and could expire mid-delivery, so the caller
	// must NOT rely on the state, dispatch the handler, or ACK the message. It
	// leaves the message pending for a later reclaim instead, so a transient
	// Redis fault self-heals without losing the message.
	makeRecoverable(ctx context.Context, stream, group, msgID string) error
}

// classificationField is the reserved invocation-state hash field that records
// whether this message's logical-event classification (received/matched/
// unmatched) has already been claimed. It cannot collide with a real invocation
// ID, which is always "<app>/<handler>": app names are validated to
// start with [a-z0-9], so a leading "__" is not a legal app name.
const classificationField = "__classification"

// traceFieldPrefix is the reserved invocation-state hash field prefix under
// which each invocation's most recent attempt trace lineage is persisted, as
// "<prefix><invocation>" (e.g. "__trace:fn/index.run"). Like classificationField
// it cannot collide with a real invocation ID (a leading "__" is not a legal
// app name), and it is a SIBLING of the lifecycle value rather than part of
// it, so recording a lineage never disturbs eligibility parsing. The value is the
// compact traceparent[|tracestate] form (see tracing.SpanContextToString) and
// never contains baggage.
const traceFieldPrefix = "__trace:"

// scheduleField is the reserved invocation-state hash field that pins a schedule
// occurrence's admission contract (see ScheduleDescriptor). Like
// classificationField and traceFieldPrefix it cannot collide with a real
// invocation ID (a leading "__" is not a legal app name), and it is a
// sibling of the lifecycle values rather than part of them, so pinning a
// descriptor never disturbs eligibility parsing.
//
// It is written exactly once, atomically with the FIRST successful schedule
// claim (see tryStartScheduledScript), so concurrent replicas with different
// templates cannot both pin: exactly one proposal wins and every other delivery
// adopts it. While the message is recoverable the field persists (the hash has no
// TTL); terminal retention applies its TTL to the whole hash after the ACK,
// exactly like every other field.
const scheduleField = "__schedule"

// scheduleRejectionField is the reserved invocation-state hash field that
// reserves a TERMINAL pre-admission rejection (invalid or obsolete) for a
// schedule occurrence, so the rejection decision is atomic against a concurrent
// admission (F-030). Like terminalField, classificationField, traceFieldPrefix,
// and scheduleField it cannot collide with a real invocation ID (a leading "__"
// is not a legal app name); like them it is a SIBLING of the lifecycle values
// rather than part of one, so reserving a rejection never disturbs eligibility
// parsing.
//
// It is written exactly once, atomically, and only when no descriptor is pinned
// (see reserveScheduleRejectionScript): an admitted occurrence can never acquire
// a reservation, and a reserved occurrence can never be admitted. Its value is
// the rejection kind (see ScheduleRejection). While the message is recoverable
// the field persists (the hash has no TTL); terminal retention applies its TTL to
// the whole hash after the ACK, exactly like every other field.
const scheduleRejectionField = "__schedule_rejected"

// traceField returns the reserved hash field holding invocation's persisted
// trace lineage.
func traceField(invocation string) string {
	return traceFieldPrefix + invocation
}

// invocationStore is a thin Redis-backed store for per-message invocation
// state. Each key is a HASH mapping an invocation ID ("<app>/<handler>")
// to a short value describing that invocation's lifecycle for this message.
//
// The value grammar (a single string, so the same field convention stays
// greppable and forward-compatible). Deadlines are integer Unix MILLISECONDS;
// tokens are opaque crypto-random hex and are never logged, metricked, or
// written to the DLQ:
//
//	"ok"                                        → completed on a previous delivery
//	"running:<deadline_ms>:<attempt>:<token>"   → an attempt is (or was)
//	                                executing, protected until the absolute
//	                                Unix-ms deadline <deadline_ms>; <attempt> is
//	                                the 1-based handler attempt; <token> is the
//	                                opaque claim identity
//	"next_attempt_at:<deadline_ms>:<attempt>:<token>" → a failed attempt is
//	                                waiting out its retry backoff, protected
//	                                until <deadline_ms>; <token> is retained so
//	                                only this claim may write the next state
//	"exhausted:<attempt>:<token>"               → attempts exhausted; terminal,
//	                                never eligible; the claim identity is
//	                                retained so the stream layer can validate it
//	                                before persisting the PostgreSQL DLQ entry
//	(absent)                                    → eligible to execute
//
// "ok" stays bare because attempts/identity are no longer needed after
// completion. On the event path, any other value that does not parse under this
// grammar fails closed (TryStart refuses instead of overwriting it); the
// schedule admission path keeps its existing unparseable-as-eligible semantics.
//
// Dead-letter persistence is no longer recorded in this hash. routeDeliveryToDLQ writes
// an idempotent PostgreSQL row keyed by the logical source delivery and
// invocation identity, then acknowledges the source.
//
// The hash also carries reserved sibling fields that are never invocation IDs:
// classificationField (the once-per-event classification claim), terminalField
// (the final invocation disposition), AckReceiptField (confirmed DLQ source
// settlement), and one traceFieldPrefix field per invocation (the last attempt's
// compact lineage).
//
// Lifetime: while the message is still recoverable (present in the PEL and
// therefore redeliverable) the hash is PERSISTENT — no TTL. The ACK script may
// stage terminalField before XACK, but a failed ACK leaves it persistent and
// writes no receipt. A confirmed DLQ ACK writes AckReceiptField and starts
// terminal retention in the same script; ordinary stateless ACKs create no key.
// A terminal replay without a receipt gains one when its ACK is confirmed. The
// non-XACK missing-payload path retains its state without an ACK receipt; a
// bodyless delivery without receipt remains unknown to settlement
// reconciliation. A disabled (0) retention leaves terminal state and receipts
// PERSISTENT (no expiry), never weakening stale transition guards.
//
// It is the stream layer's domain (Redis), but the runner decides which
// invocations match, so the store is exposed to the runner through the
// InvocationState interface carried in the delivery context.
type invocationStore struct {
	client *redis.Client
	// consumer is this process's consumer name. The ACK script refuses to
	// acknowledge a PEL entry owned by another consumer (another node's live
	// delivery, or one this process reclaimed). It is empty for a store built
	// directly (tests), which skips the owner check.
	consumer string
}

// completed reports whether the invocation has already completed for this
// message; redis.Nil (field absent) means not completed.
func (store *invocationStore) completed(
	ctx context.Context,
	stream,
	group,
	msgID,
	invocation string,
) (bool, error) {
	value, err := store.client.HGet(ctx, InvocationStateKey(stream, group, msgID), invocation).Result()
	if err == redis.Nil {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return value == "ok", nil
}

// ackCoverageKey carries the complete exhausted-invocation coverage, the
// exceptional missing-payload skip flag, and optional matching-eligibility
// state for one ACK. They travel with the delivery context like the group
// generation so wrapped invocationStateStore decorators preserve them without
// changing the store interface.
type ackCoverageKey struct{}

type ackCoverage struct {
	skip        bool
	invocations []ackCoveredInvocation
	eligibility invocation.MatchingEligibility
	hasElig     bool
	nowMillis   int64
}

type ackCoveredInvocation struct {
	invocation string
	attempt    int
}

func withAckCoverage(ctx context.Context, covered []ackCoveredInvocation) context.Context {
	coverage := ackCoverageFrom(ctx)
	coverage.skip = false
	coverage.invocations = append([]ackCoveredInvocation(nil), covered...)
	return context.WithValue(ctx, ackCoverageKey{}, coverage)
}

func withAckSkipCoverage(ctx context.Context) context.Context {
	coverage := ackCoverageFrom(ctx)
	coverage.skip = true
	coverage.invocations = nil
	return context.WithValue(ctx, ackCoverageKey{}, coverage)
}

// withAckEligibility carries a matching snapshot and its evaluation clock for
// one ACK. Production reads the snapshot from the delivery context; this helper
// lets deterministic tests pin the clock.
func withAckEligibility(
	ctx context.Context,
	snapshot invocation.MatchingEligibility,
	now time.Time,
) context.Context {
	coverage := ackCoverageFrom(ctx)
	coverage.eligibility = snapshot.Normalized()
	coverage.hasElig = true
	if now.IsZero() {
		now = time.Now()
	}
	coverage.nowMillis = now.UnixMilli()
	return context.WithValue(ctx, ackCoverageKey{}, coverage)
}

// ackEligibility resolves the matching snapshot and evaluation clock for one
// ACK, preferring the explicit test carriage when present and otherwise reading
// the broker-neutral delivery context.
func ackEligibility(ctx context.Context) (invocation.MatchingEligibility, bool, int64) {
	coverage := ackCoverageFrom(ctx)
	if coverage.hasElig {
		now := coverage.nowMillis
		if now <= 0 {
			now = time.Now().UnixMilli()
		}
		return coverage.eligibility, true, now
	}
	if snapshot, ok := invocation.MatchingEligibilityFrom(ctx); ok {
		return snapshot, true, time.Now().UnixMilli()
	}
	return invocation.MatchingEligibility{}, false, time.Now().UnixMilli()
}

func ackCoverageFrom(ctx context.Context) ackCoverage {
	coverage, _ := ctx.Value(ackCoverageKey{}).(ackCoverage)
	return coverage
}

// terminal reports whether the invocation is terminal (complete or exhausted);
// redis.Nil (field absent) means not terminal.
func (store *invocationStore) terminal(
	ctx context.Context,
	stream,
	group,
	msgID,
	invocation string,
) (bool, error) {
	value, err := store.client.HGet(ctx, InvocationStateKey(stream, group, msgID), invocation).Result()
	if err == redis.Nil {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	kind, _, _, ok := parseInvocationState(value)
	if !ok {
		return false, nil
	}
	return kind == kindComplete || kind == kindExhausted, nil
}

// markComplete records that the invocation completed for this message via an
// atomic Lua script, CASed against the caller's claim (attempt + token). It
// writes "ok" only when the current ACTIVE marker is still owned by that exact
// claim, and treats an already-"ok" marker as an idempotent success. It
// deliberately PRESERVES an exhausted marker and refuses a stale claim: success
// must never downgrade an exhaustion (that would re-open a terminal invocation
// and could resurrect a message already routed to the DLQ)
// and a stale owner must never overwrite a newer attempt. It returns false for
// both refusals (an explicit stale result, never a Redis error). The HSET and
// PERSIST happen in the same script, so the completed marker keeps the hash
// PERSISTENT (recoverable); the retention TTL is applied only after the XACK.
func (store *invocationStore) markComplete(
	ctx context.Context,
	stream,
	group,
	msgID,
	invocation string,
	claim InvocationClaim,
) (bool, error) {
	if !claim.Valid() {
		return false, nil
	}
	key := InvocationStateKey(stream, group, msgID)
	ok, err := markCompleteScript.Run(ctx, store.client, []string{key},
		invocation,
		claim.Attempt,
		claim.Token,
		terminalField,
	).Int64()
	if err != nil {
		return false, err
	}
	return ok == 1, nil
}

// tryStart attempts to claim the invocation for a new execution via one atomic
// Lua script. Go generates a crypto-random claim token BEFORE the EVAL; the
// script checks eligibility, then writes "running:<deadline_ms>:<n>:<token>" and
// PERSISTs the key, all in the SAME script. So concurrent callers cannot both
// observe a marker that is absent or past its deadline: exactly one EVAL claims
// it (with its unique token), and every other caller sees the new running marker
// and is protected (started=false, wait>0). There is no separate TTL command, so
// a claim can never be left without a TTL.
//
// A hash already switched to terminal retention (its message left the PEL) is
// never re-opened: the script reports it terminal without writing.
//
// Eligibility is exact integer-millisecond: a running/next_attempt_at marker is
// protected iff now_ms < deadline_ms and eligible iff now_ms >= deadline_ms,
// compared as decimal strings in Lua (no floating point, no clock-skew fudge).
//
// The decision outcomes:
//
//	"ok"                         → already complete; not started (attempt 0, no wait)
//	"exhausted:<n>:<token>"      → attempts exhausted; not started (attempt n, no wait)
//	"running|next_attempt_at:<dl_ms>:<n>:<token>" with now < dl
//	                             → a protected attempt is in flight or waiting
//	                               out its backoff; not started, wait = dl-now (ms)
//	terminal-retained hash       → not started (attempt 0, no wait)
//	absent or deadline elapsed   → eligible: claim with a fresh token at
//	                               attempt n+1 (or 1) and report started
//	malformed value (event path) → error, no write (fail closed); schedule
//	                               admission retains its unparseable-as-eligible
//	                               semantics.
//
// A new claim token is generated with crypto/rand; a generation failure is
// returned (NOT failed open) so the runner leaves the message pending rather
// than execute under an unverifiable claim. A transport error is likewise
// returned: the claim outcome is genuinely unknown, so the runner must leave the
// message pending rather than run an ambiguous duplicate.
func (store *invocationStore) tryStart(
	ctx context.Context,
	stream,
	group,
	msgID,
	invocation string,
	now,
	deadline time.Time,
) (started bool, claim InvocationClaim, wait time.Duration, err error) {
	token, err := newClaimToken()
	if err != nil {
		return false, InvocationClaim{}, 0, err
	}
	key := InvocationStateKey(stream, group, msgID)
	res, err := tryStartScript.Run(ctx, store.client, []string{key},
		invocation,
		strconv.FormatInt(now.UnixMilli(), 10),
		strconv.FormatInt(deadline.UnixMilli(), 10),
		token,
		terminalField,
		generationField(invocation),
		strconv.FormatInt(claimGenerationFrom(ctx), 10),
	).Slice()
	if err != nil {
		return false, InvocationClaim{}, 0, err
	}
	if len(res) < 3 {
		// The script always returns three elements; a short reply is a protocol
		// violation, so treat the claim as unconfirmed rather than guess.
		return false, InvocationClaim{}, 0, fmt.Errorf("tryStart: unexpected script reply of length %d", len(res))
	}
	started = ToInt64(res[0]) == 1
	attempt := int(ToInt64(res[1]))
	if started {
		claim = InvocationClaim{Attempt: attempt, Token: token}
		return true, claim, 0, nil
	}
	// Not started: the reply carries the existing marker's attempt and, when
	// protected, its deadline (as a millisecond string) for the exact wait.
	claim = InvocationClaim{Attempt: attempt}
	dlStr, ok := res[2].(string)
	if !ok {
		return false, claim, 0, fmt.Errorf("tryStart: unexpected deadline reply type %T", res[2])
	}
	if dlStr != "0" {
		dlMs, perr := strconv.ParseInt(dlStr, 10, 64)
		if perr != nil {
			return false, claim, 0, fmt.Errorf("tryStart: bad deadline reply %q: %w", dlStr, perr)
		}
		wait = time.Duration(dlMs-now.UnixMilli()) * time.Millisecond
		if wait < time.Millisecond {
			wait = time.Millisecond
		}
	}
	return false, claim, wait, nil
}

// tryStartScheduled is the schedule-path atomic admission. It runs
// tryStartScheduledScript, which in ONE EVAL pins the caller's descriptor (only
// when none is pinned) and claims the invocation, so the descriptor and the claim
// become visible together and exactly one of two racing proposals wins. A caller
// with no descriptor (known=false: its schedule NAME is gone and nothing was
// pinned) either adopts the pinned descriptor or is told the occurrence was never
// admitted (obsolete).
//
// It returns the raw ONE-evaluation result; the bounded adoption loop lives in
// invocationState.TryStartScheduled. The pinned descriptor is returned on every
// outcome so the caller can adopt a winning proposal it lost the race to.
//
// desc/known describe what the caller knows: known=false means it could neither
// read a pinned descriptor nor resolve the current schedule, so it supplies no
// proposal and the script either hands back the pinned descriptor (conflict) or
// reports no admission (obsolete). invocation is the invocation ID derived from
// desc and is ignored when known is false.
func (store *invocationStore) tryStartScheduled(
	ctx context.Context,
	stream,
	group,
	msgID,
	invocation string,
	now,
	deadline time.Time,
	desc ScheduleDescriptor,
	known bool,
) (scheduleStartResult, error) {
	token, err := newClaimToken()
	if err != nil {
		return scheduleStartResult{}, err
	}
	encoded := ""
	if known {
		encoded = encodeScheduleDescriptor(desc)
	}
	key := InvocationStateKey(stream, group, msgID)
	res, err := tryStartScheduledScript.Run(ctx, store.client, []string{key},
		invocation,
		strconv.FormatInt(now.UnixMilli(), 10),
		strconv.FormatInt(deadline.UnixMilli(), 10),
		token,
		terminalField,
		scheduleField,
		encoded,
		scheduleRejectionField,
	).Slice()
	if err != nil {
		return scheduleStartResult{}, err
	}
	if len(res) < 4 {
		// The script always returns at least four elements; a short reply is a
		// protocol violation, so treat the claim as unconfirmed rather than guess.
		return scheduleStartResult{}, fmt.Errorf("tryStartScheduled: unexpected script reply of length %d", len(res))
	}
	outcomeCode := ToInt64(res[0])
	attempt := int(ToInt64(res[1]))
	dlStr, ok := res[2].(string)
	if !ok {
		return scheduleStartResult{}, fmt.Errorf("tryStartScheduled: unexpected deadline reply type %T", res[2])
	}
	pinnedStr, ok := res[3].(string)
	if !ok {
		return scheduleStartResult{}, fmt.Errorf("tryStartScheduled: unexpected pinned reply type %T", res[3])
	}
	pinned, hasPinned := decodeScheduleDescriptor(pinnedStr)

	out := scheduleStartResult{claim: InvocationClaim{Attempt: attempt}, pinned: pinned, hasPinned: hasPinned}
	switch outcomeCode {
	case 0: // started
		out.outcome = scheduleStartStarted
		out.claim = InvocationClaim{Attempt: attempt, Token: token}
	case 1: // protected
		out.outcome = scheduleStartProtected
		if dlStr != "0" {
			dlMs, perr := strconv.ParseInt(dlStr, 10, 64)
			if perr != nil {
				return scheduleStartResult{}, fmt.Errorf("tryStartScheduled: bad deadline reply %q: %w", dlStr, perr)
			}
			out.wait = time.Duration(dlMs-now.UnixMilli()) * time.Millisecond
			if out.wait < time.Millisecond {
				out.wait = time.Millisecond
			}
		}
	case 2: // terminal
		out.outcome = scheduleStartTerminal
	case 3: // conflict: adopt the pinned descriptor
		out.outcome = scheduleStartConflict
	case 4: // no admission
		out.outcome = scheduleStartNoAdmission
	case 5: // rejected: a terminal pre-admission rejection is already reserved
		if len(res) < 5 {
			return scheduleStartResult{}, fmt.Errorf("tryStartScheduled: rejected reply missing the reservation kind")
		}
		rejStr, ok := res[4].(string)
		if !ok {
			return scheduleStartResult{}, fmt.Errorf("tryStartScheduled: unexpected rejection reply type %T", res[4])
		}
		rej, ok := decodeScheduleRejection(rejStr)
		if !ok {
			// A foreign/corrupt reservation must surface (recoverable, inspectable)
			// rather than be silently ACKed: treat it as invalid so the caller
			// dead-letters it.
			rej = ScheduleRejectionInvalid
		}
		out.outcome = scheduleStartRejected
		out.rejection = rej
	default:
		return scheduleStartResult{}, fmt.Errorf("tryStartScheduled: unexpected outcome code %d", outcomeCode)
	}
	return out, nil
}

// reserveScheduleRejection atomically reserves a terminal pre-admission
// rejection for a schedule occurrence via reserveScheduleRejectionScript. It
// writes the reservation only when the occurrence was never admitted, so a
// rejection can never cancel a live admission. A message with a pinned descriptor
// reports scheduleRejectionAdmitted, carrying the pinned descriptor for adoption
// AND the invocation marker's classification, so a reserve-only (app-absent)
// caller can complete a terminal disposition while TryStartScheduled still adopts.
// A no-descriptor marker reports scheduleRejectionInFlight (active → pending),
// scheduleRejectionExhausted (each exhausted "<app>/<handler>" + attempt still
// owed a DLQ entry), or scheduleRejectionComplete ("ok" → ACK). It never ACKs and
// never writes a terminal marker, so an invalid reservation leaves the message
// pending until its DLQ placeholder is persisted.
func (store *invocationStore) reserveScheduleRejection(
	ctx context.Context,
	stream, group, msgID string,
	kind ScheduleRejection,
) (scheduleRejectionResult, error) {
	if kind == ScheduleRejectionNone {
		return scheduleRejectionResult{}, errNoRejectionKind
	}
	res, err := reserveScheduleRejectionScript.Run(ctx, store.client,
		[]string{InvocationStateKey(stream, group, msgID)},
		terminalField,
		scheduleRejectionField,
		scheduleField,
		encodeScheduleRejection(kind),
	).Slice()
	if err != nil {
		return scheduleRejectionResult{}, err
	}
	if len(res) < 2 {
		// The script always returns at least two elements; a short reply is a
		// protocol violation, so treat the reservation as unconfirmed rather than
		// guess.
		return scheduleRejectionResult{}, fmt.Errorf("reserveScheduleRejection: unexpected script reply of length %d", len(res))
	}
	code := ToInt64(res[0])
	value, ok := res[1].(string)
	if !ok {
		return scheduleRejectionResult{}, fmt.Errorf("reserveScheduleRejection: unexpected reply type %T", res[1])
	}
	out := scheduleRejectionResult{}
	switch code {
	case 0: // terminal-retained
		out.outcome = scheduleRejectionTerminal
	case 1: // already reserved: the stored kind is authoritative
		out.outcome = scheduleRejectionAlreadyReserved
		if rej, ok := decodeScheduleRejection(value); ok {
			out.kind = rej
		} else {
			out.kind = ScheduleRejectionInvalid
		}
	case 2: // admitted first: adopt the pinned descriptor + marker classification
		desc, ok := decodeScheduleDescriptor(value)
		if !ok {
			return scheduleRejectionResult{}, fmt.Errorf("reserveScheduleRejection: pinned descriptor does not decode")
		}
		kindStr, ok := res[2].(string)
		if !ok {
			return scheduleRejectionResult{}, fmt.Errorf("reserveScheduleRejection: unexpected marker kind reply type %T", res[2])
		}
		mk, markers, merr := decodeScheduleMarkerPayload(kindStr, res[3:])
		if merr != nil {
			return scheduleRejectionResult{}, merr
		}
		out.outcome = scheduleRejectionAdmitted
		out.pinned, out.hasPinned = desc, true
		out.markerKind, out.markers = mk, markers
	case 3: // reserved by this call
		out.outcome = scheduleRejectionReserved
		if rej, ok := decodeScheduleRejection(value); ok {
			out.kind = rej
		} else {
			out.kind = kind
		}
	case 4: // no-descriptor admitted marker: classify the terminal disposition
		mk, markers, merr := decodeScheduleMarkerPayload(value, res[2:])
		if merr != nil {
			return scheduleRejectionResult{}, merr
		}
		out.markerKind, out.markers = mk, markers
		switch mk {
		case scheduleMarkerActive:
			out.outcome = scheduleRejectionInFlight
		case scheduleMarkerComplete:
			out.outcome = scheduleRejectionComplete
		case scheduleMarkerExhausted:
			out.outcome = scheduleRejectionExhausted
		default:
			return scheduleRejectionResult{}, fmt.Errorf("reserveScheduleRejection: unexpected marker kind %q", value)
		}
	default:
		return scheduleRejectionResult{}, fmt.Errorf("reserveScheduleRejection: unexpected outcome code %d", code)
	}
	return out, nil
}

// decodeScheduleMarkerPayload parses a reserve reply's marker kind and its
// optional trailing {invocation, attempt} pairs. Only 'exhausted' carries pairs;
// any other kind with trailing elements is a protocol violation. It is the single
// decoder shared by the admitted (code 2) and no-descriptor (code 4) replies.
func decodeScheduleMarkerPayload(kindStr string, rest []any) (scheduleMarkerKind, []scheduleMarker, error) {
	var kind scheduleMarkerKind
	switch kindStr {
	case "active":
		kind = scheduleMarkerActive
	case "complete":
		kind = scheduleMarkerComplete
	case "exhausted":
		kind = scheduleMarkerExhausted
	case "none":
		kind = scheduleMarkerNone
	default:
		return scheduleMarkerNone, nil, fmt.Errorf("reserveScheduleRejection: unexpected marker kind %q", kindStr)
	}
	if kind != scheduleMarkerExhausted {
		if len(rest) != 0 {
			return scheduleMarkerNone, nil, fmt.Errorf("reserveScheduleRejection: %s marker reply has %d unexpected trailing elements", kindStr, len(rest))
		}
		return kind, nil, nil
	}
	markers, err := decodeScheduleMarkers(rest)
	if err != nil {
		return scheduleMarkerNone, nil, err
	}
	return kind, markers, nil
}

// decodeScheduleMarkers parses the trailing {invocation, attempt} pairs of an
// "exhausted" reserve reply into scheduleMarkers. A malformed pair is a protocol
// violation (the script writes only field names and canonical attempts), so it is
// refused rather than guessed. An attempt must be >= 1 (the marker grammar
// enforces it) and the invocation must be a non-empty "<app>/<handler>" field.
func decodeScheduleMarkers(rest []any) ([]scheduleMarker, error) {
	if len(rest) == 0 || len(rest)%2 != 0 {
		return nil, fmt.Errorf("reserveScheduleRejection: exhausted reply has %d trailing elements, want a positive even count", len(rest))
	}
	out := make([]scheduleMarker, 0, len(rest)/2)
	for i := 0; i < len(rest); i += 2 {
		inv, ok := rest[i].(string)
		if !ok {
			return nil, fmt.Errorf("reserveScheduleRejection: exhausted invocation reply type %T", rest[i])
		}
		if inv == "" {
			return nil, fmt.Errorf("reserveScheduleRejection: exhausted reply has an empty invocation")
		}
		attempt := int(ToInt64(rest[i+1]))
		if attempt < 1 {
			return nil, fmt.Errorf("reserveScheduleRejection: exhausted invocation %q has attempt %d, want >= 1", inv, attempt)
		}
		out = append(out, scheduleMarker{Invocation: inv, Attempt: attempt})
	}
	return out, nil
}

// finishFailure records a failed attempt by CASing the caller's claim against
// the current active marker and, on a match, atomically persisting a
// "next_attempt_at" marker so the invocation is gated by its retry backoff until
// now+backoff. The script reads the current marker and:
//
//   - writes next_attempt_at ONLY when the current running/next-attempt marker
//     is owned by the caller's exact claim (attempt AND token). A stale owner
//     whose running deadline elapsed and whose invocation was re-claimed by a
//     newer claim CASes against a different attempt/token and is a no-op, so it
//     can never overwrite the newer marker;
//   - preserves a terminal "ok" or exhausted marker, and an absent/unparseable
//     marker, as a no-op (returns false);
//
// The returned bool reports whether the transition was applied. A false is an
// explicit stale/terminal result, NOT a Redis error. The HSET and PERSIST happen
// in the same script, so the backoff marker keeps the hash PERSISTENT (the
// message is still recoverable and must not expire before its deadline). A
// transport error is returned so the caller can leave the field as-is
// (immediately eligible — at-least-once).
func (store *invocationStore) finishFailure(
	ctx context.Context,
	stream,
	group,
	msgID,
	invocation string,
	claim InvocationClaim,
	backoff time.Duration,
	now time.Time,
) (bool, error) {
	if !claim.Valid() {
		return false, nil
	}
	key := InvocationStateKey(stream, group, msgID)
	next := now.Add(backoff)
	ok, err := finishFailureScript.Run(ctx, store.client, []string{key},
		invocation,
		claim.Attempt,
		claim.Token,
		strconv.FormatInt(next.UnixMilli(), 10),
		terminalField,
	).Int64()
	if err != nil {
		return false, err
	}
	return ok == 1, nil
}

// markExhausted records that the invocation's attempts are exhausted via the
// atomic markExhausted script, CASed against the caller's claim (attempt +
// token). It writes the terminal "exhausted:<attempt>:<token>" marker (retaining
// the claim identity for the later PostgreSQL DLQ validation) so a redelivery
// skips it without re-running. A terminal/already-ok/absent marker, or a stale
// claim, is a no-op (returns false). It returns false for those refusals (an
// explicit stale result, never a Redis error).
func (store *invocationStore) markExhausted(
	ctx context.Context,
	stream,
	group,
	msgID,
	invocation string,
	claim InvocationClaim,
) (bool, error) {
	if !claim.Valid() {
		return false, nil
	}
	key := InvocationStateKey(stream, group, msgID)
	ok, err := markExhaustedScript.Run(ctx, store.client, []string{key},
		invocation,
		claim.Attempt,
		claim.Token,
		terminalField,
	).Int64()
	if err != nil {
		return false, err
	}
	return ok == 1, nil
}

// exhaustedClaim reads the invocation's exhausted marker and returns its
// retained claim identity. A missing field (redis.Nil), a non-exhausted marker,
// or a malformed value reports ok=false with no error; the caller then refuses
// to persist a dead-letter entry and leaves the source delivery pending.
//
// The read is a single HGET. An exhausted marker is terminal: no lifecycle
// transition can overwrite it, so the validated identity cannot be superseded
// between validation and the PostgreSQL insert. The token is parsed for
// well-formedness only and never leaves this package.
func (store *invocationStore) exhaustedClaim(
	ctx context.Context,
	stream,
	group,
	msgID,
	invocation string,
) (InvocationClaim, bool, error) {
	value, err := store.client.HGet(ctx, InvocationStateKey(stream, group, msgID), invocation).Result()
	if err == redis.Nil {
		return InvocationClaim{}, false, nil
	}
	if err != nil {
		return InvocationClaim{}, false, err
	}
	claim, ok := parseExhaustedValue(value)
	if !ok {
		return InvocationClaim{}, false, nil
	}
	return claim, true, nil
}

// ackAndRetainTerminal acknowledges the message and switches its
// invocation-state hash to terminal retention via ONE atomic script (see
// ackAndRetainTerminalScript). It is the production ACK boundary: it replaces
// the former bare XAck followed by a separate retainTerminal call, whose gap
// could leak a persistent invocation hash once the message had already left the
// PEL. The store shells out to a single EVAL, so the ACK and the
// retention take effect together when Redis confirms the script result. A
// transport error can make the result ambiguous; the in-hash ACK receipt lets
// later DLQ reconciliation distinguish a completed script from a failed one.
func (store *invocationStore) ackAndRetainTerminal(
	ctx context.Context,
	stream,
	group,
	msgID string,
	retention time.Duration,
	trackReceipt bool,
) (terminalAckResult, error) {
	generation, ok := deliveryGroupGeneration(ctx)
	if !ok {
		var err error
		generation, err = ReadGroupGeneration(ctx, store.client, stream, group)
		if err != nil {
			return terminalAckResult{}, err
		}
	}
	trackReceiptArg := int64(0)
	if trackReceipt {
		trackReceiptArg = 1
	}
	coverage := ackCoverageFrom(ctx)
	skipCoverageArg := int64(0)
	if coverage.skip {
		skipCoverageArg = 1
	}
	eligibility, hasEligibility, nowMillis := ackEligibility(ctx)
	eligibleCompleteArg := int64(0)
	eligibleGeneration := int64(0)
	matched := []string(nil)
	if hasEligibility {
		eligibleGeneration = eligibility.DeploymentGeneration
		matched = eligibility.Matched
		if eligibility.RetirementAuthorized() {
			eligibleCompleteArg = 1
		}
	}
	args := []any{
		group,
		msgID,
		terminalField,
		retentionTTLMillis(retention),
		store.consumer,
		AckReceiptField,
		trackReceiptArg,
		generation,
		skipCoverageArg,
		eligibleCompleteArg,
		strconv.FormatInt(nowMillis, 10),
		strconv.FormatInt(eligibleGeneration, 10),
		strconv.Itoa(len(matched)),
	}
	for _, invocationID := range matched {
		args = append(args, invocationID)
	}
	for _, covered := range coverage.invocations {
		args = append(args, covered.invocation, strconv.Itoa(covered.attempt))
	}
	res, err := ackAndRetainTerminalScript.Run(ctx, store.client,
		[]string{
			InvocationStateKey(stream, group, msgID),
			stream,
			GroupGenerationKey(stream, group),
		},
		args...,
	).Slice()
	if err != nil {
		return terminalAckResult{}, err
	}
	if len(res) < 3 {
		// The script always returns three elements; a short reply is a protocol
		// violation, so treat the outcome as unconfirmed rather than guess.
		return terminalAckResult{}, fmt.Errorf("ackAndRetainTerminal: unexpected script reply of length %d", len(res))
	}
	status := ToInt64(res[0])
	var disposition deliveryDisposition
	switch status {
	case 0:
		disposition = dispositionSettled
	case 1:
		disposition = dispositionUnread
	case 2:
		disposition = dispositionForeignOwner
	case 3:
		disposition = dispositionUnknown
	case 4:
		disposition = dispositionStaleGeneration
	case 5:
		disposition = dispositionUnresolvedState
	case 6:
		disposition = dispositionUncoveredExhaustions
	default:
		return terminalAckResult{}, fmt.Errorf("ackAndRetainTerminal: unexpected status %d", status)
	}
	result := terminalAckResult{
		Settled:     disposition == dispositionSettled,
		Disposition: disposition,
		Removed:     ToInt64(res[1]) == 1,
		Retained:    ToInt64(res[2]) == 1,
	}
	switch disposition {
	case dispositionUnresolvedState:
		if len(res) >= 4 {
			result.RefusalCode, _ = res[3].(string)
		}
		if len(res) >= 5 {
			result.RefusalField, _ = res[4].(string)
		}
	case dispositionUncoveredExhaustions:
		uncovered, err := parseUncoveredExhaustions(res[3:])
		if err != nil {
			return terminalAckResult{}, err
		}
		result.UncoveredExhaustions = uncovered
	}
	return result, nil
}

// parseUncoveredExhaustions decodes the bounded {invocation, attempt} pairs of
// a status-6 ACK refusal. Every pair must carry a canonical <app>/<handler>
// field and a positive attempt; malformed or unbounded replies are protocol
// errors rather than guessed results.
func parseUncoveredExhaustions(rest []any) ([]invocation.ExhaustedInvocation, error) {
	if len(rest) == 0 || len(rest)%2 != 0 {
		return nil, fmt.Errorf("ackAndRetainTerminal: uncovered reply has %d trailing elements, want a positive even count", len(rest))
	}
	if len(rest)/2 > maxAckCoverageObligations {
		return nil, fmt.Errorf("ackAndRetainTerminal: uncovered reply exceeds %d obligations", maxAckCoverageObligations)
	}
	out := make([]invocation.ExhaustedInvocation, 0, len(rest)/2)
	seen := make(map[string]struct{}, len(rest)/2)
	for i := 0; i < len(rest); i += 2 {
		field, ok := rest[i].(string)
		if !ok {
			return nil, fmt.Errorf("ackAndRetainTerminal: uncovered invocation reply type %T", rest[i])
		}
		app, handler, valid := strings.Cut(field, "/")
		if !valid || app == "" || handler == "" || strings.HasPrefix(field, "__") {
			return nil, fmt.Errorf("ackAndRetainTerminal: uncovered invocation %q is not a canonical identity", field)
		}
		if _, duplicate := seen[field]; duplicate {
			return nil, fmt.Errorf("ackAndRetainTerminal: duplicate uncovered invocation %q", field)
		}
		attempt := int(ToInt64(rest[i+1]))
		if attempt < 1 {
			return nil, fmt.Errorf("ackAndRetainTerminal: uncovered invocation %q has attempt %d, want >= 1", field, attempt)
		}
		seen[field] = struct{}{}
		out = append(out, invocation.ExhaustedInvocation{
			App:      app,
			Handler:  handler,
			Attempts: attempt,
		})
	}
	slices.SortFunc(out, func(a, b invocation.ExhaustedInvocation) int {
		return strings.Compare(a.Invocation(), b.Invocation())
	})
	return out, nil
}

// retainTerminal switches the message's invocation-state hash to terminal
// retention via the atomic retainTerminal script: it writes the reserved
// terminal marker and applies the retention TTL in one step. It is the
// NON-XACK retention path: it runs only when there is no message to ACK — a
// missing-payload PEL reference the server already purged — plus store-level
// tests. Every production path that ACKs uses ackAndRetainTerminal, which does
// the ACK and the retention in a single script. The marker makes every lifecycle
// script inert, so a stale in-memory delivery cannot mutate the retained state
// or remove the TTL. The upgrade is monotonic: a repeated call never re-extends
// an already-terminal hash. A missing key is a no-op (nothing to retain).
//
// retention is the resolved terminal window: >0 applies the PEXPIRE TTL, while
// <=0 disables retention (the marker is written but the hash is left PERSISTENT,
// never inheriting a residual TTL). The script receives the millisecond value,
// so a disabled window is passed as 0 (see retentionTTLMillis).
func (store *invocationStore) retainTerminal(ctx context.Context, stream, group, msgID string, retention time.Duration) error {
	_, err := retainTerminalScript.Run(ctx, store.client,
		[]string{InvocationStateKey(stream, group, msgID)},
		terminalField,
		retentionTTLMillis(retention),
	).Int64()
	return err
}

// makeRecoverable clears any TTL from the message's invocation-state hash so it
// is PERSISTENT while the message is pending. It is the migration hook for a
// hash written by a pre-persistence Relay (or any legacy fixed-TTL write): a
// message that sat pending longer than the old TTL would otherwise lose its
// attempt/reclaim accounting on redelivery. It is a no-op for a missing hash and
// for an already terminal-retained hash unless the exact message is currently
// in the PEL; a replayed terminal hash must be persistent until its ACK resolves.
// A stale in-memory delivery with no PEL entry never revives terminal retention.
//
// An error is returned to the caller as a Redis-state failure, never swallowed:
// the hash may still carry its old TTL and could expire mid-delivery, so the
// caller must not rely on it, run the handler, or ACK the message. The caller
// leaves the message pending so a later reclaim retries it.
func (store *invocationStore) makeRecoverable(ctx context.Context, stream, group, msgID string) error {
	_, err := makeRecoverableScript.Run(ctx, store.client,
		[]string{InvocationStateKey(stream, group, msgID), stream},
		group,
		msgID,
		terminalField,
	).Int64()
	return err
}

// claimClassification atomically claims this message's one-time logical-event
// classification. It uses an atomic Lua script around HSETNX on the reserved
// classificationField: exactly one caller (across redeliveries, reclaims, and
// replicas) receives true and therefore counts the event once; every later
// delivery of the same message sees the field present and receives false. The
// claim is written before the runner classifies, so a crash between the claim
// and the metric increment can only LOSE a count for that event — it can never
// double-count one. The key is PERSISTed in the same script, but only when the
// claim actually wrote the field, so repeated losers add no writes.
//
// The claim lives and dies with the message's invocation-state hash: a terminal
// path (successful ACK, obsolete ACK, or DLQ routing) switches that hash to
// terminal retention only after the message leaves the PEL, and the retention
// marker makes a stale claim request report "already taken". While the message
// is recoverable the hash is persistent, so the claim can never expire out from
// under a redelivery and re-classify the same logical event.
//
// On a Redis error it returns (false, err): the caller must NOT count the
// event, because it cannot prove the claim. Failing open here would risk
// double-counting on redelivery, and classification counters are exact
// partition counts, not at-least-once accounting.
func (store *invocationStore) claimClassification(ctx context.Context, stream, group, msgID string) (bool, error) {
	key := InvocationStateKey(stream, group, msgID)
	set, err := claimClassificationScript.Run(ctx, store.client, []string{key},
		classificationField,
		terminalField,
	).Int()
	if err != nil {
		return false, err
	}
	return set == 1, nil
}

// traceReference reads the compact trace lineage recorded for this invocation by
// its most recent attempt, under the reserved sibling field. redis.Nil (never
// recorded) is ("", nil). A read error returns ("", err); the caller treats it
// as no reference (best-effort lineage must never fail an invocation).
func (store *invocationStore) traceReference(ctx context.Context, stream, group, msgID, invocation string) (string, error) {
	value, err := store.client.HGet(ctx, InvocationStateKey(stream, group, msgID), traceField(invocation)).Result()
	if err == redis.Nil {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return value, nil
}

// scheduleDescriptor reads the message's pinned schedule admission descriptor
// from the reserved scheduleField. redis.Nil (field absent) and a value that does
// not decode both report ok=false (no pinned descriptor), so a foreign or corrupt
// marker degrades to "resolve the current template" rather than being misread.
func (store *invocationStore) scheduleDescriptor(ctx context.Context, stream, group, msgID string) (ScheduleDescriptor, bool, error) {
	value, err := store.client.HGet(ctx, InvocationStateKey(stream, group, msgID), scheduleField).Result()
	if err == redis.Nil {
		return ScheduleDescriptor{}, false, nil
	}
	if err != nil {
		return ScheduleDescriptor{}, false, err
	}
	desc, ok := decodeScheduleDescriptor(value)
	return desc, ok, nil
}

// recordTrace persists the compact trace lineage of this invocation's most
// recent attempt under the reserved sibling field, via one atomic Lua script
// that also clears any legacy TTL (the message is recoverable, so its state must
// be persistent). Only the lifecycle hash field is touched; the invocation's
// lifecycle value is never disturbed, and a terminal-retained hash is left
// untouched. An empty lineage is a no-op (nothing to record).
func (store *invocationStore) recordTrace(ctx context.Context, stream, group, msgID, invocation, lineage string) error {
	if lineage == "" {
		return nil
	}
	key := InvocationStateKey(stream, group, msgID)
	_, err := recordTraceScript.Run(ctx, store.client, []string{key},
		traceField(invocation),
		lineage,
		terminalField,
	).Int64()
	return err
}

// runningValue encodes a protected attempt as the field value
// "running:<deadline_ms>:<attempt>:<token>". The "running:" prefix distinguishes
// it from the "ok" completion sentinel; the deadline is the integer Unix-ms at
// which the attempt is considered abandoned; the token is the opaque claim
// identity.
func runningValue(deadline time.Time, claim InvocationClaim) string {
	return "running:" + strconv.FormatInt(deadline.UnixMilli(), 10) + ":" +
		strconv.Itoa(claim.Attempt) + ":" + claim.Token
}

// nextAttemptValue encodes a failed attempt's retry deadline and claim as
// "next_attempt_at:<deadline_ms>:<attempt>:<token>".
func nextAttemptValue(deadline time.Time, claim InvocationClaim) string {
	return "next_attempt_at:" + strconv.FormatInt(deadline.UnixMilli(), 10) + ":" +
		strconv.Itoa(claim.Attempt) + ":" + claim.Token
}

// validClaimToken reports whether tok is a well-formed claim token: a non-empty
// run of lowercase hex digits, matching the Lua parser's [0-9a-f]+ (tokens are
// generated by newClaimToken). It is strict so a corrupt token can never be
// mistaken for a real claim.
func validClaimToken(tok string) bool {
	if tok == "" {
		return false
	}
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return len(tok) <= 64
}

// parseExhaustedValue parses "exhausted:<attempt>:<token>" into its claim.
// ok=false for any malformed value.
func parseExhaustedValue(v string) (claim InvocationClaim, ok bool) {
	rest, found := strings.CutPrefix(v, "exhausted:")
	if !found {
		return InvocationClaim{}, false
	}
	attemptStr, token, found := strings.Cut(rest, ":")
	if !found {
		return InvocationClaim{}, false
	}
	if !canonicalUint(attemptStr) {
		return InvocationClaim{}, false
	}
	n, err := strconv.Atoi(attemptStr)
	if err != nil || n < 1 || !validClaimToken(token) {
		return InvocationClaim{}, false
	}
	return InvocationClaim{Attempt: n, Token: token}, true
}

// parseActiveValue parses "<deadline_ms>:<attempt>:<token>" (the suffix after a
// "running:"/"next_attempt_at:" prefix) into its deadline and claim. ok=false
// for any malformed value.
func parseActiveValue(s string) (deadline time.Time, claim InvocationClaim, ok bool) {
	dlStr, rest, found := strings.Cut(s, ":")
	if !found {
		return time.Time{}, InvocationClaim{}, false
	}
	attemptStr, token, found := strings.Cut(rest, ":")
	if !found {
		return time.Time{}, InvocationClaim{}, false
	}
	if !canonicalUint(dlStr) || !canonicalUint(attemptStr) {
		return time.Time{}, InvocationClaim{}, false
	}
	dlMs, err := strconv.ParseInt(dlStr, 10, 64)
	if err != nil {
		return time.Time{}, InvocationClaim{}, false
	}
	n, err := strconv.Atoi(attemptStr)
	if err != nil || n < 1 || !validClaimToken(token) {
		return time.Time{}, InvocationClaim{}, false
	}
	return time.UnixMilli(dlMs), InvocationClaim{Attempt: n, Token: token}, true
}

// canonicalUint reports whether s is a canonical non-negative decimal integer:
// a non-empty run of digits with no leading zero (so "0" is canonical, "01" is
// not). The Lua eligibility compare (lt_uint) is exact only for canonical
// values, so the Go parser rejects non-canonical deadlines too, keeping the two
// sides consistent and treating a corrupt deadline as eligible.
func canonicalUint(s string) bool {
	if s == "" {
		return false
	}
	if len(s) > 1 && s[0] == '0' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// parseInvocationState decodes a field value into its kind, deadline (for
// active markers), and the claim's attempt count. It returns ok=false for any
// value that is not a well-formed marker (e.g. a corrupt marker).
// Event TryStart refuses such a present value; schedule admission retains its
// existing unparseable-as-eligible semantics.
func parseInvocationState(v string) (kind invocationKind, deadline time.Time, attempts int, ok bool) {
	switch {
	case v == "ok":
		return kindComplete, time.Time{}, 0, true
	case strings.HasPrefix(v, "running:"):
		dl, claim, ok := parseActiveValue(v[len("running:"):])
		if !ok {
			return kindEligible, time.Time{}, 0, false
		}
		return kindRunning, dl, claim.Attempt, true
	case strings.HasPrefix(v, "next_attempt_at:"):
		dl, claim, ok := parseActiveValue(v[len("next_attempt_at:"):])
		if !ok {
			return kindEligible, time.Time{}, 0, false
		}
		return kindNextAttempt, dl, claim.Attempt, true
	case strings.HasPrefix(v, "exhausted:"):
		claim, ok := parseExhaustedValue(v)
		if !ok {
			return kindEligible, time.Time{}, 0, false
		}
		return kindExhausted, time.Time{}, claim.Attempt, true
	default:
		return kindEligible, time.Time{}, 0, false
	}
}
