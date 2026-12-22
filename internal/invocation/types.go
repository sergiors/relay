package invocation

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Claim identifies ONE successful claim of an invocation's execution slot. It
// is the compare-and-set identity every active-claim-originated transition must
// present:
//
//   - Attempt is the 1-based handler attempt of this claim (the count that
//     drives retry/exhaustion, persisted as handler_attempts).
//   - Token is a crypto-random, opaque nonce generated immediately before the
//     claim's write. The store writes it only when the claim wins, so it is a
//     unique per-claim identity that cannot be guessed or shared.
//
// Token is deliberately opaque: it must never be logged, used as a metric
// label, or persisted to the DLQ. It exists only so the store can reject a
// stale owner whose attempt number happens to coincide with the live marker
// (e.g. an attempt whose lease was reclaimed by a flow that re-used the count);
// the attempt number alone is not a sufficient CAS key.
type Claim struct {
	Attempt int
	Token   string
}

// Valid reports whether the claim carries a usable attempt and token. A zero
// claim (no confirmed claim) is rejected by every CAS transition rather than
// reaching the store.
func (c Claim) Valid() bool {
	return c.Attempt >= 1 && c.Token != ""
}

// ScheduleDescriptor is the immutable admission contract of ONE schedule
// occurrence: the schedule's stable NAME, the exact handler it admitted, the
// capped handler timeout, and the retry budget. It is NOT sensitive (no secret,
// no payload) and is persisted in the invocation state, so it may be read back
// on any delivery.
//
// It exists to freeze a schedule occurrence's execution contract at its FIRST
// admission. Before admission the occurrence resolves the CURRENT template by
// schedule NAME on every delivery (a handler change under the same name takes
// effect, and a removed name is obsolete). After the first successful admission
// the descriptor pins handler/timeout/retries, so a later template change (or the
// schedule's removal) can no longer reset the claim/attempts or cancel an
// invocation that is mid-retry/DLQ: it completes under the contract it started
// with. The schedule NAME remains the occurrence/dedup identity; the descriptor
// is execution provenance only, and invocation/DLQ attribution stays
// handler-based ("<app>/<handler>").
type ScheduleDescriptor struct {
	// Schedule is the schedule's stable name (the template schedules[].name).
	Schedule string
	// Handler is the exact handler admitted ("module.function").
	Handler string
	// Timeout is the capped per-invocation handler timeout.
	Timeout time.Duration
	// Retries is the retry budget (additional attempts after the first).
	Retries int
}

// ScheduleRejection classifies a TERMINAL pre-admission rejection of a schedule
// occurrence: the occurrence was never admitted and can never be admitted, so it
// must be dispositioned without running a handler. The two kinds are distinct and
// must stay distinct end to end:
//
//   - ScheduleRejectionObsolete: the schedule NAME (or its app) is gone from the
//     current configuration. The removal is intentional, so the occurrence is
//     ACKed — never retried, never dead-lettered.
//   - ScheduleRejectionInvalid: the occurrence is well-formed as an envelope but
//     can never succeed against the current template (a non-firing scheduled_at,
//     or an unparseable current cron). It is terminal and non-retryable, so it is
//     dead-lettered.
//
// A rejection is RESERVED in the invocation state before any disposition, and
// the reservation is authoritative for every later delivery: admission refuses a
// reserved message, and a retry uses the reserved kind rather than re-deriving it
// from a possibly-changed template. ScheduleRejectionNone means "no rejection":
// the caller has a descriptor to propose.
type ScheduleRejection int

const (
	// ScheduleRejectionNone means no rejection: the caller proposes a descriptor.
	ScheduleRejectionNone ScheduleRejection = iota
	// ScheduleRejectionObsolete is a removed schedule/app: ACK, never DLQ.
	ScheduleRejectionObsolete
	// ScheduleRejectionInvalid is a non-firing/corrupt occurrence: DLQ.
	ScheduleRejectionInvalid
)

// ScheduleAdmission is the resolved result of the schedule admission boundary as
// seen by the runner: the descriptor that owns the message, whether this caller
// claimed the invocation, whether the occurrence was terminally REJECTED before
// admission (never admitted and never admissible), whether an admission exists
// that this caller must NOT act on (InFlight: keep the message pending), and
// whether a legacy no-descriptor admitted invocation still owes a DLQ
// disposition (ExhaustedInvocations). A zero ScheduleAdmission with
// Started/Rejected/InFlight all false and no ExhaustedInvocations means the
// invocation is protected or terminal (Claim/Wait carry the marker details,
// exactly like TryStart).
type ScheduleAdmission struct {
	// Started is true when the caller should execute the handler for this attempt.
	Started bool
	// Claim is the confirmed claim when Started, or the existing marker's claim
	// (Attempt 0 for complete/terminal-retained, >0 for exhausted/protected) when
	// not started.
	Claim Claim
	// Wait is the duration until the invocation becomes eligible again; > 0 means
	// it is protected by an active running deadline or a retry backoff.
	Wait time.Duration
	// Descriptor is the immutable descriptor that owns the message: the pinned
	// one (adopted if this caller's proposal lost a race), or the caller's
	// proposal on a successful first pin. It is the single source of truth for
	// the handler, capped timeout, and retry budget for this message from now on,
	// and is always set unless Rejected, InFlight, or ExhaustedInvocations is set.
	Descriptor ScheduleDescriptor
	// Rejected is true when the occurrence was terminally rejected before
	// admission and can never be admitted: no descriptor is pinned and none ever
	// will be. The rejection is reserved in the invocation state, so every
	// later delivery (including a redelivery after a crash) reports the SAME
	// Rejection and dispositions it identically.
	Rejected bool
	// Rejection distinguishes the two terminal rejection kinds: obsolete (removed
	// configuration → ACK) or invalid (non-firing/corrupt → DLQ). It is set only
	// when Rejected is true.
	Rejection ScheduleRejection
	// InFlight is true when the message is already ADMITTED but this caller must
	// NOT act on the admission: a reserve-only caller whose app is absent and
	// cannot execute the pinned descriptor, or a rejection arriving after an
	// admission whose descriptor is not pinned and whose marker is ACTIVE
	// (a legacy/pre-pinning running or retry-backoff claim that may still
	// complete). The message must stay PENDING — never ACKed, never DLQ'd — so a
	// replica that can run the invocation completes it. It is mutually exclusive
	// with Started, Rejected, and ExhaustedInvocations.
	InFlight bool
	// ExhaustedInvocations is set when a legacy/pre-pinning no-descriptor exhausted
	// marker (or several, under different handler identities) owns the message:
	// every listed invocation is already exhausted and still owes a per-invocation
	// DLQ entry. The runner returns a HandlerExhaustedError carrying them, so the
	// broker adapter validates each marker and persists the missing PostgreSQL rows
	// idempotently, then ACKs. It is mutually exclusive with Started, Rejected,
	// and InFlight. A no-descriptor legacy "ok" marker instead yields a ZERO
	// admission (nothing to do: the completion ACK is the normal success tail).
	ExhaustedInvocations []ExhaustedInvocation
}

// ErrInvocationNotEligible is returned (wrapped) by the runner's Handle when the
// message cannot be resolved this delivery and must stay pending: at least one
// matched invocation was skipped pending because it is protected by an active
// running deadline or retry backoff (this or another replica), rejected for
// capacity before claiming an attempt (concurrency slot timeout or saturated
// warm-container budget), superseded by a newer claim, or lifecycle-cancelled
// before claim; or exhaustion was observed for a matched invocation but its
// terminal verification or exhaustion metadata is incomplete (for example a
// failed terminal-state read). The aggregate checks claim failures, retryable
// failures, and outstanding unavailable matches before returning this pending
// sentinel; a claim failure is surfaced ahead of it as an error wrapping both
// ErrInvocationNotEligible and ErrInvocationClaimUnconfirmed. The broker adapter
// treats ErrInvocationNotEligible as "leave the message pending without counting
// a retry or routing to the DLQ": the protected or unresolved invocation may
// still complete or fail on its own, and incomplete exhaustion metadata must not
// be ACKed or dead-lettered, so the message must not be acknowledged. This is
// what fixes the cross-replica ACK hazard: a replica that reclaims a message
// whose invocation is still in flight on another replica must not ACK it.
var ErrInvocationNotEligible = errors.New("invocation not eligible")

// ErrInvocationClaimUnconfirmed is returned (wrapped together with
// ErrInvocationNotEligible) by the runner when an invocation's claim could not
// be confirmed because the invocation-state store failed: the claim outcome is
// genuinely unknown, so the message must stay pending and the handler must NOT
// run on that delivery. It exists to make a claim failure distinguishable (for
// logs and tests) from the ordinary protected-skip signal, while preserving the
// exact same pending/no-ACK contract via the wrapped ErrInvocationNotEligible.
var ErrInvocationClaimUnconfirmed = errors.New("invocation claim unconfirmed")

// ErrInvocationExhausted is returned (wrapped) by the runner's Handle when a
// failing invocation's attempts are exhausted AND every other matched invocation
// is complete or also exhausted, so the message is terminal and must be routed
// to the DLQ. The broker adapter routes the whole message to the DLQ; every
// exhausted invocation gets its own DLQ entry (see HandlerExhaustedError).
//
// Historical exhausted markers for invocations that are no longer in the
// current matched set are not recovered by Handle. Settlement refusal in the
// shared processing path can return bounded uncovered terminal exhausted
// obligations, which are dead-lettered before one revalidated settlement;
// unresolved or malformed state refuses settlement and keeps the message
// pending.
var ErrInvocationExhausted = errors.New("invocation exhausted")

// ErrMalformedInvocationState reports durable invocation state that does not
// follow the canonical marker grammar or invocation identity shape. Settlement
// refuses it fail-closed instead of silently ignoring or overwriting an
// ambiguous historical obligation.
var ErrMalformedInvocationState = errors.New("invocation state is malformed")

// ExhaustedInvocation identifies one terminal exhausted invocation: the exact
// app and handler, the handler attempt that exhausted (the 1+retries bound
// reached, sourced from the invocation retry state, never the broker delivery
// count), and the underlying failure cause when it is known.
//
// It is the unit of per-invocation DLQ attribution: the adapter writes one DLQ
// entry per ExhaustedInvocation, so a message matching several apps or
// handlers that all exhaust produces one entry each, with exact metadata.
// Shared settlement recovery also builds these records from durable terminal
// exhausted markers whose app or handler is no longer in the current matched
// set, preserving the marker's exact attempt count.
type ExhaustedInvocation struct {
	// App is the exact app name.
	App string
	// Handler is the exact handler string ("module.function").
	Handler string
	// Attempts is the 1-based handler attempt that exhausted. It is always >= 1
	// for a real exhausted invocation.
	Attempts int
	// Err is the underlying failure that exhausted this invocation, when known.
	// It is nil on a terminal-skip redelivery, where the invocation was already
	// marked exhausted by an earlier delivery and its original cause is no
	// longer available.
	Err error
}

// Invocation returns the "<app>/<handler>" invocation ID used by the
// per-message invocation state.
func (e ExhaustedInvocation) Invocation() string {
	return e.App + "/" + e.Handler
}

// Reason returns the human-readable exhaustion reason for this invocation,
// naming the exact app/handler and attempt count so the DLQ `reason`
// field stays consistent with the entry's `handler_attempts` and metadata.
func (e ExhaustedInvocation) Reason() string {
	reason := fmt.Sprintf("app %q handler %q exhausted after %d handler attempts",
		e.App, e.Handler, e.Attempts)
	if e.Err != nil {
		reason += ": " + e.Err.Error()
	}
	return reason
}

// HandlerExhaustedError is the runner's terminal exhaustion signal. It wraps
// ErrInvocationExhausted (so errors.Is keeps matching) and carries the full set
// of exhausted invocations for the message, each with its exact app,
// handler, and exhausted handler attempt. Handle aggregates EVERY exhausted
// matched invocation (both those that exhausted on this delivery and those
// already marked exhausted on a previous delivery), so a multi-app or
// multi-handler message dead-letters each invocation individually with correct
// metadata.
//
// The shared processing path may extend Invocations with historical exhausted
// markers recovered from durable state before invoking the broker adapter's
// dead-letter operation, so removed apps or handlers still receive their owed
// dead letters before the source ACK.
//
// The broker adapter extracts Invocations when it dead-letters the message so
// each DLQ entry's handler_attempts is attributed from the handler retry state,
// never from the broker delivery count. That distinction matters because a
// handler attempt advances on each admitted TryStart claim — normally matching a
// real execution, but a post-claim crash can spend a claim unexecuted, so the
// persisted count can exceed the real execution count — while a message can be
// reclaimed (delivered) many times without claiming a new attempt, so
// deliveries >= handler_attempts and the delivery count stays diagnostic only.
type HandlerExhaustedError struct {
	// Invocations is the exhausted invocation set. It is non-empty on this
	// error in production; an empty set degrades to the bare sentinel reason.
	Invocations []ExhaustedInvocation
}

// Error reports the exhaustion reason in the stable, human-readable form the
// DLQ `reason` field uses: the ErrInvocationExhausted sentinel followed by the
// per-invocation exhaustion message(s). A single invocation reads
// `invocation exhausted: app "fn" handler "h" exhausted after 5 handler
// attempts: ...`; multiple invocations are joined. The sentinel is emitted
// exactly once.
func (e *HandlerExhaustedError) Error() string {
	switch len(e.Invocations) {
	case 0:
		return ErrInvocationExhausted.Error()
	case 1:
		return ErrInvocationExhausted.Error() + ": " + e.Invocations[0].Reason()
	default:
		parts := make([]string, 0, len(e.Invocations))
		for _, iv := range e.Invocations {
			parts = append(parts, iv.Reason())
		}
		return fmt.Sprintf("%s: %d invocations exhausted: %s",
			ErrInvocationExhausted, len(e.Invocations), strings.Join(parts, "; "))
	}
}

// Unwrap returns ErrInvocationExhausted (so errors.Is(err,
// ErrInvocationExhausted) keeps matching) plus each invocation's underlying
// cause, preserving the full error chain for callers that inspect the causes.
func (e *HandlerExhaustedError) Unwrap() []error {
	errs := []error{ErrInvocationExhausted}
	for _, iv := range e.Invocations {
		if iv.Err != nil {
			errs = append(errs, iv.Err)
		}
	}
	return errs
}

// ErrInvocationObsolete is returned (wrapped) by the runner when an invocation
// no longer exists in the current app/template configuration — the
// app or its schedule entry/handler was removed while the message was
// pending. Obsolete invocations are terminal and MUST NOT be retried or
// routed to the DLQ: their removal was an intentional configuration change,
// so the broker adapter acknowledges the message instead.
var ErrInvocationObsolete = errors.New("invocation obsolete")

// ErrScheduleInvalid is returned (wrapped) by the runner when a schedule
// occurrence is well-formed as an envelope but is semantically invalid against
// the CURRENT template: the named app and schedule exist and are available, but
// scheduled_at is not a real firing of the schedule's current cron definition
// (including timezone/DST), or the schedule's cron could not be parsed. Such a
// claim can never succeed, so it is terminal and non-retryable: the broker
// adapter routes the message to the DLQ (never a retry, never a silent
// ACK-as-success). It is deliberately distinct from ErrInvocationObsolete
// (removed configuration, ACKed) and from a temporary/unavailable failure
// (retried).
var ErrScheduleInvalid = errors.New("schedule occurrence invalid")
