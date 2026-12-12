package stream

import (
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"

	"relay/internal/invocation"
)

// DefaultInvocationRetention is the fallback terminal invocation-state retention
// window applied when a ConsumerConfig does not explicitly configure one (a nil
// InvocationRetention pointer). It mirrors config.DefaultInvocationRetention
// (48h); a leaf package cannot import config, so the default lives here too. The
// worker always passes the config-resolved value, so this fallback is for direct
// NewConsumer callers and internal construction only.
//
// It is how long a message's invocation-state hash survives AFTER the message
// has left the PEL — a successful atomic ack+retain on the success, obsolete, or
// DLQ path, or a purged missing-payload PEL reference retained without an ACK.
// Recoverable state (any hash whose message is still pending and can therefore
// be redelivered) is deliberately PERSISTENT, with NO TTL: it must never expire
// out from under a redelivery, which would reset the attempt/reclaim accounting.
// The retention TTL is applied only once the message is no longer recoverable:
// by ackAndRetainTerminal (the ACK and the marker+TTL in one atomic script) for
// every path that ACKs, or by retainTerminal (marker+TTL only, no ACK) for a
// missing-payload PEL reference the server already purged.
//
// It is a retention window for terminal bookkeeping (so a completed/exhausted
// marker survives long enough to be inspected) and a cleanup safety net: if the
// retention never runs, the hash is simply leaked rather than lost — a
// persistent leak is strictly safer than premature state loss. Since the ACK and
// the retention share one atomic script, there is no longer a crash window in
// which a hash is left persistent after its message has left the PEL; a
// failed ACK stages only a PERSISTent marker (no TTL) and the TTL is applied
// once the ACK succeeds.
const DefaultInvocationRetention = 48 * time.Hour

// InvocationClaim is the stream package's name for the broker-neutral claim
// identity. The concrete Redis store and its Lua scripts use it; the runner
// consumes invocation.Claim directly.
type InvocationClaim = invocation.Claim

// ScheduleDescriptor is the stream package's name for the broker-neutral
// schedule admission contract.
type ScheduleDescriptor = invocation.ScheduleDescriptor

// ScheduleRejection is the stream package's name for the broker-neutral
// pre-admission rejection kind.
type ScheduleRejection = invocation.ScheduleRejection

// ScheduleAdmission is the stream package's name for the broker-neutral schedule
// admission result.
type ScheduleAdmission = invocation.ScheduleAdmission

const (
	// ScheduleRejectionNone means no rejection: the caller proposes a descriptor.
	ScheduleRejectionNone = invocation.ScheduleRejectionNone
	// ScheduleRejectionObsolete is a removed schedule/app: ACK, never DLQ.
	ScheduleRejectionObsolete = invocation.ScheduleRejectionObsolete
	// ScheduleRejectionInvalid is a non-firing/corrupt occurrence: DLQ.
	ScheduleRejectionInvalid = invocation.ScheduleRejectionInvalid
)

// errNoRejectionKind is returned by reserveScheduleRejection when the caller
// supplies no rejection kind: reserving an empty kind would be meaningless and
// is a programming error, so it is refused rather than written.
var errNoRejectionKind = errors.New("schedule rejection requires a kind")

// scheduleDescriptorPrefix versions the encoded descriptor grammar. A value that
// does not decode (a corrupt, future, or legacy value in the reserved field) is
// treated as absent, so a foreign marker can never be mistaken for a descriptor.
const scheduleDescriptorPrefix = "sd1"

// encodeScheduleDescriptor renders a descriptor as the opaque value stored in the
// reserved scheduleField. The names are base64url-encoded so the ":"-separated
// grammar is unambiguous regardless of name contents; the timeout is integer
// milliseconds and the retries a non-negative integer.
func encodeScheduleDescriptor(d ScheduleDescriptor) string {
	return scheduleDescriptorPrefix + ":" +
		strconv.FormatInt(d.Timeout.Milliseconds(), 10) + ":" +
		strconv.Itoa(d.Retries) + ":" +
		base64.RawURLEncoding.EncodeToString([]byte(d.Schedule)) + ":" +
		base64.RawURLEncoding.EncodeToString([]byte(d.Handler))
}

// decodeScheduleDescriptor parses the encoded descriptor value. ok=false for any
// malformed value (wrong prefix, missing/extra fields, non-canonical timeout or
// retries, bad base64), so a corrupt field degrades to "no pinned descriptor"
// rather than being misread.
func decodeScheduleDescriptor(v string) (ScheduleDescriptor, bool) {
	rest, found := strings.CutPrefix(v, scheduleDescriptorPrefix+":")
	if !found {
		return ScheduleDescriptor{}, false
	}
	parts := strings.Split(rest, ":")
	if len(parts) != 4 {
		return ScheduleDescriptor{}, false
	}
	timeoutMs, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || timeoutMs < 0 || !canonicalUint(parts[0]) {
		return ScheduleDescriptor{}, false
	}
	retries, err := strconv.Atoi(parts[1])
	if err != nil || retries < 0 || !canonicalUint(parts[1]) {
		return ScheduleDescriptor{}, false
	}
	schedule, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return ScheduleDescriptor{}, false
	}
	handler, err := base64.RawURLEncoding.DecodeString(parts[3])
	if err != nil {
		return ScheduleDescriptor{}, false
	}
	return ScheduleDescriptor{
		Schedule: string(schedule),
		Handler:  string(handler),
		Timeout:  time.Duration(timeoutMs) * time.Millisecond,
		Retries:  retries,
	}, true
}

// scheduleRejectionObsoleteValue and scheduleRejectionInvalidValue are the
// persisted encodings of the reserved rejection field. They are stable strings
// (not numbers) so the invocation-state hash stays inspectable with redis-cli.
const (
	scheduleRejectionObsoleteValue = "obsolete"
	scheduleRejectionInvalidValue  = "invalid"
)

// encodeScheduleRejection renders a rejection kind as the value stored in the
// reserved scheduleRejectionField. ScheduleRejectionNone encodes as "" (no
// reservation).
func encodeScheduleRejection(r ScheduleRejection) string {
	switch r {
	case ScheduleRejectionObsolete:
		return scheduleRejectionObsoleteValue
	case ScheduleRejectionInvalid:
		return scheduleRejectionInvalidValue
	default:
		return ""
	}
}

// decodeScheduleRejection parses a reserved rejection value. ok=false for
// ScheduleRejectionNone and any unrecognized value; the caller treats an
// unrecognized (corrupt/foreign) reservation as INVALID so it surfaces in the
// DLQ (recoverable, inspectable) rather than being silently ACKed as removed
// configuration.
func decodeScheduleRejection(v string) (ScheduleRejection, bool) {
	switch v {
	case scheduleRejectionObsoleteValue:
		return ScheduleRejectionObsolete, true
	case scheduleRejectionInvalidValue:
		return ScheduleRejectionInvalid, true
	default:
		return ScheduleRejectionNone, false
	}
}
