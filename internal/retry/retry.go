// Package retry owns Relay's handler retry policy: the configured retry-count
// range and default, the total attempt budget, and the fixed handler backoff
// schedule.
//
// It is deliberately separate from the stream consumer's infrastructure
// backoff (internal/stream). Handler retries are persisted per invocation and
// gate a later delivery; the stream backoff paces Redis reconnects and message
// reclaims. The two schedules must not be conflated.
package retry

import (
	"fmt"
	"time"
)

const (
	// MinRetries is the smallest accepted retry count: only the initial
	// attempt.
	MinRetries = 0

	// DefaultRetries is the number of additional executions a rule attempts
	// after its initial attempt (0 = only the initial attempt). A rule that
	// omits `retries` resolves to this value, so by default a failing
	// invocation is attempted 1 + DefaultRetries = 5 times in total before it
	// is considered exhausted and the message is routed to the DLQ.
	DefaultRetries = 4

	// MaxRetries is the inclusive upper bound on a rule's `retries`: the
	// accepted range is 0..MaxRetries, so a failing invocation is attempted at
	// most 1 + MaxRetries = 101 times before it is exhausted and routed to the
	// DLQ. It exists so a typo or generated value cannot keep an invocation
	// pending for an impractically long time, and so the downstream
	// 1 + retries attempt arithmetic can never overflow (a value near MaxInt
	// would wrap negative and never reach the exhaustion test).
	MaxRetries = 100
)

// ResolveRetries parses an optional rule retry count. A nil value (omitted)
// yields DefaultRetries; any non-integer value (a string, a float, a bool, ...)
// or an integer outside [MinRetries, MaxRetries] is rejected. Zero is valid
// (only the initial attempt).
//
// This is the single resolution point for BOTH the event and the schedule
// schema, and the parse-boundary enforcement point for MaxRetries: every rule
// is built through app.ParseTemplate, so the downstream 1 + retries attempt
// bound can never overflow and a runaway attempt budget can never be persisted.
// The upper-bound error is actionable: it names the value and the accepted
// range.
func ResolveRetries(raw any) (int, error) {
	if raw == nil {
		return DefaultRetries, nil
	}
	n, ok := raw.(int)
	if !ok {
		return 0, fmt.Errorf("retries must be a non-negative integer, got %v", raw)
	}
	if n < MinRetries {
		return 0, fmt.Errorf("retries %d must be non-negative", n)
	}
	if n > MaxRetries {
		return 0, fmt.Errorf(
			"retries %d must be between %d and %d", n, MinRetries, MaxRetries)
	}
	return n, nil
}

// MaxAttempts returns the total execution budget for a configured number of
// additional retries: the initial attempt plus the retries. A negative value
// (which ResolveRetries rejects) degrades to one attempt and an above-max value
// clamps to the policy cap, so a malformed internal value can neither underflow
// the exhaustion test nor restore an unbounded attempt budget.
func MaxAttempts(retries int) int {
	if retries < MinRetries {
		return 1
	}
	if retries > MaxRetries {
		retries = MaxRetries
	}
	return 1 + retries
}

// handlerBackoff is the fixed, non-configurable handler schedule: attempt
// 1 -> 1m, 2 -> 2m, 3 -> 5m, 4+ -> 10m. The retry COUNT is configured per
// rule; the delays are not.
var handlerBackoff = [...]time.Duration{
	time.Minute,
	2 * time.Minute,
	5 * time.Minute,
	10 * time.Minute,
}

// Backoff returns the delay after a failed attempt with the given completed
// attempt number. Attempts before the first are treated as the first, and
// attempts beyond the table stay capped at its final entry.
func Backoff(completedAttempts int) time.Duration {
	if completedAttempts <= 1 {
		return handlerBackoff[0]
	}
	index := completedAttempts - 1
	if index >= len(handlerBackoff) {
		index = len(handlerBackoff) - 1
	}
	return handlerBackoff[index]
}
