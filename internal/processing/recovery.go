package processing

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"relay/internal/delivery"
	"relay/internal/invocation"
)

// maxHistoricalExhaustionObligations bounds one bounded historical exhaustion
// recovery pass. A delivery that matches more terminal exhausted invocations
// than this is refused fail-closed rather than silently truncating dead letters.
const maxHistoricalExhaustionObligations = 1024

// addHistoricalExhausted merges the attributed exhaustion set with uncovered
// obligations returned by settlement refusal. The merged aggregate is bounded
// and conflicting attempt identities for the same invocation are rejected
// rather than silently deduplicated.
func addHistoricalExhausted(
	attributed, recovered []invocation.ExhaustedInvocation,
) (merged []invocation.ExhaustedInvocation, added int, err error) {
	if len(attributed) > maxHistoricalExhaustionObligations ||
		len(recovered) > maxHistoricalExhaustionObligations ||
		len(attributed)+len(recovered) > maxHistoricalExhaustionObligations {
		return nil, 0, fmt.Errorf(
			"historical exhaustion aggregate exceeds bound %d (%d attributed + %d recovered)",
			maxHistoricalExhaustionObligations, len(attributed), len(recovered))
	}

	attempts := make(map[string]int, len(attributed)+len(recovered))
	merged = make([]invocation.ExhaustedInvocation, 0, len(attributed)+len(recovered))
	add := func(iv invocation.ExhaustedInvocation, source string) error {
		if iv.App == "" || iv.Handler == "" || iv.Attempts < 1 {
			return fmt.Errorf("%w: %s invocation %q is incomplete",
				invocation.ErrMalformedInvocationState, source, iv.Invocation())
		}
		invocationID := iv.Invocation()
		if existing, ok := attempts[invocationID]; ok {
			if existing != iv.Attempts {
				return fmt.Errorf(
					"%w: conflicting attempt identity for invocation %q (%d vs %d)",
					invocation.ErrMalformedInvocationState, invocationID, existing, iv.Attempts)
			}
			return nil
		}
		attempts[invocationID] = iv.Attempts
		merged = append(merged, iv)
		return nil
	}
	for _, iv := range attributed {
		if err := add(iv, "attributed"); err != nil {
			return nil, 0, err
		}
	}
	extra := append([]invocation.ExhaustedInvocation(nil), recovered...)
	slices.SortFunc(extra, func(a, b invocation.ExhaustedInvocation) int {
		return strings.Compare(a.Invocation(), b.Invocation())
	})
	for _, iv := range extra {
		before := len(merged)
		if err := add(iv, "recovered"); err != nil {
			return nil, 0, err
		}
		if len(merged) > before {
			added++
		}
	}
	if len(merged) > maxHistoricalExhaustionObligations {
		return nil, 0, fmt.Errorf(
			"historical exhaustion aggregate has %d obligations, exceeding bound %d",
			len(merged), maxHistoricalExhaustionObligations)
	}
	return merged, added, nil
}

// recoverUncoveredExhaustions performs the single recovery+revalidation pass
// after an atomic settlement refusal returned bounded uncovered exhausted
// obligations without writing or acknowledging. It merges the attributed and
// recovered sets, dead-letters the aggregate once, and does not loop on a
// second refusal.
func (p *Processor) recoverUncoveredExhaustions(
	ctx context.Context,
	coord Coordinator,
	msg delivery.Message,
	deliveryNum int64,
	replayPayload []byte,
	original error,
	attributed []invocation.ExhaustedInvocation,
	uncovered []invocation.ExhaustedInvocation,
) (outcome string, spanErr error) {
	merged, recovered, err := addHistoricalExhausted(attributed, uncovered)
	if err != nil {
		p.log.Error("Message: historical exhaustion recovery refused; leaving pending",
			"message_id", msg.ID,
			"delivery_attempt", deliveryNum,
			"error", err,
		)
		return "pending", err
	}
	reason := withRecoveredExhaustions(original, merged, recovered)
	p.log.Error("Message: historical exhausted invocation(s) recovered; routing to DLQ",
		"message_id", msg.ID,
		"delivery_attempt", deliveryNum,
		"recovered_invocations", recovered,
		"reason", reason,
	)
	settlement := coord.DeadLetter(ctx, msg, reason, deliveryNum, replayPayload)
	return p.deadLetterOutcome(msg.ID, deliveryNum, reason, settlement)
}

// attributedExhaustions extracts the runner's per-invocation exhaustion
// metadata from a terminal handler error, preserving the original entries
// (including any underlying causes) for the DLQ reason.
func attributedExhaustions(err error) []invocation.ExhaustedInvocation {
	var exhausted *invocation.HandlerExhaustedError
	if !errors.As(err, &exhausted) || len(exhausted.Invocations) == 0 {
		return nil
	}
	return append([]invocation.ExhaustedInvocation(nil), exhausted.Invocations...)
}

// withRecoveredExhaustions returns the terminal DLQ error extended with the
// recovered obligations. With no additions the original error is preserved
// verbatim so its reason text and error chain do not change.
//
// When obligations are added, the merged HandlerExhaustedError comes first so
// errors.As finds the complete attribution, while the original error remains in
// the chain so wrapper-sensitive checks such as errors.Is(ErrEventOversized)
// keep working. A direct HandlerExhaustedError already carries all entry causes
// copied into merged, so it needs no duplicate wrapper.
func withRecoveredExhaustions(
	original error,
	merged []invocation.ExhaustedInvocation,
	recovered int,
) error {
	if recovered == 0 {
		return original
	}
	exhausted := &invocation.HandlerExhaustedError{Invocations: merged}
	if original == nil {
		return exhausted
	}
	if _, ok := original.(*invocation.HandlerExhaustedError); ok {
		return exhausted
	}
	return errors.Join(exhausted, original)
}
