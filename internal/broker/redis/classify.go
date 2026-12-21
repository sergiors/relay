package redis

import (
	"errors"
	"time"

	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/envelope"
	"relay/internal/processing"
)

// dlqEntry builds ONE broker-neutral dead-letter entry for one exhausted
// invocation (or, for a message that never reached a handler, the placeholder
// with NoHandler app/handler and an explicit 0 handler attempt count).
//
// Two distinct counts are carried, deliberately:
//
//   - Deliveries is the source delivery count (the retry counter read from
//     XPENDING and passed through the consumer/reclaim flow). It counts every
//     message redelivery, including redeliveries that skipped a protected
//     invocation, so it is >= HandlerAttempts.
//   - HandlerAttempts is the handler execution attempt that exhausted this
//     invocation's per-invocation retry state, i.e. the count that actually
//     drove the exhaustion decision. It comes from the runner's typed
//     exhaustion error; a message routed before a handler ran is explicitly 0,
//     never fabricated from the delivery count.
//
// The entry ID is derived from the source delivery identity plus the invocation
// identity, so writing the same exhaustion again is idempotent by primary key.
// The Event payload is supplied by the caller: an oversized message passes only
// its bounded diagnostic summary. ReplayPayload is the decoded logical handler
// payload, and is nil for a message that can never be replayed.
func dlqEntry(
	deliveryID, source, messageID, group, consumer, event string,
	replayPayload []byte,
	spec dlqEntrySpec,
	deliveries int64,
	timestamp time.Time,
) dlq.Entry {
	return dlq.Entry{
		ID:              dlq.NewIDForDelivery(deliveryID, spec.invocation),
		Source:          source,
		SourceGroup:     group,
		SourceMessageID: messageID,
		DeliveryID:      deliveryID,
		Consumer:        consumer,
		Event:           event,
		ReplayPayload:   replayPayload,
		Reason:          spec.reason,
		App:             spec.app,
		Handler:         spec.handler,
		InvocationKey:   spec.invocation,
		Deliveries:      deliveries,
		HandlerAttempts: spec.attempts,
		Trace:           spec.trace,
		Timestamp:       timestamp.UTC().Format(time.RFC3339),
	}
}

// exhaustedInvocationsFromError extracts the exhausted invocation metadata from
// the runner's terminal exhaustion signal. It returns nil when the error is not
// a *HandlerExhaustedError (e.g. a malformed-message DLQ routing that never
// reached the handler), which routeDeliveryToDLQ maps onto one placeholder entry with
// an explicit handler_attempts of 0 — a delivery count is never mistaken for a
// handler attempt count. Entries with a non-positive attempt count are dropped
// defensively so a zero cannot be persisted for a real invocation.
func exhaustedInvocationsFromError(err error) []ExhaustedInvocation {
	var exhausted *HandlerExhaustedError
	if !errors.As(err, &exhausted) {
		return nil
	}
	out := make([]ExhaustedInvocation, 0, len(exhausted.Invocations))
	for _, iv := range exhausted.Invocations {
		if iv.Attempts > 0 && iv.App != "" && iv.Handler != "" {
			out = append(out, iv)
		}
	}
	return out
}

// dlqEntrySpec is one DLQ entry to write: exactly one exhausted invocation (or,
// for a message with no handler invocation, the placeholder). The invocation ID
// is empty when the entry has no per-invocation exhaustion marker to consult
// (the malformed-message path), so routeDeliveryToDLQ neither checks nor marks
// persistence for it.
type dlqEntrySpec struct {
	app      string
	handler  string
	attempts int
	reason   string
	// invocation is the full per-message invocation identity key used to record
	// this entry's persistence in the invocation-state hash and persisted as the
	// entry's InvocationKey. It is empty when there is no invocation (malformed
	// message routed pre-handler).
	invocation string
	// trace is the OPTIONAL compact lineage of the final failed invocation,
	// read from the invocation-state hash by routeDeliveryToDLQ just before the write
	// (see dlqTraceFor). Empty for the placeholder or when no lineage was
	// recorded.
	trace string
}

// dlqEntrySpecs expands the runner's terminal exhaustion error into one DLQ
// entry per exhausted invocation. A message matching several apps or
// handlers is therefore dead-lettered as one precisely-attributed entry each,
// with its own attempt count and reason. When the error carries no typed
// invocation metadata (a malformed message routed pre-handler), a single
// placeholder entry is produced with "-" app/handler and an explicit 0
// handler_attempts, never a fabricated count.
func dlqEntrySpecs(reason error) []dlqEntrySpec {
	invocations := exhaustedInvocationsFromError(reason)
	if len(invocations) == 0 {
		return []dlqEntrySpec{{
			app:     dlq.NoHandler,
			handler: dlq.NoHandler,
			reason:  reason.Error(),
		}}
	}
	specs := make([]dlqEntrySpec, 0, len(invocations))
	seen := make(map[string]bool, len(invocations))
	for _, iv := range invocations {
		// Duplicate invocation identities collapse to one entry. This defensive
		// dedup keeps the contract ("one entry per exhausted invocation")
		// explicit. The persistence-marker skip would also cover it.
		if seen[iv.Invocation()] {
			continue
		}
		seen[iv.Invocation()] = true
		specs = append(specs, dlqEntrySpec{
			app:        iv.App,
			handler:    iv.Handler,
			attempts:   iv.Attempts,
			reason:     ErrInvocationExhausted.Error() + ": " + iv.Reason(),
			invocation: iv.Invocation(),
		})
	}
	return specs
}

// valueString returns the raw event payload, falling back to "-" when it cannot
// be represented. It is the adapter's name for the neutral diagnostic-body
// helper.
func valueString(msg delivery.Message) string {
	return processing.RawValue(msg)
}

// extractAndDecodeEnvelope is the adapter's delegation to the neutral decode
// seam; see processing.Decode.
func extractAndDecodeEnvelope(
	msg delivery.Message,
	maxBytes int,
) (envelope.Result, error) {
	return processing.Decode(msg, maxBytes)
}

// Stream-facing names for the neutral oversized-event rejection. They are the
// same values and types, so errors.Is/errors.As keep matching across the
// boundary.
var ErrEventOversized = processing.ErrEventOversized

type EventOversizedError = processing.EventOversizedError

func oversizedEventSummary(n, maxBytes int) string {
	return processing.OversizedEventSummary(n, maxBytes)
}
