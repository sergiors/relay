package processing

import (
	"encoding/json"
	"errors"
	"fmt"

	"relay/internal/delivery"
	"relay/internal/envelope"
)

// Decode is the single decode seam the processing path uses: it reads the typed
// raw payload once, applies the raw-byte cap (len(raw) is the Go string byte
// length), and only then decodes the envelope. The broker adapter has already
// ignored every field except `value`, optional `format`, and trace metadata. A
// raw value over maxBytes returns an *EventOversizedError without decoding or
// matching, so the oversized payload is neither parsed nor fanned out to
// handlers. maxBytes is always positive (the adapter resolves a default; zero
// never means unlimited). Missing/non-string/malformed values keep the ordinary
// non-retryable (malformed) error behavior.
func Decode(msg delivery.Message, maxBytes int) (envelope.Result, error) {
	rawStr, err := msg.ValueString()
	if err != nil {
		return envelope.Result{}, err
	}
	if n := len(rawStr); n > maxBytes {
		return envelope.Result{}, &EventOversizedError{
			Bytes: n, MaxBytes: maxBytes,
		}
	}
	format, err := msg.FormatString()
	if err != nil {
		return envelope.Result{}, err
	}
	return envelope.Decode(format, []byte(rawStr))
}

// RawValue returns the raw event payload, falling back to "-" when it cannot be
// represented. It is the diagnostic body for a dead letter: a non-retryable
// message may have a missing or non-string payload, so this never fails. It is
// not the replay payload; see envelope.Result.Payload.
func RawValue(msg delivery.Message) string {
	if raw, err := msg.ValueString(); err == nil {
		return raw
	}
	return "-"
}

// ErrEventOversized is the stable, non-retryable rejection reason for a message
// whose raw `value` exceeds the configured byte cap. It is the sentinel the DLQ
// `reason` is built around (see EventOversizedError).
var ErrEventOversized = errors.New("event oversized")

// EventOversizedError is the rejection returned when a message's raw `value` is
// longer than the configured cap. It wraps ErrEventOversized, so
// errors.Is(err, ErrEventOversized) is the predicate. Its message reports the
// measured byte length and the configured maximum, never the payload itself.
type EventOversizedError struct {
	Bytes    int
	MaxBytes int
}

func (e *EventOversizedError) Error() string {
	return fmt.Sprintf("%s: raw value is %d bytes, exceeds MAX_EVENT_BYTES %d",
		ErrEventOversized, e.Bytes, e.MaxBytes)
}

func (e *EventOversizedError) Unwrap() error { return ErrEventOversized }

// OversizedEventSummary builds the bounded DLQ `event` value for an oversized
// message. It is deliberately a small diagnostic JSON object carrying the
// measured byte length and the configured cap (plus a fixed marker), NOT the
// oversized raw payload: storing the payload would defeat the cap by writing it
// to the DLQ. No event_id is extracted because that would require parsing the
// huge payload the cap exists to avoid. Only the fixed string/int fields are
// marshaled, so Marshal cannot fail; the fallback is deterministic.
func OversizedEventSummary(n, maxBytes int) string {
	const marker = "event_oversized"
	if b, err := json.Marshal(map[string]any{
		"relay_summary":   marker,
		"event_bytes":     n,
		"max_event_bytes": maxBytes,
	}); err == nil {
		return string(b)
	}
	return fmt.Sprintf(
		`{"relay_summary":%q,"event_bytes":%d,"max_event_bytes":%d}`,
		marker, n, maxBytes)
}
