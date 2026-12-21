package delivery

import "fmt"

// BodyPresence reports whether the source still holds the delivery body. It is
// deliberately separate from field state: a body can be present while its
// payload field is missing or type-invalid, which is malformed input rather
// than data loss.
type BodyPresence uint8

const (
	// BodyMissing means the source no longer holds the entry body (it was
	// trimmed or deleted). It is the zero value so an uninitialized delivery is
	// conservatively treated as data loss, never as malformed input.
	BodyMissing BodyPresence = iota
	// BodyPresent means the source still holds an entry body, even if it carries
	// no usable payload fields. A synthesized message uses this state only when
	// it carries recovered content (for example, an envelope reconstructed from
	// a schedule occurrence because the retained raw value was absent).
	BodyPresent
	// BodyUnavailable marks a synthetic diagnostic message built when neither a
	// retained raw body nor a reconstructed equivalent is available (for
	// example, a schedule occurrence whose raw value is absent and whose
	// envelope cannot be reconstructed). It is deliberately not BodyMissing: the
	// source delivery itself is not known to be lost, so it must never drive
	// source-delivery data-loss handling.
	BodyUnavailable
)

// FieldState is the typed extraction state of one transport field.
type FieldState uint8

const (
	// FieldMissing means the field was not present.
	FieldMissing FieldState = iota
	// FieldString means the field was present and string-typed.
	FieldString
	// FieldMalformed means the field was present but not a string.
	FieldMalformed
)

// Field is one extracted transport field. Text is meaningful only when State is
// FieldString; the state keeps a missing field distinct from an empty string
// and from a present non-string value.
type Field struct {
	State FieldState
	Text  string
}

// Message is one source delivery body at the shared processing boundary,
// independent of the broker that produced it.
//
// The broker adapter extracts the transport fields and maps them onto Value,
// Format, and TraceCarrier, so the shared path never reads a broker-specific
// field map. Body distinguishes a missing source body from a present body whose
// payload is malformed. Value and Format preserve present/missing/malformed
// distinctions with their exact field names; the processing path still applies
// validation in its established order and surfaces the same diagnostics.
type Message struct {
	ID           string
	Body         BodyPresence
	Value        Field
	Format       Field
	TraceCarrier map[string]string
}

// ValueString returns the raw event payload and preserves the existing
// field-level diagnostics for a missing or non-string `value` field.
func (m Message) ValueString() (string, error) {
	switch m.Value.State {
	case FieldString:
		return m.Value.Text, nil
	case FieldMalformed:
		return "", fmt.Errorf("'value' field is not a string")
	default:
		return "", fmt.Errorf("missing 'value' field")
	}
}

// FormatString returns the optional `format` field. An absent field is the
// empty format; a present non-string field is malformed input.
func (m Message) FormatString() (string, error) {
	switch m.Format.State {
	case FieldMissing:
		return "", nil
	case FieldString:
		return m.Format.Text, nil
	default:
		return "", fmt.Errorf("%q field is not a string", "format")
	}
}
