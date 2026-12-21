//go:build !integration && !e2e

package delivery

import "testing"

// TestValueFieldStates pins the typed payload states and their diagnostics:
// missing and malformed remain distinct, and only a string field yields a
// payload.
func TestValueFieldStates(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field Field
		want  string
		err   string
	}{
		{"missing", Field{}, "", "missing 'value' field"},
		{"malformed", Field{State: FieldMalformed}, "", "'value' field is not a string"},
		{"empty string", Field{State: FieldString}, "", ""},
		{"string", Field{State: FieldString, Text: `{"a":1}`}, `{"a":1}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (Message{Value: tc.field}).ValueString()
			if tc.err == "" {
				if err != nil {
					t.Fatalf("ValueString error = %v, want nil", err)
				}
			} else if err == nil || err.Error() != tc.err {
				t.Fatalf("ValueString error = %v, want %q", err, tc.err)
			}
			if got != tc.want {
				t.Fatalf("ValueString = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestFormatFieldStates pins the optional format states: absent is the empty
// format, a present string is returned verbatim, and a present non-string is
// malformed input with the existing diagnostic.
func TestFormatFieldStates(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field Field
		want  string
		err   string
	}{
		{"missing", Field{}, "", ""},
		{"malformed", Field{State: FieldMalformed}, "", `"format" field is not a string`},
		{"empty string", Field{State: FieldString}, "", ""},
		{"string", Field{State: FieldString, Text: "raw"}, "raw", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (Message{Format: tc.field}).FormatString()
			if tc.err == "" {
				if err != nil {
					t.Fatalf("FormatString error = %v, want nil", err)
				}
			} else if err == nil || err.Error() != tc.err {
				t.Fatalf("FormatString error = %v, want %q", err, tc.err)
			}
			if got != tc.want {
				t.Fatalf("FormatString = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestBodyStatesAreConservative pins that a zero message is missing, while an
// unavailable synthetic body is explicitly distinct from real data loss and
// from a present body.
func TestBodyStatesAreConservative(t *testing.T) {
	var zero Message
	if zero.Body != BodyMissing {
		t.Fatalf("zero body = %v, want BodyMissing", zero.Body)
	}
	if BodyUnavailable == BodyMissing || BodyUnavailable == BodyPresent {
		t.Fatal("BodyUnavailable must be distinct from missing and present")
	}
}
