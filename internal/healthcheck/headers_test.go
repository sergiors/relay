package healthcheck

import (
	"crypto/sha256"
	"strings"
	"testing"
)

// A nil or empty map is "no headers" and always valid; a legal HTTP token name
// is accepted and its value is kept verbatim — an empty value, a horizontal
// tab, spaces, and Latin-1 text are all legal.
func TestValidateHeadersAcceptsLegalHeaders(t *testing.T) {
	cases := map[string]map[string]string{
		"nil":   nil,
		"empty": {},
		"tokens and verbatim values": {
			"Host":          "api.internal",
			"X-Trace-Id":    "trace 42",
			"Authorization": "Bearer a.b_c'd~e!f#g$h%i*j+k+l",
			"x-empty":       "",
			"x-tab":         "a\tb",
			"X-Latin1":      "café",
		},
	}
	for name, headers := range cases {
		if err := ValidateHeaders(headers); err != nil {
			t.Errorf("%s: ValidateHeaders = %v, want nil", name, err)
		}
	}
}

// A name must be a non-empty HTTP token, a value must stay free of control
// characters outside Latin-1, and a name may appear only once regardless of
// casing — each rejection names the offending header.
func TestValidateHeadersRejectsInvalidHeaders(t *testing.T) {
	cases := []struct {
		name    string
		headers map[string]string
		want    string
	}{
		{"empty name", map[string]string{"": "v"},
			`header name "" is not a valid HTTP token`},
		{"space in name", map[string]string{"X Trace": "v"},
			"not a valid HTTP token"},
		{"colon in name", map[string]string{"X:Trace": "v"},
			"not a valid HTTP token"},
		{"separator in name", map[string]string{"X/Trace": "v"},
			"not a valid HTTP token"},
		{"non-ASCII name", map[string]string{"Ünknown": "v"},
			"not a valid HTTP token"},
		{"case-insensitive duplicate", map[string]string{"Host": "a", "host": "b"},
			"case-insensitive"},
		{"newline in value", map[string]string{"X-A": "a\nb"},
			"control character"},
		{"CR in value", map[string]string{"X-A": "a\rb"},
			"control character"},
		{"NUL in value", map[string]string{"X-A": "a\x00b"},
			"control character"},
		{"DEL in value", map[string]string{"X-A": "a\x7fb"},
			"control character"},
		{"non-Latin-1 value", map[string]string{"X-A": "Ā"},
			"outside Latin-1"},
		{"emoji value", map[string]string{"X-A": "🙂"},
			"outside Latin-1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateHeaders(tc.headers)
			if err == nil {
				t.Fatalf("ValidateHeaders(%v) = nil, want a rejection", tc.headers)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

// The canonical form lowercases names, sorts them case-insensitively, and
// preserves values exactly, so two spellings of the same headers canonicalize
// identically. An empty map canonicalizes to nil (no contribution).
func TestCanonicalHeadersLowercaseSortedVerbatim(t *testing.T) {
	if got := CanonicalHeaders(nil); got != nil {
		t.Fatalf("CanonicalHeaders(nil) = %v, want nil", got)
	}
	if got := CanonicalHeaders(map[string]string{}); got != nil {
		t.Fatalf("CanonicalHeaders(empty) = %v, want nil", got)
	}

	first := map[string]string{}
	first["Host"] = "api.internal"
	first["X-Trace"] = "trace-42"
	first["authorization"] = "Bearer x"
	second := map[string]string{}
	second["Authorization"] = "Bearer x"
	second["x-trace"] = "trace-42"
	second["host"] = "api.internal"

	want := []Header{
		{Name: "authorization", Value: "Bearer x"},
		{Name: "host", Value: "api.internal"},
		{Name: "x-trace", Value: "trace-42"},
	}
	for name, headers := range map[string]map[string]string{
		"first":  first,
		"second": second,
	} {
		got := CanonicalHeaders(headers)
		if len(got) != len(want) {
			t.Fatalf("%s: canonical headers = %+v, want %+v", name, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: canonical header %d = %+v, want %+v",
					name, i, got[i], want[i])
			}
		}
	}
}

// The probe argument encoding is a deterministic JSON list of [name, value]
// pairs in canonical order — identical headers produce byte-identical JSON
// regardless of construction order or casing — and no headers encode as an
// empty list.
func TestProbeHeadersJSONDeterministic(t *testing.T) {
	if got, err := ProbeHeadersJSON(nil); err != nil || got != "[]" {
		t.Fatalf("ProbeHeadersJSON(nil) = (%q, %v), want ([], nil)", got, err)
	}
	if got, err := ProbeHeadersJSON(map[string]string{}); err != nil ||
		got != "[]" {
		t.Fatalf("ProbeHeadersJSON(empty) = (%q, %v), want ([], nil)", got, err)
	}

	first := map[string]string{}
	first["Host"] = "api.internal"
	first["X-Trace"] = "trace-42"
	second := map[string]string{}
	second["x-trace"] = "trace-42"
	second["host"] = "api.internal"

	encoded, err := ProbeHeadersJSON(first)
	if err != nil {
		t.Fatalf("ProbeHeadersJSON: %v", err)
	}
	want := `[["host","api.internal"],["x-trace","trace-42"]]`
	if encoded != want {
		t.Fatalf("encoded = %s, want %s", encoded, want)
	}
	again, err := ProbeHeadersJSON(second)
	if err != nil {
		t.Fatalf("ProbeHeadersJSON (second): %v", err)
	}
	if again != encoded {
		t.Fatalf("encoding is not deterministic: %s != %s", encoded, again)
	}
}

// The identity contribution is empty for no headers (so the historical digest
// is preserved), canonical for spelled headers (casing and order never matter),
// and exact for values (a changed, added, or removed header changes it).
func TestWriteIdentityCanonicalAndValueExact(t *testing.T) {
	digest := func(headers map[string]string) string {
		h := sha256.New()
		_, _ = h.Write([]byte("probe-input"))
		WriteIdentity(h, headers)
		return string(h.Sum(nil))
	}

	// No headers write nothing: the digest equals the untouched input digest.
	bare := sha256.New()
	_, _ = bare.Write([]byte("probe-input"))
	wantBare := string(bare.Sum(nil))
	if got := digest(nil); got != wantBare {
		t.Fatal("nil headers changed the identity digest")
	}
	if got := digest(map[string]string{}); got != wantBare {
		t.Fatal("empty headers changed the identity digest")
	}

	ordered := map[string]string{}
	ordered["Host"] = "api.internal"
	ordered["X-Trace"] = "trace-42"
	shuffled := map[string]string{}
	shuffled["x-trace"] = "trace-42"
	shuffled["host"] = "api.internal"
	wantSpelled := digest(ordered)
	if wantSpelled == wantBare {
		t.Fatal("configured headers must change the identity digest")
	}
	for i := 0; i < 32; i++ {
		if got := digest(shuffled); got != wantSpelled {
			t.Fatalf("run %d: header order/casing changed the identity digest", i)
		}
	}

	changedValue := map[string]string{}
	changedValue["Host"] = "api.internal"
	changedValue["X-Trace"] = "trace-43"
	if digest(changedValue) == wantSpelled {
		t.Fatal("a header value change must change the identity digest")
	}
	added := map[string]string{}
	added["Host"] = "api.internal"
	added["X-Trace"] = "trace-42"
	added["X-Extra"] = "1"
	if digest(added) == wantSpelled {
		t.Fatal("adding a header must change the identity digest")
	}
	removed := map[string]string{"Host": "api.internal"}
	if digest(removed) == wantSpelled {
		t.Fatal("removing a header must change the identity digest")
	}
}
