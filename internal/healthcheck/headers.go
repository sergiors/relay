// Package healthcheck holds the HTTP request-header rules shared by service
// healthcheck template parsing and the runtime probe construction.
package healthcheck

import (
	"encoding/json"
	"fmt"
	"hash"
	"sort"
	"strings"
)

// Header is one canonical HTTP probe header. Name is lowercased so identity
// and wire encoding are case-insensitive; Value is preserved verbatim.
type Header struct {
	Name  string
	Value string
}

// ValidateHeaders validates configured HTTP request headers without rewriting
// them. Names must be HTTP tokens and are unique case-insensitively. Values may
// be empty and otherwise contain horizontal tabs, visible ASCII, and Latin-1
// text, which both Python's http.client and Node's http module accept; CR, LF,
// NUL, DEL, other C0 controls, and characters outside Latin-1 are rejected.
func ValidateHeaders(headers map[string]string) error {
	if len(headers) == 0 {
		return nil
	}
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		left := strings.ToLower(names[i])
		right := strings.ToLower(names[j])
		if left != right {
			return left < right
		}
		return names[i] < names[j]
	})

	seen := make(map[string]string, len(names))
	for _, name := range names {
		if !validHeaderName(name) {
			return fmt.Errorf("header name %q is not a valid HTTP token", name)
		}
		key := strings.ToLower(name)
		if previous, ok := seen[key]; ok {
			return fmt.Errorf(
				"duplicate header name %q conflicts with %q (names are case-insensitive)",
				name, previous)
		}
		seen[key] = name
		if !validHeaderValue(headers[name]) {
			return fmt.Errorf(
				"header %q value contains a control character or "+
					"a character outside Latin-1", name)
		}
	}
	return nil
}

// CanonicalHeaders returns the lowercased, name-sorted headers used for
// identity and probe encoding. Values are preserved exactly. Callers validate
// their input first (see ValidateHeaders).
func CanonicalHeaders(headers map[string]string) []Header {
	if len(headers) == 0 {
		return nil
	}
	out := make([]Header, 0, len(headers))
	for name, value := range headers {
		out = append(out, Header{Name: strings.ToLower(name), Value: value})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// ProbeHeadersJSON encodes headers as deterministic JSON passed as one Docker
// exec argument. The encoding is a list of [name, value] pairs sorted by
// canonical lowercased name; an empty or omitted map yields "[]".
func ProbeHeadersJSON(headers map[string]string) (string, error) {
	canonical := CanonicalHeaders(headers)
	entries := make([][2]string, 0, len(canonical))
	for _, header := range canonical {
		entries = append(entries, [2]string{header.Name, header.Value})
	}
	encoded, err := json.Marshal(entries)
	if err != nil {
		return "", fmt.Errorf("encode probe headers: %w", err)
	}
	return string(encoded), nil
}

// WriteIdentity writes the canonical header contribution to a healthcheck
// identity hash. No headers write nothing, so the historical identity is
// unchanged. Names are case-insensitive and order-insensitive; values affect
// the hash exactly.
func WriteIdentity(h hash.Hash, headers map[string]string) {
	for _, header := range CanonicalHeaders(headers) {
		_, _ = h.Write([]byte(header.Name))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(header.Value))
		_, _ = h.Write([]byte{0})
	}
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		if !isTokenChar(name[i]) {
			return false
		}
	}
	return true
}

func isTokenChar(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z':
		return true
	case c >= 'A' && c <= 'Z':
		return true
	case c >= '0' && c <= '9':
		return true
	}
	switch c {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^',
		'_', '`', '|', '~':
		return true
	}
	return false
}

func validHeaderValue(value string) bool {
	for _, r := range value {
		if r == '\t' {
			continue
		}
		if r < 0x20 || r == 0x7f || r > 0xff {
			return false
		}
	}
	return true
}
