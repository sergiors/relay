package app

import (
	"strings"
	"testing"
)

func TestValidName(t *testing.T) {
	valid := []string{
		"user-events",
		"welcome_email",
		"jobs.v2",
		"a",
		"a1",
		"a-b_c.d",
	}
	for _, name := range valid {
		if err := ValidName(name); err != nil {
			t.Errorf("ValidName(%q) = %v, want nil", name, err)
		}
	}
}

func TestValidNameRejects(t *testing.T) {
	invalid := []string{
		"User Events", // space + uppercase
		"hello/world", // path separator
		"-lead",       // starts with '-'
		".lead",       // starts with '.'
		"trail.",      // ends with '.'
		"UPPER",       // uppercase
		"",            // empty
	}
	for _, name := range invalid {
		if err := ValidName(name); err == nil {
			t.Errorf("ValidName(%q) = nil, want error", name)
		}
	}
}

// TestValidSecretNameStaysFlat pins that ValidSecretName keeps the original
// flat rule — it is the app-side twin of secrets.ValidateName and must agree
// with it exactly (cross-checked in the secrets package). Folder-qualified
// references are NOT flat names: they belong to ValidSecretReference and the
// template parser, never to this validator.
func TestValidSecretNameStaysFlat(t *testing.T) {
	valid := []string{
		"db",
		"database-url",
		"api_key",
		"jobs.v2",
		strings.Repeat("a", maxNameLen),
	}
	for _, name := range valid {
		if err := ValidSecretName(name); err != nil {
			t.Errorf("ValidSecretName(%q) = %v, want nil", name, err)
		}
	}

	invalid := []string{
		"",
		"team/db",     // folder reference: not a flat name
		"a/b",         // folder reference: not a flat name
		"team/app/db", // nested folder reference: not a flat name
		"/db",         // leading slash
		"db/",         // trailing slash
		"UPPER",       // uppercase
		"trail.",      // trailing dot
		"-lead",       // leading dash
		".lead",       // leading dot
		"has space",   // space
		" db",         // leading whitespace (never trimmed)
		"db ",         // trailing whitespace (never trimmed)
		"../etc",      // traversal
		"a\\b",        // backslash
		"%2e%2e",      // URL-encoded traversal is not decoded into acceptance
		"team/%2e%2e", // encoded segment in a folder reference
		strings.Repeat("a", maxNameLen+1),
	}
	for _, name := range invalid {
		if err := ValidSecretName(name); err == nil {
			t.Errorf("ValidSecretName(%q) = nil, want error", name)
		}
	}
}

// TestValidSecretReferenceFolderRefs pins the template secret-reference
// grammar: a flat name, or slash-joined folder segments in front of the
// secret name, where every segment obeys the flat secret-name rule on its
// own. Folder references are a template/Infisical concept only; the local
// store and Git webhook reference stay flat (pinned in the secrets and git
// packages).
func TestValidSecretReferenceFolderRefs(t *testing.T) {
	valid := []string{
		"db",
		"database-url",
		"team/database-url",
		"team/app/database-url",
		"a1/b-2/c_d.3",
		// Each segment fits the per-segment cap even though the joined
		// reference is longer than a flat name may be.
		strings.Repeat("a", maxNameLen) + "/" + strings.Repeat("b", maxNameLen),
		strings.Repeat("a", maxNameLen),
	}
	for _, name := range valid {
		if err := ValidSecretReference(name); err != nil {
			t.Errorf("ValidSecretReference(%q) = %v, want nil", name, err)
		}
	}

	invalid := []string{
		"",
		"/team/db",     // leading slash
		"team/db/",     // trailing slash
		"team//db",     // empty segment
		"team/./db",    // dot segment
		"team/../db",   // traversal segment
		"../db",        // leading traversal
		"Team/db",      // uppercase folder segment
		"team/DB",      // uppercase secret segment
		"team./db",     // folder segment ending in '.'
		"team/db.",     // secret segment ending in '.'
		"-team/db",     // folder segment starting with '-'
		"team/-db",     // secret segment starting with '-'
		"team\\db",     // backslash separator
		"team/db name", // space in a segment
		// Whitespace is never trimmed away to make a reference acceptable.
		" team/db",  // leading space
		"team/db ",  // trailing space
		"team/ db",  // space after the separator
		"team /db",  // space before the separator
		" ",         // whitespace only
		"\tteam/db", // leading tab
		// URL-encoded traversal is not decoded into acceptance.
		"%2e%2e/db",
		"team/%2e%2e",
		"%2e%2e",
		// Per-segment length cap: one segment over maxNameLen fails,
		// whether it is the folder or the secret segment.
		strings.Repeat("a", maxNameLen+1) + "/db",
		"team/" + strings.Repeat("b", maxNameLen+1),
		strings.Repeat("a", maxNameLen+1),
	}
	for _, name := range invalid {
		if err := ValidSecretReference(name); err == nil {
			t.Errorf("ValidSecretReference(%q) = nil, want error", name)
		}
	}
}

func TestValidNameTooLong(t *testing.T) {
	// maxNameLen characters are acceptable, one more is not.
	ok := strings.Repeat("a", maxNameLen)
	if err := ValidName(ok); err != nil {
		t.Errorf("ValidName(%d 'a') = %v, want nil", maxNameLen, err)
	}
	if err := ValidName(ok + "a"); err == nil {
		t.Errorf("ValidName(%d 'a') = nil, want error", maxNameLen+1)
	}
}
