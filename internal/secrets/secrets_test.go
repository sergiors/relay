package secrets

import (
	"context"
	"strings"
	"testing"

	"relay/internal/app"
)

// TestSecretNameValidationMatchesAppRules pins the equivalence of the two
// duplicated flat secret-name validators — internal/secrets.ValidateName and
// internal/app.ValidSecretName must agree on every name, valid or invalid —
// and the deliberate divergence of the reference validators: a
// folder-qualified reference ("team/db") is valid for
// app.ValidSecretReference/secrets.ValidateReference (templates and the
// Infisical provider) but invalid for both flat validators (local store,
// Git webhook). The duplication is deliberate — app is a leaf package and
// cannot import secrets — and this test is the cross-check that keeps the
// duplicated rules in sync.
func TestSecretNameValidationMatchesAppRules(t *testing.T) {
	validFlat := []string{
		"db", "database-url", "api_key", "jobs.v2", "a", "a1", "a-b_c.d",
		strings.Repeat("a", 63),
	}
	// Folder-qualified references: valid references, invalid flat names.
	validReferenceOnly := []string{
		"a/b", "team/db", "team/app/database-url", "a1/b-2/c_d.3",
		strings.Repeat("a", 63) + "/" + strings.Repeat("b", 63),
	}
	invalidEverywhere := []string{
		"", "UPPER", "has space", "../etc", "/abs", "a\\b", "trail.",
		"-lead", ".lead", "a.b.",
		"/team/db", "team/db/", "team//db", "team/./db", "team/../db",
		"Team/db", "team/DB", "team./db", "team/db.", "team/-db",
		// URL-encoded traversal is never decoded into acceptance, and
		// whitespace is never trimmed into acceptance.
		"%2e%2e", "team/%2e%2e", "%2e%2e/db",
		" team/db", "team/db ", "team/ db",
		strings.Repeat("a", 64),
		strings.Repeat("a", 64) + "/db", "team/" + strings.Repeat("b", 64),
	}
	for _, name := range validFlat {
		if err := ValidateName(name); err != nil {
			t.Errorf("ValidateName(%q) = %v, want nil", name, err)
		}
		if err := app.ValidSecretName(name); err != nil {
			t.Errorf("app.ValidSecretName(%q) = %v, want nil", name, err)
		}
		// A flat name is also a valid (single-segment) reference.
		if err := ValidateReference(name); err != nil {
			t.Errorf("ValidateReference(%q) = %v, want nil", name, err)
		}
		if err := app.ValidSecretReference(name); err != nil {
			t.Errorf("app.ValidSecretReference(%q) = %v, want nil", name, err)
		}
	}
	for _, name := range validReferenceOnly {
		if err := ValidateName(name); err == nil {
			t.Errorf("ValidateName(%q) = nil, want error: the flat store rule rejects folder references", name)
		}
		if err := app.ValidSecretName(name); err == nil {
			t.Errorf("app.ValidSecretName(%q) = nil, want error: the flat rule rejects folder references", name)
		}
		if err := ValidateReference(name); err != nil {
			t.Errorf("ValidateReference(%q) = %v, want nil", name, err)
		}
		if err := app.ValidSecretReference(name); err != nil {
			t.Errorf("app.ValidSecretReference(%q) = %v, want nil", name, err)
		}
	}
	for _, name := range invalidEverywhere {
		if err := ValidateName(name); err == nil {
			t.Errorf("ValidateName(%q) = nil, want error", name)
		}
		if err := app.ValidSecretName(name); err == nil {
			t.Errorf("app.ValidSecretName(%q) = nil, want error", name)
		}
		if err := ValidateReference(name); err == nil {
			t.Errorf("ValidateReference(%q) = nil, want error", name)
		}
		if err := app.ValidSecretReference(name); err == nil {
			t.Errorf("app.ValidSecretReference(%q) = nil, want error", name)
		}
	}
}

// TestLocalProviderResolve verifies the Provider interface is satisfied and
// resolves through the store.
func TestLocalProviderResolve(t *testing.T) {
	s := newTestStore(t)
	if err := s.Set(context.Background(), "tok", "v"); err != nil {
		t.Fatalf("set: %v", err)
	}
	p, err := NewLocalProvider(s.Dir())
	if err != nil {
		t.Fatalf("new provider: %v", err)
	}
	got, err := p.Resolve(context.Background(), "tok")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if got != "v" {
		t.Fatalf("resolved = %q, want v", got)
	}
}
