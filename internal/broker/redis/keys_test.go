//go:build !integration && !e2e

package redis

import "testing"

// TestInvocationStateKeyLayout pins the exact Redis key layout so a change to
// the namespace is a deliberate, reviewed decision. Colon-free names keep their
// readable form; colons in stream/group names are percent-encoded so two
// distinct (stream, group) pairs can never alias onto one key.
func TestInvocationStateKeyLayout(t *testing.T) {
	got := InvocationStateKey("orders", "orders-group", "1757-0")
	want := "relay:invocation:orders:orders-group:1757-0"
	if got != want {
		t.Fatalf("InvocationStateKey = %q, want %q", got, want)
	}

	// Injectivity: a colon in the stream vs a colon in the group must not
	// produce the same key for the same msgID.
	a := InvocationStateKey("a:b", "c", "1-0")
	b := InvocationStateKey("a", "b:c", "1-0")
	if a == b {
		t.Fatalf("InvocationStateKey aliased distinct (stream, group) pairs: both %q", a)
	}
	if a != "relay:invocation:a%3Ab:c:1-0" {
		t.Fatalf("InvocationStateKey(\"a:b\",\"c\",\"1-0\") = %q, want %q", a, "relay:invocation:a%3Ab:c:1-0")
	}
	if b != "relay:invocation:a:b%3Ac:1-0" {
		t.Fatalf("InvocationStateKey(\"a\",\"b:c\",\"1-0\") = %q, want %q", b, "relay:invocation:a:b%3Ac:1-0")
	}
}

// TestGroupGenerationKeyLayout pins the generation-key grammar used by group
// fencing. It shares the injective component encoding with the invocation key.
func TestGroupGenerationKeyLayout(t *testing.T) {
	if got, want := GroupGenerationKey("orders", "g"), "relay:stream-group-generation:orders:g"; got != want {
		t.Fatalf("GroupGenerationKey = %q, want %q", got, want)
	}
	if got, want := GroupGenerationKey("a:b", "c"), "relay:stream-group-generation:a%3Ab:c"; got != want {
		t.Fatalf("GroupGenerationKey = %q, want %q", got, want)
	}
}
