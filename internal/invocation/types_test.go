//go:build !integration && !e2e

package invocation

import "testing"

// TestClaimValid pins the CAS identity guard: both a positive attempt and a
// non-empty token are required, so a zero claim never reaches the store.
func TestClaimValid(t *testing.T) {
	for _, tc := range []struct {
		name  string
		claim Claim
		want  bool
	}{
		{"zero", Claim{}, false},
		{"attempt only", Claim{Attempt: 1}, false},
		{"token only", Claim{Token: "t"}, false},
		{"valid", Claim{Attempt: 1, Token: "t"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.claim.Valid(); got != tc.want {
				t.Fatalf("Claim.Valid() = %v, want %v", got, tc.want)
			}
		})
	}
}
