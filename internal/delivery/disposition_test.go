//go:build !integration && !e2e

package delivery

import "testing"

// TestDispositionZeroValueIsUnknown pins the conservative zero value: an
// uninitialized inspection result must never be interpreted as settlement.
func TestDispositionZeroValueIsUnknown(t *testing.T) {
	var zero Disposition
	if zero != Unknown {
		t.Fatalf("zero disposition = %v, want Unknown", zero)
	}
	if zero.String() != "unknown" {
		t.Fatalf("zero disposition string = %q, want unknown", zero.String())
	}
}

func TestDispositionString(t *testing.T) {
	for _, tc := range []struct {
		disposition Disposition
		want        string
	}{
		{Unknown, "unknown"},
		{Pending, "pending"},
		{Unread, "unread"},
		{Settled, "settled"},
		{Disposition(255), "unknown"},
	} {
		if got := tc.disposition.String(); got != tc.want {
			t.Errorf("Disposition(%d).String() = %q, want %q", tc.disposition, got, tc.want)
		}
	}
}
