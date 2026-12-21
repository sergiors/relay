//go:build !integration && !e2e

package delivery

import (
	"context"
	"testing"
)

// TestAttemptContextRoundTrip pins the delivery-attempt contract: a set attempt
// round-trips, an absent value defaults to 1, and values below 1 clamp to 1.
func TestAttemptContextRoundTrip(t *testing.T) {
	ctx := WithAttempt(context.Background(), 7)
	if got := AttemptFrom(ctx); got != 7 {
		t.Fatalf("AttemptFrom = %d, want 7", got)
	}
	if got := AttemptFrom(context.Background()); got != 1 {
		t.Fatalf("AttemptFrom(background) = %d, want 1", got)
	}
	for _, n := range []int64{-1, 0} {
		if got := AttemptFrom(WithAttempt(context.Background(), n)); got != 1 {
			t.Fatalf("AttemptFrom(%d) = %d, want 1", n, got)
		}
	}
}
