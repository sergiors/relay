//go:build !integration && !e2e

package invocation

import (
	"context"
	"testing"
)

// fakeState embeds the interface so the test can use a comparable identity
// without implementing the whole lifecycle contract.
type fakeState struct {
	State
}

// TestStateContextRoundTripAndMask pins the delivery-context contract: an
// injected State round-trips by identity, and WithoutState masks it for
// descendants without disturbing the parent.
func TestStateContextRoundTripAndMask(t *testing.T) {
	state := &fakeState{}
	ctx := WithState(context.Background(), state)

	got, ok := StateFrom(ctx)
	if !ok || got != state {
		t.Fatalf("StateFrom = (%v, %v), want (%v, true)", got, ok, state)
	}

	masked := WithoutState(ctx)
	if got, ok := StateFrom(masked); ok || got != nil {
		t.Fatalf("StateFrom(masked) = (%v, %v), want (nil, false)", got, ok)
	}

	if got, ok := StateFrom(ctx); !ok || got != state {
		t.Fatalf("parent lost its State after WithoutState: (%v, %v)", got, ok)
	}
}

func TestStateFromAbsent(t *testing.T) {
	if got, ok := StateFrom(context.Background()); ok || got != nil {
		t.Fatalf("StateFrom(background) = (%v, %v), want (nil, false)", got, ok)
	}
}
