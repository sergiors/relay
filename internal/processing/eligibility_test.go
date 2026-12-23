//go:build !integration && !e2e

package processing

import (
	"context"
	"slices"
	"testing"

	"relay/internal/delivery"
	"relay/internal/invocation"
)

// TestDeliverCarriesRunnerMatchingEligibilityToSettlement pins the
// broker-neutral plumbing: a handler records its matching snapshot on the
// delivery context, and every later settlement call (success acknowledgement or
// exhaustion dead-letter) sees the normalized snapshot.
func TestDeliverCarriesRunnerMatchingEligibilityToSettlement(t *testing.T) {
	snapshot := invocation.MatchingEligibility{
		Complete: true,
		Matched:  []string{"beta/index.run", "alpha/index.run", "alpha/index.run"},
	}
	want := []string{"alpha/index.run", "beta/index.run"}

	t.Run("success acknowledgement", func(t *testing.T) {
		coord := &fakeCoordinator{
			ackSettlement: Settlement{Settled: true, Disposition: delivery.Settled},
		}
		proc, _ := newTestProcessor(t, 256)
		handler := func(ctx context.Context, _ string, _ map[string]any) error {
			invocation.RecordMatchingEligibility(ctx, snapshot)
			return nil
		}
		outcome, err := proc.Deliver(
			context.Background(), eventMessage(`{"a":1}`), 1, handler, nil, coord,
		)
		if outcome != "acked" || err != nil {
			t.Fatalf("Deliver = (%q, %v), want (acked, nil)", outcome, err)
		}
		if !coord.ackHasEligibility || !coord.ackEligibility.Complete ||
			!slices.Equal(coord.ackEligibility.Matched, want) {
			t.Fatalf("ack eligibility = (%+v, %v), want complete %v",
				coord.ackEligibility, coord.ackHasEligibility, want)
		}
	})

	t.Run("exhaustion dead letter", func(t *testing.T) {
		coord := &fakeCoordinator{}
		proc, _ := newTestProcessor(t, 256)
		handler := func(ctx context.Context, _ string, _ map[string]any) error {
			invocation.RecordMatchingEligibility(ctx, snapshot)
			return &invocation.HandlerExhaustedError{
				Invocations: []invocation.ExhaustedInvocation{
					{App: "alpha", Handler: "index.run", Attempts: 1},
				},
			}
		}
		outcome, err := proc.Deliver(
			context.Background(), eventMessage(`{"a":1}`), 1, handler, nil, coord,
		)
		if outcome != "dlq" || err == nil {
			t.Fatalf("Deliver = (%q, %v), want (dlq, reason)", outcome, err)
		}
		if !coord.dlqHasEligibility || !coord.dlqEligibility.Complete ||
			!slices.Equal(coord.dlqEligibility.Matched, want) {
			t.Fatalf("dead-letter eligibility = (%+v, %v), want complete %v",
				coord.dlqEligibility, coord.dlqHasEligibility, want)
		}
	})

	t.Run("incomplete snapshot blocks fresh settlement", func(t *testing.T) {
		cases := map[string]invocation.MatchingEligibility{
			"incomplete matching": {Complete: false},
			"unattested deployment": {
				Complete:             true,
				DeploymentEnabled:    true,
				DeploymentGeneration: 2,
				DeploymentAttested:   false,
			},
		}
		for name, snapshot := range cases {
			t.Run(name, func(t *testing.T) {
				coord := &fakeCoordinator{
					ackSettlement: Settlement{Settled: true, Disposition: delivery.Settled},
				}
				proc, _ := newTestProcessor(t, 256)
				handler := func(ctx context.Context, _ string, _ map[string]any) error {
					invocation.RecordMatchingEligibility(ctx, snapshot)
					return nil
				}
				outcome, err := proc.Deliver(
					context.Background(), eventMessage(`{"a":1}`), 1, handler, nil, coord,
				)
				if outcome != "pending" || err != nil {
					t.Fatalf("Deliver = (%q, %v), want (pending, nil)", outcome, err)
				}
				assertOps(t, coord.ops, opPrepare, opDispatch)
			})
		}
	})

	t.Run("incomplete snapshot blocks exhaustion dead-letter settlement", func(t *testing.T) {
		coord := &fakeCoordinator{}
		proc, _ := newTestProcessor(t, 256)
		handler := func(ctx context.Context, _ string, _ map[string]any) error {
			invocation.RecordMatchingEligibility(ctx, invocation.MatchingEligibility{Complete: false})
			return &invocation.HandlerExhaustedError{
				Invocations: []invocation.ExhaustedInvocation{
					{App: "alpha", Handler: "index.run", Attempts: 1},
				},
			}
		}
		outcome, err := proc.Deliver(
			context.Background(), eventMessage(`{"a":1}`), 1, handler, nil, coord,
		)
		if outcome != "pending" || err != nil {
			t.Fatalf("Deliver = (%q, %v), want (pending, nil)", outcome, err)
		}
		assertOps(t, coord.ops, opPrepare, opDispatch)
	})

	t.Run("pre-handler decode failure has no snapshot", func(t *testing.T) {
		coord := &fakeCoordinator{}
		proc, _ := newTestProcessor(t, 256)
		_, err := proc.Deliver(
			context.Background(), eventMessage(`not-json`), 1,
			func(context.Context, string, map[string]any) error {
				t.Fatal("handler must not run for a malformed envelope")
				return nil
			},
			nil, coord,
		)
		if err == nil {
			t.Fatal("Deliver = nil error, want a malformed-envelope dead letter")
		}
		if coord.dlqHasEligibility {
			t.Fatalf("dead-letter eligibility = %+v, want none recorded before the handler",
				coord.dlqEligibility)
		}
	})
}
