//go:build !integration && !e2e

package stream

import "testing"

// TestReadinessReasonClassifiesRecoveryDistinctFromOutage pins the readiness
// response contract `relay health` surfaces to operators: readiness is derived
// from the consumer's health and recovery state without touching Redis, a
// pending consumer-group repair is reported with its own fixed reason (so an
// operator can tell the group is being repaired rather than Redis being
// unreachable), and a healthy consumer reports ready with no reason.
func TestReadinessReasonClassifiesRecoveryDistinctFromOutage(t *testing.T) {
	cases := []struct {
		name       string
		healthy    bool
		recovering bool
		wantReady  bool
		wantReason string
	}{
		{
			name:      "healthy consumer is ready with no reason",
			healthy:   true,
			wantReady: true,
		},
		{
			name:       "Redis outage reports unhealthy with the outage reason",
			wantReason: "redis consumer unhealthy",
		},
		{
			name:       "group recovery pending is distinct even while Redis is healthy",
			healthy:    true,
			recovering: true,
			wantReason: "redis consumer group recovery pending",
		},
		{
			name:       "group recovery pending dominates an unhealthy consumer",
			recovering: true,
			wantReason: "redis consumer group recovery pending",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var c Consumer
			c.healthy.Store(tc.healthy)
			c.recovering.Store(tc.recovering)

			ready, reason := c.ReadinessReason()
			if ready != tc.wantReady || reason != tc.wantReason {
				t.Fatalf("ReadinessReason() = (%v, %q), want (%v, %q)",
					ready, reason, tc.wantReady, tc.wantReason)
			}
		})
	}
}
