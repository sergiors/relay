//go:build !integration && !e2e

package worker

import (
	"testing"

	"relay/internal/config"
)

// TestSetupMetricsAlwaysBuildsRegistry pins the core lifecycle change: the
// accounting registry is ALWAYS constructed, independent of METRICS_ADDR, while
// the /metrics HTTP server (the exposition gate) is nil when disabled and
// non-nil when an address is configured. This is what makes persistent stats
// independent of the HTTP listener without creating a second accounting path.
func TestSetupMetricsAlwaysBuildsRegistry(t *testing.T) {
	reg, srv := setupMetrics(config.Config{}, lifecycleLogger())
	if reg == nil {
		t.Fatal("metrics disabled: registry must still be constructed")
	}
	if srv != nil {
		t.Fatalf("metrics disabled: server = %v, want nil (exposition is opt-in)", srv)
	}

	regAddr, srvAddr := setupMetrics(config.Config{MetricsAddr: "127.0.0.1:0"}, lifecycleLogger())
	if regAddr == nil {
		t.Fatal("metrics enabled: registry must be constructed")
	}
	if srvAddr == nil {
		t.Fatal("metrics enabled: server must be constructed")
	}
}
