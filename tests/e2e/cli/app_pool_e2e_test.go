//go:build e2e

// Command-path runtime-pool coverage: the standalone `relay app inspect`
// command and two independently constructed command trees render the Runtime
// pool section through the public command surface. The renderer-level pool
// contracts live in the package-local default suite
// (internal/cli/app_pool_unit_test.go).
package cli_test

import (
	"bytes"
	"io"
	"log/slog"
	"strings"
	"testing"

	"relay/internal/cli"
	"relay/internal/runtime"
	"relay/internal/state"
)

// TestAppInspectCommandRendersPersistedPoolCounters is the end-to-end
// command-path check: the standalone `relay app inspect NAME` command
// renders the Runtime pool section from the persisted stats row with a zero
// counters fallback when the provider is unwired and no worker socket is
// reachable.
func TestAppInspectCommandRendersPersistedPoolCounters(t *testing.T) {
	// The seed leaves PoolSnapshotProvider nil and SocketPath unbound.
	_, deps := seedTestState(t)
	out, _, err := runCLIWithDeps(t, deps, "", "app", "inspect", "user-events-python")
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	out = normWS(out)
	if !strings.Contains(out, "Runtime pool:") {
		t.Fatalf("standalone inspect must render a Runtime pool section:\n%s", out)
	}
	if !strings.Contains(out, "Warm acquires: 0") || !strings.Contains(out, "Capacity: unknown") {
		t.Fatalf("standalone inspect must render zero persisted counters and unknown gauges:\n%s", out)
	}
}

// TestAppInspectCommandTreesCaptureIndependentProviders proves two constructed
// command trees use their own pool providers even if the original Dependencies
// values are changed after New. Persisted counters still come from state.
func TestAppInspectCommandTreesCaptureIndependentProviders(t *testing.T) {
	st, deps := seedTestState(t)
	st.RecordAppStats(state.AppStats{
		App:               "user-events-python",
		WarmAcquiresTotal: 7,
		ColdStartsTotal:   3,
		DiscardedTotal:    2,
	})
	var callsA, callsB int
	depsA, depsB := deps, deps
	depsA.PoolSnapshotProvider = func(name string) (runtime.PoolSnapshot, bool) {
		callsA++
		if name != "user-events-python" {
			return runtime.PoolSnapshot{}, false
		}
		return runtime.PoolSnapshot{App: name, Capacity: 4, Containers: 2, Busy: 1, Idle: 1}, true
	}
	depsB.PoolSnapshotProvider = func(name string) (runtime.PoolSnapshot, bool) {
		callsB++
		if name != "user-events-python" {
			return runtime.PoolSnapshot{}, false
		}
		return runtime.PoolSnapshot{App: name, Capacity: 9, Containers: 5, Busy: 2, Idle: 3}, true
	}
	var outA, outB, errA, errB bytes.Buffer
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cmdA := cli.New(logger, &outA, depsA)
	cmdA.Reader = strings.NewReader("")
	cmdA.ErrWriter = &errA
	cmdB := cli.New(logger, &outB, depsB)
	cmdB.Reader = strings.NewReader("")
	cmdB.ErrWriter = &errB

	// Mutating the caller's values after New must not retarget either command.
	depsA.PoolSnapshotProvider = noPoolProvider
	depsB.PoolSnapshotProvider = depsA.PoolSnapshotProvider

	args := []string{"relay", "app", "inspect", "user-events-python"}
	if err := cmdA.Run(t.Context(), args); err != nil {
		t.Fatalf("tree A inspect: %v", err)
	}
	if err := cmdB.Run(t.Context(), args); err != nil {
		t.Fatalf("tree B inspect: %v", err)
	}
	if errA.Len() != 0 || errB.Len() != 0 {
		t.Fatalf("CLI command errors: tree A %q; tree B %q", errA.String(), errB.String())
	}

	// Each tree's section is normalized once so the tabwriter column padding
	// between label and value cannot defeat content checks; raw output stays
	// in the failure messages.
	normalizedA, normalizedB := normWS(outA.String()), normWS(outB.String())
	for name, output := range map[string]string{"tree A": normalizedA, "tree B": normalizedB} {
		for _, row := range []string{"Warm acquires: 7", "Cold starts: 3", "Discarded: 2"} {
			if !strings.Contains(output, row) {
				t.Errorf("%s must use persisted counters, missing %q:\n%s", name, row, output)
			}
		}
		if strings.Contains(output, "unknown") {
			t.Errorf("%s should have its own live provider:\n%s", name, output)
		}
	}
	if !strings.Contains(normalizedA, "Capacity: 4") || strings.Contains(normalizedA, "Capacity: 9") {
		t.Errorf("tree A must render provider A only:\n%s", outA.String())
	}
	if !strings.Contains(normalizedB, "Capacity: 9") || strings.Contains(normalizedB, "Capacity: 4") {
		t.Errorf("tree B must render provider B only:\n%s", outB.String())
	}
	if callsA != 1 || callsB != 1 {
		t.Errorf("provider calls: A=%d B=%d; want one call per tree", callsA, callsB)
	}
}
