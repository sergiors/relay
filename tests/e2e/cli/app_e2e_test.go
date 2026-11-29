//go:build e2e

// Command-level `relay app ls` / `relay app inspect` coverage: the table, the
// detail record, and the unknown-app error are asserted through the public
// command path only. The renderer-level contracts their former siblings pin
// live in the package-local default suite (internal/cli's
// app_render_unit_test.go).
package cli_test

import (
	"strings"
	"testing"
)

// An inspect of an unknown app writes the expected message to the
// returned error (the ExitErrHandler is a silent no-op); cmd/main.go prints it
// and exits 1. The unknown-app path is a persisted-state lookup, so it stays
// tagged here; the state-free argument guards the former
// TestAppCommandErrors ghost case covered in app_command_test.go (default
// suite).
func TestAppInspectUnknownMessage(t *testing.T) {
	_, deps := seedTestState(t)
	for _, tc := range []struct {
		name string
		want string
	}{
		{"no-such-fn", `unknown app "no-such-fn"`},
		// The former TestAppCommandErrors ghost case, preserved verbatim.
		{"ghost", `unknown app "ghost"`},
	} {
		_, _, err := runCLIWithDeps(t, deps, "", "app", "inspect", tc.name)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("inspect %s: err = %v, want message containing %q", tc.name, err, tc.want)
		}
	}
}

// `relay app ls` renders the table via the command path and exits 0.
func TestAppLsCommand(t *testing.T) {
	_, deps := seedTestState(t)
	out, _, err := runCLIWithDeps(t, deps, "", "app", "ls")
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if !strings.Contains(out, "user-events-python") || !strings.Contains(out, "welcome-email-node") {
		t.Fatalf("ls missing rows:\n%s", out)
	}
}

// `relay app inspect NAME` renders the detail via the command path.
func TestAppInspectCommand(t *testing.T) {
	_, deps := seedTestState(t)
	out, _, err := runCLIWithDeps(t, deps, "", "app", "inspect", "user-events-python")
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if !strings.Contains(normWS(out), "Name: user-events-python") {
		t.Fatalf("inspect missing detail:\n%s", out)
	}
}
