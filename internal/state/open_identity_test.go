//go:build !integration && !e2e

package state

import (
	"context"
	"strings"
	"testing"
)

// TestOpenRejectsUnpairedNodeInstance pins the identity invariant's validation
// half: a handle either owns stats rows (NodeID AND Instance) or does not
// (neither), and a half-configured identity is rejected BEFORE any database
// work. The DSN is deliberately unreachable, so a regression that dials before
// validating surfaces as a connect error instead of the pairing error. The
// identity-free success path genuinely opens PostgreSQL and stays in the
// integration suite (TestOpenWithoutIdentityOpensDatabase).
func TestOpenRejectsUnpairedNodeInstance(t *testing.T) {
	unreachable := "postgres://relay:relay@127.0.0.1:1/relay?sslmode=disable"

	cases := []struct {
		name string
		opts Options
	}{
		{"NodeID without Instance", Options{DSN: unreachable, NodeID: "worker-a"}},
		{"Instance without NodeID", Options{DSN: unreachable, Instance: "inst-a"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, err := Open(context.Background(), tc.opts)
			if err == nil {
				_ = st.Close()
				t.Fatal("Open with a half-configured identity succeeded, want error")
			}
			if !strings.Contains(err.Error(), "NodeID and Instance must be set together") {
				t.Fatalf("err = %q, want the pairing validation error (rejected before database work)",
					err)
			}
		})
	}
}
