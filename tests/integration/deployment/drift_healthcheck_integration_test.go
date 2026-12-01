//go:build integration

package deployment_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"relay/internal/deployment"
	"relay/internal/state"
)

// The drift backstop must catch a healthcheck-only local template edit even
// though the content fingerprint deliberately does not change: the raw template
// identity covers ALL template bytes (including runtime-only probe
// configuration such as timings and request headers) and is compared before
// the cached-verification shortcut, so the edit requests re-materialization
// instead of staying invisible until the next reconciler pass.
func TestCheckDriftDetectsHealthcheckOnlyTemplateEdit(t *testing.T) {
	cases := []struct {
		name   string
		edited string
	}{
		{"probe fields", editedHealthcheckCoordinatorTemplate},
		{"request headers only", headersHealthcheckCoordinatorTemplate},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCoordinatorEnv(t)
			fingerprint, templateID := writeHealthcheckApp(t, env.cfg.AppsDir,
				healthcheckCoordinatorTemplate)
			seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
				seededApp{name: "fn", fingerprint: fingerprint, templateID: templateID,
					phase: state.DeploymentAppPending})
			env.cfg.PollInterval = time.Hour
			env.cfg.RetryInterval = time.Hour
			env.cfg.DriftInterval = 30 * time.Millisecond
			c := deployment.New(env.cfg)
			if _, err := c.ObserveStartup(context.Background()); err != nil {
				t.Fatalf("ObserveStartup: %v", err)
			}
			// The shared revision equals the applied one, so only a
			// drift-triggered forced pass can claim below.
			publishDesired(t, env.st, commitOne, "main")
			baseline := readDeploymentNode(t, env)

			ctx, cancel := context.WithCancel(context.Background())
			done := c.Start(ctx, nil, nil)

			// Control: the tree still matches the authorization byte-for-byte,
			// so the drift backstop requests nothing across any number of
			// ticks. The window spans several drift intervals.
			select {
			case <-time.After(300 * time.Millisecond):
			}
			if after := readDeploymentNode(t, env); after.Incarnation != baseline.Incarnation {
				t.Fatalf("drift backstop claimed an attempt (incarnation %d -> %d) for a "+
					"matching tree", baseline.Incarnation, after.Incarnation)
			}

			// Edit ONLY the healthcheck block: the content fingerprint must be
			// unchanged (no rebuild is warranted), while the raw template
			// identity changes.
			if err := os.WriteFile(filepath.Join(env.cfg.AppsDir, "fn", "template.yaml"),
				[]byte(tc.edited), 0o644); err != nil {
				t.Fatalf("edit template: %v", err)
			}
			editedFP, editedID := readHealthcheckIdentities(t, env.cfg.AppsDir)
			if editedFP != fingerprint {
				t.Fatalf("fingerprint after a healthcheck-only edit = %q, want the unchanged %q "+
					"(the premise the raw-template-identity check exists to cover)",
					editedFP, fingerprint)
			}
			if editedID == templateID {
				t.Fatal("precondition: the raw template identity must change with the edited bytes")
			}

			// The raw template identity catches the edit: re-materialization is
			// requested even though no fingerprint or verification result
			// changed — observed as the loop claiming a fresh attempt while
			// poll and retry stay an hour away.
			waitDeploymentNode(t, env, "healthcheck-edit drift attempt",
				func(n state.DeploymentNodeProgress) bool {
					return n.Incarnation > baseline.Incarnation
				})

			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("coordinator loop did not stop after cancellation")
			}
		})
	}
}
