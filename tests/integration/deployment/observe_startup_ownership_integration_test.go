//go:build integration

package deployment_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"relay/internal/deployment"
	"relay/internal/state"
	"relay/internal/testutil"
)

// Startup ownership contracts for ObserveStartup, exercised against a real
// PostgreSQL server where a pinned session advisory lock lives on a specific
// backend that can be terminated. The incarnation the initial acquisition
// allocates is the root of every later progress fence, so startup must FAIL
// with the ownership error instead of consuming as an identity it can no
// longer prove — while an ordinary Git/materialization failure stays a
// retryable reported snapshot error. Every test fails rather than skips when
// PostgreSQL is unreachable.

// TestObserveStartupReturnsNodeReadError pins that a node-progress READ
// failure is propagated instead of being treated as "nothing to claim": with
// prior progress seeded and a desired revision published, a state handle whose
// pool died beneath the coordinator fails the read, ObserveStartup returns
// that error (no snapshot), and the stored incarnation/applied authorization
// remain untouched.
func TestObserveStartupReturnsNodeReadError(t *testing.T) {
	env := newCoordinatorEnv(t)
	ctx := context.Background()
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
		seededApp{name: "fn", fingerprint: "fp-1", templateID: "tid-1",
			phase: state.DeploymentAppPending})
	publishDesired(t, env.st, commitTwo, "main")
	before, found, err := env.st.ReadDeploymentNode(ctx, env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("seeded ReadDeploymentNode = (%+v, %v, %v)", before, found, err)
	}

	// When: the state handle can no longer read at all.
	if err := env.st.Close(); err != nil {
		t.Fatalf("close state handle: %v", err)
	}
	c := deployment.New(env.cfg)
	snapshot, err := c.ObserveStartup(ctx)

	// Then: the read failure is returned — not swallowed into a snapshot that
	// startup would consume as an unowned or empty view.
	if err == nil || !strings.Contains(err.Error(), "read deployment node") {
		t.Fatalf("ObserveStartup = (snapshot %+v, %v), want the node-read failure",
			snapshot, err)
	}
	requireZeroStartupSnapshot(t, snapshot)

	// And: nothing about the stored progress changed. A fresh reader observes
	// the exact incarnation and applied authorization the seed left behind.
	reader := testutil.OpenState(t, env.dsn)
	after, found, err := reader.ReadDeploymentNode(ctx, env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode after failed startup = (%+v, %v, %v)",
			after, found, err)
	}
	if after.Incarnation != before.Incarnation ||
		after.AppliedGeneration != before.AppliedGeneration ||
		after.Instance != before.Instance || after.Phase != before.Phase {
		t.Fatalf("node progress changed across a failed startup: before %+v, after %+v",
			before, after)
	}
}

// TestObserveStartupReturnsOwnershipLossBeforeConsumption pins the initial
// acquisition's ownership proof: after the pinned ownership backend is
// terminated while the pool survives, a restart of a node WITH prior progress
// must fail ObserveStartup with ErrOwnerLockLost instead of returning a
// retryable previous-snapshot result — and the rejected acquisition must not
// move the incarnation or the applied authorization.
func TestObserveStartupReturnsOwnershipLossBeforeConsumption(t *testing.T) {
	env := newCoordinatorEnv(t)
	ctx := context.Background()
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
		seededApp{name: "fn", fingerprint: "fp-1", templateID: "tid-1",
			phase: state.DeploymentAppPending})
	publishDesired(t, env.st, commitTwo, "main")
	before, found, err := env.st.ReadDeploymentNode(ctx, env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("seeded ReadDeploymentNode = (%+v, %v, %v)", before, found, err)
	}

	// When: ownership is lost while the handle's ordinary pool still works —
	// the residual case the ownership proof inside the acquisition exists for.
	terminateStateBackend(t, env)
	// The pool recovers on a fresh backend, so any rejection below is the lost
	// ownership, not an unreachable database.
	if _, found, err := env.st.ReadDeploymentDesired(ctx); err != nil || !found {
		t.Fatalf("state pool after termination = (found %v, %v), want the "+
			"published row still readable through the ordinary pool", found, err)
	}

	// Then: startup fails with the ownership error before consuming as this
	// identity; no snapshot (previous or otherwise) is returned to consume.
	c := deployment.New(env.cfg)
	snapshot, err := c.ObserveStartup(ctx)
	if err == nil || !errors.Is(err, state.ErrOwnerLockLost) {
		t.Fatalf("ObserveStartup = (snapshot %+v, %v), want ErrOwnerLockLost",
			snapshot, err)
	}
	requireZeroStartupSnapshot(t, snapshot)

	// And: the rejected acquisition wrote nothing — the successor-incarnation
	// fence keeps the exact stored progress.
	after, found, err := env.st.ReadDeploymentNode(ctx, env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode after rejected startup = (%+v, %v, %v)",
			after, found, err)
	}
	if after.Incarnation != before.Incarnation ||
		after.AppliedGeneration != before.AppliedGeneration ||
		after.Instance != before.Instance || after.Phase != before.Phase {
		t.Fatalf("node progress changed across a rejected startup: before %+v, after %+v",
			before, after)
	}
}
