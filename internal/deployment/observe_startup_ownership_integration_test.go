//go:build integration

package deployment

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"relay/internal/state"
)

// Startup ownership contracts for ObserveStartup, exercised against a real
// PostgreSQL server where a pinned session advisory lock lives on a specific
// backend that can be terminated. The incarnation the initial acquisition
// allocates is the root of every later progress fence, so startup must FAIL
// with the ownership error instead of consuming as an identity it can no
// longer prove — while an ordinary Git/materialization failure stays a
// retryable reported snapshot error. Every test fails rather than skips when
// PostgreSQL is unreachable.
//
// The read-failure and pre-consumption ownership-loss cases live in
// tests/integration/deployment; the two tests below stay package-local because
// each asserts the ABSENCE of armed retry work (retryPending) immediately
// after the fatal startup, and every exported observation of that state runs
// the convergence loop whose own first pass arms the identical retry state —
// no exported API can distinguish "startup armed nothing" from "the first
// loop pass armed it".

// terminateStateBackend kills the state handle's pinned ownership backend from
// a separate administrative connection — the production ownership-loss event
// (a terminated backend or a dropped session) — while the handle's ordinary
// pool stays usable.
func terminateStateBackend(t *testing.T, env *coordinatorEnv) {
	t.Helper()
	pid := env.st.OwnerBackendPID()
	if pid <= 0 {
		t.Fatalf("owner backend PID = %d, want a pinned ownership backend", pid)
	}
	admin, err := sql.Open("pgx", env.dsn)
	if err != nil {
		t.Fatalf("open administrative connection: %v", err)
	}
	defer admin.Close()
	var terminated bool
	if err := admin.QueryRowContext(context.Background(),
		`SELECT pg_terminate_backend($1)`, pid,
	).Scan(&terminated); err != nil {
		t.Fatalf("terminate pinned ownership backend %d: %v", pid, err)
	}
	if !terminated {
		t.Fatalf("pg_terminate_backend(%d) = false, want the backend gone", pid)
	}
}

// requireZeroStartupSnapshot fails unless ObserveStartup returned no snapshot
// at all: an ownership or read failure must surface as an error, never as a
// snapshot (with or without an Error) that startup could consume or retry.
func requireZeroStartupSnapshot(t *testing.T, snapshot Snapshot) {
	t.Helper()
	if snapshot.Generation != 0 || snapshot.Commit != "" ||
		snapshot.Error != nil || snapshot.Authoritative ||
		len(snapshot.Fingerprints) != 0 || len(snapshot.Invalid) != 0 {
		t.Fatalf("snapshot = %+v, want the zero value (a failure must be an "+
			"error, not a consumable snapshot)", snapshot)
	}
}

// TestObserveStartupOwnershipLossDuringMaterializationIsFatal pins the
// no-prior-row path: with only a published desired revision, the materialize
// stage's acquisition must propagate ErrOwnerLockLost as an error instead of
// degrading into the retryable "previous snapshot with an Error" result. No
// node row (and therefore no incarnation or authorization) may appear, the
// shared desired revision stays untouched, and no retry cadence is armed for
// what is a fatal identity failure rather than retryable work.
func TestObserveStartupOwnershipLossDuringMaterializationIsFatal(t *testing.T) {
	env := newCoordinatorEnv(t)
	ctx := context.Background()
	publishDesired(t, env.st, commitOne, "main")

	// When: the pinned ownership backend dies before the very first
	// acquisition this node ever makes.
	terminateStateBackend(t, env)

	// Then: the ownership error surfaces as an error, with no snapshot.
	c := New(env.cfg)
	snapshot, err := c.ObserveStartup(ctx)
	if err == nil || !errors.Is(err, state.ErrOwnerLockLost) {
		t.Fatalf("ObserveStartup = (snapshot %+v, %v), want ErrOwnerLockLost",
			snapshot, err)
	}
	requireZeroStartupSnapshot(t, snapshot)

	// And: no incarnation was allocated, nothing was applied, the retry
	// cadence is not armed for a fatal ownership failure, and the shared
	// desired revision is unchanged.
	if _, found, err := env.st.ReadDeploymentNode(ctx, env.cfg.NodeID); err != nil || found {
		t.Fatalf("ReadDeploymentNode = (found %v, %v), want no node row after a "+
			"rejected acquisition", found, err)
	}
	if c.retryPending() {
		t.Fatal("an ownership failure must not arm the retry cadence: it is a " +
			"fatal startup failure, not retryable materialization work")
	}
	desired, found, err := env.st.ReadDeploymentDesired(ctx)
	if err != nil || !found || desired.Generation != 1 ||
		desired.Commit != commitOne {
		t.Fatalf("desired after failed startup = (%+v, %v, %v), want the "+
			"published generation 1 unchanged", desired, found, err)
	}
}

// installOutcomeUnknownCommitFailure arms a schema-local DEFERRED constraint
// trigger on deployment_nodes that fails the acquisition statement's implicit
// COMMIT with SQLSTATE 40003 — the serialization-failure class production
// classifies as an outcome the client cannot prove
// (state.ErrDeploymentNodeOutcomeUnknown).
// This is real server-side failure injection through test-local DDL (the same
// fixture style as the F-01 atomicity triggers), not a fake database seam;
// cleanup rides the schema drop.
func installOutcomeUnknownCommitFailure(t *testing.T, dsn string) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open trigger connection: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	stmts := []string{
		`CREATE FUNCTION relay_test_fail_deployment_node_commit() RETURNS trigger
		 LANGUAGE plpgsql AS $$
		 BEGIN
		 RAISE EXCEPTION 'injected deployment node commit failure'
		   USING ERRCODE = '40003';
		 RETURN NEW;
		 END;
		 $$`,
		`CREATE CONSTRAINT TRIGGER relay_test_fail_deployment_node_commit
		 AFTER INSERT OR UPDATE ON deployment_nodes
		 DEFERRABLE INITIALLY DEFERRED
		 FOR EACH ROW EXECUTE FUNCTION relay_test_fail_deployment_node_commit()`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("install outcome-unknown commit failure: %v", err)
		}
	}
}

// TestObserveStartupOutcomeUnknownAcquisitionIsFatal pins that an AMBIGUOUS
// acquisition outcome during materialization is never degraded into a
// retryable snapshot: a commit failure whose outcome the client cannot prove
// (state.ErrDeploymentNodeOutcomeUnknown) must propagate as an error with no
// snapshot to consume, arm no retry cadence, and leave no node row — startup
// may not continue as if the acquisition definitely failed and consume with an
// incarnation it never received. The failure is injected as a real 40003 at
// the statement's implicit COMMIT; a genuine network drop racing that implicit
// COMMIT cannot be reproduced deterministically without a proxy.
func TestObserveStartupOutcomeUnknownAcquisitionIsFatal(t *testing.T) {
	env := newCoordinatorEnv(t)
	ctx := context.Background()
	// Only a published desired revision: materialize's acquisition is the
	// first node-progress write this startup attempts.
	publishDesired(t, env.st, commitOne, "main")
	installOutcomeUnknownCommitFailure(t, env.dsn)

	c := New(env.cfg)
	snapshot, err := c.ObserveStartup(ctx)
	if err == nil || !errors.Is(err, state.ErrDeploymentNodeOutcomeUnknown) {
		t.Fatalf("ObserveStartup = (snapshot %+v, %v), want the outcome-unknown "+
			"sentinel propagated as an error", snapshot, err)
	}
	requireZeroStartupSnapshot(t, snapshot)
	if c.retryPending() {
		t.Fatal("an unknown acquisition outcome must not arm the retry cadence: " +
			"startup must not treat it as ordinary retryable materialization work")
	}
	// No incarnation was received and no node row may exist for a startup
	// that could not prove its acquisition committed.
	if _, found, err := env.st.ReadDeploymentNode(ctx, env.cfg.NodeID); err != nil ||
		found {
		t.Fatalf("ReadDeploymentNode = (found %v, %v), want no node row after an "+
			"outcome-unknown acquisition", found, err)
	}
	// The shared desired revision is untouched by the failed startup.
	desired, found, err := env.st.ReadDeploymentDesired(ctx)
	if err != nil || !found || desired.Generation != 1 ||
		desired.Commit != commitOne {
		t.Fatalf("desired after failed startup = (%+v, %v, %v), want the "+
			"published generation 1 unchanged", desired, found, err)
	}
}
