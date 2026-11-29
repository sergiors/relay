//go:build integration

package deployment_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"relay/internal/deployment"
	"relay/internal/git"
	"relay/internal/state"
)

// TestObserveStartupWithoutDesiredRevision pins that a source-driven
// participating node (valid local Git source) that starts before anything was
// ever published observes no authorization and PUBLISHES nothing: startup
// succeeds, the shared row stays absent, and the snapshot is not
// authoritative — so cluster reconciliation authorizes no local /apps.
func TestObserveStartupWithoutDesiredRevision(t *testing.T) {
	env := newCoordinatorEnv(t)
	if err := git.SetSource(env.cfg.GitConfigPath, deployRepo, "main", "", ""); err != nil {
		t.Fatalf("set source: %v", err)
	}
	c := deployment.New(env.cfg)

	snapshot, err := c.ObserveStartup(context.Background())
	if err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	if snapshot.Authoritative || snapshot.Generation != 0 || snapshot.Error != nil {
		t.Fatalf("snapshot = %+v, want a non-authoritative empty observation", snapshot)
	}
	// Observation never publishes: the shared row must still be absent.
	if _, found, err := env.st.ReadDeploymentDesired(context.Background()); err != nil || found {
		t.Fatalf("ReadDeploymentDesired = (_, %v, %v), want no row (observation publishes nothing)",
			found, err)
	}
}

// TestObserveStartupMissingGitSourceReportsAndFailsClosed pins that a node
// with a shared revision but no local Git source cannot materialize: the
// failure is reported in the snapshot (startup continues), no authorization is
// granted, and the node's progress row records the failed attempt — while the
// ordinary materialization failure stays retryable, observed as the coordinator
// loop claiming on the short retry cadence with the fallback poll an hour away.
func TestObserveStartupMissingGitSourceReportsAndFailsClosed(t *testing.T) {
	env := newCoordinatorEnv(t)
	env.cfg.PollInterval = time.Hour
	env.cfg.RetryInterval = 40 * time.Millisecond
	env.cfg.DriftInterval = time.Hour
	publishDesired(t, env.st, commitOne, "main")
	c := deployment.New(env.cfg)

	snapshot, err := c.ObserveStartup(context.Background())
	if err != nil {
		t.Fatalf("ObserveStartup = %v, want a non-fatal reported failure", err)
	}
	if snapshot.Error == nil || !strings.Contains(snapshot.Error.Error(), "load local git source") {
		t.Fatalf("snapshot.Error = %v, want the missing-git-source failure", snapshot.Error)
	}
	if snapshot.Authoritative {
		t.Fatal("a failed startup must not authorize cluster reconciliation")
	}

	node, found, err := env.st.ReadDeploymentNode(context.Background(), env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode = (%+v, %v, %v)", node, found, err)
	}
	if node.Phase != state.DeploymentNodeFailed || node.Generation != 1 ||
		node.AppliedGeneration != 0 {
		t.Fatalf("node = %+v, want a failed generation-1 attempt with nothing applied", node)
	}
	if !strings.Contains(node.Error, "load local git source") {
		t.Fatalf("node error = %q, want the missing-git-source diagnosis", node.Error)
	}

	// The loop's initial pass claims once regardless of arming; only an armed
	// retry cadence can produce the SECOND claim below while poll and drift
	// stay an hour away — the behavioral form of "the failure is retryable".
	baseline := readDeploymentNode(t, env)
	ctx, cancel := context.WithCancel(context.Background())
	done := c.Start(ctx, nil, nil)
	first := waitDeploymentNode(t, env, "initial pass attempt",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})
	waitDeploymentNode(t, env, "armed retry cadence re-attempt",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > first.Incarnation
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
}

// TestObserveStartupSourceMismatchRetainsPreviousGeneration pins that a shared
// revision whose source coordinates disagree with the local Git source fails
// closed BEFORE any network work, while the previously materialized generation
// stays authoritative and serving — the core "failure retains the previous
// generation" contract.
func TestObserveStartupSourceMismatchRetainsPreviousGeneration(t *testing.T) {
	env := newCoordinatorEnv(t)
	if err := git.SetSource(env.cfg.GitConfigPath, deployRepo, "main", "", ""); err != nil {
		t.Fatalf("set source: %v", err)
	}
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
		seededApp{name: "fn", fingerprint: "fp-1", templateID: "tid-1",
			phase: state.DeploymentAppPending})
	// The shared revision tracks a different branch than this node's source.
	publishDesired(t, env.st, commitTwo, "dev")
	c := deployment.New(env.cfg)

	snapshot, err := c.ObserveStartup(context.Background())
	if err != nil {
		t.Fatalf("ObserveStartup = %v, want a non-fatal reported failure", err)
	}
	if snapshot.Error == nil ||
		!strings.Contains(snapshot.Error.Error(), "does not match the shared revision") {
		t.Fatalf("snapshot.Error = %v, want the source-mismatch diagnosis", snapshot.Error)
	}
	if !snapshot.Authoritative || snapshot.Generation != 1 ||
		snapshot.Commit != commitOne {
		t.Fatalf("snapshot = %+v, want the previous generation 1 still authoritative", snapshot)
	}
	if snapshot.Fingerprints["fn"] != "fp-1" {
		t.Fatalf("fingerprints = %v, want the previous fn authorization", snapshot.Fingerprints)
	}

	node, found, err := env.st.ReadDeploymentNode(context.Background(), env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode = (%+v, %v, %v)", node, found, err)
	}
	if node.Phase != state.DeploymentNodeFailed {
		t.Fatalf("node phase = %q, want %q", node.Phase, state.DeploymentNodeFailed)
	}
	if node.AppliedGeneration != 1 || node.AppliedCommit != commitOne {
		t.Fatalf("node = %+v, want applied generation 1 (%s) preserved", node, commitOne)
	}
	if !strings.Contains(node.Error, "ref is") {
		t.Fatalf("node error = %q, want the mismatched ref detail", node.Error)
	}
	// The mismatch is validated BEFORE any fetch: no checkout was created,
	// nothing was materialized into the local tree, and no local sync ran.
	if _, err := os.Stat(env.cfg.GitCheckoutDir); !os.IsNotExist(err) {
		t.Fatalf("checkout dir stat = %v, want no clone (mismatch must fail before fetch)", err)
	}
	entries, err := os.ReadDir(env.cfg.AppsDir)
	if err != nil {
		t.Fatalf("read apps dir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("apps dir = %v, want untouched (no local sync ran)", entries)
	}
}

// TestRestartRecoversAuthorizationAndReportsProgress pins restart recovery:
// the applied generation, its fingerprints, invalid apps, and removals are
// reconstructed from persisted progress; the restart takes ownership with a
// fresh incarnation; and activation reports from the recovered coordinator
// land against the applied generation.
func TestRestartRecoversAuthorizationAndReportsProgress(t *testing.T) {
	env := newCoordinatorEnv(t)
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 2, commitTwo,
		seededApp{name: "fn", fingerprint: "fp-2", templateID: "tid-2",
			phase: state.DeploymentAppPending},
		seededApp{name: "bad", phase: state.DeploymentAppFailed,
			errMessage: "template invalid"},
		seededApp{name: "gone", phase: state.DeploymentAppRemoved},
	)
	before, found, err := env.st.ReadDeploymentNode(context.Background(), env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode = (%+v, %v, %v)", before, found, err)
	}

	// No desired row: the restart keeps serving exactly what was applied.
	c := deployment.New(env.cfg)
	snapshot, err := c.ObserveStartup(context.Background())
	if err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	if !snapshot.Authoritative || snapshot.Generation != 2 ||
		snapshot.Commit != commitTwo {
		t.Fatalf("snapshot = %+v, want the recovered generation 2 authorization", snapshot)
	}
	if snapshot.Fingerprints["fn"] != "fp-2" {
		t.Fatalf("fingerprints = %v, want fn authorized", snapshot.Fingerprints)
	}
	if snapshot.Invalid["bad"] != "template invalid" {
		t.Fatalf("invalid = %v, want the materialized bad-app diagnostic", snapshot.Invalid)
	}
	if len(snapshot.Removed) != 1 || snapshot.Removed[0] != "gone" {
		t.Fatalf("removed = %v, want [gone]", snapshot.Removed)
	}

	after, found, err := env.st.ReadDeploymentNode(context.Background(), env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode after restart = (%+v, %v, %v)", after, found, err)
	}
	if after.Incarnation <= before.Incarnation {
		t.Fatalf("incarnation = %d, want a fresh one after %d (restart takes ownership)",
			after.Incarnation, before.Incarnation)
	}
	if after.Instance != env.cfg.InstanceID {
		t.Fatalf("instance = %q, want %q", after.Instance, env.cfg.InstanceID)
	}

	// Activation reports from the recovered coordinator land on the applied
	// generation with the authorized fingerprint.
	c.ReportApp("fn", state.DeploymentAppActive, "")
	rows, err := env.st.ReadDeploymentAppProgress(
		context.Background(), env.cfg.NodeID, 2)
	if err != nil {
		t.Fatalf("ReadDeploymentAppProgress: %v", err)
	}
	var fnRow *state.DeploymentAppProgress
	for i := range rows {
		if rows[i].App == "fn" {
			fnRow = &rows[i]
		}
	}
	if fnRow == nil || fnRow.Phase != state.DeploymentAppActive {
		t.Fatalf("fn row = %+v, want phase active", fnRow)
	}
	if fnRow.Fingerprint != "fp-2" || fnRow.Instance != env.cfg.InstanceID {
		t.Fatalf("fn row = %+v, want the authorized fingerprint and this instance", fnRow)
	}
}

// TestReportAppBeforeStartupIsNoop pins that a coordinator that has not
// observed any authorization yet writes no per-app progress: a stale
// coordinator can never attribute progress to a generation it does not hold.
func TestReportAppBeforeStartupIsNoop(t *testing.T) {
	env := newCoordinatorEnv(t)
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 2, commitTwo,
		seededApp{name: "fn", fingerprint: "fp-2", templateID: "tid-2",
			phase: state.DeploymentAppPending})

	c := deployment.New(env.cfg) // no ObserveStartup: applied generation is zero
	c.ReportApp("never-reported", state.DeploymentAppActive, "")

	rows, err := env.st.ReadDeploymentAppProgress(
		context.Background(), env.cfg.NodeID, 0)
	if err != nil {
		t.Fatalf("ReadDeploymentAppProgress: %v", err)
	}
	for _, row := range rows {
		if row.App == "never-reported" {
			t.Fatalf("stale coordinator wrote progress: %+v", row)
		}
	}
}

// TestReportDriftRecordsProgressAndKicks pins the drift seam: a local /apps
// change is recorded as drifted progress for the applied generation and
// requests an immediate re-materialization — observed as the running loop
// consuming the request and claiming a fresh materialization attempt — while
// the drift is reported, never published as desired.
func TestReportDriftRecordsProgressAndKicks(t *testing.T) {
	env := newCoordinatorEnv(t)
	fingerprint, templateID := writeCoordinatorApp(t, env.cfg.AppsDir, "fn")
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
		seededApp{name: "fn", fingerprint: fingerprint, templateID: templateID,
			phase: state.DeploymentAppPending})
	env.cfg.PollInterval = time.Hour
	env.cfg.RetryInterval = time.Hour
	env.cfg.DriftInterval = time.Hour
	c := deployment.New(env.cfg)
	if _, err := c.ObserveStartup(context.Background()); err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	// The shared revision equals the applied one, so only the forced drift
	// request can produce a claim below.
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)

	ctx, cancel := context.WithCancel(context.Background())
	done := c.Start(ctx, nil, nil)
	c.ReportDrift("fn", "content drifted")

	// ReportDrift records the drift BEFORE requesting the re-materialization,
	// so the persisted row is already exact here…
	rows, err := env.st.ReadDeploymentAppProgress(
		context.Background(), env.cfg.NodeID, 1)
	if err != nil {
		t.Fatalf("ReadDeploymentAppProgress: %v", err)
	}
	var fnRow *state.DeploymentAppProgress
	for i := range rows {
		if rows[i].App == "fn" {
			fnRow = &rows[i]
		}
	}
	if fnRow == nil || fnRow.Phase != state.DeploymentAppDrifted ||
		fnRow.Error != "content drifted" {
		t.Fatalf("fn row = %+v, want phase drifted with the reason", fnRow)
	}
	// …and the requested re-materialization is consumed by the loop: with
	// poll, retry, and drift an hour away, a fresh attempt claim can only come
	// from that request.
	waitDeploymentNode(t, env, "drift-requested re-materialization attempt",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
}

// TestCheckDriftKicksOnlyOnLocalChange pins the periodic drift backstop: a
// tree that still matches the authorized fingerprints requests nothing over
// any number of drift ticks, and a local edit triggers the immediate
// re-materialization (observed as a fresh claim while poll and retry stay an
// hour away).
func TestCheckDriftKicksOnlyOnLocalChange(t *testing.T) {
	env := newCoordinatorEnv(t)
	fingerprint, templateID := writeCoordinatorApp(t, env.cfg.AppsDir, "fn")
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
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)

	ctx, cancel := context.WithCancel(context.Background())
	done := c.Start(ctx, nil, nil)

	// The live tree matches the authorization: however many drift ticks run,
	// no rematerialization may be requested. The window spans several drift
	// intervals, so at least a few checks are guaranteed to have run.
	select {
	case <-time.After(300 * time.Millisecond):
	}
	if after := readDeploymentNode(t, env); after.Incarnation != baseline.Incarnation {
		t.Fatalf("drift backstop claimed an attempt (incarnation %d -> %d) for a "+
			"matching tree", baseline.Incarnation, after.Incarnation)
	}

	// A local edit diverges from the authorized fingerprints: the next drift
	// tick must request re-materialization, consumed by the loop as a fresh
	// attempt claim.
	indexPath := filepath.Join(env.cfg.AppsDir, "fn", "index.js")
	if err := os.WriteFile(indexPath,
		[]byte("export function hi(e, context){ /* drifted */ }\n"), 0o644); err != nil {
		t.Fatalf("edit app: %v", err)
	}
	waitDeploymentNode(t, env, "drift-triggered re-materialization attempt",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
}

// TestSyncOnceRetriesUnchangedGeneration pins the retry bypass: after a failed
// attempt whose APPLIED generation already equals the shared desired revision,
// the unchanged-generation fast path must not suppress the next attempt — the
// coordinator's loop retries (and reports the failure again) instead of
// silently staying failed.
func TestSyncOnceRetriesUnchangedGeneration(t *testing.T) {
	env := newCoordinatorEnv(t)
	// An unreadable persisted source fails every attempt before any network work.
	if err := os.WriteFile(env.cfg.GitConfigPath, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write broken config: %v", err)
	}
	publishDesired(t, env.st, commitOne, "main")
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
		seededApp{name: "fn", fingerprint: "fp-1", templateID: "tid-1",
			phase: state.DeploymentAppPending})
	ctx := context.Background()

	env.cfg.PollInterval = time.Hour
	env.cfg.RetryInterval = time.Hour
	env.cfg.DriftInterval = time.Hour
	c := deployment.New(env.cfg)
	snapshot, err := c.ObserveStartup(ctx)
	if err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	if snapshot.Error == nil {
		t.Fatal("precondition: the startup attempt must fail against the broken config")
	}
	if !strings.Contains(env.log.String(), "startup materialization failed") {
		t.Fatalf("startup failure was not reported:\n%s", env.log.String())
	}

	// desired == applied (generation and commit): without the retry bypass the
	// loop's first convergence pass would take the fast path and log nothing.
	runCtx, cancel := context.WithCancel(ctx)
	done := c.Start(runCtx, nil, nil)
	waitLog(t, env, "materialization failed; retaining active generation")

	node, found, err := env.st.ReadDeploymentNode(ctx, env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode = (%+v, %v, %v)", node, found, err)
	}
	if node.Phase != state.DeploymentNodeFailed || node.AppliedGeneration != 1 {
		t.Fatalf("node = %+v, want a failed retry that keeps generation 1 applied", node)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
}

// TestObserveStartupNilStateErrors pins the configuration contract: a
// coordinator without state cannot observe anything and reports it instead of
// pretending nothing was published.
func TestObserveStartupNilStateErrors(t *testing.T) {
	c := deployment.New(deployment.Config{NodeID: "node-1"})
	if _, err := c.ObserveStartup(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "state is not configured") {
		t.Fatalf("ObserveStartup = %v, want the missing-state configuration error", err)
	}
	// The nil-receiver startup path stays total.
	var nilCoordinator *deployment.Coordinator
	if _, err := nilCoordinator.ObserveStartup(context.Background()); err != nil {
		t.Fatalf("nil coordinator ObserveStartup = %v, want a no-op", err)
	}
}
