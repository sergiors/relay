//go:build integration

package reconciler_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"relay/internal/app"
	"relay/internal/deployment"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// isolationServiceTemplate is app A's configuration: a persistent healthcheck
// service whose convergence never completes (the service-status seam below
// starts the pass and never reports terminal), so A's activation stays pending
// for the whole scenario.
const isolationServiceTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: web
    entrypoint: service.js
    port: 3000
    healthcheck:
      path: /health
      interval: 30s
`

// writeIsolationServiceApp materializes a service-bearing app (template,
// handler, and the service entrypoint file) under root.
func writeIsolationServiceApp(t *testing.T, root, name string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	files := map[string]string{
		"template.yaml": isolationServiceTemplate,
		"index.js":      "export function hi(e, context){}\n",
		"service.js":    "setInterval(() => {}, 1<<30);\n",
	}
	for file, content := range files {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", file, err)
		}
	}
	return dir
}

// fingerprintOfTemplate computes the content fingerprint and raw template
// identity for an app parsed from raw — the exact values authorize() computes
// from the materialized tree (authorizationFor in deployment_gate_test.go
// pins the plain template only).
func fingerprintOfTemplate(
	t *testing.T, root, name, raw string,
) (fingerprint, templateID string) {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(raw))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	fp, err := app.FingerprintApp(filepath.Join(root, name), tmpl)
	if err != nil {
		t.Fatalf("fingerprint %s: %v", name, err)
	}
	src, err := app.ReadTemplateSource(root, name)
	if err != nil {
		t.Fatalf("template source %s: %v", name, err)
	}
	return fp, src.Identity
}

// seedAppliedGeneration plants a node whose applied generation is fully
// materialized with the given per-app rows, mirroring the progress a previous
// run recorded (the same seeding the deployment suite shares).
func seedAppliedGeneration(
	t *testing.T,
	st *state.State,
	nodeID, instance string,
	generation int64,
	commit string,
	apps ...state.DeploymentAppAuthorization,
) {
	t.Helper()
	ctx := context.Background()
	acquired, err := st.AcquireDeploymentNode(ctx, nodeID, instance, generation,
		state.DeploymentNodeProgress{
			NodeID: nodeID, Generation: generation,
			Phase: state.DeploymentNodeMaterialized, Commit: commit,
		})
	if err != nil {
		t.Fatalf("seed acquire: %v", err)
	}
	if landed, err := st.RecordDeploymentNodeProgress(
		ctx, nodeID, generation, acquired.Incarnation,
		state.DeploymentNodeProgress{
			NodeID: nodeID, Generation: generation,
			AppliedGeneration:  generation,
			AppliedIncarnation: acquired.Incarnation,
			Phase:              state.DeploymentNodeMaterialized,
			Commit:             commit, AppliedCommit: commit,
		}); err != nil || !landed {
		t.Fatalf("seed node progress = (%v, %v)", landed, err)
	}
	for _, a := range apps {
		if landed, err := st.RecordDeploymentAppProgress(
			ctx, nodeID, a.App, generation, acquired.Incarnation,
			state.DeploymentAppProgress{
				NodeID: nodeID, App: a.App, Generation: generation,
				Instance: instance, Phase: a.Phase,
				Fingerprint: a.Fingerprint, TemplateIdentity: a.TemplateIdentity,
				Commit: commit, Error: a.Error,
			}); err != nil || !landed {
			t.Fatalf("seed app progress %q = (%v, %v)", a.App, landed, err)
		}
	}
}

// materializeGeneration drives the production persistence stage Coordinator.
// materialize runs after Git materialization returns: the acquire carries the
// still-applied generation, the complete per-app authorization commits in one
// atomic transaction, and older generations are pruned. The coordinator
// exposes no local-transport seam for Git, so the fetch/checkout itself is
// simulated by the fixture (the tree and fingerprints are computed from the
// exact materialized bytes); every persisted transition below is real.
func materializeGeneration(
	t *testing.T,
	st *state.State,
	nodeID, instance string,
	generation int64,
	commit, appliedCommit string,
	apps ...state.DeploymentAppAuthorization,
) {
	t.Helper()
	ctx := context.Background()
	acquired, err := st.AcquireDeploymentNode(ctx, nodeID, instance, generation,
		state.DeploymentNodeProgress{
			NodeID: nodeID, Generation: generation,
			AppliedGeneration: generation - 1, Instance: instance,
			Phase:         state.DeploymentNodeMaterializing,
			Commit:        commit,
			AppliedCommit: appliedCommit,
		})
	if err != nil {
		t.Fatalf("acquire generation %d: %v", generation, err)
	}
	landed, err := st.CommitDeploymentMaterialization(ctx,
		state.DeploymentMaterialization{
			NodeID:      nodeID,
			Generation:  generation,
			Instance:    instance,
			Incarnation: acquired.Incarnation,
			Commit:      commit,
			Apps:        apps,
		})
	if err != nil || !landed {
		t.Fatalf("commit materialization generation %d = (%v, %v)",
			generation, landed, err)
	}
	if err := st.PruneDeploymentAppProgress(ctx, nodeID, generation); err != nil {
		t.Fatalf("prune old app progress: %v", err)
	}
}

// findAppProgressRow returns the persisted per-app progress row for name at
// the given generation.
func findAppProgressRow(
	t *testing.T, st *state.State, nodeID string, generation int64, name string,
) state.DeploymentAppProgress {
	t.Helper()
	rows, err := st.ReadDeploymentAppProgress(context.Background(), nodeID, generation)
	if err != nil {
		t.Fatalf("ReadDeploymentAppProgress: %v", err)
	}
	for _, row := range rows {
		if row.App == name {
			return row
		}
	}
	t.Fatalf("no progress row for %q at generation %d (rows = %+v)",
		name, generation, rows)
	return state.DeploymentAppProgress{}
}

// TestDefectiveAppDoesNotBlockUnrelatedAppDeployment pins deployment
// isolation across a revision: a defective app whose healthcheck service never
// converges must not block an unrelated app from receiving a newer revision
// and reaching ACTIVE deployment progress.
//
// Given a node that previously materialized generation 1 with app A (a
// service-bearing app) and app B (healthy), when revisions 1 and 2 are
// published (generation advances) and the node materializes generation 2 —
// modifying only B — then the coordinator observes the materialized
// generation, the real reconciler reconciles both apps under the production
// progress wiring (DeploymentProgress -> Coordinator.ReportApp -> per-app
// progress rows), B reaches active at generation 2 with the new content
// fingerprint, and A's row keeps its unchanged fingerprint at the pending
// phase: its service pass starts but never completes, so retry eligibility is
// retained rather than concluded, and nothing about it delays B.
//
// Fixture notes (transitions that are simulated, not exercised): the
// coordinator exposes no local-transport seam for Git, so the git
// fetch/checkout inside materialization is simulated — the test drives the
// SAME state APIs in the SAME order Coordinator.materialize uses after Git
// returns, over a tree holding the exact materialized bytes; and because no
// Git source is configured for this fixture, the restart's startup fetch
// attempt fails closed before any network work (asserted below), with the
// already-materialized generation 2 retained as authoritative — the
// documented production branch for a node whose update cannot fetch.
func TestDefectiveAppDoesNotBlockUnrelatedAppDeployment(t *testing.T) {
	ctx := context.Background()
	nodeID := testutil.UniqueName(t, "node-1")
	const instance = "inst-1"
	st := testutil.NewState(t, state.Options{NodeID: nodeID, Instance: instance})
	root := t.TempDir()

	// given generation 1 materialized: A with its healthcheck service, B
	// healthy, both at the pending activation phase
	aDir := writeIsolationServiceApp(t, root, "svc-a")
	writeFnDir(t, root, "svc-b")
	fpA, tidA := fingerprintOfTemplate(t, root, "svc-a", isolationServiceTemplate)
	fpB1, tidB := fingerprintOfTemplate(t, root, "svc-b", template)
	seedAppliedGeneration(t, st, nodeID, instance, 1, deploymentCommitA,
		state.DeploymentAppAuthorization{
			App: "svc-a", Phase: state.DeploymentAppPending,
			Fingerprint: fpA, TemplateIdentity: tidA,
		},
		state.DeploymentAppAuthorization{
			App: "svc-b", Phase: state.DeploymentAppPending,
			Fingerprint: fpB1, TemplateIdentity: tidB,
		},
	)

	// when two operator revisions are published, the second being the newer
	// revision that modifies only B
	first := publishDesiredForTest(t, st, deploymentCommitA)
	if !first.Published || first.Desired.Generation != 1 {
		t.Fatalf("first publish = (%+v), want a published generation 1", first)
	}
	second := publishDesiredForTest(t, st, deploymentCommitB)
	desired, found, err := st.ReadDeploymentDesired(ctx)
	if err != nil || !found || desired.Generation != 2 ||
		desired.Commit != deploymentCommitB {
		t.Fatalf("desired after the newer revision = (%+v, %v, %v), want "+
			"generation 2 commit %s", desired, found, err, deploymentCommitB)
	}
	if !second.Published || second.Desired.Generation != 2 {
		t.Fatalf("second publish = (%+v), want a published generation 2", second)
	}

	// and the node materializes generation 2: only B's tree content changes
	if err := os.WriteFile(filepath.Join(root, "svc-b", "index.js"),
		[]byte("export function hi(e, context){ console.log('rev2'); }\n"),
		0o644); err != nil {
		t.Fatalf("edit svc-b: %v", err)
	}
	fpB2, _ := fingerprintOfTemplate(t, root, "svc-b", template)
	materializeGeneration(t, st, nodeID, instance, 2,
		deploymentCommitB, deploymentCommitA,
		state.DeploymentAppAuthorization{
			App: "svc-a", Phase: state.DeploymentAppPending,
			Fingerprint: fpA, TemplateIdentity: tidA,
		},
		state.DeploymentAppAuthorization{
			App: "svc-b", Phase: state.DeploymentAppPending,
			Fingerprint: fpB2, TemplateIdentity: tidB,
		},
	)
	node, found, err := st.ReadDeploymentNode(ctx, nodeID)
	if err != nil || !found || node.AppliedGeneration != 2 ||
		node.AppliedCommit != deploymentCommitB {
		t.Fatalf("node after materialization = (%+v, %v, %v), want applied "+
			"generation 2 (%s)", node, found, err, deploymentCommitB)
	}
	svcARow := findAppProgressRow(t, st, nodeID, 2, "svc-a")
	if svcARow.Fingerprint != fpA || svcARow.Phase != state.DeploymentAppPending {
		t.Fatalf("svc-a row after materialization = %+v, want the unchanged "+
			"fingerprint %s at the pending phase", svcARow, fpA)
	}
	svcBRow := findAppProgressRow(t, st, nodeID, 2, "svc-b")
	if svcBRow.Fingerprint != fpB2 {
		t.Fatalf("svc-b row after materialization = %+v, want the new "+
			"configuration fingerprint %s", svcBRow, fpB2)
	}

	// and the worker restarts: the coordinator reconstructs the materialized
	// generation. This fixture configures no Git source, so the startup fetch
	// attempt fails closed BEFORE any network work — the documented branch
	// where a failed update attempt must retain the applied generation.
	logBuf := &testutil.SyncBuffer{}
	gitDir := t.TempDir()
	c := deployment.New(deployment.Config{
		State:          st,
		NodeID:         nodeID,
		InstanceID:     instance,
		GitConfigPath:  filepath.Join(gitDir, "source.json"),
		GitCheckoutDir: filepath.Join(gitDir, "checkout"),
		GitSSHDir:      filepath.Join(gitDir, "ssh"),
		AppsDir:        root,
		Logger: slog.New(slog.NewTextHandler(logBuf,
			&slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	snapshot, err := c.ObserveStartup(ctx)
	if err != nil {
		t.Fatalf("ObserveStartup = %v, want a non-fatal reported failure", err)
	}
	if snapshot.Error == nil ||
		!strings.Contains(snapshot.Error.Error(), "load local git source") {
		t.Fatalf("snapshot.Error = %v, want the missing-git-source failure "+
			"(the fixture has no Git transport)", snapshot.Error)
	}
	if !snapshot.Authoritative || snapshot.Generation != 2 ||
		snapshot.Commit != deploymentCommitB {
		t.Fatalf("snapshot = %+v, want the materialized generation 2 (%s) "+
			"retained authoritative through the failed fetch attempt",
			snapshot, deploymentCommitB)
	}
	if snapshot.Fingerprints["svc-a"] != fpA ||
		snapshot.Fingerprints["svc-b"] != fpB2 {
		t.Fatalf("fingerprints = %v, want svc-a=%s svc-b=%s",
			snapshot.Fingerprints, fpA, fpB2)
	}
	node, found, err = st.ReadDeploymentNode(ctx, nodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode after startup = (%v, %v)", found, err)
	}
	if node.Phase != state.DeploymentNodeFailed {
		t.Fatalf("node phase = %q, want %q (the fixture's failed fetch "+
			"attempt is reported honestly)", node.Phase,
			state.DeploymentNodeFailed)
	}
	if node.AppliedGeneration != 2 || node.AppliedCommit != deploymentCommitB {
		t.Fatalf("node = %+v, want the failed attempt to leave applied "+
			"generation 2 (%s) untouched", node, deploymentCommitB)
	}

	// and the real reconciler is wired exactly as the worker wires it:
	// per-app progress through the coordinator's production callback, the
	// startup snapshot as the cluster authorization, and the service-status
	// seam that models A's permanently failing healthcheck service
	aApp := app.App{
		Name: "svc-a", Dir: aDir, Template: mustParse(isolationServiceTemplate),
	}
	bApp := app.App{
		Name: "svc-b", Dir: filepath.Join(root, "svc-b"),
		Template: mustParse(template),
	}
	builder := &fakeBuilder{}
	initial := []*runner.PreparedApp{
		runner.NewPrepared(aApp,
			&runtime.Prepared{Name: "svc-a", Image: "img-svc-a"}, builder),
		runner.NewPrepared(bApp,
			&runtime.Prepared{Name: "svc-b", Image: "img-svc-b-g1"}, builder),
	}
	var aPasses, bPasses atomic.Int32
	f := newBareFixture(t, st, root, builder, initial,
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.DeploymentProgress = c.ReportApp
			cfg.DeploymentDrift = c.ReportDrift
			cfg.UpdateServicesWithStatus = func(
				name string, _ *app.Template, _ string,
				onStart func(), onComplete func(error),
			) {
				switch name {
				case "svc-a":
					// the healthcheck service never becomes healthy: the pass
					// starts and stays pending, retaining retry eligibility
					aPasses.Add(1)
					onStart()
				case "svc-b":
					// B declares no services: its (empty) service set
					// converges immediately
					bPasses.Add(1)
					onStart()
					onComplete(nil)
				default:
					t.Errorf("unexpected service pass for %q", name)
				}
			}
		})
	for _, pf := range initial {
		fencingToken, err := st.RecordDiscovered(ctx, pf.App())
		if err != nil {
			t.Fatalf("record initial app %q: %v", pf.App().Name, err)
		}
		f.r.SeedFencingToken(pf.App().Name, fencingToken)
	}
	// B's skip key is the generation-1 fingerprint the previous active image
	// was built from, while the tree already holds the materialized
	// generation-2 bytes: the next pass must see a genuinely new generation.
	f.r.Seed(bApp, fpB1)

	// the worker's startup authorization handoff, plus the fixture's fence
	// apps, which are always part of the cluster authorization
	fingerprints := map[string]string{"svc-a": fpA, "svc-b": fpB2}
	identities := map[string]string{"svc-a": tidA, "svc-b": tidB}
	for _, fenceName := range []string{probeName, markerName} {
		fenceFP, fenceID := fenceFingerprint(t, root, fenceName),
			fenceIdentity(t, root, fenceName)
		fingerprints[fenceName] = fenceFP
		identities[fenceName] = fenceID
	}
	f.r.SetDeploymentAuthorizationWithInvalid(2,
		fingerprints, identities, nil, nil, nil)

	f.start(t)

	// when both apps reconcile: the defective A first, then B
	f.enqueueFence(t, "svc-a")
	f.enqueueFence(t, "svc-b")

	// then B reached ACTIVE deployment progress at generation 2 through the
	// production progress callback, carrying its new configuration — A's
	// pending service pass neither blocked the pump nor the activation
	svcBRow = findAppProgressRow(t, st, nodeID, 2, "svc-b")
	if svcBRow.Phase != state.DeploymentAppActive ||
		svcBRow.Fingerprint != fpB2 ||
		svcBRow.Commit != deploymentCommitB {
		t.Fatalf("svc-b row = %+v, want active at generation 2 with "+
			"fingerprint %s and commit %s", svcBRow, fpB2, deploymentCommitB)
	}

	// and A kept its retry window: its service pass started but never
	// completed, so the row stays at the pending phase with the unchanged
	// fingerprint — pending, not concluded active/degraded/failed
	svcARow = findAppProgressRow(t, st, nodeID, 2, "svc-a")
	if svcARow.Phase != state.DeploymentAppPending ||
		svcARow.Fingerprint != fpA ||
		svcARow.Commit != deploymentCommitB {
		t.Fatalf("svc-a row = %+v, want the unchanged pending state "+
			"(fingerprint %s, commit %s)", svcARow, fpA, deploymentCommitB)
	}
	if got := aPasses.Load(); got != 1 {
		t.Fatalf("svc-a service passes = %d, want exactly 1", got)
	}
	if got := bPasses.Load(); got != 1 {
		t.Fatalf("svc-b service passes = %d, want exactly 1", got)
	}

	// and only B rebuilt: A's effective configuration never changed
	if got := builder.prepares(); got != 1 {
		t.Fatalf("prepare calls = %d, want exactly 1 (only B rebuilt)", got)
	}
}
