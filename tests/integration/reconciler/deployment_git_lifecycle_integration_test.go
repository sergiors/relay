//go:build integration

// Production-path deployment lifecycle coverage: a REAL local Git repository,
// the REAL deployment Coordinator materializing its commits over the SSH
// transport, the worker-equivalent authorization/progress/drift wiring, and
// the real Reconciler + ServiceReconciler + Docker service convergence.
//
// One lifecycle honestly distinguishes four sub-scenarios over the same
// fixture:
//
//   - A (isolation): a defective app whose healthcheck never converges must
//     not block an unrelated app from receiving and activating a newer Git
//     revision, and its Docker-owned retry ownership must survive every
//     generation.
//   - D (unrelated generations): commits that change no app's effective
//     configuration advance the applied generation through real Git
//     materialization without resetting retry state or creating candidates
//     from the repo generation alone, while an eligible retry remains able
//     to fire afterwards.
//   - B1 (headers-only corrective): a healthcheck-headers-only revision keeps
//     the content fingerprint and image (skip path), changes the probe
//     identity, and the real serialized healthcheck command passes the new
//     Host — externally proven by the container going healthy, which requires
//     the actual app to receive that Host.
//   - B2 (source corrective): a service-source revision changes the content
//     fingerprint, takes the REBUILD path to a new image, and converges to
//     active/healthy.
//
// Substitutions are limited to the test's own fixture scaffolding (the
// in-process SSH git endpoint in local_git_fixture_test.go and the
// goroutine that runs the exported lifecycle); every production transition —
// fetch/checkout/authorize/atomic materialization, generation handoff,
// progress/drift reporting, image builds, service convergence, healthcheck
// observation — is the real code path.
package reconciler_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/deployment"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// Budgets: first-time image builds dominate the baseline; later phases only
// re-converge over local materializations.
const (
	lifecycleBuildBudget    = 5 * time.Minute
	lifecycleMaterialBudget = 60 * time.Second
	lifecycleConvergeBudget = 90 * time.Second
	lifecycleRetryBudget    = 2 * time.Minute
	// lifecycleRetryWindowMargin is how much of A's durable hard window must
	// still be running when the unrelated-generation phase starts. D proves
	// that preserving Docker-owned retry state is not the artifact of an
	// already-eligible retry, so the phase has to fit inside the window it
	// observes. A's 60s probe interval makes every hard window a full minute
	// (serviceHealthBackoff's cap), so requiring half of it keeps the phase's
	// proof meaningful without turning a slow runner into a failure.
	lifecycleRetryWindowMargin = 30 * time.Second
)

// lifecycleTemplate renders a one-service app template with the given probe
// Host and healthcheck interval.
func lifecycleTemplate(host, interval string) string {
	return `runtime: nodejs24.x
services:
  - name: web
    entrypoint: service.js
    port: 3000
    replicas: 1
    healthcheck:
      path: /health
      interval: ` + interval + `
      timeout: 3s
      retries: 1
      start_period: 0s
      headers:
        Host: ` + host + "\n"
}

// lifecycleService is the ESM service body: it answers 200 only when the
// request's Host is one of the accepted exact hosts, so a healthy container
// externally proves the probe's Host arrived at the running app.
func lifecycleService(accepted ...string) string {
	list := make([]string, len(accepted))
	for i, host := range accepted {
		list[i] = "'" + host + "'"
	}
	return `import http from 'node:http';
const accepted = new Set([` + strings.Join(list, ", ") + `]);
const srv = http.createServer((req, res) => {
  if (accepted.has(req.headers.host)) {
    res.statusCode = 200;
    res.end('ok');
    return;
  }
  res.statusCode = 500;
  res.end('nope');
});
srv.listen(process.env.PORT || 3000);
setInterval(() => {}, 1 << 30);
// Exit promptly on SIGTERM: container replacement and fixture teardown stop
// these containers through Docker's API, whose client deadline must not race
// a full grace-period shutdown.
process.on('SIGTERM', () => process.exit(0));
`
}

// publishRepoRevision publishes one real commit as the next shared desired
// revision, carrying the SAME repository/ref/path as the fixture source.json
// (the coordinator's source-mismatch rule), and returns the new generation.
func publishRepoRevision(
	t *testing.T, st *state.State, repoURL, commit string,
) int64 {
	t.Helper()
	result, err := st.PublishDeploymentDesired(context.Background(),
		state.DeploymentPublishRequest{
			Desired: state.DeploymentDesired{
				Commit:     commit,
				Repository: repoURL,
				Ref:        "main",
				Path:       "apps",
				Publisher:  "test",
			},
			ExpectedGeneration: -1,
			AllowPinned:        true,
		})
	if err != nil || !result.Published {
		t.Fatalf("publish desired %s = (%+v, %v), want published",
			commit, result, err)
	}
	return result.Desired.Generation
}

// tryProgressRow reads the current per-app progress row without failing, for
// use inside polling predicates where the row may not exist yet.
func tryProgressRow(
	st *state.State, nodeID string, generation int64, name string,
) (state.DeploymentAppProgress, bool) {
	rows, err := st.ReadDeploymentAppProgress(context.Background(), nodeID,
		generation)
	if err != nil {
		return state.DeploymentAppProgress{}, false
	}
	for _, row := range rows {
		if row.App == name {
			return row, true
		}
	}
	return state.DeploymentAppProgress{}, false
}

// convergenceMarker returns the app's committed/candidate-family (Kind "")
// Docker-owned convergence marker.
func convergenceMarker(
	m *runtime.Manager, name string,
) (runtime.ServiceConvergenceState, bool) {
	states, err := m.ListServiceConvergenceStates(context.Background())
	if err != nil {
		return runtime.ServiceConvergenceState{}, false
	}
	for _, state := range states {
		if state.App == name && state.Kind == "" {
			return state, true
		}
	}
	return runtime.ServiceConvergenceState{}, false
}

// registryImage returns the image the registry currently serves for name.
func registryImage(reg *runner.Registry, name string) string {
	if pf := reg.GetByName(name); pf != nil && pf.Prepared() != nil {
		return pf.Prepared().Image
	}
	return ""
}

// TestCoordinatedGitDeploymentLifecycleIsolatesAndRecovers drives one real
// coordinated-deployment lifecycle end to end: local Git commits -> shared
// desired row -> production Coordinator materialization (real fetch/checkout,
// authorize, atomic commit) -> worker-equivalent authorization handoff ->
// real reconciler image builds -> real Docker service convergence with real
// serialized healthcheck probes. See the package comment above for the four
// sub-scenarios this single fixture distinguishes.
func TestCoordinatedGitDeploymentLifecycleIsolatesAndRecovers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cli := testutil.RequireDocker(t)
	nodeID := testutil.UniqueName(t, "node-git")
	const instance = "inst-1"
	st := testutil.NewState(t, state.Options{NodeID: nodeID, Instance: instance})

	// given a real Git repository holding a defective app A (its probe Host
	// never matches; the app answers 500 to everything) and a healthy app B,
	// committed as generation 1 under the apps/ monorepo path
	aName := testutil.UniqueName(t, "git-a")
	bName := testutil.UniqueName(t, "git-b")
	// A probes once a minute so its durable hard window is a full minute
	// (the backoff cap) rather than the shorter first-attempt floor.
	aTemplate := lifecycleTemplate("bad.internal", "60s")
	bTemplateV1 := lifecycleTemplate("b2.internal", "5s")
	repo := newLocalGitRepo(t)
	repo.write(t, "apps/"+aName, map[string]string{
		"template.yaml": aTemplate,
		"service.js":    lifecycleService(),
	})
	repo.write(t, "apps/"+bName, map[string]string{
		"template.yaml": bTemplateV1,
		"service.js": lifecycleService(
			"b2.internal", "b3.internal", "b4.internal", "b5.internal"),
	})
	commit1 := repo.commit(t, "generation 1")
	repoAppsDir := filepath.Join(repo.dir, "apps")
	fpA1, _ := fingerprintOfTemplate(t, repoAppsDir, aName, aTemplate)
	fpB1, _ := fingerprintOfTemplate(t, repoAppsDir, bName, bTemplateV1)

	// and the coordinator's SSH transport fixture: source.json + client key
	// over a local git-over-SSH endpoint serving this repository
	repoURL, gitDir := startRepoGitSSH(t, repo)
	if gen := publishRepoRevision(t, st, repoURL, commit1); gen != 1 {
		t.Fatalf("first publish generation = %d, want 1", gen)
	}

	appsDir := t.TempDir()
	logs := &testutil.SyncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		tail := logs.String()
		if len(tail) > 12000 {
			tail = tail[len(tail)-12000:]
		}
		t.Logf("coordinator/reconciler/service log tail:\n%s", tail)
	})

	m, err := runtime.NewManager(logger, nil, serviceTestNodeID)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	registerServiceTestCleanups(t, m, cli, serviceTestNodeID,
		[]string{aName, bName})
	svcCtrl := reconciler.NewServiceReconciler(m, nil, logger,
		testReconcileTimeout)
	svcCoord := reconciler.NewServiceCoordinator(svcCtrl)

	c := deployment.New(deployment.Config{
		State:          st,
		NodeID:         nodeID,
		InstanceID:     instance,
		GitConfigPath:  filepath.Join(gitDir, "source.json"),
		GitCheckoutDir: filepath.Join(gitDir, "checkout"),
		GitSSHDir:      filepath.Join(gitDir, "ssh"),
		AppsDir:        appsDir,
		Logger:         logger,
	})

	// when the worker-equivalent startup consumes the published revision: the
	// production coordinator fetches, checks out, authorizes, and atomically
	// commits generation 1 over the real SSH transport
	snapshot, err := c.ObserveStartup(ctx)
	if err != nil {
		t.Fatalf("ObserveStartup = %v, want a materialized generation", err)
	}
	if snapshot.Error != nil || !snapshot.Authoritative {
		t.Fatalf("startup snapshot = %+v (Error %v), want an authoritative "+
			"materialization with no reported failure", snapshot, snapshot.Error)
	}
	if snapshot.Generation != 1 || snapshot.Commit != commit1 {
		t.Fatalf("snapshot generation/commit = %d/%s, want 1/%s",
			snapshot.Generation, snapshot.Commit, commit1)
	}
	if snapshot.Fingerprints[aName] != fpA1 ||
		snapshot.Fingerprints[bName] != fpB1 {
		t.Fatalf("authorized fingerprints = %v, want A=%s B=%s (computed "+
			"from the committed bytes)", snapshot.Fingerprints, fpA1, fpB1)
	}
	for _, name := range []string{aName, bName} {
		if _, err := os.Stat(filepath.Join(appsDir, name, "template.yaml")); err != nil {
			t.Fatalf("materialized %s/template.yaml missing: %v", name, err)
		}
	}

	// and the worker wiring is installed exactly as production wires it:
	// cluster authorization from the startup snapshot BEFORE the watch,
	// progress/drift through the coordinator's callbacks, service passes
	// through the asynchronous ServiceCoordinator (with the same image-lease
	// admission), startup discovery rows + fencing tokens + seeds, then the
	// reconciler lifecycle and the coordinator convergence loop
	svcCoord.Start(ctx)
	reg := &runner.Registry{}
	cfg := reconciler.Config{
		Root:     appsDir,
		Debounce: 20 * time.Millisecond,
		// The production default (30s) would only widen the bounded waits
		// below; a short backstop keeps the retry-eligibility budget
		// deterministic while exercising the same periodic verification pass.
		Interval: 1500 * time.Millisecond,
		State:    st,
	}
	recorder := newDeploymentRecorder(&cfg)
	progressHook, driftHook := cfg.DeploymentProgress, cfg.DeploymentDrift
	// The recorder observes both callbacks; progress history drives the
	// "never active across every generation" assertions. Drift events are
	// recorded but deliberately not asserted: a periodic verification pass
	// landing inside Git's write window may legitimately report transient
	// drift that the coordinator then repairs by re-materializing the SAME
	// committed bytes.
	cfg.DeploymentProgress = func(name, phase, detail string) {
		progressHook(name, phase, detail)
		c.ReportApp(name, phase, detail)
	}
	cfg.DeploymentDrift = func(name, reason string) {
		driftHook(name, reason)
		c.ReportDrift(name, reason)
	}
	enqueueService := func(
		name string, tmpl *app.Template, image string,
		onStart func(), onComplete func(error), observe bool,
	) {
		var preparedEnv []string
		if cur := reg.GetByName(name); cur != nil && cur.Prepared() != nil {
			preparedEnv = cur.Prepared().Env
		}
		var lease *runtime.ImageLease
		if runtime.IsRelayImage(image) {
			admitted, err := m.AcquireImageLease(image)
			if err != nil {
				// The reconciler invokes this from its own goroutine, and this
				// wiring mirrors production's admission: never enqueue unleased
				// on an error, or the pass would silently stop exercising it.
				// Nothing here retires images, so an error is a real defect.
				t.Errorf("acquire image lease for %s (%s): %v", name, image, err)
				return
			}
			lease = admitted
		}
		if observe {
			svcCoord.EnqueueStatusObservationLeased(name, tmpl, image,
				preparedEnv, lease, onStart, onComplete)
			return
		}
		svcCoord.EnqueueWithStatusLeased(name, tmpl, image, preparedEnv,
			lease, onStart, onComplete)
	}
	cfg.UpdateServicesWithStatus = func(
		name string, tmpl *app.Template, image string,
		onStart func(), onComplete func(error),
	) {
		enqueueService(name, tmpl, image, onStart, onComplete, false)
	}
	cfg.UpdateServicesObservationWithStatus = func(
		name string, tmpl *app.Template, image string,
		onStart func(), onComplete func(error),
	) {
		enqueueService(name, tmpl, image, onStart, onComplete, true)
	}
	r := reconciler.New(cfg, reg, dockerManagerAdapter{m}, logger)
	for _, startup := range []struct {
		name, template string
	}{{aName, aTemplate}, {bName, bTemplateV1}} {
		fn := app.App{
			Name:     startup.name,
			Dir:      filepath.Join(appsDir, startup.name),
			Template: mustParse(startup.template),
		}
		token, err := st.RecordDiscovered(ctx, fn)
		if err != nil {
			t.Fatalf("record discovered %s: %v", startup.name, err)
		}
		r.Seed(fn, snapshot.Fingerprints[startup.name])
		r.SeedFencingToken(startup.name, token)
	}
	r.SetDeploymentAuthorizationWithInvalid(
		snapshot.Generation,
		snapshot.Fingerprints,
		snapshot.TemplateIdentities,
		snapshot.Invalid,
		snapshot.InvalidTemplates,
		snapshot.Removed,
	)
	if err := r.PrepareWatch(ctx); err != nil {
		t.Fatalf("prepare watch: %v", err)
	}
	reconcilerDone := make(chan struct{})
	go func() {
		defer close(reconcilerDone)
		if err := r.Start(ctx); err != nil {
			logger.Error("reconciler stopped", "error", err)
		}
	}()
	c.SetVerificationLedger(r.VerifiedSince)
	coordinatorDone := c.Start(ctx,
		func(s deployment.Snapshot) {
			r.SetDeploymentAuthorizationWithInvalid(
				s.Generation, s.Fingerprints, s.TemplateIdentities,
				s.Invalid, s.InvalidTemplates, s.Removed)
		},
		r.Enqueue,
	)
	t.Cleanup(func() {
		// Drain active service passes BEFORE cancellation: a pass cancelled
		// between container create and start would strand a Created candidate
		// whose abort-time cleanup races the sweep below.
		quiesceCtx, quiesceCancel := context.WithTimeout(
			context.Background(), 30*time.Second)
		_ = svcCoord.Wait(quiesceCtx)
		quiesceCancel()
		cancel()
		joinDeadline := time.After(lifecycleBuildBudget)
		for _, done := range []<-chan struct{}{reconcilerDone, coordinatorDone} {
			select {
			case <-done:
			case <-joinDeadline:
				t.Error("lifecycle did not join after cancellation")
				return
			}
		}
		joinCtx, joinCancel := context.WithTimeout(
			context.Background(), 30*time.Second)
		defer joinCancel()
		if err := svcCoord.Join(joinCtx); err != nil {
			t.Errorf("service coordinator join: %v", err)
		}
	})

	// then B converges through the real build and service path: an active
	// progress row at generation 1 carrying the committed fingerprint, a
	// committed Docker-owned candidate, and a HEALTHY container — healthy
	// requires the real serialized probe (Host: b2.internal) to receive a 200
	// from the running app
	testutil.WaitFor(t, lifecycleBuildBudget, "B active at generation 1",
		func() bool {
			row, ok := tryProgressRow(st, nodeID, 1, bName)
			return ok && row.Phase == state.DeploymentAppActive &&
				row.Fingerprint == fpB1
		})
	baselineBMarker, ok := convergenceMarker(m, bName)
	if !ok || baselineBMarker.CommittedContainerID == "" {
		t.Fatalf("B marker = (%+v, %v), want a committed candidate",
			baselineBMarker, ok)
	}
	baselineBContainers := filterAppContainers(containerList(t, m), bName)
	testutil.WaitFor(t, lifecycleConvergeBudget, "B container healthy",
		func() bool {
			for _, ctr := range filterAppContainers(containerListNoFatal(m), bName) {
				if ctr.Health == container.Healthy {
					return true
				}
			}
			return false
		})
	if got := len(baselineBContainers); got != 1 {
		t.Fatalf("B containers = %d, want exactly 1 converged candidate", got)
	}
	baselineBImage := registryImage(reg, bName)
	if baselineBImage == "" {
		t.Fatal("B's initial build produced no image")
	}
	bLabelV1 := runtime.ServiceHealthcheckLabel(
		mustParse(bTemplateV1).Services[0].Healthcheck)
	if baselineBContainers[0].Healthcheck != bLabelV1 {
		t.Fatalf("B probe label = %q, want the committed revision's %q",
			baselineBContainers[0].Healthcheck, bLabelV1)
	}

	// and A's defective probe produced a DURABLE failure through a real pass:
	// attempt >= 1 with a hard retry window that still has at least
	// lifecycleRetryWindowMargin to run in Docker-owned metadata, no commit,
	// and a non-terminal (never active) progress row.
	//
	// The marker is captured INSIDE the predicate: A's retry is admitted the
	// moment the window elapses (which clears RetryNotBefore while the next
	// attempt starts), so a second read after the wait could observe that
	// transition instead of the state the predicate accepted. Requiring a
	// freshly armed window, not merely one that has not expired yet, is what
	// makes D's in-window preservation proof span the phase that follows.
	var baselineAMarker runtime.ServiceConvergenceState
	testutil.WaitFor(t, lifecycleBuildBudget,
		"A's durable failure window", func() bool {
			marker, ok := convergenceMarker(m, aName)
			if !ok || marker.CandidateAttempt < 1 ||
				marker.RetryNotBefore.Sub(time.Now()) < lifecycleRetryWindowMargin {
				return false
			}
			baselineAMarker = marker
			return true
		})
	if baselineAMarker.CommittedContainerID != "" {
		t.Fatalf("A marker = %+v, want NOTHING committed while defective",
			baselineAMarker)
	}
	rowA1, ok := tryProgressRow(st, nodeID, 1, aName)
	if !ok || rowA1.Phase == state.DeploymentAppActive {
		t.Fatalf("A row = (%+v, %v), want a non-active pending phase",
			rowA1, ok)
	}
	if baselineAImage := registryImage(reg, aName); baselineAImage == "" {
		t.Fatal("A's build produced no image")
	}
	baselineAContainers := len(filterAppContainers(containerList(t, m), aName))

	// ---- D: two real commits change no app's effective configuration ----
	// The two rapid publications may COALESCE into one materialization, so the
	// phase asserts that the applied generation reaches the newest revision,
	// not that each commit materialized on its own.
	dPhaseStart := time.Now()
	imageABefore := registryImage(reg, aName)
	imageBBefore := registryImage(reg, bName)
	repo.write(t, ".", map[string]string{"README.md": "revision 2\n"})
	commit2 := repo.commit(t, "generation 2: docs only")
	repo.write(t, ".", map[string]string{"README.md": "revision 3\n"})
	commit3 := repo.commit(t, "generation 3: docs only")
	if gen := publishRepoRevision(t, st, repoURL, commit2); gen != 2 {
		t.Fatalf("second publish generation = %d, want 2", gen)
	}
	c.Wake()
	if gen := publishRepoRevision(t, st, repoURL, commit3); gen != 3 {
		t.Fatalf("third publish generation = %d, want 3", gen)
	}
	c.Wake()

	// then the newest revision is REALLY materialized by the production
	// coordinator (fetch + authorize + atomic commit): the node's applied
	// generation and commit advance, and both apps' progress rows carry the
	// newest commit through the coordinator's generation handoff and enqueue
	testutil.WaitFor(t, lifecycleMaterialBudget,
		"applied generation 3 over real Git", func() bool {
			node, found, err := st.ReadDeploymentNode(context.Background(), nodeID)
			return err == nil && found && node.AppliedGeneration == 3 &&
				node.AppliedCommit == commit3
		})
	testutil.WaitFor(t, lifecycleConvergeBudget,
		"progress rows under generation 3", func() bool {
			rowA, okA := tryProgressRow(st, nodeID, 3, aName)
			rowB, okB := tryProgressRow(st, nodeID, 3, bName)
			return okA && okB && rowA.Commit == commit3 &&
				rowB.Commit == commit3 && rowB.Phase == state.DeploymentAppActive
		})

	// then A's Docker-owned retry state is preserved across the phase. The
	// window captured at the phase start must still be running — otherwise an
	// eligible retry, not the repo generations, could explain any change — and
	// the marker must be byte-identical: no reset, no candidate creation, no
	// rebuild
	if !baselineAMarker.RetryNotBefore.After(time.Now()) {
		t.Fatalf("A's hard window %v expired %v into the unrelated-generation "+
			"phase (it had %v left when the phase started, at least %v is "+
			"required); preservation would be confounded with an eligible retry",
			baselineAMarker.RetryNotBefore, time.Since(dPhaseStart),
			baselineAMarker.RetryNotBefore.Sub(dPhaseStart),
			lifecycleRetryWindowMargin)
	}
	afterD, _ := convergenceMarker(m, aName)
	if afterD.CandidateAttempt != baselineAMarker.CandidateAttempt ||
		!afterD.RetryNotBefore.Equal(baselineAMarker.RetryNotBefore) ||
		afterD.CandidateContainerID != baselineAMarker.CandidateContainerID {
		t.Fatalf("A marker after unrelated generations = %+v, want the "+
			"byte-preserved baseline %+v (a repo generation must not reset "+
			"Docker-owned retry state)", afterD, baselineAMarker)
	}
	if got := len(filterAppContainers(containerList(t, m), aName)); got != baselineAContainers {
		t.Fatalf("A containers after unrelated generations = %d, want the "+
			"unchanged %d (no candidate creation from the repo generation)",
			got, baselineAContainers)
	}
	if got := registryImage(reg, aName); got != imageABefore {
		t.Fatalf("A image = %q, want the unchanged %q (no rebuild from an "+
			"unrelated revision)", got, imageABefore)
	}
	if got := registryImage(reg, bName); got != imageBBefore {
		t.Fatalf("B image = %q, want the unchanged %q (docs-only revisions "+
			"must not rebuild B)", got, imageBBefore)
	}
	rowA3, _ := tryProgressRow(st, nodeID, 3, aName)
	if rowA3.Phase == state.DeploymentAppActive {
		t.Fatalf("A row under generation 3 = %+v, want still non-active", rowA3)
	}

	// ---- B1 setup: B remains healthy after a headers-only update ----
	// Keep this healthy Git revision as the externally observed state while A
	// is still unhealthy.
	bTemplateV2 := lifecycleTemplate("b3.internal", "5s")
	repo.write(t, "apps/"+bName, map[string]string{
		"template.yaml": bTemplateV2,
	})
	if fpAfter, _ := fingerprintOfTemplate(t, repoAppsDir, bName, bTemplateV2); fpAfter != fpB1 {
		t.Fatalf("staged content fingerprint = %q, want the UNCHANGED %q "+
			"(a headers-only revision must not change the content "+
			"fingerprint)", fpAfter, fpB1)
	}
	commit4 := repo.commit(t, "generation 4: B probe headers only")
	if gen := publishRepoRevision(t, st, repoURL, commit4); gen != 4 {
		t.Fatalf("fourth publish generation = %d, want 4", gen)
	}
	c.Wake()
	testutil.WaitFor(t, lifecycleMaterialBudget,
		"applied generation 4 over real Git", func() bool {
			node, found, err := st.ReadDeploymentNode(context.Background(), nodeID)
			return err == nil && found && node.AppliedGeneration == 4 &&
				node.AppliedCommit == commit4
		})

	// then the healthy headers-only revision took the SKIP path externally: the
	// progress row stays on the UNCHANGED content fingerprint at generation
	// 4's commit, the served image is byte-identical, the probe identity is
	// the new one, and the corrected candidate is the sole committed
	// container
	bLabelV2 := runtime.ServiceHealthcheckLabel(
		mustParse(bTemplateV2).Services[0].Healthcheck)
	if bLabelV2 == bLabelV1 {
		t.Fatalf("probe label = %q, want a CHANGED healthcheck identity",
			bLabelV2)
	}
	testutil.WaitFor(t, lifecycleConvergeBudget,
		"B active at generation 4 without a rebuild", func() bool {
			row, ok := tryProgressRow(st, nodeID, 4, bName)
			return ok && row.Phase == state.DeploymentAppActive &&
				row.Fingerprint == fpB1 && row.Commit == commit4 &&
				registryImage(reg, bName) == baselineBImage
		})
	testutil.WaitFor(t, lifecycleConvergeBudget,
		"B's corrected candidate committed and healthy", func() bool {
			marker, ok := convergenceMarker(m, bName)
			if !ok || marker.CommittedContainerID == "" {
				return false
			}
			for _, ctr := range filterAppContainers(containerListNoFatal(m), bName) {
				if ctr.ID == marker.CommittedContainerID &&
					ctr.Healthcheck == bLabelV2 && ctr.Health == container.Healthy {
					return true
				}
			}
			return false
		})
	bContainers := filterAppContainers(containerList(t, m), bName)
	if len(bContainers) != 1 {
		t.Fatalf("B containers after the headers-only revision = %+v, want "+
			"exactly the corrected candidate", bContainers)
	}
	if bContainers[0].ID == baselineBContainers[0].ID {
		t.Fatalf("candidate %q was not replaced by the corrective revision",
			bContainers[0].ID)
	}

	// and the REAL serialized healthcheck command carries the new Host: the
	// container's own healthcheck config is inspected from Docker, and its
	// healthy status is the external proof that the running app received
	// Host: b3.internal and answered 200 (it accepts only exact hosts)
	insp, err := cli.ContainerInspect(context.Background(), bContainers[0].ID,
		client.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect corrected candidate: %v", err)
	}
	if insp.Container.Config.Healthcheck == nil {
		t.Fatal("corrected candidate carries no healthcheck config")
	}
	healthCmd := strings.Join(insp.Container.Config.Healthcheck.Test, " ")
	if !strings.Contains(healthCmd, "b3.internal") {
		t.Fatalf("serialized healthcheck command = %q, want the corrected "+
			"Host b3.internal", healthCmd)
	}
	if got := registryImage(reg, bName); got != baselineBImage {
		t.Fatalf("B image = %q, want the unchanged %q (a headers-only "+
			"revision must take the skip path, no rebuild)", got, baselineBImage)
	}

	// ---- B1: headers-only defect followed by correction ----
	// A new, unaccepted Host makes the probe fail without changing B's content
	// fingerprint or image.
	bTemplateDefect := lifecycleTemplate("b-defect.internal", "5s")
	repo.write(t, "apps/"+bName, map[string]string{
		"template.yaml": bTemplateDefect,
	})
	if fpAfter, _ := fingerprintOfTemplate(t, repoAppsDir, bName, bTemplateDefect); fpAfter != fpB1 {
		t.Fatalf("headers-only defect fingerprint = %q, want unchanged %q",
			fpAfter, fpB1)
	}
	commit5 := repo.commit(t, "generation 5: B headers-only defect")
	if gen := publishRepoRevision(t, st, repoURL, commit5); gen != 5 {
		t.Fatalf("fifth publish generation = %d, want 5", gen)
	}
	c.Wake()
	testutil.WaitFor(t, lifecycleMaterialBudget, "applied generation 5 over real Git", func() bool {
		node, found, err := st.ReadDeploymentNode(context.Background(), nodeID)
		return err == nil && found && node.AppliedGeneration == 5 && node.AppliedCommit == commit5
	})
	var bDefectMarker runtime.ServiceConvergenceState
	testutil.WaitFor(t, lifecycleConvergeBudget, "B headers-only defect failure window", func() bool {
		marker, ok := convergenceMarker(m, bName)
		if !ok || marker.CandidateAttempt < 1 ||
			marker.RetryNotBefore.Sub(time.Now()) < lifecycleRetryWindowMargin {
			return false
		}
		bDefectMarker = marker
		return true
	})
	rowB5, ok := tryProgressRow(st, nodeID, 5, bName)
	if !ok || rowB5.Phase == state.DeploymentAppActive || rowB5.Fingerprint != fpB1 {
		t.Fatalf("B row under defective headers = (%+v, %v), want non-active unchanged fingerprint", rowB5, ok)
	}
	if bDefectMarker.CommittedContainerID == "" {
		t.Fatal("B headers-only defect lost its previously committed serving generation")
	}
	if got := registryImage(reg, bName); got != baselineBImage {
		t.Fatalf("B image after headers-only defect = %q, want unchanged %q", got, baselineBImage)
	}

	// Correct to a previously unused accepted Host. Its new probe identity
	// forces a fresh candidate rather than adopting the old serving generation.
	bTemplateV3 := lifecycleTemplate("b4.internal", "5s")
	repo.write(t, "apps/"+bName, map[string]string{
		"template.yaml": bTemplateV3,
	})
	commit6 := repo.commit(t, "generation 6: B headers-only correction")
	if gen := publishRepoRevision(t, st, repoURL, commit6); gen != 6 {
		t.Fatalf("sixth publish generation = %d, want 6", gen)
	}
	c.Wake()
	testutil.WaitFor(t, lifecycleMaterialBudget, "applied generation 6 over real Git", func() bool {
		node, found, err := st.ReadDeploymentNode(context.Background(), nodeID)
		return err == nil && found && node.AppliedGeneration == 6 && node.AppliedCommit == commit6
	})
	bLabelV3 := runtime.ServiceHealthcheckLabel(mustParse(bTemplateV3).Services[0].Healthcheck)
	testutil.WaitFor(t, lifecycleConvergeBudget, "B active at corrected headers generation 6", func() bool {
		row, ok := tryProgressRow(st, nodeID, 6, bName)
		return ok && row.Phase == state.DeploymentAppActive && row.Fingerprint == fpB1 &&
			row.Commit == commit6 && registryImage(reg, bName) == baselineBImage
	})
	testutil.WaitFor(t, lifecycleConvergeBudget, "B corrected headers candidate healthy", func() bool {
		marker, ok := convergenceMarker(m, bName)
		if !ok || marker.CommittedContainerID == "" || marker.CommittedContainerID == bDefectMarker.CommittedContainerID {
			return false
		}
		for _, ctr := range filterAppContainers(containerListNoFatal(m), bName) {
			if ctr.ID == marker.CommittedContainerID && ctr.Healthcheck == bLabelV3 && ctr.Health == container.Healthy {
				return true
			}
		}
		return false
	})
	bContainers = filterAppContainers(containerList(t, m), bName)
	if len(bContainers) != 1 {
		t.Fatalf("B containers after headers correction = %+v, want exactly one", bContainers)
	}
	insp, err = cli.ContainerInspect(context.Background(), bContainers[0].ID, client.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect B headers correction: %v", err)
	}
	if insp.Container.Config.Healthcheck == nil ||
		!strings.Contains(strings.Join(insp.Container.Config.Healthcheck.Test, " "), "b4.internal") {
		t.Fatalf("corrected B healthcheck = %+v, want Host b4.internal", insp.Container.Config.Healthcheck)
	}
	correctedBMarker, ok := convergenceMarker(m, bName)
	if !ok || correctedBMarker.CandidateAttempt != 0 ||
		!correctedBMarker.RetryNotBefore.IsZero() {
		t.Fatalf("B retry metadata after healthy correction = %+v, want cleared retry state", correctedBMarker)
	}

	// ---- B2: source-content defect followed by a corrective rebuild ----
	// The failing source is a real content change; its pending candidate must
	// not report active before the later source correction.
	bTemplateDefectV2 := lifecycleTemplate("b-source-defect.internal", "5s")
	repo.write(t, "apps/"+bName, map[string]string{
		"template.yaml": bTemplateDefectV2,
		"service.js":    lifecycleService(),
	})
	fpBDefect, _ := fingerprintOfTemplate(t, repoAppsDir, bName, bTemplateDefectV2)
	if fpBDefect == fpB1 {
		t.Fatal("source defect fingerprint did not change")
	}
	commit7 := repo.commit(t, "generation 7: B source defect")
	if gen := publishRepoRevision(t, st, repoURL, commit7); gen != 7 {
		t.Fatalf("seventh publish generation = %d, want 7", gen)
	}
	c.Wake()
	testutil.WaitFor(t, lifecycleMaterialBudget, "applied generation 7 over real Git", func() bool {
		node, found, err := st.ReadDeploymentNode(context.Background(), nodeID)
		return err == nil && found && node.AppliedGeneration == 7 && node.AppliedCommit == commit7
	})
	var bSourceDefectMarker runtime.ServiceConvergenceState
	testutil.WaitFor(t, lifecycleBuildBudget, "B source defect failure window", func() bool {
		row, ok := tryProgressRow(st, nodeID, 7, bName)
		marker, markerOK := convergenceMarker(m, bName)
		if !ok || !markerOK || row.Phase == state.DeploymentAppActive ||
			row.Fingerprint != fpBDefect || marker.CandidateAttempt < 1 ||
			marker.RetryNotBefore.IsZero() {
			return false
		}
		bSourceDefectMarker = marker
		return true
	})
	bDefectImage := registryImage(reg, bName)
	if bDefectImage == "" || bDefectImage == baselineBImage {
		t.Fatalf("B image after generation-7 source defect = %q, want a non-empty image distinct from baseline %q",
			bDefectImage, baselineBImage)
	}

	// Correct the source and probe together for a fresh accepted Host.
	bTemplateV4 := lifecycleTemplate("b5.internal", "5s")
	repo.write(t, "apps/"+bName, map[string]string{
		"template.yaml": bTemplateV4,
		"service.js":    lifecycleService("b5.internal"),
	})
	fpBFinal, _ := fingerprintOfTemplate(t, repoAppsDir, bName, bTemplateV4)
	if fpBFinal == fpBDefect || fpBFinal == fpB1 {
		t.Fatalf("corrected source fingerprint = %q, want changed from defect %q and baseline %q", fpBFinal, fpBDefect, fpB1)
	}
	commit8 := repo.commit(t, "generation 8: B source correction")
	if gen := publishRepoRevision(t, st, repoURL, commit8); gen != 8 {
		t.Fatalf("eighth publish generation = %d, want 8", gen)
	}
	c.Wake()
	testutil.WaitFor(t, lifecycleMaterialBudget, "applied generation 8 over real Git", func() bool {
		node, found, err := st.ReadDeploymentNode(context.Background(), nodeID)
		return err == nil && found && node.AppliedGeneration == 8 && node.AppliedCommit == commit8
	})

	// then B took the REBUILD path: a NEW image, the corrected source
	// fingerprint active at generation 8, a fresh committed healthy candidate
	// with the new probe, and the persisted row ready
	testutil.WaitFor(t, lifecycleBuildBudget,
		"B rebuilt and active at generation 8", func() bool {
			row, ok := tryProgressRow(st, nodeID, 8, bName)
			image := registryImage(reg, bName)
			return ok && row.Phase == state.DeploymentAppActive &&
				row.Fingerprint == fpBFinal && row.Commit == commit8 &&
				image != "" && image != baselineBImage && image != bDefectImage
		})
	bLabelV4 := runtime.ServiceHealthcheckLabel(mustParse(bTemplateV4).Services[0].Healthcheck)
	testutil.WaitFor(t, lifecycleConvergeBudget,
		"B's corrected rebuilt candidate committed and healthy", func() bool {
			marker, ok := convergenceMarker(m, bName)
			if !ok || marker.CommittedContainerID == "" {
				return false
			}
			for _, ctr := range filterAppContainers(containerListNoFatal(m), bName) {
				if ctr.ID == marker.CommittedContainerID &&
					ctr.Healthcheck == bLabelV4 && ctr.Health == container.Healthy {
					return true
				}
			}
			return false
		})
	finalBMarker, ok := convergenceMarker(m, bName)
	if !ok || bSourceDefectMarker.CandidateAttempt < 1 ||
		finalBMarker.CandidateAttempt != 0 ||
		!finalBMarker.RetryNotBefore.IsZero() {
		t.Fatalf("B retry markers = defect %+v, corrected %+v; want a failed defect and cleared corrected state",
			bSourceDefectMarker, finalBMarker)
	}
	if got := len(filterAppContainers(containerList(t, m), bName)); got != 1 {
		t.Fatalf("B containers after the corrected rebuild = %d, want exactly one", got)
	}
	if detail, ok := st.GetApp(bName); !ok || detail.Status != state.StatusReady {
		t.Fatalf("B state row = (%+v, %v), want ready", detail, ok)
	}

	// ---- A end state: retry ownership preserved, never active ----
	// across ALL generations the defective app never reported active (full
	// progress history), its current row is still non-terminal on the
	// unchanged fingerprint, its image was never rebuilt, and its candidate
	// set never accumulated
	for _, ev := range recorder.progressEvents() {
		if ev.name == aName && ev.phase == state.DeploymentAppActive {
			t.Fatalf("A progress history = %+v, want no active report for "+
				"the permanently defective app", recorder.progressEvents())
		}
	}
	rowA8, ok := tryProgressRow(st, nodeID, 8, aName)
	if !ok || rowA8.Phase == state.DeploymentAppActive ||
		rowA8.Fingerprint != fpA1 {
		t.Fatalf("A row at generation 8 = (%+v, %v), want the unchanged "+
			"fingerprint %s at a non-active phase", rowA8, ok, fpA1)
	}
	if got := registryImage(reg, aName); got != imageABefore {
		t.Fatalf("A image = %q, want the unchanged %q (A never rebuilt)",
			got, imageABefore)
	}
	finalAMarker, _ := convergenceMarker(m, aName)
	if finalAMarker.CommittedContainerID != "" {
		t.Fatalf("A marker = %+v, want NOTHING committed while defective",
			finalAMarker)
	}
	if finalAMarker.CandidateAttempt < baselineAMarker.CandidateAttempt {
		t.Fatalf("A attempt = %d, want >= the baseline %d (retry ownership "+
			"must never regress)", finalAMarker.CandidateAttempt,
			baselineAMarker.CandidateAttempt)
	}
	if finalAMarker.RetryNotBefore.Before(baselineAMarker.RetryNotBefore) &&
		!finalAMarker.RetryNotBefore.IsZero() {
		t.Fatalf("A RetryNotBefore = %v, want zero (an eligible retry is "+
			"legitimately re-arming) or >= the baseline %v — the window may "+
			"only move forward, never reset", finalAMarker.RetryNotBefore,
			baselineAMarker.RetryNotBefore)
	}

	// and the elapsed hard window still admits a LEGITIMATE retry: across
	// applied generations 4 through 8 the eligible attempt fires (monotonic
	// attempt growth), while A still never activates or commits and its
	// containers stay bounded
	testutil.WaitFor(t, lifecycleRetryBudget,
		"an eligible A retry after the hard window", func() bool {
			marker, ok := convergenceMarker(m, aName)
			return ok && marker.CandidateAttempt >
				baselineAMarker.CandidateAttempt
		})
	eligibleMarker, _ := convergenceMarker(m, aName)
	if eligibleMarker.CommittedContainerID != "" {
		t.Fatalf("A marker after an eligible retry = %+v, want still "+
			"uncommitted (the retry must re-observe the failure, not claim "+
			"success)", eligibleMarker)
	}
	if got := len(filterAppContainers(containerList(t, m), aName)); got > 2 {
		t.Fatalf("A containers after the eligible retry = %d, want a bounded "+
			"candidate set (never accumulated)", got)
	}
	for _, ev := range recorder.progressEvents() {
		if ev.name == aName && ev.phase == state.DeploymentAppActive {
			t.Fatalf("A reported active after an eligible retry: %+v", ev)
		}
	}
}

// containerList lists all service containers, failing the test on error.
func containerList(t *testing.T, m *runtime.Manager) []runtime.ServiceContainer {
	t.Helper()
	list, err := m.ServiceContainerList(context.Background())
	if err != nil {
		t.Fatalf("list service containers: %v", err)
	}
	return list
}

// containerListNoFatal lists all service containers, swallowing errors for
// use inside polling predicates.
func containerListNoFatal(m *runtime.Manager) []runtime.ServiceContainer {
	list, err := m.ServiceContainerList(context.Background())
	if err != nil {
		return nil
	}
	return list
}
