//go:build integration

// Phase-4 recovery scenarios (4.2, 4.5, 4.6, 4.7) against a REAL Docker
// daemon: the exported Reconciler lifecycle (Start/Enqueue fence) drives real
// image builds and real service containers through the production
// ServiceReconciler, deployment progress is observed through the same
// Config.DeploymentProgress/DeploymentDrift callbacks the worker wires to the
// deployment coordinator (recorded by the suite's deploymentRecorder), and
// every shared revision is a real PublishDeploymentDesired row handed to the
// reconciler through the production SetDeploymentAuthorizationWithInvalid
// startup wiring. The deployment Coordinator object itself is not
// instantiated per revision: adopting each newly applied generation requires
// the Git materialization transport, which the black-box suites pin
// separately in deployment_isolation_integration_test.go. Here each
// revision's materialized handoff (publish + authorization bump over the
// exact on-disk bytes) is driven directly, exactly as the coordinator's
// generation callback would deliver it.
package reconciler_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/reconciler"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// The probe Host decides the outcome: the fixture service answers 200 only
// for okHost, so any other Host makes every probe fail until a corrective
// revision changes it.
const (
	recovWrongHost = "wrong.internal"
	recovOldHost   = "ancient.internal"
	recovOkHost    = "api.internal"
)

// recoveryProbe renders the shared healthcheck block (fast but real cadence).
func recoveryProbe(host string) string {
	return `    healthcheck:
      path: /health
      interval: 5s
      timeout: 3s
      retries: 1
      start_period: 0s
      headers:
        Host: ` + host + "\n"
}

// recoveryTemplateSlow is recoveryTemplate with a 30s probe: an observed
// failure's hard window (the backoff floor is the interval) then outlives an
// entire rapid-revision sequence, so the old-deadline assertion has an
// unambiguous budget even on a real daemon.
func recoveryTemplateSlow(host string) string {
	return `runtime: nodejs24.x
services:
  - name: web
    entrypoint: service.js
    port: 3000
    replicas: 1
    healthcheck:
      path: /health
      interval: 30s
      timeout: 3s
      retries: 1
      start_period: 0s
      headers:
        Host: ` + host + "\n"
}

// recoveryTemplate renders a one-service app template with the given probe
// Host and optional extra blocks (e.g. a secrets binding).
func recoveryTemplate(host, extra string) string {
	return `runtime: nodejs24.x
services:
  - name: web
    entrypoint: service.js
    port: 3000
    replicas: 1
` + recoveryProbe(host) + extra
}

// recoveryService is the service body (ESM: the nodejs24.x service image
// declares "type": "module"): it answers 200 only when the request's Host
// matches expectedHost. An empty expected host models an unconditional
// source defect (always 500).
func recoveryService(expectedHost string) string {
	condition := "false"
	if expectedHost != "" {
		condition = "req.headers.host === '" + expectedHost + "'"
	}
	return `import http from 'node:http';
const srv = http.createServer((req, res) => {
  if (` + condition + `) {
    res.statusCode = 200;
    res.end('ok');
    return;
  }
  res.statusCode = 500;
  res.end('nope');
});
srv.listen(process.env.PORT || 3000);
setInterval(() => {}, 1 << 30);
`
}

// recoveryHarness is one recovery-scenario fixture: a real Docker manager, a
// real ServiceReconciler, the exported Reconciler lifecycle over a real state
// database, the deployment-progress recorder, and the shared-desired-row
// publication seam. The app name is unique per test, so cleanup and parallel
// runs stay scoped.
type recoveryHarness struct {
	f    *fixture
	st   *state.State
	svc  *reconciler.ServiceReconciler
	m    *runtime.Manager
	rec  *deploymentRecorder
	name string
	root string
	dir  string
	gen  int64
	tmpl string
	// extras are additional authorized apps (unrelated-app scenarios) that
	// every later revision's authorization must keep covering.
	extraFP map[string]string
	extraID map[string]string
}

// newRecoveryHarness wires the harness for one app whose template and files
// are written before the fixture starts. Generation 1 starts as the shared
// desired row AND the startup authorization, mirroring the worker's startup
// ordering: state, discovery, publish, fixture, authorization, start.
func newRecoveryHarness(
	t *testing.T, name, templateRaw string, files map[string]string,
) *recoveryHarness {
	t.Helper()
	cli := testutil.RequireDocker(t)
	st := testutil.NewState(t)
	root := t.TempDir()
	dir := filepath.Join(root, name)
	writeRecoveryFiles(t, dir, templateRaw, files)

	logs := &testutil.SyncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	m, err := runtime.NewManager(logger, nil, serviceTestNodeID)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	registerServiceTestCleanup(t, m, cli, name, serviceTestNodeID)
	// Failure-only diagnostics: registered after the container/image teardown
	// (t.Cleanup is LIFO), so they observe live containers and logs first.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		list, err := m.ServiceContainerList(context.Background())
		if err != nil {
			t.Logf("diagnostics: list failed: %v", err)
		}
		for _, ctr := range list {
			if ctr.App != name {
				continue
			}
			t.Logf("container %s: state=%s health=%s started=%s attempt=%d probe=%s",
				ctr.ID[:12], ctr.State, ctr.Health, ctr.StartedAt,
				ctr.HealthcheckAttempt, ctr.Healthcheck)
			insp, ierr := cli.ContainerInspect(context.Background(), ctr.ID,
				client.ContainerInspectOptions{})
			if ierr != nil {
				t.Logf("inspect %s: %v", ctr.ID[:12], ierr)
			} else {
				st := insp.Container.State
				t.Logf("inspect %s: exit=%d err=%q oom=%v dead=%v finished=%s cmd=%v entry=%v",
					ctr.ID[:12], st.ExitCode, st.Error, st.OOMKilled, st.Dead,
					st.FinishedAt, insp.Container.Config.Cmd,
					insp.Container.Config.Entrypoint)
			}
			out, lerr := cli.ContainerLogs(context.Background(), ctr.ID,
				client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true})
			if lerr != nil {
				t.Logf("logs %s: %v", ctr.ID[:12], lerr)
				continue
			}
			var buf []byte
			chunk := make([]byte, 4096)
			for {
				n, rerr := out.Read(chunk)
				buf = append(buf, chunk[:n]...)
				if rerr != nil {
					buf = append(buf, []byte("\n[stream: "+rerr.Error()+"]")...)
					break
				}
				if n == 0 {
					break
				}
			}
			out.Close()
			t.Logf("logs %s (%d bytes):\n%s", ctr.ID[:12], len(buf),
				string(buf))
			// the CLI reads the same log driver without stream framing, as a
			// cross-check for the API stream above
			cliCmd := exec.Command("docker", "logs", "--tail", "20", ctr.ID)
			cliOut, cerr := cliCmd.CombinedOutput()
			t.Logf("docker logs %s (err=%v):\n%s", ctr.ID[:12], cerr,
				string(cliOut))
		}
		// Keep every distinct line; collapse the drive loop's repetitive
		// pending spam after a few samples so the early events survive.
		var kept []string
		pending := 0
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.Contains(line, "Service: convergence pending") {
				pending++
				if pending > 3 {
					continue
				}
			}
			kept = append(kept, line)
		}
		t.Logf("reconciler/service log (%d pending lines collapsed):\n%s",
			pending, strings.Join(kept, "\n"))
	})

	// startup discovery row + fence token, as production startup records the
	// app before the reconciler sees it
	token, err := st.RecordDiscovered(context.Background(), app.App{
		Name: name, Dir: dir, Template: mustParse(templateRaw),
	})
	if err != nil {
		t.Fatalf("record discovered: %v", err)
	}
	publishDesiredForTest(t, st, deploymentCommitA)

	svcCtrl := reconciler.NewServiceReconciler(m, nil, logger,
		testReconcileTimeout)
	h := &recoveryHarness{
		st: st, svc: svcCtrl, m: m, name: name, root: root, dir: dir,
		gen: 1, tmpl: templateRaw,
		extraFP: map[string]string{}, extraID: map[string]string{},
	}
	var rec *deploymentRecorder
	f := newBareFixtureLogged(t, st, root, dockerManagerAdapter{m}, nil,
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.Debounce = 20 * time.Millisecond
			rec = newDeploymentRecorder(cfg)
			cfg.UpdateServicesWithStatus = func(
				fnName string, tmpl *app.Template, image string,
				onStart func(), onComplete func(error),
			) {
				onStart()
				res := svcCtrl.ApplyResult(context.Background(), fnName, tmpl,
					image, nil, nil)
				// A pending pass concludes nothing: the fixture's next
				// reconcile re-evaluates it, exactly as a coordinator wake
				// would.
				if !res.Pending() {
					onComplete(res.Err)
				}
			}
		}, logger)
	f.r.SeedFencingToken(name, token)
	// Real image builds and daemon round trips live inside one fenced
	// reconcile; the default 5s budget is only for fake-backed fixtures.
	f.fenceBudget = 5 * time.Minute
	h.f = f
	h.rec = rec
	h.authorize(t)
	return h
}

func writeRecoveryFiles(
	t *testing.T, dir, templateRaw string, files map[string]string,
) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	all := map[string]string{"template.yaml": templateRaw}
	for n, content := range files {
		all[n] = content
	}
	for n, content := range all {
		if err := os.WriteFile(filepath.Join(dir, n), []byte(content),
			0o644); err != nil {
			t.Fatalf("write %s: %v", n, err)
		}
	}
}

// authorize installs the production startup authorization handoff: the
// current on-disk fingerprint/identity set for the app plus every extra
// authorized app plus the fixture's fence apps (always part of the cluster
// authorization).
func (h *recoveryHarness) authorize(t *testing.T) {
	t.Helper()
	fp, tid := fingerprintOfTemplate(t, h.root, h.name, h.tmpl)
	h.authorizePrimary(t, fp, tid)
}

// authorizePrimary is authorize with a PRE-COMPUTED primary fingerprint and
// template identity — applyRevision stages those values before touching the
// live tree so the watcher-visible write→authorization window is sub-
// millisecond (a reconcile landing in a wider window would see new bytes
// under the old authorization and report local drift).
func (h *recoveryHarness) authorizePrimary(
	t *testing.T, fp, tid string,
) {
	t.Helper()
	fps := map[string]string{h.name: fp}
	ids := map[string]string{h.name: tid}
	for k, v := range h.extraFP {
		fps[k] = v
	}
	for k, v := range h.extraID {
		ids[k] = v
	}
	for _, fenceName := range []string{probeName, markerName} {
		fps[fenceName] = fenceFingerprint(t, h.root, fenceName)
		ids[fenceName] = fenceIdentity(t, h.root, fenceName)
	}
	h.f.r.SetDeploymentAuthorizationWithInvalid(h.gen, fps, ids, nil, nil, nil)
}

// addAuthorizedApp registers an extra app directory (written by the caller)
// in every subsequent authorization.
func (h *recoveryHarness) addAuthorizedApp(
	t *testing.T, otherName, templateRaw string,
) {
	t.Helper()
	fp, tid := fingerprintOfTemplate(t, h.root, otherName, templateRaw)
	h.extraFP[otherName] = fp
	h.extraID[otherName] = tid
	if _, err := h.st.RecordDiscovered(context.Background(), app.App{
		Name: otherName, Dir: filepath.Join(h.root, otherName),
		Template: mustParse(templateRaw),
	}); err != nil {
		t.Fatalf("record discovered %s: %v", otherName, err)
	}
	h.authorize(t)
}

// applyRevision writes the given template/files as the next shared revision:
// publish the new desired row (the generation advance, asserted), then hand
// the materialized authorization to the reconciler — the production
// generation handoff, driven directly because the fixture cannot fetch over
// Git (pinned separately by deployment_isolation_integration_test.go).
func (h *recoveryHarness) applyRevision(
	t *testing.T, templateRaw string, files map[string]string,
) {
	t.Helper()
	// Stage the revision's identity in a copy of the app directory FIRST:
	// publish → live write → authorization, so the only watcher-visible
	// window (live write to in-memory authorization) is sub-millisecond while
	// the database round trips happen with no filesystem event pending.
	fp, tid := stagedFingerprint(t, h.dir, h.name, templateRaw, files)
	h.gen++
	commit := revisionCommit(h.gen)
	publishDesiredForTest(t, h.st, commit)
	desired, found, err := h.st.ReadDeploymentDesired(context.Background())
	if err != nil || !found || desired.Generation != h.gen ||
		desired.Commit != commit {
		t.Fatalf("desired after revision = (%+v, %v, %v), want generation "+
			"%d commit %s", desired, found, err, h.gen, commit)
	}
	writeRecoveryFiles(t, h.dir, templateRaw, files)
	h.tmpl = templateRaw
	h.authorizePrimary(t, fp, tid)
}

// stagedFingerprint computes the post-revision (fingerprint, template
// identity) from a temp COPY of the app directory with the revision's files
// applied — the exact values the live tree will hash to, without touching it.
func stagedFingerprint(
	t *testing.T, srcDir, name, templateRaw string, files map[string]string,
) (string, string) {
	t.Helper()
	stageRoot := t.TempDir()
	stageDir := filepath.Join(stageRoot, name)
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		t.Fatalf("mkdir stage: %v", err)
	}
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		t.Fatalf("read app dir for staging: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(srcDir, entry.Name()))
		if err != nil {
			t.Fatalf("stage read %s: %v", entry.Name(), err)
		}
		if err := os.WriteFile(filepath.Join(stageDir, entry.Name()), data,
			0o644); err != nil {
			t.Fatalf("stage write %s: %v", entry.Name(), err)
		}
	}
	all := map[string]string{"template.yaml": templateRaw}
	for n, content := range files {
		all[n] = content
	}
	for n, content := range all {
		if err := os.WriteFile(filepath.Join(stageDir, n), []byte(content),
			0o644); err != nil {
			t.Fatalf("stage write %s: %v", n, err)
		}
	}
	return fingerprintOfTemplate(t, stageRoot, name, templateRaw)
}

// revisionCommit renders a deterministic 40-hex commit per generation
// (generation 1 uses deploymentCommitA at startup).
func revisionCommit(gen int64) string {
	letters := "cdefghijklmnop"
	return strings.Repeat(string(letters[int(gen-2)%len(letters)]), 40)
}

// reconcileOnce drives exactly one fenced reconcile of the app.
func (h *recoveryHarness) reconcileOnce(t *testing.T) {
	t.Helper()
	h.f.enqueueFence(t, h.name)
}

// driveUntil reconciles the app repeatedly until pred holds or the budget
// elapses (bounded polling over observable state; no fixed sleeps).
func (h *recoveryHarness) driveUntil(
	t *testing.T, budget time.Duration, what string, pred func() bool,
) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for {
		h.f.enqueueFence(t, h.name)
		if pred() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out driving %s; progress=%+v markers=%+v "+
				"containers=%+v", what, h.progress(), h.markers(),
				h.containersNoFatal())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// progress returns the recorded deployment-progress events for the app.
func (h *recoveryHarness) progress() []deploymentEvent {
	var out []deploymentEvent
	for _, ev := range h.rec.progressEvents() {
		if ev.name == h.name {
			out = append(out, ev)
		}
	}
	return out
}

// hasProgress reports whether a phase was recorded for the app.
func (h *recoveryHarness) hasProgress(phase string) bool {
	return containsEvent(h.progress(), deploymentEvent{
		name: h.name, phase: phase,
	})
}

// lastPhase returns the most recent recorded phase ("" if none).
func (h *recoveryHarness) lastPhase() string {
	events := h.progress()
	if len(events) == 0 {
		return ""
	}
	return events[len(events)-1].phase
}

// drift returns the recorded drift events for the app.
func (h *recoveryHarness) drift() []deploymentEvent {
	var out []deploymentEvent
	for _, ev := range h.rec.driftEvents() {
		if ev.name == h.name {
			out = append(out, ev)
		}
	}
	return out
}

// containers lists this app's service containers on the daemon.
func (h *recoveryHarness) containers(t *testing.T) []runtime.ServiceContainer {
	t.Helper()
	list, err := h.m.ServiceContainerList(context.Background())
	if err != nil {
		t.Fatalf("list service containers: %v", err)
	}
	return filterAppContainers(list, h.name)
}

// containersNoFatal lists without failing the test (failure-message paths).
func (h *recoveryHarness) containersNoFatal() []runtime.ServiceContainer {
	list, err := h.m.ServiceContainerList(context.Background())
	if err != nil {
		return nil
	}
	return filterAppContainers(list, h.name)
}

func filterAppContainers(
	list []runtime.ServiceContainer, name string,
) []runtime.ServiceContainer {
	var out []runtime.ServiceContainer
	for _, ctr := range list {
		if ctr.App == name {
			out = append(out, ctr)
		}
	}
	return out
}

// markerOfKind returns this app's convergence state of the given kind (Kind
// "" is the committed/candidate family).
func (h *recoveryHarness) markerOfKind(
	kind string,
) (runtime.ServiceConvergenceState, bool) {
	states, err := h.m.ListServiceConvergenceStates(context.Background())
	if err != nil {
		return runtime.ServiceConvergenceState{}, false
	}
	for _, state := range states {
		if state.App == h.name && state.Kind == kind {
			return state, true
		}
	}
	return runtime.ServiceConvergenceState{}, false
}

// markers returns this app's Docker-owned convergence states (nil on a
// daemon error; failure paths only).
func (h *recoveryHarness) markers() []runtime.ServiceConvergenceState {
	states, err := h.m.ListServiceConvergenceStates(context.Background())
	if err != nil {
		return nil
	}
	var out []runtime.ServiceConvergenceState
	for _, state := range states {
		if state.App == h.name {
			out = append(out, state)
		}
	}
	return out
}

// committedMarker returns the committed/candidate (Kind "") marker or the
// zero value when none exists yet.
func (h *recoveryHarness) committedMarker() runtime.ServiceConvergenceState {
	marker, _ := h.markerOfKind("")
	return marker
}

// image returns the registry's current image for the app ("" when unknown).
func (h *recoveryHarness) image() string {
	if pf := h.f.reg.GetByName(h.name); pf != nil && pf.Prepared() != nil {
		return pf.Prepared().Image
	}
	return ""
}

// findContainer returns the app's container with the given id.
func (h *recoveryHarness) findContainer(
	id string,
) (runtime.ServiceContainer, bool) {
	for _, ctr := range h.containersNoFatal() {
		if ctr.ID == id {
			return ctr, true
		}
	}
	return runtime.ServiceContainer{}, false
}

// recoveryFingerprint returns the app's current content fingerprint.
func (h *recoveryHarness) fingerprint(t *testing.T) string {
	t.Helper()
	fp, _ := fingerprintOfTemplate(t, h.root, h.name, h.tmpl)
	return fp
}

// probeLabel returns the effective probe label of the app's current template.
func (h *recoveryHarness) probeLabel() string {
	return runtime.ServiceHealthcheckLabel(
		mustParse(h.tmpl).Services[0].Healthcheck)
}

// writeOtherApp writes an unrelated plain-function app directory under root.
func writeOtherApp(t *testing.T, root, name string) string {
	t.Helper()
	templateRaw := "runtime: nodejs24.x\nevents:\n  - handler: index.hi\n" +
		"    pattern:\n      event_name: [INSERT]\n"
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir other app: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"),
		[]byte(templateRaw), 0o644); err != nil {
		t.Fatalf("write other template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"),
		[]byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("write other index: %v", err)
	}
	return templateRaw
}

// driveOtherUntil reconciles another app of the fixture until pred holds.
func (h *recoveryHarness) driveOtherUntil(
	t *testing.T, otherName string, budget time.Duration, what string,
	pred func() bool,
) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for {
		h.f.enqueueFence(t, otherName)
		if pred() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out driving %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// hasFailureWindow reports whether the committed/candidate family currently
// carries attempt >= 1 with a future hard retry window (a durable failure
// recorded through a real pass).
func (h *recoveryHarness) hasFailureWindow() bool {
	marker := h.committedMarker()
	return marker.CandidateAttempt >= 1 &&
		marker.RetryNotBefore.After(time.Now())
}

// TestCorrectiveHeadersFixRecoversDefectiveApp is 4.2's headers half: a
// defective probe (wrong Host) never commits and never activates; a
// HEADERS-ONLY corrective fix keeps the content fingerprint (skip path, no
// rebuild), supersedes the pending request as desired state, retires the
// obsolete candidate, converges the corrected candidate to a durable commit,
// and takes deployment progress to active.
func TestCorrectiveHeadersFixRecoversDefectiveApp(t *testing.T) {
	defective := recoveryTemplate(recovWrongHost, "")
	name := testutil.UniqueName(t, "recov-hdr")
	h := newRecoveryHarness(t, name, defective,
		map[string]string{"service.js": recoveryService(recovOkHost)})
	h.f.start(t)

	// given the defective probe: a durable failure window, an uncommitted
	// candidate, and deployment progress that never reaches active
	h.driveUntil(t, 90*time.Second, "the defective probe's failure window",
		h.hasFailureWindow)
	if h.hasProgress(state.DeploymentAppActive) {
		t.Fatalf("progress = %+v, want no active report for the defective app",
			h.progress())
	}
	if last := h.lastPhase(); last != state.DeploymentAppActivating {
		t.Fatalf("last progress phase = %q, want %q (service convergence "+
			"pending)", last, state.DeploymentAppActivating)
	}
	if got := len(h.containers(t)); got != 1 {
		t.Fatalf("containers = %d, want exactly the uncommitted candidate", got)
	}
	if marker := h.committedMarker(); marker.CommittedContainerID != "" {
		t.Fatalf("marker = %+v, want NOTHING committed while defective", marker)
	}
	oldCandidate := h.containers(t)[0].ID
	imageBefore := h.image()
	if imageBefore == "" {
		t.Fatal("the initial build produced no image")
	}
	fpBefore := h.fingerprint(t)

	// when the operator corrects ONLY the healthcheck headers
	fixed := recoveryTemplate(recovOkHost, "")
	h.applyRevision(t, fixed, nil)
	if fpAfter := h.fingerprint(t); fpAfter != fpBefore {
		t.Fatalf("fingerprint = %q, want the UNCHANGED %q (a headers-only "+
			"edit must not rebuild)", fpAfter, fpBefore)
	}
	h.driveUntil(t, 90*time.Second, "the corrected candidate to commit and "+
		"activate", func() bool {
		return h.hasProgress(state.DeploymentAppActive) &&
			h.committedMarker().CommittedContainerID != ""
	})

	// then the corrected config became authoritative WITHOUT a rebuild
	if h.image() != imageBefore {
		t.Fatalf("image = %q, want the unchanged %q (a headers-only fix must "+
			"take the skip path)", h.image(), imageBefore)
	}

	// and the obsolete candidate was cleaned: exactly one container remains,
	// it carries the corrected probe identity, and the marker names it
	containers := h.containers(t)
	if len(containers) != 1 {
		t.Fatalf("containers = %+v, want exactly the corrected candidate",
			containers)
	}
	corrected := containers[0]
	if corrected.ID == oldCandidate {
		t.Fatalf("candidate %q was not replaced by the corrective commit",
			oldCandidate)
	}
	if want := h.probeLabel(); corrected.Healthcheck != want {
		t.Fatalf("candidate probe label = %q, want the corrected %q",
			corrected.Healthcheck, want)
	}
	if marker := h.committedMarker(); marker.CommittedContainerID != corrected.ID {
		t.Fatalf("marker = %+v, want the corrected candidate %q committed",
			marker, corrected.ID)
	}

	// and the deployment progress reached active with no drift report
	if last := h.lastPhase(); last != state.DeploymentAppActive {
		t.Fatalf("last progress phase = %q, want %q", last,
			state.DeploymentAppActive)
	}
	if drifts := h.drift(); len(drifts) != 0 {
		t.Fatalf("drift reports = %+v, want none (the revision's own "+
			"authorization covers the corrected bytes)", drifts)
	}
	// NOTE on the apps status row: a headers-only FIRST deployment revised
	// before its first success ever landed is deliberately fenced at
	// RecordReconcileSuccess (row.SourceGeneration vs the live desired
	// generation, state.go's publication fence), so the row may keep
	// reporting "reconciling" while deployment progress — the contract these
	// scenarios assert — reports active and the registry serves the
	// corrected generation. The row catches up at the next preparation at the
	// current generation (the rebuild-path test proves that landing).
}

// TestCorrectiveSourceFixRebuildsAndRecoversApp is 4.2's source half: a
// defective SERVICE SOURCE (always 500) is recovered by a source-content
// fix — the fingerprint changes, the app takes the REBUILD path to a new
// image, the corrected candidate commits, and deployment progress reaches
// active.
func TestCorrectiveSourceFixRebuildsAndRecoversApp(t *testing.T) {
	defective := recoveryTemplate(recovOkHost, "")
	name := testutil.UniqueName(t, "recov-src")
	h := newRecoveryHarness(t, name, defective,
		map[string]string{"service.js": recoveryService("")})
	h.f.start(t)

	// given the always-failing source: a durable window and no active report
	h.driveUntil(t, 90*time.Second, "the defective source's failure window",
		h.hasFailureWindow)
	if h.hasProgress(state.DeploymentAppActive) {
		t.Fatalf("progress = %+v, want no active report while defective",
			h.progress())
	}
	imageBefore := h.image()
	oldCandidate := h.containers(t)[0].ID

	// when the operator fixes the SOURCE content
	h.applyRevision(t, defective,
		map[string]string{"service.js": recoveryService(recovOkHost)})
	h.driveUntil(t, 90*time.Second, "the rebuilt app to commit and activate",
		func() bool {
			return h.hasProgress(state.DeploymentAppActive) &&
				h.committedMarker().CommittedContainerID != ""
		})

	// then the fix took the REBUILD path: a new image, a fresh candidate, a
	// durable commit naming it, and active progress
	if h.image() == "" || h.image() == imageBefore {
		t.Fatalf("image = %q, want a NEW image (a source fix must rebuild)",
			h.image())
	}
	containers := h.containers(t)
	if len(containers) != 1 {
		t.Fatalf("containers = %+v, want exactly the corrected candidate",
			containers)
	}
	if containers[0].ID == oldCandidate {
		t.Fatalf("candidate %q was not replaced", oldCandidate)
	}
	if marker := h.committedMarker(); marker.CommittedContainerID != containers[0].ID {
		t.Fatalf("marker = %+v, want the fresh candidate committed", marker)
	}
	if last := h.lastPhase(); last != state.DeploymentAppActive {
		t.Fatalf("last progress phase = %q, want %q", last,
			state.DeploymentAppActive)
	}
	if detail, ok := h.st.GetApp(h.name); !ok ||
		detail.Status != state.StatusReady {
		t.Fatalf("state row = (%+v, %v), want ready", detail, ok)
	}
}

// TestRapidSuccessiveRevisionsLatestWinsWhilePending is 4.5: rapid
// successive desired generations A→B→C→D while the app is pending — each
// revision supersedes immediately (an OLD deadline never gates a newer
// desired generation), candidates stay bounded (never one per generation),
// the shared generation advances per revision, and the FINAL healthy
// generation converges and commits.
func TestRapidSuccessiveRevisionsLatestWinsWhilePending(t *testing.T) {
	revA := recoveryTemplateSlow(recovWrongHost)
	name := testutil.UniqueName(t, "recov-rapid")
	h := newRecoveryHarness(t, name, revA,
		map[string]string{"service.js": recoveryService(recovOkHost)})
	h.f.start(t)

	// given revision A pending with a durable hard retry window
	h.driveUntil(t, 90*time.Second, "revision A's failure window",
		h.hasFailureWindow)
	window := h.committedMarker().RetryNotBefore
	if !window.After(time.Now()) {
		t.Fatalf("RetryNotBefore = %v, want a future hard window", window)
	}
	if h.hasProgress(state.DeploymentAppActive) {
		t.Fatal("revision A must not be active")
	}
	generationBefore := h.gen

	// when revisions B and C land rapidly while A's window still runs: each
	// supersedes the pending request at once — the old window is not
	// authoritative — and each pass stays bounded
	for i, host := range []string{"b.internal", "c.internal"} {
		rev := recoveryTemplate(host, "")
		h.applyRevision(t, rev, nil)
		if want := generationBefore + int64(i) + 1; h.gen != want {
			t.Fatalf("generation = %d, want %d (every revision advances the "+
				"shared generation)", h.gen, want)
		}
		h.reconcileOnce(t)
		if h.hasProgress(state.DeploymentAppActive) {
			t.Fatalf("progress = %+v, want still pending (only the final "+
				"healthy revision may activate)", h.progress())
		}
		containers := h.containers(t)
		if len(containers) < 1 || len(containers) > 2 {
			t.Fatalf("containers after the superseding revision = %+v, want "+
				"bounded at {serving fallback, current candidate}", containers)
		}
		wantLabel := h.probeLabel()
		current := 0
		for _, ctr := range containers {
			if ctr.Healthcheck == wantLabel {
				current++
				if ctr.StartedAt.After(window) {
					t.Fatalf("candidate started at %v — after the OLD window "+
						"%v: an old deadline must not gate a newer desired "+
						"generation", ctr.StartedAt, window)
				}
			}
		}
		if current != 1 {
			t.Fatalf("containers = %+v, want EXACTLY ONE carrying the current "+
				"revision's probe %q", containers, wantLabel)
		}
		if !window.After(time.Now()) {
			t.Fatalf("the fixture's hard window %v elapsed mid-sequence",
				window)
		}
	}

	// and revision D (the healthy fix) converges: it commits, activates, and
	// nothing of A–C accumulates
	h.applyRevision(t, recoveryTemplate(recovOkHost, ""), nil)
	h.driveUntil(t, 90*time.Second, "revision D to commit and activate",
		func() bool {
			return h.hasProgress(state.DeploymentAppActive) &&
				h.committedMarker().CommittedContainerID != ""
		})
	containers := h.containers(t)
	if len(containers) != 1 {
		t.Fatalf("final containers = %+v, want exactly revision D's "+
			"committed candidate (no accumulation across A-D)", containers)
	}
	if containers[0].Healthcheck != h.probeLabel() {
		t.Fatalf("final candidate probe = %q, want the latest %q (latest "+
			"generation wins)", containers[0].Healthcheck, h.probeLabel())
	}
	if marker := h.committedMarker(); marker.CommittedContainerID != containers[0].ID {
		t.Fatalf("marker = %+v, want revision D's candidate committed", marker)
	}
	if want := generationBefore + 3; h.gen != want {
		t.Fatalf("generation = %d, want %d (A + three revisions)", h.gen, want)
	}
	if drifts := h.drift(); len(drifts) != 0 {
		t.Fatalf("drift reports = %+v, want none", drifts)
	}
}

// TestWorkerRestartRecoveryCleansObsoleteAndScopesRetryState is 4.6: a
// committed previous generation keeps serving; a newer (probe-changing)
// revision leaves a current unhealthy candidate with durable retry metadata,
// plus an obsolete leftover candidate planted as an interrupted worker would
// leave it; a FRESH worker (new Reconciler + new ServiceReconciler over the
// same daemon and state — durable markers reload from Docker) cleans the
// obsolete candidate, preserves the retry attempt/window exactly (never
// reset), leaves the unrelated app's progress independent, and the
// still-newer corrective revision becomes authoritative and commits.
func TestWorkerRestartRecoveryCleansObsoleteAndScopesRetryState(t *testing.T) {
	healthy := recoveryTemplate(recovOkHost, "")
	name := testutil.UniqueName(t, "recov-restart")
	otherName := testutil.UniqueName(t, "recov-other")
	h := newRecoveryHarness(t, name, healthy,
		map[string]string{"service.js": recoveryService(recovOkHost)})
	h.f.start(t)

	// given a committed previous generation serving the app
	h.driveUntil(t, 90*time.Second, "the initial healthy commit",
		func() bool {
			return h.hasProgress(state.DeploymentAppActive) &&
				h.committedMarker().CommittedContainerID != ""
		})
	committedID := h.committedMarker().CommittedContainerID

	// and an unrelated app authorized alongside it
	otherTemplate := writeOtherApp(t, h.root, otherName)
	h.addAuthorizedApp(t, otherName, otherTemplate)

	// when a newer probe-changing revision leaves a CURRENT unhealthy
	// candidate with durable retry metadata while the committed generation
	// still serves
	h.applyRevision(t, recoveryTemplate(recovWrongHost, ""), nil)
	h.driveUntil(t, 90*time.Second, "the current candidate's failure window",
		func() bool {
			marker := h.committedMarker()
			return marker.CandidateAttempt >= 1 &&
				marker.RetryNotBefore.After(time.Now()) &&
				marker.CommittedContainerID == committedID
		})
	before := h.committedMarker()
	currentCandidate := ""
	for _, ctr := range h.containers(t) {
		if ctr.ID != committedID {
			currentCandidate = ctr.ID
		}
	}
	if currentCandidate == "" {
		t.Fatal("no current candidate exists before the restart")
	}
	// an obsolete leftover candidate of an even older probe identity — the
	// daemon state an interrupted worker can leave behind
	obsoleteID, err := h.m.StartService(context.Background(), runtime.ServiceSpec{
		App:       name,
		Name:      "web",
		SourceRef: "service.js",
		Port:      3000,
		Image:     h.image(),
		Entry:     mustServiceEntry(t),
		Runtime:   "nodejs24.x",
		Healthcheck: mustParse(
			recoveryTemplate(recovOldHost, "")).Services[0].Healthcheck,
		HealthcheckAttempt: 1,
	}, 0)
	// A wrong-host probe never becomes healthy, so the real StartService
	// returns its bounded pending error WITH the created container id — the
	// container itself is exactly the planted leftover.
	if err != nil && !errors.Is(err, runtime.ErrServicePending) {
		t.Fatalf("plant obsolete candidate: %v", err)
	}
	if obsoleteID == "" {
		t.Fatal("plant obsolete candidate: no container id (pending error " +
			"must carry it)")
	}

	// and the worker restarts: fresh Reconciler + ServiceReconciler over the
	// same daemon and state (every durable marker reloads from Docker)
	h.f.stop(t)
	h.restart(t, healthy)

	// then the fresh worker's first pass preserves the retry state exactly
	// (attempt and window are Docker-owned — never reset) and cleans the
	// obsolete candidate while the committed generation keeps serving
	h.reconcileOnce(t)
	after := h.committedMarker()
	if after.CandidateAttempt != before.CandidateAttempt ||
		!after.RetryNotBefore.Equal(before.RetryNotBefore) {
		t.Fatalf("marker after restart = (attempt %d, window %v), want the "+
			"preserved (attempt %d, window %v) — retry state must not reset "+
			"across a restart", after.CandidateAttempt, after.RetryNotBefore,
			before.CandidateAttempt, before.RetryNotBefore)
	}
	if after.CommittedContainerID != committedID {
		t.Fatalf("committed = %q, want the previous generation %q still "+
			"serving", after.CommittedContainerID, committedID)
	}
	if _, ok := h.findContainer(obsoleteID); ok {
		t.Fatalf("obsolete candidate %q survived the fresh worker's pass "+
			"(markers=%+v)", obsoleteID, h.markers())
	}
	if _, ok := h.findContainer(committedID); !ok {
		t.Fatalf("committed generation %q was lost during recovery",
			committedID)
	}
	if _, ok := h.findContainer(currentCandidate); !ok {
		t.Fatalf("current candidate %q was lost inside its retry window",
			currentCandidate)
	}

	// and the unrelated app progresses independently to ready while the
	// defective app is still pending
	h.driveOtherUntil(t, otherName, 90*time.Second, "the unrelated app",
		func() bool {
			detail, ok := h.st.GetApp(otherName)
			return ok && detail.Status == state.StatusReady
		})
	for _, ev := range h.progress() {
		if ev.phase == state.DeploymentAppActive {
			t.Fatalf("the defective app reported active during recovery: %+v",
				ev)
		}
	}

	// and the still-newer corrective revision becomes authoritative: it
	// supersedes the old window, commits the current config, and activates
	h.applyRevision(t, healthy, nil)
	// The corrective identity round-trips to phase 1's probe, so the still-
	// serving committed replica may legitimately re-commit under the SAME
	// generation (the serving-generation contract: start-before-stop kept it
	// healthy throughout) — the observable recovery is: exactly one
	// container, the corrective probe label, marker naming it, running.
	h.driveUntil(t, 90*time.Second, "the corrective revision to commit",
		func() bool {
			marker := h.committedMarker()
			ctrs := h.containersNoFatal()
			return marker.CommittedContainerID != "" && len(ctrs) == 1 &&
				ctrs[0].ID == marker.CommittedContainerID &&
				ctrs[0].Healthcheck == h.probeLabel()
		})
	containers := h.containers(t)
	if len(containers) != 1 {
		t.Fatalf("final containers = %+v, want exactly the corrected "+
			"committed candidate (obsolete and superseded candidates cleaned)",
			containers)
	}
	if containers[0].Healthcheck != h.probeLabel() {
		t.Fatalf("final probe = %q, want the corrective revision's %q",
			containers[0].Healthcheck, h.probeLabel())
	}
	h.driveUntil(t, 90*time.Second, "active progress after the repair",
		func() bool { return h.hasProgress(state.DeploymentAppActive) })
	if last := h.lastPhase(); last != state.DeploymentAppActive {
		t.Fatalf("last phase = %q, want %q", last, state.DeploymentAppActive)
	}
	// the unrelated app's authorization survived every revision handoff
	if drifts := h.drift(); len(drifts) != 0 {
		t.Fatalf("drift reports = %+v, want none", drifts)
	}
}

// TestPersistentPreparationFailureRecoversUnderCorrectedState is 4.7: a
// secret binding with no provider fails service preparation BEFORE any
// candidate exists — the admitted attempt and its bounded retry window are
// durable Docker-owned state, repeated passes inside the window never reset
// or duplicate the admission, no container is ever started, deployment
// status never claims active, an unrelated app progresses independently, and
// a corrected (secret-free) revision supersedes the failure: the preparation
// marker is cleaned up (resource cleanup), a candidate converges and commits,
// and the app reaches active.
func TestPersistentPreparationFailureRecoversUnderCorrectedState(t *testing.T) {
	defective := recoveryTemplate(recovOkHost,
		"secrets:\n  svc_secret: missing-secret-ref\n")
	name := testutil.UniqueName(t, "recov-prep")
	otherName := testutil.UniqueName(t, "recov-prep-other")
	h := newRecoveryHarness(t, name, defective,
		map[string]string{"service.js": recoveryService(recovOkHost)})
	h.f.start(t)

	// given a persistent preparation failure: an admitted attempt with a
	// bounded durable window, NO candidate container, and progress that never
	// claims active
	h.driveUntil(t, 90*time.Second, "the preparation failure's durable window",
		func() bool {
			prep, ok := h.markerOfKind(runtime.ServiceStateKindPreparation)
			return ok && prep.CandidateAttempt >= 1 &&
				prep.RetryNotBefore.After(time.Now())
		})
	if got := len(h.containers(t)); got != 0 {
		t.Fatalf("containers = %d, want 0 (preparation fails before any "+
			"candidate exists)", got)
	}
	if h.hasProgress(state.DeploymentAppActive) {
		t.Fatalf("progress = %+v, want no active report during the "+
			"preparation failure", h.progress())
	}
	if last := h.lastPhase(); last != state.DeploymentAppActivating {
		t.Fatalf("last progress phase = %q, want %q", last,
			state.DeploymentAppActivating)
	}

	// retry ownership: repeated passes inside the window neither reset the
	// attempt nor move the recorded window
	before, ok := h.markerOfKind(runtime.ServiceStateKindPreparation)
	if !ok {
		t.Fatal("preparation marker vanished")
	}
	for i := 0; i < 3; i++ {
		h.reconcileOnce(t)
	}
	after, ok := h.markerOfKind(runtime.ServiceStateKindPreparation)
	if !ok || after.CandidateAttempt != before.CandidateAttempt ||
		!after.RetryNotBefore.Equal(before.RetryNotBefore) {
		t.Fatalf("preparation marker after repeat passes = (%+v, %v), want "+
			"the UNCHANGED admission (attempt %d, window %v)", after, ok,
			before.CandidateAttempt, before.RetryNotBefore)
	}
	if got := len(h.containers(t)); got != 0 {
		t.Fatalf("containers after repeat passes = %d, want 0 (no admission "+
			"inside the window starts a candidate)", got)
	}

	// and an unrelated app progresses independently during the failure
	otherTemplate := writeOtherApp(t, h.root, otherName)
	h.addAuthorizedApp(t, otherName, otherTemplate)
	h.driveOtherUntil(t, otherName, 90*time.Second, "the unrelated app",
		func() bool {
			detail, ok := h.st.GetApp(otherName)
			return ok && detail.Status == state.StatusReady
		})
	if h.hasProgress(state.DeploymentAppActive) {
		t.Fatal("the defective app reported active while broken")
	}

	// when the corrected (secret-free) state supersedes the failure as a NEW
	// desired generation, the old preparation window is not authoritative
	h.applyRevision(t, recoveryTemplate(recovOkHost, ""), nil)
	h.driveUntil(t, 90*time.Second, "the corrected state to commit and activate",
		func() bool {
			_, prepStillThere := h.markerOfKind(runtime.ServiceStateKindPreparation)
			return !prepStillThere &&
				h.committedMarker().CommittedContainerID != "" &&
				h.hasProgress(state.DeploymentAppActive)
		})

	// then: resource cleanup (the preparation admission is pruned), a
	// converged committed candidate, and correct deployment status
	if prep, ok := h.markerOfKind(runtime.ServiceStateKindPreparation); ok {
		t.Fatalf("preparation marker %+v survived the successful recovery "+
			"(it must be pruned once preparation succeeds)", prep)
	}
	containers := h.containers(t)
	if len(containers) != 1 {
		t.Fatalf("containers = %+v, want exactly the converged candidate",
			containers)
	}
	if marker := h.committedMarker(); marker.CommittedContainerID != containers[0].ID {
		t.Fatalf("marker = %+v, want the converged candidate committed", marker)
	}
	if last := h.lastPhase(); last != state.DeploymentAppActive {
		t.Fatalf("last progress phase = %q, want %q", last,
			state.DeploymentAppActive)
	}
	if drifts := h.drift(); len(drifts) != 0 {
		t.Fatalf("drift reports = %+v, want none", drifts)
	}
}

// restart rebuilds the fixture as a fresh worker: fresh Reconciler and fresh
// ServiceReconciler (all in-process state gone; durable markers reload from
// Docker-owned volumes), the same daemon, state database, and app tree.
func (h *recoveryHarness) restart(t *testing.T, templateRaw string) {
	t.Helper()
	h.tmpl = templateRaw
	logs := &testutil.SyncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	svcCtrl := reconciler.NewServiceReconciler(h.m, nil, logger,
		testReconcileTimeout)
	token, err := h.st.RecordDiscovered(context.Background(), app.App{
		Name: h.name, Dir: h.dir, Template: mustParse(templateRaw),
	})
	if err != nil {
		t.Fatalf("record discovered on restart: %v", err)
	}
	var rec *deploymentRecorder
	f := newBareFixtureLogged(t, h.st, h.root, dockerManagerAdapter{h.m}, nil,
		func(cfg *reconciler.Config, _ *state.State) {
			cfg.Debounce = 20 * time.Millisecond
			rec = newDeploymentRecorder(cfg)
			cfg.UpdateServicesWithStatus = func(
				fnName string, tmpl *app.Template, image string,
				onStart func(), onComplete func(error),
			) {
				onStart()
				res := svcCtrl.ApplyResult(context.Background(), fnName, tmpl,
					image, nil, nil)
				if !res.Pending() {
					onComplete(res.Err)
				}
			}
		}, logger)
	f.r.SeedFencingToken(h.name, token)
	f.fenceBudget = 5 * time.Minute
	h.f = f
	h.svc = svcCtrl
	h.rec = rec
	h.authorize(t)
	f.start(t)
}

// mustServiceEntry resolves the runtime entrypoint command for the planted
// obsolete candidate.
func mustServiceEntry(t *testing.T) []string {
	t.Helper()
	entry, err := runtime.ServiceEntry("nodejs24.x", "service.js")
	if err != nil {
		t.Fatalf("service entry: %v", err)
	}
	return entry
}
