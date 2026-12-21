//go:build integration

// Shared fixtures for the black-box reconciler integration suite. Every test
// drives reconciles through the exported lifecycle (Start/Enqueue/PrepareWatch)
// against real state-database rows, and uses deterministic barriers only:
//
//   - write barriers: the reconcile outcome the test asserts is itself the
//     persisted transition (state row, registry swap, hook event, log record,
//     service container count), awaited with testutil.WaitFor or a channel.
//   - the probe fence, for outcomes with no observable write of their own:
//     fence() first edits a marker app and waits for that edit's reconcile to
//     reach the fingerprint seam — fsnotify delivers events on one channel in
//     order, so every earlier event (including the target mutation's) has been
//     processed — then enqueues the target and a probe app. The pump is serial
//     and both debounce deadlines are armed after that point with the target
//     first, so the probe's fingerprint call proves the target's reconcile
//     fully completed.
//
// The marker and probe apps are excluded from builder call counts, so exact
// prepare/selection/publish counts stay pinned to the app under test. The
// private seams (reconcileApp, reconcileAll, the local fencing-token map, the
// watch map, the in-memory applied state) stay with the package-local tests in
// internal/reconciler.
package reconciler_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/source"
	"relay/internal/state"
	"relay/internal/testutil"
)

const template = "runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n      event_name: [INSERT]\n"

const servicesTemplate = "runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n      event_name: [INSERT]\nservices:\n  - name: service\n    entrypoint: service.js\n    port: 3000\n"

const (
	invalidTemplateA = "runtime: python9.9\n"
	invalidTemplateB = "events: [unclosed\n"
)

const (
	// probeName enqueues after the target: reaching its fingerprint seam proves
	// the serial pump finished the target's reconcile.
	probeName = "zzz-probe"
	// markerName is edited by fence() so its (ordered) filesystem event proves
	// every earlier event has been processed before the explicit enqueues.
	markerName = "zzz-marker"
)

// markerFenceSource is the exact content fence() rewrites into the marker on
// every fence; the marker is seeded with it so each rewrite is a no-op change.
const markerFenceSource = "export function hi(e, context){ /* fence */ }\n"

// isFenceApp reports whether name belongs to the fence apparatus; builder call
// counts exclude these apps so exact-count assertions stay scoped to the app
// under test.
func isFenceApp(name string) bool {
	return name == probeName || name == markerName
}

func mustParse(s string) *app.Template {
	t, err := app.ParseTemplate([]byte(s))
	if err != nil {
		panic(err)
	}
	return t
}

// skipWithoutPosixPermissions guards tests that inject an operational
// filesystem failure with permissions: they only define behavior where read
// permission is actually enforced (a non-root unix user).
func skipWithoutPosixPermissions(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("running as uid 0: read permission is not enforced")
	}
}

func writeFnDir(t *testing.T, root, name string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(template), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"), []byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	return dir
}

// writeServicesDir writes an app directory whose template declares a service.
func writeServicesDir(t *testing.T, root, name string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(servicesTemplate), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"), []byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "service.js"), []byte("setInterval(() => {}, 1<<30);\n"), 0o644); err != nil {
		t.Fatalf("write service: %v", err)
	}
	return dir
}

// writeStageDir creates a git staging directory (app.StagingPrefix) directly
// under root with a valid template, mirroring what internal/git/materialize.go
// briefly does via os.MkdirTemp(dst, ".sync-*") while copying an app in.
func writeStageDir(t *testing.T, root, name string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir stage %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(template), 0o644); err != nil {
		t.Fatalf("write stage template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"), []byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("write stage index: %v", err)
	}
	return dir
}

func writeTemplateDirFor(t *testing.T, root, name, tmpl string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(tmpl), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"), []byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	return dir
}

func templateWithEvents(body string) string {
	return "runtime: nodejs24.x\nevents:\n" + body
}

// writeFileBytes writes content under dir/name with the usual mode.
func writeFileBytes(dir, name, content string) error {
	return os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644)
}

func initialFn(name, dir string) *runner.PreparedApp {
	tmpl := mustParse(template)
	return runner.NewPrepared(
		app.App{Name: name, Dir: dir, Template: tmpl},
		&runtime.Prepared{Name: name, Image: "img-" + name},
		&fakeBuilder{},
	)
}

// fakeBuilder records Prepare calls per app and can be configured to fail,
// without touching Docker or Redis. Fence apps are excluded from the counts.
type fakeBuilder struct {
	mu      sync.Mutex
	prepCnt map[string]int
	total   int
	fail    bool
}

func (f *fakeBuilder) Prepare(ctx context.Context, fn app.App) (*runtime.Prepared, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !isFenceApp(fn.Name) {
		f.total++
		if f.prepCnt == nil {
			f.prepCnt = map[string]int{}
		}
		f.prepCnt[fn.Name]++
	}
	if f.fail {
		return nil, errBoom
	}
	return &runtime.Prepared{Name: fn.Name, Image: "img-" + fn.Name}, nil
}

func (f *fakeBuilder) Execute(ctx context.Context, prepared *runtime.Prepared, handler string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	return runtime.ExecutionResult{}, nil
}

func (f *fakeBuilder) prepares() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.total
}

func (f *fakeBuilder) preparesOf(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.prepCnt[name]
}

func (f *fakeBuilder) setFail(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = v
}

// fixedImageBuilder always returns the same image reference.
type fixedImageBuilder struct{ image string }

func (b *fixedImageBuilder) Prepare(_ context.Context, fn app.App) (*runtime.Prepared, error) {
	return &runtime.Prepared{Name: fn.Name, Image: b.image}, nil
}

func (b *fixedImageBuilder) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	return runtime.ExecutionResult{}, nil
}

var errBoom = boomError{}

type boomError struct{}

func (boomError) Error() string { return "boom" }

// recordSuccess gives name a usable persisted generation and returns the
// fencing token, mirroring the state writes production performs after a real
// success. A test that then drives the reconciler through a
// fencing-token-guarded callback seeds this token with Reconciler.SeedFencingToken
// so the local fence matches the persisted row.
func recordSuccess(
	t *testing.T,
	st *state.State,
	name, image, fingerprint string,
	preparedAt time.Time,
	fn app.App,
) state.FencingToken {
	t.Helper()
	fencingToken, err := st.RecordDiscoveredWithFingerprint(context.Background(), fn, fingerprint)
	if err != nil {
		t.Fatalf("RecordDiscoveredWithFingerprint(%q): %v", name, err)
	}
	if fencingToken <= 0 {
		t.Fatalf("RecordDiscoveredWithFingerprint(%q) returned fencing token %d, want positive",
			name, fencingToken)
	}
	landed, err := st.RecordReconcileSuccess(context.Background(), name, image, fingerprint, preparedAt, fn, fencingToken)
	if err != nil {
		t.Fatalf("RecordReconcileSuccess(%q): %v", name, err)
	}
	if !landed {
		t.Fatalf("RecordReconcileSuccess(%q) did not persist with fencing token %d",
			name, fencingToken)
	}
	return fencingToken
}

// fixtureDebounce is the per-app debounce every fixture starts from; a cfgHook
// may override it, and the fence's ordering margin follows the EFFECTIVE value
// reconciler.New ends up configuring.
const fixtureDebounce = 10 * time.Millisecond

// fixture is one reconciler over a real state database with the marker/probe
// fence apps. All reconciles run through Start/Enqueue.
type fixture struct {
	root        string
	st          *state.State
	reg         *runner.Registry
	r           *reconciler.Reconciler
	log         *testutil.SyncBuffer
	markerCalls atomic.Int64
	probeCalls  atomic.Int64
	// fenceBudget bounds every fixture wait (marker edit, probe fence, and the
	// cancellation join); Docker-backed builders raise it to cover image pulls
	// and builds.
	fenceBudget time.Duration
	// debounce is the effective per-app debounce after cfgHook, mirroring the
	// value reconciler.New actually configures.
	debounce  time.Duration
	cancel    context.CancelFunc
	startDone chan struct{}
	startErr  error
}

// newFixture builds the fixture: registry seeded from initial plus the fence
// apps, state rows recorded and fencing tokens seeded exactly as production
// startup wires them, a tiny debounce, an hour interval unless cfgHook
// shortens it, and the fingerprint seam installed as the fence counter (it
// delegates to the real fingerprint function unless cfgHook overrides it —
// tests that override must use their own write barriers, not fence).
func newFixture(
	t *testing.T,
	root string,
	builder reconciler.Builder,
	initial []*runner.PreparedApp,
	cfgHook func(*reconciler.Config, *state.State),
) *fixture {
	t.Helper()
	f := newBareFixture(t, testutil.NewState(t), root, builder, initial, cfgHook)
	for _, pf := range initial {
		fencingToken, err := f.st.RecordDiscovered(context.Background(), pf.App())
		if err != nil {
			t.Fatalf("record initial app %q: %v", pf.App().Name, err)
		}
		f.r.SeedFencingToken(pf.App().Name, fencingToken)
	}
	return f
}

// newBareFixture is newFixture without the startup state recording and fencing
// token seeding: for suites whose state rows are arranged by the test itself
// (cross-worker fixtures sharing one schema). The fence seam is always
// installed unless cfgHook overrides it.
func newBareFixture(
	t *testing.T,
	st *state.State,
	root string,
	builder reconciler.Builder,
	initial []*runner.PreparedApp,
	cfgHook func(*reconciler.Config, *state.State),
) *fixture {
	t.Helper()
	return newBareFixtureLogged(t, st, root, builder, initial, cfgHook, nil)
}

// newBareFixtureLogged is newBareFixture with an explicit reconciler logger
// (nil uses the default text handler over the fixture's capture buffer).
func newBareFixtureLogged(
	t *testing.T,
	st *state.State,
	root string,
	builder reconciler.Builder,
	initial []*runner.PreparedApp,
	cfgHook func(*reconciler.Config, *state.State),
	logger *slog.Logger,
) *fixture {
	t.Helper()
	f := &fixture{root: root, log: &testutil.SyncBuffer{}, st: st, fenceBudget: 5 * time.Second}

	for _, fenceName := range []string{probeName, markerName} {
		fenceDir := writeFnDir(t, root, fenceName)
		if fenceName == markerName {
			// Seed the marker with EXACTLY the bytes fence() rewrites, so every
			// marker reconcile is the unchanged skip path: it still reaches the
			// fingerprint seam (the event-ordering proof) but never builds —
			// which matters for Docker-backed builders and exact build counts.
			if err := os.WriteFile(filepath.Join(fenceDir, "index.js"),
				[]byte(markerFenceSource), 0o644); err != nil {
				t.Fatalf("seed marker source: %v", err)
			}
		}
		initial = append(initial, runner.NewPrepared(
			app.App{Name: fenceName, Dir: fenceDir, Template: mustParse(template)},
			&runtime.Prepared{Name: fenceName, Image: "img-" + fenceName},
			&fakeBuilder{},
		))
	}
	f.reg = &runner.Registry{}
	f.reg.Set(initial)

	cfg := reconciler.Config{
		Root:        root,
		Debounce:    fixtureDebounce,
		Interval:    time.Hour,
		State:       st,
		Fingerprint: f.fenceFingerprint(),
	}
	if cfgHook != nil {
		cfgHook(&cfg, f.st)
	}
	// Mirror reconciler.New's debounce defaulting so the fence margin tracks
	// the debounce the pump actually uses.
	f.debounce = cfg.Debounce
	if f.debounce == 0 {
		f.debounce = reconciler.DefaultDebounce
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(f.log, nil))
	}
	f.r = reconciler.New(cfg, f.reg, builder, logger)
	for _, pf := range initial {
		seedCurrent(f.r, pf.App())
	}
	return f
}

// fenceFingerprint is the fingerprint seam the fence counters ride on: it
// delegates to the real fingerprint function while counting each fence app's
// calls.
func (f *fixture) fenceFingerprint() func(string, *app.Template) (*source.Selection, string, error) {
	return func(dir string, tmpl *app.Template) (*source.Selection, string, error) {
		switch filepath.Base(dir) {
		case probeName:
			f.probeCalls.Add(1)
		case markerName:
			f.markerCalls.Add(1)
		}
		return app.SelectAndFingerprintApp(dir, tmpl)
	}
}

// seedCurrent fingerprints fn as it currently exists on disk and seeds the
// reconciler with that value, mirroring the worker's startup wiring.
func seedCurrent(r *reconciler.Reconciler, fn app.App) {
	fp, _ := app.FingerprintApp(fn.Dir, fn.Template)
	r.Seed(fn, fp)
}

// start runs the reconciler's full lifecycle (watch, pump, ticker) until the
// test ends or stop is called. Call it AFTER all pre-start tree mutations so
// those mutations produce no filesystem events; later mutations coalesce with
// the explicit Enqueue through the debounce.
func (f *fixture) start(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f.startCtx(t, ctx, cancel)
}

// startCtx is start with a caller-owned context (and its cancel), for tests
// that must cancel the lifecycle themselves before asserting. The watch is
// installed synchronously on the caller's goroutine first — exactly the
// production PrepareWatch-then-Start wiring — so mutations immediately after
// start() are already observable.
func (f *fixture) startCtx(t *testing.T, ctx context.Context, cancel context.CancelFunc) {
	t.Helper()
	if f.startDone != nil {
		t.Fatal("fixture already started")
	}
	if err := f.r.PrepareWatch(ctx); err != nil {
		t.Fatalf("prepare watch: %v", err)
	}
	f.cancel = cancel
	f.startDone = make(chan struct{})
	done := f.startDone
	r := f.r
	go func() {
		defer close(done)
		f.startErr = r.Start(ctx)
	}()
	t.Cleanup(func() { f.stop(t) })
}

// stop cancels the lifecycle and joins Start, which is the production barrier
// that no reconcile is in flight. The join is bounded by the fixture's own
// fence budget: a Docker-backed fixture can legitimately have an image pull or
// build in flight, which the default 5s would report as a stop failure. It is
// safe to call after the caller already cancelled the context.
func (f *fixture) stop(t *testing.T) {
	t.Helper()
	if f.startDone == nil {
		return
	}
	f.cancel()
	select {
	case <-f.startDone:
		f.startDone = nil
	case <-time.After(f.fenceBudget):
		t.Error("reconciler did not stop after cancellation")
	}
}

// fence drives exactly the intended reconcile of name with a full-completion
// barrier even when the target's mutation happened after the watcher started:
//
//  1. Edit the marker and wait for its reconcile to reach the fingerprint seam.
//     fsnotify multiplexes every watch onto one channel, and the target's
//     mutation completed before the marker edit, so every target event has been
//     processed and (re-)armed by then — no later event can re-arm the target
//     behind the probe.
//  2. Enqueue the target, then the probe. Both deadlines are armed now, target
//     first, and the pump is serial: when the probe reaches the seam, the
//     target's reconcile has fully completed.
//
// This is the barrier for outcomes that write nothing the test can await.
func (f *fixture) fence(t *testing.T, name string) {
	t.Helper()
	markerBefore := f.markerCalls.Load()
	if err := os.WriteFile(filepath.Join(f.root, markerName, "index.js"),
		[]byte(markerFenceSource), 0o644); err != nil {
		t.Fatalf("edit marker: %v", err)
	}
	testutil.WaitFor(t, f.fenceBudget, "marker event processed", func() bool {
		return f.markerCalls.Load() > markerBefore
	})
	f.enqueueFence(t, name)
}

// enqueueMargin is the deadline barrier between the target's and the probe's
// enqueue: the target must have been overdue for a full configured debounce
// before the probe is armed, so the serial pump always finishes the target
// first. It tracks the EFFECTIVE debounce (a cfgHook may override the fixture
// default) and requires the fixture budget to preserve that margin.
func (f *fixture) enqueueMargin(t *testing.T) time.Duration {
	t.Helper()
	margin := 3 * f.debounce
	if margin > f.fenceBudget {
		t.Fatalf("fixture fence budget %s is shorter than debounce margin %s",
			f.fenceBudget, margin)
	}
	return margin
}

// enqueueFence is fence without the marker edit: for reconciles whose target
// mutations all predate the watcher (no event can re-arm the target), and for
// tests that assert on log content the fence apps' reconciles would pollute.
//
// The trigger queue is buffered, so enqueue order equals the debounce
// callbacks' RUN order — and two AfterFunc callbacks armed microseconds apart
// may be scheduled in either order. Arming the probe only after the target's
// callback has been overdue for a full debounce (a deadline barrier, not a
// poll) means the target is queued at least a whole debounce before the probe,
// so the serial pump always completes the target first.
func (f *fixture) enqueueFence(t *testing.T, name string) {
	t.Helper()
	probeBefore := f.probeCalls.Load()
	f.r.Enqueue(name)
	select {
	case <-time.After(f.enqueueMargin(t)):
	}
	f.r.Enqueue(probeName)
	testutil.WaitFor(t, f.fenceBudget,
		"serial pump to finish "+name+" and reach the probe fence", func() bool {
			return f.probeCalls.Load() > probeBefore
		})
}

// awaitState waits until the persisted row for name satisfies pred.
func (f *fixture) awaitState(
	t *testing.T, what string, name string,
	pred func(state.Detail) bool,
) state.Detail {
	t.Helper()
	var latest state.Detail
	testutil.WaitFor(t, 5*time.Second, what, func() bool {
		detail, ok := f.st.GetApp(name)
		if !ok {
			return false
		}
		latest = detail
		return pred(detail)
	})
	return latest
}

// logMark returns the current captured-log length; with suffix helpers it
// scopes log assertions to records produced after a checkpoint.
func (f *fixture) logMark() int {
	return len(f.log.String())
}

// waitLogFrom waits for substr in log records produced at or after mark.
func (f *fixture) waitLogFrom(t *testing.T, mark int, substr string) {
	t.Helper()
	testutil.WaitFor(t, 5*time.Second, "log after the checkpoint to contain "+substr,
		func() bool {
			s := f.log.String()
			return len(s) >= mark && strings.Contains(s[mark:], substr)
		})
}

// waitLog waits until the captured reconciler log contains substr.
func (f *fixture) waitLog(t *testing.T, substr string) {
	t.Helper()
	testutil.WaitFor(t, 5*time.Second, "log to contain "+substr, func() bool {
		return strings.Contains(f.log.String(), substr)
	})
}

// barrierBuilder is a Builder whose Prepare can be gated on a synchronization
// barrier: a test arms a gate, enqueues a reconcile, and — while the first
// Prepare call is blocked inside the gate — asserts what the registry exposes.
// It never sleeps and never touches Docker; releasing the gate lets the build
// complete. fail makes a released build fail.
type barrierBuilder struct {
	mu       sync.Mutex
	prepares int
	executes int
	fail     bool

	// entered is closed by the first Prepare call that reaches the armed gate;
	// release unblocks it. Both are nil when no gate is armed.
	entered chan struct{}
	release chan struct{}
}

// arm installs a fresh gate and returns its entered/release channels. The gate
// is consumed by the next Prepare call.
func (b *barrierBuilder) arm() (entered, release chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.entered = make(chan struct{})
	b.release = make(chan struct{})
	return b.entered, b.release
}

// setFail toggles whether a released build fails.
func (b *barrierBuilder) setFail(v bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fail = v
}

func (b *barrierBuilder) preparesCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.prepares
}

func (b *barrierBuilder) executesCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.executes
}

func (b *barrierBuilder) Prepare(ctx context.Context, fn app.App) (*runtime.Prepared, error) {
	b.mu.Lock()
	b.prepares++
	fail := b.fail
	entered, release := b.entered, b.release
	b.entered, b.release = nil, nil
	b.mu.Unlock()

	if entered != nil {
		close(entered)
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if fail {
		return nil, errBoom
	}
	return &runtime.Prepared{Name: fn.Name, Image: "img-" + fn.Name}, nil
}

func (b *barrierBuilder) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.executes++
	return runtime.ExecutionResult{}, nil
}

// waitGate waits for the builder's gate to be entered, failing the test on
// timeout.
func waitGate(t *testing.T, entered chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the build gate")
	}
}

// deploymentEvent is one captured DeploymentProgress or DeploymentDrift
// callback invocation.
type deploymentEvent struct {
	name   string
	phase  string
	detail string
}

// deploymentRecorder installs the two cluster callbacks on a Config. Appends
// are mutex-guarded and each event also lands on a buffered channel so a test
// can await the exact callback it asserts on while the pump runs.
type deploymentRecorder struct {
	mu       sync.Mutex
	progress []deploymentEvent
	drifts   []deploymentEvent
	progCh   chan deploymentEvent
	driftCh  chan deploymentEvent
}

func newDeploymentRecorder(cfg *reconciler.Config) *deploymentRecorder {
	d := &deploymentRecorder{
		progCh:  make(chan deploymentEvent, 16),
		driftCh: make(chan deploymentEvent, 16),
	}
	cfg.DeploymentProgress = func(name, phase, errMessage string) {
		ev := deploymentEvent{name: name, phase: phase, detail: errMessage}
		d.mu.Lock()
		d.progress = append(d.progress, ev)
		d.mu.Unlock()
		select {
		case d.progCh <- ev:
		default:
		}
	}
	cfg.DeploymentDrift = func(name, reason string) {
		ev := deploymentEvent{name: name, detail: reason}
		d.mu.Lock()
		d.drifts = append(d.drifts, ev)
		d.mu.Unlock()
		select {
		case d.driftCh <- ev:
		default:
		}
	}
	return d
}

func (d *deploymentRecorder) progressEvents() []deploymentEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]deploymentEvent(nil), d.progress...)
}

func (d *deploymentRecorder) driftEvents() []deploymentEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]deploymentEvent(nil), d.drifts...)
}

// awaitProgress waits for a progress callback matching want.
func (d *deploymentRecorder) awaitProgress(t *testing.T, want deploymentEvent) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-d.progCh:
			if eventsMatch(ev, want) {
				return
			}
		case <-deadline:
			t.Fatalf("progress = %+v, want a callback matching %+v",
				d.progressEvents(), want)
		}
	}
}

// eventsMatch matches every non-empty field of want against the recorded event:
// drift records assert name+detail, progress records assert name+phase, so
// each slice's meaningful fields are pinned without requiring the other's
// payload.
func eventsMatch(got, want deploymentEvent) bool {
	if got.name != want.name || got.phase != want.phase {
		return false
	}
	return want.detail == "" || got.detail == want.detail
}

func containsEvent(events []deploymentEvent, want deploymentEvent) bool {
	for _, e := range events {
		if eventsMatch(e, want) {
			return true
		}
	}
	return false
}
