package reconciler

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"relay/internal/runtime"
	"relay/internal/source"
	stdruntime "runtime"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/runner"
)

// skipWithoutPosixPermissions guards tests that inject an operational
// filesystem failure with permissions: they only define behavior where read
// permission is actually enforced (a non-root unix user).
func skipWithoutPosixPermissions(t *testing.T) {
	t.Helper()
	if stdruntime.GOOS == "windows" {
		t.Skip("permission-based failure injection is not portable on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("running as uid 0: read permission is not enforced")
	}
}

// seedCurrent fingerprints fn as it currently exists on disk and seeds the
// reconciler with that value, mirroring the worker's startup wiring (the
// fingerprint is computed once and supplied to Seed). Tests that need a
// deliberately stale seed use r.Seed directly.
func seedCurrent(r *Reconciler, fn app.App) {
	fp, _ := app.FingerprintApp(fn.Dir, fn.Template)
	r.Seed(fn, fp)
}

// launchSkeletonPump starts the pump goroutine for a skeleton reconciler whose
// production Start never ran, mirroring Start's loop lifecycle: the wait-group
// counter is registered BEFORE the launch (each loop defers loops.Done, so an
// unregistered manual launch can never balance it) and cleanup repeats Start's
// teardown ordering — close done first, stop any still-pending debounce timers,
// then join the pump. Use it at most once per Reconciler, and never on one
// whose Start already ran or whose done is otherwise closed
// (shutdownSkeletonReconciler owns that exact teardown for pump-less tests).
func launchSkeletonPump(t *testing.T, r *Reconciler) {
	t.Helper()
	r.loops.Add(1)
	go r.pump()
	t.Cleanup(func() {
		close(r.done)
		// A still-pending debounce timer must not fire a stale dispatch after
		// the pump was joined; Start stops them between closing done and the
		// join, so the skeleton teardown keeps that ordering.
		r.mu.Lock()
		for name, timer := range r.timers {
			timer.Stop()
			delete(r.timers, name)
		}
		r.mu.Unlock()
		r.loops.Wait()
	})
}

// newTestReconciler builds a reconciler over a fresh registry seeded from
// initial, with a tiny debounce and a long interval so tests drive reconciles
// explicitly. cfgHook (nil-safe) may mutate the Config to wire optional hooks
// (Retire, RemoveApp, Audit, UpdateSchedules, UpdateServices, RemoveServices,
// State). When cfg.State is set, each initial app is recorded as discovered
// first, mirroring production startup wiring so reconcile hooks always find an
// existing state row.
func newTestReconciler(
	t *testing.T,
	root string,
	builder Builder,
	initial []*runner.PreparedApp,
	cfgHook func(*Config),
) (*Reconciler, *runner.Registry) {
	t.Helper()
	reg := &runner.Registry{}
	reg.Set(initial)
	cfg := Config{Root: root, Debounce: 10 * time.Millisecond, Interval: time.Hour}
	if cfgHook != nil {
		cfgHook(&cfg)
	}
	r := New(cfg, reg, builder, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	for _, pf := range initial {
		seedCurrent(r, pf.App())
		if cfg.State != nil {
			// Seed the cross-worker fence from the SAME discovery write, never a
			// later read of apps.fencing_token (which could claim another writer's
			// generation).
			fencingToken, err := cfg.State.RecordDiscovered(context.Background(), pf.App())
			if err != nil {
				t.Fatalf("record initial app %q: %v", pf.App().Name, err)
			}
			r.SeedFencingToken(pf.App().Name, fencingToken)
		}
	}
	return r, reg
}

const template = "runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n      event_name: [INSERT]\n"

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

// Records Prepare calls and can be configured to fail or return a prepared
// handle, without touching Docker or Redis.
type fakeBuilder struct {
	mu      sync.Mutex
	prepCnt int
	fail    bool
}

func (f *fakeBuilder) Prepare(ctx context.Context, fn app.App) (*runtime.Prepared, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prepCnt++
	if f.fail {
		return nil, errBoom
	}
	return &runtime.Prepared{Name: fn.Name, Image: "img-" + fn.Name}, nil
}

func (f *fakeBuilder) Execute(ctx context.Context, prepared *runtime.Prepared, handler string, _ []byte, _ []string) error {
	return nil
}

func (f *fakeBuilder) prepares() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.prepCnt
}

func initialFn(name, dir string) *runner.PreparedApp {
	tmpl := mustParse(template)
	return runner.NewPrepared(
		app.App{Name: name, Dir: dir, Template: tmpl},
		&runtime.Prepared{Name: name, Image: "img-" + name},
		&fakeBuilder{},
	)
}

func mustParse(s string) *app.Template {
	t, err := app.ParseTemplate([]byte(s))
	if err != nil {
		panic(err)
	}
	return t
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

const servicesTemplate = "runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n      event_name: [INSERT]\nservices:\n  - name: service\n    entrypoint: service.js\n    port: 3000\n"

// fixedImageBuilder always returns the same image reference.
type fixedImageBuilder struct{ image string }

func (b *fixedImageBuilder) Prepare(_ context.Context, fn app.App) (*runtime.Prepared, error) {
	return &runtime.Prepared{Name: fn.Name, Image: b.image}, nil
}

func (b *fixedImageBuilder) Execute(context.Context, *runtime.Prepared, string, []byte, []string) error {
	return nil
}

// captureScheduleConvergence wires Config.UpdateSchedules to a buffered
// channel. Schedule convergence runs only after a successful registry swap,
// so receiving from the channel gives a pump-driven test a deterministic
// post-publication boundary without polling.
func captureScheduleConvergence(cfg *Config) <-chan string {
	converged := make(chan string, 8)
	cfg.UpdateSchedules = func(name string, _ *app.Template) {
		converged <- name
	}
	return converged
}

// deploymentEvent is one captured DeploymentProgress or DeploymentDrift
// callback invocation.
type deploymentEvent struct {
	name   string
	phase  string
	detail string
}

// deploymentRecorder installs the two cluster callbacks on a Config and
// returns the slices they append to. reconcileApp runs synchronously in these
// tests, so plain slices need no locking.
func deploymentRecorder(cfg *Config) (progress, drifts *[]deploymentEvent) {
	prog := []deploymentEvent{}
	drift := []deploymentEvent{}
	cfg.DeploymentProgress = func(name, phase, errMessage string) {
		prog = append(prog, deploymentEvent{name: name, phase: phase, detail: errMessage})
	}
	cfg.DeploymentDrift = func(name, reason string) {
		drift = append(drift, deploymentEvent{name: name, detail: reason})
	}
	return &prog, &drift
}

// shutdownSkeletonReconciler registers cleanup for a skeleton reconciler whose
// Start never ran: pending debounce timers are stopped and the done channel is
// closed so the test-started pump exits. It must NOT be used on a reconciler
// whose Start already ran (Start closes done itself).
func shutdownSkeletonReconciler(t *testing.T, r *Reconciler) {
	t.Helper()
	t.Cleanup(func() {
		r.mu.Lock()
		for name, timer := range r.timers {
			timer.Stop()
			delete(r.timers, name)
		}
		r.mu.Unlock()
		close(r.done)
	})
}

// containsEvent matches every non-empty field of want against the recorded
// events: drift records assert name+detail, progress records assert
// name+phase, so each slice's meaningful fields are pinned without requiring
// the other slice's payload.
func containsEvent(events []deploymentEvent, want deploymentEvent) bool {
	for _, e := range events {
		if e.name != want.name || e.phase != want.phase {
			continue
		}
		if want.detail != "" && e.detail != want.detail {
			continue
		}
		return true
	}
	return false
}

var errBoom = contextCanceledSentinel{}

type contextCanceledSentinel struct{}

func (contextCanceledSentinel) Error() string { return "boom" }

func waitAllWatched(t *testing.T, r *Reconciler, paths []string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if allWatched(r, paths) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for watches on %v", paths)
}

func allWatched(r *Reconciler, paths []string) bool {
	for _, p := range paths {
		if _, ok := r.watches.Load(p); !ok {
			return false
		}
	}
	return true
}

// waitForPrepare polls until the builder has recorded want prepare calls.
func waitForPrepare(t *testing.T, b *fakeBuilder, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if b.prepares() >= want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("prepare calls = %d, want >= %d", b.prepares(), want)
}

// templateWithEvents builds a minimal valid runtime template with the given
// `events:` body (already indented under the events key).
func templateWithEvents(body string) string {
	return "runtime: nodejs24.x\nevents:\n" + body
}

// writeTemplateDirFor writes a directory under root with the given template and
// a source file, returning the directory.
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

// barrierBuilder is a Builder whose Prepare can be gated on a synchronization
// barrier: a test arms a gate, starts a reconcile, and — while the first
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

func (b *barrierBuilder) Execute(context.Context, *runtime.Prepared, string, []byte, []string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.executes++
	return nil
}

// runReconcile runs r.reconcileApp(name) on a goroutine and returns a channel
// closed when it returns, so a test can assert registry state while a gated
// build is in flight.
func runReconcile(r *Reconciler, name string) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.reconcileApp(name)
	}()
	return done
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

// selectionSpyBuilder records the fingerprint and selection the reconciler
// hands to the selection-aware Prepare. It implements BOTH Builder and the
// optional selectionPreparer, so it stands in for the runtime Manager and lets a
// test prove the reconciler passes through the identity it already computed.
type selectionSpyBuilder struct {
	plainCalls     int
	selectionCalls int
	gotFingerprint string
	gotSelection   *source.Selection
	gotName        string
	// builtFingerprint, when non-empty, is returned as Prepared.Fingerprint
	// instead of echoing the supplied value. It stands in for the snapshot-derived
	// identity the real Manager returns, so a test can prove the reconciler
	// records and seeds the BUILT identity rather than the pre-build scan.
	builtFingerprint string
}

func (s *selectionSpyBuilder) Prepare(_ context.Context, fn app.App) (*runtime.Prepared, error) {
	s.plainCalls++
	return &runtime.Prepared{Name: fn.Name, Image: "img-" + fn.Name}, nil
}

func (s *selectionSpyBuilder) PrepareWithFingerprintAndSelection(
	_ context.Context,
	fn app.App,
	fingerprint string,
	selection *source.Selection,
) (*runtime.Prepared, error) {
	s.selectionCalls++
	s.gotName = fn.Name
	s.gotFingerprint = fingerprint
	s.gotSelection = selection
	built := fingerprint
	if s.builtFingerprint != "" {
		built = s.builtFingerprint
	}
	return &runtime.Prepared{Name: fn.Name, Image: "img-" + fn.Name, Fingerprint: built}, nil
}

func (s *selectionSpyBuilder) Execute(context.Context, *runtime.Prepared, string, []byte, []string) error {
	return nil
}

// RefreshRuntimeImageSelections and PublishPrepared complete the fenced seam so
// the spy exercises the same deferred-prepare / fenced-publication pair as the
// production Manager.
func (s *selectionSpyBuilder) RefreshRuntimeImageSelections(context.Context) ([]string, error) {
	return nil, nil
}

func (s *selectionSpyBuilder) PublishPrepared(
	_ context.Context,
	_ *runtime.Prepared,
	publish func() error,
) error {
	return publish()
}

// serviceContainerOwnedBy reports whether labels identify a service container
// belonging to app on the given manager/node identity. Ownership is strict and
// label-derived: relay.type must be exactly the Relay service type (the
// Relay-owned service population), and both relay.app and relay.node_id must
// match. A container with a foreign or missing type, another app, or another
// node's identity is never selected, so cleanup cannot stop or remove an
// unrelated container.
func serviceContainerOwnedBy(labels map[string]string, app, nodeID string) bool {
	if app == "" || nodeID == "" {
		return false
	}
	return labels[testLabelType] == runtime.ContainerTypeService &&
		labels[testLabelApp] == app &&
		labels[testLabelNodeID] == nodeID
}

// testReconcileTimeout is the normal-operation budget the service tests pass to
// Reconcile. It mirrors the worker's 30s reconcileTimeout so the tests exercise
// the same per-operation bounding production does, without hard-coding the value
// into the tests' semantics.
const testReconcileTimeout = 30 * time.Second

// waitDone waits for a reconcile goroutine to return.
func waitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the reconcile to finish")
	}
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

// Relay Docker label keys the service-container cleanup filters on. They mirror
// the unexported constants in internal/runtime/labels.go: this package cannot
// import them, and the strict label set is the ownership contract, so the
// literals are pinned by TestServiceContainerOwnedBy.
const (
	testLabelType   = "relay.type"
	testLabelApp    = "relay.app"
	testLabelNodeID = "relay.node_id"
)

// errServiceConverge is the sentinel service-convergence failure used above.
var errServiceConverge = &boomError{"service converge failed"}

type boomError struct{ msg string }

func (e *boomError) Error() string { return e.msg }
