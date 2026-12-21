package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"relay/internal/app"
	"relay/internal/cron"
	"relay/internal/observability/metrics"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/source"
	"relay/internal/state"
	"relay/internal/testutil"
	"strings"
	"sync"
	"testing"
	"time"
)

// svcDeadlineDocker is a minimal reconciler.Docker fake that records the
// deadline of every ctx passed to ServiceContainerList. Apply drives Reconcile,
// which lists containers once per call; Reconcile now derives its own fresh
// per-operation bound from the LIFECYCLE context the worker passes, so each
// per-app Apply is still observable as its OWN bounded (~reconcileTimeout)
// listing, not one shared deadline consumed across apps.
type svcDeadlineDocker struct {
	mu        sync.Mutex
	deadlines []time.Time // deadline (local time) of each ServiceContainerList call; zero = no deadline
}

func (f *svcDeadlineDocker) ResolveServiceImage(
	_ context.Context, _ string, tmpl *app.Template, svc app.Service, appImage string,
) (runtime.ServiceImage, error) {
	entry, err := runtime.ServiceEntry(tmpl.Runtime, svc.Entrypoint)
	if err != nil {
		return runtime.ServiceImage{}, err
	}
	return runtime.ServiceImage{Ref: appImage, Entry: entry}, nil
}

func (f *svcDeadlineDocker) StartService(_ context.Context, _ runtime.ServiceSpec, _ int) (string, error) {
	return "id-1", nil
}

func (f *svcDeadlineDocker) ServiceContainerList(ctx context.Context) ([]runtime.ServiceContainer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if d, ok := ctx.Deadline(); ok {
		f.deadlines = append(f.deadlines, d)
	} else {
		f.deadlines = append(f.deadlines, time.Time{})
	}
	return nil, nil
}

func (f *svcDeadlineDocker) StopServiceContainers(_ context.Context, _ []runtime.ServiceContainer) error {
	return nil
}

func (f *svcDeadlineDocker) RemoveAppServiceContainers(_ context.Context, _ string) (int, error) {
	return 0, nil
}

func (f *svcDeadlineDocker) NetworkExists(_ context.Context, _ string) (bool, error) {
	return true, nil
}

func (f *svcDeadlineDocker) recordedDeadlines() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.deadlines...)
}

// captureStartupLog returns a debug-level JSON logger writing into a
// concurrency-safe buffer, for tests that assert lifecycle messages, fields,
// and ordering.
func captureStartupLog() (*slog.Logger, *testutil.SyncBuffer) {
	logs := &testutil.SyncBuffer{}
	return slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})), logs
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// writeWorkerApp creates root/name/template.yaml and a source file so the
// loader and fingerprint have real inputs.
func writeWorkerApp(t *testing.T, root, name, source string) {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	const tmpl = "runtime: python3.14\nevents:\n  - handler: main.handler\n    pattern:\n      event_name: [INSERT]\n"
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(tmpl), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.py"), []byte(source), 0o644); err != nil {
		t.Fatalf("write source: %v", err)
	}
}

// handoffCapture is one recorded selection-aware Prepare handoff.
type handoffCapture struct {
	fingerprint string
	selection   *source.Selection
}

// startupSpyPreparer implements the worker's narrow appPreparer seam (and
// runner.Executor) and records what prepareApps hands to the
// selection-aware Prepare, per app name. It stands in for the runtime
// Manager so the startup handoff is provable without Docker: the fingerprint and
// selection must be the ones the startup resolver produced, not a recomputation.
type startupSpyPreparer struct {
	// mu guards the recording fields: prepareApps calls Prepare concurrently for
	// distinct apps.
	mu        sync.Mutex
	calls     int
	callsByFn map[string]handoffCapture
	// maxConcurrentBuilds sizes prepareApps' worker pool; zero means the runtime
	// default, mirroring a directly constructed Manager.
	maxConcurrentBuilds int
	// overrideFingerprint, when non-empty, is returned as the Prepared.Fingerprint
	// instead of echoing the supplied value. It stands in for the snapshot-derived
	// identity the real Prepare returns, so a test can prove callers persist the
	// RETURNED identity rather than the value they supplied.
	overrideFingerprint string
}

func (s *startupSpyPreparer) PrepareWithFingerprintAndSelection(
	_ context.Context,
	fn app.App,
	fingerprint string,
	selection *source.Selection,
) (*runtime.Prepared, error) {
	s.mu.Lock()
	s.calls++
	if s.callsByFn == nil {
		s.callsByFn = make(map[string]handoffCapture)
	}
	s.callsByFn[fn.Name] = handoffCapture{fingerprint: fingerprint, selection: selection}
	built := fingerprint
	if s.overrideFingerprint != "" {
		built = s.overrideFingerprint
	}
	s.mu.Unlock()
	return &runtime.Prepared{
		Name:        fn.Name,
		Image:       "img-" + fn.Name,
		Fingerprint: built,
	}, nil
}

func (s *startupSpyPreparer) MaxConcurrentBuilds() int {
	if s.maxConcurrentBuilds > 0 {
		return s.maxConcurrentBuilds
	}
	return runtime.DefaultMaxConcurrentBuilds
}

func (s *startupSpyPreparer) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	return runtime.ExecutionResult{}, nil
}

type ctxObservation struct {
	op          string
	hasDeadline bool
	deadline    time.Time
	at          time.Time
	err         error
}

// ctxRecordDocker is a reconciler.Docker fake that records the context every
// method received and can block selected methods until their context is done. It
// lets the worker-level tests assert the context passed DOWN into Apply and the
// standalone operations, without a daemon.
type ctxRecordDocker struct {
	mu           sync.Mutex
	observations []ctxObservation
	block        map[string]bool // method name -> block until ctx done
	entered      map[string]chan struct{}
	containers   []runtime.ServiceContainer
}

func newCtxRecordDocker() *ctxRecordDocker {
	return &ctxRecordDocker{
		block:   map[string]bool{},
		entered: map[string]chan struct{}{},
	}
}

func (d *ctxRecordDocker) record(op string, ctx context.Context) {
	dl, ok := ctx.Deadline()
	d.mu.Lock()
	if d.entered[op] == nil {
		d.entered[op] = make(chan struct{}, 1)
	}
	d.observations = append(d.observations, ctxObservation{
		op: op, hasDeadline: ok, deadline: dl, at: time.Now(), err: ctx.Err(),
	})
	ch := d.entered[op]
	d.mu.Unlock()
	// Non-blocking signal on a buffered channel: safe if record is somehow
	// called more than once for the same op (no double-close).
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (d *ctxRecordDocker) maybeBlock(method string, ctx context.Context) bool {
	d.mu.Lock()
	block := d.block[method]
	d.mu.Unlock()
	if block {
		<-ctx.Done()
		return true
	}
	return false
}

func (d *ctxRecordDocker) ResolveServiceImage(
	ctx context.Context, _ string, tmpl *app.Template, svc app.Service, appImage string,
) (runtime.ServiceImage, error) {
	d.record("resolve", ctx)
	if d.maybeBlock("resolve", ctx) {
		return runtime.ServiceImage{}, ctx.Err()
	}
	entry, err := runtime.ServiceEntry(tmpl.Runtime, svc.Entrypoint)
	if err != nil {
		return runtime.ServiceImage{}, err
	}
	return runtime.ServiceImage{Ref: appImage, Entry: entry}, nil
}

func (d *ctxRecordDocker) StartService(ctx context.Context, _ runtime.ServiceSpec, _ int) (string, error) {
	d.record("start", ctx)
	if d.maybeBlock("start", ctx) {
		return "", ctx.Err()
	}
	return "id-1", nil
}

func (d *ctxRecordDocker) ServiceContainerList(ctx context.Context) ([]runtime.ServiceContainer, error) {
	d.record("list", ctx)
	if d.maybeBlock("list", ctx) {
		return nil, ctx.Err()
	}
	return append([]runtime.ServiceContainer(nil), d.containers...), nil
}

func (d *ctxRecordDocker) StopServiceContainers(ctx context.Context, _ []runtime.ServiceContainer) error {
	d.record("stop", ctx)
	return nil
}

func (d *ctxRecordDocker) RemoveAppServiceContainers(ctx context.Context, _ string) (int, error) {
	d.record("remove", ctx)
	if d.maybeBlock("remove", ctx) {
		return 0, ctx.Err()
	}
	return 0, nil
}

func (d *ctxRecordDocker) NetworkExists(ctx context.Context, _ string) (bool, error) {
	d.record("network", ctx)
	return true, nil
}

func (d *ctxRecordDocker) forOp(op string) []ctxObservation {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []ctxObservation
	for _, o := range d.observations {
		if o.op == op {
			out = append(out, o)
		}
	}
	return out
}

func (d *ctxRecordDocker) waitEntered(t *testing.T, op string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		ch := d.entered[op]
		d.mu.Unlock()
		if ch != nil {
			select {
			case <-ch:
				return
			default:
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %q to be entered", op)
}

// tryEntered reports whether an un-consumed entry signal is pending for op,
// without blocking. It reads the entered channel under the same mutex record
// writes it, so it is race-free alongside concurrent Docker calls.
func (d *ctxRecordDocker) tryEntered(op string) bool {
	d.mu.Lock()
	ch := d.entered[op]
	d.mu.Unlock()
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// waitCount waits until at least n calls to op have been recorded. Unlike
// waitEntered it does not consume an entry signal, so a subsequent waitEntered
// still observes the same op.
func (d *ctxRecordDocker) waitCount(t *testing.T, op string, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(d.forOp(op)) >= n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d %q call(s)", n, op)
}

// startCoordinatorFixture builds a started coordinator over a fresh fake, and
// returns the coordinator plus a stop app that cancels the lifecycle and
// joins the workers. The worker lifecycle is the parent in production; here a
// test-owned context stands in for it.
func startCoordinatorFixture(t *testing.T, svcCtrl *reconciler.ServiceReconciler) (*reconciler.ServiceCoordinator, func()) {
	t.Helper()
	coordinator := reconciler.NewServiceCoordinator(svcCtrl)
	lifecycle, cancel := context.WithCancel(context.Background())
	coordinator.Start(lifecycle)
	stop := func() {
		cancel()
		joinCtx, joinCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer joinCancel()
		if err := coordinator.Join(joinCtx); err != nil {
			t.Fatalf("join: %v", err)
		}
	}
	return coordinator, stop
}

// stateApp builds a minimal app.App for seeding state rows in
// worker tests without importing the reconciler's helpers.
func stateApp(name, dir string) app.App {
	tmpl, err := app.ParseTemplate([]byte("runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n      event_name: [INSERT]\n"))
	if err != nil {
		panic(err)
	}
	return app.App{Name: name, Dir: dir, Template: tmpl}
}

// poolPark is one deterministic per-app gate around a blockingPreparer call. It
// closes arrived exactly when the app's preparation starts, blocks that call on
// its own release, and closes returned exactly when the call completes — so a
// test admits apps one at a time by channel signal, never by sleep, and can
// prove prepareApps joins the work it already admitted.
type poolPark struct {
	arrived     chan struct{}
	arrivedOnce sync.Once
	release     chan struct{}
	releaseOnce sync.Once
	returned    chan struct{}
	returnOnce  sync.Once
}

func newPoolPark() *poolPark {
	return &poolPark{
		arrived:  make(chan struct{}),
		release:  make(chan struct{}),
		returned: make(chan struct{}),
	}
}

// await models an admitted preparation that remains active until its manager
// finishes cleanup, even after the caller's context has been cancelled.
func (p *poolPark) await(ctx context.Context) error {
	<-p.release
	return ctx.Err()
}

func (p *poolPark) markArrived()  { p.arrivedOnce.Do(func() { close(p.arrived) }) }
func (p *poolPark) free()         { p.releaseOnce.Do(func() { close(p.release) }) }
func (p *poolPark) markReturned() { p.returnOnce.Do(func() { close(p.returned) }) }

// blockingPreparer stands in for the runtime Manager behind the appPreparer
// seam while behaving like a real blocking build: it parks inside
// PrepareWithFingerprintAndSelection at the caller's gates, counts live
// concurrency, and reports the configured effective MAX_CONCURRENT_BUILDS —
// the value prepareApps sizes its worker pool with. An app with no
// pre-created park runs immediately (it never blocks); an app listed in fail
// returns that error after unblocking. Parks are fixed before the goroutines
// start, so only the guarded counters change concurrently.
type blockingPreparer struct {
	maxConcurrentBuilds int

	// parks is built once before any Prepare and read-only afterwards.
	parks map[string]*poolPark

	failMu sync.Mutex
	fail   map[string]error

	mu     sync.Mutex
	calls  int
	active int
	peak   int
}

func newBlockingPreparer(max int, parks map[string]*poolPark) *blockingPreparer {
	return &blockingPreparer{maxConcurrentBuilds: max, parks: parks}
}

func (b *blockingPreparer) setFail(name string, err error) {
	b.failMu.Lock()
	defer b.failMu.Unlock()
	if b.fail == nil {
		b.fail = make(map[string]error)
	}
	b.fail[name] = err
}

func (b *blockingPreparer) failFor(name string) error {
	b.failMu.Lock()
	defer b.failMu.Unlock()
	return b.fail[name]
}

func (b *blockingPreparer) PrepareWithFingerprintAndSelection(
	ctx context.Context,
	fn app.App,
	_ string,
	_ *source.Selection,
) (*runtime.Prepared, error) {
	b.mu.Lock()
	b.calls++
	b.active++
	if b.active > b.peak {
		b.peak = b.active
	}
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		b.active--
		b.mu.Unlock()
	}()

	// A scripted failure exits immediately, before any park: it models a build
	// that fails without blocking a pool worker behind it.
	if err := b.failFor(fn.Name); err != nil {
		return nil, err
	}

	if park := b.parks[fn.Name]; park != nil {
		park.markArrived()
		if err := park.await(ctx); err != nil {
			park.markReturned()
			return nil, err
		}
		park.markReturned()
	}

	return &runtime.Prepared{
		Name:        fn.Name,
		Image:       "img-" + fn.Name,
		Fingerprint: "built-" + fn.Name,
	}, nil
}

func (b *blockingPreparer) MaxConcurrentBuilds() int {
	if b.maxConcurrentBuilds > 0 {
		return b.maxConcurrentBuilds
	}
	return runtime.DefaultMaxConcurrentBuilds
}

func (b *blockingPreparer) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	return runtime.ExecutionResult{}, nil
}

func (b *blockingPreparer) peakActive() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.peak
}

func (b *blockingPreparer) callCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

// waitArrived blocks until the named app's preparation started; the timeout is
// a deadlock failure bound only.
func waitArrivedIn(t *testing.T, parks map[string]*poolPark, names ...string) {
	t.Helper()
	for _, name := range names {
		select {
		case <-parks[name].arrived:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not arrive in time", name)
		}
	}
}

// collectPrepared waits for prepareApps' result and asserts startup-order
// preservation plus the expected availability of each entry by name.
func collectPrepared(t *testing.T, done <-chan []*runner.PreparedApp, names []string, unavailable map[string]bool) []*runner.PreparedApp {
	t.Helper()
	select {
	case prepared := <-done:
		if len(prepared) != len(names) {
			t.Fatalf("prepared = %d entries, want %d", len(prepared), len(names))
		}
		for i, pf := range prepared {
			if pf.Name() != names[i] {
				t.Fatalf("prepared[%d].Name() = %q, want %q (startup order preserved)", i, pf.Name(), names[i])
			}
			if unavailable[pf.Name()] {
				if pf.Prepared() != nil {
					t.Fatalf("%s should be unavailable", pf.Name())
				}
				continue
			}
			if pf.Prepared() == nil {
				t.Fatalf("%s should be available", pf.Name())
			}
		}
		return prepared
	case <-time.After(2 * time.Second):
		t.Fatal("prepareApps did not finish")
		return nil
	}
}

// fakeSchedulerStorage records the scheduler-storage wiring decisions so the
// worker's required-outbox-but-not-global behavior is provable without a real
// state DB or gocron.
type fakeSchedulerStorage struct {
	setOutbox      int
	startRetry     int
	markUnavail    int
	startBootstrap int
	opener         cron.OutboxOpener
}

func (f *fakeSchedulerStorage) SetOutbox(cron.Outbox)             { f.setOutbox++ }
func (f *fakeSchedulerStorage) StartPendingRetry(context.Context) { f.startRetry++ }
func (f *fakeSchedulerStorage) MarkStorageUnavailable()           { f.markUnavail++ }
func (f *fakeSchedulerStorage) StartStorageBootstrap(_ context.Context, open cron.OutboxOpener) {
	f.startBootstrap++
	f.opener = open
}

// staticLeaseSource serves one fixed global lease.
type staticLeaseSource struct {
	lease *state.NodeLease
}

func (s *staticLeaseSource) Lease() *state.NodeLease { return s.lease }

func startupTestApp(t *testing.T, name string, withServices bool) app.App {
	t.Helper()
	text := "runtime: nodejs24.x\nevents:\n  - handler: index.handler\n    pattern:\n      event_name: [INSERT]\n"
	tmpl, err := app.ParseTemplate([]byte(text))
	if err != nil {
		t.Fatalf("parse startup template: %v", err)
	}
	if withServices {
		tmpl.Services = []app.Service{{Entrypoint: "service.js", Port: 8080, Replicas: 1}}
	}
	return app.App{Name: name, Dir: t.TempDir(), Template: tmpl}
}

// startupRecordsForMsg filters captured records by exact message.
func startupRecordsForMsg(records []startupLogRecord, msg string) []startupLogRecord {
	var out []startupLogRecord
	for _, rec := range records {
		if rec.Msg == msg {
			out = append(out, rec)
		}
	}
	return out
}

// startupLogRecord is the parsed shape of one captured JSON log line for
// lifecycle-ordering assertions: the message, level, and the per-app fields
// the startup lifecycle lines carry.
type startupLogRecord struct {
	Msg         string `json:"msg"`
	Level       string `json:"level"`
	App         string `json:"app"`
	Fingerprint string `json:"fingerprint"`
	Outcome     string `json:"outcome"`
	Error       string `json:"error"`
}

// lifecycleLogger is the discard logger for the stats-lifecycle tests.
func lifecycleLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// parseStartupLog is decodeStartupLog for the test goroutine: a line that is
// not a structured record fails the test instead of silently dropping it.
func parseStartupLog(t *testing.T, raw string) []startupLogRecord {
	t.Helper()
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		if !json.Valid([]byte(line)) {
			t.Fatalf("captured log line is not JSON: %q", line)
		}
	}
	return decodeStartupLog(raw)
}

// scrapeMetrics fetches /metrics from the loopback port until it responds,
// returning the exposition body. It bounds the retry so a server that never
// comes up fails rather than hangs.
func scrapeMetrics(t *testing.T, port int) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
		if err == nil && resp.StatusCode == 200 {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			return string(b)
		}
		if resp != nil {
			resp.Body.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("metrics server never became scrapeable: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// decodeStartupLog parses captured JSON log output, skipping any line that is
// not a structured record. Callers run after the producing goroutines settled,
// so every line is a complete record.
func decodeStartupLog(raw string) []startupLogRecord {
	var records []startupLogRecord
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec startupLogRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		records = append(records, rec)
	}
	return records
}

// byApp finds the AppStat for name in a snapshot, or a zero value.
func byApp(fs []metrics.AppStat, name string) metrics.AppStat {
	for _, f := range fs {
		if f.App == name {
			return f
		}
	}
	return metrics.AppStat{}
}
