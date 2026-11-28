package runtime

import (
	"context"
	"errors"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
	"relay/internal/testutil"
	"strings"
	"sync"
	"testing"
	"time"
)

// raceGate is a deterministic one-shot entry/release pair used to park a
// scripted daemon call at a precise point. entered closes when the call is first
// observed; the caller releases it (or the request context ends, so a wedged test
// cannot leak the goroutine past its bound).
type raceGate struct {
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
}

func newRaceGate() *raceGate {
	return &raceGate{entered: make(chan struct{}), release: make(chan struct{})}
}

// wait blocks until the gate's daemon call is observed. The timeout is a deadlock
// failure bound only: on success the signal is delivered by the scripted daemon at
// the exact request entry, never by a delay.
func (g *raceGate) wait(t *testing.T, what string) {
	t.Helper()
	select {
	case <-g.entered:
	case <-deadlockGuard(t):
		t.Fatalf("%s was never entered", what)
	}
}

// releaseAll unblocks the gate exactly once; it is safe to defer on every path.
func (g *raceGate) releaseAll() { g.releaseOnce.Do(func() { close(g.release) }) }

// parked blocks the calling scripted request until the test releases the gate or
// the request context ends. It is called from a route's onRequest after the gate
// has been signaled.
func (g *raceGate) parked(req *http.Request) {
	select {
	case <-g.release:
	case <-req.Context().Done():
	}
}

// inProcessDepCoordinator is the explicit TEST-ONLY implementation of
// DependencyImageCoordinator used by unit tests with scripted Docker: its
// authority is process-local deliberately, because those tests exercise one
// process and no other process shares their fake daemon. It mirrors the same
// contract semantics as the production State-backed coordinator: counted
// shared use leases, one exclusive GC hold, non-blocking GC acquisition
// (refused with acquired=false), idempotent Release, and context-aware
// (already-cancelled context grants nothing).
//
// Every dep-bearing unit test obtains coordination explicitly — through
// newLifecycleManager (which installs one per test unless a shared one is
// passed) or by direct assignment to Manager.depCoord. A unit test must never
// rely on managers being silently uncoordinated: dep-bearing Prepare and
// dependency GC fail closed without a coordinator.
type inProcessDepCoordinator struct {
	mu   sync.Mutex
	uses map[string]int
	gc   map[string]bool

	// useAcquired and gcAttempts observe coordination traffic for
	// fail-closed/busy assertions without touching production seams.
	useAcquired int
	gcAttempts  int
	gcAcquired  int
}

func newInProcessDepCoordinator() *inProcessDepCoordinator {
	return &inProcessDepCoordinator{
		uses: map[string]int{},
		gc:   map[string]bool{},
	}
}

func (c *inProcessDepCoordinator) AcquireUse(
	ctx context.Context, depRef string,
) (DependencyImageLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gc[depRef] {
		return nil, errTestDepBusy
	}
	c.uses[depRef]++
	c.useAcquired++
	return &inProcessDepLease{c: c, ref: depRef}, nil
}

func (c *inProcessDepCoordinator) TryAcquireGC(
	ctx context.Context, depRef string,
) (DependencyImageLease, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gcAttempts++
	if c.gc[depRef] || c.uses[depRef] > 0 {
		return nil, false, nil
	}
	c.gc[depRef] = true
	c.gcAcquired++
	return &inProcessDepLease{c: c, ref: depRef, gc: true}, true, nil
}

// gcHeld reports whether an exclusive GC lease is currently admitted (used by
// tests to pin skip/sweep decisions without reaching into map internals).
func (c *inProcessDepCoordinator) gcHeld(depRef string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gc[depRef]
}

// useHeld reports whether any shared use lease is currently admitted.
func (c *inProcessDepCoordinator) useHeld(depRef string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.uses[depRef] > 0
}

// newLifecycleManager builds a Manager directly (no daemon required) whose
// Dockerfile builds are rooted in lifecycle. Its wiring: a scripted client,
// a logger, a container cache, the lifecycle context, and — see below — an
// explicit test dependency-image coordinator.
// newLifecycleManager constructs a Manager wired to the supplied Docker client
// and installs an explicit TEST-ONLY in-process dependency-image coordinator,
// so every dep-bearing preparation and dependency GC in this test coordinates
// rather than failing closed by omission. When one test drives SEVERAL
// managers over the SAME dependency layer, pass one already-installed
// coordinator (coordOf) in the optional coords argument: all managers in the
// test then share one authority.
func newLifecycleManager(
	t *testing.T,
	cli *client.Client,
	lifecycle context.Context,
	coords ...*inProcessDepCoordinator,
) *Manager {
	t.Helper()
	coord := newInProcessDepCoordinator()
	if len(coords) > 0 && coords[0] != nil {
		coord = coords[0]
	}
	m := &Manager{
		log:        testutil.DiscardLogger(),
		cli:        cli,
		nodeID:     "test-host",
		lifecycle:  lifecycle,
		containers: newContainerCache(),
		depCoord:   coord,
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// stubAuthProvider is a RegistryAuthProvider returning a fixed encoded header
// for every reference; it records what it was asked about. An empty encoded
// value means "resolved to anonymous access", like a registryauth.Store
// without configured credentials.
type stubAuthProvider struct {
	encoded  string
	err      error
	requests []string
}

func (s *stubAuthProvider) EncodedAuthFor(_ context.Context, imageRef string) (string, error) {
	s.requests = append(s.requests, imageRef)
	if s.err != nil {
		return "", s.err
	}
	return s.encoded, nil
}

// counters is a convenience snapshot of the acquire/discard counters for fn.
func acquireCount(reg *metrics.Registry, fn, outcome string) int64 {
	return reg.CounterLabels(metrics.MetricRuntimeContainerAcquires, acquireLabels(fn, outcome))
}

// deadlockGuard arms that bound, trimmed to just inside the test's own deadline
// when one exists. A negative bound (deadline already within the margin) fires
// immediately and still fails with the wait's focused message rather than a
// blanket package timeout.
func deadlockGuard(t *testing.T) <-chan time.Time {
	bound := deadlockGuardBound
	if deadline, ok := t.Deadline(); ok {
		if remaining := time.Until(deadline) - deadlockGuardDeadlineMargin; remaining < bound {
			bound = remaining
		}
	}
	return time.After(bound)
}

// errTestDepBusy is the test coordinator's retryable-busy error (the
// in-memory counterpart of state.ErrDependencyImageBusy, which the test
// coordinator must not import — it is a State-package error).
var errTestDepBusy = errors.New("test dependency image coordinator: busy")

// gc/gui helpers wrap types below; see inProcessDepLease.
type inProcessDepLease struct {
	c   *inProcessDepCoordinator
	ref string
	gc  bool

	mu       sync.Mutex
	released bool
}

func (l *inProcessDepLease) Verify(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return errors.New("test dependency image lease lost: released")
	}
	l.c.mu.Lock()
	defer l.c.mu.Unlock()
	if l.gc {
		if !l.c.gc[l.ref] {
			return errors.New("test dependency image lease lost: GC hold gone")
		}
		return nil
	}
	if l.c.uses[l.ref] <= 0 {
		return errors.New("test dependency image lease lost: use gone")
	}
	return nil
}

func (l *inProcessDepLease) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true
	c := l.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if l.gc {
		delete(c.gc, l.ref)
	} else {
		if uses := c.uses[l.ref]; uses > 1 {
			c.uses[l.ref] = uses - 1
		} else {
			delete(c.uses, l.ref)
		}
	}
	return nil
}

// acquireLabels is the app+outcome label set for a runtime acquire read.
func acquireLabels(name, outcome string) []metrics.Label {
	return []metrics.Label{{Name: "app", Value: name}, {Name: "outcome", Value: outcome}}
}

// deadlockGuardBound is the failure bound for runtime concurrency-test waits.
// Each signal is closed deterministically at an exact production boundary, so
// the bound only turns a stuck preparation or lost signal into a focused
// failure. It sits far above normal CI scheduling latency, which a fixed 2s
// bound misreported as a deadlock under contention. Never use it as a pacing
// delay or shrink it to a latency expectation.
const deadlockGuardBound = 30 * time.Second

// deadlockGuardDeadlineMargin keeps a wait's guard just inside the test's own
// deadline, so a genuinely stuck wait still reports its focused message before
// go test panics the whole package at that deadline.
const deadlockGuardDeadlineMargin = time.Second

// nodeHandlerFixture stages a dependency-less Node handler app: template.yaml
// parsed exactly as the loader would produce it (so the handler participates in
// planning) plus the index.js source.
func nodeHandlerFixture(t *testing.T, name string) (string, app.App) {
	t.Helper()
	dir := t.TempDir()
	templateYAML := "runtime: nodejs24.x\nevents:\n  - handler: index.handler\n    pattern:\n      status: [COMPLETED]\n"
	writeFixtureFile(t, dir, "template.yaml", templateYAML)
	tmpl, err := app.ParseTemplate([]byte(templateYAML))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	writeNodeTestFile(t, dir, "index.js", "export function handler(event, context) { return 1; }\n")
	return dir, app.App{Name: name, Dir: dir, Template: tmpl}
}

// writeFixtureFile writes one fixture file into dir, failing the test on error.
func writeFixtureFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// writeNodeTestFile writes a file under dir, failing the test on error. It is the
// unit-test (no integration build tag) counterpart of integration_helpers'
// writeFile, which is compiled only under -tags=integration.
func writeNodeTestFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// fpOf computes the app fingerprint for dir, failing the test on error.
func fpOf(t *testing.T, dir string) string {
	t.Helper()
	f, err := app.Fingerprint(dir)
	if err != nil {
		t.Fatalf("function fingerprint: %v", err)
	}
	return f
}

// assertBaselineTmpVolume checks Relay's always-present /tmp anonymous volume.
func assertBaselineTmpVolume(t *testing.T, mounts []mount.Mount) {
	t.Helper()
	m, ok := mountAt(mounts, tmpVolumeTarget)
	if !ok {
		t.Fatalf("baseline mounts = %v, want an anonymous volume at %s", mounts, tmpVolumeTarget)
	}
	if m.Type != mount.TypeVolume || m.Source != "" || m.ReadOnly || m.VolumeOptions != nil {
		t.Errorf("baseline /tmp mount = %+v, want an anonymous writable volume without options", m)
	}
}

// expectedPinnedDependencyRef derives the content-addressed dependency image
// reference an app CURRENTLY resolves to under a selection, with the exact
// production helpers (lookup -> engine Plan -> snapshot ->
// dependencyFingerprintFrom). It fails the test when the app declares no
// dependency layer.
func expectedPinnedDependencyRef(t *testing.T, fn app.App, sel imageSelection) string {
	t.Helper()
	if fn.Template == nil {
		t.Fatalf("function %q has no template", fn.Name)
	}
	spec, err := lookup(fn.Template.Runtime)
	if err != nil {
		t.Fatalf("lookup %q: %v", fn.Template.Runtime, err)
	}
	eng, err := engineFor(spec)
	if err != nil {
		t.Fatalf("engine for %q: %v", fn.Template.Runtime, err)
	}
	p, err := eng.Plan(spec, fn.Dir, templateHandlers(fn))
	if err != nil {
		t.Fatalf("plan %q: %v", fn.Name, err)
	}
	if p.Deps.IsZero() {
		t.Fatalf("function %q declares no dependency layer", fn.Name)
	}
	snap, err := snapshotDependency(fn.Dir, p.Deps)
	if err != nil {
		t.Fatalf("snapshot %q: %v", fn.Name, err)
	}
	defer snap.release()
	fp, err := dependencyFingerprintFrom(arch, platform, spec, p.Deps, snap, sel)
	if err != nil {
		t.Fatalf("dependency fingerprint %q: %v", fn.Name, err)
	}
	return depImageRef(fp)
}

// failedBuildIntermediateIDs extracts the classic-builder intermediate
// containers a FAILED build RETAINS, processing the propagated stream text as
// ordered lines. It records every ID a "Running in <id>" line STARTS, in first
// appearance order, case-normalized and deduplicated. A "Removed intermediate
// container <id>" line retires ONLY a started ID whose exact normalized value it
// names and only when that start was already seen, so a removal can never
// suppress a candidate whose start line comes later (or that was never started
// at all). The returned IDs are therefore started-minus-subsequently-removed:
// the daemon removes each successful step's container as the build proceeds, so
// a late failure propagates a stream naming already-deleted containers; those
// are not leftovers, and probing them would falsely report a missing required
// intermediate. Both full and truncated (12+ hex) IDs are accepted, and
// association is exact normalized equality, never a prefix match. Only the
// builder's two recognizable phrases are matched — never arbitrary hex
// substrings of step content — so the returned IDs are the daemon's own debug
// leftovers of THE failed build, and inspecting them (exact-ID probe) is what
// distinguishes a REQUIRED missing intermediate (its NotFound must fail the
// test) from any unrelated container's absence on a shared daemon. A stream
// with no removal lines yields every started ID, so a build that retained all
// of them is preserved.
func failedBuildIntermediateIDs(errText string) []string {
	var (
		started []string
		seen    = map[string]bool{}
		removed = map[string]bool{}
	)
	for line := range strings.SplitSeq(errText, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if m := removedIntermediateID.FindStringSubmatch(line); m != nil {
			id := strings.ToLower(m[1])
			// Retire only an already-started ID: a removal line is meaningful
			// solely for a container this stream started earlier.
			if seen[id] {
				removed[id] = true
			}
			continue
		}
		if m := runningInIntermediateID.FindStringSubmatch(line); m != nil {
			id := strings.ToLower(m[1])
			if !seen[id] {
				seen[id] = true
				started = append(started, id)
			}
		}
	}
	var out []string
	for _, id := range started {
		if !removed[id] {
			out = append(out, id)
		}
	}
	return out
}

// hasEntry reports whether a K=V slice carries the exact name=value entry.
func hasEntry(entries []string, want string) bool {
	for _, entry := range entries {
		if entry == want {
			return true
		}
	}
	return false
}

// pythonHandlerFixture stages a Python handler app; withRequirements adds the
// dependency manifest so the app declares a dependency layer. The template is
// parsed exactly as the loader would produce it, so its handlers participate in
// planning.
func pythonHandlerFixture(t *testing.T, dir, name string, withRequirements bool) app.App {
	t.Helper()
	templateYAML := "runtime: python3.14\nevents:\n  - handler: handler.run\n    pattern:\n      status: [COMPLETED]\n"
	writeFixtureFile(t, dir, "template.yaml", templateYAML)
	tmpl, err := app.ParseTemplate([]byte(templateYAML))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	writeFixtureFile(t, dir, "handler.py", "def run(event, context):\n    print('ok')\n")
	if withRequirements {
		writeFixtureFile(t, dir, "requirements.txt", "six==1.16.0\n")
	}
	return app.App{Name: name, Dir: dir, Template: tmpl}
}

// spanRecorder pairs the in-memory exporter with the provider so tests can
// force-flush before reading. It installs the provider through the production
// Setup seam (restoring globals on cleanup); runtime package tests are not
// parallel, so the global swap is race-free.
type spanRecorder struct {
	exp      *tracetest.InMemoryExporter
	provider *tracing.Provider
}

func withSpanRecorder(t *testing.T) *spanRecorder {
	t.Helper()
	// The production Setup honors OTEL_SDK_DISABLED; clear it so an ambient
	// value in the test environment cannot disable the injected exporter.
	t.Setenv("OTEL_SDK_DISABLED", "")
	prev := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	exp := tracetest.NewInMemoryExporter()
	provider, err := tracing.Setup(context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil)), tracing.WithExporter(exp))
	if err != nil {
		t.Fatalf("tracing.Setup: %v", err)
	}
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(prev)
		otel.SetTextMapPropagator(prevProp)
	})
	return &spanRecorder{exp: exp, provider: provider}
}

func (r *spanRecorder) spans(t *testing.T) tracetest.SpanStubs {
	t.Helper()
	if err := r.provider.ForceFlush(context.Background()); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}
	return r.exp.GetSpans()
}

// mountAt returns the mount at target, if any.
func mountAt(mounts []mount.Mount, target string) (mount.Mount, bool) {
	for _, m := range mounts {
		if m.Target == target {
			return m, true
		}
	}
	return mount.Mount{}, false
}

// removedIntermediateID matches one classic-builder stream LINE that REMOVES a
// previously started intermediate container: "Removed intermediate container
// <id>", optionally with the daemon's " ---> " prefix. It is line-anchored for
// the same reason as runningInIntermediateID. A FAILED removal instead prints
// "Removing intermediate container <id>: <err>" — different phrase, and the
// container was not removed, so it stays a retained leftover.
var removedIntermediateID = regexp.MustCompile(`^[ \t]*(?:--->[ \t]+)?Removed intermediate container ([0-9a-fA-F]{12,})[ \t]*$`)

// runningInIntermediateID matches one classic-builder stream LINE that STARTS
// an intermediate container: the bare "Running in <id>" form or the daemon's
// " ---> Running in <id>" prefix form. The phrase is anchored to the whole line
// so stray hex or text elsewhere in step output can never be mistaken for an
// ID, and the ID must be at least 12 hex characters (the daemon's truncated
// form, up to a full container ID).
var runningInIntermediateID = regexp.MustCompile(`^[ \t]*(?:--->[ \t]+)?Running in ([0-9a-fA-F]{12,})[ \t]*$`)
