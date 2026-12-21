package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/redis/go-redis/v9"
	"log/slog"
	"relay/internal/dlq"
	"relay/internal/observability/metrics"
	"relay/internal/state"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/retry"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// --- loggers and polling ---

// waitFor polls cond until it holds or a generous deadline passes, so async
// removal goroutines are observed deterministically instead of by a fixed
// sleep. It is the single bounded-poll helper for this package. Unlike
// testutil.WaitFor it takes no description and uses a short 2ms tick plus a
// 5s budget, so it is kept local.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not reached before timeout")
}

// bufferLogger returns a logger that captures output into a buffer, so tests can
// assert on structured log lines (e.g. the panic log). It runs at DEBUG so
// nothing is filtered. The returned builder is NOT synchronized; callers must
// not feed a concurrently-running goroutine with it.
func bufferLogger() (*slog.Logger, *strings.Builder) {
	var b strings.Builder
	return slog.New(slog.NewTextHandler(&b, nil)), &b
}

// debugBufferLogger is like bufferLogger but at DEBUG level, so the runner's
// debug-level image-cleanup skip lines are captured too. The returned buffer is
// synchronized so concurrent async goroutines (e.g. the removal retry loop) and
// the test goroutine can share it race-free.
func debugBufferLogger() (*slog.Logger, *testutil.SyncBuffer) {
	b := &testutil.SyncBuffer{}
	return slog.New(slog.NewTextHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug})), b
}

// --- executors ---

// conformingCapture is the success value a conforming test executor reports:
// the manual path always requests capture, so a successful dispatch carries an
// explicit captured value (a JSON null is a value), while broker paths run
// uncaptured and report no result member.
func conformingCapture(captureResult bool) runtime.ExecutionResult {
	if !captureResult {
		return runtime.ExecutionResult{}
	}
	return runtime.ExecutionResult{Result: json.RawMessage("null"), HasResult: true}
}

// countingExecutor records how many times it was invoked and can be told to fail
// on demand, optionally holding each execution briefly so concurrent Handles
// interleave. It is the default Executor for tests that only care about call
// counts and success/failure.
type countingExecutor struct {
	mu    sync.Mutex
	calls int
	fail  bool
	// hold is how long Execute sleeps before returning. It is zero for most
	// tests; a non-zero value lets concurrent registry swaps or Handles overlap.
	hold time.Duration
}

func (f *countingExecutor) Execute(ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	f.mu.Lock()
	f.calls++
	fail := f.fail
	hold := f.hold
	f.mu.Unlock()
	if hold > 0 {
		if bounded, cancel := handlerDeadlineContext(ctx); cancel != nil {
			defer cancel()
			ctx = bounded
		}
		select {
		case <-time.After(hold):
		case <-ctx.Done():
			return runtime.ExecutionResult{}, ctx.Err()
		}
	}
	if fail {
		return runtime.ExecutionResult{}, fmt.Errorf("boom")
	}
	return conformingCapture(captureResult), nil
}

func (f *countingExecutor) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *countingExecutor) setFail(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = v
}

// captureExecutor records everything a test may want to inspect about the
// invocation's context and arguments: the injected RunMeta, the handler and
// event JSON, the per-invocation extra env, and the per-call capture flag.
// A handler mapped through setResult returns that raw JSON (with HasResult)
// when capture is requested, mirroring a conforming executor. Unused fields
// stay zero.
type captureExecutor struct {
	mu         sync.Mutex
	calls      int
	meta       runtime.RunMeta
	handlerCtx runtime.HandlerContext
	handler    string
	payload    []byte
	extraEnv   []string
	prepared   *runtime.Prepared
	captures   []bool
	results    map[string]string
}

func (e *captureExecutor) Execute(ctx context.Context, prepared *runtime.Prepared, handler string, eventJSON []byte, extraEnv []string, captureResult bool) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	e.calls++
	e.meta = runtime.RunMetaFrom(ctx)
	e.handlerCtx = runtime.HandlerContextFrom(ctx)
	e.handler = handler
	e.payload = append([]byte(nil), eventJSON...)
	e.extraEnv = append([]string(nil), extraEnv...)
	e.prepared = prepared
	e.captures = append(e.captures, captureResult)
	result := conformingCapture(captureResult)
	if raw, ok := e.results[handler]; ok && captureResult {
		result = runtime.ExecutionResult{
			Result:    json.RawMessage(raw),
			HasResult: true,
		}
	}
	e.mu.Unlock()
	return result, nil
}

// setResult maps a handler to the raw result JSON Execute returns when capture
// is requested, so manual-invocation tests can assert capture propagation and
// result ordering end to end.
func (e *captureExecutor) setResult(handler, raw string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.results == nil {
		e.results = map[string]string{}
	}
	e.results[handler] = raw
}

// gotCaptures returns the per-call capture flags observed by Execute.
func (e *captureExecutor) gotCaptures() []bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]bool(nil), e.captures...)
}

// gotPrepared returns the Prepared handle the executor was invoked with. The
// runner forwards the app's published handle unchanged, so the runtime's
// Execute (the single resource-resolution point) receives the same handle from
// every entry path.
func (e *captureExecutor) gotPrepared() *runtime.Prepared {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.prepared
}

func (e *captureExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func (e *captureExecutor) gotMeta() runtime.RunMeta {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.meta
}

func (e *captureExecutor) gotHandlerContext() runtime.HandlerContext {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.handlerCtx
}

func (e *captureExecutor) got() (string, []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.handler, append([]byte(nil), e.payload...)
}

func (e *captureExecutor) gotEnv() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.extraEnv...)
}

// errRemoveBoom is the canned failure returned by blockingExecutor's cleaner
// methods.
var errRemoveBoom = &removeBoomErr{}

type removeBoomErr struct{}

func (*removeBoomErr) Error() string { return "remove boom" }

// blockingExecutor implements both Executor and ImageCleaner. It records its
// Execute calls, can hold an invocation open until release closes (so tests can
// drive retirement, release, and concurrency without Docker), and carries the
// image-lifecycle knobs the retirement tests need. Every knob is optional: a
// zero value executes immediately and treats removals as successful.
type blockingExecutor struct {
	mu    sync.Mutex
	calls int

	// release, when non-nil, makes Execute signal entered once and then block
	// until release closes or the invocation context is done.
	release     chan struct{}
	entered     chan struct{}
	enteredOnce sync.Once

	// removed records every image successfully removed.
	removed []string
	// removeErr makes every RemoveImage fail.
	removeErr bool
	// removeErrCountdown, when > 0, makes the next that-many RemoveImage calls
	// fail while simultaneously marking the image referenced (the mid-removal
	// race the runner's re-consult classifies as a guarded skip).
	removeErrCountdown int
	// referenced reports, per image, whether a relay-owned container currently
	// references it.
	referenced map[string]bool
	// referenceCheckErr, when non-nil, makes every
	// ImageReferencedByManagedContainer call fail (unknown state).
	referenceCheckErr error
	// referenceCheckErrAfter, when > 0, lets that-many reference checks succeed
	// before referenceCheckErr takes effect. It models a reference check that
	// succeeds before a removal and fails on the post-failure re-consult.
	referenceCheckErrAfter int
	referenceChecks        int
	// removeErrIsShutdown, when true, makes RemoveImage and
	// ImageReferencedByManagedContainer fail with runtime.ErrManagerShuttingDown,
	// modelling a manager that has begun shutting down.
	removeErrIsShutdown bool
	// removeErrShutdownOnly makes ONLY RemoveImage fail with
	// runtime.ErrManagerShuttingDown while the reference check succeeds, so a test
	// can exercise the removal boundary's shutdown classification.
	removeErrShutdownOnly bool
	// gcCalls counts CleanupUnusedDependencies invocations.
	gcCalls int
	// gcErr makes CleanupUnusedDependencies fail.
	gcErr bool
	// tags is the AppImageTags table, keyed by app name.
	tags map[string][]string
}

// newBlockingExecutor builds a blockingExecutor whose entered channel exists up
// front, so a test's waitEntered cannot race the goroutine's Execute.
func newBlockingExecutor(release chan struct{}) *blockingExecutor {
	return &blockingExecutor{release: release, entered: make(chan struct{})}
}

func (f *blockingExecutor) Execute(ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	f.mu.Lock()
	f.calls++
	release, entered := f.release, f.entered
	f.mu.Unlock()
	if release == nil {
		return runtime.ExecutionResult{}, nil
	}
	if entered != nil {
		f.enteredOnce.Do(func() { close(entered) })
	}
	select {
	case <-release:
		return runtime.ExecutionResult{}, nil
	case <-ctx.Done():
		return runtime.ExecutionResult{}, ctx.Err()
	}
}

func (f *blockingExecutor) waitEntered() {
	<-f.entered
}

func (f *blockingExecutor) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *blockingExecutor) RemoveImage(_ context.Context, image string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.removeErrIsShutdown || f.removeErrShutdownOnly {
		return runtime.ErrManagerShuttingDown
	}
	if f.removeErr {
		return errRemoveBoom
	}
	if f.removeErrCountdown > 0 {
		f.removeErrCountdown--
		if f.referenced == nil {
			f.referenced = map[string]bool{}
		}
		f.referenced[image] = true
		return errRemoveBoom
	}
	f.removed = append(f.removed, image)
	return nil
}

func (f *blockingExecutor) ImageReferencedByManagedContainer(_ context.Context, image string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.referenceChecks++
	if f.removeErrIsShutdown {
		return false, runtime.ErrManagerShuttingDown
	}
	if f.referenceCheckErr != nil && f.referenceChecks > f.referenceCheckErrAfter {
		return false, f.referenceCheckErr
	}
	return f.referenced[image], nil
}

// setReferenced mutates whether a container references image.
func (f *blockingExecutor) setReferenced(image string, v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.referenced[image] = v
}

// setRemoveErr toggles whether RemoveImage fails, so a test can let a failed
// removal succeed on a later re-drive.
func (f *blockingExecutor) setRemoveErr(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removeErr = v
}

// referenceChecksCount returns how many managed-container reference checks have
// run, so a test can prove a coalesced drive ran none.
func (f *blockingExecutor) referenceChecksCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.referenceChecks
}

func (f *blockingExecutor) AppImageTags(_ context.Context, name string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tags == nil {
		return nil, nil
	}
	return append([]string(nil), f.tags[name]...), nil
}

func (f *blockingExecutor) CleanupUnusedDependencies(_ context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gcCalls++
	if f.gcErr {
		return 0, errRemoveBoom
	}
	return 0, nil
}

func (f *blockingExecutor) gcCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gcCalls
}

func (f *blockingExecutor) removedImages() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.removed...)
}

// ctxAwareExecutor blocks until the handler timeout carried on the invocation
// context elapses (or the context itself is done) and returns that error, so a
// test can observe the handler deadline the runtime would enforce at dispatch.
type ctxAwareExecutor struct{}

func (ctxAwareExecutor) Execute(ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	if bounded, cancel := handlerDeadlineContext(ctx); cancel != nil {
		defer cancel()
		ctx = bounded
	}
	<-ctx.Done()
	return runtime.ExecutionResult{}, ctx.Err()
}

// handlerDeadlineContext models the runtime's dispatch-time handler deadline
// from the execution timeout value, so a fake executor observes the handler
// timeout rather than the invocation's wider wall-clock backstop. A nil cancel
// means no handler timeout was carried and ctx is returned unchanged.
func handlerDeadlineContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout, ok := runtime.ExecutionTimeoutFrom(ctx)
	if !ok {
		return ctx, nil
	}
	return context.WithTimeout(ctx, timeout)
}

// --- prepared-app builders ---

// fnSpec captures the configurable parts of a prepared app so the builders
// below can share one construction path.
type fnSpec struct {
	name        string
	image       string
	runtime     string
	rules       []app.EventRule
	schedules   []app.Schedule
	concurrency int
	env         map[string]string
	secrets     map[string]app.SecretRef
}

// buildFn assembles a prepared app from spec. The runtime defaults to
// nodejs24.x so ServiceEntry and rule resolution behave like production.
func buildFn(spec fnSpec, exec Executor) *PreparedApp {
	if spec.runtime == "" {
		spec.runtime = "nodejs24.x"
	}
	if spec.image == "" {
		spec.image = "x"
	}
	return NewPrepared(
		app.App{
			Name: spec.name,
			Template: &app.Template{
				Runtime:     spec.runtime,
				Concurrency: spec.concurrency,
				Events:      spec.rules,
				Schedules:   spec.schedules,
				Env:         spec.env,
				Secrets:     spec.secrets,
			},
		},
		&runtime.Prepared{Name: spec.name, Image: spec.image},
		exec,
	)
}

// alwaysMatchRule is a single any-event rule with the default retry count.
func alwaysMatchRule(timeout time.Duration) app.EventRule {
	return app.EventRule{Handler: "index.run", Pattern: app.Pattern{}, Timeout: timeout, Retries: retry.DefaultRetries}
}

// newFn builds a prepared app with no rules, used by registry-only tests.
func newFn(t *testing.T, name string) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{name: name}, &countingExecutor{hold: time.Millisecond})
}

// alwaysMatchFn builds an app whose single rule matches any event and
// carries the default retry count.
func alwaysMatchFn(t *testing.T, name string, executor Executor) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{name: name, rules: []app.EventRule{alwaysMatchRule(time.Second)}}, executor)
}

// unavailableMatchFn builds an UNAVAILABLE prepared app whose single rule
// matches any event. Unlike a removed app (absent from the registry), it is
// configured and matching but cannot run because its image is not built, so the
// matched-but-unavailable event path is exercisable. The template is present so
// matching (not a nil-template guard) drives the outcome.
func unavailableMatchFn(t *testing.T, name string) *PreparedApp {
	t.Helper()
	return NewUnavailable(app.App{
		Name: name,
		Template: &app.Template{
			Runtime: "nodejs24.x",
			Events:  []app.EventRule{alwaysMatchRule(time.Second)},
		},
	})
}

// fp is a valid, always-matching prepared app whose executor doubles as an
// ImageCleaner so the runner's resolver finds it.
func fpClean(t *testing.T, name, image string, exec Executor) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{name: name, image: image, rules: []app.EventRule{alwaysMatchRule(time.Second)}}, exec)
}

// retirementImages are the two image references the runner's image-retirement
// tests use. The registry PUBLISHES currentImage (the app's live generation)
// while the tests retire retiredImage (the superseded version), mirroring
// production: the reconciler puts the new image into the registry BEFORE it
// retires the old one, so a retired image is never one the registry serves.
// Retiring an image the registry does serve is (correctly) cancelled, which is
// pinned separately by TestRetireImageCancelledForServedImage.
const (
	currentImage = "relay-app-a:new"
	retiredImage = "relay-app-a:old"
)

// newRetirementRunner builds a runner for app "a" whose registry serves
// currentImage, so retiredImage can be retired exactly as production does. exec
// must implement ImageCleaner (the retirement capability).
func newRetirementRunner(t *testing.T, exec Executor, logger *slog.Logger) *Runner {
	t.Helper()
	return NewWithMetrics([]*PreparedApp{fpClean(t, "a", currentImage, exec)}, logger, nil)
}

// holdImage models a stale pre-swap snapshot's use of the superseded
// image at the refcount boundary: the registry no longer serves retiredImage, so
// a real Handle could not pick it up, but an execution admitted before the swap
// still holds it. It is the honest way for a unit test to hold an image that the
// registry does not serve.
func holdImage(r *Runner, image string) { r.refs.acquire(image) }

// releaseImage drops a reference held by holdImage.
func releaseImage(r *Runner, image string) { r.refs.release(image) }

// fnWithTimeout builds a prepared app whose single rule matches any event
// and carries the given handler timeout and the default retry count.
func fnWithTimeout(t *testing.T, name string, timeout time.Duration, executor Executor) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{name: name, rules: []app.EventRule{alwaysMatchRule(timeout)}}, executor)
}

// fnWithRetries builds a prepared app whose single rule matches any event
// and carries the given retry count (additional attempts after the first).
func fnWithRetries(t *testing.T, name string, retries int, executor Executor) *PreparedApp {
	t.Helper()
	rule := alwaysMatchRule(time.Second)
	rule.Retries = retries
	return buildFn(fnSpec{name: name, rules: []app.EventRule{rule}}, executor)
}

// fnWithConcurrency builds an always-matching app with the given template
// concurrency (0 = unparsed/default in the runner).
func fnWithConcurrency(t *testing.T, name string, concurrency int, executor Executor) *PreparedApp {
	t.Helper()
	rule := alwaysMatchRule(time.Second)
	rule.Retries = 0
	return buildFn(fnSpec{name: name, concurrency: concurrency, rules: []app.EventRule{rule}}, executor)
}

// fnWithEnv builds a prepared app whose template carries env and secrets.
func fnWithEnv(t *testing.T, name string, executor Executor, env map[string]string, secrets map[string]app.SecretRef) *PreparedApp {
	t.Helper()
	rule := alwaysMatchRule(0)
	return buildFn(fnSpec{name: name, rules: []app.EventRule{rule}, env: env, secrets: secrets}, executor)
}

// schedFn returns a prepared app with an empty schedule-entry rule set but
// that still carries the runtime/template the InvokeHandler path reads. Its
// schedule entry carries the given timeout and a zero retry count (a schedule
// whose retries are unset, so the first failure exhausts).
func schedFn(t *testing.T, name string, executor Executor, scheduleTimeout time.Duration) *PreparedApp {
	t.Helper()
	return schedFnRetries(t, name, executor, scheduleTimeout, 0)
}

// schedFnRetries returns a prepared app with a single schedule entry for
// handler "index.run" (schedule name "sched") carrying the given timeout and
// retry count.
func schedFnRetries(t *testing.T, name string, executor Executor, scheduleTimeout time.Duration, retries int) *PreparedApp {
	t.Helper()
	rule := alwaysMatchRule(scheduleTimeout)
	return buildFn(fnSpec{
		name:  name,
		rules: []app.EventRule{rule},
		schedules: []app.Schedule{{
			Name:     "sched",
			Handler:  "index.run",
			Cron:     "0 3 * * *",
			Location: time.UTC,
			Timeout:  scheduleTimeout,
			Retries:  retries,
		}},
	}, executor)
}

// --- fake invocation state ---

// fakeInvocationState is an in-memory InvocationState for runner tests,
// avoiding a Redis dependency. It records which invocations have completed,
// which are protected by an active running deadline or a retry backoff, and
// which are exhausted, mirroring the real brokerredis.invocationState semantics
// (TryStart/RecordFailure/MarkComplete/MarkExhausted/IsTerminal) including the
// per-claim (attempt + token) compare-and-set identity.
type fakeInvocationState struct {
	mu        sync.Mutex
	done      map[string]bool
	marks     []string
	running   map[string]time.Time // invocation -> running deadline
	nextAt    map[string]time.Time // invocation -> next-attempt deadline
	exhausted map[string]int       // invocation -> attempts
	attempts  map[string]int       // invocation -> highest attempt started
	// claimTokens records the token of the claim currently owning each
	// invocation's active marker, so a stale transition can be refused exactly
	// like the real store's token CAS.
	claimTokens map[string]string
	// tokenSeq makes each generated claim token unique within a test.
	tokenSeq int
	// classified records whether the one-time logical-event classification has
	// been claimed (the fake is bound to one message per test).
	classified bool
	// classifyErr, when non-nil, is returned by ClaimClassification so the
	// fail-closed classification path is exercisable.
	classifyErr error
	// startErr, when non-nil, is returned by TryStart so the ambiguous-claim
	// (leave pending, no handler execution) path is exercisable.
	startErr error
	// scheduleDesc is the pinned schedule admission descriptor for this message,
	// or nil when none is pinned. It models the reserved scheduleField: it is
	// written once, atomically with the first successful schedule admission, and
	// is never changed while the message is recoverable.
	scheduleDesc *brokerredis.ScheduleDescriptor
	// rejection models the reserved scheduleRejectionField: a terminal
	// pre-admission rejection (invalid or obsolete) recorded by the rejection
	// boundary. A non-none value makes the message un-admittable, exactly like the
	// real reservation.
	rejection brokerredis.ScheduleRejection
	now       func() time.Time
	// failures records the backoff passed to RecordFailure, for tests to assert
	// the retry schedule.
	failures []time.Duration
	// traces records the compact lineage passed to RecordTrace, keyed by
	// invocation, so tests can assert persisted retry lineage.
	traces map[string]string
}

func newFakeInvocationState() *fakeInvocationState {
	return &fakeInvocationState{
		done:        map[string]bool{},
		running:     map[string]time.Time{},
		nextAt:      map[string]time.Time{},
		exhausted:   map[string]int{},
		attempts:    map[string]int{},
		claimTokens: map[string]string{},
		traces:      map[string]string{},
		now:         time.Now,
	}
}

// setClock overrides the fake's clock so tests can freeze or advance time.
func (p *fakeInvocationState) setClock(now func() time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.now = now
}

// advance moves the fake's clock forward by d, so a retry backoff or running
// deadline that has not yet elapsed can be made to expire. Successive advances
// accumulate.
func (p *fakeInvocationState) advance(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	prev := p.now
	p.now = func() time.Time { return prev().Add(d) }
}

func (p *fakeInvocationState) IsComplete(invocation string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.done[invocation]
}

func (p *fakeInvocationState) MarkComplete(invocation string, claim brokerredis.InvocationClaim) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Exhaustion is terminal and is never downgraded by a completion.
	if p.exhausted[invocation] > 0 {
		return false
	}
	// Idempotent: an already-complete invocation is a successful no-op.
	if p.done[invocation] {
		return true
	}
	// CAS on the claim identity: only the current claim owner may complete.
	if p.claimTokens[invocation] != claim.Token {
		return false
	}
	p.done[invocation] = true
	delete(p.running, invocation)
	delete(p.nextAt, invocation)
	delete(p.claimTokens, invocation)
	p.marks = append(p.marks, invocation)
	return true
}

// TryStart claims the invocation for a new execution unless it is complete,
// exhausted, or protected by an active running deadline or retry backoff. It
// generates a fresh claim token on a winning claim so a later stale attempt can
// be refused by the token CAS. A configured startErr models an ambiguous claim
// (Redis/transport error): the call reports the error and claims nothing.
func (p *fakeInvocationState) TryStart(invocation string, timeout time.Duration) (started bool, claim brokerredis.InvocationClaim, wait time.Duration, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.startErr != nil {
		return false, brokerredis.InvocationClaim{}, 0, p.startErr
	}
	if p.done[invocation] {
		return false, brokerredis.InvocationClaim{}, 0, nil
	}
	if n, ok := p.exhausted[invocation]; ok {
		return false, brokerredis.InvocationClaim{Attempt: n}, 0, nil
	}
	if dl, ok := p.running[invocation]; ok && p.now().Before(dl) {
		return false, brokerredis.InvocationClaim{Attempt: p.attempts[invocation]}, dl.Sub(p.now()), nil
	}
	if dl, ok := p.nextAt[invocation]; ok && p.now().Before(dl) {
		return false, brokerredis.InvocationClaim{Attempt: p.attempts[invocation]}, dl.Sub(p.now()), nil
	}
	attempt := p.attempts[invocation] + 1
	p.attempts[invocation] = attempt
	p.tokenSeq++
	token := fmt.Sprintf("tok-%d", p.tokenSeq)
	p.claimTokens[invocation] = token
	p.running[invocation] = p.now().Add(timeout)
	return true, brokerredis.InvocationClaim{Attempt: attempt, Token: token}, 0, nil
}

// ScheduleDescriptor returns the pinned schedule admission descriptor, or
// ok=false when none is pinned, mirroring the reserved scheduleField read.
func (p *fakeInvocationState) ScheduleDescriptor() (brokerredis.ScheduleDescriptor, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.scheduleDesc == nil {
		return brokerredis.ScheduleDescriptor{}, false
	}
	return *p.scheduleDesc, true
}

// TryStartScheduled models the atomic schedule admission plus the rejection
// boundary: it pins the caller's descriptor on the first successful admission
// (only if none is pinned) and adopts a descriptor already pinned by another
// delivery. When the caller can propose nothing (a non-none rejection) it models
// reserveScheduleRejection: it refuses the rejection if a descriptor is already
// pinned (admission-first: adopt it), returns an already-reserved kind, or
// records the reservation (rejection-first) so a later admission is refused. It
// mirrors the real handle's bounded adoption loop, including the conflict/adopt
// path, so runner tests exercise the same single-winner semantics.
func (p *fakeInvocationState) TryStartScheduled(
	desc brokerredis.ScheduleDescriptor,
	protectionMargin time.Duration,
	rejection brokerredis.ScheduleRejection,
	invocationFor func(brokerredis.ScheduleDescriptor) string,
) (brokerredis.ScheduleAdmission, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.startErr != nil {
		return brokerredis.ScheduleAdmission{}, p.startErr
	}
	if rejection != brokerredis.ScheduleRejectionNone {
		// Rejection path.
		if p.rejection != brokerredis.ScheduleRejectionNone {
			return brokerredis.ScheduleAdmission{Rejected: true, Rejection: p.rejection}, nil
		}
		if p.scheduleDesc == nil {
			// A no-descriptor invocation marker: an admitted invocation always
			// beats a rejection. Complete the real terminal disposition (or keep
			// pending for an active marker).
			if adm, ok := p.markerAdmission(); ok {
				return adm, nil
			}
			p.rejection = rejection
			return brokerredis.ScheduleAdmission{Rejected: true, Rejection: rejection}, nil
		}
		// Admission-first: a descriptor is already pinned, so the rejection is
		// refused and the pinned descriptor adopted.
		desc = *p.scheduleDesc
	}
	// A reservation (from any earlier delivery) makes the message un-admittable.
	if p.rejection != brokerredis.ScheduleRejectionNone {
		return brokerredis.ScheduleAdmission{Rejected: true, Rejection: p.rejection}, nil
	}
	if p.scheduleDesc != nil && desc != *p.scheduleDesc {
		// A descriptor is pinned by an earlier delivery: it always wins. Adopt it.
		desc = *p.scheduleDesc
	}
	invocation := invocationFor(desc)
	// Reuse the TryStart marker semantics (complete/exhausted/protected/eligible).
	if p.done[invocation] {
		return brokerredis.ScheduleAdmission{Claim: brokerredis.InvocationClaim{}, Descriptor: desc}, nil
	}
	if n, ok := p.exhausted[invocation]; ok {
		return brokerredis.ScheduleAdmission{Claim: brokerredis.InvocationClaim{Attempt: n}, Descriptor: desc}, nil
	}
	if dl, ok := p.running[invocation]; ok && p.now().Before(dl) {
		return brokerredis.ScheduleAdmission{Claim: brokerredis.InvocationClaim{Attempt: p.attempts[invocation]}, Wait: dl.Sub(p.now()), Descriptor: desc}, nil
	}
	if dl, ok := p.nextAt[invocation]; ok && p.now().Before(dl) {
		return brokerredis.ScheduleAdmission{Claim: brokerredis.InvocationClaim{Attempt: p.attempts[invocation]}, Wait: dl.Sub(p.now()), Descriptor: desc}, nil
	}
	// Eligible: pin (first admission) and claim.
	if p.scheduleDesc == nil {
		pinned := desc
		p.scheduleDesc = &pinned
	}
	attempt := p.attempts[invocation] + 1
	p.attempts[invocation] = attempt
	p.tokenSeq++
	token := fmt.Sprintf("tok-%d", p.tokenSeq)
	p.claimTokens[invocation] = token
	p.running[invocation] = p.now().Add(desc.Timeout + protectionMargin)
	return brokerredis.ScheduleAdmission{
		Started:    true,
		Claim:      brokerredis.InvocationClaim{Attempt: attempt, Token: token},
		Descriptor: desc,
	}, nil
}

// ReserveScheduleRejection models the reserve-only rejection boundary used by an
// app-absent replica: it records the terminal rejection when the message has no
// pinned descriptor and no invocation marker, honors an existing reservation, and
// reports the no-descriptor marker's disposition otherwise — InFlight (keep
// pending) for an active marker or a pinned descriptor admitted by another
// delivery, ExhaustedInvocations for a legacy exhausted marker (DLQ then ACK),
// and a zero admission for a legacy "ok" marker (ACK). It never claims or starts
// an invocation.
func (p *fakeInvocationState) ReserveScheduleRejection(kind brokerredis.ScheduleRejection) (brokerredis.ScheduleAdmission, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.startErr != nil {
		return brokerredis.ScheduleAdmission{}, p.startErr
	}
	if p.rejection != brokerredis.ScheduleRejectionNone {
		return brokerredis.ScheduleAdmission{Rejected: true, Rejection: p.rejection}, nil
	}
	// Classify any invocation marker first, whether or not a descriptor is pinned:
	// a pinned descriptor can accompany a terminal marker (a current-version
	// delivery pinned + claimed, then completed/exhausted before its ACK/DLQ).
	if adm, ok := p.markerAdmission(); ok {
		return adm, nil
	}
	if p.scheduleDesc != nil {
		// A pinned descriptor with no marker: another delivery admitted the
		// occurrence and its attempt is not terminal. Keep pending.
		return brokerredis.ScheduleAdmission{InFlight: true}, nil
	}
	p.rejection = kind
	return brokerredis.ScheduleAdmission{Rejected: true, Rejection: kind}, nil
}

// markerAdmission classifies the fake's no-descriptor invocation markers exactly
// like the reserve scan: an ACTIVE marker (running / retry backoff) wins and keeps
// the message pending; otherwise a legacy exhausted marker is reported as the
// still-owed ExhaustedInvocations (sorted for determinism); otherwise a legacy
// "ok" marker is a zero admission (ACK). ok=false means no marker exists.
func (p *fakeInvocationState) markerAdmission() (brokerredis.ScheduleAdmission, bool) {
	if len(p.running) > 0 || len(p.nextAt) > 0 {
		return brokerredis.ScheduleAdmission{InFlight: true}, true
	}
	if len(p.exhausted) > 0 {
		invocations := make([]string, 0, len(p.exhausted))
		for inv := range p.exhausted {
			invocations = append(invocations, inv)
		}
		sort.Strings(invocations)
		ex := make([]brokerredis.ExhaustedInvocation, 0, len(invocations))
		for _, inv := range invocations {
			app, handler, ok := strings.Cut(inv, "/")
			if !ok || app == "" || handler == "" {
				continue
			}
			ex = append(ex, brokerredis.ExhaustedInvocation{App: app, Handler: handler, Attempts: p.exhausted[inv]})
		}
		if len(ex) > 0 {
			return brokerredis.ScheduleAdmission{ExhaustedInvocations: ex}, true
		}
		// An unattributable exhausted marker: never DLQ it; keep pending.
		return brokerredis.ScheduleAdmission{InFlight: true}, true
	}
	if len(p.done) > 0 {
		return brokerredis.ScheduleAdmission{}, true
	}
	return brokerredis.ScheduleAdmission{}, false
}

// RecordFailure records the retry backoff for a failed attempt, gating the
// invocation until now+backoff. The claim is accepted as a compare-and-set
// guard mirroring the real store: a terminal invocation (complete/exhausted) or
// a stale owner (a token other than the one currently owning the active marker)
// is a no-op returning false.
func (p *fakeInvocationState) RecordFailure(invocation string, claim brokerredis.InvocationClaim, backoff time.Duration) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Terminal invocations are never re-opened by a stale failure.
	if p.done[invocation] || p.exhausted[invocation] > 0 {
		return false
	}
	// Only the token owner of the current claim may record a failure; a stale
	// owner (a newer claim already owns the marker) is a no-op, mirroring the
	// script's attempt+token CAS.
	if p.claimTokens[invocation] != claim.Token {
		return false
	}
	p.failures = append(p.failures, backoff)
	delete(p.running, invocation)
	p.nextAt[invocation] = p.now().Add(backoff)
	return true
}

// MarkExhausted records that the invocation's attempts are exhausted, CASed on
// the claim identity. It returns false when the claim is stale or the marker is
// already terminal.
func (p *fakeInvocationState) MarkExhausted(invocation string, claim brokerredis.InvocationClaim) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done[invocation] || p.exhausted[invocation] > 0 {
		return false
	}
	if p.claimTokens[invocation] != claim.Token {
		return false
	}
	delete(p.running, invocation)
	delete(p.nextAt, invocation)
	delete(p.claimTokens, invocation)
	p.exhausted[invocation] = claim.Attempt
	return true
}

// IsTerminal reports whether the invocation is complete or exhausted.
func (p *fakeInvocationState) IsTerminal(invocation string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.done[invocation] || p.exhausted[invocation] > 0
}

// ClaimClassification mirrors the Redis HSETNX claim: the first call claims the
// logical-event classification, every later call (a redelivery) does not. The
// fake is bound to one message per test, so a single flag is the faithful model.
func (p *fakeInvocationState) ClaimClassification() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.classifyErr != nil {
		return false, p.classifyErr
	}
	if p.classified {
		return false, nil
	}
	p.classified = true
	return true, nil
}

// runningDeadline returns the persisted running deadline for an invocation, for
// tests to inspect the fake's internals.
func (p *fakeInvocationState) runningDeadline(invocation string) (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	dl, ok := p.running[invocation]
	return dl, ok
}

// TraceReference returns the compact lineage recorded for the invocation by its
// most recent attempt, mirroring the real reserved sibling field.
func (p *fakeInvocationState) TraceReference(invocation string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.traces[invocation]
}

// RecordTrace persists the invocation's current-attempt lineage without
// disturbing its lifecycle state, mirroring the real reserved sibling field.
func (p *fakeInvocationState) RecordTrace(invocation, lineage string) {
	if lineage == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.traces[invocation] = lineage
}

// eventEnv is a self-contained event-path integration harness: a real consumer
// (with the real runner's Handle) on a unixnano-unique stream/group, with the
// production PostgreSQL DLQ store wired on a fresh per-test schema.
type eventEnv struct {
	t        *testing.T
	client   *redis.Client
	stream   string
	group    string
	dlqStore dlq.Store
	pg       *state.State
	ctx      context.Context
	cancel   func()
	c        *brokerredis.Consumer
	done     chan struct{}
	errCh    chan error
}

// newEventEnv builds the harness but does not start consuming; the caller wires
// the handler via start.
func newEventEnv(t *testing.T) *eventEnv {
	t.Helper()
	return newEventEnvWith(t, 0, nil)
}

// newEventEnvWith is newEventEnv with an explicit local buffer capacity
// (ConsumerConfig.MaxBufferedEvents; 0 applies the stream default of 16) and an
// optional metrics registry so a test can observe the live buffered_events
// gauge. It is a test-only setup seam; the production consumer is unchanged. The
// Redis client is the fail-fast one owned by testutil.RequireRedis; its cleanup
// closes the client after this harness's own key cleanup has run.
func newEventEnvWith(t *testing.T, maxBufferedEvents int, m *metrics.Registry) *eventEnv {
	t.Helper()
	return newEventEnvWithDLQ(t, maxBufferedEvents, m, nil)
}

// newEventEnvWithDLQ lets a caller decorate the DLQ store the consumer is wired
// with (e.g. a fail-injecting wrapper). decorate may be nil.
func newEventEnvWithDLQ(t *testing.T, maxBufferedEvents int, m *metrics.Registry, decorate func(dlq.Store) dlq.Store) *eventEnv {
	t.Helper()
	cli := testutil.RequireRedis(t)
	cctx, cancel := context.WithCancel(context.Background())
	prefix := fmt.Sprintf("evitest-%d", time.Now().UnixNano())
	streamName := prefix + "-stream"
	groupName := prefix + "-group"
	// The durable DLQ store: fresh per-test PostgreSQL schema, exactly the
	// production wiring (newStreamConsumer wires the state handle).
	pg := testutil.NewState(t)
	dlqStore := dlq.Store(pg)
	if decorate != nil {
		dlqStore = decorate(pg)
	}
	c := brokerredis.NewConsumer(brokerredis.ConsumerConfig{
		Client:            cli,
		Stream:            streamName,
		Group:             groupName,
		Consumer:          prefix + "-consumer",
		Log:               testutil.DiscardLogger(),
		MinPendingIdle:    300 * time.Millisecond,
		ReclaimInterval:   200 * time.Millisecond,
		Block:             300 * time.Millisecond,
		MaxBufferedEvents: maxBufferedEvents,
		Metrics:           m,
		DLQStore:          dlqStore,
	})
	if err := c.EnsureGroup(cctx); err != nil {
		cancel()
		t.Fatalf("ensure group: %v", err)
	}
	e := &eventEnv{
		t:        t,
		client:   cli,
		stream:   streamName,
		group:    groupName,
		dlqStore: dlqStore,
		pg:       pg,
		ctx:      cctx,
		cancel:   cancel,
		c:        c,
	}
	t.Cleanup(e.cleanup)
	return e
}

func (e *eventEnv) cleanup() {
	// Cancel FIRST, then wait for the consumer goroutine to actually exit.
	e.cancel()
	if e.done != nil {
		select {
		case <-e.done:
		case <-time.After(5 * time.Second):
		}
	}
	cctx := context.Background()
	_ = e.client.Del(cctx, e.stream, "relay:stream-group-generation:"+e.stream+":"+e.group).Err()
	// Best-effort removal of this env's invocation-state keys. The stream/group
	// names contain no ':' or '%', so a percent-encoding pass would be identity
	// and a direct prefix scan is safe and bounded to this env.
	var cursor uint64
	for {
		keys, next, err := e.client.Scan(cctx, cursor, "relay:invocation:"+e.stream+":*", 100).Result()
		if err != nil {
			break
		}
		if len(keys) > 0 {
			_ = e.client.Del(cctx, keys...).Err()
		}
		if next == 0 {
			break
		}
		cursor = next
	}
	// The client is owned by testutil.RequireRedis, whose cleanup closes it after
	// this cleanup (t.Cleanup is LIFO).
}

// runningValue encodes a persisted running marker carrying the given absolute
// deadline and attempt, with a valid opaque lowercase-hex claim token. It lets a
// test seed the exact state a process crash after a confirmed TryStart leaves
// behind (the handler never entered).
func runningValue(deadline time.Time, attempt int) string {
	return "running:" + strconv.FormatInt(deadline.UnixMilli(), 10) +
		":" + strconv.Itoa(attempt) + ":" + strings.Repeat("a", 32)
}

func (e *eventEnv) start(handler brokerredis.Handler) {
	e.t.Helper()
	e.done = make(chan struct{})
	e.errCh = make(chan error, 1)
	go func() {
		defer close(e.done)
		e.errCh <- e.c.Consume(e.ctx, handler)
	}()
}

// xadd writes an event to this env's stream (the external producer shape: the
// payload travels in `value`) and returns its ID.
func (e *eventEnv) xadd(event string) string {
	e.t.Helper()
	id, err := e.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: e.stream,
		Values: map[string]any{"value": event},
	}).Result()
	if err != nil {
		e.t.Fatalf("xadd: %v", err)
	}
	return id
}

// pending reports the retry count and presence of a message in the group PEL.
func (e *eventEnv) pending(msgID string) (retry int64, ok bool) {
	entries, err := e.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: e.stream,
		Group:  e.group,
		Start:  "-",
		End:    "+",
		Count:  100,
	}).Result()
	if err != nil {
		return 0, false
	}
	for _, pe := range entries {
		if pe.ID == msgID {
			return pe.RetryCount, true
		}
	}
	return 0, false
}

// dlqEntry returns the durable DLQ entry whose source message ID is msgID, and
// whether it exists. When a message produces several entries (one per exhausted
// invocation) it returns the first in write order; use dlqEntries to inspect
// them all.
func (e *eventEnv) dlqEntry(msgID string) (dlq.Entry, bool) {
	entries := e.dlqEntries(msgID)
	if len(entries) == 0 {
		return dlq.Entry{}, false
	}
	return entries[0], true
}

// dlqEntries returns every DLQ entry whose source message ID is msgID, in write
// order. Per-invocation DLQ means one message can produce several entries. A
// store read error fails loudly: the DLQ assertions are meaningless without
// their rows.
func (e *eventEnv) dlqEntries(msgID string) []dlq.Entry {
	entries, err := e.dlqStore.ListDLQEntries(context.Background())
	if err != nil {
		e.t.Fatalf("list DLQ entries: %v", err)
	}
	var out []dlq.Entry
	for _, entry := range entries {
		if entry.SourceMessageID == msgID {
			out = append(out, entry)
		}
	}
	return out
}

// invocationKey returns the invocation-state hash key for a message.
func (e *eventEnv) invocationKey(msgID string) string {
	return "relay:invocation:" + e.stream + ":" + e.group + ":" + msgID
}

func (e *eventEnv) stateField(msgID, invocation string) (string, error) {
	return e.client.HGet(context.Background(), e.invocationKey(msgID), invocation).Result()
}

// isRetained reports whether the message's invocation-state hash has been
// switched to terminal retention: still present, carrying the reserved terminal
// marker, and holding a positive retention TTL. This is the post-ACK contract
// that replaced the old eager delete.
func (e *eventEnv) isRetained(msgID string) bool {
	key := e.invocationKey(msgID)
	v, err := e.client.HGet(context.Background(), key, "__terminal").Result()
	if err != nil || v != "1" {
		return false
	}
	d, err := e.client.PTTL(context.Background(), key).Result()
	return err == nil && d > 0
}

// eventually polls pred until it holds, failing with what on timeout.
func (e *eventEnv) eventually(what string, pred func() bool) {
	e.t.Helper()
	testutil.WaitFor(e.t, 10*time.Second, what, pred)
}
