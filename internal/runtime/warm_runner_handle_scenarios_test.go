//go:build !integration && !e2e

package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/schedule"
	"relay/internal/testutil"
)

// These scenarios drive production Runner.Handle / InvokeOccurrence /
// InvokeApp / ReplayDLQ through the real runtime.Manager and containerCache
// (WarmRunnerHarness) with fake containers. Every step is channel/barrier
// driven: the only time.After uses are deadlock guards.

const scenarioDrainGuard = 60 * time.Second

// scenarioRule matches events whose "kind" field equals kind.
func scenarioRule(kind, handler string) app.EventRule {
	lit := &app.Literal{Value: kind}
	return app.EventRule{
		Handler: handler,
		Pattern: app.Pattern{
			"kind": {Alternatives: []app.Alternative{{Literal: lit}}},
		},
		Timeout: 30 * time.Second,
		Retries: app.DefaultRetries,
	}
}

// scenarioApp assembles a prepared app with explicit concurrency, rules, and
// schedules against the harness Manager as executor.
func scenarioApp(
	name, image string, concurrency int,
	rules []app.EventRule, schedules []app.Schedule, exec runner.Executor,
) *runner.PreparedApp {
	return runner.NewPrepared(
		app.App{
			Name: name,
			Template: &app.Template{
				Runtime:     "nodejs24.x",
				Concurrency: concurrency,
				Events:      rules,
				Schedules:   schedules,
			},
		},
		&runtime.Prepared{
			Name: name, Image: image, Fingerprint: "fp-" + name,
			Concurrency: concurrency,
		},
		exec,
	)
}

// scenarioContainers records blocking fake containers for release barriers.
type scenarioContainers struct {
	mu   sync.Mutex
	list []*runtime.WarmTestContainer
}

func (s *scenarioContainers) add(c *runtime.WarmTestContainer) {
	s.mu.Lock()
	s.list = append(s.list, c)
	s.mu.Unlock()
}

func (s *scenarioContainers) releaseAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.list {
		c.Release()
	}
}

// blockingContainerBuilder is the harness container builder returned by
// newBlockingContainerBuilder. It creates blocking containers for the first
// blockLimit creates and forwards each such container's first entry to the
// entered channel. Later creates return nil, so the harness substitutes a
// non-blocking container; no watcher is spawned for those, because a
// non-blocking container's Entered channel is nil and receiving from it
// would block forever. Each watcher also selects on done, so a blocking
// container that is created but never invoked (for example one evicted
// while idle, or abandoned by a failing barrier assertion) cannot leak its
// goroutine once the owning test registers close as a cleanup.
type blockingContainerBuilder struct {
	rec       *scenarioContainers
	entered   chan<- *runtime.WarmTestContainer
	remaining atomic.Int64
	done      chan struct{}
	closeOnce sync.Once

	// mu guards closed so watchers.Add cannot race close's watchers.Wait.
	mu       sync.Mutex
	closed   bool
	watchers sync.WaitGroup
}

// newBlockingContainerBuilder returns a builder whose first blockLimit
// creates are blocking containers watched for their first entry, so a drain
// after a barrier can never stall on a later create. The fake container's
// entry buffer is deep because later durable waves legitimately re-enter an
// already-released watched container while the one-shot watcher only
// consumes the first entry. Callers must register close with t.Cleanup to
// deterministically join every watcher goroutine.
func newBlockingContainerBuilder(
	blockLimit int64, rec *scenarioContainers,
	entered chan<- *runtime.WarmTestContainer,
) *blockingContainerBuilder {
	b := &blockingContainerBuilder{
		rec:     rec,
		entered: entered,
		done:    make(chan struct{}),
	}
	b.remaining.Store(blockLimit)
	return b
}

func (b *blockingContainerBuilder) build(string, int) *runtime.WarmTestContainer {
	if b.remaining.Add(-1) < 0 {
		// Harness fallback: a non-blocking container whose Entered channel
		// is nil. Never spawn a watcher for it.
		return nil
	}
	c := runtime.NewBlockingWarmTestContainer(16)
	b.rec.add(c)
	enteredCh := c.Entered()
	if enteredCh == nil {
		return c
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return c
	}
	b.watchers.Add(1)
	b.mu.Unlock()
	go func() {
		defer b.watchers.Done()
		select {
		case <-enteredCh:
		case <-b.done:
			return
		}
		select {
		case b.entered <- c:
		case <-b.done:
		}
	}()
	return c
}

// close stops every watcher and waits for it to exit. It is idempotent and
// safe to register with t.Cleanup immediately after construction.
func (b *blockingContainerBuilder) close() {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.closeOnce.Do(func() { close(b.done) })
	b.watchers.Wait()
}

// scenarioDump records complete pool evidence before a fatal assertion so a
// rare interleaving can be diagnosed from the failure log alone.
func scenarioDump(
	t *testing.T, h *runtime.WarmRunnerHarness, appNames ...string,
) {
	t.Helper()
	t.Logf("diag: creations=%d warm=%d reserved=%d",
		h.Creations(), h.WarmUsage(), h.ReservedIdleCandidates())
	for _, appName := range appNames {
		if snap, ok := h.Manager().PoolSnapshot(appName); ok {
			t.Logf("diag %s: idle=%d busy=%d containers=%d cold=%d discarded=%d warmAcquires=%d",
				appName, snap.Idle, snap.Busy, snap.Containers,
				snap.ColdStarts, snap.Discarded, snap.WarmAcquires)
		}
		for i, c := range h.Containers(appName) {
			t.Logf("diag %s[%d]: calls=%d dead=%v reasons=%v",
				appName, i, c.Calls(), c.Dead(), c.DiscardReasons())
		}
	}
}

// waitScenarioEntered collects n first-entry signals.
func waitScenarioEntered(
	t *testing.T, entered <-chan *runtime.WarmTestContainer, n int, what string,
) []*runtime.WarmTestContainer {
	t.Helper()
	got := make([]*runtime.WarmTestContainer, 0, n)
	for len(got) < n {
		select {
		case c := <-entered:
			got = append(got, c)
		case <-time.After(warmCascadeGuard):
			t.Fatalf("deadlock guard: %d/%d %s entered", len(got), n, what)
		}
	}
	return got
}

type scenarioEntryWait struct {
	app     string
	entered <-chan struct{}
}

// waitScenarioEntries collects one entry signal from each listed
// container, returning the apps in entry order.
func waitScenarioEntries(
	t *testing.T, waits []scenarioEntryWait, what string,
) []string {
	t.Helper()
	remaining := append([]scenarioEntryWait(nil), waits...)
	enteredApps := make([]string, 0, len(waits))
	for len(remaining) > 0 {
		cases := make([]reflect.SelectCase, len(remaining)+1)
		for i, w := range remaining {
			cases[i] = reflect.SelectCase{
				Dir:  reflect.SelectRecv,
				Chan: reflect.ValueOf(w.entered),
			}
		}
		cases[len(remaining)] = reflect.SelectCase{
			Dir:  reflect.SelectRecv,
			Chan: reflect.ValueOf(time.After(warmCascadeGuard)),
		}
		idx, _, _ := reflect.Select(cases)
		if idx == len(remaining) {
			missing := make([]string, 0, len(remaining))
			for _, w := range remaining {
				missing = append(missing, w.app)
			}
			t.Fatalf("deadlock guard: entered %v, missing %v (%s)",
				enteredApps, missing, what)
		}
		enteredApps = append(enteredApps, remaining[idx].app)
		remaining = append(remaining[:idx], remaining[idx+1:]...)
	}
	return enteredApps
}

// requireNoExtraEntered fails when one more container entry is observable.
// It is only sound while every entered container is still blocked (so all
// execution slots are held) and every watcher has already reported.
func requireNoExtraEntered(
	t *testing.T, entered <-chan *runtime.WarmTestContainer, what string,
) {
	t.Helper()
	select {
	case <-entered:
		t.Fatalf("extra concurrent execution entered %s beyond the barrier", what)
	default:
	}
}

func scenarioSnapshots(
	t *testing.T, h *runtime.WarmRunnerHarness, appNames ...string,
) map[string]runtime.PoolSnapshot {
	t.Helper()
	snapshots := make(map[string]runtime.PoolSnapshot, len(appNames))
	for _, appName := range appNames {
		snap, ok := h.Manager().PoolSnapshot(appName)
		if !ok {
			t.Fatalf("pool snapshot for %s missing", appName)
		}
		snapshots[appName] = snap
	}
	return snapshots
}

func scenarioEvicted(
	h *runtime.WarmRunnerHarness, appNames ...string,
) (count int, byApp map[string]int) {
	byApp = map[string]int{}
	for _, appName := range appNames {
		for _, c := range h.Containers(appName) {
			if len(c.DiscardReasons()) > 0 {
				count++
				byApp[appName]++
			}
		}
	}
	return count, byApp
}

func scenarioNames(prefix string, n int) []string {
	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("%s-%02d", prefix, i)
	}
	return names
}

// requireInvocationExecutedOnce asserts one durable claim completed with no
// failure or exhaustion recorded against state.
func requireInvocationExecutedOnce(
	t *testing.T, state *warmCascadeInvocationState, inv, label string,
) {
	t.Helper()
	attempts, failures, exhausted := state.footprint(inv)
	if attempts != 1 || failures != 0 || exhausted != 0 ||
		!state.IsComplete(inv) {
		t.Errorf("%s %s durable footprint = attempts %d failures %d "+
			"exhausted %d complete=%v, want 1/0/0/true",
			label, inv, attempts, failures, exhausted, state.IsComplete(inv))
	}
}

// requirePerMessageExecutions asserts every logical message executed every
// listed app's handler exactly once under that message's own state.
func requirePerMessageExecutions(
	t *testing.T, states []*warmCascadeInvocationState,
	appNames []string, handler, label string,
) {
	t.Helper()
	for msg, state := range states {
		for _, appName := range appNames {
			requireInvocationExecutedOnce(t, state,
				appName+"/"+handler,
				fmt.Sprintf("%s message %d", label, msg))
		}
	}
}

func scenarioContainerCalls(
	h *runtime.WarmRunnerHarness, appName string,
) int {
	calls := 0
	for _, c := range h.Containers(appName) {
		calls += c.Calls()
	}
	return calls
}

// scenarioEnteredApps maps entered containers back to their owning apps in
// first-entry order, without duplicates.
func scenarioEnteredApps(
	h *runtime.WarmRunnerHarness,
	entered []*runtime.WarmTestContainer, appNames []string,
) []string {
	owner := make(map[*runtime.WarmTestContainer]string)
	for _, appName := range appNames {
		for _, c := range h.Containers(appName) {
			owner[c] = appName
		}
	}
	seen := make(map[string]bool)
	var apps []string
	for _, c := range entered {
		appName, ok := owner[c]
		if !ok {
			continue
		}
		if !seen[appName] {
			seen[appName] = true
			apps = append(apps, appName)
		}
	}
	return apps
}

// perMessageDeliveries runs count concurrent durable deliveries and
// redrives a delivery whenever its Handle call returns pending. Wakeups are
// Handle returns only: there is no polling and no sleeping.
//
// Invocation-state ownership mirrors production: each logical message owns
// an independent state instance, all handlers matched by that one message
// share it, and a redelivery of the same message reuses it (see launch).
// Distinct logical messages must never share completion, attempt, failure,
// or exhaustion records. newSharedStateDeliveries is the deliberate
// duplicate-delivery counterpart: every message index shares one state, as
// repeated deliveries of one logical message would.
type perMessageDeliveries struct {
	runner    *runner.Runner
	kind      string
	count     int
	states    []*warmCascadeInvocationState
	results   chan deliveryOutcome
	inFlight  []bool
	remaining int
	redrives  int
}

type deliveryOutcome struct {
	idx int
	err error
}

func newPerMessageDeliveries(
	r *runner.Runner, kind string, count int,
) *perMessageDeliveries {
	states := make([]*warmCascadeInvocationState, count)
	for i := range states {
		states[i] = newWarmCascadeInvocationState()
	}
	return &perMessageDeliveries{
		runner:    r,
		kind:      kind,
		count:     count,
		states:    states,
		results:   make(chan deliveryOutcome, count),
		inFlight:  make([]bool, count),
		remaining: count,
	}
}

func newSharedStateDeliveries(
	r *runner.Runner, state *warmCascadeInvocationState, kind string, count int,
) *perMessageDeliveries {
	d := newPerMessageDeliveries(r, kind, count)
	for i := range d.states {
		d.states[i] = state
	}
	return d
}

func (d *perMessageDeliveries) launch(i int) {
	d.inFlight[i] = true
	state := d.states[i]
	go func() {
		ctx := invocation.WithState(context.Background(), state)
		err := d.runner.Handle(ctx, fmt.Sprintf("%s-msg-%02d", d.kind, i),
			map[string]any{"kind": d.kind})
		d.results <- deliveryOutcome{idx: i, err: err}
	}()
}

func (d *perMessageDeliveries) launchAll() {
	for i := 0; i < d.count; i++ {
		d.launch(i)
	}
}

// drain reaps delivery results until every delivery succeeds, redriving
// pending deliveries on each observed completion. Optional diag callbacks run
// before a stall is fatalled, so a hang reports live pool evidence.
func (d *perMessageDeliveries) drain(t *testing.T, diag ...func()) int {
	t.Helper()
	stall := func(format string, args ...any) {
		for _, report := range diag {
			report()
		}
		t.Helper()
		t.Fatalf(format, args...)
	}
	deadline := time.Now().Add(scenarioDrainGuard)
	for d.remaining > 0 {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			stall("drain guard: %d deliveries still pending after %d redrives",
				d.remaining, d.redrives)
		}
		select {
		case res := <-d.results:
			d.inFlight[res.idx] = false
			switch {
			case res.err == nil:
				d.remaining--
			case errors.Is(res.err, invocation.ErrInvocationNotEligible):
				d.redrives++
				if d.redrives > 4096 {
					stall("delivery %d still pending after %d redrives",
						res.idx, d.redrives)
				}
				d.launch(res.idx)
			default:
				t.Fatalf("delivery %d failed: %v", res.idx, res.err)
			}
		case <-time.After(remaining):
			stall("drain guard: %d deliveries still pending after %d redrives",
				d.remaining, d.redrives)
		}
	}
	return d.redrives
}

// runScenarioDurableDelivery drives one durable Handle delivery to
// completion, redriving the same state and message ID whenever the
// delivery returns pending. Wakeups are Handle returns only: there is no
// polling and no sleeping.
func runScenarioDurableDelivery(
	t *testing.T, r *runner.Runner, state *warmCascadeInvocationState,
	kind, msgID string,
) {
	t.Helper()
	ctx := invocation.WithState(context.Background(), state)
	for redrives := 0; ; redrives++ {
		done := make(chan error, 1)
		go func() {
			done <- r.Handle(ctx, msgID, map[string]any{"kind": kind})
		}()
		err := waitWarmCascadeHandle(t, done)
		if err == nil {
			return
		}
		if !errors.Is(err, invocation.ErrInvocationNotEligible) {
			t.Fatalf("durable Handle %s = %v, want nil", msgID, err)
		}
		if redrives >= 4096 {
			t.Fatalf("delivery %s still pending after %d redrives",
				msgID, redrives)
		}
	}
}

// Steady state: ten apps, budget ten, global concurrency 8, per-app 2, sixteen buffered
// concurrent durable deliveries over ten handlers per event, one seeded
// compatible container per app, no avoidable churn in steady state.
func TestRunnerHandleTenAppsBudgetTenSteadyStateNoChurn(t *testing.T) {
	const (
		appCount    = 10
		deliveries  = 16
		globalLimit = 8
		warmBudget  = 10
	)
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg,
		globalLimit, warmBudget)
	t.Cleanup(func() { _ = h.Manager().Close() })

	rec := &scenarioContainers{}
	t.Cleanup(rec.releaseAll)
	entered := make(chan *runtime.WarmTestContainer, appCount)
	builder := newBlockingContainerBuilder(appCount, rec, entered)
	t.Cleanup(builder.close)
	h.SetContainerBuilder(builder.build)

	appNames := scenarioNames("t8-app", appCount)
	t.Cleanup(func() {
		if t.Failed() {
			scenarioDump(t, h, appNames...)
		}
	})
	apps := make([]*runner.PreparedApp, 0, appCount)
	prepared := make(map[string]*runtime.Prepared, appCount)
	for _, appName := range appNames {
		prep := warmCascadePrepared(appName, "img-"+appName)
		prepared[appName] = prep
		apps = append(apps,
			warmCascadePreparedApp(appName, "all", prep, h.Manager()))
	}

	// Given: one compatible container seeded per app through the real pool.
	for _, appName := range appNames {
		if _, err := h.SeedPool(prepared[appName]); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
	}
	if got := h.Creations(); got != warmBudget {
		t.Fatalf("seeded creations = %d, want %d", got, warmBudget)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Fatalf("seeded warm usage = %d, want %d", got, warmBudget)
	}
	for _, appName := range appNames {
		if got := len(h.Containers(appName)); got != 1 {
			t.Fatalf("%s seeded containers = %d, want 1", appName, got)
		}
		if c := h.Containers(appName)[0]; c.Calls() != 0 {
			t.Fatalf("%s seed calls = %d, want 0 (seed never invokes)",
				appName, c.Calls())
		}
	}

	r := runner.NewWithMetrics(apps, testutil.DiscardLogger(), reg)
	r.SetMaxConcurrentInvocations(globalLimit)

	// When: sixteen independent durable deliveries race, each message with
	// its own invocation state shared only by its ten handlers.
	dr := newPerMessageDeliveries(r, "all", deliveries)
	distinctStates := make(map[*warmCascadeInvocationState]bool, deliveries)
	for _, state := range dr.states {
		if distinctStates[state] {
			t.Fatalf("logical messages share an invocation state")
		}
		distinctStates[state] = true
	}
	dr.launchAll()

	// Then: exactly globalLimit executions run concurrently on seeded
	// containers; no ninth can start while every slot is held.
	firstWave := waitScenarioEntered(t, entered, globalLimit,
		"steady-state executions at the global cap")
	requireNoExtraEntered(t, entered, "the global concurrency cap")
	if got := h.Creations(); got != warmBudget {
		t.Fatalf("creations at the parallel barrier = %d, want %d "+
			"(no cold create in covered steady state)", got, warmBudget)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Fatalf("warm usage at the barrier = %d, want %d", got, warmBudget)
	}
	enteredApps := scenarioEnteredApps(h, firstWave, appNames)
	if len(enteredApps) != globalLimit {
		t.Fatalf("distinct apps at the barrier = %v, want %d seeded "+
			"containers busy", enteredApps, globalLimit)
	}
	snapshots := scenarioSnapshots(t, h, appNames...)
	busy, idle := 0, 0
	for _, appName := range appNames {
		busy += snapshots[appName].Busy
		idle += snapshots[appName].Idle
		if snapshots[appName].Busy > 2 {
			t.Fatalf("%s busy at the barrier = %d, want at most the "+
				"per-app concurrency 2", appName, snapshots[appName].Busy)
		}
	}
	if busy != globalLimit || idle != warmBudget-globalLimit {
		t.Fatalf("pool at barrier busy=%d idle=%d, want busy=%d idle=%d",
			busy, idle, globalLimit, warmBudget-globalLimit)
	}

	// When: every blocking container is released, the deliveries drain.
	rec.releaseAll()
	redrives := dr.drain(t)

	// Then: 16 messages x 10 handlers = 160 distinct successful
	// executions, coverage, accounting, and zero avoidable churn.
	requirePerMessageExecutions(t, dr.states, appNames, "index.run",
		"steady state")
	if got := h.Creations(); got != warmBudget {
		t.Errorf("final creations = %d, want %d (no replacement cascade)",
			got, warmBudget)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Errorf("final warm usage = %d, want %d", got, warmBudget)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Errorf("final reserved idle candidates = %d, want 0", got)
	}
	evicted, evictedByApp := scenarioEvicted(h, appNames...)
	if evicted != 0 {
		t.Errorf("confirmed evictions = %v, want none", evictedByApp)
	}
	snapshots = scenarioSnapshots(t, h, appNames...)
	distribution := make(map[string]int, appCount)
	warmAcquires := int64(0)
	for _, appName := range appNames {
		snap := snapshots[appName]
		warmAcquires += snap.WarmAcquires
		if snap.Idle != 1 || snap.Busy != 0 || snap.Containers != 1 {
			t.Errorf("%s final pool idle=%d busy=%d containers=%d, want 1/0/1",
				appName, snap.Idle, snap.Busy, snap.Containers)
		}
		if snap.Discarded != 0 {
			t.Errorf("%s discards = %d, want 0", appName, snap.Discarded)
		}
		if snap.ColdStarts != 1 {
			t.Errorf("%s cold starts = %d, want 1 (the seed)",
				appName, snap.ColdStarts)
		}
		if snap.WarmAcquires != deliveries {
			t.Errorf("%s warm acquires = %d, want %d (one seeded reuse "+
				"per independent message)", appName, snap.WarmAcquires,
				deliveries)
		}
		distribution[appName] = snap.Idle
		requireWarmCascadeDemandClear(t, h, appName)
		if got := scenarioContainerCalls(h, appName); got != deliveries {
			t.Errorf("%s container calls = %d, want %d executions "+
				"(one per independent message)", appName, got, deliveries)
		}
	}
	t.Logf("steady state: messages=%d handlersPerMessage=%d "+
		"executions=%d perApp=%d maxConcurrent=%d coldAfterSeed=%d "+
		"warmAcquires=%d evictions=%d warm=%d redrives=%d "+
		"enteredAtBarrier=%v distribution=%v",
		deliveries, appCount, deliveries*appCount, deliveries, globalLimit,
		h.Creations()-warmBudget, warmAcquires, evicted, h.WarmUsage(),
		redrives, enteredApps, distribution)
}

// Cold convergence: the same ten-app competing scenario from an empty pool.
func TestRunnerHandleColdStartConvergesFromEmptyPool(t *testing.T) {
	const (
		appCount    = 10
		deliveries  = 16
		globalLimit = 8
		warmBudget  = 10
	)
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg,
		globalLimit, warmBudget)
	t.Cleanup(func() { _ = h.Manager().Close() })

	rec := &scenarioContainers{}
	t.Cleanup(rec.releaseAll)
	entered := make(chan *runtime.WarmTestContainer, globalLimit)
	builder := newBlockingContainerBuilder(globalLimit, rec, entered)
	t.Cleanup(builder.close)
	h.SetContainerBuilder(builder.build)

	appNames := scenarioNames("t9-app", appCount)
	t.Cleanup(func() {
		if t.Failed() {
			scenarioDump(t, h, appNames...)
		}
	})
	apps := make([]*runner.PreparedApp, 0, appCount)
	for _, appName := range appNames {
		prep := warmCascadePrepared(appName, "img-"+appName)
		apps = append(apps,
			warmCascadePreparedApp(appName, "all", prep, h.Manager()))
	}
	r := runner.NewWithMetrics(apps, testutil.DiscardLogger(), reg)
	r.SetMaxConcurrentInvocations(globalLimit)

	// Given: an empty pool. When: sixteen independent durable deliveries
	// race, each with its own invocation state.
	dr := newPerMessageDeliveries(r, "all", deliveries)
	distinctStates := make(map[*warmCascadeInvocationState]bool, deliveries)
	for _, state := range dr.states {
		if distinctStates[state] {
			t.Fatalf("logical messages share an invocation state")
		}
		distinctStates[state] = true
	}
	dr.launchAll()

	// Then: parallel cold creation fills exactly the global cap.
	firstWave := waitScenarioEntered(t, entered, globalLimit,
		"parallel cold creations")
	requireNoExtraEntered(t, entered, "the global concurrency cap during cold start")
	if got := h.Creations(); got != globalLimit {
		t.Fatalf("creations at the cold-start barrier = %d, want %d",
			got, globalLimit)
	}
	if got := h.WarmUsage(); got != globalLimit {
		t.Fatalf("warm usage at the cold-start barrier = %d, want %d",
			got, globalLimit)
	}
	enteredApps := scenarioEnteredApps(h, firstWave, appNames)
	// Apps untouched so far have no pool yet; a missing snapshot at the
	// barrier is evidence they have not been admitted, not a failure.
	busyTotal := 0
	for _, appName := range appNames {
		snap, ok := h.Manager().PoolSnapshot(appName)
		if !ok {
			continue
		}
		busyTotal += snap.Busy
		if snap.Busy > 2 {
			t.Fatalf("%s busy at the cold-start barrier = %d, want at "+
				"most the per-app concurrency 2", appName, snap.Busy)
		}
	}
	if busyTotal != globalLimit {
		t.Fatalf("busy at the cold-start barrier = %d, want %d",
			busyTotal, globalLimit)
	}

	// When: the first wave is released, convergence completes.
	rec.releaseAll()
	redrives := dr.drain(t)

	// Then: 160 distinct successful executions with per-message state
	// isolation. Cold fill below the bound may scale an admitted app to
	// its per-app clip before every app owns a replica, and at the bound
	// only surplus idle replicas are evictable, so convergence asserts the
	// designed contract: the bound holds, every create is matched by a
	// recorded eviction, each app ends owning exactly one live replica,
	// and every execution — including ones on displaced replicas — is
	// accounted exactly once.
	requirePerMessageExecutions(t, dr.states, appNames, "index.run",
		"cold convergence")
	if got := h.WarmUsage(); got != warmBudget {
		t.Errorf("final warm usage = %d, want %d (bound held)", got,
			warmBudget)
	}
	creates := h.Creations()
	evicted, evictedByApp := scenarioEvicted(h, appNames...)
	if creates-evicted != warmBudget {
		t.Errorf("creates %d - evictions %d = %d, want live %d (bound "+
			"held with recorded evictions)", creates, evicted,
			creates-evicted, warmBudget)
	}
	distribution := make(map[string]int, appCount)
	warmAcquires := int64(0)
	executionsAccounted := 0
	for _, appName := range appNames {
		snap := scenarioSnapshots(t, h, appName)[appName]
		warmAcquires += snap.WarmAcquires
		if snap.Idle != 1 || snap.Busy != 0 || snap.Containers != 1 {
			t.Errorf("%s converged pool idle=%d busy=%d containers=%d, "+
				"want 1/0/1 (one own replica)", appName, snap.Idle,
				snap.Busy, snap.Containers)
		}
		if int(snap.Discarded) != evictedByApp[appName] {
			t.Errorf("%s pool discards = %d, want recorded evictions %d",
				appName, snap.Discarded, evictedByApp[appName])
		}
		created := len(h.Containers(appName))
		if int(snap.ColdStarts) != created {
			t.Errorf("%s cold starts = %d, want creates %d", appName,
				snap.ColdStarts, created)
		}
		if got := snap.WarmAcquires + snap.ColdStarts; got != deliveries {
			t.Errorf("%s admission grants (warm+cold) = %d, want %d "+
				"(one acquisition per execution)", appName, got, deliveries)
		}
		calls := scenarioContainerCalls(h, appName)
		if calls != deliveries {
			t.Errorf("%s container calls = %d, want %d executions (one "+
				"per independent message across every replica)", appName,
				calls, deliveries)
		}
		executionsAccounted += calls
		distribution[appName] = snap.Idle
		requireWarmCascadeDemandClear(t, h, appName)
	}
	if executionsAccounted != deliveries*appCount {
		t.Errorf("accounted executions across every replica = %d, want %d",
			executionsAccounted, deliveries*appCount)
	}
	t.Logf("cold convergence: messages=%d executions=%d creates=%d "+
		"evictions=%d(%v) warmAcquires=%d maxConcurrent=%d warm=%d "+
		"redrives=%d enteredAtBarrier=%v distribution=%v",
		deliveries, deliveries*appCount, creates, evicted, evictedByApp,
		warmAcquires, globalLimit, h.WarmUsage(), redrives, enteredApps,
		distribution)
}

// TestRunnerHandleSameMessageRedeliveryDoesNotReexecute pins the
// duplicate-delivery counterpart of per-message isolation: redelivering
// one logical message reuses its original invocation state, so a completed
// handler never executes again, while an independent message under a fresh
// state executes normally. This is the shared-state coverage retained
// separately from the independent-message scenarios.
func TestRunnerHandleSameMessageRedeliveryDoesNotReexecute(t *testing.T) {
	const (
		globalLimit = 8
		warmBudget  = 1
	)
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg,
		globalLimit, warmBudget)
	t.Cleanup(func() { _ = h.Manager().Close() })

	appName := "dup-app"
	prep := &runtime.Prepared{
		Name: appName, Image: "img-" + appName,
		Fingerprint: "fp-" + appName, Concurrency: 2,
	}
	app := scenarioApp(appName, prep.Image, 2,
		[]app.EventRule{scenarioRule("dup", "index.run")}, nil, h.Manager())
	r := runner.NewWithMetrics([]*runner.PreparedApp{app},
		testutil.DiscardLogger(), reg)
	r.SetMaxConcurrentInvocations(globalLimit)

	// Given: one logical message completed under its own state.
	state := newWarmCascadeInvocationState()
	runScenarioDurableDelivery(t, r, state, "dup", "dup-msg-00")
	requireInvocationExecutedOnce(t, state, appName+"/index.run", "first delivery")
	if got := scenarioContainerCalls(h, appName); got != 1 {
		t.Fatalf("container calls after first delivery = %d, want 1", got)
	}

	// When: the same logical message is redelivered with the same state
	// (the ACK-loss duplicate). Then: it settles without re-executing.
	runScenarioDurableDelivery(t, r, state, "dup", "dup-msg-00")
	requireInvocationExecutedOnce(t, state, appName+"/index.run", "redelivery")
	if got := scenarioContainerCalls(h, appName); got != 1 {
		t.Fatalf("container calls after duplicate redelivery = %d, want 1 "+
			"(duplicate must not re-execute)", got)
	}

	// When: an independent message arrives under a fresh state. Then: it
	// executes exactly once under its own state.
	independent := newWarmCascadeInvocationState()
	runScenarioDurableDelivery(t, r, independent, "dup", "dup-msg-01")
	requireInvocationExecutedOnce(t, independent, appName+"/index.run",
		"independent message")
	requireInvocationExecutedOnce(t, state, appName+"/index.run",
		"original message after independent delivery")
	if got := scenarioContainerCalls(h, appName); got != 2 {
		t.Fatalf("container calls after independent message = %d, want 2", got)
	}
	requireWarmCascadeDemandClear(t, h, appName)
}

// Fairness: ten competing apps at budget eight under sustained overlapping
// independent demand: sixteen messages are all launched before any drain,
// so work never empties between artificial rounds. Fairness guarantee
// under test: admission stays bounded (global, per-app, and warm budget)
// at a saturated barrier, apps that have not entered at the barrier have
// executed nothing yet, and every continuously eligible app still
// completes its full equal share (16 executions) — no eligible app
// starves and no warm requester monopolizes admission. Warm and cold
// acquisition grants are measured separately from durable attempts and
// from completed container executions.
func TestRunnerHandleUndersizedBudgetEightFairProgress(t *testing.T) {
	const (
		appCount    = 10
		deliveries  = 16
		globalLimit = 8
		warmBudget  = 8
	)
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg,
		globalLimit, warmBudget)
	t.Cleanup(func() { _ = h.Manager().Close() })

	rec := &scenarioContainers{}
	t.Cleanup(rec.releaseAll)
	entered := make(chan *runtime.WarmTestContainer, globalLimit)
	builder := newBlockingContainerBuilder(globalLimit, rec, entered)
	t.Cleanup(builder.close)
	h.SetContainerBuilder(builder.build)

	appNames := scenarioNames("t10-app", appCount)
	apps := make([]*runner.PreparedApp, 0, appCount)
	for _, appName := range appNames {
		prep := warmCascadePrepared(appName, "img-"+appName)
		apps = append(apps,
			warmCascadePreparedApp(appName, "all", prep, h.Manager()))
	}
	r := runner.NewWithMetrics(apps, testutil.DiscardLogger(), reg)
	r.SetMaxConcurrentInvocations(globalLimit)

	// Given: an empty undersized pool. When: sixteen independent durable
	// messages overlap, each with its own invocation state, and none is
	// drained before the others have been launched.
	dr := newPerMessageDeliveries(r, "all", deliveries)
	dr.launchAll()

	// Then: admission saturates deterministically at the global cap while
	// the first-wave containers block. Record exactly which apps entered
	// and which were still waiting behind the undersized budget.
	firstWave := waitScenarioEntered(t, entered, globalLimit,
		"cold creations under overlapping demand")
	requireNoExtraEntered(t, entered, "the concurrency cap under overlapping demand")
	if got := h.Creations(); got != globalLimit {
		t.Fatalf("creations at the barrier = %d, want %d",
			got, globalLimit)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Fatalf("warm usage at the barrier = %d, want bound %d",
			got, warmBudget)
	}
	enteredApps := scenarioEnteredApps(h, firstWave, appNames)
	enteredSet := make(map[string]bool, len(enteredApps))
	for _, appName := range enteredApps {
		enteredSet[appName] = true
	}
	var waitedApps []string
	demandAtBarrier := make(map[string][2]int, appCount)
	for _, appName := range appNames {
		pending, granted := h.Demand(appName)
		demandAtBarrier[appName] = [2]int{pending, granted}
		if !enteredSet[appName] {
			waitedApps = append(waitedApps, appName)
			if got := scenarioContainerCalls(h, appName); got != 0 {
				t.Fatalf("%s executions at the barrier = %d, want 0 "+
					"for an app that has not entered", appName, got)
			}
		}
	}
	// Untouched apps may have no pool snapshot yet at the barrier.
	busyTotal, idleTotal := 0, 0
	for _, appName := range appNames {
		snap, ok := h.Manager().PoolSnapshot(appName)
		if !ok {
			continue
		}
		busyTotal += snap.Busy
		idleTotal += snap.Idle
		if snap.Busy > 2 {
			t.Fatalf("%s busy at the barrier = %d, want at most the "+
				"per-app concurrency 2", appName, snap.Busy)
		}
	}
	if busyTotal != globalLimit || idleTotal != 0 {
		t.Fatalf("pool at the barrier busy=%d idle=%d, want busy=%d idle=0",
			busyTotal, idleTotal, globalLimit)
	}
	rec.releaseAll()
	redrives := dr.drain(t, func() {
		t.Logf("stall diag: creations=%d warm=%d reserved=%d",
			h.Creations(), h.WarmUsage(), h.ReservedIdleCandidates())
		for _, appName := range appNames {
			snap, ok := h.Manager().PoolSnapshot(appName)
			if ok {
				t.Logf("stall diag %s: idle=%d busy=%d containers=%d",
					appName, snap.Idle, snap.Busy, snap.Containers)
			}
			for i, c := range h.Containers(appName) {
				t.Logf("stall diag %s[%d]: calls=%d dead=%v reasons=%v",
					appName, i, c.Calls(), c.Dead(), c.DiscardReasons())
			}
		}
	})

	// Then: all 160 independent logical invocations complete exactly
	// once. Durable grants (claimed attempts) are counted separately
	// from container executions below: one grant per message per app,
	// with no failure or exhaustion anywhere.
	requirePerMessageExecutions(t, dr.states, appNames, "index.run",
		"undersized overlapping demand")
	grantsPerApp := make(map[string]int, appCount)
	for _, appName := range appNames {
		inv := appName + "/index.run"
		grants := 0
		for _, state := range dr.states {
			attempts, _, _ := state.footprint(inv)
			grants += attempts
		}
		grantsPerApp[appName] = grants
	}

	// Then: bounded progress for every app, with recorded per-app evidence.
	if got := h.WarmUsage(); got != warmBudget {
		t.Errorf("final warm usage = %d, want bound %d", got, warmBudget)
	}
	evicted, evictedByApp := scenarioEvicted(h, appNames...)
	snapshots := scenarioSnapshots(t, h, appNames...)
	live := 0
	distribution := make(map[string]int, appCount)
	// Admissions, executions, creates, and evictions are distinct
	// evidence: a grant may reuse a warm container or create a cold one,
	// and a create does not imply a grant progressed. Record each per app.
	executionsPerApp := make(map[string]int, appCount)
	createsPerApp := make(map[string]int, appCount)
	warmAcquiresPerApp := make(map[string]int64, appCount)
	coldStartsPerApp := make(map[string]int64, appCount)
	creates := 0
	coldStartsTotal := int64(0)
	discardedTotal := int64(0)
	for _, appName := range appNames {
		snap := snapshots[appName]
		live += snap.Idle + snap.Busy
		distribution[appName] = snap.Idle + snap.Busy
		warmAcquiresPerApp[appName] = snap.WarmAcquires
		coldStartsPerApp[appName] = snap.ColdStarts
		coldStartsTotal += snap.ColdStarts
		discardedTotal += snap.Discarded
		containers := h.Containers(appName)
		createsPerApp[appName] = len(containers)
		creates += len(containers)
		calls := scenarioContainerCalls(h, appName)
		executionsPerApp[appName] = calls
		if grantsPerApp[appName] != deliveries {
			t.Errorf("%s durable grants = %d, want %d (one per message)",
				appName, grantsPerApp[appName], deliveries)
		}
		if calls != deliveries {
			t.Errorf("%s executions = %d, want %d (one per message)",
				appName, calls, deliveries)
		}
		if len(containers) == 0 {
			t.Errorf("%s created no container across %d executions",
				appName, deliveries)
		}
		if got := snap.WarmAcquires + snap.ColdStarts; got != deliveries {
			t.Errorf("%s admission grants (warm+cold) = %d, want %d "+
				"(one acquisition per execution)", appName, got, deliveries)
		}
		requireWarmCascadeDemandClear(t, h, appName)
	}
	if creates != h.Creations() {
		t.Errorf("per-app creates sum = %d, want total creations %d",
			creates, h.Creations())
	}
	if coldStartsTotal != int64(h.Creations()) {
		t.Errorf("cold starts total = %d, want total creations %d",
			coldStartsTotal, h.Creations())
	}
	if discardedTotal != int64(evicted) {
		t.Errorf("pool discards total = %d, want confirmed evictions %d",
			discardedTotal, evicted)
	}
	if got := h.Creations() - evicted; got != live || live != warmBudget {
		t.Errorf("accounting creations-evictions = %d live = %d, want "+
			"both at the bound %d (bound held, evictions recorded)",
			got, live, warmBudget)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Errorf("final reserved idle candidates = %d, want 0", got)
	}
	// Admission waits are notification-driven inside Handle, so pending
	// redrives stay bounded under sustained demand: at most one per
	// logical invocation is a generous anti-hot-spin bound.
	if redrives > deliveries*appCount {
		t.Errorf("pending redrives = %d, want at most %d (one per "+
			"logical invocation)", redrives, deliveries*appCount)
	}
	t.Logf("undersized progress: messages=%d executions=%d "+
		"grantsPerApp=%v executionsPerApp=%v enteredAtBarrier=%v "+
		"waitedAtBarrier=%v demandAtBarrier=%v creates=%d(%v) "+
		"warmAcquiresPerApp=%v coldStartsPerApp=%v evictions=%d(%v) "+
		"maxConcurrent=%d redrives=%d warm=%d distribution=%v",
		deliveries, deliveries*appCount, grantsPerApp, executionsPerApp,
		enteredApps, waitedApps, demandAtBarrier, h.Creations(),
		createsPerApp, warmAcquiresPerApp, coldStartsPerApp, evicted,
		evictedByApp, globalLimit, redrives, h.WarmUsage(), distribution)
}

// Spare capacity: budget twenty over ten apps proves useful extra replicas and
// legitimate intra-app parallelism with no artificial one-container cap.
func TestRunnerHandleSpareCapacityAllowsTwoReplicasPerApp(t *testing.T) {
	const (
		appCount    = 10
		globalLimit = 20
		warmBudget  = 20
		perApp      = 2
	)
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg,
		globalLimit, warmBudget)
	t.Cleanup(func() { _ = h.Manager().Close() })

	rec := &scenarioContainers{}
	t.Cleanup(rec.releaseAll)
	entered := make(chan *runtime.WarmTestContainer, warmBudget)
	builder := newBlockingContainerBuilder(warmBudget, rec, entered)
	t.Cleanup(builder.close)
	h.SetContainerBuilder(builder.build)

	appNames := scenarioNames("t11-app", appCount)
	apps := make([]*runner.PreparedApp, 0, appCount)
	for _, appName := range appNames {
		// Two distinct handlers per app so one durable delivery carries two
		// sibling invocations per app: invocation identity is app/handler, so
		// per-app concurrency two is exercised without key collisions.
		rules := []app.EventRule{
			scenarioRule("all", "r0.run"),
			scenarioRule("all", "r1.run"),
		}
		apps = append(apps, scenarioApp(appName, "img-"+appName, perApp, rules,
			nil, h.Manager()))
	}
	r := runner.NewWithMetrics(apps, testutil.DiscardLogger(), reg)
	r.SetMaxConcurrentInvocations(globalLimit)

	// When: one durable delivery drives per-app concurrency two everywhere.
	state := newWarmCascadeInvocationState()
	dr := newSharedStateDeliveries(r, state, "all", 1)
	dr.launchAll()

	// Then: every app runs TWO replicas concurrently — no one-container cap.
	waitScenarioEntered(t, entered, warmBudget,
		"twenty concurrent replica executions")
	if got := h.Creations(); got != warmBudget {
		t.Fatalf("creations at the parallel barrier = %d, want %d",
			got, warmBudget)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Fatalf("warm usage at the barrier = %d, want %d", got, warmBudget)
	}
	snapshots := scenarioSnapshots(t, h, appNames...)
	for _, appName := range appNames {
		snap := snapshots[appName]
		if snap.Busy != perApp || snap.Containers != perApp {
			t.Errorf("%s at barrier busy=%d containers=%d, want %d/%d "+
				"(intra-app parallelism)", appName, snap.Busy, snap.Containers,
				perApp, perApp)
		}
	}

	// When: every replica is released, the delivery drains.
	rec.releaseAll()
	dr.drain(t)

	// Then: two replicas per app, all accounted, no churn.
	if got := h.Creations(); got != warmBudget {
		t.Errorf("final creations = %d, want %d", got, warmBudget)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Errorf("final warm usage = %d, want %d", got, warmBudget)
	}
	evicted, evictedByApp := scenarioEvicted(h, appNames...)
	if evicted != 0 {
		t.Errorf("confirmed evictions = %v, want none", evictedByApp)
	}
	distribution := make(map[string]int, appCount)
	for _, appName := range appNames {
		snap := scenarioSnapshots(t, h, appName)[appName]
		if snap.Idle != perApp || snap.Containers != perApp ||
			snap.ColdStarts != perApp {
			t.Errorf("%s final pool idle=%d containers=%d cold=%d, want %d/%d/%d",
				appName, snap.Idle, snap.Containers, snap.ColdStarts,
				perApp, perApp, perApp)
		}
		if snap.Discarded != 0 {
			t.Errorf("%s discards = %d, want 0", appName, snap.Discarded)
		}
		calls := 0
		for _, c := range h.Containers(appName) {
			calls += c.Calls()
		}
		if calls != 2 {
			t.Errorf("%s total container calls = %d, want 2 (both handlers)",
				appName, calls)
		}
		for _, handler := range []string{"r0.run", "r1.run"} {
			inv := appName + "/" + handler
			attempts, failures, exhausted := state.footprint(inv)
			if attempts != 1 || failures != 0 || exhausted != 0 ||
				!state.IsComplete(inv) {
				t.Errorf("%s durable footprint = attempts %d failures %d "+
					"exhausted %d complete=%v, want 1/0/0/true",
					inv, attempts, failures, exhausted, state.IsComplete(inv))
			}
		}
		distribution[appName] = snap.Idle
		requireWarmCascadeDemandClear(t, h, appName)
	}
	t.Logf("spare capacity: creates=%d warm=%d evictions=%d maxConcurrent=%d "+
		"distribution=%v", h.Creations(), h.WarmUsage(), evicted, warmBudget,
		distribution)
}

// A single app uses its configured concurrency of four without serialization.
func TestRunnerHandleSingleAppUsesConfiguredConcurrency(t *testing.T) {
	const (
		concurrency = 4
		globalLimit = 8
	)
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg,
		globalLimit, concurrency)
	t.Cleanup(func() { _ = h.Manager().Close() })

	rec := &scenarioContainers{}
	t.Cleanup(rec.releaseAll)
	entered := make(chan *runtime.WarmTestContainer, concurrency)
	builder := newBlockingContainerBuilder(concurrency, rec, entered)
	t.Cleanup(builder.close)
	h.SetContainerBuilder(builder.build)

	appName := "t12-app"
	rules := make([]app.EventRule, concurrency)
	handlers := make([]string, concurrency)
	for i := range concurrency {
		handlers[i] = fmt.Sprintf("r%d.run", i)
		rules[i] = scenarioRule("all", handlers[i])
	}
	prep := &runtime.Prepared{
		Name: appName, Image: "img-" + appName,
		Fingerprint: "fp-" + appName, Concurrency: concurrency,
	}
	app := scenarioApp(appName, prep.Image, concurrency, rules, nil, h.Manager())
	r := runner.NewWithMetrics([]*runner.PreparedApp{app},
		testutil.DiscardLogger(), reg)
	r.SetMaxConcurrentInvocations(globalLimit)

	// When: one durable event matches all four configured handlers.
	state := newWarmCascadeInvocationState()
	done := make(chan error, 1)
	go func() {
		done <- r.Handle(invocation.WithState(context.Background(), state),
			"t12-msg", map[string]any{"kind": "all"})
	}()

	// Then: all four handlers execute concurrently — no serialization.
	waitScenarioEntered(t, entered, concurrency,
		"the configured per-app concurrency")
	requireNoExtraEntered(t, entered, "the configured concurrency")
	if got := h.Creations(); got != concurrency {
		t.Fatalf("creations at the barrier = %d, want %d", got, concurrency)
	}
	if got := h.WarmUsage(); got != concurrency {
		t.Fatalf("warm usage at the barrier = %d, want %d", got, concurrency)
	}

	rec.releaseAll()
	if err := waitWarmCascadeHandle(t, done); err != nil {
		t.Fatalf("Handle = %v, want nil", err)
	}
	for _, handler := range handlers {
		inv := appName + "/" + handler
		attempts, failures, exhausted := state.footprint(inv)
		if attempts != 1 || failures != 0 || exhausted != 0 || !state.IsComplete(inv) {
			t.Errorf("%s durable footprint = attempts %d failures %d "+
				"exhausted %d complete=%v, want 1/0/0/true",
				inv, attempts, failures, exhausted, state.IsComplete(inv))
		}
	}
	snap := scenarioSnapshots(t, h, appName)[appName]
	if snap.Idle != concurrency || snap.Busy != 0 ||
		snap.Containers != concurrency {
		t.Errorf("final pool idle=%d busy=%d containers=%d, want %d/0/%d",
			snap.Idle, snap.Busy, snap.Containers, concurrency, concurrency)
	}
	requireWarmCascadeDemandClear(t, h, appName)
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Errorf("final reservations = %d, want 0", got)
	}
	t.Logf("single app: configuredConcurrency=%d creates=%d warm=%d "+
		"evictions=0", concurrency, h.Creations(), h.WarmUsage())
}

// Capacity follows a workload shift — ten-app competition, then a
// sustained smaller subset, then newly introduced apps competing
// concurrently with the returning subset.
func TestRunnerHandleCapacityFollowsChangingWorkloadDistribution(t *testing.T) {
	const (
		initialApps    = 10
		newApps        = 2
		globalLimit    = 8
		warmBudget     = 10
		subsetMessages = 3
		returningMsgs  = 2
	)
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg,
		globalLimit, warmBudget)
	t.Cleanup(func() { _ = h.Manager().Close() })

	rec := &scenarioContainers{}
	t.Cleanup(rec.releaseAll)
	entered := make(chan *runtime.WarmTestContainer, globalLimit)
	builder := newBlockingContainerBuilder(globalLimit, rec, entered)
	t.Cleanup(builder.close)
	h.SetContainerBuilder(builder.build)

	oldNames := scenarioNames("t13-app", initialApps)
	newNames := scenarioNames("t13-new", newApps)
	allNames := append(append([]string{}, oldNames...), newNames...)

	apps := make([]*runner.PreparedApp, 0, initialApps+newApps)
	for i, appName := range oldNames {
		rules := []app.EventRule{scenarioRule("all", "index.run")}
		if i < 3 {
			rules = append(rules, scenarioRule("sub", "index.run"))
		}
		apps = append(apps, scenarioApp(appName, "img-"+appName, 2, rules,
			nil, h.Manager()))
	}
	for _, appName := range newNames {
		apps = append(apps, scenarioApp(appName, "img-"+appName, 2,
			[]app.EventRule{scenarioRule("new", "index.run")}, nil, h.Manager()))
	}
	r := runner.NewWithMetrics(apps, testutil.DiscardLogger(), reg)
	r.SetMaxConcurrentInvocations(globalLimit)

	// Phase 1: competing demand among the ten initial apps from an empty
	// pool. One durable delivery matches all ten; the blocking builder
	// caps the first wave at the global limit, so exactly eight
	// executions are active while the delivery stays pending.
	phase1State := newWarmCascadeInvocationState()
	dr := newSharedStateDeliveries(r, phase1State, "all", 1)
	dr.launchAll()
	waitScenarioEntered(t, entered, globalLimit,
		"phase-1 executions at the global cap")
	requireNoExtraEntered(t, entered, "the phase-1 global concurrency cap")
	select {
	case res := <-dr.results:
		t.Fatalf("phase-1 Handle returned %v before any blocking "+
			"container was released, want pending", res.err)
	default:
	}
	if got := h.Creations(); got != globalLimit {
		t.Fatalf("phase-1 creations at the barrier = %d, want %d",
			got, globalLimit)
	}
	if got := h.WarmUsage(); got != globalLimit {
		t.Fatalf("phase-1 warm usage at the barrier = %d, want %d",
			got, globalLimit)
	}
	busy, idle := 0, 0
	for _, appName := range oldNames {
		if snap, ok := h.Manager().PoolSnapshot(appName); ok {
			busy += snap.Busy
			idle += snap.Idle
		}
	}
	if busy != globalLimit || idle != 0 {
		t.Fatalf("phase-1 pool at the barrier busy=%d idle=%d, "+
			"want busy=%d idle=0", busy, idle, globalLimit)
	}

	// When: the first wave is released, the delivery covers every app.
	rec.releaseAll()
	dr.drain(t)

	if got := h.Creations(); got != warmBudget {
		t.Fatalf("phase-1 creates = %d, want %d (one per initial app)",
			got, warmBudget)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Fatalf("phase-1 warm usage = %d, want %d", got, warmBudget)
	}
	evicted, _ := scenarioEvicted(h, oldNames...)
	if evicted != 0 {
		t.Fatalf("phase-1 evictions = %d, want 0", evicted)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Fatalf("phase-1 reserved idle candidates = %d, want 0", got)
	}
	for _, appName := range oldNames {
		inv := appName + "/index.run"
		attempts, failures, exhausted := phase1State.footprint(inv)
		if attempts != 1 || failures != 0 || exhausted != 0 ||
			!phase1State.IsComplete(inv) {
			t.Fatalf("%s phase-1 durable footprint = attempts %d "+
				"failures %d exhausted %d complete=%v, want 1/0/0/true",
				inv, attempts, failures, exhausted,
				phase1State.IsComplete(inv))
		}
		snap := scenarioSnapshots(t, h, appName)[appName]
		if snap.Idle != 1 || snap.Busy != 0 || snap.Containers != 1 {
			t.Fatalf("%s after phase 1 idle=%d busy=%d containers=%d, "+
				"want 1/0/1", appName, snap.Idle, snap.Busy,
				snap.Containers)
		}
	}

	// Phase 2: sustained overlapping demand shifts to a three-app
	// subset. The subset containers are re-gated so the first concurrent
	// execution per subset app blocks at a deterministic barrier while
	// the remaining independent subset messages stay pending behind it.
	subsetNames := oldNames[:3]
	callsBeforeSubset := make(map[string]int, len(oldNames))
	for _, appName := range oldNames {
		callsBeforeSubset[appName] = scenarioContainerCalls(h, appName)
	}
	var subsetWaits []scenarioEntryWait
	var subsetContainers []*runtime.WarmTestContainer
	for _, appName := range subsetNames {
		containers := h.Containers(appName)
		if len(containers) != 1 {
			t.Fatalf("%s containers before the subset phase = %d, want 1",
				appName, len(containers))
		}
		c := containers[0]
		if ch := c.Entered(); ch != nil {
			stale := true
			for stale {
				select {
				case <-ch:
				default:
					stale = false
				}
			}
		}
		c.ArmGate()
		subsetContainers = append(subsetContainers, c)
		subsetWaits = append(subsetWaits, scenarioEntryWait{
			app: appName, entered: c.Entered(),
		})
	}
	t.Cleanup(func() {
		for _, c := range subsetContainers {
			c.ReleaseGate()
		}
	})
	subsetDr := newPerMessageDeliveries(r, "sub", subsetMessages)
	subsetDr.launchAll()

	enteredSubset := waitScenarioEntries(t, subsetWaits,
		"concurrent subset executions at the gate")
	// Then: exactly one concurrent execution per subset app is blocked
	// on its own container; every other app is untouched.
	if got := h.Creations(); got != warmBudget {
		t.Fatalf("creates at the subset barrier = %d, want %d (no "+
			"replacement or second replica)", got, warmBudget)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Fatalf("warm usage at the subset barrier = %d, want %d",
			got, warmBudget)
	}
	for _, appName := range subsetNames {
		snap := scenarioSnapshots(t, h, appName)[appName]
		if snap.Busy != 1 || snap.Idle != 0 || snap.Containers != 1 {
			t.Fatalf("%s at the subset barrier busy=%d idle=%d "+
				"containers=%d, want 1/0/1", appName, snap.Busy,
				snap.Idle, snap.Containers)
		}
		if got := scenarioContainerCalls(h, appName); got !=
			callsBeforeSubset[appName]+1 {
			t.Fatalf("%s calls at the subset barrier = %d, want %d "+
				"(phase-1 calls plus the gated execution)",
				appName, got, callsBeforeSubset[appName]+1)
		}
	}
	for _, appName := range oldNames[len(subsetNames):] {
		snap := scenarioSnapshots(t, h, appName)[appName]
		if snap.Busy != 0 || snap.Idle != 1 || snap.Containers != 1 {
			t.Fatalf("%s at the subset barrier busy=%d idle=%d "+
				"containers=%d, want untouched 0/1/1", appName,
				snap.Busy, snap.Idle, snap.Containers)
		}
		if got := scenarioContainerCalls(h, appName); got !=
			callsBeforeSubset[appName] {
			t.Fatalf("%s calls at the subset barrier = %d, want "+
				"unchanged %d", appName, got,
				callsBeforeSubset[appName])
		}
	}
	demandAtSubsetBarrier := make(map[string][2]int, len(subsetNames))
	for _, appName := range subsetNames {
		pending, granted := h.Demand(appName)
		demandAtSubsetBarrier[appName] = [2]int{pending, granted}
	}
	for _, c := range subsetContainers {
		c.ReleaseGate()
	}
	subsetRedrives := subsetDr.drain(t)
	requirePerMessageExecutions(t, subsetDr.states, subsetNames,
		"index.run", "subset")
	if got := h.Creations(); got != warmBudget {
		t.Fatalf("creates after sustained subset = %d, want %d (own-idle reuse)",
			got, warmBudget)
	}
	evicted, evictedByApp := scenarioEvicted(h, oldNames...)
	if evicted != 0 {
		t.Fatalf("subset evictions = %v, want none", evictedByApp)
	}
	for _, appName := range subsetNames {
		if got := scenarioContainerCalls(h, appName); got !=
			callsBeforeSubset[appName]+subsetMessages {
			t.Fatalf("%s calls after the subset phase = %d, want %d "+
				"(one per concurrent subset message)", appName, got,
				callsBeforeSubset[appName]+subsetMessages)
		}
	}
	t.Logf("subset barrier: entered=%v demand=%v redrives=%d",
		enteredSubset, demandAtSubsetBarrier, subsetRedrives)

	// Phase 3: newly introduced apps and returning subset apps compete for
	// the shared bound concurrently. Both returning deliveries are gated
	// inside all three subset replicas first, so their demand stays active
	// and their replicas busy while the new apps claim first replicas:
	// only un-demanded idle replicas of the untouched initial apps are
	// evictable, and returning demand never creates.
	for _, c := range subsetContainers {
		if ch := c.Entered(); ch != nil {
			stale := true
			for stale {
				select {
				case <-ch:
				default:
					stale = false
				}
			}
		}
		c.ArmGate()
	}
	returningDr := newPerMessageDeliveries(r, "sub", returningMsgs)
	returningDr.launchAll()
	returningWaits := make([]scenarioEntryWait, 0, len(subsetContainers))
	for i, c := range subsetContainers {
		returningWaits = append(returningWaits, scenarioEntryWait{
			app: subsetNames[i], entered: c.Entered(),
		})
	}
	returningEntered := waitScenarioEntries(t, returningWaits,
		"returning executions gated on every subset replica")
	if got := h.Creations(); got != warmBudget {
		t.Fatalf("creates at the returning barrier = %d, want %d "+
			"(returning demand reuses subset replicas)", got, warmBudget)
	}

	phase3State := newWarmCascadeInvocationState()
	phase3Done := make(chan error, 1)
	go func() {
		ctx := invocation.WithState(context.Background(), phase3State)
		phase3Done <- r.Handle(ctx, "t13-phase3",
			map[string]any{"kind": "new"})
	}()
	if err := waitWarmCascadeHandle(t, phase3Done); err != nil {
		t.Fatalf("phase-3 new-app Handle = %v, want nil", err)
	}

	for _, c := range subsetContainers {
		c.ReleaseGate()
	}
	returningRedrives := returningDr.drain(t)
	requirePerMessageExecutions(t, returningDr.states, subsetNames,
		"index.run", "returning")
	for _, appName := range subsetNames {
		if got := scenarioContainerCalls(h, appName); got !=
			callsBeforeSubset[appName]+subsetMessages+returningMsgs {
			t.Errorf("%s calls after the returning phase = %d, want %d "+
				"(one per subset message plus one per returning message)",
				appName, got,
				callsBeforeSubset[appName]+subsetMessages+returningMsgs)
		}
	}
	for _, appName := range newNames {
		inv := appName + "/index.run"
		attempts, failures, exhausted := phase3State.footprint(inv)
		if attempts != 1 || failures != 0 || exhausted != 0 ||
			!phase3State.IsComplete(inv) {
			t.Errorf("%s phase-3 durable footprint = attempts %d "+
				"failures %d exhausted %d complete=%v, want 1/0/0/true",
				inv, attempts, failures, exhausted,
				phase3State.IsComplete(inv))
		}
	}
	if got := h.Creations(); got != warmBudget+newApps {
		t.Errorf("creates after introducing apps = %d, want %d",
			got, warmBudget+newApps)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Errorf("warm usage after phase 3 = %d, want bound %d", got, warmBudget)
	}
	evicted, evictedByApp = scenarioEvicted(h, allNames...)
	if evicted != newApps {
		t.Errorf("confirmed evictions after phase 3 = %d (%v), want %d from "+
			"initially populated apps", evicted, evictedByApp, newApps)
	}
	for victim := range evictedByApp {
		isOld := false
		for _, old := range oldNames {
			if victim == old {
				isOld = true
			}
		}
		if !isOld {
			t.Errorf("eviction victim %s is not an initially populated app",
				victim)
		}
		for _, subset := range subsetNames {
			if victim == subset {
				t.Errorf("returning app %s was displaced while its replica "+
					"was gated and demanded", victim)
			}
		}
	}
	for i, c := range subsetContainers {
		if c.Dead() {
			t.Errorf("returning replica %s was discarded", subsetNames[i])
		}
	}
	for _, appName := range newNames {
		snap := scenarioSnapshots(t, h, appName)[appName]
		if snap.Idle != 1 {
			t.Errorf("%s after introduction idle=%d, want 1", appName, snap.Idle)
		}
	}
	distribution := make(map[string]int, len(allNames))
	live := 0
	for _, appName := range allNames {
		snap := scenarioSnapshots(t, h, appName)[appName]
		count := snap.Idle + snap.Busy
		distribution[appName] = count
		live += count
		requireWarmCascadeDemandClear(t, h, appName)
	}
	if live != warmBudget {
		t.Errorf("final live containers = %d, want %d", live, warmBudget)
	}
	distributionLive := 0
	for _, count := range distribution {
		distributionLive += count
	}
	if distributionLive != live || distributionLive != h.WarmUsage() {
		t.Errorf("final distribution sum = %d, want live/warm %d/%d",
			distributionLive, live, h.WarmUsage())
	}
	for victim := range evictedByApp {
		if distribution[victim] != 0 {
			t.Errorf("evicted %s final live = %d, want 0",
				victim, distribution[victim])
		}
	}
	for _, appName := range allNames {
		snap, ok := h.Manager().PoolSnapshot(appName)
		if !ok {
			t.Errorf("%s final pool snapshot missing", appName)
			continue
		}
		want := distribution[appName]
		if snap.Idle != want || snap.Busy != 0 || snap.Containers != want {
			t.Errorf("%s final pool idle=%d busy=%d containers=%d, want %d/0/%d",
				appName, snap.Idle, snap.Busy, snap.Containers, want, want)
		}
	}
	t.Logf("distribution shift: phase1=%v final=%v creates=%d evictions=%d "+
		"(%v) warm=%d returningEntered=%v returningRedrives=%d", "10x1",
		distribution, h.Creations(), evicted, evictedByApp, h.WarmUsage(),
		returningEntered, returningRedrives)
}

// scheduleInvocationState adds production schedule-admission semantics
// (descriptor pinning plus claim) on top of the shared event-path fake.
type scheduleInvocationState struct {
	*warmCascadeInvocationState
	pinned *invocation.ScheduleDescriptor
}

func (s *scheduleInvocationState) ScheduleDescriptor() (
	invocation.ScheduleDescriptor, bool,
) {
	s.warmCascadeInvocationState.mu.Lock()
	defer s.warmCascadeInvocationState.mu.Unlock()
	if s.pinned == nil {
		return invocation.ScheduleDescriptor{}, false
	}
	return *s.pinned, true
}

func (s *scheduleInvocationState) TryStartScheduled(
	desc invocation.ScheduleDescriptor,
	protectionMargin time.Duration,
	rejection invocation.ScheduleRejection,
	invocationFor func(invocation.ScheduleDescriptor) string,
) (invocation.ScheduleAdmission, error) {
	inner := s.warmCascadeInvocationState
	inner.mu.Lock()
	defer inner.mu.Unlock()
	if rejection != invocation.ScheduleRejectionNone {
		return invocation.ScheduleAdmission{}, fmt.Errorf(
			"scenario: unexpected schedule rejection %v", rejection)
	}
	if s.pinned == nil {
		pinned := desc
		s.pinned = &pinned
	} else {
		desc = *s.pinned
	}
	inv := invocationFor(desc)
	if inner.done[inv] {
		return invocation.ScheduleAdmission{Descriptor: desc}, nil
	}
	if deadline, ok := inner.running[inv]; ok && time.Now().Before(deadline) {
		return invocation.ScheduleAdmission{
			Claim:      invocation.Claim{Attempt: inner.attempts[inv]},
			Wait:       deadline.Sub(time.Now()),
			Descriptor: desc,
		}, nil
	}
	attempt := inner.attempts[inv] + 1
	inner.attempts[inv] = attempt
	inner.tokenSeq++
	token := fmt.Sprintf("warm-sched-%d", inner.tokenSeq)
	inner.tokens[inv] = token
	inner.running[inv] = time.Now().Add(desc.Timeout + protectionMargin)
	return invocation.ScheduleAdmission{
		Started:    true,
		Claim:      invocation.Claim{Attempt: attempt, Token: token},
		Descriptor: desc,
	}, nil
}

// Concurrent durable events, stateful schedule occurrences, manual
// invocation, and DLQ replay share one real warm-accounting path.
func TestRunnerHandleMixedExecutionPathsShareWarmAccounting(t *testing.T) {
	const (
		concurrency = 4
		globalLimit = 8
		warmBudget  = 4
		appName     = "t14-app"
	)
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg,
		globalLimit, warmBudget)
	t.Cleanup(func() { _ = h.Manager().Close() })

	rec := &scenarioContainers{}
	t.Cleanup(rec.releaseAll)
	entered := make(chan *runtime.WarmTestContainer, warmBudget)
	builder := newBlockingContainerBuilder(warmBudget, rec, entered)
	t.Cleanup(builder.close)
	h.SetContainerBuilder(builder.build)

	rules := []app.EventRule{
		scenarioRule("alpha", "event.run"),
		scenarioRule("manual", "manual.run"),
		scenarioRule("ghost", "replay.run"),
	}
	schedules := []app.Schedule{{
		Name:     "cleanup",
		Handler:  "jobs.tick",
		Cron:     "0 3 * * *",
		Location: time.UTC,
		Timeout:  30 * time.Second,
	}}
	app := scenarioApp(appName, "img-"+appName, concurrency, rules, schedules,
		h.Manager())
	r := runner.NewWithMetrics([]*runner.PreparedApp{app},
		testutil.DiscardLogger(), reg)
	r.SetMaxConcurrentInvocations(globalLimit)

	occurrence := schedule.Occurrence{
		App: appName, Schedule: "cleanup", Handler: "jobs.tick",
		ScheduledAt: time.Date(2026, 7, 1, 3, 0, 0, 0, time.UTC),
	}
	eventState := newWarmCascadeInvocationState()
	scheduleState := &scheduleInvocationState{
		warmCascadeInvocationState: newWarmCascadeInvocationState(),
	}
	manualState := newWarmCascadeInvocationState()

	// When: all four production dispatch paths run concurrently.
	start := make(chan struct{})
	eventDone := make(chan error, 1)
	scheduleDone := make(chan error, 1)
	manualDone := make(chan struct {
		count int
		err   error
	}, 1)
	dlqDone := make(chan error, 1)
	go func() {
		<-start
		eventDone <- r.Handle(
			invocation.WithState(context.Background(), eventState),
			"t14-msg-event", map[string]any{"kind": "alpha"})
	}()
	go func() {
		<-start
		scheduleDone <- r.InvokeOccurrence(
			invocation.WithState(context.Background(), scheduleState),
			"t14-msg-schedule", occurrence, []byte(`{}`))
	}()
	go func() {
		<-start
		count, err := r.InvokeApp(
			invocation.WithState(context.Background(), manualState),
			appName, map[string]any{"kind": "manual"})
		manualDone <- struct {
			count int
			err   error
		}{count, err}
	}()
	go func() {
		<-start
		dlqDone <- r.ReplayDLQ(context.Background(), appName, "replay.run",
			[]byte(`{}`), "", "t14-msg-dlq")
	}()
	close(start)

	// Then: all four execute concurrently through one shared warm accounting.
	waitScenarioEntered(t, entered, concurrency,
		"mixed-path executions on the shared warm pool")
	requireNoExtraEntered(t, entered, "the mixed-path concurrency barrier")
	if got := h.Creations(); got != warmBudget {
		t.Fatalf("creations at the barrier = %d, want %d", got, warmBudget)
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Fatalf("warm usage at the barrier = %d, want %d", got, warmBudget)
	}
	snap := scenarioSnapshots(t, h, appName)[appName]
	if snap.Busy != concurrency || snap.Idle != 0 {
		t.Fatalf("pool at barrier busy=%d idle=%d, want %d/0",
			snap.Busy, snap.Idle, concurrency)
	}

	rec.releaseAll()
	if err := waitWarmCascadeHandle(t, eventDone); err != nil {
		t.Fatalf("durable event Handle = %v, want nil", err)
	}
	if err := waitWarmCascadeHandle(t, scheduleDone); err != nil {
		t.Fatalf("stateful InvokeOccurrence = %v, want nil", err)
	}
	select {
	case res := <-manualDone:
		if res.err != nil {
			t.Fatalf("manual InvokeApp = %v, want nil", res.err)
		}
		if res.count != 1 {
			t.Fatalf("manual InvokeApp matched rules = %d, want 1", res.count)
		}
	case <-time.After(warmCascadeGuard):
		t.Fatal("deadlock guard: manual InvokeApp did not return")
	}
	if err := waitWarmCascadeHandle(t, dlqDone); err != nil {
		t.Fatalf("state-free ReplayDLQ = %v, want nil", err)
	}

	// Then: each stateful path's invocation completed under shared accounting.
	// Manual invocation is deliberately STATE-FREE in production ("a manual
	// invocation has no persisted claim"), so its progress evidence is the
	// matched-rule count above plus its concurrent entry and container lease.
	for _, check := range []struct {
		state *warmCascadeInvocationState
		inv   string
		label string
	}{
		{eventState, appName + "/event.run", "durable event"},
		{scheduleState.warmCascadeInvocationState, appName + "/jobs.tick", "schedule occurrence"},
	} {
		attempts, failures, exhausted := check.state.footprint(check.inv)
		if attempts != 1 || failures != 0 || exhausted != 0 ||
			!check.state.IsComplete(check.inv) {
			t.Errorf("%s footprint %s = attempts %d failures %d exhausted %d "+
				"complete=%v, want 1/0/0/true",
				check.label, check.inv, attempts, failures, exhausted,
				check.state.IsComplete(check.inv))
		}
	}
	if _, pinned := scheduleState.ScheduleDescriptor(); !pinned {
		t.Error("schedule occurrence did not pin its descriptor")
	}
	snap = scenarioSnapshots(t, h, appName)[appName]
	if snap.Idle != concurrency || snap.Busy != 0 ||
		snap.Containers != concurrency || snap.ColdStarts != concurrency {
		t.Errorf("final pool idle=%d busy=%d containers=%d cold=%d, want %d/0/%d/%d",
			snap.Idle, snap.Busy, snap.Containers, snap.ColdStarts,
			concurrency, concurrency, concurrency)
	}
	if snap.Discarded != 0 {
		t.Errorf("discards = %d, want 0", snap.Discarded)
	}
	for _, c := range h.Containers(appName) {
		if c.Calls() != 1 {
			t.Errorf("container calls = %d, want exactly 1 across the four paths",
				c.Calls())
		}
	}
	if got := h.WarmUsage(); got != warmBudget {
		t.Errorf("final warm usage = %d, want %d", got, warmBudget)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Errorf("final reservations = %d, want 0", got)
	}
	requireWarmCascadeDemandClear(t, h, appName)
	t.Logf("mixed paths: concurrentPaths=%d creates=%d warm=%d evictions=0",
		concurrency, h.Creations(), h.WarmUsage())
}
