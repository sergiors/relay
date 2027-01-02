//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// These tests drive the warm-reservation cascade through production
// Runner.Handle: image preflight first, coordinated resource admission
// second, durable claim third, execution last. The fake warm pool models the
// runtime Manager's budget-three accounting (seeded idle replicas, counted
// creates, exclusive own-idle reservations) behind the production
// runtime.WarmTryAdmitter/WarmDemandRegistrar contracts, and every scenario
// step is driven by explicit channels — never a timed sleep.

// cascadeKindRule matches only events whose "kind" field equals value. The
// handler timeout is generous so a barrier-held execution cannot expire while
// the test drives the cascade; it is a deadline, never a wait.
func cascadeKindRule(value string) app.EventRule {
	lit := &app.Literal{Value: value}
	return app.EventRule{
		Handler: "index.run",
		Pattern: app.Pattern{
			"kind": {Alternatives: []app.Alternative{{Literal: lit}}},
		},
		Timeout: 30 * time.Second,
		Retries: app.DefaultRetries,
	}
}

// runnerCascadeContainer is one fake warm execution container.
type runnerCascadeContainer struct {
	app   string
	calls int
}

// runnerCascadePool models the runtime Manager's warm-container accounting at
// budget three: own-idle requests are granted by exclusively reserving that
// idle container, below-bound requests take a counted slot that becomes a
// create, and at-bound requests without own idle receive a capacity
// notification instead of a grant.
type runnerCascadePool struct {
	mu             sync.Mutex
	budget         int
	containers     []*runnerCascadeContainer
	idle           map[string][]*runnerCascadeContainer
	reserved       map[*runnerCascadeContainer]bool
	leased         map[string]*runnerCascadeContainer
	lastRun        map[string]*runnerCascadeContainer
	pendingCreates int
	creates        int
	admissions     map[string]int
	pendingDemand  map[string]int
	notifyCh       chan struct{}
}

func newRunnerCascadePool(budget int) *runnerCascadePool {
	return &runnerCascadePool{
		budget:        budget,
		idle:          map[string][]*runnerCascadeContainer{},
		reserved:      map[*runnerCascadeContainer]bool{},
		leased:        map[string]*runnerCascadeContainer{},
		lastRun:       map[string]*runnerCascadeContainer{},
		admissions:    map[string]int{},
		pendingDemand: map[string]int{},
		notifyCh:      make(chan struct{}),
	}
}

// seed installs a pre-existing idle replica without counting a create.
func (p *runnerCascadePool) seed(appName string) *runnerCascadeContainer {
	p.mu.Lock()
	defer p.mu.Unlock()
	c := &runnerCascadeContainer{app: appName}
	p.containers = append(p.containers, c)
	p.idle[appName] = append(p.idle[appName], c)
	return c
}

func (p *runnerCascadePool) transitionLocked() {
	select {
	case <-p.notifyCh:
	default:
		close(p.notifyCh)
	}
	p.notifyCh = make(chan struct{})
}

func (p *runnerCascadePool) warmTotalLocked() int {
	return len(p.containers) + p.pendingCreates
}

func (p *runnerCascadePool) tryAdmit(
	req runtime.WarmRequest,
) (*runtime.WarmPermit, <-chan struct{}, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.admissions[req.App]++
	if queue := p.idle[req.App]; len(queue) > 0 {
		c := queue[0]
		p.idle[req.App] = queue[1:]
		p.reserved[c] = true
		p.leased[req.App] = c
		p.lastRun[req.App] = c
		return nil, nil, nil
	}
	if p.warmTotalLocked() < p.budget {
		p.pendingCreates++
		return nil, nil, nil
	}
	return nil, p.notifyCh, nil
}

func (p *runnerCascadePool) beginDemand(
	req runtime.WarmRequest,
) runtime.WarmDemandRegistration {
	p.mu.Lock()
	p.pendingDemand[req.App]++
	p.mu.Unlock()
	return &runnerCascadeDemand{pool: p, app: req.App}
}

func (p *runnerCascadePool) beginExecution(appName string) (
	*runnerCascadeContainer, error,
) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c := p.leased[appName]; c != nil {
		delete(p.leased, appName)
		delete(p.reserved, c)
		return c, nil
	}
	if p.pendingCreates == 0 {
		return nil, fmt.Errorf(
			"cascade pool: %s executes without a reservation or counted slot",
			appName)
	}
	p.pendingCreates--
	p.creates++
	c := &runnerCascadeContainer{app: appName}
	p.containers = append(p.containers, c)
	p.leased[appName] = c
	p.lastRun[appName] = c
	p.transitionLocked()
	return c, nil
}

func (p *runnerCascadePool) finishExecution(c *runnerCascadeContainer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.idle[c.app] = append(p.idle[c.app], c)
	p.transitionLocked()
}

func (p *runnerCascadePool) warmTotal() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.warmTotalLocked()
}

func (p *runnerCascadePool) admissionCount(appName string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.admissions[appName]
}

func (p *runnerCascadePool) idleCount(appName string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle[appName])
}

func (p *runnerCascadePool) reservedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	count := 0
	for _, isReserved := range p.reserved {
		if isReserved {
			count++
		}
	}
	return count
}

func (p *runnerCascadePool) creationCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.creates
}

func (p *runnerCascadePool) liveCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.containers)
}

func (p *runnerCascadePool) pendingDemandTotal() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for _, pending := range p.pendingDemand {
		total += pending
	}
	return total
}

func (p *runnerCascadePool) holds(c *runnerCascadeContainer) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, live := range p.containers {
		if live == c {
			return true
		}
	}
	return false
}

func (p *runnerCascadePool) isIdle(c *runnerCascadeContainer) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, idleC := range p.idle[c.app] {
		if idleC == c {
			return true
		}
	}
	return false
}

func (p *runnerCascadePool) lastRunOf(appName string) *runnerCascadeContainer {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastRun[appName]
}

// runnerCascadeDemand is an idempotent pending-demand registration.
type runnerCascadeDemand struct {
	pool *runnerCascadePool
	app  string
	once sync.Once
}

func (d *runnerCascadeDemand) Admit() {}

func (d *runnerCascadeDemand) Release() {
	d.once.Do(func() {
		d.pool.mu.Lock()
		d.pool.pendingDemand[d.app]--
		d.pool.mu.Unlock()
	})
}

// runnerCascadeExecutor exercises the production Runner seams at once:
// Execute, the gated image preflight resolver, and the warm admission
// interfaces. The first app-a execution is held busy until the test releases
// it; the armed preflight gate blocks app-a resolution and then fails it with
// the production preflight-timeout classification.
type runnerCascadeExecutor struct {
	pool *runnerCascadePool

	resolveMu sync.Mutex
	resolves  map[string]int

	aGateArmed   atomic.Bool
	aGateEnter   chan struct{}
	aGateRelease chan struct{}
	aGateOnce    sync.Once

	holdABusy atomic.Bool
	aEntered  chan struct{}
	aRelease  chan struct{}
}

func newRunnerCascadeExecutor() *runnerCascadeExecutor {
	executor := &runnerCascadeExecutor{
		pool:         newRunnerCascadePool(3),
		resolves:     map[string]int{},
		aGateEnter:   make(chan struct{}),
		aGateRelease: make(chan struct{}),
		aEntered:     make(chan struct{}),
		aRelease:     make(chan struct{}),
	}
	executor.holdABusy.Store(true)
	return executor
}

func (e *runnerCascadeExecutor) ResolveExecutionImage(
	ctx context.Context, prepared *runtime.Prepared,
) (runtime.ExecutionImageResolution, error) {
	e.resolveMu.Lock()
	e.resolves[prepared.Name]++
	armed := prepared.Name == "app-a" && e.aGateArmed.Load()
	e.resolveMu.Unlock()
	if armed {
		e.aGateOnce.Do(func() { close(e.aGateEnter) })
		select {
		case <-e.aGateRelease:
			return runtime.ExecutionImageResolution{}, fmt.Errorf(
				"image preflight timeout: %w", context.DeadlineExceeded)
		case <-ctx.Done():
			return runtime.ExecutionImageResolution{}, ctx.Err()
		}
	}
	return runtime.ExecutionImageResolution{}, nil
}

func (e *runnerCascadeExecutor) resolveCount(appName string) int {
	e.resolveMu.Lock()
	defer e.resolveMu.Unlock()
	return e.resolves[appName]
}

func (e *runnerCascadeExecutor) Execute(
	ctx context.Context, prepared *runtime.Prepared,
	_ string, _ []byte, _ []string,
) error {
	c, err := e.pool.beginExecution(prepared.Name)
	if err != nil {
		return err
	}
	if prepared.Name == "app-a" && e.holdABusy.CompareAndSwap(true, false) {
		close(e.aEntered)
		select {
		case <-e.aRelease:
		case <-ctx.Done():
			e.pool.finishExecution(c)
			return ctx.Err()
		}
	}
	c.calls++
	e.pool.finishExecution(c)
	return nil
}

func (e *runnerCascadeExecutor) TryAcquireWarmPermitFor(
	_ context.Context, req runtime.WarmRequest,
) (*runtime.WarmPermit, <-chan struct{}, error) {
	return e.pool.tryAdmit(req)
}

func (e *runnerCascadeExecutor) AcquireWarmPermit(
	context.Context,
) (*runtime.WarmPermit, error) {
	return nil, errors.New(
		"runner cascade: blocking warm admission is unused on the Try path")
}

func (e *runnerCascadeExecutor) AcquireWarmPermitFor(
	context.Context, runtime.WarmRequest,
) (*runtime.WarmPermit, error) {
	return nil, errors.New(
		"runner cascade: blocking warm admission is unused on the Try path")
}

func (e *runnerCascadeExecutor) BeginWarmDemand(
	req runtime.WarmRequest,
) runtime.WarmDemandRegistration {
	return e.pool.beginDemand(req)
}

// waitCascadeEntry waits for the delivery to enter its blocking execution,
// failing with the Handle error when it returned early instead of hanging on a
// silent barrier. The time.After arm is a deadlock guard, never a wait step.
func waitCascadeEntry(
	t *testing.T, entered <-chan struct{}, done <-chan error, who string,
) {
	t.Helper()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("%s Handle returned before entering execution: %v", who, err)
	case <-time.After(regressionGuardLimit(t)):
		t.Fatalf("deadlock guard: %s never entered execution", who)
	}
}

// cascadeStateCounts returns the durable-attempt footprint of one delivery.
func cascadeStateCounts(state *fakeInvocationState) (
	attempts, failures, exhausted int,
) {
	state.mu.Lock()
	defer state.mu.Unlock()
	return len(state.attempts), len(state.failures), len(state.exhausted)
}

func newCascadeDeliveryState() (
	context.Context, *fakeInvocationState,
) {
	state := newFakeInvocationState()
	return brokerredis.WithInvocationState(context.Background(), state), state
}

// TestHandleCascadeReusesB1WhileA2PreflightTimesOutWithoutAttempt drives the
// budget-three reservation cascade through production Runner.Handle: B1/C1
// seed the pool, A1 takes the counted third slot and stays busy, A2 is held
// inside its image preflight, B2 reuses B1 while A2 preflights, A2's preflight
// then times out with no speculative donor and no durable attempt, and A1's
// release reconciles the final accounting.
func TestHandleCascadeReusesB1WhileA2PreflightTimesOutWithoutAttempt(t *testing.T) {
	// Given: B1 and C1 seeded idle; warm accounting at 2 of 3.
	exec := newRunnerCascadeExecutor()
	pool := exec.pool
	b1 := pool.seed("app-b")
	c1 := pool.seed("app-c")
	apps := []*PreparedApp{
		buildFn(fnSpec{
			name: "app-a", image: "img-a",
			rules: []app.EventRule{cascadeKindRule("alpha")},
		}, exec),
		buildFn(fnSpec{
			name: "app-b", image: "img-b",
			rules: []app.EventRule{cascadeKindRule("beta")},
		}, exec),
		buildFn(fnSpec{
			name: "app-c", image: "img-c",
			rules: []app.EventRule{cascadeKindRule("gamma")},
		}, exec),
	}
	r := NewWithMetrics(apps, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)
	r.warmWait = time.Minute

	// When: A1 arrives, it creates the third container and stays busy.
	ctxA1, stateA1 := newCascadeDeliveryState()
	a1Done := make(chan error, 1)
	go func() {
		a1Done <- r.Handle(ctxA1, "msg-a1", map[string]any{"kind": "alpha"})
	}()
	waitCascadeEntry(t, exec.aEntered, a1Done, "A1")
	if got := pool.warmTotal(); got != 3 {
		t.Fatalf("warmTotal after A1 create = %d, want 3", got)
	}
	if got := pool.creationCount(); got != 1 {
		t.Fatalf("creates after A1 = %d, want 1", got)
	}
	if got := pool.admissionCount("app-a"); got != 1 {
		t.Fatalf("app-a admissions for A1 = %d, want 1", got)
	}
	if attempts, _, _ := cascadeStateCounts(stateA1); attempts != 1 {
		t.Fatalf("A1 durable attempts = %d, want 1", attempts)
	}

	// When: A2 arrives and is held inside its image preflight.
	exec.aGateArmed.Store(true)
	ctxA2, stateA2 := newCascadeDeliveryState()
	a2Done := make(chan error, 1)
	go func() {
		a2Done <- r.Handle(ctxA2, "msg-a2", map[string]any{"kind": "alpha"})
	}()
	waitRegressionSignal(t, exec.aGateEnter, "A2 preflight to start")

	// Then: A2 holds no speculative donor while preflighting — no admission
	// probe, no reservation, no durable attempt.
	if got := pool.admissionCount("app-a"); got != 1 {
		t.Fatalf("app-a admissions while A2 preflights = %d, want 1 "+
			"(A2 must not probe admission during preflight)", got)
	}
	if got := pool.reservedCount(); got != 0 {
		t.Fatalf("reservations while A2 preflights = %d, want 0", got)
	}
	if attempts, failures, exhausted := cascadeStateCounts(stateA2); attempts != 0 || failures != 0 || exhausted != 0 {
		t.Fatalf("A2 durable footprint while preflighting = attempts %d, "+
			"failures %d, exhausted %d; want none", attempts, failures, exhausted)
	}
	if got := pool.idleCount("app-b"); got != 1 || !pool.holds(b1) || !pool.isIdle(b1) {
		t.Fatalf("B1 idle while A2 preflights = %d (held=%v idle=%v)",
			got, pool.holds(b1), pool.isIdle(b1))
	}
	if got := pool.idleCount("app-c"); got != 1 || !pool.isIdle(c1) {
		t.Fatalf("C1 idle while A2 preflights = %d (held=%v idle=%v)",
			got, pool.holds(c1), pool.isIdle(c1))
	}

	// When: B2 arrives while A2 is still preflighting.
	ctxB2, stateB2 := newCascadeDeliveryState()
	if err := r.Handle(ctxB2, "msg-b2", map[string]any{"kind": "beta"}); err != nil {
		t.Fatalf("B2 Handle while A2 preflights = %v, want nil", err)
	}

	// Then: B2 reuses B1; nothing is created or evicted.
	if attempts, _, _ := cascadeStateCounts(stateB2); attempts != 1 {
		t.Fatalf("B2 durable attempts = %d, want 1", attempts)
	}
	if !stateB2.IsComplete("app-b/index.run") {
		t.Fatal("B2 invocation was not marked complete")
	}
	if got := pool.lastRunOf("app-b"); got != b1 {
		t.Fatalf("B2 executed on %p, want seeded B1 %p", got, b1)
	}
	if got := b1.calls; got != 1 {
		t.Fatalf("B1 calls after B2 = %d, want 1 (reused)", got)
	}
	if got := pool.creationCount(); got != 1 {
		t.Fatalf("creates after B2 = %d, want 1 (no replacement)", got)
	}
	if got := pool.liveCount(); got != 3 {
		t.Fatalf("live containers after B2 = %d, want 3", got)
	}
	if !pool.holds(c1) {
		t.Fatal("C1 did not survive B2")
	}
	if got := pool.admissionCount("app-b"); got != 1 {
		t.Fatalf("app-b admissions for B2 = %d, want 1", got)
	}
	if got := pool.admissionCount("app-a"); got != 1 {
		t.Fatalf("app-a admissions after B2 = %d, want 1 (A2 still preflighting)", got)
	}
	if got := pool.reservedCount(); got != 0 {
		t.Fatalf("reservations after B2 completed = %d, want 0", got)
	}
	if got := pool.warmTotal(); got != 3 {
		t.Fatalf("warmTotal after B2 = %d, want 3", got)
	}

	// When: A2's preflight times out.
	close(exec.aGateRelease)
	if err := waitRegressionHandle(t, a2Done); !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("A2 Handle after preflight timeout = %v, want ErrInvocationNotEligible",
			err)
	}

	// Then: A2 spent no durable attempt and never probed admission.
	if attempts, failures, exhausted := cascadeStateCounts(stateA2); attempts != 0 || failures != 0 || exhausted != 0 {
		t.Fatalf("A2 durable footprint after timeout = attempts %d, failures "+
			"%d, exhausted %d; want none", attempts, failures, exhausted)
	}
	if stateA2.IsComplete("app-a/index.run") {
		t.Fatal("A2 marked its invocation complete without executing")
	}
	if got := pool.admissionCount("app-a"); got != 1 {
		t.Fatalf("app-a admissions after A2 timeout = %d, want 1", got)
	}
	if got := pool.creationCount(); got != 1 {
		t.Fatalf("creates after A2 timeout = %d, want 1", got)
	}
	if got := pool.warmTotal(); got != 3 {
		t.Fatalf("warmTotal after A2 timeout = %d, want 3", got)
	}

	// When: A1 finishes.
	close(exec.aRelease)
	if err := waitRegressionHandle(t, a1Done); err != nil {
		t.Fatalf("A1 Handle = %v, want nil", err)
	}

	// Then: the final accounting reconciles — three containers, one idle per
	// app, no evictions, no outstanding demand.
	if !stateA1.IsComplete("app-a/index.run") {
		t.Fatal("A1 invocation was not marked complete")
	}
	if got := pool.warmTotal(); got != 3 {
		t.Errorf("final warmTotal = %d, want 3", got)
	}
	if got := pool.liveCount(); got != 3 {
		t.Errorf("final live containers = %d, want 3", got)
	}
	for _, appName := range []string{"app-a", "app-b", "app-c"} {
		if got := pool.idleCount(appName); got != 1 {
			t.Errorf("%s final idle replicas = %d, want 1", appName, got)
		}
	}
	if got := pool.reservedCount(); got != 0 {
		t.Errorf("final reservations = %d, want 0", got)
	}
	if got := pool.pendingDemandTotal(); got != 0 {
		t.Errorf("final pending demand = %d, want 0", got)
	}
	if got := pool.creationCount(); got != 1 {
		t.Errorf("final creates = %d, want 1 (only A1 created)", got)
	}
	if !pool.holds(b1) || !pool.holds(c1) {
		t.Error("seeded replicas did not all survive the cascade")
	}
	if got := exec.resolveCount("app-a"); got != 2 {
		t.Errorf("app-a image preflights = %d, want 2 (A1 success, A2 timeout)",
			got)
	}
	if got := exec.resolveCount("app-b"); got != 1 {
		t.Errorf("app-b image preflights = %d, want 1", got)
	}
}

// TestHandleCascadeReleaseDuringA2PreflightStaysSpeculationFree is the
// release-order control: A1 releases its counted container WHILE A2 is still
// blocked in image preflight. Freeing capacity during preflight must not
// become an A2 admission probe, reservation, or durable attempt; A2 still
// times out pending, and the accounting reconciles to three idle replicas.
func TestHandleCascadeReleaseDuringA2PreflightStaysSpeculationFree(t *testing.T) {
	// Given: B1/C1 seeded; A1 holds the third container busy.
	exec := newRunnerCascadeExecutor()
	pool := exec.pool
	b1 := pool.seed("app-b")
	c1 := pool.seed("app-c")
	apps := []*PreparedApp{
		buildFn(fnSpec{
			name: "app-a", image: "img-a",
			rules: []app.EventRule{cascadeKindRule("alpha")},
		}, exec),
		buildFn(fnSpec{
			name: "app-b", image: "img-b",
			rules: []app.EventRule{cascadeKindRule("beta")},
		}, exec),
		buildFn(fnSpec{
			name: "app-c", image: "img-c",
			rules: []app.EventRule{cascadeKindRule("gamma")},
		}, exec),
	}
	r := NewWithMetrics(apps, testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(4)
	r.warmWait = time.Minute

	ctxA1, stateA1 := newCascadeDeliveryState()
	a1Done := make(chan error, 1)
	go func() {
		a1Done <- r.Handle(ctxA1, "msg-a1", map[string]any{"kind": "alpha"})
	}()
	waitCascadeEntry(t, exec.aEntered, a1Done, "A1")

	// When: A2 is held inside its preflight, then A1 releases first.
	exec.aGateArmed.Store(true)
	ctxA2, stateA2 := newCascadeDeliveryState()
	a2Done := make(chan error, 1)
	go func() {
		a2Done <- r.Handle(ctxA2, "msg-a2", map[string]any{"kind": "alpha"})
	}()
	waitRegressionSignal(t, exec.aGateEnter, "A2 preflight to start")

	close(exec.aRelease)
	if err := waitRegressionHandle(t, a1Done); err != nil {
		t.Fatalf("A1 Handle = %v, want nil", err)
	}
	if got := pool.idleCount("app-a"); got != 1 {
		t.Fatalf("app-a idle after A1 released early = %d, want 1", got)
	}

	// Then: A1's freed capacity must not become an A2 admission, reservation,
	// or durable attempt while A2 is still preflighting.
	if got := pool.admissionCount("app-a"); got != 1 {
		t.Fatalf("app-a admissions with capacity freed mid-preflight = %d, "+
			"want 1 (release must not trigger speculative admission)", got)
	}
	if got := pool.reservedCount(); got != 0 {
		t.Fatalf("reservations with capacity freed mid-preflight = %d, want 0",
			got)
	}
	if attempts, failures, exhausted := cascadeStateCounts(stateA2); attempts != 0 || failures != 0 || exhausted != 0 {
		t.Fatalf("A2 durable footprint mid-preflight = attempts %d, failures "+
			"%d, exhausted %d; want none", attempts, failures, exhausted)
	}
	if got := pool.warmTotal(); got != 3 {
		t.Fatalf("warmTotal after early A1 release = %d, want 3", got)
	}

	// When: A2's preflight then times out.
	close(exec.aGateRelease)
	if err := waitRegressionHandle(t, a2Done); !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("A2 Handle after preflight timeout = %v, want ErrInvocationNotEligible",
			err)
	}

	// Then: still no attempt, no extra admission, accounting reconciles.
	if attempts, failures, exhausted := cascadeStateCounts(stateA2); attempts != 0 || failures != 0 || exhausted != 0 {
		t.Fatalf("A2 durable footprint after timeout = attempts %d, failures "+
			"%d, exhausted %d; want none", attempts, failures, exhausted)
	}
	if got := pool.admissionCount("app-a"); got != 1 {
		t.Fatalf("app-a admissions after A2 timeout = %d, want 1", got)
	}
	if attempts, _, _ := cascadeStateCounts(stateA1); attempts != 1 {
		t.Errorf("A1 durable attempts = %d, want 1", attempts)
	}
	if !stateA1.IsComplete("app-a/index.run") {
		t.Error("A1 invocation was not marked complete")
	}
	if got := pool.creationCount(); got != 1 {
		t.Errorf("creates = %d, want 1 (release-first created nothing)", got)
	}
	if got := pool.liveCount(); got != 3 {
		t.Errorf("live containers = %d, want 3", got)
	}
	for _, appName := range []string{"app-a", "app-b", "app-c"} {
		if got := pool.idleCount(appName); got != 1 {
			t.Errorf("%s final idle replicas = %d, want 1", appName, got)
		}
	}
	if got := pool.reservedCount(); got != 0 {
		t.Errorf("final reservations = %d, want 0", got)
	}
	if got := pool.pendingDemandTotal(); got != 0 {
		t.Errorf("final pending demand = %d, want 0", got)
	}
	if !pool.holds(b1) || !pool.holds(c1) {
		t.Error("seeded replicas did not survive the release-order control")
	}
}
