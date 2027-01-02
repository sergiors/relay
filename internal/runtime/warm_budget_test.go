//go:build !integration && !e2e

package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/observability/metrics"
)

// warmCount reads the cache's global warm-budget usage under its lock.
func warmCount(cc *containerCache) int {
	cc.warmMu.Lock()
	defer cc.warmMu.Unlock()
	return cc.warmCount
}

// setWarm sets the cache's global bound and publishes its capacity gauge.
func setWarm(cc *containerCache, max int) {
	cc.warmMu.Lock()
	cc.maxWarm = max
	cc.lazyInitWarmLocked()
	cc.publishWarmGaugesLocked()
	cc.warmMu.Unlock()
}

// TestResolveManagerOptionsMaxWarmContainers pins the WithMaxWarmContainers
// option contract: an explicit positive value is honored, and a non-positive or
// unset value falls back to DefaultMaxWarmContainers (never "unbounded").
func TestResolveManagerOptionsMaxWarmContainers(t *testing.T) {
	if got := resolveManagerOptions(nil).maxWarmContainers; got != DefaultMaxWarmContainers {
		t.Fatalf("default maxWarmContainers = %d, want %d", got, DefaultMaxWarmContainers)
	}
	if got := resolveManagerOptions([]ManagerOption{WithMaxWarmContainers(3)}).maxWarmContainers; got != 3 {
		t.Fatalf("explicit maxWarmContainers = %d, want 3", got)
	}
	for _, bad := range []int{0, -1} {
		optsBad := []ManagerOption{WithMaxWarmContainers(bad)}
		if got := resolveManagerOptions(optsBad).maxWarmContainers; got != DefaultMaxWarmContainers {
			t.Errorf("non-positive maxWarmContainers %d resolved to %d, want default %d", bad, got, DefaultMaxWarmContainers)
		}
	}
	if DefaultMaxWarmContainers != 8 {
		t.Fatalf("DefaultMaxWarmContainers = %d, want 8 (mirrors config)", DefaultMaxWarmContainers)
	}
}

// TestWarmBudgetUnboundedByDefault pins that a directly constructed cache (no
// bound configured) admits unconditionally and counts nothing, so existing
// in-package callers are unchanged and a nil permit is returned.
func TestWarmBudgetUnboundedByDefault(t *testing.T) {
	cc := newContainerCache()
	permit, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil {
		t.Fatalf("reserveWarmFor (unbounded): %v", err)
	}
	if permit != nil {
		t.Fatalf("reserveWarmFor (unbounded) = %+v, want nil permit", permit)
	}
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount (unbounded) = %d, want 0", got)
	}
}

// TestWarmBudgetCountsAndReleases pins the basic reserve/release accounting and
// that the capacity/usage gauges are published.
func TestWarmBudgetCountsAndReleases(t *testing.T) {
	reg := metrics.New()
	cc := newContainerCache()
	cc.metrics = reg
	setWarm(cc, 2)

	if got := reg.Gauge(metrics.MetricRuntimeWarmCapacity); got != 2 {
		t.Fatalf("warm capacity gauge = %v, want 2", got)
	}

	p1, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil || p1 == nil {
		t.Fatalf("reserve 1 = (%v, %v), want a permit", p1, err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after 1 = %d, want 1", got)
	}
	if got := reg.Gauge(metrics.MetricRuntimeWarmContainers); got != 1 {
		t.Fatalf("warm usage gauge = %v, want 1", got)
	}
	p1.Release()
	p1.Release() // idempotent
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after release = %d, want 0", got)
	}
}

// TestWarmBudgetHardBoundAllBusyBackpressures pins that when every warm
// container is busy (none idle), a reserve WAITS (backpressure) rather than
// over-committing, and returns the context error on timeout.
func TestWarmBudgetHardBoundAllBusyBackpressures(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)

	blockA := newBlockingContainer(1)
	blockB := newBlockingContainer(1)
	built := 0
	ff.build = func() *fakeContainer {
		built++
		if built == 1 {
			return blockA
		}
		return blockB
	}
	doneA := make(chan error, 1)
	doneB := make(chan error, 1)
	go func() {
		doneA <- cc.execute(context.Background(), "fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil)
	}()
	<-blockA.entered
	go func() {
		doneB <- cc.execute(context.Background(), "fn-b", "img-1", 1, ff.start(), "h", []byte(`{}`), nil)
	}()
	<-blockB.entered

	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount = %d, want 2", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	_, err := cc.reserveWarmFor(ctx, WarmRequest{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("reserveWarmFor at bound = %v, want context.DeadlineExceeded", err)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after blocked reserve = %d, want 2 (no over-commit)", got)
	}

	// Releasing one busy container frees a slot; the next reserve succeeds.
	close(blockA.release)
	if err := <-doneA; err != nil {
		t.Fatalf("blockA execute: %v", err)
	}
	permit, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor after release = (%v, %v), want a permit", permit, err)
	}
	permit.Release()
	close(blockB.release)
	if err := <-doneB; err != nil {
		t.Fatalf("blockB execute: %v", err)
	}
}

// TestWarmBudgetEvictsGloballyOldestIdle pins LRU eviction: at the bound, a new
// container evicts the globally OLDEST healthy idle container across all apps
// (not merely the requesting app's), with the warm_eviction reason, without
// evicting a busy one.
func TestWarmBudgetEvictsGloballyOldestIdle(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	// Seed two idle containers (bound 2), stamping distinct idleSince values.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed a: %v", err)
	}
	clk.Advance(time.Minute)
	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed b: %v", err)
	}
	a := ff.allContainers()[0]
	b := ff.allContainers()[1]

	// A direct acquire for a third app at the bound must evict the oldest idle
	// (fn-a's, idle at t0) and create a fresh container, keeping the count at 2.
	if err := runInvoke(t, cc, ff, "fn-c", "img-1", 1, "h"); err != nil {
		t.Fatalf("acquire c: %v", err)
	}

	if got := a.reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Fatalf("oldest idle (fn-a) reasons = %v, want [%s]", got, reasonWarmEviction)
	}
	if got := b.reasons(); len(got) != 0 {
		t.Fatalf("younger idle (fn-b) was evicted: %v", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount = %d, want 2", got)
	}
}

// TestWarmBudgetNeverEvictsBusy pins that a busy container is never chosen for
// eviction: at the bound with the only container busy, a direct acquire is
// refused with ErrWarmBudgetSaturated (non-blocking, so it never holds a claimed
// attempt) rather than killing the busy container.
func TestWarmBudgetNeverEvictsBusy(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)

	busy := newBlockingContainer(1)
	ff.build = func() *fakeContainer { return busy }
	done := make(chan error, 1)
	go func() {
		done <- cc.execute(context.Background(), "fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil)
	}()
	<-busy.entered

	err := cc.execute(context.Background(), "fn-b", "img-1", 1, ff.start(), "h", []byte(`{}`), nil)
	if !errors.Is(err, ErrWarmBudgetSaturated) {
		t.Fatalf("execute for fn-b at bound = %v, want ErrWarmBudgetSaturated", err)
	}
	if got := busy.reasons(); len(got) != 0 {
		t.Fatalf("busy container was evicted: %v", got)
	}
	close(busy.release)
	if err := <-done; err != nil {
		t.Fatalf("busy execute: %v", err)
	}
}

// permitCandidate returns permit's exclusively reserved idle container.
func permitCandidate(t *testing.T, permit *WarmPermit) *pooledContainer {
	t.Helper()
	if permit == nil || permit.pool == nil {
		t.Fatalf("permit = %+v, want a candidate reservation", permit)
	}
	permit.pool.mu.Lock()
	defer permit.pool.mu.Unlock()
	permit.mu.Lock()
	defer permit.mu.Unlock()
	return permit.candidate
}

// pcReservedBy returns pc's current exclusive reservation, or nil.
func pcReservedBy(pool *appPool, pc *pooledContainer) *WarmPermit {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	return pc.reservedBy
}

// TestWarmBudgetReservedCandidateExclusivityNoPostClaimSaturation pins the
// admission-to-execute race on the real cache path: with maxWarm=1 and one
// idle pooled container, A is admitted at capacity by EXCLUSIVELY reserving
// that concrete container. No other lease, reservation, or opportunistic
// eviction can take it, so A's post-claim execute leases the exact reserved
// container instead of refusing with ErrWarmBudgetSaturated. The steps run
// sequentially, so the interleaving is exact and needs no sleeps.
func TestWarmBudgetReservedCandidateExclusivityNoPostClaimSaturation(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)

	// Given: one idle pooled container, at the bound.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	idle := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	idlePC := mustIdle(t, pool, idle)
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after seed = %d, want 1 (at bound)", got)
	}
	if got := pool.idleCandidateSnapshot().idleCount; got != 1 {
		t.Fatalf("available idle candidates = %d, want 1 "+
			"(seeded container idle)", got)
	}

	// When A reserves at capacity for the same app/image, it exclusively
	// reserves the seeded idle container without adding a counted slot.
	permitA, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil {
		t.Fatalf("A reserveWarmFor: %v", err)
	}
	if permitA == nil || permitA.pool != pool {
		t.Fatalf("A permit pool = %v, want fn-a pool %p", permitA, pool)
	}
	if permitA.hasCountedSlot() {
		t.Fatal("A candidate already holds a counted slot, want reservation only")
	}
	if got := permitCandidate(t, permitA); got != idlePC {
		t.Fatalf("A candidate = %p, want seeded idle %p", got, idlePC)
	}
	if got := pcReservedBy(pool, idlePC); got != permitA {
		t.Fatalf("seeded container reservedBy = %p, want A permit %p", got, permitA)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after A reserve = %d, want 1 (candidate adds no slot)", got)
	}
	defer permitA.Release()

	// Then no other path can steal the reserved candidate: it does not
	// count as available idle, a second reservation finds nothing to take,
	// and opportunistic create-time eviction refuses rather than evicting it.
	if got := pool.idleCandidateSnapshot().idleCount; got != 0 {
		t.Fatalf("available idle candidates = %d, want none "+
			"(reserved candidate excluded)", got)
	}
	if got := pool.idleCandidateSnapshot().idleCount; got != 0 {
		t.Fatalf("pool available idle candidates = %d, want none (a "+
			"reserved candidate reported as available idle)", got)
	}
	if got := pool.idleCandidateSnapshot().idleCount; got != 0 {
		t.Fatalf("available candidate count = %d, want none (candidate reserved)", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if _, err := cc.reserveWarmFor(ctx, WarmRequest{App: "fn-a", Image: "img-1"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("B reserveWarmFor over held candidate = %v, want DeadlineExceeded (waits, never steals)", err)
	}
	slot, err := cc.ensureWarmSlot(context.Background())
	if !errors.Is(err, ErrWarmBudgetSaturated) {
		t.Fatalf("direct ensureWarmSlot = %v, want ErrWarmBudgetSaturated", err)
	}
	if slot != nil {
		t.Fatalf("direct ensureWarmSlot permit = %+v, want nil", slot)
	}
	if cc.evictOldestIdle(context.Background()) {
		t.Fatal("evictOldestIdle evicted the exclusively reserved candidate")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after refused steals = %d, want 1", got)
	}
	if got := idle.reasons(); len(got) != 0 {
		t.Fatalf("reserved container was discarded: %v", got)
	}
	if got := idle.attempts(); got != 0 {
		t.Fatalf("discard attempts on reserved container = %d, want 0", got)
	}

	// When A executes (the post-claim step), it leases its exact reserved
	// container: no create, no ErrWarmBudgetSaturated, count unchanged.
	err = cc.execute(
		WithWarmPermit(context.Background(), permitA),
		"fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	)
	if err != nil {
		t.Fatalf("A execute on reserved candidate = %v, want nil (no post-claim saturation)", err)
	}
	if errors.Is(err, ErrWarmBudgetSaturated) {
		t.Fatal("A execute returned ErrWarmBudgetSaturated after exclusive reservation")
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations after A execute = %d, want 1 (leased reserved container)", got)
	}
	if got := idle.calls(); got != 2 {
		t.Fatalf("seeded container invocations = %d, want 2 (seed + A reuse)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after A execute = %d, want 1", got)
	}
	if got := pcReservedBy(pool, idlePC); got != nil {
		t.Fatalf("reservedBy after A lease/return = %p, want nil", got)
	}
	// The runner's deferred Release is a no-op for a consumed candidate:
	// the leased container still owns the single counted slot.
	permitA.Release()
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consumed Release = %d, want 1", got)
	}
	if got := idle.reasons(); len(got) != 0 {
		t.Fatalf("reserved container discarded on reuse: %v", got)
	}
}

// TestWarmBudgetCrossAppCandidateReplacementTransfersSlot pins the other
// post-claim branch: a candidate reserved for app A is used by an execute
// for app B, which must create. Admission's reservation is converted by
// evicting the reserved container and transferring its counted slot on
// confirmed removal — never ErrWarmBudgetSaturated, never over the bound.
func TestWarmBudgetCrossAppCandidateReplacementTransfersSlot(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-b", Image: "img-1"})
	if err != nil {
		t.Fatalf("B reserveWarmFor: %v", err)
	}
	if permit == nil {
		t.Fatal("B permit = nil, want candidate reservation")
	}
	defer permit.Release()
	if got := permitCandidate(t, permit); got == nil || got.c != seeded {
		t.Fatalf("B candidate = %p, want seeded fn-a container %p", got, seeded)
	}

	// When: B executes after claiming, carrying the candidate permit.
	err = cc.execute(
		WithWarmPermit(context.Background(), permit),
		"fn-b", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	)
	if err != nil {
		t.Fatalf("B execute = %v, want nil (slot transferred, no saturation)", err)
	}
	if errors.Is(err, ErrWarmBudgetSaturated) {
		t.Fatal("pre-admitted B execute returned ErrWarmBudgetSaturated")
	}
	if got := seeded.reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Fatalf("reserved fn-a container reasons = %v, want [%s]", got, reasonWarmEviction)
	}
	if got := ff.count(); got != 2 {
		t.Fatalf("creations = %d, want 2 (seed + B replacement)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after transferred replacement = %d, want 1 (bound held)", got)
	}
	permit.Release() // consumed by the replacement container: no-op
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consumed Release = %d, want 1", got)
	}

	// Then: discarding the replacement releases the transferred slot once.
	replacement := ff.allContainers()[1]
	poolB := cc.poolFor("fn-b", 1)
	poolB.evictIdleContainer(context.Background(), mustIdle(t, poolB, replacement))
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after replacement discard = %d, want 0", got)
	}
}

// TestWarmBudgetCandidateReleaseReturnsIdleWithoutDiscarding pins the
// cancel/no-execute path: releasing an unused candidate reservation returns
// the container to normal idle availability without destroying it and
// without changing the counted total.
func TestWarmBudgetCandidateReleaseReturnsIdleWithoutDiscarding(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	idlePC := mustIdle(t, pool, seeded)

	permit, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil {
		t.Fatalf("reserveWarmFor: %v", err)
	}
	if got := pcReservedBy(pool, idlePC); got != permit {
		t.Fatalf("reservedBy = %p, want permit %p", got, permit)
	}

	permit.Release()
	permit.Release() // idempotent
	if got := pcReservedBy(pool, idlePC); got != nil {
		t.Fatalf("reservedBy after Release = %p, want nil", got)
	}
	if got := pool.idleCandidateSnapshot().idleCount; got != 1 {
		t.Fatalf("available idle candidates = %d, want 1 "+
			"(released candidate idle-available again)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after candidate Release = %d, want 1 (no slot added or freed)", got)
	}
	if got := seeded.reasons(); len(got) != 0 {
		t.Fatalf("released candidate was discarded: %v", got)
	}
	if got := seeded.attempts(); got != 0 {
		t.Fatalf("discard attempts on released candidate = %d, want 0", got)
	}
	// It can be leased again normally.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("reuse after Release: %v", err)
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations after reuse = %d, want 1", got)
	}
	if got := seeded.calls(); got != 2 {
		t.Fatalf("seeded invocations = %d, want 2", got)
	}
}

// TestWarmBudgetCandidateReleaseWakesBlockedPoolAcquire pins that releasing an
// unused candidate reservation returns it to idle AND wakes a compatible pool
// acquire already blocked at the pool bound, so the waiter leases the returned
// container instead of sleeping until its context expires.
func TestWarmBudgetCandidateReleaseWakesBlockedPoolAcquire(t *testing.T) {
	cc, ff, reg := newMetricsCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	idlePC := mustIdle(t, pool, seeded)

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor = (%v, %v), want a candidate permit", permit, err)
	}
	if got := pcReservedBy(pool, idlePC); got != permit {
		t.Fatalf("reservedBy = %p, want permit %p", got, permit)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type acquireResult struct {
		lease *containerLease
		err   error
	}
	acqRes := make(chan acquireResult, 1)
	go func() {
		lease, err := cc.acquire(ctx, "fn-a", "img-1", 1, ff.start())
		acqRes <- acquireResult{lease: lease, err: err}
	}()

	// Barrier: recordWaitLocked increments the waits counter under p.mu
	// immediately before the acquire snapshots p.notify and parks, so once it
	// moves the waiter is guaranteed to observe the release below.
	if !pollUntil(nil, 2*time.Second, func() bool {
		return reg.CounterLabels(metrics.MetricRuntimeContainerWaits, fnLabels("fn-a")) >= 1
	}) {
		t.Fatal("compatible pool acquire never parked at the pool bound")
	}

	permit.Release()

	var res acquireResult
	select {
	case res = <-acqRes:
	case <-deadlockGuard(t):
		t.Fatal("blocked pool acquire was not woken by candidate release")
	}
	if res.err != nil {
		t.Fatalf("blocked pool acquire after release = %v, want nil", res.err)
	}
	if res.lease == nil || res.lease.pc != idlePC {
		t.Fatalf("acquired lease = %+v, want released candidate %p", res.lease, idlePC)
	}
	res.lease.release()
	permit.Release() // idempotent
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after woken acquire release = %d, want 1", got)
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations = %d, want 1 (reused released candidate)", got)
	}
}

// TestWarmBudgetCompatibleCandidatePreferredOverOlderCrossApp pins request
// hints: at capacity a same-app/image candidate wins over an older
// cross-app idle container instead of evicting the older one.
func TestWarmBudgetCompatibleCandidatePreferredOverOlderCrossApp(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed a (older): %v", err)
	}
	clk.Advance(time.Minute)
	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed b (younger, compatible later): %v", err)
	}
	a, b := ff.allContainers()[0], ff.allContainers()[1]

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-b", Image: "img-1"})
	if err != nil {
		t.Fatalf("reserveWarmFor fn-b: %v", err)
	}
	defer permit.Release()
	cand := permitCandidate(t, permit)
	if cand == nil || cand.c != b {
		t.Fatalf("candidate = %v, want younger compatible fn-b container", cand)
	}
	if got := a.reasons(); len(got) != 0 {
		t.Fatalf("older fn-a container touched: %v", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount = %d, want 2", got)
	}
}

// TestWarmBudgetCandidateUnconfirmedRemovalIsInfraErrorNotSaturation pins
// eviction-failure accounting for a pre-admitted candidate: when the
// reserved container's physical removal cannot be confirmed, its slot
// stays counted, no replacement is created, and the error is the
// infrastructure sentinel — never ErrWarmBudgetSaturated.
func TestWarmBudgetCandidateUnconfirmedRemovalIsInfraErrorNotSaturation(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	stuck := &fakeContainer{discardFails: true}
	ff.build = func() *fakeContainer { return stuck }
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after seed = %d, want 1", got)
	}

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-b", Image: "img-1"})
	if err != nil {
		t.Fatalf("reserveWarmFor: %v", err)
	}
	defer permit.Release()

	err = cc.execute(
		WithWarmPermit(context.Background(), permit),
		"fn-b", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	)
	if !errors.Is(err, errWarmCandidateLost) {
		t.Fatalf("B execute on unremovable candidate = %v, want errWarmCandidateLost", err)
	}
	if errors.Is(err, ErrWarmBudgetSaturated) {
		t.Fatalf("pre-admitted execute returned saturation sentinel: %v", err)
	}
	if stuck.attempts() == 0 {
		t.Fatal("replacement never attempted teardown of reserved candidate")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after unconfirmed removal = %d, want 1 (slot stays reserved)", got)
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations = %d, want 1 (no replacement on phantom capacity)", got)
	}
}

// TestWarmBudgetUnconfirmedCandidateRemovalRetriedByMaintenance pins the
// transient-cleanup-failure acceptance criterion: a reserved candidate whose
// first removal is unconfirmed keeps its old slot counted, and the existing
// maintenance pass retries removal and releases that slot only after physical
// removal is confirmed, without over-committing the bound.
func TestWarmBudgetUnconfirmedCandidateRemovalRetriedByMaintenance(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	stuck := &fakeContainer{discardFails: true}
	ff.build = func() *fakeContainer { return stuck }
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after seed = %d, want 1", got)
	}

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-b", Image: "img-1"})
	if err != nil {
		t.Fatalf("reserveWarmFor: %v", err)
	}
	defer permit.Release()
	err = cc.execute(
		WithWarmPermit(context.Background(), permit),
		"fn-b", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	)
	if !errors.Is(err, errWarmCandidateLost) {
		t.Fatalf("execute with unconfirmed candidate removal = %v, want errWarmCandidateLost", err)
	}
	if got := stuck.attempts(); got != 1 {
		t.Fatalf("discard attempts after failed first removal = %d, want 1", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after unconfirmed removal = %d, want 1 (slot retained)", got)
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations after unconfirmed removal = %d, want 1 (no overcommit)", got)
	}

	stuck.mu.Lock()
	stuck.discardFails = false
	stuck.mu.Unlock()
	// A maintenance pass drives the retry of the still-unconfirmed candidate.
	cc.evictIdleContext(context.Background())

	if got := stuck.attempts(); got != 2 {
		t.Fatalf("discard attempts after maintenance retry = %d, want 2", got)
	}
	if got := stuck.reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Fatalf("retried discard reasons = %v, want [%s]", got, reasonWarmEviction)
	}
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after confirmed maintenance retry = %d, want 0", got)
	}
	// The released slot is usable once and the bound remains hard.
	next, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil || next == nil {
		t.Fatalf("reserve after confirmed retry = (%v, %v), want a permit", next, err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after post-retry reserve = %d, want 1", got)
	}
	next.Release()
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after post-retry release = %d, want 0", got)
	}
}

// TestWarmBudgetReservedCandidateSurvivesAgeEviction pins that idle-age
// maintenance does not steal an exclusively reserved candidate, while an
// unreserved idle container of the same age is evicted.
func TestWarmBudgetReservedCandidateSurvivesAgeEviction(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed a: %v", err)
	}
	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed b: %v", err)
	}
	a, b := ff.allContainers()[0], ff.allContainers()[1]
	poolA := cc.poolFor("fn-a", 1)

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil {
		t.Fatalf("reserveWarmFor: %v", err)
	}
	defer permit.Release()

	// Age maintenance past the timeout: reserved fn-a survives, fn-b goes.
	now := clk.Now().Add(2 * time.Hour)
	poolA.evictIdle(context.Background(), now, time.Hour)
	cc.poolFor("fn-b", 1).evictIdle(context.Background(), now, time.Hour)

	if got := a.reasons(); len(got) != 0 {
		t.Fatalf("reserved candidate age-evicted: %v", got)
	}
	if got := b.reasons(); len(got) != 1 || got[0] != reasonIdleTimeout {
		t.Fatalf("unreserved idle reasons = %v, want [%s]", got, reasonIdleTimeout)
	}
	if got := pcReservedBy(poolA, mustIdle(t, poolA, a)); got != permit {
		t.Fatal("candidate reservation lost during age eviction")
	}
}

// TestWarmBudgetCandidateResolvedByImageInvalidationTransfersSlot pins the
// generation-retirement path: when the reserved container's image is
// invalidated before execute, confirmed removal transfers its counted
// slot to the permit (total unchanged); releasing the unused permit then
// frees that transferred slot exactly once.
func TestWarmBudgetCandidateResolvedByImageInvalidationTransfersSlot(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil {
		t.Fatalf("reserveWarmFor: %v", err)
	}
	if permit.hasCountedSlot() {
		t.Fatal("candidate holds a counted slot before invalidation")
	}

	cc.invalidateImage("img-1")

	if got := seeded.reasons(); len(got) != 1 || got[0] != reasonImageChanged {
		t.Fatalf("invalidated candidate reasons = %v, want [%s]", got, reasonImageChanged)
	}
	if !permit.hasCountedSlot() {
		t.Fatal("confirmed invalidation did not transfer the counted slot to the permit")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after transfer = %d, want 1 (transfer, not release + reserve)", got)
	}
	permit.Release()
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after unused Release = %d, want 0 (transferred slot freed once)", got)
	}
	permit.Release()
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after second Release = %d, want 0 (idempotent)", got)
	}
}

// TestWarmBudgetCandidateResolvedByShutdown pins the shutdown path: closing
// the cache discards the reserved container, confirmed removal transfers
// its slot to the permit, and a later execute fails closed with
// errPoolClosed rather than the saturation sentinel.
func TestWarmBudgetCandidateResolvedByShutdown(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil {
		t.Fatalf("reserveWarmFor: %v", err)
	}

	cc.close()

	if got := seeded.reasons(); len(got) != 1 || got[0] != reasonShutdown {
		t.Fatalf("shutdown discard reasons = %v, want [%s]", got, reasonShutdown)
	}
	if !permit.hasCountedSlot() {
		t.Fatal("confirmed shutdown removal did not transfer the counted slot")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after shutdown transfer = %d, want 1", got)
	}
	err = cc.execute(
		WithWarmPermit(context.Background(), permit),
		"fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	)
	if !errors.Is(err, errPoolClosed) {
		t.Fatalf("execute after shutdown = %v, want errPoolClosed", err)
	}
	if errors.Is(err, ErrWarmBudgetSaturated) {
		t.Fatalf("execute after shutdown returned saturation: %v", err)
	}
	// The deferred Release inside acquire frees the transferred slot once.
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after post-shutdown execute = %d, want 0", got)
	}
}

// TestWarmBudgetReuseDoesNotGrowCount pins that leasing an existing idle
// container neither grows the count nor creates a container: the bound is a
// bound on containers, not on invocations.
func TestWarmBudgetReuseDoesNotGrowCount(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	for i := 0; i < 5; i++ {
		if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
			t.Fatalf("reuse %d: %v", i, err)
		}
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations = %d, want 1 (reused)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount = %d, want 1", got)
	}
}

// TestWarmBudgetConcurrentHardBoundAcrossApps hammers concurrent acquires
// across many apps against a small global bound and proves the number of live
// regular containers never exceeds it. It is the cross-app (not per-app)
// guarantee: per-app caps are all 1, but the sum is bounded by maxWarm.
func TestWarmBudgetConcurrentHardBoundAcrossApps(t *testing.T) {
	cc, ff := newTestCache()
	const bound = 3
	setWarm(cc, bound)

	// Track the peak observed regular-container count. Each busy container is
	// held for a short deterministic barrier so overlaps are real.
	var mu sync.Mutex
	peak := 0
	observe := func() {
		mu.Lock()
		if n := warmCount(cc); n > peak {
			peak = n
		}
		mu.Unlock()
	}

	const workers = 12
	var wg sync.WaitGroup
	releaseAll := make(chan struct{})
	// Each worker runs a bounded number of acquire/release cycles against its
	// own app; containers are non-blocking, so the loops are iteration-bounded.
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			name := fmt.Sprintf("fn-%d", w)
			for i := 0; i < 30; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				l, err := cc.acquire(ctx, name, "img-1", 1, ff.start())
				cancel()
				if err != nil {
					continue
				}
				observe()
				l.release()
			}
		}(w)
	}
	wg.Wait()
	close(releaseAll)

	if peak > bound {
		t.Fatalf("peak live warm containers = %d, want <= %d (global hard bound)", peak, bound)
	}
}

// TestWarmBudgetFailedCreationAfterEviction keeps the accounting safe when a
// start fails after an eviction freed a slot: the reservation is rolled back, no
// slot leaks, and a subsequent reserve still succeeds.
func TestWarmBudgetFailedCreationAfterEviction(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	// Seed an idle container, then arm the next create to fail.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	idle := ff.allContainers()[0]
	ff.startErr = errors.New("start boom")

	err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h")
	if err == nil {
		t.Fatal("execute with a failing start returned nil")
	}
	// The oldest idle (fn-a) was evicted to make room, and the failed create
	// released its reservation.
	if got := idle.reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Fatalf("evicted idle reasons = %v, want [%s]", got, reasonWarmEviction)
	}
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after failed create = %d, want 0 (reservation rolled back)", got)
	}
	// A later reserve fits the whole bound.
	permit, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor after failed create = (%v, %v), want a permit", permit, err)
	}
	permit.Release()
}

// TestWarmBudgetDiscardFailureKeepsSlotReserved pins the conservative teardown
// policy: when an idle container's physical removal cannot be confirmed, its
// global warm-budget slot stays reserved and the container is queued for the
// maintenance removal retry until removal is confirmed, so the counted bound is
// never exceeded by an orphan. At the bound the next create cannot free
// capacity, so the acquire is refused through the warm saturation/backpressure
// sentinel (never charging an attempt), the teardown is attempted, and a
// replacement container is never admitted.
func TestWarmBudgetDiscardFailureKeepsSlotReserved(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	stuck := &fakeContainer{discardFails: true}
	ff.build = func() *fakeContainer { return stuck }
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount = %d, want 1", got)
	}

	// The bound forces an eviction of the idle, un-removable container. Its
	// removal cannot be confirmed, so its slot stays reserved and the
	// replacement create is refused with the saturation sentinel rather than
	// over-committing the bound.
	err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h")
	if !errors.Is(err, ErrWarmBudgetSaturated) {
		t.Fatalf("second acquire = %v, want ErrWarmBudgetSaturated", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after failed eviction = %d, want 1 (slot reserved, never over max)", got)
	}
	if stuck.attempts() == 0 {
		t.Fatal("eviction never attempted the teardown")
	}

	// A fresh container is never admitted on the phantom capacity: every later
	// acquire at the bound is refused the same way and the slot stays reserved.
	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); !errors.Is(err, ErrWarmBudgetSaturated) {
		t.Fatalf("third acquire = %v, want ErrWarmBudgetSaturated", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after repeated failed eviction = %d, want 1", got)
	}
	// The failed container was never replaced in the pool either.
	if got := ff.count(); got != 1 {
		t.Fatalf("creations = %d, want 1 (no replacement on unconfirmed removal)", got)
	}
}

// TestWarmBudgetConfirmedRemovalReleasesSlot pins the complementary half: when
// the physical container IS confirmed removed, its slot is returned exactly once,
// so the bound is available again and a replacement can be admitted.
func TestWarmBudgetConfirmedRemovalReleasesSlot(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	// Discard the idle container successfully; its removal is confirmed.
	c := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	if !pool.evictIdleContainer(context.Background(), mustIdle(t, pool, c)) {
		t.Fatal("confirmed eviction must report the slot as freed")
	}
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after confirmed eviction = %d, want 0 (slot released)", got)
	}
	// The bound now has room again.
	permit, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor after confirmed eviction = (%v, %v), want a permit", permit, err)
	}
	permit.Release()
}

// TestWarmBudgetCloseUnblocksWaiters pins that a blocked reserve on a
// saturated budget is unblocked by cache close and returns errPoolClosed.
func TestWarmBudgetCloseUnblocksWaiters(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	busy := newBlockingContainer(1)
	ff.build = func() *fakeContainer { return busy }
	done := make(chan error, 1)
	go func() {
		done <- cc.execute(context.Background(), "fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil)
	}()
	<-busy.entered

	reserveErr := make(chan error, 1)
	go func() {
		_, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
		reserveErr <- err
	}()
	// Give the waiter a moment to block at the bound, then close.
	time.Sleep(20 * time.Millisecond)
	cc.closeWarm()

	select {
	case err := <-reserveErr:
		if !errors.Is(err, errPoolClosed) {
			t.Fatalf("blocked reserve after close = %v, want errPoolClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("closeWarm did not unblock the reserve waiter")
	}
	close(busy.release)
	<-done
}

// TestWarmBudgetExecuteConsumesPermitAndReleasesOnDiscard proves the runtime
// half of the runner seam: a permit carried on the invocation context is
// consumed by the freshly created container, counted once, and released exactly
// once when that container is discarded.
func TestWarmBudgetExecuteConsumesPermitAndReleasesOnDiscard(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)

	permit, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor = (%v, %v), want a permit", permit, err)
	}
	ctx := WithWarmPermit(context.Background(), permit)
	if err := cc.execute(ctx, "fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after execute = %d, want 1", got)
	}
	// The runner's deferred Release is a no-op: the container owns the slot.
	permit.Release()
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after unused Release = %d, want 1 (container owns it)", got)
	}
	// Discarding the idle container returns the slot.
	c := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	pool.evictIdleContainer(context.Background(), mustIdle(t, pool, c))
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after discard = %d, want 0", got)
	}
}

// TestWarmBudgetExecuteReleasesPermitOnReuse proves that leasing an existing
// idle container (no create) releases the carried permit unused, so the counted
// slot is not leaked when Execute never attaches it to a container.
func TestWarmBudgetExecuteReleasesPermitOnReuse(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}

	permit, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor = (%v, %v), want a permit", permit, err)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount before execute = %d, want 2", got)
	}
	ctx := WithWarmPermit(context.Background(), permit)
	if err := cc.execute(ctx, "fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations = %d, want 1 (reused)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after reuse = %d, want 1 (permit released unused)", got)
	}
}

// mustIdle finds the idle pooledContainer wrapping c in pool's active
// generation. It fails the test when c is not currently idle.
func mustIdle(t *testing.T, p *appPool, c *fakeContainer) *pooledContainer {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active != nil {
		for _, pc := range p.active.idle {
			if pc.c == c {
				return pc
			}
		}
	}
	t.Fatalf("container is not idle in the active generation")
	return nil
}

// TestWarmBudgetCapacityAccessor pins Manager.WarmBudgetCapacity reflects the
// configured bound (0 for a Manager with no cache configured).
func TestWarmBudgetCapacityAccessor(t *testing.T) {
	m := &Manager{}
	if got := m.WarmBudgetCapacity(); got != 0 {
		t.Fatalf("WarmBudgetCapacity (no cache) = %d, want 0", got)
	}
	m.containers = newContainerCache()
	m.containers.maxWarm = 5
	if got := m.WarmBudgetCapacity(); got != 5 {
		t.Fatalf("WarmBudgetCapacity = %d, want 5", got)
	}
}

// TestWarmBudgetTransientBypassesBound pins that stale-version throwaway
// containers do not consume the global warm bound: with the bound fully used by
// a regular container, a retired-image request for another app is still served
// on a throwaway.
func TestWarmBudgetTransientBypassesBound(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-a", 1, "h"); err != nil {
		t.Fatalf("seed regular fn-a: %v", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after seed = %d, want 1", got)
	}

	// img-b is retired globally; fn-b's pool is created afterwards and seeded
	// from the cache-level retirement, so its request is served transiently.
	cc.invalidateImage("img-b")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cc.execute(ctx, "fn-b", "img-b", 1, ff.start(), "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("stale execute: %v", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount with a throwaway = %d, want 1 (transient outside bound)", got)
	}
}

// TestWarmBudgetManagerExecuteThroughPermit drives the production Manager.Execute
// path with a pre-admitted permit carried on the context (the runner seam) and
// proves the Manager consumes it: the container is created, counted once, and a
// second Execute reuses it without growing the count.
func TestWarmBudgetManagerExecuteThroughPermit(t *testing.T) {
	m := &Manager{maxConcurrentInvocations: 4}
	m.containers = newContainerCache()
	m.containers.maxWarm = 4

	started := 0
	m.startContainerFn = func(context.Context, string, resolvedImage, []string, app.ResourceLimits, RunMeta) (reusableContainer, error) {
		started++
		return &fakeContainer{}, nil
	}
	prepared := &Prepared{Name: "fn", Image: "img-1", Concurrency: 2}

	permit, err := m.AcquireWarmPermit(context.Background())
	if err != nil || permit == nil {
		t.Fatalf("AcquireWarmPermit = (%v, %v), want a permit", permit, err)
	}
	ctx := WithWarmPermit(context.Background(), permit)
	if err := m.Execute(ctx, prepared, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if started != 1 {
		t.Fatalf("starts = %d, want 1", started)
	}
	if got := warmCount(m.containers); got != 1 {
		t.Fatalf("warmCount = %d, want 1", got)
	}
	// The runner releases any unconsumed permit; the container owns this one.
	permit.Release()
	if got := warmCount(m.containers); got != 1 {
		t.Fatalf("warmCount after unused release = %d, want 1", got)
	}

	// A second Execute reuses the idle container; a carried permit is released
	// unused, so the count stays at 1.
	permit2, err := m.AcquireWarmPermit(context.Background())
	if err != nil || permit2 == nil {
		t.Fatalf("AcquireWarmPermit 2 = (%v, %v), want a permit", permit2, err)
	}
	if err := m.Execute(WithWarmPermit(context.Background(), permit2), prepared, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("Execute 2: %v", err)
	}
	if started != 1 {
		t.Fatalf("starts after reuse = %d, want 1", started)
	}
	if got := warmCount(m.containers); got != 1 {
		t.Fatalf("warmCount after reuse = %d, want 1", got)
	}
}
