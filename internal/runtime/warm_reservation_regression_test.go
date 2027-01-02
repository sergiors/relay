//go:build !integration && !e2e

package runtime

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// These regression tests pin the DESIRED warm-reservation budget contract at
// the cache boundary: reuse-first below the budget, no overcommit when a
// counted permit collides with a candidate reservation, surplus-replica
// victim selection, cold-start accounting, and fair first replicas.

// regressionCandidate returns permit's exclusively reserved idle container,
// or nil for a counted-only (or absent) permit.
func regressionCandidate(permit *WarmPermit) *pooledContainer {
	if permit == nil || permit.pool == nil {
		return nil
	}
	permit.pool.mu.Lock()
	defer permit.pool.mu.Unlock()
	permit.mu.Lock()
	defer permit.mu.Unlock()
	return permit.candidate
}

// regressionIdleCount returns the pool's active-generation idle containers.
func regressionIdleCount(p *appPool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active == nil {
		return 0
	}
	return len(p.active.idle)
}

// regressionGuardLimit bounds a barrier wait at 30 seconds, trimmed to the
// test deadline. It is a deadlock guard, never a scheduling mechanism: every
// scenario step is driven by an explicit channel.
func regressionGuardLimit(t *testing.T) time.Duration {
	t.Helper()
	limit := 30 * time.Second
	if deadline, ok := t.Deadline(); ok {
		if remaining := time.Until(deadline) - 2*time.Second; remaining < limit {
			limit = remaining
		}
	}
	if limit < time.Second {
		limit = time.Second
	}
	return limit
}

func waitRegressionSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(regressionGuardLimit(t)):
		t.Fatalf("deadlock guard: timed out waiting for %s", what)
	}
}

func waitRegressionErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(regressionGuardLimit(t)):
		t.Fatalf("deadlock guard: timed out waiting for an execution to finish")
		return nil
	}
}

// TestRegressionReuseFirstBelowBudgetSecuresCompatibleIdle pins the desired
// reuse-first rule: an admission BELOW the warm budget while a compatible
// idle container exists must secure THAT container for reuse — not consume a
// free budget slot while the idle container stays claimable by anyone. The
// execution then reuses it: one container, one create, no eviction.
func TestRegressionReuseFirstBelowBudgetSecuresCompatibleIdle(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 3)

	// Given: one idle compatible container; warm usage 1 of 3.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	idlePC := mustIdle(t, pool, seeded)

	// When: a second same-app delivery is admitted below the budget.
	permit, err := cc.reserveWarmFor(context.Background(),
		WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil {
		t.Fatalf("below-budget admission: %v", err)
	}
	defer permit.Release()

	// Then: the admission secures the existing idle container for reuse.
	cand := regressionCandidate(permit)
	switch {
	case cand == nil:
		t.Error("below-budget admission secured no idle candidate " +
			"(counted-only permit); want the compatible idle container " +
			"reserved for reuse")
	case cand.c != seeded:
		t.Errorf("below-budget admission candidate = container %p, want the "+
			"compatible idle %p", cand.c, seeded)
	}
	if cand != nil {
		if got := pcReservedBy(pool, idlePC); got != permit {
			t.Errorf("compatible idle reservedBy = %p, want the admitting "+
				"permit %p", got, permit)
		}
	}
	if got := warmCount(cc); got != 1 {
		t.Errorf("warmCount after below-budget reuse reservation = %d, want 1 "+
			"(reuse must not consume a free budget slot)", got)
	}

	// And: the execution reuses that container instead of creating another.
	if err := cc.execute(WithWarmPermit(context.Background(), permit),
		"fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got := ff.count(); got != 1 {
		t.Errorf("creations = %d, want 1 (reuse-first below budget)", got)
	}
	if got := seeded.calls(); got != 2 {
		t.Errorf("reused container calls = %d, want 2", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Errorf("warmCount after reuse = %d, want 1", got)
	}
	if got := seeded.reasons(); len(got) != 0 {
		t.Errorf("compatible idle was evicted: %v", got)
	}
}

// TestRegressionCountedPermitAndCandidateCollisionHoldBudget pins the desired
// collision contract: a counted permit taken below the bound and a candidate
// reservation taken AT the bound coexist without ever exceeding the budget;
// releasing the counted permit never frees or displaces the candidate; a
// refilled counted slot coexists with it; and the candidate's owner leases
// exactly its reserved container warm.
func TestRegressionCountedPermitAndCandidateCollisionHoldBudget(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)

	// Given: one idle container; warm usage 1 of 2.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	idlePC := mustIdle(t, pool, seeded)
	req := WarmRequest{App: "fn-a", Image: "img-1"}
	ctx := context.Background()

	// When: an unrelated app with no compatible idle takes the free slot...
	countedReq := WarmRequest{App: "fn-b", Image: "img-2"}
	counted, err := cc.reserveWarmFor(ctx, countedReq)
	if err != nil {
		t.Fatalf("counted admission: %v", err)
	}
	defer counted.Release()
	if got := warmCount(cc); got != 2 {
		t.Errorf("warmCount after counted admission = %d, want 2", got)
	}
	if cand := regressionCandidate(counted); cand != nil {
		t.Errorf("no-compatible-idle admission reserved candidate %p, want counted-only", cand)
	}

	// ...then another app reaches the bound and reserves the idle donor.
	candidate, err := cc.reserveWarmFor(ctx, countedReq)
	if err != nil {
		t.Fatalf("bound admission: %v", err)
	}
	defer candidate.Release()
	if got := warmCount(cc); got != 2 {
		t.Errorf("warmCount at bound with counted permit + candidate = %d, "+
			"want 2 (never overcommit)", got)
	}
	cand := regressionCandidate(candidate)
	if cand == nil || cand.c != seeded {
		t.Errorf("bound admission candidate = %v, want the idle container %p",
			cand, seeded)
	}
	if got := pcReservedBy(pool, idlePC); got != candidate {
		t.Errorf("idle reservedBy = %p, want the bound admission's permit %p",
			got, candidate)
	}

	// Then: a preflight failure releases the counted permit; the candidate
	// reservation must survive untouched with no double counting.
	counted.Release()
	if got := warmCount(cc); got != 1 {
		t.Errorf("warmCount after counted release = %d, want 1", got)
	}
	if got := pcReservedBy(pool, idlePC); got != candidate {
		t.Errorf("candidate reservation lost after counted release: "+
			"reservedBy = %p, want %p", got, candidate)
	}

	// The freed slot is re-granted while the candidate stays reserved.
	refill, err := cc.reserveWarmFor(ctx, req)
	if err != nil {
		t.Fatalf("refill admission: %v", err)
	}
	defer refill.Release()
	if got := warmCount(cc); got != 2 {
		t.Errorf("warmCount after refill = %d, want 2", got)
	}
	if got := pcReservedBy(pool, idlePC); got != candidate {
		t.Errorf("candidate displaced by refilled permit: reservedBy = %p, "+
			"want %p", got, candidate)
	}

	// And: the candidate's owner claims and leases exactly its container warm.
	if err := cc.execute(WithWarmPermit(ctx, candidate),
		"fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("candidate execute: %v", err)
	}
	if got := ff.count(); got != 1 {
		t.Errorf("creations = %d, want 1 (warm lease, no replacement)", got)
	}
	if got := seeded.calls(); got != 2 {
		t.Errorf("leased container calls = %d, want 2 (warm lease)", got)
	}
	if got := seeded.reasons(); len(got) != 0 {
		t.Errorf("candidate was evicted: %v", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Errorf("warmCount after warm lease = %d, want 2 (container + "+
			"refilled permit)", got)
	}

	refill.Release()
	candidate.Release()
	if got := warmCount(cc); got != 1 {
		t.Errorf("final warmCount = %d, want 1", got)
	}
}

// TestRegressionAABSurplusReplicaVictimSelection pins the desired victim rule
// for the A,A,B surplus case: with app A holding two idle replicas at the
// bound, app B displaces exactly A's OLDER surplus replica (the globally
// oldest idle), the younger replica survives untouched and is reused by A's
// next delivery. Warm usage never leaves the budget.
func TestRegressionAABSurplusReplicaVictimSelection(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)

	// Given: A's two replicas start gated and finish in a pinned order, so
	// the first-created one is also the older idle container.
	first := newBlockingContainer(1)
	second := newBlockingContainer(1)
	var (
		buildMu sync.Mutex
		built   int
	)
	ff.build = func() *fakeContainer {
		buildMu.Lock()
		defer buildMu.Unlock()
		built++
		if built == 1 {
			return first
		}
		return second
	}
	ctx := context.Background()
	starts := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			starts <- cc.execute(
				ctx, "fn-a", "img-1", 2, ff.start(), "h", []byte(`{}`), nil,
			)
		}()
	}
	waitRegressionSignal(t, first.entered, "first A replica to start")
	waitRegressionSignal(t, second.entered, "second A replica to start")
	close(first.release)
	if err := waitRegressionErr(t, starts); err != nil {
		t.Fatalf("first A replica: %v", err)
	}
	clk.Advance(time.Minute)
	close(second.release)
	if err := waitRegressionErr(t, starts); err != nil {
		t.Fatalf("second A replica: %v", err)
	}
	ff.build = nil

	poolA := cc.poolFor("fn-a", 2)
	if got := warmCount(cc); got != 2 {
		t.Fatalf("seeded warmCount = %d, want 2", got)
	}
	mustIdle(t, poolA, first)
	secondIdle := mustIdle(t, poolA, second)

	// When: B arrives at the warm bound.
	pB, err := cc.reserveWarmFor(ctx, WarmRequest{App: "fn-b", Image: "img-1"})
	if err != nil {
		t.Fatalf("B admission: %v", err)
	}
	defer pB.Release()

	// Then: the victim is exactly A's older surplus replica.
	victim := regressionCandidate(pB)
	switch {
	case victim == nil:
		t.Error("B admission reserved no victim at the bound; want A's " +
			"older surplus replica")
	case victim.c != first:
		t.Errorf("victim = container %p, want A's older surplus replica %p "+
			"(younger = %p)", victim.c, first, second)
	}
	if got := pcReservedBy(poolA, secondIdle); got != nil {
		t.Errorf("A's younger replica reserved by %p, want nil (only the "+
			"surplus victim is taken)", got)
	}

	// And: B's claim replaces only that victim.
	if err := cc.execute(WithWarmPermit(ctx, pB),
		"fn-b", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("B execute: %v", err)
	}
	if got := first.reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Errorf("victim reasons = %v, want [%s]", got, reasonWarmEviction)
	}
	if got := second.reasons(); len(got) != 0 {
		t.Errorf("younger replica evicted: %v", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Errorf("warmCount after B replacement = %d, want 2 (slot "+
			"transferred)", got)
	}
	if got := ff.count(); got != 3 {
		t.Errorf("creations after B = %d, want 3 (A,A,B)", got)
	}

	// And: A's next delivery reuses the surviving replica.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 2, "h"); err != nil {
		t.Fatalf("A reuse: %v", err)
	}
	if got := ff.count(); got != 3 {
		t.Errorf("creations after A reuse = %d, want 3 (survivor reused, no "+
			"new create)", got)
	}
	if got := second.calls(); got != 2 {
		t.Errorf("surviving replica calls = %d, want 2 (warm reuse)", got)
	}
	if got := second.reasons(); len(got) != 0 {
		t.Errorf("surviving replica evicted: %v", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Errorf("final warmCount = %d, want 2", got)
	}
}

// TestRegressionColdStartCountsPermitBeforeContainerExists pins cold-start
// budget accounting: the counted warm slot exists while the first container
// is still being created (before anything is pooled), transfers 1:1 into the
// finished container, and a following delivery reuses it without growth.
func TestRegressionColdStartCountsPermitBeforeContainerExists(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)

	creating := make(chan struct{})
	release := make(chan struct{})
	var gateOnce sync.Once
	ff.build = func() *fakeContainer {
		gateOnce.Do(func() { close(creating) })
		<-release
		return &fakeContainer{}
	}
	ctx := context.Background()
	starting := make(chan error, 1)
	go func() {
		starting <- cc.execute(ctx, "fn-a", "img-1", 1, ff.start(),
			"h", []byte(`{}`), nil)
	}()

	waitRegressionSignal(t, creating, "first cold create to start")
	if got := warmCount(cc); got != 1 {
		t.Errorf("warmCount during first cold create = %d, want 1 (the "+
			"counted slot exists before the container)", got)
	}
	if got := len(ff.allContainers()); got != 0 {
		t.Errorf("pooled containers during first cold create = %d, want 0",
			got)
	}
	close(release)
	if err := waitRegressionErr(t, starting); err != nil {
		t.Fatalf("cold start: %v", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Errorf("warmCount after cold start = %d, want 1 (slot transferred, "+
			"not doubled)", got)
	}
	if got := ff.count(); got != 1 {
		t.Errorf("creations after cold start = %d, want 1", got)
	}

	// A following delivery reuses the container without budget growth.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("reuse: %v", err)
	}
	if got := ff.count(); got != 1 {
		t.Errorf("creations after reuse = %d, want 1", got)
	}
	if got := ff.allContainers()[0].calls(); got != 2 {
		t.Errorf("container calls = %d, want 2", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Errorf("final warmCount = %d, want 1", got)
	}
}

// TestRegressionFairFirstReplicasTenAppsAtBudgetTen pins fair cold-start
// sharing at an exactly-fitting budget: ten apps demanding one delivery each
// with a warm budget of ten each get their OWN first replica — no app is
// starved, none hoards a second replica, nothing is evicted, and the budget
// holds exactly ten through concurrent creates.
func TestRegressionFairFirstReplicasTenAppsAtBudgetTen(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 10)

	creating := make(chan struct{}, 10)
	release := make(chan struct{})
	ff.build = func() *fakeContainer {
		creating <- struct{}{}
		<-release
		return &fakeContainer{}
	}
	ctx := context.Background()
	const replicas = 10
	starts := make(chan error, replicas)
	for i := 0; i < replicas; i++ {
		appName := fmt.Sprintf("fn-%d", i)
		go func() {
			starts <- cc.execute(ctx, appName, "img-1", 1, ff.start(),
				"h", []byte(`{}`), nil)
		}()
	}

	// Explicit barrier: every app reaches its first create before any finishes.
	for i := 0; i < replicas; i++ {
		waitRegressionSignal(t, creating,
			fmt.Sprintf("first replica create #%d", i+1))
	}
	if got := warmCount(cc); got != replicas {
		t.Errorf("warmCount with ten in-flight first replicas = %d, want %d "+
			"(exact fit, never over budget)", got, replicas)
	}
	close(release)
	for i := 0; i < replicas; i++ {
		if err := waitRegressionErr(t, starts); err != nil {
			t.Fatalf("replica delivery #%d: %v", i+1, err)
		}
	}

	if got := ff.count(); got != replicas {
		t.Errorf("creations = %d, want %d (exactly one first replica per app)",
			got, replicas)
	}
	if got := warmCount(cc); got != replicas {
		t.Errorf("final warmCount = %d, want %d", got, replicas)
	}
	for i := 0; i < replicas; i++ {
		appName := fmt.Sprintf("fn-%d", i)
		pool := cc.poolFor(appName, 1)
		if got := regressionIdleCount(pool); got != 1 {
			t.Errorf("%s idle replicas = %d, want 1 (a fair first replica "+
				"for every app)", appName, got)
		}
	}
	for _, c := range ff.allContainers() {
		if got := c.reasons(); len(got) != 0 {
			t.Errorf("fair-share replica evicted: %v", got)
		}
		if got := c.calls(); got != 1 {
			t.Errorf("fair-share replica calls = %d, want 1", got)
		}
	}
}
