//go:build !integration && !e2e

package runtime

import (
	"context"
	"testing"
	"time"
)

// replacementPoolSpec seeds one idle container for a named pool on the fake
// clock; max is the pool's app capacity (a pool with max 2 and a single
// seeded container has free app capacity).
type replacementPoolSpec struct {
	name  string
	image string
	max   int
}

// seedReplacementPools seeds exactly one idle container per spec on strictly
// increasing fake-clock instants (seeding order = age order) and leaves the
// global warm budget exactly at its bound, so a further authorized
// TryReserveExecution must select an idle replacement CANDIDATE. It returns
// each pool's seeded fake container keyed by pool name.
func seedReplacementPools(
	t *testing.T, cc *containerCache, ff *fakeFactory, clk *fakeClock,
	specs []replacementPoolSpec,
) map[string]*fakeContainer {
	t.Helper()
	setWarm(cc, len(specs))
	fakes := make(map[string]*fakeContainer, len(specs))
	for i, spec := range specs {
		if i > 0 {
			clk.Advance(time.Minute)
		}
		if err := runInvoke(t, cc, ff, spec.name, spec.image, spec.max, "h"); err != nil {
			t.Fatalf("seed %s: %v", spec.name, err)
		}
		fakes[spec.name] = ff.lastContainer()
	}
	if got := warmCount(cc); got != len(specs) {
		t.Fatalf("warmCount after seeding = %d, want %d (at bound)", got, len(specs))
	}
	return fakes
}

// replaceReq is an authorized replacement request: both the explicit flag and
// the admission mode authorize replacement.
func replaceReq(app, image, cfg string, max int) ExecutionReservationRequest {
	req := execReq(app, image, cfg, max, true)
	req.Mode = ExecutionAdmitAllowReplacement
	return req
}

// Given the warm budget at its bound with three idle pools on distinct
// fake-clock stamps, when the TARGET pool has FREE app capacity (max 2 with
// one idle) and its request targets a different image — so replacement may
// choose any pool's idle — then the reservation must exclude nobody and pick
// the GLOBALLY OLDEST eligible idle (beta), never the younger same-pool
// candidate (alpha), and a beta candidate adds no counted slot. Releasing the
// reservation returns beta to idle without any eviction and rolls back the
// target pool's capacity reservation.
func TestExecutionReplacementGloballyOldestBeatsYoungerTargetCandidate(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	fakes := seedReplacementPools(t, cc, ff, clk, []replacementPoolSpec{
		{"beta", "img-1", 1},  // globally oldest idle (T0)
		{"alpha", "img-1", 2}, // target: free app capacity, younger idle (T1)
		{"gamma", "img-1", 1}, // younger still (T2)
	})
	m := reservationManager(cc)

	res := m.TryReserveExecution(
		replaceReq("alpha", "img-2", cc.appConfig("alpha"), 2))
	if res.Outcome != ExecutionReservedReplace || !res.Reserved() {
		t.Fatalf("outcome = %v reserved=%v, want authorized replacement "+
			"reservation", res.Outcome, res.Reserved())
	}
	t.Cleanup(res.Reservation.Release)

	cand := permitCandidate(t, res.Reservation.permit)
	candPool := res.Reservation.permit.pool
	if candPool.name != "beta" || cand.c != fakes["beta"] {
		t.Fatalf("replacement candidate = pool %q, want the globally oldest "+
			"eligible idle in pool %q — a younger same-pool candidate must not "+
			"win over an older cross-pool idle when the target has free app "+
			"capacity", candPool.name, "beta")
	}
	if got := warmCount(cc); got != 3 {
		t.Fatalf("warmCount after reservation = %d, want 3 (a candidate adds "+
			"no counted slot)", got)
	}
	if got := poolCreating(cc, "alpha"); got != 1 {
		t.Fatalf("alpha creating = %d, want 1 (target capacity reserved for "+
			"the replacement)", got)
	}

	// Release without eviction: the candidate returns to idle untouched, the
	// counted total is unchanged, and the target capacity reservation rolls
	// back.
	res.Reservation.Release()
	if got := fakes["beta"].reasons(); len(got) != 0 {
		t.Fatalf("released candidate discard reasons = %v, want none (release "+
			"evicts nothing)", got)
	}
	if got := fakes["beta"].attempts(); got != 0 {
		t.Fatalf("released candidate discard attempts = %d, want 0", got)
	}
	if !cc.poolFor("beta", 1).hasIdle() {
		t.Fatal("released candidate is not idle-available again")
	}
	if got := warmCount(cc); got != 3 {
		t.Fatalf("warmCount after release = %d, want 3 (no slot churn)", got)
	}
	if got := poolCreating(cc, "alpha"); got != 0 {
		t.Fatalf("alpha creating after release = %d, want 0 (capacity rolled "+
			"back)", got)
	}
}

// Given the warm budget at its bound with three idle pools on distinct
// fake-clock stamps and NO pool yet for the requesting app, when an authorized
// replacement reservation runs repeatedly, then EVERY iteration reserves the
// globally oldest eligible idle (beta): the randomized pool-map iteration
// order can never leak into candidate selection. Each reservation is released
// between iterations, and no counted slot or target capacity leaks.
func TestExecutionReplacementNewTargetAppSelectsGloballyOldestDeterministically(
	t *testing.T,
) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	fakes := seedReplacementPools(t, cc, ff, clk, []replacementPoolSpec{
		{"beta", "img-1", 1}, // globally oldest idle (T0)
		{"gamma", "img-1", 1},
		{"delta", "img-1", 1},
	})
	m := reservationManager(cc)
	cfg := cc.appConfig("omega")

	for i := 0; i < 16; i++ {
		res := m.TryReserveExecution(replaceReq("omega", "img-1", cfg, 1))
		if res.Outcome != ExecutionReservedReplace || !res.Reserved() {
			t.Fatalf("iteration %d: outcome = %v reserved=%v, want authorized "+
				"replacement reservation", i, res.Outcome, res.Reserved())
		}
		cand := permitCandidate(t, res.Reservation.permit)
		if res.Reservation.permit.pool.name != "beta" || cand.c != fakes["beta"] {
			t.Fatalf("iteration %d: candidate = pool %q, want the globally "+
				"oldest eligible idle in pool %q — pool map iteration order must "+
				"not choose the replacement candidate",
				i, res.Reservation.permit.pool.name, "beta")
		}
		res.Reservation.Release()
	}
	if got := warmCount(cc); got != 3 {
		t.Fatalf("warmCount after repeated reserve/release = %d, want 3", got)
	}
	if got := poolCreating(cc, "omega"); got != 0 {
		t.Fatalf("omega creating = %d, want 0 (every capacity reservation "+
			"rolled back)", got)
	}
}

// Given the warm budget at its bound with an OLDER idle container in another
// pool, when the TARGET pool's app capacity is exhausted (max 1, one idle)
// and its request targets a different image, then authorized replacement
// reclaims the target pool's own superseded idle — capacity exhaustion must
// keep reclamation inside the target pool and never steal the older
// cross-pool container. Without authorization the same state reports
// ReplacementRequired, still scoped to the target pool's candidate.
func TestExecutionReplacementTargetReclamationStaysInTargetPool(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	fakes := seedReplacementPools(t, cc, ff, clk, []replacementPoolSpec{
		{"beta", "img-1", 1},  // older cross-pool idle (T0)
		{"alpha", "img-1", 1}, // target at capacity: used 1 == max 1 (T1)
	})
	m := reservationManager(cc)
	cfg := cc.appConfig("alpha")

	res := m.TryReserveExecution(replaceReq("alpha", "img-2", cfg, 1))
	if res.Outcome != ExecutionReservedReplace || !res.Reserved() {
		t.Fatalf("authorized at target capacity: outcome = %v reserved=%v, "+
			"want target-scoped replacement reservation", res.Outcome, res.Reserved())
	}
	cand := permitCandidate(t, res.Reservation.permit)
	if res.Reservation.permit.pool.name != "alpha" || cand.c != fakes["alpha"] {
		t.Fatalf("candidate = pool %q, want the target pool's own idle — "+
			"capacity exhaustion reclaims inside the target pool, never the "+
			"older cross-pool container", res.Reservation.permit.pool.name)
	}
	res.Reservation.Release()
	if got := fakes["alpha"].reasons(); len(got) != 0 {
		t.Fatalf("released target candidate discard reasons = %v, want none", got)
	}

	unauth := m.TryReserveExecution(execReq("alpha", "img-2", cfg, 1, false))
	if unauth.Outcome != ExecutionReplacementRequired || unauth.Reserved() {
		unauth.Reservation.Release()
		t.Fatalf("unauthorized at target capacity: outcome = %v reserved=%v, "+
			"want target-scoped replacement-required", unauth.Outcome,
			unauth.Reserved())
	}
	if got := fakes["beta"].attempts(); got != 0 {
		t.Fatalf("older cross-pool container discard attempts = %d, want 0 "+
			"(never stolen for the target's capacity)", got)
	}
}

// Given five pools at the warm bound where the oldest containers are BUSY,
// DEAD, RETIRED, or already RESERVED, when an authorized replacement runs for
// a new target app, then selection skips every excluded container and
// reserves the only remaining eligible idle (epsilon) regardless of pool-map
// order; releasing it returns it to idle with no eviction, the counted total
// unchanged, and the other pools' exclusion states untouched.
func TestExecutionReplacementSkipsExcludedCandidatesAcrossPools(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	fakes := seedReplacementPools(t, cc, ff, clk, []replacementPoolSpec{
		{"beta", "img-1", 1},    // T0: dead below
		{"gamma", "img-1", 1},   // T1: retired below
		{"delta", "img-1", 1},   // T2: reserved below
		{"epsilon", "img-1", 1}, // T3: the only eligible idle
		{"zeta", "img-1", 1},    // T4: busy below
	})
	ctx := context.Background()

	if !fakes["beta"].discard(reasonProcessExit) {
		t.Fatal("seeded beta container discard failed")
	}
	poolGamma := cc.poolFor("gamma", 1)
	pcGamma := mustIdle(t, poolGamma, fakes["gamma"])
	poolGamma.mu.Lock()
	pcGamma.retired = true
	poolGamma.mu.Unlock()

	permitDelta, err := cc.reserveWarmFor(ctx, WarmRequest{
		App: "delta", Image: "img-1"})
	if err != nil || permitDelta == nil {
		t.Fatalf("delta reservation = (%v, %v), want a candidate permit",
			permitDelta, err)
	}
	t.Cleanup(permitDelta.Release)
	if cand := permitCandidate(t, permitDelta); cand.c != fakes["delta"] {
		t.Fatalf("delta reservation candidate = %p, want delta's own idle", cand)
	}

	leaseZeta, err := cc.acquire(ctx, "zeta", "img-1", 1, ff.start())
	if err != nil || leaseZeta == nil {
		t.Fatalf("zeta acquire = (%v, %v), want a lease", leaseZeta, err)
	}
	t.Cleanup(leaseZeta.release)

	m := reservationManager(cc)
	res := m.TryReserveExecution(
		replaceReq("omega", "img-1", cc.appConfig("omega"), 1))
	if res.Outcome != ExecutionReservedReplace || !res.Reserved() {
		t.Fatalf("outcome = %v reserved=%v, want authorized replacement "+
			"reservation of the only eligible idle", res.Outcome, res.Reserved())
	}
	t.Cleanup(res.Reservation.Release)
	cand := permitCandidate(t, res.Reservation.permit)
	if res.Reservation.permit.pool.name != "epsilon" || cand.c != fakes["epsilon"] {
		t.Fatalf("candidate = pool %q, want pool %q (the only eligible idle; "+
			"busy/dead/retired/reserved must all be excluded, independent of "+
			"pool-map order)", res.Reservation.permit.pool.name, "epsilon")
	}

	// Release without eviction, and every exclusion state untouched.
	res.Reservation.Release()
	if got := fakes["epsilon"].reasons(); len(got) != 0 {
		t.Fatalf("released candidate discard reasons = %v, want none", got)
	}
	if got := fakes["epsilon"].attempts(); got != 0 {
		t.Fatalf("released candidate discard attempts = %d, want 0", got)
	}
	if !cc.poolFor("epsilon", 1).hasIdle() {
		t.Fatal("released candidate is not idle-available again")
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after release = %d, want 5 (no slot churn)", got)
	}
	if got := fakes["beta"].attempts(); got != 1 {
		t.Fatalf("dead container discard attempts = %d, want exactly 1 (the "+
			"test's own)", got)
	}
	if got := fakes["gamma"].attempts(); got != 0 {
		t.Fatalf("retired container discard attempts = %d, want 0 (selection "+
			"never discards)", got)
	}
	if got := pcReservedBy(poolGamma, pcGamma); got != nil && got != permitDelta {
		t.Fatalf("gamma reservation changed during selection: %p", got)
	}
	poolDelta := cc.poolFor("delta", 1)
	if got := pcReservedBy(poolDelta, mustIdle(t, poolDelta, fakes["delta"])); got != permitDelta {
		t.Fatalf("delta reservedBy = %p, want the untouched reservation %p",
			got, permitDelta)
	}
	if got := fakes["zeta"].attempts(); got != 0 {
		t.Fatalf("busy container discard attempts = %d, want 0", got)
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after excluded selection = %d, want 5", got)
	}
}

// Given the warm budget at its bound with two idle pools on distinct stamps,
// when an authorized replacement for a new target app is consumed post-claim,
// then the reserved candidate is torn down exactly once with the warm
// eviction reason, its counted slot TRANSFERS to the replacement (the total
// never dips and is never re-reserved), the consumed reservation's later
// Release is a no-op, and discarding the replacement container frees the
// transferred slot exactly once.
func TestExecutionReplacementPostClaimConsumesAndRemovesSlotOnce(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	seedReplacementPools(t, cc, ff, clk, []replacementPoolSpec{
		{"beta", "img-1", 1},
		{"gamma", "img-1", 1},
	})
	m := reservationManager(cc)
	cfg := cc.appConfig("omega")

	res := m.TryReserveExecution(replaceReq("omega", "img-1", cfg, 1))
	if res.Outcome != ExecutionReservedReplace || !res.Reserved() {
		t.Fatalf("outcome = %v reserved=%v, want authorized replacement "+
			"reservation", res.Outcome, res.Reserved())
	}
	t.Cleanup(res.Reservation.Release)
	cand := permitCandidate(t, res.Reservation.permit)
	candFake, ok := cand.c.(*fakeContainer)
	if !ok {
		t.Fatalf("candidate container = %T, want a fakeContainer", cand.c)
	}
	if got := candFake.attempts(); got != 0 {
		t.Fatalf("candidate torn down at reservation: attempts=%d, want 0 "+
			"(post-claim only)", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount before consume = %d, want 2 (slot not yet "+
			"transferred)", got)
	}

	if err := runWithReservation(t, cc, ff, res.Reservation,
		"omega", "img-1", cfg, 1); err != nil {
		t.Fatalf("consume replacement: %v", err)
	}
	if got := candFake.reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Fatalf("evicted candidate reasons = %v, want [%s]",
			got, reasonWarmEviction)
	}
	if got := candFake.attempts(); got != 1 {
		t.Fatalf("candidate discard attempts = %d, want exactly 1", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after consume = %d, want 2 (slot transferred, "+
			"never released then re-reserved)", got)
	}
	if got := ff.count(); got != 3 {
		t.Fatalf("creations = %d, want 3 (two seeds plus the replacement)", got)
	}

	// The consumed reservation's Release is a no-op: the replacement container
	// owns the transferred slot.
	res.Reservation.Release()
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after consumed Release = %d, want 2", got)
	}

	poolOmega := cc.poolFor("omega", 1)
	pcNew := mustIdle(t, poolOmega, ff.lastContainer())
	if !poolOmega.evictIdleContainer(context.Background(), pcNew) {
		t.Fatal("confirmed removal of the replacement must report the slot freed")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after confirmed replacement removal = %d, want 1",
			got)
	}
	res.Reservation.Release()
	if poolOmega.evictIdleContainer(context.Background(), pcNew) {
		t.Fatal("second eviction of the removed container reported a freed slot")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after repeat removal = %d, want 1 (exactly once)",
			got)
	}
}
