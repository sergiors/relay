//go:build !integration && !e2e

package runtime

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// seedWarmPools builds n single-app pools, each holding exactly one healthy
// idle container whose idleSince is stamped at a strictly increasing fake
// clock instant, and leaves the global warm budget exactly at its bound so a
// further reserveWarmFor must choose an idle CANDIDATE.
func seedWarmPools(
	t *testing.T, cc *containerCache, ff *fakeFactory, clk *fakeClock, n int,
) ([]string, []*fakeContainer) {
	t.Helper()
	setWarm(cc, n)
	names := make([]string, 0, n)
	fakes := make([]*fakeContainer, 0, n)
	for i := 0; i < n; i++ {
		if i > 0 {
			clk.Advance(time.Minute)
		}
		name := fmt.Sprintf("fn-%c", 'a'+i)
		if err := runInvoke(t, cc, ff, name, "img-1", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
		names = append(names, name)
		fakes = append(fakes, ff.lastContainer())
	}
	if got := warmCount(cc); got != n {
		t.Fatalf("warmCount after seeding %d pools = %d, want %d (at bound)",
			n, got, n)
	}
	return names, fakes
}

// idlePCOf returns the pool's single idle pooledContainer wrapping c.
func idlePCOf(t *testing.T, cc *containerCache, name string, c *fakeContainer) *pooledContainer {
	t.Helper()
	return mustIdle(t, cc.poolFor(name, 1), c)
}

// candidateOf reserves one warm candidate for req and returns its reserved
// idle container, failing the test on an admission error.
func candidateOf(
	t *testing.T, cc *containerCache, req WarmRequest,
) (*WarmPermit, *pooledContainer) {
	t.Helper()
	permit, err := cc.reserveWarmFor(context.Background(), req)
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor(%+v) = (%v, %v), want a candidate permit",
			req, permit, err)
	}
	return permit, permitCandidate(t, permit)
}

// Given five pools at the warm bound with distinct fake-clock idle stamps,
// when a reservation asks for an exact-compatible container (same app and
// image reference, active generation), then the compatible candidate wins
// even though older containers exist in other pools; when no exact-compatible
// match exists (unknown app, or the legacy request-less form), then the
// globally oldest healthy eligible idle container across every pool wins.
// Every Release returns its candidate to idle availability without discarding
// it and without changing the counted total.
func TestWarmCandidatePrefersExactCompatibleThenGloballyOldest(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	names, fakes := seedWarmPools(t, cc, ff, clk, 5)
	poolOf := func(i int) *appPool { return cc.poolFor(names[i], 1) }

	// Exact-compatible priority: fn-c wins over the older fn-a/fn-b idles.
	permitC, candC := candidateOf(t, cc, WarmRequest{App: names[2], Image: "img-1"})
	if candC == nil || candC.c != fakes[2] {
		t.Fatalf("compatible candidate = %v, want fn-c's idle container", candC)
	}
	if got := pcReservedBy(poolOf(2), idlePCOf(t, cc, names[2], fakes[2])); got != permitC {
		t.Fatalf("compatible container reservedBy = %p, want the permit %p", got, permitC)
	}
	permitC.Release()
	if !poolOf(2).hasIdle() {
		t.Fatal("released compatible candidate is not idle-available again")
	}
	if got := fakes[2].attempts(); got != 0 {
		t.Fatalf("discard attempts on released candidate = %d, want 0 (release evicts nothing)", got)
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after compatible release = %d, want 5", got)
	}

	// No exact-compatible match: the globally oldest eligible idle wins.
	for _, req := range []WarmRequest{
		{App: "fn-zzz", Image: "img-1"},
		{}, // legacy request-less form
	} {
		permit, cand := candidateOf(t, cc, req)
		if cand == nil || cand.c != fakes[0] {
			t.Fatalf("reserveWarmFor(%+v) candidate = %v, want the globally "+
				"oldest idle (fn-a)", req, cand)
		}
		permit.Release()
		if got := fakes[0].attempts(); got != 0 {
			t.Fatalf("discard attempts on oldest candidate after release = %d, want 0", got)
		}
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after candidate releases = %d, want 5 (no slot churn)", got)
	}
}

// Given five pools at the warm bound, when the globally oldest container is
// BUSY, the next-oldest is DEAD, the next is RETIRED, and the next is already
// RESERVED by another admission, then selection skips every excluded
// container and reserves the only remaining eligible idle (fn-e); releasing
// the reservation on fn-d restores its eligibility and it then wins on age.
// Selection itself never discards anything.
func TestWarmCandidateSkipsBusyDeadRetiredReserved(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	names, fakes := seedWarmPools(t, cc, ff, clk, 5)

	// fn-a: busy (leased, not in the idle scan).
	leaseA, err := cc.acquire(context.Background(), names[0], "img-1", 1, ff.start())
	if err != nil || leaseA == nil {
		t.Fatalf("acquire %s: %v", names[0], err)
	}
	defer leaseA.release()
	// fn-b: dead (its own teardown raced the pool bookkeeping: still listed
	// idle, but never eligible).
	if !fakes[1].discard(reasonProcessExit) {
		t.Fatal("seeded fn-b discard failed")
	}
	// fn-c: retired (marked by a retirement path, still idle-listed).
	poolC := cc.poolFor(names[2], 1)
	pcC := idlePCOf(t, cc, names[2], fakes[2])
	poolC.mu.Lock()
	pcC.retired = true
	poolC.mu.Unlock()
	// fn-d: exclusively reserved by a concurrent admission.
	permitD, candD := candidateOf(t, cc, WarmRequest{App: names[3], Image: "img-1"})
	if candD == nil || candD.c != fakes[3] {
		t.Fatalf("fn-d reservation candidate = %v, want fn-d's idle", candD)
	}

	// Only fn-e remains eligible, so it wins despite being the NEWEST.
	permitE, candE := candidateOf(t, cc, WarmRequest{App: "fn-zzz", Image: "img-1"})
	if candE == nil || candE.c != fakes[4] {
		t.Fatalf("candidate under exclusions = %v, want fn-e (the only eligible idle)", candE)
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount during exclusions = %d, want 5", got)
	}

	// Releasing fn-d's reservation restores its eligibility: it now wins on
	// age over fn-e.
	permitD.Release()
	permitE.Release()
	permit2, cand2 := candidateOf(t, cc, WarmRequest{App: "fn-zzz", Image: "img-1"})
	if cand2 == nil || cand2.c != fakes[3] {
		t.Fatalf("candidate after releasing fn-d = %v, want fn-d (restored, older)", cand2)
	}
	permit2.Release()

	// Selection discarded nothing: only our own explicit fn-b discard exists.
	if got := fakes[1].attempts(); got != 1 {
		t.Fatalf("fn-b discard attempts = %d, want exactly 1 (the test's own)", got)
	}
	for i := []int{0, 2, 3, 4}; len(i) > 0; i = i[1:] {
		if got := fakes[i[0]].attempts(); got != 0 {
			t.Fatalf("%s discard attempts = %d, want 0 (selection never discards)",
				names[i[0]], got)
		}
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after excluded selection = %d, want 5", got)
	}
}

// Given five pools with distinct fake-clock idle stamps, when candidate
// selection runs repeatedly, then every iteration reserves the SAME
// container: the pool map's randomized iteration order can never leak into
// the pick (the oldest-eligible comparison is strict, so with distinct
// stamps the winner is unique). Equal-stamp ties are deliberately not
// asserted: the selection contract specifies only "globally oldest", and a
// tie has no documented winner.
func TestWarmCandidateSelectionStableAcrossPoolMapOrder(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	names, fakes := seedWarmPools(t, cc, ff, clk, 5)

	for i := 0; i < 16; i++ {
		permit, cand := candidateOf(t, cc, WarmRequest{App: "fn-zzz", Image: "img-1"})
		if cand == nil || cand.c != fakes[0] {
			t.Fatalf("iteration %d: candidate = %v, want fn-a's globally "+
				"oldest idle regardless of pool map order", i, cand)
		}
		permit.Release()

		permitCompat, candCompat := candidateOf(t, cc, WarmRequest{App: names[4], Image: "img-1"})
		if candCompat == nil || candCompat.c != fakes[4] {
			t.Fatalf("iteration %d: compatible candidate = %v, want fn-e's idle",
				i, candCompat)
		}
		permitCompat.Release()
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after repeated reserve/release = %d, want 5", got)
	}
}

// Given the target app's pool at its own capacity with a busy container and
// the global warm bound reached, when the target request admits with free
// cross-pool idle capacity available elsewhere, then reservation is refused
// (TemporarilyUnavailable) instead of stealing another pool's container —
// another pool's idle can never satisfy the TARGET app's capacity. Once the
// target's own container returns to idle, the same request reserves it for
// reuse without touching the counted total or discarding anything.
func TestWarmCandidateTargetAppCapacityConstraint(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)

	busyT := newBlockingContainer(1)
	built := 0
	ff.build = func() *fakeContainer {
		built++
		if built == 1 {
			return busyT
		}
		return &fakeContainer{}
	}
	doneT := make(chan error, 1)
	go func() {
		doneT <- cc.execute(context.Background(), "fn-t", "img-1", 1,
			ff.start(), "h", []byte(`{}`), nil)
	}()
	<-busyT.entered
	// A second pool holds an idle container, and the warm budget is full.
	if err := runInvoke(t, cc, ff, "fn-o", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed fn-o: %v", err)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount = %d, want 2 (at bound)", got)
	}

	m := &Manager{containers: cc}
	req := ExecutionReservationRequest{
		App:              "fn-t",
		Image:            "img-1",
		Config:           cc.appConfig("fn-t"),
		MaxConcurrency:   1,
		Mode:             ExecutionAdmitReuseOrCreate,
		AllowReplacement: true,
	}
	if got := m.TryReserveExecution(req); got.Outcome != ExecutionTemporarilyUnavailable {
		t.Fatalf("at target capacity with only cross-pool idle: outcome = %v, "+
			"want TemporarilyUnavailable (another pool's idle never satisfies "+
			"the target app's capacity)", got.Outcome)
	}
	req.AllowReplacement = false
	if got := m.TryReserveExecution(req); got.Outcome != ExecutionTemporarilyUnavailable {
		t.Fatalf("unauthorized replacement at target capacity: outcome = %v, "+
			"want TemporarilyUnavailable (never a cross-pool replacement)",
			got.Outcome)
	}

	// The target's own container returns to idle: reuse is now reserved from
	// the target pool itself, counted total unchanged, nothing discarded.
	close(busyT.release)
	if err := <-doneT; err != nil {
		t.Fatalf("fn-t execute: %v", err)
	}
	req.Mode = ExecutionAdmitReuseOnly
	try := m.TryReserveExecution(req)
	if try.Outcome != ExecutionReservedReuse || try.Reservation == nil {
		t.Fatalf("reuse after the target container returned idle: outcome = %v, "+
			"want ReservedReuse", try.Outcome)
	}
	try.Reservation.Release()
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after target reuse/release = %d, want 2", got)
	}
	if got := busyT.reasons(); len(got) != 0 {
		t.Fatalf("target container discarded: %v", got)
	}
}

// Given five pools at the warm bound, when a request with no compatible pool
// reserves the globally oldest candidate (fn-a) and then executes for a NEW
// app after claiming, then the candidate's counted slot transfers on its
// confirmed removal (total unchanged, not release+reserve), the consumed
// permit's later Release is a no-op, and discarding the replacement container
// frees the transferred slot exactly once.
func TestWarmCandidateConsumeAndRemovalAccounting(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	names, fakes := seedWarmPools(t, cc, ff, clk, 5)

	permit, cand := candidateOf(t, cc, WarmRequest{App: "fn-new", Image: "img-1"})
	if cand == nil || cand.c != fakes[0] {
		t.Fatalf("candidate = %v, want fn-a's globally oldest idle", cand)
	}

	if err := cc.execute(
		WithWarmPermit(context.Background(), permit),
		"fn-new", "img-1", 1, ff.start(), "h", []byte(`{}`), nil,
	); err != nil {
		t.Fatalf("fn-new execute with candidate permit: %v", err)
	}

	// Confirmed removal of the reserved candidate TRANSFERRED its slot: the
	// total never dipped and was never re-reserved.
	if got := fakes[0].reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Fatalf("reserved fn-a container reasons = %v, want [%s]",
			got, reasonWarmEviction)
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after replacement = %d, want 5 (slot transferred, "+
			"never released then re-reserved)", got)
	}
	if got := ff.count(); got != 6 {
		t.Fatalf("creations = %d, want 6 (five seeds plus the replacement)", got)
	}

	// Consume accounting: the container owns the transferred slot, so every
	// later Release of the permit is a no-op.
	permit.Release()
	permit.Release()
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after consumed Release = %d, want 5", got)
	}

	// Removal accounting: discarding the replacement frees the transferred
	// slot exactly once, and a repeat attempt frees nothing more.
	poolNew := cc.poolFor("fn-new", 1)
	pcNew := mustIdle(t, poolNew, ff.lastContainer())
	if !poolNew.evictIdleContainer(context.Background(), pcNew) {
		t.Fatal("confirmed removal of the replacement must report the slot freed")
	}
	if got := warmCount(cc); got != 4 {
		t.Fatalf("warmCount after confirmed replacement removal = %d, want 4", got)
	}
	permit.Release()
	if poolNew.evictIdleContainer(context.Background(), pcNew) {
		t.Fatal("second eviction of the removed container reported a freed slot")
	}
	if got := warmCount(cc); got != 4 {
		t.Fatalf("warmCount after repeat removal = %d, want 4 (exactly once)", got)
	}
	_ = names
}
