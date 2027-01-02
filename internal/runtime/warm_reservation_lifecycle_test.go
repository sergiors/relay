//go:build !integration && !e2e

package runtime

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"relay/internal/observability/metrics"
)

// pendingRemovalCount returns how many containers are currently queued for the
// maintenance removal retry.
func pendingRemovalCount(cc *containerCache) int {
	cc.pendingRemovalMu.Lock()
	defer cc.pendingRemovalMu.Unlock()
	return len(cc.pendingRemovals)
}

// gatedRemovalContainer wraps a fakeContainer so a chosen teardown attempt can
// park on a channel barrier before delegating. It models a Docker removal whose
// outcome is still undecided (ambiguous) while the test observes the racing
// lifecycle event; gating is armed by the test and every later teardown waits
// for the gate instead of completing inline.
type gatedRemovalContainer struct {
	*fakeContainer
	gateMu  sync.Mutex
	gating  bool
	entered chan struct{}
	gate    chan struct{}
}

func newGatedRemovalContainer() *gatedRemovalContainer {
	return &gatedRemovalContainer{
		fakeContainer: &fakeContainer{},
		entered:       make(chan struct{}, 8),
		gate:          make(chan struct{}),
	}
}

// setDiscardFails flips the underlying fake's teardown outcome under its lock.
func (g *gatedRemovalContainer) setDiscardFails(fails bool) {
	g.fakeContainer.mu.Lock()
	g.fakeContainer.discardFails = fails
	g.fakeContainer.mu.Unlock()
}

// startGating arms the barrier for every subsequent teardown attempt.
func (g *gatedRemovalContainer) startGating() {
	g.gateMu.Lock()
	g.gating = true
	g.gateMu.Unlock()
}

func (g *gatedRemovalContainer) discard(reason string) bool {
	g.gateMu.Lock()
	gating := g.gating
	g.gateMu.Unlock()
	if gating {
		g.entered <- struct{}{}
		<-g.gate
	}
	return g.fakeContainer.discard(reason)
}

// waitGated blocks until a gated teardown attempt reaches the barrier. The
// bound only turns a lost signal into a focused failure; success is delivered
// by the attempt itself, never by a delay.
func (g *gatedRemovalContainer) waitGated(t *testing.T, what string) {
	t.Helper()
	select {
	case <-g.entered:
	case <-deadlockGuard(t):
		t.Fatalf("%s never reached the gated teardown", what)
	}
}

// mustIdleOf finds the idle pooledContainer wrapping c in pool's active or
// draining generations. Unlike mustIdle it accepts any reusableContainer, so a
// pooled wrapper (e.g. a gated fake) can be located by identity.
func mustIdleOf(t *testing.T, p *appPool, c reusableContainer) *pooledContainer {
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
	for _, g := range p.draining {
		for _, pc := range g.idle {
			if pc.c == c {
				return pc
			}
		}
	}
	t.Fatalf("container is not idle in the active generation")
	return nil
}

// TestPoolShrinkWhileCandidateReservedSparesReservation pins the shrink
// preference: with one idle candidate exclusively reserved at the warm bound,
// a concurrency decrease takes its single excess from the UNRESERVED idle
// container, leaving the admitted reservation intact and its counted slot
// untouched.
func TestPoolShrinkWhileCandidateReservedSparesReservation(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)

	// Given: two distinct idle containers at pool max 2 and warm bound 2.
	leases := acquireN(t, cc, ff, "fn-a", "img-1", 2, 2)
	for _, l := range leases {
		l.release()
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after seed = %d, want 2", got)
	}
	pool := cc.poolFor("fn-a", 2)
	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor = (%v, %v), want a candidate permit", permit, err)
	}
	defer permit.Release()
	reservedPC := permitCandidate(t, permit)
	reservedFake := reservedPC.c.(*fakeContainer)
	var unreservedFake *fakeContainer
	for _, c := range ff.allContainers() {
		if c != reservedFake {
			unreservedFake = c
		}
	}
	if unreservedFake == nil {
		t.Fatal("expected two distinct idle containers")
	}

	// When: the pool bound shrinks 2 -> 1 while the reservation is outstanding.
	cc.setAppConcurrency("fn-a", 1)

	// Then: the excess comes from the unreserved idle container only.
	if got := unreservedFake.reasons(); len(got) != 1 || got[0] != reasonConcurrencyShrink {
		t.Fatalf("unreserved idle discard reasons = %v, want [%s]",
			unreservedFake.reasons(), reasonConcurrencyShrink)
	}
	if got := reservedFake.reasons(); len(got) != 0 {
		t.Fatalf("reserved candidate discarded by the shrink: %v", got)
	}
	if got := pcReservedBy(pool, reservedPC); got != permit {
		t.Fatalf("reservedBy after shrink = %p, want permit %p", got, permit)
	}
	if got := mustIdle(t, pool, reservedFake); got != reservedPC {
		t.Fatal("reserved candidate is no longer idle after the shrink")
	}
	if got := poolMax(cc, "fn-a"); got != 1 {
		t.Fatalf("pool max after shrink = %d, want 1", got)
	}
	// The unreserved container's confirmed teardown released its counted slot
	// once; the reserved container's slot is still held.
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after shrink = %d, want 1", got)
	}

	// Releasing the unused reservation returns the candidate to idle without
	// changing the counted total.
	permit.Release()
	if got := pool.idleCandidateSnapshot().idleCount; got != 1 {
		t.Fatalf("available idle candidates = %d, want 1 "+
			"(released candidate idle-available again)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after candidate Release = %d, want 1", got)
	}
}

// TestPoolShrinkTakesReservedCandidateAndTransfersSlot pins the other shrink
// branch: when the reserved idle container is the ONLY remaining excess, the
// shrink retires it, and its confirmed teardown transfers the counted slot to
// the admission permit (total unchanged, never release + re-reserve), so the
// permit can still back a replacement create.
func TestPoolShrinkTakesReservedCandidateAndTransfersSlot(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 2)

	// Given: pool max 2 with one busy and one idle container, both counted,
	// and the idle one exclusively reserved at the warm bound.
	busy := newBlockingContainer(1)
	built := 0
	ff.build = func() *fakeContainer {
		built++
		if built == 1 {
			return busy
		}
		return &fakeContainer{}
	}
	busyDone := make(chan error, 1)
	go func() {
		busyDone <- cc.execute(
			context.Background(), "fn-a", "img-1", 2, ff.start(),
			"h", []byte(`{}`), nil)
	}()
	<-busy.entered

	idleLeases := acquireN(t, cc, ff, "fn-a", "img-1", 2, 1)
	idleLeases[0].release()
	idle := ff.allContainers()[1]
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount before reserve = %d, want 2", got)
	}

	permit, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil || permit == nil {
		t.Fatalf("reserveWarmFor = (%v, %v), want a candidate permit", permit, err)
	}
	pool := cc.poolFor("fn-a", 2)
	reservedPC := permitCandidate(t, permit)
	if reservedPC.c.(*fakeContainer) != idle {
		t.Fatal("candidate must be the only idle container")
	}
	if permit.hasCountedSlot() {
		t.Fatal("candidate holds a counted slot before the shrink")
	}

	// When: the shrink 2 -> 1 sees used = busy(1) + idle(1); the only excess
	// is the reserved idle container.
	cc.setAppConcurrency("fn-a", 1)

	// Then: its confirmed teardown transfers the counted slot to the permit.
	if got := idle.reasons(); len(got) != 1 || got[0] != reasonConcurrencyShrink {
		t.Fatalf("reserved candidate discard reasons = %v, want [%s]",
			idle.reasons(), reasonConcurrencyShrink)
	}
	if !permit.hasCountedSlot() {
		t.Fatal("confirmed shrink removal did not transfer the counted slot")
	}
	if got := pcReservedBy(pool, reservedPC); got != nil {
		t.Fatalf("reservedBy after transfer = %p, want nil", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after transfer = %d, want 2 (transfer, not release + reserve)", got)
	}

	// Releasing the unused permit frees the transferred slot exactly once.
	permit.Release()
	permit.Release() // idempotent
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after permit Release = %d, want 1 (busy slot remains)", got)
	}

	// The busy container is never killed by the shrink and returns to idle
	// once the pool is at its new bound.
	close(busy.release)
	if err := <-busyDone; err != nil {
		t.Fatalf("busy execute: %v", err)
	}
	if got := busy.reasons(); len(got) != 0 {
		t.Fatalf("busy container discarded: %v", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after drain = %d, want 1", got)
	}
	if got := ff.count(); got != 2 {
		t.Fatalf("creations = %d, want 2", got)
	}
}

// TestWarmBudgetCloseUnblocksWaiterWithOutstandingReservation pins the
// shutdown race at the warm bound: while one admission holds an exclusive
// candidate reservation, a second admission parks instead of over-committing;
// cache close must then (a) fail the parked waiter closed with errPoolClosed
// and (b) resolve the outstanding reservation through the confirmed shutdown
// teardown, transferring the counted slot exactly once.
func TestWarmBudgetCloseUnblocksWaiterWithOutstandingReservation(t *testing.T) {
	reg := metrics.New()
	cc, ff := newTestCache()
	cc.metrics = reg
	setWarm(cc, 1)

	// Given: one idle container at the bound, exclusively reserved by A.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]
	permitA, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil || permitA == nil {
		t.Fatalf("A reserveWarmFor = (%v, %v), want a candidate permit", permitA, err)
	}
	defer permitA.Release()

	// When: B arrives at the bound and must park — the only candidate is
	// reserved, so no idle candidate exists.
	type admitResult struct {
		permit *WarmPermit
		err    error
	}
	bRes := make(chan admitResult, 1)
	go func() {
		p, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
		bRes <- admitResult{permit: p, err: err}
	}()
	// Barrier: reserveWarmFor increments the warm-waits counter immediately
	// BEFORE parking on the notify channel it snapshotted, so once the counter
	// moves, the waiter is guaranteed to observe the close below (nothing
	// signals or replaces that channel between the increment and the park).
	if !pollUntil(nil, 2*time.Second, func() bool {
		return reg.Counter(metrics.MetricRuntimeWarmWaits) >= 1
	}) {
		t.Fatal("admission waiter never parked at the warm bound")
	}

	cc.close()

	// Then: the parked waiter fails closed with errPoolClosed and no permit.
	res := <-bRes
	if res.permit != nil {
		res.permit.Release()
		t.Fatal("parked waiter was admitted during close")
	}
	if !errors.Is(res.err, errPoolClosed) {
		t.Fatalf("parked waiter after close = %v, want errPoolClosed", res.err)
	}
	// The shutdown teardown resolves the reservation: confirmed removal
	// transfers the counted slot to A exactly once.
	if got := seeded.reasons(); len(got) != 1 || got[0] != reasonShutdown {
		t.Fatalf("reserved container shutdown discard reasons = %v, want [%s]",
			seeded.reasons(), reasonShutdown)
	}
	if !permitA.hasCountedSlot() {
		t.Fatal("confirmed shutdown removal did not transfer the counted slot")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after shutdown transfer = %d, want 1", got)
	}
	permitA.Release()
	permitA.Release() // idempotent
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after A Release = %d, want 0 (transferred slot freed once)", got)
	}
	// A later admission fails closed instead of counting phantom capacity.
	if _, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{}); !errors.Is(err, errPoolClosed) {
		t.Fatalf("reserveWarmFor after close = %v, want errPoolClosed", err)
	}
}

// TestShutdownJoinsAmbiguousRemovalMaintenanceRetry pins the shutdown edge on
// the maintenance retry path: a removal retry whose physical outcome is still
// undecided (gated) holds one admitted normal operation, so Manager.CloseContext
// must join it through drainNormal rather than tearing the cache down beneath
// it. Once released, the still-unconfirmed retry requeues itself, and the
// teardown phase consumes the pending item exactly once — after shutdown no
// stale pending item remains, the orphan's counted slot was never phantom-
// released, and new discard admission is refused.
func TestShutdownJoinsAmbiguousRemovalMaintenanceRetry(t *testing.T) {
	m := &Manager{}
	m.containers = newContainerCache()
	// Wired the way NewManager wires it (mgr.containers.ops = mgr.ops).
	m.containers.ops = m.opsCoord()
	cc := m.containers
	setWarm(cc, 1)

	g := newGatedRemovalContainer()
	start := func() (reusableContainer, error) { return g, nil }
	if err := cc.execute(
		context.Background(), "fn-a", "img-1", 1, start,
		"h", []byte(`{}`), nil); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after seed = %d, want 1", got)
	}

	// Given: the first teardown cannot confirm physical removal, so the
	// container is queued for the maintenance retry with its slot retained.
	g.setDiscardFails(true)
	cc.invalidateImage("img-1")
	if got := pendingRemovalCount(cc); got != 1 {
		t.Fatalf("pending removals after unconfirmed teardown = %d, want 1", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after unconfirmed teardown = %d, want 1 (slot retained)", got)
	}
	if g.dead() {
		t.Fatal("unconfirmed teardown must not report the container dead")
	}
	if got := g.attempts(); got != 1 {
		t.Fatalf("teardown attempts after invalidation = %d, want 1", got)
	}

	// When: a maintenance retry is admitted and parks mid-removal with the
	// outcome still undecided, shutdown begins behind its back.
	g.startGating()
	retryDone := make(chan struct{})
	go func() {
		defer close(retryDone)
		cc.evictIdleContext(context.Background())
	}()
	g.waitGated(t, "maintenance removal retry")

	closeDone := make(chan error, 1)
	go func() { closeDone <- m.CloseContext(context.Background()) }()
	if !pollUntil(nil, 2*time.Second, m.ops.isClosing) {
		t.Fatal("CloseContext never closed normal admission")
	}

	// Then: shutdown is joined on the in-flight retry's admitted operation —
	// it cannot have passed drainNormal while that operation is outstanding.
	if got := m.ops.count(); got != 1 {
		t.Fatalf("admitted operations during gated retry = %d, want 1", got)
	}
	select {
	case <-closeDone:
		t.Fatal("CloseContext passed the drain while the maintenance retry was in flight")
	default:
	}
	// The cache still counts the orphan's slot against the bound mid-shutdown.
	if slot, err := cc.ensureWarmSlot(context.Background()); !errors.Is(err, ErrWarmBudgetSaturated) {
		if slot != nil {
			slot.Release()
		}
		t.Fatalf("ensureWarmSlot behind an unconfirmed orphan = %v, want ErrWarmBudgetSaturated", err)
	}

	// When the gated retry is released it stays unconfirmed: it requeues for
	// the teardown phase, which makes the final bounded attempt and consumes
	// the pending item without requeueing it.
	close(g.gate)
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("CloseContext: %v", err)
		}
	case <-deadlockGuard(t):
		t.Fatal("CloseContext did not finish after the gated retry was released")
	}
	select {
	case <-retryDone:
	case <-deadlockGuard(t):
		t.Fatal("maintenance retry did not return after the gated teardown")
	}

	// Then: no stale pending item survives shutdown, the slot is still counted
	// (conservative retention for the possibly-alive orphan), and the three
	// teardown attempts were the invalidation, the maintenance retry, and the
	// teardown-phase retry — exactly once each.
	if got := pendingRemovalCount(cc); got != 0 {
		t.Fatalf("pending removals after close = %d, want 0 (teardown phase consumed it)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after close = %d, want 1 (unconfirmed orphan keeps its slot)", got)
	}
	if got := g.attempts(); got != 3 {
		t.Fatalf("teardown attempts = %d, want 3 (invalidation + maintenance + close)", got)
	}
	if g.dead() {
		t.Fatal("orphan must not report dead while removal is unconfirmed")
	}
	// No new teardown may be admitted after shutdown.
	if _, ok := cc.reserveDiscard(context.Background()); ok {
		t.Fatal("reserveDiscard admitted a teardown after CloseContext")
	}
}

// TestConfirmedMaintenanceCleanupRacingCacheCloseReleasesOnce pins the
// confirmed-cleanup race: a maintenance retry checks out the pending item and
// its teardown outcome is decided while a cache close runs to completion
// underneath it. The close must neither attempt the checked-out container nor
// leave a stale pending item, and the confirmed cleanup releases the counted
// slot EXACTLY once — provable because a separate counted permit pins the
// total, so a missed release leaves 2 and a double release leaves 0 where 1 is
// required.
func TestConfirmedMaintenanceCleanupRacingCacheCloseReleasesOnce(t *testing.T) {
	cc, _ := newTestCache()
	setWarm(cc, 3)

	// Given: three counted slots — a held permit P plus containers A and B.
	permitP, err := cc.reserveWarmFor(context.Background(), WarmRequest{})
	if err != nil || permitP == nil {
		t.Fatalf("reserveWarmFor = (%v, %v), want a counted permit", permitP, err)
	}
	gateA := newGatedRemovalContainer()
	startA := func() (reusableContainer, error) { return gateA, nil }
	b := &fakeContainer{}
	startB := func() (reusableContainer, error) { return b, nil }
	lA, err := cc.acquire(context.Background(), "fn-a", "img-1", 2, startA)
	if err != nil {
		t.Fatalf("acquire A: %v", err)
	}
	lB, err := cc.acquire(context.Background(), "fn-a", "img-1", 2, startB)
	if err != nil {
		t.Fatalf("acquire B: %v", err)
	}
	lA.release()
	lB.release()
	if got := warmCount(cc); got != 3 {
		t.Fatalf("warmCount after seed = %d, want 3", got)
	}

	// A's first teardown cannot confirm removal, so it is queued for retry.
	gateA.setDiscardFails(true)
	pool := cc.poolFor("fn-a", 2)
	if pool.evictIdleContainer(context.Background(), mustIdleOf(t, pool, gateA)) {
		t.Fatal("unconfirmed eviction must not report the slot as freed")
	}
	if got := pendingRemovalCount(cc); got != 1 {
		t.Fatalf("pending removals after unconfirmed eviction = %d, want 1", got)
	}
	if got := warmCount(cc); got != 3 {
		t.Fatalf("warmCount after unconfirmed eviction = %d, want 3 (slot retained)", got)
	}
	if got := gateA.attempts(); got != 1 {
		t.Fatalf("A teardown attempts after eviction = %d, want 1", got)
	}

	// Removal can now succeed, but the retry's outcome is decided behind the
	// gate while the cache close races underneath it.
	gateA.setDiscardFails(false)
	gateA.startGating()
	retryDone := make(chan struct{})
	go func() {
		defer close(retryDone)
		cc.evictIdleContext(context.Background())
	}()
	gateA.waitGated(t, "confirmed maintenance cleanup")

	// When: the cache closes while the cleanup holds the checked-out item.
	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		cc.close()
	}()
	select {
	case <-closeDone:
	case <-deadlockGuard(t):
		t.Fatal("cache close blocked on a maintenance cleanup it does not own")
	}
	// Close discarded B (confirmed) but must not touch A's checked-out item.
	if got := b.reasons(); len(got) != 1 || got[0] != reasonShutdown {
		t.Fatalf("B shutdown discard reasons = %v, want [%s]", b.reasons(), reasonShutdown)
	}
	if got := gateA.attempts(); got != 1 {
		t.Fatalf("close attempted A's checked-out teardown: attempts = %d, want 1", got)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after close = %d, want 2 (P + A retained; B released)", got)
	}

	// When the gate opens, the cleanup confirms and must release A's slot
	// exactly once, leaving only P's slot counted and no stale pending item.
	close(gateA.gate)
	select {
	case <-retryDone:
	case <-deadlockGuard(t):
		t.Fatal("maintenance cleanup did not complete after the gate opened")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after confirmed cleanup = %d, want exactly 1 (P's slot)", got)
	}
	if got := pendingRemovalCount(cc); got != 0 {
		t.Fatalf("pending removals after confirmed cleanup = %d, want 0 (no stale item)", got)
	}
	if got := gateA.attempts(); got != 2 {
		t.Fatalf("A teardown attempts = %d, want 2 (failed eviction + one retry)", got)
	}
	if !gateA.dead() {
		t.Fatal("confirmed cleanup must report the container removed")
	}

	// The surviving permit still owns its slot and releases it once.
	permitP.Release()
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after permit release = %d, want 0", got)
	}
}

// TestWarmBudgetCandidateResolvedByForwardGenerationTransition pins the
// generation-replacement path: an execute for a NEW image supersedes the
// active generation while its idle container is exclusively reserved. The
// transition's teardown resolves the reservation (confirmed removal transfers
// the counted slot), the replacement create consumes it, and the bound is held
// through the whole handover — no hang, no saturation error, no over-commit.
func TestWarmBudgetCandidateResolvedByForwardGenerationTransition(t *testing.T) {
	cc, ff := newTestCache()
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
	defer permit.Release()
	if got := pcReservedBy(pool, idlePC); got != permit {
		t.Fatalf("reservedBy = %p, want permit %p", got, permit)
	}

	// When: an execute for img-2 supersedes the generation while the candidate
	// is still reserved. The deadline turns a lost reservation resolution
	// (regression) into a focused failure instead of a hung test.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cc.execute(
		WithWarmPermit(ctx, permit),
		"fn-a", "img-2", 1, ff.start(), "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("execute during generation replacement = %v", err)
	}

	// Then: the old-generation container was discarded exactly once with the
	// transition reason, and its counted slot transferred to the replacement.
	if got := seeded.reasons(); len(got) != 1 || got[0] != reasonImageChanged {
		t.Fatalf("superseded reserved container discard reasons = %v, want [%s]",
			seeded.reasons(), reasonImageChanged)
	}
	pool.mu.Lock()
	leftover := idlePC.reservedBy
	pool.mu.Unlock()
	if leftover != nil {
		t.Fatalf("reservedBy after replacement = %p, want nil", leftover)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after replacement = %d, want 1 (slot transferred, bound held)", got)
	}
	// The replacement container consumed the permit; the runner's deferred
	// Release is a no-op for it.
	permit.Release()
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consumed Release = %d, want 1", got)
	}
	if got := ff.count(); got != 2 {
		t.Fatalf("creations = %d, want 2 (seed + replacement)", got)
	}

	// Discarding the replacement returns the transferred slot once.
	replacement := ff.allContainers()[1]
	if !pool.evictIdleContainer(context.Background(), mustIdle(t, pool, replacement)) {
		t.Fatal("confirmed eviction of the replacement must report the slot freed")
	}
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after replacement discard = %d, want 0", got)
	}
}

// TestWarmBudgetConcurrentContentionCancellationRecoversAtBound proves, at
// warm budget 1 and without sleeps, that: a cancellation deterministically
// interrupts PARKED admissions (a holder owns the only candidate, the
// MetricRuntimeWarmWaits counter proves every waiter parked, then explicit
// cancels return each one no permit and context.Canceled); repeated concurrent
// reserve/release churn never pushes the counted total over the bound; and
// every hold is released so capacity and the original warm container fully
// recover afterwards.
func TestWarmBudgetConcurrentContentionCancellationRecoversAtBound(t *testing.T) {
	reg := metrics.New()
	cc, ff := newTestCache()
	cc.metrics = reg
	setWarm(cc, 1)

	// Given: one warm container filling the single counted slot.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.lastContainer()
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after seed = %d, want 1", got)
	}

	var mu sync.Mutex
	peak := 0
	observe := func() {
		mu.Lock()
		if n := warmCount(cc); n > peak {
			peak = n
		}
		mu.Unlock()
	}
	observe()

	// Phase 1: the holder owns the only idle candidate at the bound, so every
	// other admission must park — which makes cancellation deterministic.
	holder, err := cc.reserveWarmFor(
		context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil || holder == nil {
		t.Fatalf("holder reserveWarmFor = (%v, %v), want a candidate permit", holder, err)
	}
	// Leak safety: a failed barrier or assertion below must still release the
	// holder's reservation. Release is idempotent, so it coexists safely with
	// the explicit phase-2 release.
	t.Cleanup(holder.Release)
	observe()
	pool := cc.poolFor("fn-a", 1)
	holderCand := permitCandidate(t, holder)

	type admitResult struct {
		permit *WarmPermit
		err    error
	}
	const waiters = 4
	waitRes := make(chan admitResult, waiters)
	cancels := make([]context.CancelFunc, 0, waiters)
	for i := 0; i < waiters; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancels = append(cancels, cancel)
		// Leak safety: a failed barrier or assertion below must still cancel
		// this parked waiter. CancelFunc is idempotent, and the buffered
		// result channel guarantees the woken goroutine never blocks even if
		// the test never reads its result.
		t.Cleanup(cancel)
		go func(ctx context.Context) {
			p, err := cc.reserveWarmFor(ctx, WarmRequest{App: "fn-a", Image: "img-1"})
			waitRes <- admitResult{permit: p, err: err}
		}(ctx)
	}
	// Barrier: each waiter increments the warm-waits counter immediately
	// BEFORE parking on the warm notify channel it snapshotted, so counter
	// >= waiters proves every waiter is parked — and none can be granted or
	// signalled meanwhile, because the holder owns the only candidate.
	if !pollUntil(nil, 2*time.Second, func() bool {
		return reg.Counter(metrics.MetricRuntimeWarmWaits) >= waiters
	}) {
		t.Fatalf("parked waiters = %d, want %d",
			reg.Counter(metrics.MetricRuntimeWarmWaits), waiters)
	}
	observe()

	// When: every parked admission is explicitly cancelled.
	for _, cancel := range cancels {
		cancel()
	}

	// Then: each waiter returns no permit and a cancellation error.
	for i := 0; i < waiters; i++ {
		var res admitResult
		select {
		case res = <-waitRes:
		case <-deadlockGuard(t):
			t.Fatalf("cancelled waiter %d never returned", i)
		}
		if res.permit != nil {
			res.permit.Release()
			t.Fatalf("cancelled waiter %d received a permit", i)
		}
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("cancelled waiter %d error = %v, want context.Canceled", i, res.err)
		}
	}
	// The cancellations spent no capacity and stole nothing from the holder.
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after cancellations = %d, want 1", got)
	}
	if got := pcReservedBy(pool, holderCand); got != holder {
		t.Fatalf("holder reservation after cancellations = %p, want holder %p", got, holder)
	}

	// Phase 2: release the holder, then churn — workers repeatedly reserve and
	// release against the single slot (unbounded contexts, so every admission
	// must eventually succeed and every permit is released).
	holder.Release()
	if got := pool.idleCandidateSnapshot().idleCount; got != 1 {
		t.Fatalf("available idle candidates = %d, want 1 "+
			"(released holder returned the candidate)", got)
	}
	observe()

	const workers = 6
	const iters = 30
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < iters; i++ {
				permit, err := cc.reserveWarmFor(
					context.Background(), WarmRequest{App: "fn-a", Image: "img-1"})
				observe()
				if err != nil {
					t.Errorf("unbounded admission failed: %v", err)
					return
				}
				if permit == nil {
					t.Error("unbounded admission returned neither a permit nor an error")
					return
				}
				permit.Release()
				observe()
			}
		}()
	}
	close(start)
	wg.Wait()

	// Then: the hard bound held at every observation.
	if peak > 1 {
		t.Fatalf("peak warmCount during contention = %d, want <= 1 (hard bound)", peak)
	}

	// Capacity fully recovered: every hold was released, so a fresh admission
	// succeeds and the counted total is exactly the seed slot.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	permit, err := cc.reserveWarmFor(ctx, WarmRequest{})
	if err != nil || permit == nil {
		t.Fatalf("post-contention reserveWarmFor = (%v, %v), want recovery", permit, err)
	}
	permit.Release()
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after churn = %d, want 1 (no leaked or phantom slot)", got)
	}
	if got := reg.Gauge(metrics.MetricRuntimeWarmContainers); got != 1 {
		t.Fatalf("warm usage gauge after churn = %v, want 1", got)
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations during churn = %d, want 1 (no over-admission)", got)
	}

	// A full execute reuses the original container, proving the pool is whole.
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("execute after churn: %v", err)
	}
	if got := ff.count(); got != 1 {
		t.Fatalf("creations after recovery execute = %d, want 1", got)
	}
	if got := seeded.calls(); got != 2 {
		t.Fatalf("seeded container invocations = %d, want 2 (warm reuse)", got)
	}
}
