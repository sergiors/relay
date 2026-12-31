//go:build !integration && !e2e

package runtime

import (
	"context"
	"errors"
	"testing"
)

func execReq(app, image, config string, max int, allowReplacement bool) ExecutionReservationRequest {
	return ExecutionReservationRequest{
		App:              app,
		Image:            image,
		Config:           config,
		MaxConcurrency:   max,
		AllowReplacement: allowReplacement,
	}
}

func reservationManager(cc *containerCache) *Manager {
	return &Manager{containers: cc}
}

func runWithReservation(
	t *testing.T, cc *containerCache, ff *fakeFactory,
	res *ExecutionReservation, app, image, config string, max int,
) error {
	t.Helper()
	ctx := WithExecutionReservation(context.Background(), res)
	return cc.executeVersion(
		ctx, ctx, 0, app, image, config, max, ff.start(), "h", []byte(`{}`), nil)
}

func poolCreating(cc *containerCache, app string) int {
	cc.mu.Lock()
	p := cc.pools[app]
	cc.mu.Unlock()
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.creating
}

func assertExecWakeOpen(t *testing.T, wake ExecutionWakeToken, what string) {
	t.Helper()
	if wake.warm != nil {
		select {
		case <-wake.warm:
			t.Fatalf("%s warm channel is signalled, want open", what)
		default:
		}
	}
	if wake.pool != nil {
		select {
		case <-wake.pool:
			t.Fatalf("%s pool channel is signalled, want open", what)
		default:
		}
	}
}

// Given one idle warm container, when TryReserveExecution reserves
// it for reuse, then the reservation is exclusive, consume leases
// that exact container with no create, and a second consume is
// invalidated. Releasing an unconsumed reuse returns it to idle.
func TestTryReserveExecutionReuseLifecycle(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 4)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	idlePC := mustIdle(t, pool, seeded)
	cfg := cc.appConfig("fn-a")
	m := reservationManager(cc)

	res := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false))
	if res.Outcome != ExecutionReservedReuse || !res.Reserved() {
		t.Fatalf("outcome = %v, want reuse reservation", res.Outcome)
	}
	if res.Reservation.Outcome() != ExecutionReservedReuse {
		t.Fatalf("reservation outcome = %v, want reuse", res.Reservation.Outcome())
	}
	if got := permitCandidate(t, res.Reservation.permit); got != idlePC {
		t.Fatalf("candidate = %p, want seeded idle %p", got, idlePC)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount = %d, want 1 (candidate adds no slot)", got)
	}

	// Exclusive: a second attempt and opportunistic eviction cannot take it.
	if second := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false)); second.Outcome != ExecutionTemporarilyUnavailable || second.Reserved() {
		t.Fatalf("second try = %v reserved=%v, want temporarily-unavailable",
			second.Outcome, second.Reserved())
	}
	if cc.evictOldestIdle(context.Background()) {
		t.Fatal("evictOldestIdle took the exclusively reserved candidate")
	}

	if err := runWithReservation(t, cc, ff, res.Reservation, "fn-a", "img-1", cfg, 1); err != nil {
		t.Fatalf("consume reuse: %v", err)
	}
	if ff.count() != 1 || seeded.calls() != 2 {
		t.Fatalf("creations=%d calls=%d, want 1/2 (exact reuse)", ff.count(), seeded.calls())
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consume = %d, want 1", got)
	}
	res.Reservation.Release() // no-op after consume
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consumed release = %d, want 1", got)
	}
	if err := runWithReservation(t, cc, ff, res.Reservation, "fn-a", "img-1", cfg, 1); !errors.Is(err, ErrExecutionReservationInvalidated) {
		t.Fatalf("second consume = %v, want invalidated", err)
	}

	// Unconsumed release returns the candidate intact and re-reservable.
	again := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false))
	if again.Outcome != ExecutionReservedReuse {
		t.Fatalf("re-try after consume = %v, want reuse", again.Outcome)
	}
	again.Reservation.Release()
	again.Reservation.Release() // idempotent
	if got := pcReservedBy(pool, idlePC); got != nil {
		t.Fatalf("reservedBy after release = %p, want nil", got)
	}
	if got := seeded.attempts(); got != 0 {
		t.Fatalf("released candidate discard attempts = %d, want 0", got)
	}
	if !cc.anyIdleContainer() {
		t.Fatal("released candidate is not idle-available")
	}
}

// Given free app and warm capacity, when TryReserveExecution
// reserves a create, then both capacities are held until release
// (which rolls them back) or consume (which creates exactly one
// container owning the counted slot).
func TestTryReserveExecutionCreateLifecycle(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 4)
	cfg := cc.appConfig("fn-a")
	m := reservationManager(cc)

	// New pool: create is reserved without any container existing.
	res := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false))
	if res.Outcome != ExecutionReservedCreate || !res.Reserved() {
		t.Fatalf("outcome = %v, want create reservation", res.Outcome)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount = %d, want 1 (counted slot reserved)", got)
	}
	if got := poolCreating(cc, "fn-a"); got != 1 {
		t.Fatalf("pool creating = %d, want 1", got)
	}
	// The creating reservation consumes the app slot exclusively.
	if second := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false)); second.Reserved() {
		second.Reservation.Release()
		t.Fatalf("second create while creating reserved = %v, want unreserved", second.Outcome)
	}

	res.Reservation.Release()
	res.Reservation.Release() // idempotent rollback
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after release = %d, want 0 (rolled back)", got)
	}
	if got := poolCreating(cc, "fn-a"); got != 0 {
		t.Fatalf("pool creating after release = %d, want 0", got)
	}

	again := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false))
	if again.Outcome != ExecutionReservedCreate {
		t.Fatalf("re-try = %v, want create", again.Outcome)
	}
	if err := runWithReservation(t, cc, ff, again.Reservation, "fn-a", "img-1", cfg, 1); err != nil {
		t.Fatalf("consume create: %v", err)
	}
	if ff.count() != 1 {
		t.Fatalf("creations = %d, want 1", ff.count())
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consume = %d, want 1 (container owns slot)", got)
	}
	if got := poolCreating(cc, "fn-a"); got != 0 {
		t.Fatalf("pool creating after consume = %d, want 0", got)
	}
	again.Reservation.Release() // no-op: container owns the slot
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consumed release = %d, want 1", got)
	}
}

// Given the warm budget at its bound, when replacement is not
// authorized and an idle candidate exists, then the outcome is
// ReplacementRequired; with no idle candidate it is
// TemporarilyUnavailable. Neither outcome reserves or self-signals.
func TestTryReserveExecutionReplacementRequiredVsUnavailable(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	cfg := cc.appConfig("fn-a")
	m := reservationManager(cc)

	res := m.TryReserveExecution(execReq("fn-b", "img-2", cfg, 1, false))
	if res.Outcome != ExecutionReplacementRequired || res.Reserved() {
		t.Fatalf("unauthorized at bound = %v reserved=%v, want replacement-required",
			res.Outcome, res.Reserved())
	}
	assertExecWakeOpen(t, res.Wake, "replacement-required wake")

	// Busy-only variant: no idle candidate exists anywhere.
	cc2, ff2 := newTestCache()
	setWarm(cc2, 1)
	if err := runInvoke(t, cc2, ff2, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed2: %v", err)
	}
	lease, err := cc2.acquire(context.Background(), "fn-a", "img-1", 1, ff2.start())
	if err != nil {
		t.Fatalf("acquire busy lease: %v", err)
	}
	defer lease.release()
	m2 := reservationManager(cc2)
	for _, allow := range []bool{false, true} {
		got := m2.TryReserveExecution(execReq("fn-b", "img-2", cfg, 1, allow))
		if got.Outcome != ExecutionTemporarilyUnavailable || got.Reserved() {
			t.Fatalf("all-busy allow=%v = %v reserved=%v, want temporarily-unavailable",
				allow, got.Outcome, got.Reserved())
		}
		assertExecWakeOpen(t, got.Wake, "temporarily-unavailable wake")
	}
}

// Given the warm budget at its bound and replacement authorized,
// when TryReserveExecution reserves another app's idle container,
// then nothing is removed until consume, exclusivity holds, and
// consume evicts the candidate, transfers its slot, and creates.
func TestTryReserveExecutionReservedReplaceCrossApp(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]
	cfg := cc.appConfig("fn-a")
	m := reservationManager(cc)

	res := m.TryReserveExecution(execReq("fn-b", "img-2", cfg, 1, true))
	if res.Outcome != ExecutionReservedReplace || !res.Reserved() {
		t.Fatalf("outcome = %v, want authorized replacement reservation", res.Outcome)
	}
	if got := seeded.attempts(); got != 0 {
		t.Fatalf("candidate torn down at reservation: attempts=%d, want 0 (post-claim only)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount = %d, want 1 (slot not yet transferred)", got)
	}
	if other := m.TryReserveExecution(execReq("fn-c", "img-3", cfg, 1, true)); other.Reserved() || other.Outcome != ExecutionTemporarilyUnavailable {
		other.Reservation.Release()
		t.Fatalf("competing replace = %v reserved=%v, want unavailable (exclusive)", other.Outcome, other.Reserved())
	}

	if err := runWithReservation(t, cc, ff, res.Reservation, "fn-b", "img-2", cfg, 1); err != nil {
		t.Fatalf("consume replacement: %v", err)
	}
	if got := seeded.reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Fatalf("evicted candidate reasons = %v, want [%s]", got, reasonWarmEviction)
	}
	if ff.count() != 2 {
		t.Fatalf("creations = %d, want 2 (seed + replacement)", ff.count())
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consume = %d, want 1 (bound held)", got)
	}
	res.Reservation.Release()
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after consumed release = %d, want 1", got)
	}
}

// Given a reservation, when it is consumed for a different target,
// then the outcome is ErrExecutionReservationMismatch, the
// reservation is consumed and released without executing, and a
// correct-target retry with it is invalidated.
func TestExecutionReservationMismatch(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 4)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded := ff.allContainers()[0]
	pool := cc.poolFor("fn-a", 1)
	idlePC := mustIdle(t, pool, seeded)
	cfg := cc.appConfig("fn-a")
	m := reservationManager(cc)

	res := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false))
	if res.Outcome != ExecutionReservedReuse {
		t.Fatalf("outcome = %v, want reuse", res.Outcome)
	}
	err := runWithReservation(t, cc, ff, res.Reservation, "fn-a", "img-other", cfg, 1)
	if !errors.Is(err, ErrExecutionReservationMismatch) {
		t.Fatalf("mismatched consume = %v, want mismatch", err)
	}
	if ff.count() != 1 || seeded.calls() != 1 {
		t.Fatalf("creations=%d calls=%d, want 1/1 (never executed)", ff.count(), seeded.calls())
	}
	if got := pcReservedBy(pool, idlePC); got != nil {
		t.Fatalf("reservedBy after mismatch = %p, want nil (released)", got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount after mismatch = %d, want 1", got)
	}
	if err := runWithReservation(t, cc, ff, res.Reservation, "fn-a", "img-1", cfg, 1); !errors.Is(err, ErrExecutionReservationInvalidated) {
		t.Fatalf("correct-target retry after mismatch = %v, want invalidated", err)
	}
}

// Given a reuse reservation, when its image is invalidated before
// consume, then consume fails invalidated and the transferred slot
// is freed. Closed/removed targets classify as Closed at try time.
func TestExecutionReservationInvalidatedOnConsumeAndClosedTry(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	cfg := cc.appConfig("fn-a")
	m := reservationManager(cc)

	res := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false))
	if res.Outcome != ExecutionReservedReuse {
		t.Fatalf("outcome = %v, want reuse", res.Outcome)
	}
	cc.invalidateImage("img-1")
	if err := runWithReservation(t, cc, ff, res.Reservation, "fn-a", "img-1", cfg, 1); !errors.Is(err, ErrExecutionReservationInvalidated) {
		t.Fatalf("consume after invalidation = %v, want invalidated", err)
	}
	if got := warmCount(cc); got != 0 {
		t.Fatalf("warmCount after invalidated consume = %d, want 0 (slot freed)", got)
	}
	if ff.count() != 1 {
		t.Fatalf("creations = %d, want 1 (never executed)", ff.count())
	}

	// Try-time classification: retired image, then removed app, then no cache.
	if got := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false)); got.Outcome != ExecutionInvalidated || got.Reserved() {
		t.Fatalf("try retired version = %v reserved=%v, want invalidated", got.Outcome, got.Reserved())
	}
	cc.removeApp("fn-a")
	if got := m.TryReserveExecution(execReq("fn-a", "img-9", cfg, 1, false)); got.Outcome != ExecutionClosed || got.Reserved() {
		t.Fatalf("try removed app = %v reserved=%v, want closed", got.Outcome, got.Reserved())
	}
	if got := (&Manager{}).TryReserveExecution(execReq("fn-a", "img-1", cfg, 1, false)); got.Outcome != ExecutionClosed {
		t.Fatalf("try with no cache = %v, want closed", got.Outcome)
	}
}

// Given a failed reservation attempt with a captured wake token,
// when capacity later frees before Wait is called, then Wait
// returns immediately (no lost wakeup); a cancelled context
// returns the context error on an open token.
func TestExecutionWakeLostWakeupAndCancellation(t *testing.T) {
	cc, _ := newTestCache()
	setWarm(cc, 1)
	cfg := cc.appConfig("fn-b")
	m := reservationManager(cc)

	permit, err := cc.reserveWarm(context.Background())
	if err != nil || permit == nil {
		t.Fatalf("reserveWarm = (%v,%v), want counted permit", permit, err)
	}
	failed := m.TryReserveExecution(execReq("fn-b", "img-2", cfg, 1, true))
	if failed.Outcome != ExecutionTemporarilyUnavailable {
		t.Fatalf("attempt at bound = %v, want temporarily-unavailable", failed.Outcome)
	}
	assertExecWakeOpen(t, failed.Wake, "wake before release")

	permit.Release() // frees the warm slot before Wait runs
	if err := failed.Wake.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after release = %v, want nil (no lost wakeup)", err)
	}

	open := m.TryReserveExecution(execReq("fn-b", "img-2", cfg, 1, true))
	// The previous release freed the slot, so this one reserves; use a
	// fresh saturated setup for the cancellation check instead.
	if open.Reserved() {
		open.Reservation.Release()
	}
	cc2, ff2 := newTestCache()
	setWarm(cc2, 1)
	if err := runInvoke(t, cc2, ff2, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed2: %v", err)
	}
	lease, err := cc2.acquire(context.Background(), "fn-a", "img-1", 1, ff2.start())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer lease.release()
	saturated := reservationManager(cc2).TryReserveExecution(
		execReq("fn-b", "img-2", cc2.appConfig("fn-b"), 1, true))
	if saturated.Outcome != ExecutionTemporarilyUnavailable {
		t.Fatalf("saturated attempt = %v, want temporarily-unavailable", saturated.Outcome)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := saturated.Wake.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait with cancelled ctx = %v, want context.Canceled", err)
	}
	if err := (ExecutionWakeToken{}).Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("zero-token Wait with cancelled ctx = %v, want context.Canceled", err)
	}
}

// A nil slice means the token never signals; Sources exposes the
// non-nil channels so an event-driven scheduler can select over them.
func TestExecutionWakeTokenSourcesExposeEverySignalChannel(t *testing.T) {
	if got := (ExecutionWakeToken{}).Sources(); len(got) != 0 {
		t.Fatalf("zero-token Sources = %d channels, want 0 (never signals)",
			len(got))
	}

	warm := make(chan struct{})
	var warmRecv <-chan struct{} = warm
	warmOnly := ExecutionWakeToken{warm: warm}
	got := warmOnly.Sources()
	if len(got) != 1 || got[0] != warmRecv {
		t.Fatalf("warm-only Sources = %d channels, want exactly the warm channel",
			len(got))
	}

	pool := make(chan struct{})
	var poolRecv <-chan struct{} = pool
	composed := ExecutionWakeToken{warm: warm, pool: pool}
	got = composed.Sources()
	if len(got) != 2 || got[0] != warmRecv || got[1] != poolRecv {
		t.Fatalf("composed Sources = %d channels, want warm and pool in order",
			len(got))
	}

	// A composed wait unblocks when any exposed channel signals.
	close(pool)
	if err := composed.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after pool signal = %v, want nil", err)
	}
}

// Given an existing pool with free capacity at the warm bound and no idle
// replacement candidate anywhere, when an authorized attempt reserves the
// app-pool capacity first and the candidate scan then fails, then the
// capacity reservation is rolled back, the returned wake is captured AFTER
// that rollback's own signal (open, never self-triggered), no container is
// created or discarded, and releasing a candidate wakes the waiter without
// a lost wakeup.
func TestTryReserveExecutionReserveFirstRollbackWakeNotSelfSignalled(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 2, "h"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	cfg := cc.appConfig("fn-a")
	m := reservationManager(cc)

	// Lease the only warm container so free app capacity exists (1 < 2)
	// while no idle candidate exists anywhere.
	lease, err := cc.acquire(context.Background(), "fn-a", "img-1", 2, ff.start())
	if err != nil {
		t.Fatalf("busy lease: %v", err)
	}

	res := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 2, true))
	if res.Outcome != ExecutionTemporarilyUnavailable || res.Reserved() {
		t.Fatalf("outcome = %v reserved=%v, want temporarily-unavailable",
			res.Outcome, res.Reserved())
	}
	assertExecWakeOpen(t, res.Wake, "wake after own rollback")
	if got := poolCreating(cc, "fn-a"); got != 0 {
		t.Fatalf("pool creating = %d, want 0 (app-capacity reservation rolled back)",
			got)
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount = %d, want 1 (warm slot untouched)", got)
	}
	if ff.count() != 1 {
		t.Fatalf("creations = %d, want 1 (a failed attempt does no container work)",
			ff.count())
	}

	// The token was captured after the rollback signal, so it can miss
	// neither that signal nor this later candidate release.
	lease.release()
	if err := res.Wake.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after candidate release = %v, want nil (no lost wakeup)",
			err)
	}
	retry := m.TryReserveExecution(execReq("fn-a", "img-1", cfg, 2, true))
	if !retry.Reserved() {
		t.Fatalf("retry after release = %v, want a reservation", retry.Outcome)
	}
	retry.Reservation.Release()
}

// Test-only selection harness (there is no production arbiter):
// ten tasks compete for eight warm-budget workers. Cold tasks are
// presented first, but the harness tries warm-compatible tasks
// first; the eight warm tasks reserve reuse exclusively, the cold
// tasks defer as temporarily unavailable, executing the admitted
// set creates and evicts nothing, and a deferred cold task then
// proceeds only via an authorized replacement.
func TestExecutionReservationHarnessWarmPreferredTenTasksEightWorkers(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 8)
	leases := acquireN(t, cc, ff, "warm", "img-warm", 8, 8)
	for _, l := range leases {
		l.release()
	}
	cfg := cc.appConfig("warm")
	m := reservationManager(cc)

	type harnessTask struct {
		id   string
		req  ExecutionReservationRequest
		warm bool
	}
	var presented []harnessTask
	presented = append(presented,
		harnessTask{"cold-1", execReq("cold-a", "img-cold", cfg, 1, true), false},
		harnessTask{"cold-2", execReq("cold-b", "img-cold", cfg, 1, true), false},
	)
	for i := 1; i <= 8; i++ {
		presented = append(presented,
			harnessTask{string(rune('0' + i)), execReq("warm", "img-warm", cfg, 8, false), true})
	}

	// Warm-compatible tasks first, preserving presented order within groups.
	var ordered []harnessTask
	for _, task := range presented {
		if task.warm {
			ordered = append(ordered, task)
		}
	}
	for _, task := range presented {
		if !task.warm {
			ordered = append(ordered, task)
		}
	}

	const workers = 8
	type admittedTask struct {
		task harnessTask
		res  *ExecutionReservation
	}
	var admitted []admittedTask
	deferred := map[string]ExecutionTryOutcome{}
	for _, task := range ordered {
		res := m.TryReserveExecution(task.req)
		if !res.Reserved() {
			deferred[task.id] = res.Outcome
			continue
		}
		admitted = append(admitted, admittedTask{task, res.Reservation})
	}
	if len(admitted) != workers {
		t.Fatalf("admitted = %d, want %d workers", len(admitted), workers)
	}
	for _, id := range []string{"cold-1", "cold-2"} {
		if deferred[id] != ExecutionTemporarilyUnavailable {
			t.Fatalf("deferred[%s] = %v, want temporarily-unavailable", id, deferred[id])
		}
	}

	for _, a := range admitted {
		if err := runWithReservation(t, cc, ff, a.res, a.task.req.App, a.task.req.Image, a.task.req.Config, a.task.req.MaxConcurrency); err != nil {
			t.Fatalf("execute warm task %s: %v", a.task.id, err)
		}
	}
	if ff.count() != 8 {
		t.Fatalf("creations = %d, want 8 (pure reuse, no cold starts)", ff.count())
	}
	if got := discardReasons(ff); len(got) != 0 {
		t.Fatalf("discards during warm execution = %v, want none", got)
	}
	if got := warmCount(cc); got != 8 {
		t.Fatalf("warmCount = %d, want 8", got)
	}
	for _, c := range ff.allContainers() {
		if c.calls() != 1 {
			t.Fatalf("seeded container calls = %d, want 1", c.calls())
		}
	}

	// A deferred cold task now proceeds via authorized replacement.
	retry := m.TryReserveExecution(execReq("cold-a", "img-cold", cfg, 1, true))
	if retry.Outcome != ExecutionReservedReplace || !retry.Reserved() {
		t.Fatalf("cold retry = %v, want authorized replacement", retry.Outcome)
	}
	if err := runWithReservation(t, cc, ff, retry.Reservation, "cold-a", "img-cold", cfg, 1); err != nil {
		t.Fatalf("consume cold replacement: %v", err)
	}
	if ff.count() != 9 {
		t.Fatalf("creations after cold = %d, want 9", ff.count())
	}
	if got := discardReasons(ff)[reasonWarmEviction]; got != 1 {
		t.Fatalf("warm evictions after cold = %d, want 1", got)
	}
	if got := warmCount(cc); got != 8 {
		t.Fatalf("warmCount after cold = %d, want 8", got)
	}
}
