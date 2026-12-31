//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

// slotTestRunner builds a runner with no registry apps, so the fallback
// concurrency passed to TryReserveSlots is the effective per-app bound
// (clipped to the global cap set here).
func slotTestRunner(global int, m *metrics.Registry) *Runner {
	r := NewWithMetrics(nil, testutil.DiscardLogger(), m)
	if global > 0 {
		r.SetMaxConcurrentInvocations(global)
	}
	return r
}

func mustSlotAcquire(t *testing.T, r *Runner, app string, conc int) *SlotReservation {
	t.Helper()
	res := r.TryReserveSlots(app, conc)
	if res.Outcome != SlotAcquired || res.Reservation == nil {
		t.Fatalf("TryReserveSlots(%q,%d) = outcome %v reservation %v, want acquired",
			app, conc, res.Outcome, res.Reservation)
	}
	if res.Wake != nil {
		t.Fatal("acquired result carries a wake token, want nil")
	}
	return res.Reservation
}

func assertSlotWakeOpen(t *testing.T, wake SlotWakeToken, what string) {
	t.Helper()
	select {
	case <-wake.Done():
		t.Fatalf("%s is signalled, want still open", what)
	default:
	}
}

func assertSlotWakeClosed(t *testing.T, wake SlotWakeToken, what string) {
	t.Helper()
	select {
	case <-wake.Done():
	default:
		t.Fatalf("%s is still open, want signalled", what)
	}
}

func slotInFlight(r *Runner, m *metrics.Registry, want int64) func(*testing.T) {
	return func(t *testing.T) {
		t.Helper()
		if got := r.inFlight.Load(); got != want {
			t.Fatalf("inFlight = %d, want %d", got, want)
		}
		if m != nil {
			if got := m.Gauge(metrics.MetricInFlightInvocations); got != float64(want) {
				t.Fatalf("in_flight gauge = %v, want %d", got, want)
			}
		}
	}
}

func appSemLen(t *testing.T, r *Runner, app string) int {
	t.Helper()
	r.fnSemsMu.Lock()
	defer r.fnSemsMu.Unlock()
	s, ok := r.fnSems[app]
	if !ok {
		t.Fatalf("no per-app semaphore installed for %q", app)
	}
	return len(s.slots)
}

// Given an app at its per-app limit, when TryReserveSlots is called,
// then it reports SlotAppSaturated with a wake token and no accounting
// change; after a release the token is signalled (no lost wakeup even
// though Wait is called after the release) and a retry acquires.
func TestTryReserveSlotsAppLimitAndRelease(t *testing.T) {
	m := metrics.New()
	r := slotTestRunner(16, m)
	check := slotInFlight(r, m, 0)

	first := mustSlotAcquire(t, r, "a", 2)
	second := mustSlotAcquire(t, r, "a", 2)
	slotInFlight(r, m, 2)(t)

	failed := r.TryReserveSlots("a", 2)
	if failed.Outcome != SlotAppSaturated || failed.Reservation != nil {
		t.Fatalf("saturated try = (%v,%v), want app-saturated/nil", failed.Outcome, failed.Reservation)
	}
	if failed.Wake == nil {
		t.Fatal("saturated try carries no wake token")
	}
	assertSlotWakeOpen(t, failed.Wake, "saturated wake")
	slotInFlight(r, m, 2)(t)
	if got := m.Counter(metrics.MetricConcurrencyWaits); got != 0 {
		t.Fatalf("concurrency waits = %d, want 0 (nonblocking try never waits)", got)
	}

	first.Release()
	slotInFlight(r, m, 1)(t)
	// The release raced ahead of Wait; the captured token must still fire.
	assertSlotWakeClosed(t, failed.Wake, "wake after release")
	if err := failed.Wake.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after release = %v, want nil", err)
	}

	third := mustSlotAcquire(t, r, "a", 2)
	slotInFlight(r, m, 2)(t)
	// Once-only release: releasing first again must not free third's slot.
	first.Release()
	if res := r.TryReserveSlots("a", 2); res.Outcome != SlotAppSaturated {
		t.Fatalf("try after double release = %v, want app-saturated", res.Outcome)
	}
	slotInFlight(r, m, 2)(t)

	second.Release()
	third.Release()
	third.Release()
	check(t)
}

// Given the global cap held by one app, when another app tries,
// then the outcome is SlotGlobalSaturated, the transient app slot is
// rolled back (capacity and accounting unchanged, wake not
// self-signalled), and the app can acquire once the holder releases.
func TestTryReserveSlotsGlobalRollback(t *testing.T) {
	m := metrics.New()
	r := slotTestRunner(1, m)

	holder := mustSlotAcquire(t, r, "a", 1)
	slotInFlight(r, m, 1)(t)

	earlier := r.SlotWakeToken()
	failed := r.TryReserveSlots("b", 1)
	if failed.Outcome != SlotGlobalSaturated || failed.Reservation != nil {
		t.Fatalf("global-saturated try = (%v,%v), want global-saturated/nil",
			failed.Outcome, failed.Reservation)
	}
	// The first-ever attempt for "b" creates its semaphore, which
	// legitimately signals tokens captured earlier. Do not assert that
	// the returned wake is open on that basis.
	assertSlotWakeClosed(t, earlier, "earlier token after b semaphore creation")
	if got := appSemLen(t, r, "b"); got != 0 {
		t.Fatalf("app b semaphore holds %d slots after rollback, want 0", got)
	}
	slotInFlight(r, m, 1)(t)

	// Now that b's semaphore exists, a repeated global-saturated try
	// isolates rollback signalling: it must not self-trigger its wake.
	retry := r.TryReserveSlots("b", 1)
	if retry.Outcome != SlotGlobalSaturated || retry.Reservation != nil {
		t.Fatalf("retry global-saturated try = (%v,%v), want global-saturated/nil",
			retry.Outcome, retry.Reservation)
	}
	assertSlotWakeOpen(t, retry.Wake, "global-saturated wake after rollback")
	if got := appSemLen(t, r, "b"); got != 0 {
		t.Fatalf("app b semaphore holds %d slots after retry rollback, want 0", got)
	}
	slotInFlight(r, m, 1)(t)

	holder.Release()
	assertSlotWakeClosed(t, failed.Wake, "wake after holder release")

	// b's app slot was rolled back, so b now acquires cleanly.
	got := mustSlotAcquire(t, r, "b", 1)
	slotInFlight(r, m, 1)(t)
	got.Release()
	slotInFlight(r, m, 0)(t)
}

// Given many concurrent nonblocking attempts for one app, when all
// race through the start gate, then exactly the app limit acquires
// and every other attempt reports SlotAppSaturated; accounting
// returns to zero after release.
func TestTryReserveSlotsConcurrentExactCounts(t *testing.T) {
	r := slotTestRunner(10, nil)
	const attempts = 32
	const limit = 2

	start := make(chan struct{})
	results := make(chan SlotTryResult, attempts)
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results <- r.TryReserveSlots("a", limit)
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	acquired, appSat, globalSat := 0, 0, 0
	var held []*SlotReservation
	for res := range results {
		switch res.Outcome {
		case SlotAcquired:
			acquired++
			held = append(held, res.Reservation)
		case SlotAppSaturated:
			appSat++
		case SlotGlobalSaturated:
			globalSat++
		}
	}
	if acquired != limit || appSat != attempts-limit || globalSat != 0 {
		t.Fatalf("outcomes acquired=%d appSat=%d globalSat=%d, want %d/%d/0",
			acquired, appSat, globalSat, limit, attempts-limit)
	}
	slotInFlight(r, nil, limit)(t)
	for _, res := range held {
		res.Release()
	}
	slotInFlight(r, nil, 0)(t)
}

// Given a held reservation, when Release is called concurrently many
// times, then the slots and accounting are released exactly once.
// A nil reservation release is a no-op.
func TestSlotReservationReleaseOnceOnlyConcurrent(t *testing.T) {
	m := metrics.New()
	r := slotTestRunner(2, m)
	held := mustSlotAcquire(t, r, "a", 2)
	other := mustSlotAcquire(t, r, "a", 2)

	var nilRes *SlotReservation
	nilRes.Release()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			held.Release()
		}()
	}
	wg.Wait()

	slotInFlight(r, m, 1)(t)
	replacement := mustSlotAcquire(t, r, "a", 2)
	if res := r.TryReserveSlots("a", 2); res.Outcome != SlotAppSaturated {
		t.Fatalf("try beyond refilled limit = %v, want app-saturated", res.Outcome)
	}
	other.Release()
	replacement.Release()
	slotInFlight(r, m, 0)(t)
}

// Given a resize installs a new per-app semaphore, when the old
// holder releases, then the release returns to the captured old
// pointer and does not free a slot in the new semaphore.
func TestTryReserveSlotsResizePointerOwnership(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{fnWithConcurrency(t, "f", 1, exec)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(16)

	old := mustSlotAcquire(t, r, "f", 1)

	r.Registry().Replace("f", fnWithConcurrency(t, "f", 3, exec))
	// A stale fallback (1) must not shrink the resized semaphore: the
	// registry's current concurrency (3) is authoritative.
	newFirst := mustSlotAcquire(t, r, "f", 1)
	if newFirst.fn == old.fn {
		t.Fatal("resize kept the old semaphore pointer, want a replacement")
	}
	if newFirst.fn.capacity != 3 {
		t.Fatalf("resized capacity = %d, want 3", newFirst.fn.capacity)
	}
	newSecond := mustSlotAcquire(t, r, "f", 3)
	newThird := mustSlotAcquire(t, r, "f", 3)
	if res := r.TryReserveSlots("f", 3); res.Outcome != SlotAppSaturated {
		t.Fatalf("try beyond resized limit = %v, want app-saturated", res.Outcome)
	}

	old.Release()
	if got := len(newFirst.fn.slots); got != 3 {
		t.Fatalf("new semaphore holds %d after old release, want 3 (untouched)", got)
	}
	if res := r.TryReserveSlots("f", 3); res.Outcome != SlotAppSaturated {
		t.Fatalf("try after old release = %v, want app-saturated", res.Outcome)
	}

	newFirst.Release()
	refill := mustSlotAcquire(t, r, "f", 3)
	if refill.fn != newFirst.fn {
		t.Fatal("unchanged-capacity acquire got a new pointer, want the installed one")
	}
	newSecond.Release()
	newThird.Release()
	refill.Release()
	slotInFlight(r, nil, 0)(t)
}

// Given an app shrinks while holders are in flight on the old
// semaphore, when new attempts arrive, then they use the fresh
// smaller semaphore and old releases never free slots in it.
func TestTryReserveSlotsShrinkPointerOwnership(t *testing.T) {
	exec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{fnWithConcurrency(t, "f", 3, exec)},
		testutil.DiscardLogger(), nil)
	r.SetMaxConcurrentInvocations(16)

	oldHolders := []*SlotReservation{
		mustSlotAcquire(t, r, "f", 3),
		mustSlotAcquire(t, r, "f", 3),
		mustSlotAcquire(t, r, "f", 3),
	}

	r.Registry().Replace("f", fnWithConcurrency(t, "f", 1, exec))
	fresh := mustSlotAcquire(t, r, "f", 1)
	if fresh.fn == oldHolders[0].fn || fresh.fn.capacity != 1 {
		t.Fatalf("shrunk semaphore = %p cap %d, want fresh cap-1", fresh.fn, fresh.fn.capacity)
	}
	if res := r.TryReserveSlots("f", 1); res.Outcome != SlotAppSaturated {
		t.Fatalf("second try on shrunk semaphore = %v, want app-saturated", res.Outcome)
	}

	for _, h := range oldHolders {
		h.Release()
	}
	if res := r.TryReserveSlots("f", 1); res.Outcome != SlotAppSaturated {
		t.Fatalf("try after old releases = %v, want app-saturated", res.Outcome)
	}
	slotInFlight(r, nil, 1)(t)

	fresh.Release()
	mustSlotAcquire(t, r, "f", 1).Release()
	slotInFlight(r, nil, 0)(t)
}

// Given the global semaphore is replaced, when the old holder
// releases, then the release does not free capacity in the new
// global semaphore.
func TestTryReserveSlotsGlobalResizePointerOwnership(t *testing.T) {
	r := slotTestRunner(1, nil)
	old := mustSlotAcquire(t, r, "a", 1)

	r.SetMaxConcurrentInvocations(2)
	b := mustSlotAcquire(t, r, "b", 1)
	c := mustSlotAcquire(t, r, "c", 1)
	if b.global == old.global || b.global.capacity != 2 {
		t.Fatalf("new global = %p cap %d, want fresh cap-2", b.global, b.global.capacity)
	}

	failed := r.TryReserveSlots("d", 1)
	if failed.Outcome != SlotGlobalSaturated {
		t.Fatalf("try at new global bound = %v, want global-saturated", failed.Outcome)
	}
	old.Release()
	if res := r.TryReserveSlots("d", 1); res.Outcome != SlotGlobalSaturated {
		t.Fatalf("try after old global release = %v, want global-saturated", res.Outcome)
	}
	slotInFlight(r, nil, 2)(t)

	b.Release()
	got := mustSlotAcquire(t, r, "d", 1)
	c.Release()
	got.Release()
	slotInFlight(r, nil, 0)(t)
}

// Given a waiter captured a token before checking capacity, when a
// release, resize, or removal happens (before or after Wait starts),
// then Wait observes it; cancellation returns the context error and
// a failed attempt never signals its own returned token.
func TestSlotWakeLostWakeupCoalescingAndCancellation(t *testing.T) {
	r := slotTestRunner(16, nil)
	exec := &countingExecutor{}
	r.Registry().Set([]*PreparedApp{fnWithConcurrency(t, "f", 1, exec)})

	holder := mustSlotAcquire(t, r, "f", 1)
	captured := r.SlotWakeToken()
	failed := r.TryReserveSlots("f", 1)
	if failed.Wake.Done() != captured.Done() {
		t.Fatal("try wake is not the token captured before the check")
	}
	assertSlotWakeOpen(t, failed.Wake, "wake before release")

	holder.Release()
	if err := captured.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after release = %v, want nil", err)
	}
	// A closed token also wakes a nil-context Wait immediately.
	if err := failed.Wake.Wait(nil); err != nil {
		t.Fatalf("nil-context Wait on closed token = %v, want nil", err)
	}

	// Removal wakes a saturated waiter; the holder still releases to
	// its captured pointer afterwards.
	second := mustSlotAcquire(t, r, "f", 1)
	saturated := r.TryReserveSlots("f", 1)
	r.RemoveAppSemaphore("f")
	assertSlotWakeClosed(t, saturated.Wake, "wake after app removal")
	second.Release()
	recreated := mustSlotAcquire(t, r, "f", 1)
	recreated.Release()

	// Cancellation on an open token returns the context error.
	open := r.SlotWakeToken()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := open.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait with cancelled ctx = %v, want context.Canceled", err)
	}

	// Creating a semaphore signals earlier tokens, but the fresh
	// token returned by that same saturated attempt stays open:
	// the attempt's own global rollback must not self-trigger it.
	r2 := slotTestRunner(1, nil)
	heldGlobal := mustSlotAcquire(t, r2, "a", 1)
	earlier := r2.SlotWakeToken()
	attempt := r2.TryReserveSlots("b", 1)
	if attempt.Outcome != SlotGlobalSaturated {
		t.Fatalf("attempt = %v, want global-saturated", attempt.Outcome)
	}
	assertSlotWakeClosed(t, earlier, "earlier token after semaphore creation")
	assertSlotWakeOpen(t, attempt.Wake, "attempt wake after own rollback")
	heldGlobal.Release()
}

// Given a waiter goroutine captures a token, checks capacity, and
// waits, when the holder releases concurrently, then the waiter
// wakes and its retry acquires. Synchronization is by channel
// hand-off at the check point, not by sleeping.
func TestSlotWakeConcurrentWaiterRetries(t *testing.T) {
	r := slotTestRunner(16, nil)
	holder := mustSlotAcquire(t, r, "a", 1)

	checked := make(chan struct{})
	outcome := make(chan SlotTryResult, 1)
	go func() {
		_ = r.SlotWakeToken()
		failed := r.TryReserveSlots("a", 1)
		close(checked)
		if err := failed.Wake.Wait(context.Background()); err != nil {
			outcome <- SlotTryResult{Outcome: SlotGlobalSaturated}
			return
		}
		outcome <- r.TryReserveSlots("a", 1)
	}()

	<-checked
	holder.Release()

	select {
	case res := <-outcome:
		if res.Outcome != SlotAcquired || res.Reservation == nil {
			t.Fatalf("waiter retry = %v, want acquired", res.Outcome)
		}
		res.Reservation.Release()
	case <-time.After(2 * time.Second):
		t.Fatal("waiter never woke after holder release (lost wakeup)")
	}
	slotInFlight(r, nil, 0)(t)
}

// Given the blocking reserveSlots path holds a slot, when
// TryReserveSlots runs, then they share the same semaphores and
// accounting; a cancelled blocking wait holds nothing.
func TestSlotReservationSharesAccountingWithBlockingPath(t *testing.T) {
	m := metrics.New()
	r := slotTestRunner(1, m)

	release, waited := r.reserveSlots(context.Background(), "a", 1)
	if release == nil || waited {
		t.Fatalf("blocking reserve = (%v,%v), want immediate acquire", release != nil, waited)
	}
	slotInFlight(r, m, 1)(t)
	if res := r.TryReserveSlots("a", 1); res.Outcome != SlotAppSaturated {
		t.Fatalf("try under blocking holder = %v, want app-saturated", res.Outcome)
	}
	release()
	release() // the blocking path's release func is once-only too
	slotInFlight(r, m, 0)(t)

	held := mustSlotAcquire(t, r, "a", 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	release2, waited2 := r.reserveSlots(ctx, "a", 1)
	if release2 != nil || !waited2 {
		t.Fatalf("cancelled blocking reserve = (%v,%v), want nil/true", release2 != nil, waited2)
	}
	slotInFlight(r, m, 1)(t)
	held.Release()

	release3, _ := r.reserveSlots(context.Background(), "a", 1)
	if release3 == nil {
		t.Fatal("blocking reserve after try release returned nil")
	}
	release3()
	slotInFlight(r, m, 0)(t)
}
