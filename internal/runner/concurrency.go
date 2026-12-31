package runner

import (
	"context"
	"sync"
	"time"

	"relay/internal/app"
	"relay/internal/observability/metrics"
)

// semaphore is a channel-based counting semaphore that bounds how many
// invocations may execute concurrently (globally or per app). acquire waits up
// to the configured wait (slotWaitTimeout by default) for a free slot;
// returns false on timeout (the invocation is left pending and reclaimed
// later). A per-app semaphore is REPLACED (not mutated) when the app's
// resolved concurrency changes, so an in-flight acquisition still releases to
// the semaphore pointer it captured while new acquisitions use the resized
// one; the global semaphore is rebuilt by SetMaxConcurrentInvocations.
//
// The per-app semaphore is the ONLY per-app invocation limiter: the
// runtime's warm container pool is sized from the same effective concurrency
// (template concurrency clipped to MAX_CONCURRENT_INVOCATIONS), so the semaphore always
// admits no more concurrent Execute calls than the pool has containers, and the
// pool never blocks in the runner path. The global semaphore is the broader cap
// shared across apps.
type semaphore struct {
	slots chan struct{}
	// capacity is the limit the channel was created with. It is immutable and
	// lets concurrencySems detect a reconciled concurrency change by comparing
	// the desired value against the installed semaphore, so the map entry is
	// replaced only on a real change (never resized per call).
	capacity int
}

func newSemaphore(n int) *semaphore {
	return &semaphore{slots: make(chan struct{}, n), capacity: n}
}

// acquire acquires one slot, blocking up to wait until a slot frees, ctx is
// done, or wait elapses. On success it returns (true, waited false/true) and the
// caller MUST release (via release) exactly once. On timeout/cancel it returns
// (false, ...) and no slot is held. waited reports whether the call had to
// block at all (a slot was not immediately available): it feeds the
// concurrency_waits_total counter.
func (s *semaphore) acquire(ctx context.Context, wait time.Duration) (got bool, waited bool) {
	select {
	case s.slots <- struct{}{}:
		return true, false
	default:
		// Not immediately free: fall through to the blocking wait.
	}
	waited = true
	select {
	case s.slots <- struct{}{}:
		return true, true
	case <-time.After(wait):
		return false, true
	case <-ctx.Done():
		return false, true
	}
}

func (s *semaphore) release() {
	<-s.slots
}

// tryAcquire takes one slot without blocking. It reports whether a slot was
// available immediately; on false no slot is held.
func (s *semaphore) tryAcquire() bool {
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// concurrencySems returns the global and per-app semaphores for the given
// app. The app's semaphore is created on demand and RESIZED in place
// (by replacing the map entry with a freshly sized semaphore) whenever the
// app's resolved concurrency differs from the installed one. Replacement
// rather than channel mutation is deliberate: an in-flight acquisition holds
// the OLD pointer and releases to it, so shrinking can never block a release on
// a full new channel nor lose a slot, and no held slot is ever stranded. The
// global semaphore is non-nil on the runner (normalized on construction).
//
// The resized-to concurrency is resolved from the CURRENT registry entry, not
// only the caller's snapshot value (see currentConcurrency): an in-flight Handle
// holding an older snapshot cannot resize the semaphore backwards after a newer
// snapshot already applied a larger bound. The resolved value is additionally
// clipped to the worker-global MAX_CONCURRENT_INVOCATIONS (see effectiveConcurrency), so a
// app asking for more than the global cap never gets a per-app
// semaphore larger than the global one — and the runtime's warm-pool bound,
// also clipped to the cap, agrees with it.
func (r *Runner) concurrencySems(fnName string, fnConcurrency int) (global *semaphore, fn *semaphore) {
	r.slotsMu.Lock()
	fnConcurrency = r.effectiveConcurrency(fnName, fnConcurrency)
	r.fnSemsMu.Lock()
	global, fn, changed := r.concurrencySemsLocked(fnName, fnConcurrency)
	r.fnSemsMu.Unlock()
	if changed {
		r.signalSlotsLocked()
	}
	r.slotsMu.Unlock()
	return global, fn
}

// concurrencySemsLocked is concurrencySems with an already-resolved effective
// concurrency, under r.fnSemsMu. changed reports whether the app's installed
// semaphore was newly created or replaced, so the caller can wake capacity
// waiters.
func (r *Runner) concurrencySemsLocked(fnName string, fnConcurrency int) (global *semaphore, fn *semaphore, changed bool) {
	// Global semaphore: normalized on construction / SetMaxConcurrentInvocations; it is
	// always non-nil in practice. Guard nil defensively (a zero-valued Runner
	// in tests would read nil).
	global = r.globalSem.Load()
	if global == nil {
		global = newSemaphore(DefaultMaxConcurrentInvocations)
	}
	if s, ok := r.fnSems[fnName]; ok {
		if s.capacity == fnConcurrency {
			return global, s, false
		}
		// Resolved concurrency changed: install a freshly sized semaphore so new
		// acquisitions use the new bound. In-flight holds keep the old pointer
		// and release to it (see the semaphore doc).
		s = newSemaphore(fnConcurrency)
		r.fnSems[fnName] = s
		return global, s, true
	}
	s := newSemaphore(fnConcurrency)
	r.fnSems[fnName] = s
	return global, s, true
}

// slotWakeLocked returns the current capacity-change wake token, creating a
// fresh open channel when no waiter has captured one. It must be called with
// r.slotsMu held. Signals coalesce: until a new token is captured, repeated
// capacity changes collapse into one closed channel. Every capture advances
// slotWakeCaptures so a transient admission rollback can tell whether an
// observer may have seen its short-lived slot hold.
func (r *Runner) slotWakeLocked() SlotWakeToken {
	if r.slotChange == nil {
		r.slotChange = make(chan struct{})
	}
	r.slotWakeCaptures++
	return SlotWakeToken(r.slotChange)
}

// signalSlotsLocked wakes every slot waiter and coalesces further changes until
// a new token is captured. It must be called with r.slotsMu held.
func (r *Runner) signalSlotsLocked() {
	if r.slotChange == nil {
		return
	}
	close(r.slotChange)
	r.slotChange = nil
}

// signalSlots wakes every slot waiter after a capacity change (release,
// resize, or app removal). It takes only r.slotsMu, which is a leaf lock.
func (r *Runner) signalSlots() {
	r.slotsMu.Lock()
	r.signalSlotsLocked()
	r.slotsMu.Unlock()
}

// SlotWakeToken is a coalesced capacity-change notification captured before a
// slot state check. A waiter selects on it (or calls Wait); it closes on the
// next release, semaphore resize, or app removal. Tokens carry no cleanup
// obligation, so cancellation or shutdown simply stops waiting.
type SlotWakeToken <-chan struct{}

// Wait blocks until the token signals a capacity change or ctx is done.
func (t SlotWakeToken) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-t:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done exposes the underlying channel for callers that select across multiple
// wake sources.
func (t SlotWakeToken) Done() <-chan struct{} { return t }

// SlotWakeToken returns a fresh capacity-change token. Capture it before
// checking capacity, then wait on it only when the check found no capacity.
func (r *Runner) SlotWakeToken() SlotWakeToken {
	r.slotsMu.Lock()
	token := r.slotWakeLocked()
	r.slotsMu.Unlock()
	return token
}

// SlotReservation holds one per-app and one global invocation slot. Release is
// idempotent and always returns the slots to the exact semaphore instances
// acquired, even if a later resize replaced the maps.
type SlotReservation struct {
	runner *Runner
	global *semaphore
	fn     *semaphore
	// wakeCapturesAtAcquire snapshots the token-capture counter when this
	// reservation was taken, so Rollback can detect an observer that captured a
	// wake token while the transient hold was visible.
	wakeCapturesAtAcquire uint64
	once                  sync.Once
}

// Release returns the reserved slots and publishes the updated in-flight
// gauge. It is safe to call more than once.
func (s *SlotReservation) Release() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		s.release(true)
	})
}

// Rollback returns slots acquired for an admission attempt that never
// dispatched. It returns the capacity and updates the in-flight gauge, but
// publishes a capacity-change wake only if another caller captured a wake token
// while the transient hold was visible. An unchanged hold therefore does not
// close peer waiters' tokens (which would make a runtime-refused admission and a
// slot-waiting peer re-wake each other indefinitely), while a concurrent
// observer still observes the restored capacity. Blocking semaphore waiters
// wake from the channel release itself.
func (s *SlotReservation) Rollback() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		s.release(false)
	})
}

func (s *SlotReservation) release(signal bool) {
	s.runner.slotsMu.Lock()
	s.global.release()
	s.fn.release()
	s.runner.recordSlotReleased()
	if signal || s.runner.slotWakeCaptures != s.wakeCapturesAtAcquire {
		s.runner.signalSlotsLocked()
	}
	s.runner.slotsMu.Unlock()
}

// SlotTryOutcome classifies a nonblocking slot reservation attempt.
type SlotTryOutcome uint8

const (
	// SlotAcquired means both slots were reserved.
	SlotAcquired SlotTryOutcome = iota
	// SlotAppSaturated means the app's semaphore had no free slot.
	SlotAppSaturated
	// SlotGlobalSaturated means the app slot was available but the global
	// semaphore was full; the app slot was rolled back before returning.
	SlotGlobalSaturated
)

// SlotTryResult is the result of Runner.TryReserveSlots. On success
// Reservation is non-nil and Wake is nil. On saturation Reservation is nil and
// Wake is a token captured before the state check; waiting on Wake cannot miss
// a concurrent release.
type SlotTryResult struct {
	Reservation *SlotReservation
	Outcome     SlotTryOutcome
	Wake        SlotWakeToken
}

// TryReserveSlots attempts to reserve the per-app and global slots without
// blocking. It checks the app semaphore first and the global semaphore second;
// if the global slot is unavailable the app slot is rolled back. A successful
// reservation shares the in-flight accounting and release path with the
// blocking reserveSlots path. It must be used before a claim for the same
// reason reserveSlots is.
func (r *Runner) TryReserveSlots(fnName string, fnConcurrency int) SlotTryResult {
	r.slotsMu.Lock()
	fnConcurrency = r.effectiveConcurrency(fnName, fnConcurrency)
	r.fnSemsMu.Lock()
	global, fn, changed := r.concurrencySemsLocked(fnName, fnConcurrency)
	r.fnSemsMu.Unlock()
	if changed {
		r.signalSlotsLocked()
	}
	wake := r.slotWakeLocked()
	if !fn.tryAcquire() {
		r.slotsMu.Unlock()
		return SlotTryResult{Outcome: SlotAppSaturated, Wake: wake}
	}
	if !global.tryAcquire() {
		// The transient app hold was never visible before this critical section
		// held r.slotsMu, so rolling it back leaves the net capacity unchanged;
		// do not signal and self-trigger a retry.
		fn.release()
		r.slotsMu.Unlock()
		return SlotTryResult{Outcome: SlotGlobalSaturated, Wake: wake}
	}
	r.recordSlotAcquired()
	reservation := &SlotReservation{
		runner: r, global: global, fn: fn,
		wakeCapturesAtAcquire: r.slotWakeCaptures,
	}
	r.slotsMu.Unlock()
	return SlotTryResult{Reservation: reservation, Outcome: SlotAcquired}
}

func (r *Runner) recordSlotAcquired() {
	r.inFlight.Add(1)
	r.metrics.SetGauge(metrics.MetricInFlightInvocations, float64(r.inFlight.Load()))
}

func (r *Runner) recordSlotReleased() {
	r.inFlight.Add(-1)
	r.metrics.SetGauge(metrics.MetricInFlightInvocations, float64(r.inFlight.Load()))
}

// currentConcurrency returns fnName's current resolved per-app concurrency
// from the registry, falling back to fallback when the app is absent or has
// no parsed template. It makes a semaphore resize authoritative to the latest
// published template rather than a caller's possibly-stale registry snapshot.
func (r *Runner) currentConcurrency(fnName string, fallback int) int {
	if r.reg == nil {
		return fallback
	}
	if pf := r.reg.GetByName(fnName); pf != nil && pf.fn.Template != nil {
		return pf.fn.Template.Concurrency
	}
	return fallback
}

// effectiveConcurrency returns the per-app semaphore capacity for fnName:
// its current resolved template concurrency clipped to the worker-global
// MAX_CONCURRENT_INVOCATIONS. Clipping matters when the template asks for more than the
// global cap (e.g. concurrency 15 with MAX_CONCURRENT_INVOCATIONS=8): the per-app
// semaphore is then sized to the cap, matching the runtime's effective warm-pool
// bound, so the pool and the semaphore never disagree. A zero/negative template
// value falls back to app.DefaultConcurrency; a zero maxConcurrentInvocations (a
// zero-valued Runner in tests) falls back to DefaultMaxConcurrentInvocations, never
// "uncapped". The global value is read fresh, so a SetMaxConcurrentInvocations call is
// reflected on the next acquisition (which resizes the app's semaphore).
func (r *Runner) effectiveConcurrency(fnName string, fallback int) int {
	n := r.currentConcurrency(fnName, fallback)
	if n < 1 {
		n = app.DefaultConcurrency
	}
	limit := int(r.maxConcurrentInvocations.Load())
	if limit < 1 {
		limit = DefaultMaxConcurrentInvocations
	}
	if n > limit {
		return limit
	}
	return n
}

// RemoveAppSemaphore drops an app's per-app semaphore. It is
// called when the app is removed from the registry, so a later recreation
// of the same name starts from a fresh semaphore rather than inheriting a stale
// bound (and so a removed app's map entry does not linger). In-flight
// acquisitions still release to the pointer they captured. The constructor
// guarantees a non-nil Runner.
func (r *Runner) RemoveAppSemaphore(fnName string) {
	r.slotsMu.Lock()
	r.fnSemsMu.Lock()
	delete(r.fnSems, fnName)
	r.fnSemsMu.Unlock()
	r.signalSlotsLocked()
	r.slotsMu.Unlock()
}

// reserveSlots acquires both the per-app and global slots for one invocation,
// counting a concurrency_waits_total whenever either slot was not immediately
// free (the acquisition had to block). It returns a release func on success
// (call it after the invocation, releasing both slots and the in-flight gauge)
// and whether the acquisition had to block at all (for a debug log); on timeout
// it returns (nil, ...) and does NOT hold any slot. It must be called BEFORE
// TryStart so a blocked invocation is never counted as an attempt and does not
// persist state.
//
// The per-app slot is acquired FIRST so a worker waiting for its app's capacity
// never holds a global slot. With concurrent event dispatch and high fan-out for
// one app, that wait would otherwise occupy every global slot and starve
// unrelated apps' work.
func (r *Runner) reserveSlots(ctx context.Context, fnName string, fnConcurrency int) (release func(), waited bool) {
	global, fn := r.concurrencySems(fnName, fnConcurrency)

	// Acquire the per-app slot first. A blocked acquire counts a wait, whether
	// it eventually succeeds or not. On timeout no global slot was taken.
	got, w := fn.acquire(ctx, r.slotWait)
	if w {
		r.metrics.Inc(metrics.MetricConcurrencyWaits)
	}
	waited = w
	if !got {
		return nil, waited
	}

	// Then the global slot. A blocked acquire also counts a wait. If the global
	// slot never frees, release the per-app slot so the app's capacity is not
	// stranded while this caller returns empty-handed.
	got, w = global.acquire(ctx, r.slotWait)
	if w {
		r.metrics.Inc(metrics.MetricConcurrencyWaits)
	}
	waited = waited || w
	if !got {
		r.slotsMu.Lock()
		fn.release()
		r.signalSlotsLocked()
		r.slotsMu.Unlock()
		return nil, waited
	}

	// Both slots held and the invocation is about to execute: publish the
	// in-flight gauge for it.
	reservation := &SlotReservation{runner: r, global: global, fn: fn}
	r.slotsMu.Lock()
	r.recordSlotAcquired()
	reservation.wakeCapturesAtAcquire = r.slotWakeCaptures
	r.slotsMu.Unlock()
	return reservation.Release, waited
}
