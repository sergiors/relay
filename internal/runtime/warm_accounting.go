package runtime

import (
	"context"
	"slices"

	"relay/internal/observability/metrics"
)

// releaseWarmSlotWithAttachment releases one counted slot and, when the permit
// had not yet attached it to a container, retires that attachment accounting
// atomically with the slot so donor selection never observes a full budget
// with no attaching work.
func (cc *containerCache) releaseWarmSlotWithAttachment(unattached bool) {
	if cc == nil {
		return
	}
	cc.warmMu.Lock()
	if cc.warmCount > 0 {
		cc.warmCount--
	}
	if unattached {
		cc.warmAttaching.Add(-1)
	}
	cc.publishWarmGaugesLocked()
	cc.signalWarmLocked()
	cc.warmMu.Unlock()
}

// signalWarmLocked wakes every warm-budget waiter. It must be called with
// cc.warmMu held. A closed cache has no waiters left to wake.
func (cc *containerCache) signalWarmLocked() {
	if cc.warmClosed || cc.warmNotify == nil {
		return
	}
	close(cc.warmNotify)
	cc.warmNotify = make(chan struct{})
}

// donorReservationDeferred reports whether donor displacement must wait rather
// than evict now: capacity below the bound just became available, or a counted
// slot is still unattached and its resolution can cover the requester without
// displacing another app. Demand-registered requesters always wait for an
// in-flight slot; direct callers only defer for protected donors.
func (cc *containerCache) donorReservationDeferred(
	ctx context.Context, protected bool,
) bool {
	if cc == nil {
		return false
	}
	cc.warmMu.Lock()
	cc.lazyInitWarmLocked()
	belowBound := cc.maxWarm > 0 && cc.warmCount < cc.maxWarm
	attaching := cc.warmAttaching.Load() > 0
	cc.warmMu.Unlock()
	if belowBound {
		return true
	}
	if !attaching {
		return false
	}
	return protected || WarmDemandRegistrationFrom(ctx) != nil
}

// signalWarm wakes every warm-budget waiter. It is the lock-taking form used by
// paths (a container returning to idle) that may create an eviction opportunity
// for a create-time reservation; it is safe to call without holding any other
// lock.
func (cc *containerCache) signalWarm() {
	if cc == nil {
		return
	}
	cc.warmMu.Lock()
	cc.signalWarmLocked()
	cc.warmMu.Unlock()
}

// closeWarm marks the warm budget closed and wakes every waiter, so a cache
// shutdown unblocks a blocked warm admission immediately (it then returns errPoolClosed).
// It is idempotent and called from closeContext.
func (cc *containerCache) closeWarm() {
	if cc == nil {
		return
	}
	cc.warmMu.Lock()
	if !cc.warmClosed {
		cc.warmClosed = true
		// Close notify directly: signalWarmLocked no-ops once warmClosed is
		// set, so it cannot be used here.
		if cc.warmNotify != nil {
			close(cc.warmNotify)
			cc.warmNotify = make(chan struct{})
		}
	}
	cc.warmMu.Unlock()
}

// publishWarmGaugesLocked publishes the global warm-budget gauges (capacity and
// current usage). It must be called with cc.warmMu held. An unbounded cache
// (maxWarm <= 0) publishes nothing so a directly constructed cache stays
// invisible, matching the per-app metrics' nil-registry no-op discipline.
func (cc *containerCache) publishWarmGaugesLocked() {
	if cc.metrics == nil || cc.maxWarm <= 0 {
		return
	}
	cc.metrics.SetGauge(metrics.MetricRuntimeWarmCapacity, float64(cc.maxWarm))
	cc.metrics.SetGauge(metrics.MetricRuntimeWarmContainers, float64(cc.warmCount))
}

// publishWarmCapacity publishes the capacity gauge once at construction/setup.
// It is a convenience for NewManager, which sets maxWarm after newContainerCache.
func (cc *containerCache) publishWarmCapacity() {
	if cc == nil {
		return
	}
	cc.warmMu.Lock()
	cc.lazyInitWarmLocked()
	cc.publishWarmGaugesLocked()
	cc.warmMu.Unlock()
}

// ensureWarmSlot reserves a COUNTED global warm slot for a container about to be
// created, evicting the globally oldest idle container when the budget is full.
// It is the create-time enforcement used when a permit was absent (direct
// Manager.Execute callers that did not pre-admit) or non-counting legacy state.
//
// It is deliberately NON-BLOCKING on the saturation path: when the budget is
// full and no idle container can be evicted, it returns
// ErrWarmBudgetSaturated rather than waiting. Pre-admitted admissions do not use
// this path: their candidate reservation is converted or replaced through
// ensureReplacementSlot, and they never report ErrWarmBudgetSaturated after
// admission. A failed eviction never counts capacity as released, so the bound
// is never exceeded.
func (cc *containerCache) ensureWarmSlot(ctx context.Context) (*WarmPermit, error) {
	if cc == nil {
		return nil, nil
	}
	cc.warmMu.Lock()
	cc.lazyInitWarmLocked()
	if cc.warmClosed {
		cc.warmMu.Unlock()
		return nil, errPoolClosed
	}
	if cc.maxWarm <= 0 {
		cc.warmMu.Unlock()
		return nil, nil
	}
	if cc.warmCount < cc.maxWarm {
		cc.warmCount++
		cc.publishWarmGaugesLocked()
		permit := newCountedWarmPermit(cc)
		cc.warmMu.Unlock()
		return permit, nil
	}
	cc.warmMu.Unlock()

	// At the bound: try one synchronous oldest-idle eviction to free a slot.
	if cc.evictOldestIdle(ctx) {
		cc.warmMu.Lock()
		cc.lazyInitWarmLocked()
		if cc.warmClosed {
			cc.warmMu.Unlock()
			return nil, errPoolClosed
		}
		if cc.maxWarm > 0 && cc.warmCount < cc.maxWarm {
			cc.warmCount++
			cc.publishWarmGaugesLocked()
			permit := newCountedWarmPermit(cc)
			cc.warmMu.Unlock()
			return permit, nil
		}
		cc.warmMu.Unlock()
		// The evicted slot was grabbed by a concurrent waiter: no capacity for
		// this create right now.
		return nil, ErrWarmBudgetSaturated
	}
	// Every warm container is busy (or the idle candidate was taken/reserved):
	// no capacity can be released without killing a busy container or stealing a
	// reserved candidate, so report saturation and let the caller leave the
	// delivery pending.
	return nil, ErrWarmBudgetSaturated
}

// evictOldestIdle selects the globally oldest healthy IDLE execution container
// across every pool (active plus draining generations) and evicts it with
// reasonWarmEviction. It reports whether a slot was actually freed: a false
// return means no idle container existed, the candidate was taken concurrently,
// or its teardown could not confirm physical removal, so no capacity is counted
// as freed. Only idle containers are considered — a busy container is never
// evicted, and a reserved candidate is never selected by this opportunistic
// path.
func (cc *containerCache) evictOldestIdle(ctx context.Context) bool {
	chosenPool, chosen := cc.pickIdleCandidate(WarmRequest{})
	if chosen == nil || chosenPool == nil {
		return false
	}
	return chosenPool.evictIdleContainer(ctx, chosen)
}

// evictIdleContainer removes pc from this pool's idle accounting under the pool
// lock (so a concurrent acquire can never lease it) and discards it with
// reasonWarmEviction. It reports whether pc's global warm-budget slot was
// actually freed: a false return means a concurrent acquire leased it (or it was
// already reaped), or the physical teardown failed to confirm removal, so the
// caller must NOT treat the slot as freed. The teardown runs outside the pool
// lock via discardContainerContext, which releases the container's global warm
// slot exactly once — and only on confirmed removal. When pc is an actively
// reserved candidate, its discard resolves the reservation instead: confirmed
// removal transfers the counted slot to the reservation's permit without
// decrementing warmCount, so this method returns false while the replacement
// permit becomes counted.
func (p *appPool) evictIdleContainer(ctx context.Context, pc *pooledContainer) bool {
	p.mu.Lock()
	if p.closed || p.removing {
		p.mu.Unlock()
		return false
	}

	// Reserve the teardown as a normal operation BEFORE removing the idle
	// container, so a shutdown race never leaves it removed-but-unowned (cache
	// teardown owns it instead).
	op, ok := p.cache.reserveDiscard(ctx)
	if !ok {
		p.mu.Unlock()
		return false
	}

	if !p.removeIdleLocked(pc) {
		p.mu.Unlock()
		op.release()
		return false
	}

	pc.retired = true
	pc.retireReason = reasonWarmEviction
	p.publishPoolGaugesLocked()
	p.signalLocked()
	p.mu.Unlock()

	return p.discardReserved(op, pc, reasonWarmEviction)
}

// removeIdleLocked removes pc from the active or draining idle list if present
// and returns whether it was found. It must be called with p.mu held.
func (p *appPool) removeIdleLocked(pc *pooledContainer) bool {
	remove := func(g *generation) bool {
		for i, c := range g.idle {
			if c == pc {
				g.idle = append(g.idle[:i], g.idle[i+1:]...)
				return true
			}
		}
		return false
	}

	if p.active != nil && remove(p.active) {
		return true
	}

	return slices.ContainsFunc(p.draining, remove)
}

// releaseContainerWarmSlot releases the global warm-budget reservation held by
// this container exactly once, on its discard, and reports whether THIS call did
// the release. A container created without a reservation (unbounded cache, or a
// transient throwaway) holds none and returns false. It is guarded by warmOnce so
// the many idempotent discard paths can race safely.
func (pc *pooledContainer) releaseContainerWarmSlot() bool {
	if pc.warm == nil {
		return false
	}

	released := false
	pc.warmOnce.Do(func() {
		pc.warm.releaseSlot()
		released = true
	})

	return released
}
