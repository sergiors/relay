package runtime

import (
	"context"
	"errors"
	"time"

	"relay/internal/observability/metrics"
)

// acquireReservedVersion is the reserved counterpart of acquireVersion. The
// execution already owns the app-pool capacity and/or global warm capacity
// represented by its ExecutionReservation, so it never waits for pool capacity
// and never re-acquires the warm capacity the reservation covers. It still
// participates in the Manager's normal operation admission, and a forward
// version transition or replacement teardown happens here (post-claim), never
// during reservation.
func (cc *containerCache) acquireReservedVersion(
	ctx context.Context,
	reservation *ExecutionReservation,
	fnName, image, config string,
	start func() (reusableContainer, error),
) (*containerLease, error) {
	// A legacy pre-admitted warm permit is independent of the reservation's
	// own counted capacity; release it so a caller carrying both cannot strand
	// a counted slot.
	legacy := WarmPermitFrom(ctx)
	taken, err := reservation.takeExecutionReservation(cc, fnName, image, config)
	if err != nil {
		legacy.Release()
		return nil, err
	}

	if cc.ops != nil {
		opCtx, release, err := cc.ops.begin(ctx)
		if err != nil {
			taken.cleanup()
			legacy.Release()
			if errors.Is(err, ErrManagerShuttingDown) {
				return nil, errPoolClosed
			}
			return nil, err
		}
		defer release()
		ctx = opCtx
	}
	defer legacy.Release()
	defer taken.cleanup()

	acquiredAt := time.Now()
	switch taken.outcome {
	case ExecutionReservedReuse:
		return cc.acquireReservedReuse(taken, image, config, acquiredAt)
	case ExecutionReservedCreate:
		return cc.acquireReservedFreshContainer(
			ctx, taken, image, config, start, acquiredAt)
	case ExecutionReservedReplace:
		return cc.acquireReservedReplace(
			ctx, taken, image, config, start, acquiredAt)
	default:
		return nil, ErrExecutionReservationInvalidated
	}
}

// acquireReservedReuse leases the exact compatible idle container reserved for
// reuse. The reservation's candidate permit is consumed as the lease; no
// capacity or warm slot is acquired again.
func (cc *containerCache) acquireReservedReuse(
	taken *takenReservation, image, config string, acquiredAt time.Time,
) (*containerLease, error) {
	p := taken.pool
	p.mu.Lock()
	if p.closed || p.removing {
		p.mu.Unlock()
		return nil, errPoolClosed
	}
	if p.versionRetired(image, config) {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	if taken.permit == nil {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	pc := p.takeReservedCandidateLocked(taken.permit, image, config)
	if pc == nil {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	p.publishPoolGaugesLocked()
	p.recordAcquireLocked(metrics.RuntimeOutcomeWarm, time.Since(acquiredAt))
	p.mu.Unlock()
	// takeReservedCandidateLocked consumed the candidate into the lease.
	taken.permit = nil
	return &containerLease{pool: p, pc: pc}, nil
}

// acquireReservedReplace converts a reversibly reserved replacement candidate
// into a counted warm slot post-claim and then creates the fresh container.
func (cc *containerCache) acquireReservedReplace(
	ctx context.Context,
	taken *takenReservation,
	image, config string,
	start func() (reusableContainer, error),
	acquiredAt time.Time,
) (*containerLease, error) {
	p := taken.pool
	if taken.permit == nil {
		return nil, ErrExecutionReservationInvalidated
	}

	// A reserved target creating slot means capacity is already accounted for;
	// the candidate only has to supply the counted warm slot. Its physical
	// eviction happens here, after the claim.
	if taken.ownsCreating {
		p.mu.Lock()
		if p.closed || p.removing {
			p.mu.Unlock()
			return nil, errPoolClosed
		}
		if p.versionRetired(image, config) {
			p.mu.Unlock()
			return nil, ErrExecutionReservationInvalidated
		}
		p.mu.Unlock()
		if err := taken.permit.ensureReplacementSlot(ctx); err != nil {
			return nil, err
		}
		return cc.acquireReservedFreshContainer(
			ctx, taken, image, config, start, acquiredAt)
	}

	// Replacement at app capacity: the target-pool candidate itself supplies
	// both the app capacity slot and the counted warm slot. Remove it and claim
	// its capacity atomically under the pool lock so no concurrent acquire can
	// take the freed slot before this reservation does.
	p.mu.Lock()
	if p.closed || p.removing {
		p.mu.Unlock()
		return nil, errPoolClosed
	}
	if p.versionRetired(image, config) {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	permit := taken.permit
	permit.mu.Lock()
	pc := permit.candidate
	valid := pc != nil && !permit.released && !permit.consumed &&
		!permit.candidateFailed && pc.reservedBy == permit &&
		!pc.retired && !pc.c.dead() && pc.warm != nil
	permit.mu.Unlock()
	if !valid || !p.idleContainsLocked(pc) {
		p.mu.Unlock()
		held, failed := permit.candidateResolution()
		if failed {
			return nil, errWarmCandidateLost
		}
		if !held {
			return nil, ErrExecutionReservationInvalidated
		}
		// A concurrent lifecycle path already removed the candidate and
		// transferred its counted slot. Its app capacity was freed then, but
		// only claim it if capacity is still available (never wait).
		return cc.claimFreedReservedCapacity(
			ctx, taken, image, config, start, acquiredAt)
	}
	if !p.removeIdleLocked(pc) {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	pc.retired = true
	pc.retireReason = reasonWarmEviction
	p.creating++
	taken.ownsCreating = true
	p.publishPoolGaugesLocked()
	p.mu.Unlock()

	p.discardContainerContext(ctx, pc, reasonWarmEviction)
	held, failed := permit.candidateResolution()
	if !held {
		if failed {
			return nil, errWarmCandidateLost
		}
		return nil, ErrExecutionReservationInvalidated
	}
	return cc.acquireReservedFreshContainer(
		ctx, taken, image, config, start, acquiredAt)
}

// claimFreedReservedCapacity claims a target-pool creating slot after a
// previously reserved replacement candidate was already removed externally.
// It never waits: if another acquire already consumed the freed capacity the
// reservation is invalidated.
func (cc *containerCache) claimFreedReservedCapacity(
	ctx context.Context,
	taken *takenReservation,
	image, config string,
	start func() (reusableContainer, error),
	acquiredAt time.Time,
) (*containerLease, error) {
	p := taken.pool
	p.mu.Lock()
	if p.closed || p.removing {
		p.mu.Unlock()
		return nil, errPoolClosed
	}
	if p.versionRetired(image, config) {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	if p.usedLocked() >= p.max {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	p.creating++
	taken.ownsCreating = true
	p.publishPoolGaugesLocked()
	p.mu.Unlock()
	return cc.acquireReservedFreshContainer(
		ctx, taken, image, config, start, acquiredAt)
}

// acquireReservedFreshContainer creates a fresh container using the reservation's
// already-owned app-pool creating slot and counted warm permit. It performs any
// forward generation transition post-claim, reaps superseded idle containers,
// and starts the container without waiting for pool capacity.
func (cc *containerCache) acquireReservedFreshContainer(
	ctx context.Context,
	taken *takenReservation,
	image, config string,
	start func() (reusableContainer, error),
	acquiredAt time.Time,
) (*containerLease, error) {
	p := taken.pool
	if taken.permit != nil && !taken.permit.hasCountedSlot() {
		return nil, ErrExecutionReservationInvalidated
	}
	if taken.permit == nil {
		// Reservations made while the warm budget is unbounded carry no
		// counted permit. A bounded cache always reserves one up front, so a
		// missing permit there means the reservation was invalidated; never
		// acquire or evict capacity after admission.
		cc.warmMu.Lock()
		bounded := cc.maxWarm > 0
		cc.warmMu.Unlock()
		if bounded {
			return nil, ErrExecutionReservationInvalidated
		}
	}

	p.mu.Lock()
	if p.closed || p.removing {
		p.mu.Unlock()
		return nil, errPoolClosed
	}
	if p.versionRetired(image, config) {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	reaped := p.prepareActiveGenerationLocked(image, config)
	if !taken.ownsCreating {
		// A reclaim reservation frees its app-pool capacity by retiring the
		// reserved idle container during the transition above. Claim one of
		// the freed slots atomically with that transition so no concurrent
		// acquire can take it before this execution creates its container.
		if p.usedLocked() >= p.max {
			p.mu.Unlock()
			if len(reaped) > 0 {
				p.discardReaped(context.Background(), reaped)
			}
			return nil, ErrExecutionReservationInvalidated
		}
		p.creating++
		taken.ownsCreating = true
		p.publishPoolGaugesLocked()
	}
	p.mu.Unlock()

	if len(reaped) > 0 {
		p.discardReaped(context.Background(), reaped)
	}
	if taken.reclaimPermit != nil {
		taken.reclaimPermit.Release()
		taken.reclaimPermit = nil
	}

	// Revalidate after teardown: the pool may have closed or transitioned
	// while superseded containers were being removed.
	p.mu.Lock()
	if p.closed || p.removing {
		p.mu.Unlock()
		return nil, errPoolClosed
	}
	if p.versionRetired(image, config) {
		p.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	p.mu.Unlock()

	permit := taken.permit
	c, err := start()
	if err != nil {
		taken.rollbackCreating()
		return nil, err
	}

	p.mu.Lock()
	taken.ownsCreating = false
	if p.closed || p.removing {
		removing := p.removing
		p.creating--
		p.publishPoolGaugesLocked()
		p.signalLocked()
		p.mu.Unlock()
		p.discardContainer(
			&pooledContainer{c: c, image: image, config: config},
			poolDiscardReason(removing))
		if removing {
			p.cache.maybeDeletePool(p.name, p)
		}
		return nil, errPoolClosed
	}
	p.creating--
	if p.active == nil || !p.active.matches(image, config) ||
		p.versionRetired(image, config) {
		pc := &pooledContainer{
			c:            c,
			image:        image,
			config:       config,
			retired:      true,
			retireReason: p.retiredReasonLocked(image, config),
		}
		p.transient[pc] = struct{}{}
		p.publishPoolGaugesLocked()
		p.recordAcquireLocked(metrics.RuntimeOutcomeCold, time.Since(acquiredAt))
		p.mu.Unlock()
		// A throwaway is outside the global warm bound; free the counted
		// permit now rather than attaching it to a non-pooled container.
		if taken.permit != nil {
			taken.permit.Release()
			taken.permit = nil
		}
		return &containerLease{pool: p, pc: pc}, nil
	}
	pc := &pooledContainer{
		c:      c,
		image:  image,
		config: config,
		gen:    p.active,
	}
	if permit != nil {
		pc.warm = permit
		permit.consume()
		taken.permit = nil
	}
	p.active.busy[pc] = struct{}{}
	p.publishPoolGaugesLocked()
	p.recordAcquireLocked(metrics.RuntimeOutcomeCold, time.Since(acquiredAt))
	p.mu.Unlock()
	return &containerLease{pool: p, pc: pc}, nil
}
