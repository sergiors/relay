package runtime

import (
	"context"
	"fmt"

	"relay/internal/observability/metrics"
)

// lazyInitWarmLocked ensures the warm-budget notification channel exists. It must
// be called with cc.warmMu held.
func (cc *containerCache) lazyInitWarmLocked() {
	if cc.warmNotify == nil {
		cc.warmNotify = make(chan struct{})
	}
}

// reserveWarmFor returns a permit for one invocation's execution against the
// global warm-container budget. It returns a nil permit (no-op) when no bound is
// configured (maxWarm <= 0), so a directly constructed cache is unbounded
// exactly as before. It returns errPoolClosed once the cache is closed and a
// context error when ctx is done.
//
// While the budget has room it grants a COUNTED permit. At the bound it
// exclusively reserves one concrete healthy idle candidate (preferring a
// compatible app/image candidate; otherwise the globally oldest idle container)
// and returns a CANDIDATE permit. Normal leases, other reservations, and
// eviction cannot take that candidate while reserved. If no idle candidate
// exists, every warm container is busy and the call WAITS for a release or an
// idle container (notify) bounded by ctx; that wait is the backpressure path
// that must not charge a handler attempt.
func (cc *containerCache) reserveWarmFor(
	ctx context.Context, req WarmRequest,
) (*WarmPermit, error) {
	if cc == nil {
		return nil, nil
	}
	waited := false
	for {
		permit, notify, err := cc.tryReserveWarmFor(ctx, req)
		if err != nil {
			return nil, err
		}
		if permit != nil || notify == nil {
			return permit, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("docker run: %w", err)
		}
		if !waited {
			waited = true
			if cc.metrics != nil {
				cc.metrics.Inc(metrics.MetricRuntimeWarmWaits)
			}
		}
		select {
		case <-notify:
		case <-ctx.Done():
			return nil, fmt.Errorf("docker run: %w", ctx.Err())
		}
	}
}

func (cc *containerCache) tryReserveWarmFor(
	ctx context.Context, req WarmRequest,
) (*WarmPermit, <-chan struct{}, error) {
	if cc == nil {
		return nil, nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("docker run: %w", err)
	}
	snapshot := cc.warmAdmissionSnapshot()
	permit, notify, err := cc.tryReserveWarmFromSnapshot(ctx, req, snapshot)
	if permit != nil || err == nil && notify == nil {
		cc.admitWarmDemandPermit(ctx, req)
	}
	return permit, notify, err
}

type warmAdmissionSnapshot struct {
	notify     <-chan struct{}
	belowBound bool
	bounded    bool
	closed     bool
}

func (cc *containerCache) warmAdmissionSnapshot() warmAdmissionSnapshot {
	cc.warmMu.Lock()
	cc.lazyInitWarmLocked()
	snapshot := warmAdmissionSnapshot{
		notify:     cc.warmNotify,
		belowBound: cc.warmCount < cc.maxWarm,
		bounded:    cc.maxWarm > 0,
		closed:     cc.warmClosed,
	}
	cc.warmMu.Unlock()
	return snapshot
}

func (cc *containerCache) tryReserveWarmFromSnapshot(
	ctx context.Context,
	req WarmRequest,
	snapshot warmAdmissionSnapshot,
) (*WarmPermit, <-chan struct{}, error) {
	if snapshot.closed {
		return nil, nil, errPoolClosed
	}
	if !snapshot.bounded {
		return nil, nil, nil
	}
	notify := snapshot.notify
	belowBound := snapshot.belowBound

	if belowBound {
		if permit := cc.reserveCompatibleIdleCandidate(ctx, req); permit != nil {
			if cc.isWarmClosed() {
				permit.Release()
				cc.rollbackWarmDemandPermit(ctx, req)
				return nil, nil, errPoolClosed
			}
			return permit, nil, nil
		}
		// Claim the demand before the counted slot so a concurrent admission
		// for the same app observes that capacity is being reserved instead of
		// stealing a protected donor. The grant is revoked when no slot is
		// available; warmMu and the pool lock are never held together.
		demand, demandGranted, deferred := cc.claimWarmSlotDemand(ctx, req)
		if deferred {
			if err := ctx.Err(); err != nil {
				return nil, nil, fmt.Errorf("docker run: %w", err)
			}
			return nil, notify, nil
		}
		cc.warmMu.Lock()
		if cc.warmClosed {
			cc.warmMu.Unlock()
			if demandGranted && demand.rollbackWarmSlotDemand() {
				cc.signalWarm()
			}
			return nil, nil, errPoolClosed
		}
		if cc.maxWarm <= 0 {
			cc.warmMu.Unlock()
			if demandGranted && demand.rollbackWarmSlotDemand() {
				cc.signalWarm()
			}
			return nil, nil, nil
		}
		if cc.warmCount < cc.maxWarm {
			cc.warmCount++
			cc.publishWarmGaugesLocked()
			permit := newCountedWarmPermit(cc)
			cc.warmMu.Unlock()
			if demandGranted {
				cc.signalWarm()
			}
			return permit, nil, nil
		}
		cc.warmMu.Unlock()
		if demandGranted && demand.rollbackWarmSlotDemand() {
			cc.signalWarm()
		}
	}

	if permit := cc.reserveIdleCandidate(ctx, req); permit != nil {
		if cc.isWarmClosed() {
			permit.Release()
			cc.rollbackWarmDemandPermit(ctx, req)
			return nil, nil, errPoolClosed
		}
		return permit, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("docker run: %w", err)
	}
	return nil, notify, nil
}

// claimWarmSlotDemand decides whether a below-bound counted admission may
// consume a free slot and atomically moves the requester's own demand from
// pending to granted. A requester that already owns suitable capacity is
// expanding: expansion waits (deferred) while another app has pending demand
// without capacity, so free slots first cover useful application coverage.
// Concurrent first requests for one app serialize on that pool's capacity
// grant, so only one establishes coverage and its siblings are treated as
// expansion.
func (cc *containerCache) claimWarmSlotDemand(
	ctx context.Context, req WarmRequest,
) (demand *appWarmDemandRegistration, granted, deferred bool) {
	demand = cc.warmDemandForRequest(ctx, req)
	p := cc.requesterPool(req)
	if p == nil {
		if demand == nil {
			return nil, false, false
		}
		return demand, demand.grantWarmSlotDemand(), false
	}
	for {
		p.mu.Lock()
		if !p.hasSuitableExecutionCapacityLocked(req) {
			granted := demand.admitWarmPermitLocked()
			p.mu.Unlock()
			return demand, granted, false
		}
		p.mu.Unlock()
		if cc.hasUncoveredAppDemand(req.App) {
			return demand, false, true
		}
		p.mu.Lock()
		if p.closed || p.removing || !p.hasSuitableExecutionCapacityLocked(req) {
			granted := demand.admitWarmPermitLocked()
			p.mu.Unlock()
			return demand, granted, false
		}
		granted := demand.admitWarmPermitLocked()
		p.mu.Unlock()
		return demand, granted, false
	}
}

func (cc *containerCache) rollbackWarmDemandPermit(ctx context.Context, req WarmRequest) {
	if demand := cc.warmDemandForRequest(ctx, req); demand != nil &&
		demand.rollbackWarmSlotDemand() {
		cc.signalWarm()
	}
}

func (cc *containerCache) isWarmClosed() bool {
	cc.warmMu.Lock()
	defer cc.warmMu.Unlock()
	return cc.warmClosed
}
