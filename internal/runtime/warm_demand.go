package runtime

import (
	"context"
	"slices"
)

// admitWarmDemandPermit hands the admitted request to its demand registration.
// A registration that belongs to a different app pool is left untouched: its
// pending or granted demand protects that app, not this request.
func (cc *containerCache) admitWarmDemandPermit(
	ctx context.Context, req WarmRequest,
) {
	switch demand := WarmDemandRegistrationFrom(ctx).(type) {
	case *appWarmDemandRegistration:
		if demand.warmDemandPool() == cc.requesterPool(req) {
			demand.AdmitWarmPermit()
		}
	case interface{ AdmitWarmPermit() }:
		demand.AdmitWarmPermit()
	}
}

// warmDemandForRequest returns the ctx registration only when it belongs to
// the request's own app pool.
func (cc *containerCache) warmDemandForRequest(
	ctx context.Context, req WarmRequest,
) *appWarmDemandRegistration {
	demand, _ := WarmDemandRegistrationFrom(ctx).(*appWarmDemandRegistration)
	if demand.warmDemandPool() != cc.requesterPool(req) {
		return nil
	}
	return demand
}

func (d *appWarmDemandRegistration) warmDemandPool() *appPool {
	if d == nil {
		return nil
	}
	return d.pool
}

type appWarmDemandRegistration struct {
	pool       *appPool
	pending    bool
	granted    bool
	released   bool
	turnQueued bool
	turnInUse  bool
}

type noopWarmDemandRegistration struct{}

func (noopWarmDemandRegistration) Admit()   {}
func (noopWarmDemandRegistration) Release() {}

func (d *appWarmDemandRegistration) Admit() {
	if d == nil || d.pool == nil {
		return
	}
	p := d.pool
	p.mu.Lock()
	changed := false
	if !d.released {
		if d.granted {
			d.granted = false
			if p.grantedDemands > 0 {
				p.grantedDemands--
			}
			changed = true
		} else if d.pending {
			d.pending = false
			if p.pendingDemands > 0 {
				p.pendingDemands--
			}
			changed = true
		}
		if changed {
			p.signalLocked()
		}
	}
	p.mu.Unlock()
	if changed {
		p.cache.signalWarm()
	}
}

func (d *appWarmDemandRegistration) Release() {
	if d == nil || d.pool == nil {
		return
	}
	p := d.pool
	p.mu.Lock()
	if d.released {
		p.mu.Unlock()
		return
	}
	d.released = true
	changed := false
	if d.pending && p.pendingDemands > 0 {
		p.pendingDemands--
		d.pending = false
		changed = true
	}
	if d.granted && p.grantedDemands > 0 {
		p.grantedDemands--
		d.granted = false
		changed = true
	}
	if changed {
		p.signalLocked()
	}
	p.mu.Unlock()
	d.removeWarmTurn(false)
	if changed {
		p.cache.signalWarm()
	}
}

func (d *appWarmDemandRegistration) tryWarmTurn() bool {
	if d == nil || d.pool == nil || d.pool.cache == nil {
		return true
	}
	cc, p := d.pool.cache, d.pool
	cc.warmTurnMu.Lock()
	if !d.turnQueued {
		d.turnQueued = true
		p.turnWaiters++
		if p.turnWaiters == 1 {
			cc.warmTurnQueue = append(cc.warmTurnQueue, p)
		}
	}
	granted := len(cc.warmTurnQueue) > 0 &&
		cc.warmTurnQueue[0] == p &&
		p.turnInUse == nil
	if granted {
		p.turnInUse = d
		d.turnInUse = true
	}
	cc.warmTurnMu.Unlock()
	return granted
}

func (d *appWarmDemandRegistration) finishWarmTurn(admitted bool) {
	if d == nil || d.pool == nil || d.pool.cache == nil {
		return
	}
	d.removeWarmTurn(admitted)
}

func (d *appWarmDemandRegistration) releaseWarmTurnAttempt() {
	if d == nil || d.pool == nil || d.pool.cache == nil {
		return
	}
	cc := d.pool.cache
	cc.warmTurnMu.Lock()
	if d.pool.turnInUse == d {
		d.pool.turnInUse = nil
	}
	d.turnInUse = false
	cc.warmTurnMu.Unlock()
}

func (d *appWarmDemandRegistration) removeWarmTurn(admitted bool) {
	if d == nil || d.pool == nil || d.pool.cache == nil {
		return
	}
	cc, p := d.pool.cache, d.pool
	cc.warmTurnMu.Lock()
	if !d.turnQueued {
		d.turnInUse = false
		cc.warmTurnMu.Unlock()
		return
	}

	// Only a registration that actually owned the protected turn may rotate the
	// pool; being queued at the head without owning the turn is not consumption.
	turnOwned := p.turnInUse == d
	wasGlobalHead := len(cc.warmTurnQueue) > 0 && cc.warmTurnQueue[0] == p
	changed := false
	if turnOwned {
		p.turnInUse = nil
	}
	if p.turnWaiters > 0 {
		p.turnWaiters--
	}
	d.turnQueued = false
	d.turnInUse = false

	if turnOwned && wasGlobalHead && admitted && p.turnWaiters > 0 {
		cc.warmTurnQueue = slices.Delete(cc.warmTurnQueue, 0, 1)
		cc.warmTurnQueue = append(cc.warmTurnQueue, p)
		changed = true
	} else if p.turnWaiters == 0 {
		queueIndex := slices.Index(cc.warmTurnQueue, p)
		if queueIndex >= 0 {
			cc.warmTurnQueue = slices.Delete(cc.warmTurnQueue, queueIndex, queueIndex+1)
			changed = true
		}
	} else if turnOwned {
		// The pool keeps its queue position but releases the turn to its other
		// waiters, so they must wake to take it.
		changed = true
	}
	cc.warmTurnMu.Unlock()
	if changed {
		cc.signalWarm()
	}
}

func (d *appWarmDemandRegistration) AdmitWarmPermit() {
	if d == nil || d.pool == nil {
		return
	}
	p := d.pool
	p.mu.Lock()
	changed := d.admitWarmPermitLocked()
	p.mu.Unlock()
	if changed {
		p.cache.signalWarm()
	}
	d.finishWarmTurn(true)
}

func (d *appWarmDemandRegistration) admitWarmPermitLocked() bool {
	if d == nil || d.pool == nil || d.released || !d.pending {
		return false
	}
	p := d.pool
	d.pending = false
	if p.pendingDemands > 0 {
		p.pendingDemands--
	}
	d.granted = true
	p.grantedDemands++
	p.signalLocked()
	return true
}

// grantWarmSlotDemand moves this registration from pending to granted before
// the counted slot is claimed, so a concurrent admission for the same app
// treats the slot as already reserved instead of stealing a protected donor.
func (d *appWarmDemandRegistration) grantWarmSlotDemand() bool {
	if d == nil || d.pool == nil {
		return false
	}
	p := d.pool
	p.mu.Lock()
	granted := d.admitWarmPermitLocked()
	p.mu.Unlock()
	return granted
}

// rollbackWarmSlotDemand restores a pending demand whose counted slot could
// not be claimed. It reports whether pending demand was restored.
func (d *appWarmDemandRegistration) rollbackWarmSlotDemand() bool {
	if d == nil || d.pool == nil {
		return false
	}
	p := d.pool
	p.mu.Lock()
	changed := false
	if !d.released && d.granted {
		d.granted = false
		if p.grantedDemands > 0 {
			p.grantedDemands--
		}
		if !d.pending {
			d.pending = true
			p.pendingDemands++
		}
		p.signalLocked()
		changed = true
	}
	p.mu.Unlock()
	return changed
}

func (cc *containerCache) beginAppDemand(fnName string, concurrency int) WarmDemandRegistration {
	if cc == nil || fnName == "" {
		return noopWarmDemandRegistration{}
	}
	p := cc.poolFor(fnName, concurrency)
	p.mu.Lock()
	if p.closed || p.removing {
		p.mu.Unlock()
		return noopWarmDemandRegistration{}
	}
	p.pendingDemands++
	p.mu.Unlock()
	cc.signalWarm()
	return &appWarmDemandRegistration{pool: p, pending: true}
}
