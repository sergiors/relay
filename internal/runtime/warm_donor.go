package runtime

import (
	"context"
	"slices"
	"sort"
	"time"
)

// reserveCompatibleIdleCandidate exclusively reserves the oldest available
// compatible idle container for req. It never falls back to a cross-app donor;
// below-bound reuse must not take another app's container.
func (cc *containerCache) reserveCompatibleIdleCandidate(
	ctx context.Context, req WarmRequest,
) *WarmPermit {
	if req.App == "" || (ctx != nil && ctx.Err() != nil) {
		return nil
	}
	value, ok := cc.poolIndex.Load(req.App)
	if !ok {
		return nil
	}
	p, _ := value.(*appPool)
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if p.closed || p.removing || p.active == nil {
		p.mu.Unlock()
		return nil
	}
	var oldest *pooledContainer
	for _, pc := range p.active.idle {
		if pc.reservedBy != nil || pc.retired || pc.c.dead() || pc.warm == nil ||
			(req.Image != "" && identityRef(pc.image) != req.Image) {
			continue
		}
		if oldest == nil || pc.idleSince.Before(oldest.idleSince) {
			oldest = pc
		}
	}
	if oldest == nil {
		p.mu.Unlock()
		return nil
	}
	permit := newCandidatePermit(cc, p, oldest)
	oldest.reservedBy = permit
	demandGranted := false
	if demand, ok := WarmDemandRegistrationFrom(ctx).(*appWarmDemandRegistration); ok &&
		demand.warmDemandPool() == p {
		demandGranted = demand.admitWarmPermitLocked()
	}
	p.mu.Unlock()
	if demandGranted {
		cc.signalWarm()
	}
	return permit
}

// reserveIdleCandidate tries the ordered candidate snapshot until one exclusive
// reservation succeeds. Donor selection is optimistic: a candidate can be
// claimed between snapshot and reservation, so one bounded fresh snapshot is
// retried before parking. This finds an alternate eligible donor without
// unbounded synchronous rescanning.
func (cc *containerCache) reserveIdleCandidate(
	ctx context.Context, req WarmRequest,
) *WarmPermit {
	if ctx != nil && ctx.Err() != nil {
		return nil
	}
	if permit := cc.reserveCompatibleIdleCandidate(ctx, req); permit != nil {
		return permit
	}
	for range 2 {
		if permit := cc.reserveIdleCandidates(ctx, req, cc.pickIdleCandidates(req)); permit != nil {
			return permit
		}
		if ctx != nil && ctx.Err() != nil {
			return nil
		}
	}
	if cc.requesterHasSuitableCapacity(req) {
		if turn, ok := WarmDemandRegistrationFrom(ctx).(*appWarmDemandRegistration); ok && turn != nil {
			turn.finishWarmTurn(false)
		}
	}
	return nil
}

func (cc *containerCache) reserveIdleCandidates(
	ctx context.Context, req WarmRequest, candidates []*idleCandidate,
) *WarmPermit {
	for _, candidate := range candidates {
		if ctx != nil && ctx.Err() != nil {
			return nil
		}
		if candidate == nil || candidate.pool == nil || candidate.pc == nil {
			continue
		}
		if permit := candidate.pool.tryReserveDonorCandidate(ctx, candidate, cc, req); permit != nil {
			return permit
		}
	}
	return nil
}

// pickIdleCandidate chooses the oldest eligible donor. Surplus replicas and apps
// without active demand are preferred; an active app's last idle replica is
// protected until no eligible donor exists. A requester that already owns
// suitable capacity waits for its own completion instead of displacing any
// donor.
func (cc *containerCache) pickIdleCandidate(
	req WarmRequest,
) (*appPool, *pooledContainer) {
	candidates := cc.pickIdleCandidates(req)
	if len(candidates) == 0 {
		return nil, nil
	}
	return candidates[0].pool, candidates[0].pc
}

func (cc *containerCache) pickIdleCandidates(req WarmRequest) []*idleCandidate {
	if cc.requesterHasSuitableCapacity(req) {
		return nil
	}
	pools := cc.snapshotPools()
	var eligibleCandidates, protected []*idleCandidate
	for _, p := range pools {
		snap := p.idleCandidateSnapshot()
		if len(snap.idle) == 0 {
			continue
		}
		surplus := len(snap.idle)
		if snap.pendingDemands > 0 {
			surplus -= snap.pendingDemands
		}
		if surplus <= 0 {
			// Every idle replica is needed by pending demand: one protected
			// fallback candidate remains eligible only when no better donor exists.
			fallback := *snap.idle[0]
			fallback.protected = true
			protected = append(protected, &fallback)
			continue
		}
		eligibleCandidates = append(eligibleCandidates, snap.idle[:surplus]...)
	}
	sortIdleCandidates(eligibleCandidates)
	sortIdleCandidates(protected)
	return append(eligibleCandidates, protected...)
}

func (cc *containerCache) requesterPool(req WarmRequest) *appPool {
	if req.App == "" {
		return nil
	}
	value, ok := cc.poolIndex.Load(req.App)
	if !ok {
		return nil
	}
	p, _ := value.(*appPool)
	return p
}

func (cc *containerCache) requesterHasSuitableCapacity(req WarmRequest) bool {
	p := cc.requesterPool(req)
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hasSuitableExecutionCapacityLocked(req)
}

// hasUncoveredAppDemand reports whether another app has pending execution
// demand and no capacity that can serve it. Free warm slots are reserved for
// such apps before an already-covered app expands.
func (cc *containerCache) hasUncoveredAppDemand(except string) bool {
	for _, p := range cc.snapshotPools() {
		if p.name == except {
			continue
		}
		p.mu.Lock()
		uncovered := !p.closed && !p.removing && p.pendingDemands > 0 &&
			!p.hasSuitableExecutionCapacityLocked(WarmRequest{App: p.name})
		p.mu.Unlock()
		if uncovered {
			return true
		}
	}
	return false
}

func sortIdleCandidates(candidates []*idleCandidate) {
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].since.Equal(candidates[j].since) {
			return candidates[i].pool.name < candidates[j].pool.name
		}
		return candidates[i].since.Before(candidates[j].since)
	})
}

// snapshotPools returns a snapshot of the cache's pools without holding cache.mu
// while pool locks are taken.
func (cc *containerCache) snapshotPools() []*appPool {
	cc.mu.Lock()
	cc.lazyInit()
	pools := make([]*appPool, 0, len(cc.pools))
	for _, p := range cc.pools {
		pools = append(pools, p)
	}
	cc.mu.Unlock()
	return pools
}

// clock returns the cache's time seam value (wall clock when unset).
func (cc *containerCache) clock() time.Time {
	if cc != nil && cc.now != nil {
		return cc.now()
	}
	return time.Now()
}

// idleCandidate is one snapshot of an eligible idle container considered by
// admission.
type idleCandidate struct {
	pool      *appPool
	pc        *pooledContainer
	since     time.Time
	protected bool
}

// poolIdleSnapshot is one pool's donor-relevant idle snapshot.
type poolIdleSnapshot struct {
	idle           []*idleCandidate
	idleCount      int
	pendingDemands int
}

// idleCandidateSnapshot returns idle replicas for donor selection and their
// count, skipping reserved, retired, or dead containers and closed/removing pools.
func (p *appPool) idleCandidateSnapshot() poolIdleSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.removing {
		return poolIdleSnapshot{}
	}
	snap := poolIdleSnapshot{pendingDemands: p.pendingDemands}
	consider := func(gens []*generation) {
		for _, g := range gens {
			for _, pc := range g.idle {
				if pc.reservedBy != nil || pc.retired || pc.c.dead() || pc.warm == nil {
					continue
				}
				snap.idleCount++
				cand := &idleCandidate{pool: p, pc: pc, since: pc.idleSince}
				snap.idle = append(snap.idle, cand)
			}
		}
	}
	if p.active != nil {
		consider([]*generation{p.active})
	}
	consider(p.draining)
	sortIdleCandidates(snap.idle)
	return snap
}

func (p *appPool) tryReserveDonorCandidate(
	ctx context.Context, candidate *idleCandidate, cc *containerCache, req WarmRequest,
) *WarmPermit {
	if candidate == nil || candidate.pool != p || candidate.pc == nil {
		return nil
	}

	p.mu.Lock()
	if !p.idleCandidateAvailableLocked(candidate.pc) {
		p.mu.Unlock()
		return nil
	}
	protected := p.pendingDemands > 0 &&
		p.availableIdleCountLocked() <= p.pendingDemands
	p.mu.Unlock()
	if cc.donorReservationDeferred(ctx, protected) {
		return nil
	}
	if protected && cc.hasEligibleIdleDonor() {
		return nil
	}
	turn, hasTurn := WarmDemandRegistrationFrom(ctx).(*appWarmDemandRegistration)
	hasTurn = hasTurn && turn != nil && turn.pool != nil
	turnAcquired := false
	if protected && hasTurn {
		if !turn.tryWarmTurn() {
			return nil
		}
		turnAcquired = true
	}
	if turnAcquired {
		defer func() {
			if turnAcquired {
				turn.releaseWarmTurnAttempt()
			}
		}()
	}
	finishFailedTurn := func() {
		if turnAcquired {
			turn.finishWarmTurn(false)
			turnAcquired = false
		}
	}

	requester := cc.requesterPool(req)
	unlock := lockAppPools(p, requester)
	reserved := false
	if !p.idleCandidateAvailableLocked(candidate.pc) {
		unlock()
		finishFailedTurn()
		return nil
	}
	if requester != nil && requester.hasSuitableExecutionCapacityLocked(req) {
		unlock()
		finishFailedTurn()
		return nil
	}
	permit := newCandidatePermit(cc, p, candidate.pc)
	candidate.pc.reservedBy = permit
	demandGranted := hasTurn && turn.pool == requester &&
		turn.admitWarmPermitLocked()
	reserved = true
	unlock()
	if demandGranted {
		cc.signalWarm()
	}
	if reserved && turnAcquired {
		turn.finishWarmTurn(true)
		turnAcquired = false
	}
	return permit
}

func lockAppPools(first, second *appPool) func() {
	if first == second {
		if first == nil {
			return func() {}
		}
		first.mu.Lock()
		return first.mu.Unlock
	}
	if first == nil {
		second.mu.Lock()
		return second.mu.Unlock
	}
	if second == nil {
		first.mu.Lock()
		return first.mu.Unlock
	}
	if first.name > second.name {
		first, second = second, first
	}
	first.mu.Lock()
	second.mu.Lock()
	return func() {
		second.mu.Unlock()
		first.mu.Unlock()
	}
}

// idleCandidateAvailableLocked reports whether candidate can still be
// exclusively reserved as this pool's oldest available idle replica. Protection
// is evaluated separately against the current pending-demand state.
func (p *appPool) idleCandidateAvailableLocked(candidate *pooledContainer) bool {
	if p.closed || p.removing || candidate == nil ||
		candidate.reservedBy != nil || candidate.retired || candidate.c.dead() ||
		candidate.warm == nil || !p.idleContainsLocked(candidate) {
		return false
	}
	count, oldest := p.availableIdleSummaryLocked()
	return count > 0 && oldest == candidate
}

func (p *appPool) hasSuitableExecutionCapacityLocked(req WarmRequest) bool {
	if p.closed || p.removing || p.name != req.App {
		return false
	}
	// A warm grant already owns the capacity for one preclaim invocation.
	if p.grantedDemands > 0 {
		return true
	}
	matches := func(image string) bool {
		return req.Image == "" || identityRef(image) == req.Image
	}
	if p.creating > 0 && p.active != nil && matches(p.active.image) {
		return true
	}
	// A matching idle container that is free right now is capacity this
	// requester can lease, exactly like a busy one that will return to idle.
	// Omitting it lets a requester whose own replica became idle during donor
	// selection steal a protected donor instead of reusing its own replica.
	hasMatchingIdle := func(g *generation) bool {
		if g == nil || !matches(g.image) {
			return false
		}
		for _, pc := range g.idle {
			if pc.reservedBy == nil && !pc.retired && !pc.c.dead() &&
				matches(pc.image) {
				return true
			}
		}
		return false
	}
	hasMatchingBusy := func(g *generation) bool {
		if g == nil || !matches(g.image) {
			return false
		}
		for pc := range g.busy {
			if !pc.retired {
				return true
			}
		}
		return false
	}
	if hasMatchingIdle(p.active) || hasMatchingBusy(p.active) {
		return true
	}
	for _, g := range p.draining {
		if hasMatchingIdle(g) || hasMatchingBusy(g) {
			return true
		}
	}
	return false
}

func (p *appPool) availableIdleCountLocked() int {
	count, _ := p.availableIdleSummaryLocked()
	return count
}

func (p *appPool) availableIdleSummaryLocked() (int, *pooledContainer) {
	count := 0
	var oldest *pooledContainer
	consider := func(g *generation) {
		if g == nil {
			return
		}
		for _, pc := range g.idle {
			if pc.reservedBy == nil && !pc.retired && !pc.c.dead() && pc.warm != nil {
				count++
				if oldest == nil || pc.idleSince.Before(oldest.idleSince) {
					oldest = pc
				}
			}
		}
	}
	consider(p.active)
	for _, g := range p.draining {
		consider(g)
	}
	return count, oldest
}

func (cc *containerCache) hasEligibleIdleDonor() bool {
	for _, p := range cc.snapshotPools() {
		snap := p.idleCandidateSnapshot()
		if snap.idleCount > 0 &&
			(snap.pendingDemands == 0 || snap.idleCount > snap.pendingDemands) {
			return true
		}
	}
	return false
}

// idleContainsLocked reports whether pc is currently in the pool's idle
// accounting (active or draining generation). It must be called with p.mu held.
func (p *appPool) idleContainsLocked(pc *pooledContainer) bool {
	if p.active != nil {
		if slices.Contains(p.active.idle, pc) {
			return true
		}
	}
	for _, g := range p.draining {
		if slices.Contains(g.idle, pc) {
			return true
		}
	}
	return false
}

// takeReservedCandidateLocked leases permit's reserved candidate when it belongs
// to this pool and matches the requested version. It removes pc from the active
// idle list and marks it busy; the caller returns a lease and discards any
// reaped containers. It must be called with p.mu held.
func (p *appPool) takeReservedCandidateLocked(
	permit *WarmPermit, image, config string,
) *pooledContainer {
	if permit == nil || permit.pool != p || p.active == nil ||
		!p.active.matches(image, config) {
		return nil
	}
	permit.mu.Lock()
	pc := permit.candidate
	valid := pc != nil && !permit.released && !permit.consumed &&
		!permit.candidateFailed
	permit.mu.Unlock()
	if !valid || pc.reservedBy != permit || pc.retired || pc.c.dead() ||
		!pc.matchesVersion(image, config) {
		return nil
	}
	idx := -1
	for i, c := range p.active.idle {
		if c == pc {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil
	}
	p.active.idle = append(p.active.idle[:idx], p.active.idle[idx+1:]...)
	p.active.busy[pc] = struct{}{}
	pc.reservedBy = nil
	permit.consumeCandidate()
	return pc
}
