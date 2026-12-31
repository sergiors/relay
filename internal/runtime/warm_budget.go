package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"relay/internal/observability/metrics"
)

// ErrWarmBudgetSaturated is returned by Manager.Execute when a caller without
// a pre-admitted permit needs a fresh regular container at the worker-global
// warm-container bound and no idle container can be evicted. It is a distinct
// sentinel so the runner can leave the delivery pending (backpressure) WITHOUT
// charging a handler retry or DLQ. A pre-admitted invocation never returns it
// after claiming: admission either counts a free slot or exclusively reserves a
// concrete idle candidate whose counted slot is transferred on confirmed
// removal, so local capacity competition cannot invalidate admitted work.
var ErrWarmBudgetSaturated = errors.New("runtime: warm-container budget saturated")

// errWarmCandidateLost reports that an exclusively reserved idle candidate was
// removed by a concurrent retirement/teardown whose physical removal could not
// be confirmed, so its counted slot must remain reserved and no replacement can
// be admitted. It is an infrastructure failure, not local saturation.
var errWarmCandidateLost = errors.New(
	"runtime: reserved warm candidate was removed without confirmed container removal",
)

// WarmRequest carries the local identity the runner already has at admission
// time (app name and immutable image reference) so admission can prefer an idle
// compatible container instead of evicting one from a different app/version. It
// deliberately carries no image content resolution or config fingerprint: those
// are resolved once by Execute, and compatibility hints are advisory.
type WarmRequest struct {
	App   string
	Image string
}

// WarmAdmitter is the optional runtime capability the runner uses to pre-admit
// an invocation against the worker-global warm-container budget
// (MAX_WARM_CONTAINERS) BEFORE it claims a handler attempt. *runtime.Manager
// implements it. A returned nil permit (no *error) means the caller must not
// manage a slot (an unbounded cache); a non-nil permit must be released via
// Release, and is consumed automatically when Manager.Execute attaches it to a
// newly created container.
type WarmAdmitter interface {
	// AcquireWarmPermit admits one invocation against the global
	// warm-container budget, returning a permit (possibly nil when unbounded) or
	// an error when the budget is saturated and cannot be relieved within ctx.
	AcquireWarmPermit(ctx context.Context) (*WarmPermit, error)
}

// WarmRequestAdmitter is the request-aware form of WarmAdmitter. The runner
// uses it when available so at-capacity admission prefers a compatible idle
// candidate; legacy admitter implementations keep working through
// WarmAdmitter.
type WarmRequestAdmitter interface {
	AcquireWarmPermitFor(ctx context.Context, req WarmRequest) (*WarmPermit, error)
}

// reasonWarmEviction is the discard reason recorded when the global
// warm-container budget forces the eviction of a healthy IDLE execution
// container to make room for a new one. It is a label on the existing
// runtime_container_discards_total counter, not a separate mechanism.
const reasonWarmEviction = "warm_eviction"

// AcquireWarmPermit reserves a slot in the cache's global warm-container budget
// for one invocation, blocking (bounded by ctx) when every warm execution
// container is busy and none can be evicted. It returns a nil permit when the
// cache is unbounded. It is the pre-attempt admission the runner uses so a
// saturated warm budget leaves the delivery pending (backpressure) instead of
// charging a failed handler attempt.
func (m *Manager) AcquireWarmPermit(ctx context.Context) (*WarmPermit, error) {
	return m.AcquireWarmPermitFor(ctx, WarmRequest{})
}

// AcquireWarmPermitFor is AcquireWarmPermit with the caller's local app/image
// hints, preferring a compatible idle candidate at the warm bound.
func (m *Manager) AcquireWarmPermitFor(
	ctx context.Context, req WarmRequest,
) (*WarmPermit, error) {
	if m == nil || m.containers == nil {
		return nil, nil
	}
	return m.containers.reserveWarmFor(ctx, req)
}

// WarmBudgetCapacity returns the configured MAX_WARM_CONTAINERS bound (0 when
// unbounded, e.g. a Manager constructed directly by tests). It is a read-only
// accessor for diagnostics and tests.
func (m *Manager) WarmBudgetCapacity() int {
	if m == nil || m.containers == nil {
		return 0
	}
	m.containers.warmMu.Lock()
	defer m.containers.warmMu.Unlock()
	return m.containers.maxWarm
}

// WarmPermit is one invocation's reservation against the cache's global
// warm-execution-container budget (MAX_WARM_CONTAINERS). It is acquired BEFORE
// an invocation claims a handler attempt, so a saturated warm budget leaves the
// delivery pending (backpressure) instead of charging a failed attempt.
//
// A permit is one of:
//   - COUNTED (held): it owns one global warm slot directly. Execute either
//     attaches it to a freshly created pooled container (released on discard) or
//     releases it unused when it reuses an existing idle container.
//   - CANDIDATE: at the warm bound it exclusively reserves one concrete healthy
//     idle container (pooledContainer.reservedBy) without adding a slot. Normal
//     leases, other admissions, and eviction skip the reserved container.
//     Execute either leases that exact container (warming it, slot unchanged),
//     or, after a claim, replaces it: the reserved container is removed through
//     the existing reserveDiscard teardown ownership path and, only after its
//     physical removal is confirmed, its counted slot is transferred to this
//     permit (held, warmCount unchanged) for the replacement create. If the
//     removal is not confirmed, the reserved slot stays counted on the old
//     container and Execute reports an infrastructure error, never
//     ErrWarmBudgetSaturated.
//
// If generation retirement, removal, shrink, or shutdown removes the reserved
// candidate before Execute, the discard path resolves the reservation the same
// way: confirmed removal transfers the counted slot to this permit, unconfirmed
// removal marks it lost. Releasing an unused reservation returns the candidate
// to idle without destroying it.
//
// Locking: warmMu -> cache.mu -> pool.mu is the allowed order, and no path takes
// warmMu while holding cache.mu or pool.mu. A candidate permit's pool -> permit
// -> mutex ordering is pool.mu -> permit.mu; permit.mu is never held while
// taking pool.mu. Global slot release takes warmMu only after pool.mu and
// permit.mu are released.
type WarmPermit struct {
	cc *containerCache
	// pool is immutable and non-nil when this permit was granted as an idle
	// candidate reservation in that pool. All candidate lifecycle updates run
	// under pool.mu -> mu.
	pool *appPool
	mu   sync.Mutex
	// held records direct ownership of a counted global warm slot. The initial
	// counted permit has held=true; a candidate reservation converts to held=true
	// only when its old container's physical removal is confirmed.
	held bool
	// consumed records that a container now owns this permit's counted slot, so
	// Release is a no-op and only the container's discard frees it.
	consumed bool
	released bool
	// candidate is the exclusively reserved idle container, non-nil only while
	// the reservation is active. candidateDone closes once it is resolved
	// externally (removed from idle by retirement/discard, leased, or returned).
	candidate       *pooledContainer
	candidateFailed bool
	// reclaimOnly marks a candidate reserved only to reclaim its app-pool
	// capacity (not to own its warm slot). A confirmed removal without a
	// counted warm slot still resolves as removed rather than lost, so an
	// unbounded cache can reclaim capacity without inventing a warm slot.
	reclaimOnly         bool
	candidateDone       chan struct{}
	candidateDoneClosed bool
	// once guards the single global counted-slot release for this permit.
	once sync.Once
}

// newCandidatePermit builds a candidate reservation for pc in p. The caller
// must hold p.mu and has already installed pc.reservedBy.
func newCandidatePermit(cc *containerCache, p *appPool, pc *pooledContainer) *WarmPermit {
	return &WarmPermit{
		cc:            cc,
		pool:          p,
		candidate:     pc,
		candidateDone: make(chan struct{}),
	}
}

// newReclaimCandidatePermit builds a candidate reservation whose purpose is
// reclaiming the container's app-pool capacity, not owning a global warm slot.
// The same exclusive ownership rules apply; a confirmed removal with no
// counted warm slot resolves as a success instead of lost.
func newReclaimCandidatePermit(
	cc *containerCache, p *appPool, pc *pooledContainer,
) *WarmPermit {
	p2 := newCandidatePermit(cc, p, pc)
	p2.reclaimOnly = true
	return p2
}

// closeCandidateDoneLocked closes the candidate resolution channel once. It
// must be called with p.mu (the permit mutex) held; all permit fields are
// guarded by that mutex, and pool-state reads additionally hold the owning
// pool's mutex in pool.mu -> permit.mu order.
func (p *WarmPermit) closeCandidateDoneLocked() {
	if p.candidateDone != nil && !p.candidateDoneClosed {
		p.candidateDoneClosed = true
		close(p.candidateDone)
	}
}

// Release returns the permit's reservation if it was never handed to a
// container. A counted permit frees its slot; a candidate permit returns the
// reserved idle container to normal idle availability WITHOUT destroying it. If
// the container was already removed by a concurrent lifecycle path, Release
// releases the slot transferred on that path's confirmed removal (or leaves the
// slot counted when removal was unconfirmed). Release is idempotent and safe as
// a deferred safety net on every path, including the ones where Execute already
// consumed the permit.
func (p *WarmPermit) Release() {
	if p == nil || p.cc == nil {
		return
	}
	if p.pool != nil {
		p.releaseCandidate()
		return
	}
	p.mu.Lock()
	if p.released || p.consumed {
		p.mu.Unlock()
		return
	}
	p.released = true
	releaseSlot := p.held
	if releaseSlot {
		p.held = false
	}
	p.mu.Unlock()
	if releaseSlot {
		p.once.Do(func() { p.cc.releaseWarmSlot() })
	}
}

// releaseCandidate handles Release for an idle-candidate reservation.
func (p *WarmPermit) releaseCandidate() {
	pool := p.pool
	returnedIdle := false
	releaseSlot := false
	pool.mu.Lock()
	p.mu.Lock()
	if p.released || p.consumed {
		p.mu.Unlock()
		pool.mu.Unlock()
		return
	}
	p.released = true
	if pc := p.candidate; pc != nil {
		p.candidate = nil
		if pc.reservedBy == p {
			pc.reservedBy = nil
			if pool.idleContainsLocked(pc) {
				returnedIdle = true
			}
		}
		p.closeCandidateDoneLocked()
	}
	if p.held {
		p.held = false
		releaseSlot = true
	}
	p.mu.Unlock()
	if returnedIdle {
		// The released candidate is idle-available again: wake blocked pool
		// acquires so they can lease it, in addition to warm-budget waiters.
		pool.signalLocked()
	}
	pool.mu.Unlock()
	if returnedIdle {
		pool.cache.signalWarm()
	}
	if releaseSlot {
		p.once.Do(func() { p.cc.releaseWarmSlot() })
	}
}

// consume marks the permit as owned by a container so a later unused Release is
// a no-op and only the container's discard frees the slot.
func (p *WarmPermit) consume() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.consumed = true
	p.mu.Unlock()
}

// releaseSlot frees the counted slot exactly once, on the owning container's
// discard. Unlike Release it does not check consumed (a discarded container owns
// the permit by definition).
func (p *WarmPermit) releaseSlot() {
	if p == nil || p.cc == nil {
		return
	}
	p.once.Do(func() {
		p.mu.Lock()
		wasHeld := p.held
		p.held = false
		p.released = true
		p.candidate = nil
		p.closeCandidateDoneLocked()
		p.mu.Unlock()
		if wasHeld {
			p.cc.releaseWarmSlot()
		}
	})
}

// hasCountedSlot reports whether p currently owns a counted global warm slot
// that a create can use directly (an initial counted permit or a candidate
// whose old container's removal was confirmed).
func (p *WarmPermit) hasCountedSlot() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.held && !p.consumed && !p.released
}

// ensureReplacementSlot converts a candidate reservation into a counted slot
// for a create after the invocation claimed its attempt. It evicts the reserved
// candidate through the existing reserveDiscard/discardReserved teardown path;
// the slot transfers to this permit only when physical removal is confirmed. If
// the candidate was already removed externally, it waits for that path to
// resolve the reservation (bounded by ctx). Unconfirmed removal returns
// errWarmCandidateLost (an infrastructure error, never
// ErrWarmBudgetSaturated).
func (p *WarmPermit) ensureReplacementSlot(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if p.pool == nil {
		if p.hasCountedSlot() {
			return nil
		}
		return fmt.Errorf("docker run: warm permit has no reserved capacity")
	}
	candidatePool := p.pool
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("docker run: %w", err)
		}
		candidatePool.mu.Lock()
		p.mu.Lock()
		if p.held {
			p.mu.Unlock()
			candidatePool.mu.Unlock()
			return nil
		}
		if candidatePool.closed || candidatePool.removing {
			p.mu.Unlock()
			candidatePool.mu.Unlock()
			return errPoolClosed
		}
		if p.candidateFailed {
			p.mu.Unlock()
			candidatePool.mu.Unlock()
			return errWarmCandidateLost
		}
		if p.released || p.consumed {
			p.mu.Unlock()
			candidatePool.mu.Unlock()
			return fmt.Errorf("docker run: warm admission reservation is no longer active")
		}
		pc := p.candidate
		done := p.candidateDone
		active := pc != nil && pc.reservedBy == p && candidatePool.idleContainsLocked(pc)
		p.mu.Unlock()
		candidatePool.mu.Unlock()

		if active {
			candidatePool.evictIdleContainer(ctx, pc)
			candidatePool.mu.Lock()
			p.mu.Lock()
			held := p.held
			failed := p.candidateFailed
			closed := candidatePool.closed || candidatePool.removing
			stillReserved := pc.reservedBy == p && candidatePool.idleContainsLocked(pc)
			p.mu.Unlock()
			candidatePool.mu.Unlock()
			switch {
			case held:
				return nil
			case closed:
				return errPoolClosed
			case failed:
				return errWarmCandidateLost
			case stillReserved:
				if err := ctx.Err(); err != nil {
					return fmt.Errorf("docker run: %w", err)
				}
				return fmt.Errorf("docker run: reserved warm candidate could not be reserved for replacement")
			default:
				continue
			}
		}

		if done == nil {
			return fmt.Errorf("docker run: warm candidate reservation was lost")
		}
		select {
		case <-done:
			continue
		case <-ctx.Done():
			return fmt.Errorf("docker run: %w", ctx.Err())
		}
	}
}

// consumeCandidate leases the reserved candidate to this invocation. The
// caller has already removed pc from idle and added it to the pool's busy set.
// It must be called with pc's owning pool.mu held.
func (p *WarmPermit) consumeCandidate() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.candidate = nil
	p.consumed = true
	p.closeCandidateDoneLocked()
	p.mu.Unlock()
}

// resolveReservedDiscardLocked resolves a reservation whose container is being
// discarded. It must be called with the candidate pool's mu held. On confirmed
// removal it transfers the old container's counted slot to the permit WITHOUT
// decrementing warmCount; the caller must suppress the old container's own slot
// release. On unconfirmed removal it marks the reservation lost, leaving the
// slot counted on the old container.
func (p *appPool) resolveReservedDiscardLocked(
	pc *pooledContainer, permit *WarmPermit, confirmed bool,
) (adopted bool) {
	if permit == nil || pc == nil {
		if pc != nil {
			pc.reservedBy = nil
		}
		return false
	}
	pc.reservedBy = nil
	permit.mu.Lock()
	defer permit.mu.Unlock()
	if permit.candidate != pc {
		return false
	}
	permit.candidate = nil
	permit.closeCandidateDoneLocked()
	if permit.released || permit.consumed {
		return false
	}
	if confirmed {
		if permit.reclaimOnly {
			// Reclaim-only candidates free app capacity; their own counted
			// warm slot (if any) is released normally by the caller.
			return false
		}
		if pc.warm != nil {
			permit.held = true
			return true
		}
	}
	permit.candidateFailed = true
	return false
}

// candidateResolution reports the terminal resolution of a candidate
// reservation, if any. held means a counted slot transferred (or the permit
// already owned one); failed means removal could not be confirmed.
func (p *WarmPermit) candidateResolution() (held, failed bool) {
	if p == nil {
		return false, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.held, p.candidateFailed
}

// warmPermitCtxKey carries a pre-admitted WarmPermit from the runner to
// Manager.Execute, mirroring the image-lease context seam. It is unexported so
// only the runtime owns the key.
type warmPermitCtxKey struct{}

// WithWarmPermit attaches a pre-admitted warm-budget permit to ctx for
// Manager.Execute. A nil permit (unbounded cache, or a caller that did not
// pre-admit) leaves the context unchanged, so Execute acquires its own.
func WithWarmPermit(ctx context.Context, permit *WarmPermit) context.Context {
	if permit == nil {
		return ctx
	}
	return context.WithValue(ctx, warmPermitCtxKey{}, permit)
}

// WarmPermitFrom returns the pre-admitted permit carried in ctx, or nil.
func WarmPermitFrom(ctx context.Context) *WarmPermit {
	if ctx == nil {
		return nil
	}
	p, _ := ctx.Value(warmPermitCtxKey{}).(*WarmPermit)
	return p
}

// lazyInitWarmLocked ensures the warm-budget notification channel exists. It must
// be called with cc.warmMu held.
func (cc *containerCache) lazyInitWarmLocked() {
	if cc.warmNotify == nil {
		cc.warmNotify = make(chan struct{})
	}
}

// reserveWarm is the legacy request-less admission form.
func (cc *containerCache) reserveWarm(ctx context.Context) (*WarmPermit, error) {
	return cc.reserveWarmFor(ctx, WarmRequest{})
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
			cc.warmMu.Unlock()
			return &WarmPermit{cc: cc, held: true}, nil
		}
		notify := cc.warmNotify
		cc.warmMu.Unlock()

		if permit := cc.reserveIdleCandidate(ctx, req); permit != nil {
			return permit, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("docker run: %w", err)
		}

		// Every warm container is busy (or reserved): wait for a release,
		// eviction, or close rather than over-committing. This is the
		// no-attempt-charge backpressure path.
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

// reserveIdleCandidate picks and exclusively reserves one idle container. It
// retries the scan when a concurrent lease/removal wins the picked candidate.
func (cc *containerCache) reserveIdleCandidate(
	ctx context.Context, req WarmRequest,
) *WarmPermit {
	for {
		if ctx != nil && ctx.Err() != nil {
			return nil
		}
		pool, pc := cc.pickIdleCandidate(req)
		if pool == nil || pc == nil {
			return nil
		}
		if permit := pool.tryReserveIdleCandidate(pc); permit != nil {
			return permit
		}
	}
}

// pickIdleCandidate chooses one eligible idle candidate across every pool:
// first the oldest compatible healthy idle container (same app/image reference,
// active generation), otherwise the globally oldest healthy idle container.
func (cc *containerCache) pickIdleCandidate(
	req WarmRequest,
) (*appPool, *pooledContainer) {
	cc.mu.Lock()
	cc.lazyInit()
	pools := make([]*appPool, 0, len(cc.pools))
	for _, p := range cc.pools {
		pools = append(pools, p)
	}
	cc.mu.Unlock()

	var bestCompatible, bestAny *idleCandidate
	for _, p := range pools {
		cand := p.bestIdleCandidate(req)
		if cand == nil {
			continue
		}
		if cand.compatible &&
			(bestCompatible == nil || cand.since.Before(bestCompatible.since)) {
			bestCompatible = cand
		}
		if bestAny == nil || cand.since.Before(bestAny.since) {
			bestAny = cand
		}
	}
	if bestCompatible != nil && bestCompatible.pool != nil {
		return bestCompatible.pool, bestCompatible.pc
	}
	if bestAny != nil && bestAny.pool != nil {
		return bestAny.pool, bestAny.pc
	}
	return nil, nil
}

// idleCandidate is one snapshot of an eligible idle container considered by
// admission.
type idleCandidate struct {
	pool       *appPool
	pc         *pooledContainer
	since      time.Time
	compatible bool
}

// bestIdleCandidate returns the pool's best eligible idle candidate, preferring
// a compatible container in the active generation, otherwise the oldest. It
// skips reserved, retired, or dead containers and closed/removing pools.
func (p *appPool) bestIdleCandidate(req WarmRequest) *idleCandidate {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.removing {
		return nil
	}
	var best, compatible *idleCandidate
	consider := func(gens []*generation, active bool) {
		for _, g := range gens {
			for _, pc := range g.idle {
				if pc.reservedBy != nil || pc.retired || pc.c.dead() || pc.warm == nil {
					continue
				}
				cand := &idleCandidate{pool: p, pc: pc, since: pc.idleSince}
				if best == nil || cand.since.Before(best.since) {
					best = cand
				}
				if active && p.name == req.App && req.App != "" &&
					(req.Image == "" || identityRef(pc.image) == req.Image) {
					cand.compatible = true
					if compatible == nil || cand.since.Before(compatible.since) {
						compatible = cand
					}
				}
			}
		}
	}
	if p.active != nil {
		consider([]*generation{p.active}, true)
	}
	consider(p.draining, false)
	if compatible != nil {
		return compatible
	}
	return best
}

// tryReserveIdleCandidate exclusively reserves pc for permit admission. It
// fails when pc is no longer a healthy unreserved idle container in a live
// pool (a concurrent lease/removal/retirement won the race).
func (p *appPool) tryReserveIdleCandidate(pc *pooledContainer) *WarmPermit {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.removing || pc == nil ||
		pc.reservedBy != nil || pc.retired || pc.c.dead() || pc.warm == nil {
		return nil
	}
	if !p.idleContainsLocked(pc) {
		return nil
	}
	permit := newCandidatePermit(p.cache, p, pc)
	pc.reservedBy = permit
	return permit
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

// releaseWarmSlot returns one global warm-budget slot and wakes waiters. It is
// called exactly once per counted permit.
func (cc *containerCache) releaseWarmSlot() {
	if cc == nil {
		return
	}
	cc.warmMu.Lock()
	if cc.warmCount > 0 {
		cc.warmCount--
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
// shutdown unblocks a reserveWarm immediately (it then returns errPoolClosed).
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

// anyIdleContainer reports whether any pool holds a healthy, non-retired,
// unreserved idle execution container: the condition under which a full budget
// can still admit an invocation (reuse, or evict-then-create) without exceeding
// the bound.
func (cc *containerCache) anyIdleContainer() bool {
	cc.mu.Lock()
	cc.lazyInit()
	pools := make([]*appPool, 0, len(cc.pools))
	for _, p := range cc.pools {
		pools = append(pools, p)
	}
	cc.mu.Unlock()
	for _, p := range pools {
		if p.hasIdle() {
			return true
		}
	}
	return false
}

// hasIdle reports whether the pool holds a healthy, non-retired, unreserved
// idle container. It takes p.mu.
func (p *appPool) hasIdle() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.removing {
		return false
	}
	healthy := func(gens []*generation) bool {
		for _, g := range gens {
			for _, pc := range g.idle {
				if !pc.retired && !pc.c.dead() && pc.reservedBy == nil {
					return true
				}
			}
		}
		return false
	}
	if p.active != nil && healthy([]*generation{p.active}) {
		return true
	}
	return healthy(p.draining)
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
		cc.warmMu.Unlock()
		return &WarmPermit{cc: cc, held: true}, nil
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
			cc.warmMu.Unlock()
			return &WarmPermit{cc: cc, held: true}, nil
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
	cc.mu.Lock()
	cc.lazyInit()
	pools := make([]*appPool, 0, len(cc.pools))
	for _, p := range cc.pools {
		pools = append(pools, p)
	}
	cc.mu.Unlock()

	var chosen *pooledContainer
	var chosenPool *appPool
	var chosenSince time.Time
	for _, p := range pools {
		if pc, since := p.oldestIdle(); pc != nil {
			if chosen == nil || since.Before(chosenSince) {
				chosen, chosenPool, chosenSince = pc, p, since
			}
		}
	}
	if chosen == nil {
		return false
	}
	return chosenPool.evictIdleContainer(ctx, chosen)
}

// oldestIdle returns the oldest healthy unreserved idle container in the pool's
// active or draining generations plus its idleSince snapshot, or (nil, zero)
// when it has none. The timestamp is returned so the caller can compare
// candidates across pools WITHOUT re-reading the live field outside the lock.
// Retired, reserved, or dead idle containers are skipped: retired/dead ones are
// already being reaped by their own path and a reserved one has been
// exclusively promised to an admitted invocation. It takes p.mu.
func (p *appPool) oldestIdle() (*pooledContainer, time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.removing {
		return nil, time.Time{}
	}
	var oldest *pooledContainer
	var oldestSince time.Time
	consider := func(gens []*generation) {
		for _, g := range gens {
			for _, pc := range g.idle {
				if pc.reservedBy != nil || pc.retired || pc.c.dead() {
					continue
				}
				if oldest == nil || pc.idleSince.Before(oldestSince) {
					oldest, oldestSince = pc, pc.idleSince
				}
			}
		}
	}
	if p.active != nil {
		consider([]*generation{p.active})
	}
	consider(p.draining)
	return oldest, oldestSince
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
