package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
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
	App         string
	Image       string
	Concurrency int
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

// WarmTryAdmitter provides a nonblocking warm-budget admission attempt. A nil
// permit and non-nil notification means capacity is unavailable; the
// notification is captured before availability is checked and closes after a
// capacity-changing transition. A nil permit and nil notification means the
// cache is unbounded.
type WarmTryAdmitter interface {
	TryAcquireWarmPermitFor(
		ctx context.Context, req WarmRequest,
	) (*WarmPermit, <-chan struct{}, error)
}

// WarmDemandRegistration marks an app as having work in its execution
// lifecycle. Release is idempotent and must be called when that lifecycle ends.
type WarmDemandRegistration interface {
	Admit()
	Release()
}

// WarmDemandRegistrar lets the runner protect an app's needed idle replica
// before it waits for invocation slots.
type WarmDemandRegistrar interface {
	BeginWarmDemand(req WarmRequest) WarmDemandRegistration
}

type warmDemandContextKey struct{}

// WithWarmDemandRegistration carries one runner-owned demand lifecycle into
// Execute so the runtime can stop treating it as pending when cache accounting
// takes over.
func WithWarmDemandRegistration(
	ctx context.Context, registration WarmDemandRegistration,
) context.Context {
	if registration == nil {
		return ctx
	}
	return context.WithValue(ctx, warmDemandContextKey{}, registration)
}

// WarmDemandRegistrationFrom returns the runner-owned registration carried by
// ctx, if any.
func WarmDemandRegistrationFrom(ctx context.Context) WarmDemandRegistration {
	if ctx == nil {
		return nil
	}
	registration, _ := ctx.Value(warmDemandContextKey{}).(WarmDemandRegistration)
	return registration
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

// TryAcquireWarmPermitFor attempts warm admission without waiting. When capacity
// is temporarily unavailable, it returns the notification for the next
// capacity transition so callers can wait without holding another resource.
func (m *Manager) TryAcquireWarmPermitFor(
	ctx context.Context, req WarmRequest,
) (*WarmPermit, <-chan struct{}, error) {
	if m == nil || m.containers == nil {
		return nil, nil, nil
	}
	return m.containers.tryReserveWarmFor(ctx, req)
}

// BeginWarmDemand registers one app execution lifecycle for donor selection.
func (m *Manager) BeginWarmDemand(req WarmRequest) WarmDemandRegistration {
	if m == nil || m.containers == nil {
		return noopWarmDemandRegistration{}
	}
	return m.containers.beginAppDemand(req.App, req.Concurrency)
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
	// unattached records that this permit owns a counted warm slot that no
	// container holds yet, mirroring containerCache.warmAttaching. It is cleared
	// once a container consumes the permit or the permit releases its slot.
	unattached bool
	// consumed records that a container now owns this permit's counted slot, so
	// Release is a no-op and only the container's discard frees it.
	consumed bool
	released bool
	// candidate is the exclusively reserved idle container, non-nil only while
	// the reservation is active. candidateDone closes once it is resolved
	// externally (removed from idle by retirement/discard, leased, or returned).
	candidate           *pooledContainer
	candidateFailed     bool
	candidateDone       chan struct{}
	candidateDoneClosed bool
	// once guards the single global counted-slot release for this permit.
	once sync.Once
}

// newCountedWarmPermit builds a permit that directly owns a counted global
// warm slot not yet attached to a container. The caller must already have
// incremented cc.warmCount for this slot.
func newCountedWarmPermit(cc *containerCache) *WarmPermit {
	if cc != nil {
		cc.warmAttaching.Add(1)
	}
	return &WarmPermit{cc: cc, held: true, unattached: true}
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
	unattached := p.unattached
	if unattached {
		p.unattached = false
	}
	p.mu.Unlock()
	if releaseSlot {
		p.once.Do(func() {
			p.cc.releaseWarmSlotWithAttachment(unattached)
		})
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
	unattached := p.unattached
	if unattached {
		p.unattached = false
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
		p.once.Do(func() {
			p.cc.releaseWarmSlotWithAttachment(unattached)
		})
	}
}

// consume marks the permit as owned by a container so a later unused Release is
// a no-op and only the container's discard frees the slot. It reports whether
// this attached a previously unattached counted slot, so the caller can wake
// waiters deferred by in-flight attachment.
func (p *WarmPermit) consume() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	attached := p.unattached
	if attached {
		p.unattached = false
		if p.cc != nil {
			p.cc.warmAttaching.Add(-1)
		}
	}
	p.consumed = true
	p.mu.Unlock()
	return attached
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
		unattached := p.unattached
		if unattached {
			p.unattached = false
		}
		p.candidate = nil
		p.closeCandidateDoneLocked()
		p.mu.Unlock()
		if wasHeld {
			p.cc.releaseWarmSlotWithAttachment(unattached)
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
	if p.unattached {
		p.unattached = false
		if p.cc != nil {
			p.cc.warmAttaching.Add(-1)
		}
	}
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
	if confirmed && pc.warm != nil {
		permit.held = true
		if !permit.unattached {
			permit.unattached = true
			if permit.cc != nil {
				permit.cc.warmAttaching.Add(1)
			}
		}
		return true
	}
	permit.candidateFailed = true
	return false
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
