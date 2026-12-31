package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"relay/internal/observability/tracing"
)

// ErrExecutionReservationInvalidated reports that a successful execution
// reservation can no longer be honored without waiting or recreating capacity:
// its version was retired, its pool closed or was removed, or the reserved
// container was removed before Manager.Execute consumed it. It is distinct from
// temporary capacity contention so a caller can drop the admitted work instead
// of waiting for a wake token that may never fire.
var ErrExecutionReservationInvalidated = errors.New(
	"runtime: execution reservation invalidated",
)

// ErrExecutionReservationMismatch reports that an ExecutionReservation attached
// to Manager.Execute was reserved for a different app or version than the
// execution actually target. The reservation is consumed and released, so the
// mismatch can never silently double-acquire or leak capacity.
var ErrExecutionReservationMismatch = errors.New(
	"runtime: execution reservation does not match execution target",
)

// ExecutionReservationRequest identifies one execution's target version and
// capacity policy for TryReserveExecution. Image is the immutable content
// identity for the version (a bare reference is the fallback identity when
// content resolution is unavailable); Config is the combined resource and
// managed process-config fingerprint Manager.Execute resolves for the same
// version. TryReserveExecution performs no Docker I/O, so both values must be
// supplied by the caller rather than resolved here.
//
// ExecutionAdmissionMode selects which capacity class TryReserveExecution may
// reserve. It lets a shared scheduler run an actual warm-reuse pass before a
// create pass without classifying capacity from a stale snapshot or
// reserving-and-releasing a create reservation for a task that could have
// reused a compatible idle container.
type ExecutionAdmissionMode uint8

const (
	// ExecutionAdmitReuseOrCreate is the default: reuse an exact compatible idle
	// container when present, otherwise reserve creation with free capacity.
	ExecutionAdmitReuseOrCreate ExecutionAdmissionMode = iota
	// ExecutionAdmitReuseOnly reserves only an exact compatible idle container
	// for reuse. It never reserves creation, app-pool expansion, or replacement;
	// when no compatible idle container exists it reports
	// ExecutionReuseUnavailable and changes no capacity.
	ExecutionAdmitReuseOnly
	// ExecutionAdmitAllowReplacement allows reuse, creation, and (at the warm
	// bound) an authorized replacement candidate, equivalent to setting
	// AllowReplacement.
	ExecutionAdmitAllowReplacement
)

// MaxConcurrency is the fallback per-app pool bound when the app has no pool
// yet. AllowReplacement explicitly authorizes reserving a healthy idle
// container as a reversible candidate for replacement when the global warm
// budget is at its bound; without it such a state is reported as
// ExecutionReplacementRequired instead of reserving a candidate.
type ExecutionReservationRequest struct {
	App              string
	Image            string
	Config           string
	MaxConcurrency   int
	AllowReplacement bool
	// Mode constrains the capacity class this attempt may reserve. The zero
	// value preserves the historical reuse-or-create behavior.
	Mode ExecutionAdmissionMode
}

func (r ExecutionReservationRequest) allowsReplacement() bool {
	return r.AllowReplacement || r.Mode == ExecutionAdmitAllowReplacement
}

// ExecutionTryOutcome classifies a nonblocking execution reservation attempt.
type ExecutionTryOutcome uint8

const (
	// ExecutionReservedReuse means an exact compatible warm container was
	// exclusively reserved for reuse.
	ExecutionReservedReuse ExecutionTryOutcome = iota
	// ExecutionReservedCreate means app-pool capacity (and, for a bounded
	// cache, a new counted warm slot) was reserved for a fresh container.
	ExecutionReservedCreate
	// ExecutionReservedReplace means an explicitly authorized idle container
	// was reversibly reserved for replacement after the handler claim. The
	// replacement's physical removal happens only when Execute consumes the
	// reservation.
	ExecutionReservedReplace
	// ExecutionReplacementRequired means capacity is available only by
	// replacing an idle container, but replacement was not authorized.
	ExecutionReplacementRequired
	// ExecutionTemporarilyUnavailable means no app-pool capacity or warm
	// capacity could be reserved right now. Wait on Wake and retry.
	ExecutionTemporarilyUnavailable
	// ExecutionClosed means the cache or the app's pool is closed, removing, or
	// removed.
	ExecutionClosed
	// ExecutionInvalidated means the requested version (image or resource
	// config) is retired.
	ExecutionInvalidated
	// ExecutionReuseUnavailable means a reuse-only attempt found no exact
	// compatible idle container. No capacity was reserved or changed.
	ExecutionReuseUnavailable
)

// ExecutionWakeToken is a coalesced, event-driven notification captured before
// a reservation state check. It observes both global warm-budget changes and
// target app-pool capacity changes without a polling goroutine. A waiter that
// receives no reservation waits on the returned token, then retries
// TryReserveExecution (which captures a fresh token before its next check).
type ExecutionWakeToken struct {
	warm <-chan struct{}
	pool <-chan struct{}
}

// Wait blocks until capacity may have changed or ctx is done. A nil token never
// signals.
func (t ExecutionWakeToken) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-t.warm:
		return nil
	case <-t.pool:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Sources exposes the non-nil notification channels carried by the token so an
// event-driven scheduler can select over several wake tokens without polling or
// one waiter goroutine per token. A nil slice means the token never signals.
func (t ExecutionWakeToken) Sources() []<-chan struct{} {
	var sources []<-chan struct{}
	if t.warm != nil {
		sources = append(sources, t.warm)
	}
	if t.pool != nil {
		sources = append(sources, t.pool)
	}
	return sources
}

// ExecutionTryResult is the result of Manager.TryReserveExecution. Reservation
// is non-nil exactly for the three reserved outcomes. For every non-reserved
// outcome Wake is a token captured before the state check; waiting on it cannot
// miss a concurrent release, resize, eviction, or shutdown.
type ExecutionTryResult struct {
	Outcome     ExecutionTryOutcome
	Reservation *ExecutionReservation
	Wake        ExecutionWakeToken
}

// Reserved reports whether the attempt reserved execution capacity.
func (r ExecutionTryResult) Reserved() bool { return r.Reservation != nil }

// ExecutionReservation is one nonblocking reservation of runtime execution
// capacity. It reuses the existing app-pool ownership mechanisms (creating
// capacity reservations, exclusive idle candidates, and WarmPermit) so there is
// no second capacity ledger.
//
// A reservation must be released exactly once unless Manager.Execute consumes
// it through WithExecutionReservation; Release is idempotent and a no-op after
// consumption. Releasing a live reservation returns any counted warm slot,
// returns a reserved idle candidate to normal idle availability without
// destroying it, and rolls back an app-pool creating reservation.
type ExecutionReservation struct {
	cc      *containerCache
	pool    *appPool
	app     string
	image   string
	config  string
	outcome ExecutionTryOutcome

	// permit is the reservation's primary warm permit: a counted permit for
	// Create, a candidate permit for Replace, or a candidate permit for Reuse.
	// It is nil for an unbounded Create.
	permit *WarmPermit
	// reclaimPermit reserves a target-pool idle container solely to reclaim
	// app-pool capacity on a Create; it is distinct from permit (which owns the
	// new warm slot when the budget is bounded). For a Replace whose candidate
	// itself frees target-pool capacity, reclaimPermit is nil and permit is the
	// candidate.
	reclaimPermit *WarmPermit
	// ownsPoolCapacity records an already-counted app-pool creating
	// reservation in pool.
	ownsPoolCapacity bool

	mu       sync.Mutex
	released bool
	consumed bool
}

// Outcome returns the reservation's classification.
func (r *ExecutionReservation) Outcome() ExecutionTryOutcome {
	if r == nil {
		return ExecutionTemporarilyUnavailable
	}
	return r.outcome
}

// takenReservation is the exclusive ownership snapshot taken by Manager.Execute
// when it consumes an ExecutionReservation. Its cleanup releases every
// unconsumed resource exactly once.
type takenReservation struct {
	cc            *containerCache
	pool          *appPool
	outcome       ExecutionTryOutcome
	permit        *WarmPermit
	reclaimPermit *WarmPermit
	ownsCreating  bool
}

// Release returns every resource held by the reservation if it was not
// consumed by Execute. It is idempotent and safe as a deferred safety net.
func (r *ExecutionReservation) Release() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.released || r.consumed {
		r.mu.Unlock()
		return
	}
	r.released = true
	taken := r.takeFieldsLocked()
	r.mu.Unlock()
	taken.cleanup()
}

// takeFieldsLocked snapshots and clears the reservation's resource ownership.
// The caller holds r.mu.
func (r *ExecutionReservation) takeFieldsLocked() *takenReservation {
	taken := &takenReservation{
		cc:            r.cc,
		pool:          r.pool,
		outcome:       r.outcome,
		permit:        r.permit,
		reclaimPermit: r.reclaimPermit,
		ownsCreating:  r.ownsPoolCapacity,
	}
	r.permit = nil
	r.reclaimPermit = nil
	r.ownsPoolCapacity = false
	return taken
}

// cleanup releases any resource the taken reservation still owns. It is
// idempotent and safe as a deferred unwind, including after a start panic.
func (t *takenReservation) cleanup() {
	if t == nil {
		return
	}
	t.rollbackCreating()
	if t.reclaimPermit != nil && t.reclaimPermit != t.permit {
		t.reclaimPermit.Release()
	}
	t.reclaimPermit = nil
	if t.permit != nil {
		t.permit.Release()
	}
	t.permit = nil
}

// rollbackCreating releases the reservation's app-pool creating slot, if it is
// still owned.
func (t *takenReservation) rollbackCreating() {
	if t == nil || !t.ownsCreating || t.pool == nil {
		return
	}
	t.ownsCreating = false
	t.pool.mu.Lock()
	t.pool.rollbackStartLocked(false)
}

// takeExecutionReservation atomically consumes r for an execution targeting
// (app, image, config). A released or already-consumed reservation is
// invalidated; a mismatch consumes and releases it without executing.
func (r *ExecutionReservation) takeExecutionReservation(
	cc *containerCache, app, image, config string,
) (*takenReservation, error) {
	r.mu.Lock()
	if r.released || r.consumed {
		r.mu.Unlock()
		return nil, ErrExecutionReservationInvalidated
	}
	if r.app != app || r.image != image || r.config != config {
		r.consumed = true
		taken := r.takeFieldsLocked()
		r.mu.Unlock()
		taken.cleanup()
		return nil, fmt.Errorf("%w: reserved app=%q image=%q config=%q",
			ErrExecutionReservationMismatch, r.app, r.image, r.config)
	}
	if r.pool == nil || r.cc == nil || r.cc != cc {
		r.consumed = true
		taken := r.takeFieldsLocked()
		r.mu.Unlock()
		taken.cleanup()
		return nil, ErrExecutionReservationInvalidated
	}
	r.consumed = true
	taken := r.takeFieldsLocked()
	r.mu.Unlock()
	return taken, nil
}

// executionReservationCtxKey carries a pre-reserved ExecutionReservation from
// the caller to Manager.Execute. It is unexported so only the runtime owns the
// context key.
type executionReservationCtxKey struct{}

// WithExecutionReservation attaches a runtime execution reservation to ctx for
// Manager.Execute. Execute consumes the reservation and never re-acquires the
// app-pool capacity or warm capacity it represents. A nil reservation leaves
// the context unchanged, preserving the existing production Execute path.
func WithExecutionReservation(
	ctx context.Context, reservation *ExecutionReservation,
) context.Context {
	if reservation == nil {
		return ctx
	}
	return context.WithValue(ctx, executionReservationCtxKey{}, reservation)
}

// ExecutionReservationFrom returns the execution reservation carried in ctx, or
// nil.
func ExecutionReservationFrom(ctx context.Context) *ExecutionReservation {
	if ctx == nil {
		return nil
	}
	r, _ := ctx.Value(executionReservationCtxKey{}).(*ExecutionReservation)
	return r
}

// ExecutionRequestFor builds a reservation request from a prepared app without
// Docker I/O. imageIdentity must be the immutable content identity the caller
// will execute (or "" to use the same reference identity fallback Execute uses
// when content resolution is unavailable).
func (m *Manager) ExecutionRequestFor(
	prepared *Prepared,
	extraEnv []string,
	imageIdentity string,
	allowReplacement bool,
) ExecutionReservationRequest {
	if prepared == nil || m == nil || m.containers == nil {
		return ExecutionReservationRequest{AllowReplacement: allowReplacement}
	}
	if imageIdentity == "" {
		imageIdentity = imageIdentityKey(prepared.Image, "", prepared.Fingerprint)
	}
	limits := m.containers.appResources(prepared.Name)
	managedConfig := prepared.otelConfig
	if managedConfig != "" {
		managedConfig = tracing.ManagedAppInvocationFingerprint(managedConfig, extraEnv)
	}
	return ExecutionReservationRequest{
		App:              prepared.Name,
		Image:            imageIdentity,
		Config:           runtimeVersionConfig(limits.Fingerprint(), managedConfig),
		MaxConcurrency:   m.clipConcurrency(prepared.Concurrency),
		AllowReplacement: allowReplacement,
	}
}

// ResolveExecutionRequest resolves the exact execution target identity once
// before admission: it resolves the managed image's immutable content identity
// with the same resolver Manager.Execute uses and combines the prepared
// resource config with the managed invocation fingerprint computed from
// extraEnv. The caller supplies the already-resolved per-invocation extraEnv so
// secret values participate only in the private fingerprint and are never
// exposed; Manager.Execute re-resolves the same identity after the claim and a
// mismatch invalidates the reservation rather than reusing a stale container.
func (m *Manager) ResolveExecutionRequest(
	ctx context.Context,
	prepared *Prepared,
	extraEnv []string,
	allowReplacement bool,
) ExecutionReservationRequest {
	if prepared == nil || m == nil || m.containers == nil {
		return ExecutionReservationRequest{AllowReplacement: allowReplacement}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	img := m.resolveImageIdentity(ctx, prepared.Image, prepared.Fingerprint)
	return m.ExecutionRequestFor(prepared, extraEnv, img.identity(), allowReplacement)
}

// TryReserveExecution attempts to reserve runtime execution capacity without
// blocking and without Docker I/O or physical container removal. It covers both
// the target app's warm-pool capacity and the worker-global warm-container
// budget:
//
//   - an exact compatible healthy idle container in the app's active generation
//     is reserved for reuse;
//   - otherwise an existing app-pool capacity slot plus either a free counted
//     warm slot (or unbounded warm budget) is reserved for a create;
//   - otherwise, only when AllowReplacement is set, a healthy idle container is
//     reversibly reserved as a replacement candidate (staying idle and intact
//     until Execute runs post-claim);
//   - otherwise the attempt reports ReplacementRequired, TemporaryUnavailable
//     (with a Wake token), Closed, or Invalidated.
//
// Locking: TryReserveExecution acquires warmMu -> cache.mu and holds at most one
// pool.mu at a time, never holding warmMu while taking any other lock outside
// this fixed order. It never invokes a callback while holding any runtime lock.
func (m *Manager) TryReserveExecution(req ExecutionReservationRequest) ExecutionTryResult {
	return m.tryReserveExecutionOnce(req)
}

func (m *Manager) tryReserveExecutionOnce(req ExecutionReservationRequest) ExecutionTryResult {
	if m == nil || m.containers == nil {
		return ExecutionTryResult{Outcome: ExecutionClosed}
	}
	cc := m.containers

	cc.warmMu.Lock()
	cc.mu.Lock()
	cc.lazyInit()
	cc.lazyInitWarmLocked()
	warmCh := cc.warmNotify

	if cc.closed || cc.warmClosed {
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionClosed,
			Wake:    ExecutionWakeToken{warm: warmCh},
		}
	}
	if cc.removedApps[req.App] {
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionClosed,
			Wake:    ExecutionWakeToken{warm: warmCh},
		}
	}

	if p := cc.pools[req.App]; p != nil {
		return cc.tryReserveExistingPoolLocked(req, p, warmCh)
	}
	return cc.tryReserveNewPoolLocked(req, warmCh)
}

// tryReserveExistingPoolLocked performs the reservation attempt for an existing
// app pool. The caller holds cc.warmMu and cc.mu, and the warm notification
// captured before the check is warmCh.
func (cc *containerCache) tryReserveExistingPoolLocked(
	req ExecutionReservationRequest, p *appPool, warmCh chan struct{},
) ExecutionTryResult {
	p.mu.Lock()
	wake := ExecutionWakeToken{warm: warmCh, pool: p.notify}
	if p.closed || p.removing {
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{Outcome: ExecutionClosed, Wake: wake}
	}
	if imageRetired(cc.retiredImages, req.Image) ||
		p.versionRetired(req.Image, req.Config) {
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{Outcome: ExecutionInvalidated, Wake: wake}
	}

	if pc := p.reusableIdleLocked(req.Image, req.Config); pc != nil {
		permit := newCandidatePermit(cc, p, pc)
		pc.reservedBy = permit
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionReservedReuse,
			Reservation: &ExecutionReservation{
				cc:      cc,
				pool:    p,
				app:     req.App,
				image:   req.Image,
				config:  req.Config,
				outcome: ExecutionReservedReuse,
				permit:  permit,
			},
		}
	}
	if req.Mode == ExecutionAdmitReuseOnly {
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionReuseUnavailable,
			Wake:    wake,
		}
	}

	capacityAvailable := p.usedLocked() < p.max
	warmUnbounded := cc.maxWarm <= 0
	warmRoom := !warmUnbounded && cc.warmCount < cc.maxWarm

	// Free app capacity with available global warm capacity: reserve both.
	if capacityAvailable && (warmUnbounded || warmRoom) {
		p.creating++
		p.publishPoolGaugesLocked()
		var permit *WarmPermit
		if warmRoom {
			cc.warmCount++
			cc.publishWarmGaugesLocked()
			permit = &WarmPermit{cc: cc, held: true}
		}
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionReservedCreate,
			Reservation: &ExecutionReservation{
				cc:               cc,
				pool:             p,
				app:              req.App,
				image:            req.Image,
				config:           req.Config,
				outcome:          ExecutionReservedCreate,
				permit:           permit,
				ownsPoolCapacity: true,
			},
		}
	}

	// No free app capacity, but warm capacity is available/unbounded: reclaim
	// one target active idle container from the superseding generation by
	// reserving it reversibly as capacity that Execute removes post-claim.
	if !capacityAvailable && (warmUnbounded || warmRoom) {
		if pc := p.reclaimableActiveIdleLocked(req, false); pc != nil {
			reclaimPermit := newReclaimCandidatePermit(cc, p, pc)
			pc.reservedBy = reclaimPermit
			var permit *WarmPermit
			if warmRoom {
				cc.warmCount++
				cc.publishWarmGaugesLocked()
				permit = &WarmPermit{cc: cc, held: true}
			}
			p.mu.Unlock()
			cc.mu.Unlock()
			cc.warmMu.Unlock()
			return ExecutionTryResult{
				Outcome: ExecutionReservedCreate,
				Reservation: &ExecutionReservation{
					cc:            cc,
					pool:          p,
					app:           req.App,
					image:         req.Image,
					config:        req.Config,
					outcome:       ExecutionReservedCreate,
					permit:        permit,
					reclaimPermit: reclaimPermit,
				},
			}
		}
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{Outcome: ExecutionTemporarilyUnavailable, Wake: wake}
	}

	// The global warm budget is at its bound. A replacement candidate is needed
	// to admit a fresh container.
	if !req.allowsReplacement() {
		var exists bool
		if capacityAvailable {
			p.mu.Unlock()
			exists = cc.hasGlobalReplacementCandidateLocked()
		} else {
			exists = p.reclaimableActiveIdleLocked(req, true) != nil
			p.mu.Unlock()
		}
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		if exists {
			return ExecutionTryResult{Outcome: ExecutionReplacementRequired, Wake: wake}
		}
		return ExecutionTryResult{Outcome: ExecutionTemporarilyUnavailable, Wake: wake}
	}

	if !capacityAvailable {
		// At app capacity and warm bound: only a target active idle candidate can
		// both transfer its counted warm slot and free the required app slot.
		pc := p.reclaimableActiveIdleLocked(req, true)
		if pc == nil {
			p.mu.Unlock()
			cc.mu.Unlock()
			cc.warmMu.Unlock()
			return ExecutionTryResult{Outcome: ExecutionTemporarilyUnavailable, Wake: wake}
		}
		permit := newCandidatePermit(cc, p, pc)
		pc.reservedBy = permit
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionReservedReplace,
			Reservation: &ExecutionReservation{
				cc:      cc,
				pool:    p,
				app:     req.App,
				image:   req.Image,
				config:  req.Config,
				outcome: ExecutionReservedReplace,
				permit:  permit,
			},
		}
	}

	// Free app capacity and warm bound: reserve the target app-pool capacity
	// FIRST so another acquire cannot consume the slot while the candidate scan
	// drops the target pool lock, then find one global idle candidate. Holding
	// the target reservation makes this a single atomic decision with no
	// rollback/revalidation retry loop.
	p.creating++
	p.publishPoolGaugesLocked()
	p.mu.Unlock()
	permit := cc.reserveGlobalReplacementCandidateLocked(req)
	if permit == nil {
		// Roll back the app capacity reservation and capture the fresh pool wake
		// under the same pool lock, after our own rollback signal. No other pool
		// operation can change state between the signal and the capture, so the
		// returned token is open (never self-triggered) and cannot miss a later
		// release.
		p.mu.Lock()
		p.creating--
		p.publishPoolGaugesLocked()
		p.signalLocked()
		poolWake := p.notify
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionTemporarilyUnavailable,
			Wake:    ExecutionWakeToken{warm: warmCh, pool: poolWake},
		}
	}
	cc.mu.Unlock()
	cc.warmMu.Unlock()
	return ExecutionTryResult{
		Outcome: ExecutionReservedReplace,
		Reservation: &ExecutionReservation{
			cc:               cc,
			pool:             p,
			app:              req.App,
			image:            req.Image,
			config:           req.Config,
			outcome:          ExecutionReservedReplace,
			permit:           permit,
			ownsPoolCapacity: true,
		},
	}
}

// tryReserveNewPoolLocked performs the reservation attempt for an app with no
// pool yet. The caller holds cc.warmMu and cc.mu; a new pool is created only on
// a successful outcome, so a failed attempt leaves no empty pool behind.
func (cc *containerCache) tryReserveNewPoolLocked(
	req ExecutionReservationRequest, warmCh chan struct{},
) ExecutionTryResult {
	wake := ExecutionWakeToken{warm: warmCh}
	if imageRetired(cc.retiredImages, req.Image) {
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{Outcome: ExecutionInvalidated, Wake: wake}
	}
	if req.Mode == ExecutionAdmitReuseOnly {
		// A brand-new app pool has no warm container to reuse; no capacity is
		// reserved or changed.
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionReuseUnavailable,
			Wake:    wake,
		}
	}
	warmUnbounded := cc.maxWarm <= 0
	warmRoom := !warmUnbounded && cc.warmCount < cc.maxWarm
	if warmUnbounded || warmRoom {
		var permit *WarmPermit
		if warmRoom {
			cc.warmCount++
			cc.publishWarmGaugesLocked()
			permit = &WarmPermit{cc: cc, held: true}
		}
		p := cc.poolForLocked(req.App, req.MaxConcurrency)
		p.mu.Lock()
		if p.closed || p.removing || p.versionRetired(req.Image, req.Config) {
			poolClosed := p.closed || p.removing
			p.mu.Unlock()
			if permit != nil {
				// The pool was closed/removed by a concurrent lifecycle action;
				// release the counted warm slot without signalling further.
				cc.warmCount--
				cc.publishWarmGaugesLocked()
				permit = nil
			}
			cc.mu.Unlock()
			cc.warmMu.Unlock()
			outcome := ExecutionInvalidated
			if poolClosed {
				outcome = ExecutionClosed
			}
			return ExecutionTryResult{Outcome: outcome, Wake: wake}
		}
		p.creating++
		p.publishPoolGaugesLocked()
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{
			Outcome: ExecutionReservedCreate,
			Reservation: &ExecutionReservation{
				cc:               cc,
				pool:             p,
				app:              req.App,
				image:            req.Image,
				config:           req.Config,
				outcome:          ExecutionReservedCreate,
				permit:           permit,
				ownsPoolCapacity: true,
			},
		}
	}

	if !req.allowsReplacement() {
		exists := cc.hasGlobalReplacementCandidateLocked()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		if exists {
			return ExecutionTryResult{Outcome: ExecutionReplacementRequired, Wake: wake}
		}
		return ExecutionTryResult{Outcome: ExecutionTemporarilyUnavailable, Wake: wake}
	}

	permit := cc.reserveGlobalReplacementCandidateLocked(req)
	if permit == nil {
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		return ExecutionTryResult{Outcome: ExecutionTemporarilyUnavailable, Wake: wake}
	}
	p := cc.poolForLocked(req.App, req.MaxConcurrency)
	p.mu.Lock()
	if p.closed || p.removing || p.versionRetired(req.Image, req.Config) {
		outcome := ExecutionInvalidated
		if p.closed || p.removing {
			outcome = ExecutionClosed
		}
		p.mu.Unlock()
		cc.mu.Unlock()
		cc.warmMu.Unlock()
		// Undo the probe's candidate reservation, then return a wake token
		// captured after the rollback so the caller can never spin on our own
		// rollback signal.
		permit.Release()
		return ExecutionTryResult{
			Outcome: outcome,
			Wake:    cc.freshExecutionWake(req),
		}
	}
	p.creating++
	p.publishPoolGaugesLocked()
	p.mu.Unlock()
	cc.mu.Unlock()
	cc.warmMu.Unlock()
	return ExecutionTryResult{
		Outcome: ExecutionReservedReplace,
		Reservation: &ExecutionReservation{
			cc:               cc,
			pool:             p,
			app:              req.App,
			image:            req.Image,
			config:           req.Config,
			outcome:          ExecutionReservedReplace,
			permit:           permit,
			ownsPoolCapacity: true,
		},
	}
}

// freshExecutionWake captures an up-to-date notification token for the target
// app without changing any reservation state. It is used only after a probe
// rollback so the caller's returned wake was captured after our own signal.
func (cc *containerCache) freshExecutionWake(
	req ExecutionReservationRequest,
) ExecutionWakeToken {
	cc.warmMu.Lock()
	defer cc.warmMu.Unlock()
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.lazyInit()
	cc.lazyInitWarmLocked()
	wake := ExecutionWakeToken{warm: cc.warmNotify}
	if p := cc.pools[req.App]; p != nil {
		p.mu.Lock()
		wake.pool = p.notify
		p.mu.Unlock()
	}
	return wake
}

// reusableIdleLocked returns a healthy, unreserved idle container from the
// active generation matching the exact requested version. It must be called
// with p.mu held.
func (p *appPool) reusableIdleLocked(image, config string) *pooledContainer {
	if p.active == nil || !p.active.matches(image, config) {
		return nil
	}
	for i := len(p.active.idle) - 1; i >= 0; i-- {
		pc := p.active.idle[i]
		if pc.retired || pc.reservedBy != nil || pc.c.dead() ||
			!pc.matchesVersion(image, config) {
			continue
		}
		return pc
	}
	return nil
}

// reclaimableActiveIdleLocked picks one healthy unreserved idle container from
// the active generation that a request for req's version would discard anyway
// (the active generation is a different version). Removing it frees one regular
// app-pool capacity slot. requireWarm restricts the choice to containers with a
// counted global warm slot, which a replacement must transfer. It must be
// called with p.mu held.
func (p *appPool) reclaimableActiveIdleLocked(
	req ExecutionReservationRequest, requireWarm bool,
) *pooledContainer {
	if p.active == nil || p.active.matches(req.Image, req.Config) {
		return nil
	}
	for i := len(p.active.idle) - 1; i >= 0; i-- {
		pc := p.active.idle[i]
		if pc.retired || pc.reservedBy != nil || pc.c.dead() {
			continue
		}
		if requireWarm && pc.warm == nil {
			continue
		}
		return pc
	}
	return nil
}

// hasGlobalReplacementCandidateLocked reports whether any live pool holds a
// healthy unreserved counted idle container that can be reserved for
// replacement. The caller holds cc.mu; each pool lock is taken and released
// individually so no two pools are held at once.
func (cc *containerCache) hasGlobalReplacementCandidateLocked() bool {
	for _, p := range cc.pools {
		if cc.poolHasReplacementCandidateLocked(p) {
			return true
		}
	}
	return false
}

// replacementCandidate is one snapshot of an eligible idle container considered
// for a replacement reservation. The snapshot carries its idleSince so pools are
// compared without re-reading a live container outside its pool lock.
type replacementCandidate struct {
	pool       *appPool
	pc         *pooledContainer
	since      time.Time
	compatible bool
}

// poolHasReplacementCandidateLocked reports whether p holds one healthy
// unreserved idle container with a counted warm slot. The caller holds cc.mu,
// not p.mu.
func (cc *containerCache) poolHasReplacementCandidateLocked(p *appPool) bool {
	return p.bestReplacementCandidate(ExecutionReservationRequest{}) != nil
}

// reserveGlobalReplacementCandidateLocked selects and exclusively reserves one
// healthy unreserved counted idle container across every live pool: the oldest
// compatible candidate when one exists, otherwise the globally oldest eligible
// idle. It snapshots each pool independently and reserves the winner under its
// own lock, rescanning when a concurrent change invalidates the chosen
// candidate. Only one pool lock is held at a time.
func (cc *containerCache) reserveGlobalReplacementCandidateLocked(
	req ExecutionReservationRequest,
) *WarmPermit {
	for {
		var bestCompat *replacementCandidate
		var bestOldest *replacementCandidate
		for _, p := range cc.pools {
			cand := p.bestReplacementCandidate(req)
			if cand == nil {
				continue
			}
			if cand.compatible &&
				(bestCompat == nil || cand.since.Before(bestCompat.since)) {
				bestCompat = cand
			}
			if bestOldest == nil || cand.since.Before(bestOldest.since) {
				bestOldest = cand
			}
		}
		chosen := bestCompat
		if chosen == nil {
			chosen = bestOldest
		}
		if chosen == nil {
			return nil
		}
		if permit := cc.tryReserveReplacementCandidateLocked(
			chosen.pool, chosen.pc,
		); permit != nil {
			return permit
		}
	}
}

// tryReserveReplacementCandidateLocked reserves pc in p under p.mu when it is
// still an eligible idle container, or returns nil. The caller holds cc.mu.
func (cc *containerCache) tryReserveReplacementCandidateLocked(
	p *appPool, pc *pooledContainer,
) *WarmPermit {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.removing || pc == nil || pc.reservedBy != nil ||
		pc.retired || pc.c.dead() || pc.warm == nil ||
		!p.idleContainsLocked(pc) {
		return nil
	}
	permit := newCandidatePermit(cc, p, pc)
	pc.reservedBy = permit
	return permit
}

// bestReplacementCandidate returns one healthy unreserved idle container with a
// counted warm slot from p's active or draining generations, preferring a
// container for req's app/reference when req is populated. It takes p.mu.
func (p *appPool) bestReplacementCandidate(
	req ExecutionReservationRequest,
) *replacementCandidate {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.removing {
		return nil
	}
	var oldest *replacementCandidate
	var compat *replacementCandidate
	consider := func(gens []*generation, active bool) {
		for _, g := range gens {
			for _, pc := range g.idle {
				if pc.reservedBy != nil || pc.retired || pc.c.dead() ||
					pc.warm == nil {
					continue
				}
				cand := &replacementCandidate{
					pool: p, pc: pc, since: pc.idleSince,
				}
				if oldest == nil || cand.since.Before(oldest.since) {
					oldest = cand
				}
				if active && req.App != "" && p.name == req.App &&
					(req.Image == "" ||
						identityRef(pc.image) == identityRef(req.Image)) {
					cand.compatible = true
					if compat == nil || cand.since.Before(compat.since) {
						compat = cand
					}
				}
			}
		}
	}
	if p.active != nil {
		consider([]*generation{p.active}, true)
	}
	consider(p.draining, false)
	if compat != nil {
		return compat
	}
	return oldest
}
