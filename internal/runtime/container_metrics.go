package runtime

import (
	"context"
	"time"

	"relay/internal/observability/metrics"
)

// This file holds the warm-container pool's observability wiring. It is the
// ONLY bridge between the pool's authoritative state (container_cache.go) and
// the metrics.Registry; the pool itself never inspects labels or names.
//
// Update discipline:
//   - The state GAUGES (runtime_containers, runtime_pool_capacity) are read
//     from the pool's own counts and published while the pool lock is held, so
//     concurrent transitions write in lock order and a stale count can never
//     win the last write.
//   - The monotonic COUNTERS and the acquire HISTOGRAM are recorded at the
//     event site and are order-independent.
//   - A pool that is being REMOVED (or was detached from the cache by
//     reactivation) is a permanent metric tombstone: every writer checks
//     `p.removing` under the pool lock, so a late release/teardown from a
//     draining container can never recreate or clobber the series that
//     containerCache.removeApp deleted. The delete itself runs in the same
//     critical section (cc.mu + p.mu) that sets `removing`, which is what makes
//     the check-and-write atomic with the deletion: a writer is either entirely
//     before the delete (and its series are deleted) or entirely after (and it
//     observes the tombstone and writes nothing).
//
// All recording is nil-safe: a nil registry (metrics disabled) or a nil cache
// makes every method a no-op.

// PoolSnapshot is a point-in-time view of one app's warm container pool,
// returned by Manager.PoolSnapshot. It is deliberately a plain value: the live
// gauges (Capacity/Containers/Busy/Idle/Starting) come from the pool's
// authoritative state, and the cumulative counters come from the metrics
// registry. The LIVE gauges are NOT persisted to PostgreSQL (a persisted live gauge
// would go stale); only the cumulative counters are persisted (see
// state.AppStats), so a standalone CLI can render them without the
// worker's memory. It is a live, worker-local view.
type PoolSnapshot struct {
	App string
	// Capacity is the pool's regular bound (the app's resolved
	// concurrency). Transient throwaway containers are NOT charged against it,
	// so Containers may briefly exceed Capacity while stale retired-image
	// requests are being served (see Busy).
	Capacity int
	// Containers is the number of live pooled containers, i.e. Busy + Idle.
	// Busy includes transient throwaway containers serving a stale
	// retired-image request, so Containers counts every real container the pool
	// currently owns, and may exceed Capacity while such throwaways run. This
	// matches countsLocked (and therefore the runtime_containers gauges).
	Containers int
	// Busy and Idle split Containers by lease state. Busy counts every leased
	// container: the active/draining generations' busy containers plus
	// transient throwaways. Idle counts regular idle containers only (a
	// throwaway is never idle: it is leased for exactly one invocation).
	Busy int
	Idle int
	// Starting is the number of in-flight starts (capacity reservations): lazy
	// active-generation starts plus transient throwaway starts.
	Starting int
	// WarmAcquires counts successful acquires served by an existing idle
	// container; ColdStarts counts acquires that created a fresh container
	// (including a transient throwaway).
	WarmAcquires int64
	ColdStarts   int64
	// Discarded counts containers discarded by the pool (any reason).
	Discarded int64
}

// snapshot returns a point-in-time view of name's pool. ok is false when no
// pool exists for the app (never warmed, or already removed) and also while
// a pool is mid-removal (a removing/detached pool is a metric tombstone: it owns
// no observable series and must not be reported as live). reg is the optional
// metrics registry the cumulative counters are read from (nil is safe: the
// counters read as zero).
func (cc *containerCache) snapshot(name string, reg *metrics.Registry) (PoolSnapshot, bool) {
	if cc == nil {
		return PoolSnapshot{}, false
	}
	cc.mu.Lock()
	p := cc.pools[name]
	cc.mu.Unlock()
	if p == nil {
		return PoolSnapshot{}, false
	}
	p.mu.Lock()
	if p.removing {
		p.mu.Unlock()
		return PoolSnapshot{}, false
	}
	idle, busy, starting := p.countsLocked()
	s := PoolSnapshot{
		App:      name,
		Capacity: p.max,
		Busy:     busy,
		Idle:     idle,
		Starting: starting,
	}
	p.mu.Unlock()
	s.Containers = s.Busy + s.Idle
	s.WarmAcquires, s.ColdStarts, s.Discarded = reg.RuntimePoolCounters(name)
	return s, true
}

// countsLocked returns the pool's current container counts. It must be called
// with p.mu held. It is the SINGLE source for both the runtime_containers gauges
// and PoolSnapshot, so the two can never disagree:
//   - idle: regular idle containers (active + draining generations). A transient
//     throwaway is never idle — it is leased for exactly one invocation.
//   - busy: every leased container, i.e. active/draining busy PLUS transient
//     throwaways. It is therefore possible for busy (and Containers = busy+idle)
//     to momentarily exceed max while stale retired-image requests run; that is
//     deliberate — throwaways are real containers and are counted as such.
//   - starting: in-flight starts (regular lazy starts + transient starts).
func (p *appPool) countsLocked() (idle, busy, starting int) {
	starting = p.creating + p.transientCreating
	if p.active != nil {
		idle += len(p.active.idle)
		busy += len(p.active.busy)
	}
	for _, g := range p.draining {
		idle += len(g.idle)
		busy += len(g.busy)
	}
	busy += len(p.transient)
	return idle, busy, starting
}

// publishPoolGaugesLocked sets the app's container gauges to the pool's
// current counts. It must be called with p.mu held so the full-count snapshot is
// published atomically with respect to other transitions, and so the last write
// is always the newest state.
//
// A pool that is being REMOVED does not publish: its app's runtime pool
// series are deleted by Manager.RemoveApp (and a late release from a
// detached draining pool must never resurrect or clobber a reactivated
// app's gauges). A CLOSED pool has torn every container down, so all three
// gauges are zeroed.
func (p *appPool) publishPoolGaugesLocked() {
	cache := p.cache
	if cache == nil || cache.metrics == nil {
		return
	}
	// p.removing is the pool's removal tombstone (see the file comment): a
	// removing/detached pool must never (re)create the app's gauges.
	if p.removing {
		return
	}
	var idle, busy, starting int
	if !p.closed {
		idle, busy, starting = p.countsLocked()
	}
	fn := metrics.Label{Name: "app", Value: p.name}
	cache.metrics.SetGaugeLabels(metrics.MetricRuntimeContainers,
		[]metrics.Label{fn, {Name: "state", Value: metrics.RuntimeStateIdle}}, float64(idle))
	cache.metrics.SetGaugeLabels(metrics.MetricRuntimeContainers,
		[]metrics.Label{fn, {Name: "state", Value: metrics.RuntimeStateBusy}}, float64(busy))
	cache.metrics.SetGaugeLabels(metrics.MetricRuntimeContainers,
		[]metrics.Label{fn, {Name: "state", Value: metrics.RuntimeStateStarting}}, float64(starting))
}

// publishPoolCapacity sets the app's pool-capacity gauge. It takes the pool
// lock so it is safe to call once the pool is shared through the cache map (a
// concurrent setAppConcurrency may be mutating p.max); it is used at
// registration. A pool created after the cache was closed, or one already marked
// removing (a detached pool is never registered), publishes nothing.
func (p *appPool) publishPoolCapacity() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publishPoolCapacityLocked()
}

// publishPoolCapacityLocked sets the app's pool-capacity gauge to the
// pool's CURRENT max. It must be called with p.mu held, so a resize and its
// gauge write are atomic with respect to the pool's other transitions and the
// gauge always reflects the authoritative bound (the same p.max acquisition,
// PoolSnapshot, and the socket read).
func (p *appPool) publishPoolCapacityLocked() {
	if p.cache == nil || p.cache.metrics == nil || p.closed || p.removing {
		return
	}
	p.cache.metrics.SetGaugeLabels(metrics.MetricRuntimePoolCapacity,
		[]metrics.Label{{Name: "app", Value: p.name}}, float64(p.max))
}

// recordDiscard counts exactly one discard of pc. The reason is resolved from
// the container's own recorded reason when it tore itself down
// (timeout/process_exit/protocol_error via executionContainer, or the poison
// path's protocol_error), falling back to the pool-supplied reason for
// pool-initiated teardown (image_changed/shutdown/app_removed/idle_timeout/
// concurrency_shrink).
// sync.Once on the pooled wrapper guarantees a container is counted once even
// when several teardown paths race.
//
// It takes p.mu to make the removal-tombstone check atomic with the write: a
// late release from a removed/detached pool must not recreate the series that
// removeApp deleted (see the file comment). It is called without p.mu held.
func (p *appPool) recordDiscard(pc *pooledContainer, fallback string) {
	cache := p.cache
	if cache == nil || cache.metrics == nil || pc == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// Removal tombstone: a removing/detached pool owns no observable series.
	if p.removing {
		return
	}
	fn := p.name
	pc.discardOnce.Do(func() {
		reason := fallback
		if r := pc.c.discardReason(); r != "" {
			reason = r
		}
		if reason == "" {
			// Defensive: a container that died without recording a reason (only
			// reachable through a fake/injected container) is reported as a
			// protocol error rather than inventing a new reason.
			reason = reasonProtocolError
		}
		cache.metrics.IncLabels(metrics.MetricRuntimeContainerDiscards, []metrics.Label{
			{Name: "app", Value: fn},
			{Name: "reason", Value: reason},
		})
	})
}

// discardContainer tears pc down (idempotently) and records the discard metric
// exactly once, using the container's own reason when it already died. It is the
// single disposal helper every pool path funnels through, so no discard can be
// missed or double-counted. Its context is background; production pool paths
// reserve a normal Manager operation BEFORE removing the container (see
// reserveDiscard/discardReserved) and use discardContainerContext with that
// operation context; discardContainer remains for callers that hold no
// reservation (the acquire-internal settle path, which is itself inside an
// admitted operation, and tests).
func (p *appPool) discardContainer(pc *pooledContainer, reason string) {
	p.discardContainerContext(context.Background(), pc, reason)
}

// discardContainerContext is discardContainer with a caller-supplied bound: a
// context-aware container (the production executionContainer) observes ctx in
// its kill/remove, so a shutdown teardown is cancelled promptly. Metric
// recording is identical. It also releases the container's global warm-budget
// reservation (MAX_WARM_CONTAINERS) exactly once — but ONLY when the physical
// container is confirmed gone (removed, already absent, or dead with known
// cleanup). It reports whether THIS call freed the slot. A genuine removal
// failure leaves the container possibly alive, so its counted slot stays
// reserved and the container is registered for the maintenance retry until
// removal is confirmed; a fresh container is never admitted on phantom
// capacity, and a later invocation must travel the warm
// saturation/backpressure path rather than over-committing.
//
// The teardown is always attempted, even for a container that already reports
// dead: dead() includes a fatal channel failure observed BEFORE any teardown
// claim, and once normal admission has closed the container's own self-discard is
// refused, so "dead" does NOT imply an owner is already tearing it down. The
// container's claimDiscard CAS keeps the attempt idempotent — an in-flight or
// completed teardown makes this a no-op — and an unowned one is claimed here, so
// the removal-confirmation wait below always has an owner that can close it.
func (p *appPool) discardContainerContext(
	ctx context.Context, pc *pooledContainer, reason string,
) bool {
	if pc == nil {
		return false
	}
	discardOnContext(pc.c, ctx, reason)
	confirmed := containerRemovalConfirmed(ctx, pc.c)
	adopted := false
	p.mu.Lock()
	if permit := pc.reservedBy; permit != nil {
		adopted = p.resolveReservedDiscardLocked(pc, permit, confirmed)
		if adopted {
			// The reserved slot now belongs to the permit without changing
			// warmCount; suppress this container's own slot release.
			pc.warmOnce.Do(func() {})
		}
	}
	p.mu.Unlock()
	released := false
	if confirmed && !adopted {
		released = pc.releaseContainerWarmSlot()
	}
	if !confirmed && !adopted && pc.warm != nil {
		p.cache.addPendingRemoval(p, pc, reason)
	}
	p.recordDiscard(pc, reason)
	return released
}

// addPendingRemoval records a pooled container with a counted warm slot whose
// teardown did not confirm physical removal so the existing maintenance tick can
// retry it. The container's warm slot stays counted until a retry confirms
// removal.
func (cc *containerCache) addPendingRemoval(
	p *appPool, pc *pooledContainer, reason string,
) {
	if cc == nil || pc == nil {
		return
	}
	cc.pendingRemovalMu.Lock()
	if cc.pendingRemovals == nil {
		cc.pendingRemovals = make(map[*pooledContainer]pendingRemoval)
	}
	if _, exists := cc.pendingRemovals[pc]; !exists {
		cc.pendingRemovals[pc] = pendingRemoval{pool: p, pc: pc, reason: reason}
	}
	cc.pendingRemovalMu.Unlock()
}

// takePendingRemovals removes and returns every pending retry, so concurrent
// maintenance passes never attempt the same container twice.
func (cc *containerCache) takePendingRemovals() []pendingRemoval {
	cc.pendingRemovalMu.Lock()
	defer cc.pendingRemovalMu.Unlock()
	if len(cc.pendingRemovals) == 0 {
		return nil
	}
	items := make([]pendingRemoval, 0, len(cc.pendingRemovals))
	for _, it := range cc.pendingRemovals {
		items = append(items, it)
	}
	cc.pendingRemovals = make(map[*pooledContainer]pendingRemoval)
	return items
}

// requeuePendingRemovals returns still-unconfirmed items to the pending set.
func (cc *containerCache) requeuePendingRemovals(items []pendingRemoval) {
	if len(items) == 0 {
		return
	}
	cc.pendingRemovalMu.Lock()
	if cc.pendingRemovals == nil {
		cc.pendingRemovals = make(map[*pooledContainer]pendingRemoval)
	}
	for _, it := range items {
		if it.pc != nil {
			if _, exists := cc.pendingRemovals[it.pc]; !exists {
				cc.pendingRemovals[it.pc] = it
			}
		}
	}
	cc.pendingRemovalMu.Unlock()
}

// retryPendingRemovals runs one maintenance retry pass over unconfirmed
// pending removals, admitting a single normal Manager operation for the batch so
// shutdown joins it through drainNormal. A container is requeued when its retry
// still cannot confirm removal; its warm slot is released only on confirmation.
func (cc *containerCache) retryPendingRemovals(ctx context.Context) {
	items := cc.takePendingRemovals()
	if len(items) == 0 {
		return
	}
	op, ok := cc.reserveDiscard(ctx)
	if !ok {
		cc.requeuePendingRemovals(items)
		return
	}
	defer op.release()
	for _, it := range items {
		if !it.pool.retryPendingRemovalContext(op.ctx, it.pc, it.reason) {
			cc.requeuePendingRemovals([]pendingRemoval{it})
		}
	}
}

// retryPendingRemovalsAtClose makes one bounded teardown-phase attempt for any
// removals still unconfirmed when the manager closes, without normal admission.
func (cc *containerCache) retryPendingRemovalsAtClose(ctx context.Context) {
	for _, it := range cc.takePendingRemovals() {
		it.pool.retryPendingRemovalContext(ctx, it.pc, it.reason)
	}
}

// retryPendingRemovalContext re-attempts physical removal of one pending
// container and releases its warm slot only when removal is confirmed. It
// reports whether removal is now confirmed.
func (p *appPool) retryPendingRemovalContext(
	ctx context.Context, pc *pooledContainer, reason string,
) bool {
	if pc == nil {
		return true
	}
	if !containerRemovalConfirmed(ctx, pc.c) {
		if r, ok := pc.c.(removalRetrier); ok {
			r.retryRemoval(ctx)
		} else {
			discardOnContext(pc.c, ctx, reason)
		}
	}
	if !containerRemovalConfirmed(ctx, pc.c) {
		return false
	}
	pc.releaseContainerWarmSlot()
	p.recordDiscard(pc, reason)
	return true
}

// discardReaped disposes the containers an acquire removed from the idle list
// or discarded on a transition. It runs outside the pool lock and, like the
// acquire it belongs to, inside that acquire's admitted Manager operation, so its
// teardown is tracked by the operation counter and joined by drainNormal. Its
// context is deliberately context.Background: the reaped containers are already
// removed from the pool, so a cancelled acquire must still finish (or confirm)
// their teardown rather than abandon it — the (rare) wait for an in-flight
// self-teardown to report its removal outcome and each Docker call are separately
// bounded by containerOpTimeout, so this cannot block forever. Dead containers
// are still recorded (their own path tore them down, e.g. process_exit while
// idle); the teardown attempt is idempotent, so it is a no-op when that path
// already claimed it.
func (p *appPool) discardReaped(ctx context.Context, reaped []*pooledContainer) {
	for _, pc := range reaped {
		reason := pc.retireReason
		if reason == "" {
			reason = reasonImageChanged
		}
		p.discardContainerContext(ctx, pc, reason)
	}
}

// recordAcquireLocked counts one SUCCESSFUL acquire and observes its end-to-end
// duration (from acquire entry, including any capacity wait) under the app.
// Failures, cancellations, and waits that never acquire are never observed; the
// acquire is classified warm (existing idle leased) or cold (a fresh container
// was started, including a transient throwaway). It must be called with p.mu
// held, so the removal tombstone check and the write are atomic with a
// concurrent removeApp (which sets p.removing under p.mu).
func (p *appPool) recordAcquireLocked(outcome string, d time.Duration) {
	if p.cache == nil || p.cache.metrics == nil {
		return
	}
	if p.removing {
		return
	}
	fn := metrics.Label{Name: "app", Value: p.name}
	p.cache.metrics.IncLabels(metrics.MetricRuntimeContainerAcquires,
		[]metrics.Label{fn, {Name: "outcome", Value: outcome}})
	p.cache.metrics.ObserveDurationLabels(metrics.MetricRuntimeContainerAcquireDuration,
		[]metrics.Label{fn}, d)
}

// recordWaitLocked counts one acquire that had to block at the pool bound. It is
// a contention proxy mirroring concurrency_waits_total at the pool layer. It
// must be called with p.mu held (removal tombstone: see recordAcquireLocked).
func (p *appPool) recordWaitLocked() {
	if p.cache == nil || p.cache.metrics == nil {
		return
	}
	if p.removing {
		return
	}
	p.cache.metrics.IncLabels(metrics.MetricRuntimeContainerWaits,
		[]metrics.Label{{Name: "app", Value: p.name}})
}
