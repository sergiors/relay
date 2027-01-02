package runner

import (
	"context"
	"time"

	"relay/internal/observability/metrics"
	"relay/internal/runtime"
)

// warmAdmitterResolver returns the runner's resolved warm-budget admitter, or
// nil when no currently published executor implements it (fake executors in
// tests, or an unbounded runtime). A positive result is cached; a miss is NOT,
// because the registry is live-swappable and an early empty or non-capable
// snapshot must not permanently disable pre-claim warm admission.
func (r *Runner) warmAdmitterResolver() runtime.WarmAdmitter {
	r.warmAdmitterMu.Lock()
	defer r.warmAdmitterMu.Unlock()
	if r.warmAdmitter != nil {
		return r.warmAdmitter
	}
	for _, pf := range r.reg.snapshot() {
		if adm, ok := pf.executor.(runtime.WarmAdmitter); ok {
			r.warmAdmitter = adm
			return adm
		}
	}
	return nil
}

// admitWarm pre-admits ctx against the worker-global warm-container budget
// (MAX_WARM_CONTAINERS) BEFORE a handler attempt is claimed, returning a context
// carrying the permit and whether admission succeeded. ok=false means every warm
// execution container is busy and none can be evicted within warmAdmitWait
// (backpressure): the caller MUST leave the work pending WITHOUT claiming a
// handler attempt, so no retry budget is charged. When the executor exposes no
// warm admitter (fake/in-process executors, an unbounded runtime) admission is
// unconditional and the context is returned unchanged.
//
// The permit is released by Manager.Execute when it is not consumed (an idle
// container was leased) or by the owning container on discard when it is; a
// caller that admits and then does not execute must release it, which the
// consume-aware WarmPermit.Release makes safe. This blocking form is retained
// for legacy admitters; coordinated execution uses WarmTryAdmitter when
// available. Tests may shorten its wait via r.warmWait.
func (r *Runner) admitWarm(ctx context.Context, pf *PreparedApp) (context.Context, bool) {
	adm := r.warmAdmitterResolver()
	if adm == nil {
		return ctx, true
	}
	wait := r.warmWait
	if wait <= 0 {
		wait = warmAdmitWait
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	var permit *runtime.WarmPermit
	var err error
	if reqAdm, ok := adm.(runtime.WarmRequestAdmitter); ok {
		req := runtime.WarmRequest{}
		if pf != nil {
			req.App = pf.fn.Name
			req.Image = toImage(pf)
			req.Concurrency = pf.fn.Template.Concurrency
		}
		permit, err = reqAdm.AcquireWarmPermitFor(waitCtx, req)
	} else {
		permit, err = adm.AcquireWarmPermit(waitCtx)
	}
	if err != nil {
		return ctx, false
	}
	return runtime.WithWarmPermit(ctx, permit), true
}

// reserveExecutionResources acquires invocation slots and warm capacity before
// a durable claim. Try-capable runtimes never park while holding one resource
// class and retry against one deadline for each configured wait.
func (r *Runner) reserveExecutionResources(
	ctx context.Context, pf *PreparedApp,
) (context.Context, func(), runtime.WarmDemandRegistration, bool, bool) {
	return r.reserveExecutionResourcesWithDemand(ctx, pf, nil)
}

func (r *Runner) reserveExecutionResourcesWithDemand(
	ctx context.Context, pf *PreparedApp, demand runtime.WarmDemandRegistration,
) (context.Context, func(), runtime.WarmDemandRegistration, bool, bool) {
	if lifecycleCancelled(ctx) {
		if demand != nil {
			demand.Release()
		}
		return ctx, nil, nil, false, false
	}
	adm := r.warmAdmitterResolver()
	if demand == nil {
		demand = beginWarmDemand(adm, pf)
	}
	transferDemand := false
	defer func() {
		if !transferDemand && demand != nil {
			demand.Release()
		}
	}()
	tryAdm, trySupported := adm.(runtime.WarmTryAdmitter)
	if adm == nil {
		releaseSlots, waited := r.reserveSlots(
			ctx, pf.fn.Name, pf.fn.Template.Concurrency)
		if releaseSlots == nil {
			return ctx, nil, nil, false, waited
		}
		return ctx, releaseSlots, nil, true, waited
	}
	if !trySupported {
		admissionCtx := r.withAdmissionDeadlines(ctx)
		budget := admissionDeadlinesFrom(admissionCtx)
		warmWaitCtx, cancelWarmWait := context.WithDeadline(admissionCtx, budget.warm)
		defer cancelWarmWait()
		waited := false
		for {
			warmCtx, warmOK := r.admitWarm(warmWaitCtx, pf)
			if !warmOK {
				return ctx, nil, nil, false, waited
			}
			permit := runtime.WarmPermitFrom(warmCtx)
			releaseSlots, slotWaited := r.reserveSlotsWithin(
				admissionCtx, pf.fn.Name, pf.fn.Template.Concurrency, 0)
			waited = waited || slotWaited
			if releaseSlots != nil {
				transferDemand = true
				warmCtx := runtime.WithWarmPermit(admissionCtx, permit)
				warmCtx = runtime.WithWarmDemandRegistration(warmCtx, demand)
				return warmCtx, releaseSlots, demand, true, waited
			}

			permit.Release()
			remainingSlotWait := time.Until(budget.slot)
			if remainingSlotWait <= 0 {
				return ctx, nil, nil, false, waited
			}
			releaseSlots, slotWaited = r.reserveSlotsWithin(
				admissionCtx, pf.fn.Name, pf.fn.Template.Concurrency, remainingSlotWait)
			waited = waited || slotWaited
			if releaseSlots == nil {
				return ctx, nil, nil, false, waited
			}
			releaseSlots()
		}
	}

	ctx = r.withAdmissionDeadlines(ctx)
	budget := admissionDeadlinesFrom(ctx)
	waited := false
	countedWarmWait := false

	for {
		if lifecycleCancelled(ctx) {
			return ctx, nil, nil, false, waited
		}
		remainingSlotWait := max(time.Until(budget.slot), 0)
		var permit *runtime.WarmPermit
		var notify <-chan struct{}
		var tryErr error
		var releaseSlots func()
		var acquired bool
		var slotWaited bool
		func() {
			releaseSlots, slotWaited = r.reserveSlotsWithin(
				ctx, pf.fn.Name, pf.fn.Template.Concurrency, remainingSlotWait)
			if releaseSlots == nil {
				return
			}
			transferSlots := false
			defer func() {
				if !transferSlots {
					releaseSlots()
				}
			}()

			req := runtime.WarmRequest{
				App: pf.fn.Name, Image: toImage(pf),
				Concurrency: pf.fn.Template.Concurrency,
			}
			warmTryCtx := runtime.WithWarmDemandRegistration(ctx, demand)
			permit, notify, tryErr = tryAdm.TryAcquireWarmPermitFor(warmTryCtx, req)
			if tryErr == nil && (permit != nil || notify == nil) {
				transferSlots = true
				acquired = true
			}
		}()
		waited = waited || slotWaited
		if releaseSlots == nil {
			return ctx, nil, nil, false, waited
		}
		if tryErr != nil {
			permit.Release()
			return ctx, nil, nil, false, waited
		}
		if acquired {
			transferDemand = true
			warmCtx := runtime.WithWarmPermit(ctx, permit)
			warmCtx = runtime.WithWarmDemandRegistration(warmCtx, demand)
			return warmCtx, releaseSlots, demand, true, waited
		}

		if !countedWarmWait {
			countedWarmWait = true
			waited = true
			r.metrics.Inc(metrics.MetricRuntimeWarmWaits)
		}
		remainingWarmWait := time.Until(budget.warm)
		if remainingWarmWait <= 0 {
			return ctx, nil, nil, false, waited
		}
		timer := time.NewTimer(remainingWarmWait)
		select {
		case <-notify:
			stopAdmissionTimer(timer)
		case <-ctx.Done():
			stopAdmissionTimer(timer)
			return ctx, nil, nil, false, waited
		case <-timer.C:
			return ctx, nil, nil, false, waited
		}
	}
}

func beginWarmDemand(
	adm runtime.WarmAdmitter, pf *PreparedApp,
) runtime.WarmDemandRegistration {
	registrar, ok := adm.(runtime.WarmDemandRegistrar)
	if !ok || pf == nil {
		return nil
	}
	return registrar.BeginWarmDemand(runtime.WarmRequest{
		App:         pf.fn.Name,
		Image:       toImage(pf),
		Concurrency: pf.fn.Template.Concurrency,
	})
}

type admissionDeadlines struct {
	slot time.Time
	warm time.Time
}

type admissionDeadlinesContextKey struct{}

type contextWithoutAdmissionDeadlines struct {
	context.Context
}

func (ctx contextWithoutAdmissionDeadlines) Value(key any) any {
	if _, ok := key.(admissionDeadlinesContextKey); ok {
		return nil
	}
	return ctx.Context.Value(key)
}

func admissionDeadlinesFrom(ctx context.Context) admissionDeadlines {
	deadlines, _ := ctx.Value(admissionDeadlinesContextKey{}).(admissionDeadlines)
	return deadlines
}

func (r *Runner) withAdmissionDeadlines(ctx context.Context) context.Context {
	if _, ok := ctx.Value(admissionDeadlinesContextKey{}).(admissionDeadlines); ok {
		return ctx
	}
	warmWait := r.warmWait
	if warmWait <= 0 {
		warmWait = warmAdmitWait
	}
	return context.WithValue(ctx, admissionDeadlinesContextKey{}, admissionDeadlines{
		slot: time.Now().Add(r.slotWait),
		warm: time.Now().Add(warmWait),
	})
}

func (r *Runner) withAdmissionDeadline(ctx context.Context) (
	context.Context, context.CancelFunc,
) {
	ctx = r.withAdmissionDeadlines(ctx)
	budget := admissionDeadlinesFrom(ctx)
	deadline := budget.slot
	if budget.warm.After(deadline) {
		deadline = budget.warm
	}
	return context.WithDeadline(ctx, deadline)
}

func stopAdmissionTimer(timer *time.Timer) {
	if timer.Stop() {
		return
	}
	select {
	case <-timer.C:
	default:
	}
}
