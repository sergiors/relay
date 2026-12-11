package runner

import (
	"context"
	"errors"
	"fmt"
	"time"

	"relay/internal/runtime"
)

// AttemptOutcome classifies what the execution mechanics did for one handler
// attempt. It says nothing about settlement: the caller that owns the
// workload's admission (matching/availability, capacity, claim) must decide
// what to do with the result.
type AttemptOutcome uint8

const (
	// AttemptSucceeded means the handler ran and returned success.
	AttemptSucceeded AttemptOutcome = iota
	// AttemptFailed means preparation failed or the runtime returned an explicit
	// handler failure result. The result carries the cause.
	AttemptFailed
	// AttemptBackpressured means the runtime rejected container creation
	// because the warm budget saturated at create time. It is not a handler
	// failure and must not charge a retry, exhaustion, or failure metric.
	AttemptBackpressured
	// AttemptAmbiguous means dispatch returned without a definitive handler
	// result. The handler may have run; callers retain their existing settlement
	// and retry policy.
	AttemptAmbiguous
)

// AttemptRequest is the workload-neutral input to one handler attempt. The
// caller must have already resolved the workload and admitted it under its own
// authority: this type carries the chosen prepared app, its pinned image
// publication lease, and the execution identity. ExecuteAttempt never claims,
// releases, or settles any of that state.
//
// A future orchestration package can obtain App and Lease together from
// Runner.Registry().Acquire(name), which pins the published image atomically,
// and must release the lease after the app's last attempt. The broker paths
// additionally set the package-private trace lineage, which an external caller
// leaves zero.
type AttemptRequest struct {
	App            *PreparedApp
	Handler        string
	Payload        []byte
	Lease          *runtime.ImageLease
	RunMeta        runtime.RunMeta
	HandlerContext runtime.HandlerContext

	// trace is the confirmed claim's trace lineage. It stays package-private
	// because only the broker-backed runner paths have one.
	trace invocationTrace
}

// AttemptResult is the execution outcome of one attempt, deliberately separate
// from settlement. Duration covers only the handler dispatch (it is zero when
// preparation failed); the caller records success/failure metrics and, when it
// holds a claim, applies MarkComplete, RecordFailure, or MarkExhausted.
type AttemptResult struct {
	Outcome     AttemptOutcome
	Err         error
	Panicked    bool
	PanicValue  any
	Duration    time.Duration
	Preparation bool
}

// ExecuteAttempt runs one already-admitted handler attempt inside the caller's
// open wall scope: it resolves per-invocation env/secrets, stamps the
// workload's diagnostic and handler-visible identity, and dispatches through
// the panic boundary. It returns a classified result and performs no
// settlement.
//
// The caller must hold an Admission and its workload's authority before calling:
//   - concurrency and warm-budget admission, with Admission.Context() supplied;
//   - an invocation wall deadline opened with invocationExecutionContext (the
//     broker paths open it immediately after the claim);
//   - a pinned image publication lease when the app has one; and
//   - any durable claim, for broker-backed work.
//
// ExecuteAttempt enforces the admission inputs it can observe: the app must be
// present, available, and fully prepared, the handler must be non-empty, and an
// app that still owns a publication lease requires the caller's pinned share.
// It cannot verify capacity or claim ownership, so an unclaimed or unauthorized
// invocation must never reach it. Settlement always stays with the caller.
func (r *Runner) ExecuteAttempt(
	ctx context.Context, req AttemptRequest,
) AttemptResult {
	if !consumeAdmission(ctx) {
		return AttemptResult{Outcome: AttemptFailed, Err: errors.New("runner: attempt requires a live, unused admission"), Preparation: true}
	}
	if err := checkAttemptRequest(req); err != nil {
		return AttemptResult{
			Outcome:     AttemptFailed,
			Err:         err,
			Preparation: true,
		}
	}

	extraEnv, err := r.resolveInvocationExtraEnv(ctx, req.App.fn.Template)
	if err != nil {
		return AttemptResult{
			Outcome:     AttemptFailed,
			Err:         err,
			Preparation: true,
		}
	}

	invokeCtx := runtime.WithRunMeta(ctx, req.RunMeta)
	invokeCtx = runtime.WithHandlerContext(invokeCtx, req.HandlerContext)

	start := time.Now()
	panicked, panicValue, err := r.runInvocation(
		req.App, invokeCtx, req.Handler, req.Payload, extraEnv, req.Lease,
		req.trace,
	)
	result := AttemptResult{
		Outcome:    AttemptSucceeded,
		Err:        err,
		Panicked:   panicked,
		PanicValue: panicValue,
		Duration:   time.Since(start),
	}
	switch {
	case err == nil:
	case warmSaturated(err):
		result.Outcome = AttemptBackpressured
	case isHandlerFailure(err), isInfrastructureFailure(err):
		result.Outcome = AttemptFailed
	default:
		result.Outcome = AttemptAmbiguous
	}
	return result
}

func isHandlerFailure(err error) bool {
	var handlerErr *runtime.HandlerError
	return errors.As(err, &handlerErr)
}

func isInfrastructureFailure(err error) bool {
	var infrastructureErr *runtime.InfrastructureError
	return errors.As(err, &infrastructureErr)
}

// checkAttemptRequest enforces the observable admission inputs of an attempt.
func checkAttemptRequest(req AttemptRequest) error {
	if req.App == nil {
		return errors.New("runner: attempt requires an admitted app")
	}
	if !req.App.available {
		return fmt.Errorf("runner: app %q is unavailable", req.App.fn.Name)
	}
	if req.App.fn.Template == nil {
		return fmt.Errorf("runner: app %q has no template", req.App.fn.Name)
	}
	if req.App.prepared == nil {
		return fmt.Errorf("runner: app %q has no prepared image", req.App.fn.Name)
	}
	if req.App.executor == nil {
		return fmt.Errorf("runner: app %q has no executor", req.App.fn.Name)
	}
	if req.Handler == "" {
		return errors.New("runner: attempt requires a handler")
	}
	if req.App.lease != nil && req.Lease == nil {
		return fmt.Errorf(
			"runner: app %q attempt requires a pinned image lease", req.App.fn.Name)
	}
	return nil
}
