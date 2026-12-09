package runtime

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
)

// Relay-owned bounds that are deliberately separate from an app's handler
// timeout. Preparing an invocation (capacity acquisition, image resolution,
// container create/start, execution-channel readiness/authentication) is
// Relay's responsibility, so a slow Docker daemon or a cold start must not eat
// into the wall time the handler itself is granted.
const (
	// InfrastructurePreparationTimeout bounds the whole Relay-owned preparation
	// sequence that precedes a handler invocation. The individual steps have
	// their own nested caps (for example the execution-channel readiness window);
	// this is the single overall bound that keeps their sum finite. It starts
	// when the invocation is dispatched to the runtime and ends when the runtime
	// is ready for the handler request frame.
	InfrastructurePreparationTimeout = 2 * time.Minute

	// invocationTeardownAllowance bounds the best-effort container teardown that
	// can follow a handler timeout (kill and remove are each capped by
	// containerOpTimeout). It is part of the invocation's wall-clock horizon so
	// the persisted claim protection covers teardown as well as preparation and
	// execution.
	invocationTeardownAllowance = 10 * time.Second
)

// ErrInfrastructureTimeout marks Relay-owned infrastructure preparation that
// exceeded its bounded deadline before the handler was dispatched. It is
// distinct from a handler timeout: the handler never ran because preparation
// did not complete, so the failure is an environment/readiness problem rather
// than handler wall time. The returned error still wraps
// context.DeadlineExceeded, so errors.Is(err, context.DeadlineExceeded) keeps
// working for callers that treat any deadline uniformly.
var ErrInfrastructureTimeout = errors.New(
	"infrastructure preparation timed out")

// InfrastructurePhase names the preparation step an InfrastructureError
// attributes its failure to.
type InfrastructurePhase string

// The preparation phases a failure can be attributed to, in execution order.
const (
	// PhaseAcquire covers pool capacity acquisition (including a cold start's
	// create/start/readiness, whose own errors keep their more specific phase).
	PhaseAcquire InfrastructurePhase = "acquire"
	// PhaseCreate covers image validation and Docker container creation.
	PhaseCreate InfrastructurePhase = "create"
	// PhaseStart covers Docker ContainerStart.
	PhaseStart InfrastructurePhase = "start"
	// PhaseReadiness covers control-network inspection and execution-channel
	// dial/readiness.
	PhaseReadiness InfrastructurePhase = "readiness"
	// PhaseHandshake covers execution-channel authentication.
	PhaseHandshake InfrastructurePhase = "handshake"
)

// InfrastructureError attributes a failed invocation preparation to the
// Relay-owned phase that failed. Its message is exactly the wrapped error's, so
// existing log/diagnostic text is preserved; Phase (and a wrapped
// ErrInfrastructureTimeout on a deadline) makes the cause machine-readable via
// errors.As / errors.Is.
type InfrastructureError struct {
	Phase InfrastructurePhase
	Err   error
}

func (e *InfrastructureError) Error() string {
	phase := string(e.Phase)
	switch e.Phase {
	case PhaseAcquire:
		phase = "container acquisition"
	case PhaseCreate:
		phase = "container create"
	case PhaseStart:
		phase = "container start"
	case PhaseReadiness:
		phase = "execution channel readiness"
	case PhaseHandshake:
		phase = "execution handshake"
	}
	return fmt.Sprintf("%s: %v", phase, e.Err)
}
func (e *InfrastructureError) Unwrap() error { return e.Err }

// infrastructureError wraps err with its preparation phase. A preparation
// deadline is additionally marked with ErrInfrastructureTimeout while still
// unwrapping to context.DeadlineExceeded. Lifecycle cancellation
// (context.Canceled) is left unattributed as a timeout: shutdown is not an
// infrastructure failure. An error that already names its phase is returned
// unchanged, so the innermost (most precise) phase wins.
func infrastructureError(phase InfrastructurePhase, err error) error {
	if err == nil {
		return nil
	}
	var attributed *InfrastructureError
	if errors.As(err, &attributed) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("%w: %w", ErrInfrastructureTimeout, err)
	}
	return &InfrastructureError{Phase: phase, Err: err}
}

// WithExecutionTimeout returns a child of ctx carrying the handler timeout the
// runtime must apply at dispatch. The context passed to Execute is the
// invocation's overall wall-clock scope (preparation plus handler); the runtime
// derives the handler's own deadline from this value immediately before it
// writes the request frame, so preparation never consumes handler wall time.
func WithExecutionTimeout(ctx context.Context, timeout time.Duration) context.Context {
	return context.WithValue(ctx, executionTimeoutKey{}, timeout)
}

// ExecutionTimeoutFrom returns the handler timeout carried on ctx and whether
// one was supplied. A direct caller that never went through the runner has no
// value, preserving the historical "the context is the whole deadline"
// behavior for embedding callers and tests.
func ExecutionTimeoutFrom(ctx context.Context) (time.Duration, bool) {
	timeout, ok := ctx.Value(executionTimeoutKey{}).(time.Duration)
	return timeout, ok && timeout > 0
}

// InvocationProtectionMargin is the Relay-owned allowance added to a handler
// timeout to form an invocation's claim-protection horizon. It covers bounded
// infrastructure preparation plus the teardown allowance. It is exported so the
// runner can persist a horizon that stays correct when a schedule admission
// adopts a descriptor pinned by another replica.
func InvocationProtectionMargin() time.Duration {
	return InfrastructurePreparationTimeout + invocationTeardownAllowance
}

// InvocationWallTimeout returns the bounded wall-clock horizon of one
// invocation: the handler timeout plus the bounded infrastructure preparation
// window and the teardown allowance. It is the deadline the runner applies to
// the executor context and the protection window it persists on the invocation
// claim, so a reclaim cannot consider an invocation eligible while its
// container is still being prepared, executed, or torn down. The addition
// saturates instead of overflowing, although the configured bounds are far
// below the overflow point.
func InvocationWallTimeout(handlerTimeout time.Duration) time.Duration {
	return saturatingAdd(handlerTimeout, InvocationProtectionMargin())
}

// invocationPreparationContext bounds Relay-owned runtime preparation inside the
// invocation wall scope. The wall scope is created when the invocation is
// claimed, so Relay may already have spent part of the infrastructure allowance
// on earlier preparation (for example resolving per-invocation env/secrets)
// before Execute is entered. Reserving the handler timeout and the teardown
// allowance from the remaining wall time keeps runtime preparation from
// consuming either; if the earlier preparation left no room, preparation fails
// closed as an infrastructure timeout instead of shortening the handler. A
// direct caller without a handler timeout keeps the standalone preparation
// bound.
func invocationPreparationContext(
	ctx context.Context, handlerTimeout time.Duration,
) (context.Context, context.CancelFunc) {
	if handlerTimeout > 0 {
		if deadline, ok := ctx.Deadline(); ok {
			remaining := time.Until(deadline) - handlerTimeout - invocationTeardownAllowance
			if remaining < InfrastructurePreparationTimeout {
				return context.WithTimeout(ctx, remaining)
			}
		}
	}
	return context.WithTimeout(ctx, InfrastructurePreparationTimeout)
}

// executionTimeoutKey is the unexported context key carrying the handler
// timeout into the runtime executor.
type executionTimeoutKey struct{}

func saturatingAdd(a, b time.Duration) time.Duration {
	if b > 0 && a > time.Duration(math.MaxInt64)-b {
		return time.Duration(math.MaxInt64)
	}
	if b < 0 && a < time.Duration(math.MinInt64)-b {
		return time.Duration(math.MinInt64)
	}
	return a + b
}
