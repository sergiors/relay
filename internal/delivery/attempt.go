package delivery

import "context"

// attemptKey is the context key carrying the current delivery attempt number.
// It is unexported so this package owns the contract; the runner reads it
// best-effort via AttemptFrom.
type attemptKey struct{}

// WithAttempt returns a child of ctx carrying the current delivery attempt
// number. A broker adapter sets this before invoking the handler so the runner
// can attribute retries without changing the handler signature.
func WithAttempt(ctx context.Context, attempt int64) context.Context {
	return context.WithValue(ctx, attemptKey{}, attempt)
}

// AttemptFrom returns the delivery attempt number carried in ctx, or 1 if
// absent/unset. Callers must treat the value as best-effort context: it never
// panics and never returns a value below 1.
func AttemptFrom(ctx context.Context) int64 {
	if n, ok := ctx.Value(attemptKey{}).(int64); ok && n >= 1 {
		return n
	}
	return 1
}
