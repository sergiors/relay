package stream

import (
	"context"

	"relay/internal/delivery"
)

// WithDeliveryAttempt returns a child of ctx carrying the current delivery
// attempt number. It delegates to the broker-neutral delivery context so the
// runner and the stream adapter share one key.
func WithDeliveryAttempt(ctx context.Context, attempt int64) context.Context {
	return delivery.WithAttempt(ctx, attempt)
}

// DeliveryAttemptFrom returns the delivery attempt number carried in ctx, or 1
// if absent/unset.
func DeliveryAttemptFrom(ctx context.Context) int64 {
	return delivery.AttemptFrom(ctx)
}
