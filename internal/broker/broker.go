package broker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/observability/metrics"
	"relay/internal/schedule"
)

// Handler processes one decoded source delivery. It returns nil only when the
// delivery should be acknowledged.
type Handler func(ctx context.Context, msgID string, event map[string]any) error

// DeploymentSettlementFence serializes one broker settlement commit with
// coordinated deployment publication. It runs commit while holding the
// shared-mode deployment desired lock only when generation is still the shared
// desired generation, returning applied=false when the desired generation
// changed so the caller leaves the delivery pending. Independent settlements
// may hold the shared lock concurrently; publication takes the exclusive mode.
// Nil means local/standalone mode.
type DeploymentSettlementFence func(ctx context.Context, generation int64, commit func() error) (applied bool, err error)

// ConsumerConfig carries the broker-neutral settings the worker passes to a
// backend consumer. Backend-specific transport settings (blocking reads, batch
// sizes, reclaim intervals) stay in the backend's own configuration.
type ConsumerConfig struct {
	// Consumer is the backend consumer name, a stable per-node identity.
	Consumer string
	Log      *slog.Logger
	Metrics  *metrics.Registry
	// MaxBufferedEvents bounds the messages read from the source and held
	// locally before completion.
	MaxBufferedEvents int
	// MaxEventBytes caps a delivery's raw payload before decode, classification,
	// matching, invocation-state migration, and handler execution.
	MaxEventBytes int
	// InvocationRetention is the terminal invocation-state window. It is a
	// pointer so an explicit disable (0) is distinguishable from unconfigured.
	InvocationRetention *time.Duration
	// DLQStore is the durable dead-letter store; required for exhaustion or
	// malformed-delivery routing.
	DLQStore dlq.Store
	// ScheduleRunner executes a validated schedule occurrence directly against
	// the named app/schedule/handler, bypassing event matching.
	ScheduleRunner func(ctx context.Context, msgID string, occ schedule.Occurrence, payload []byte) error
	// SettlementFence fences a settlement using a recorded deployment matching
	// snapshot against the shared desired generation. Nil in standalone mode.
	SettlementFence DeploymentSettlementFence
}

// Consumer owns one backend consumer's read/dispatch lifecycle and its live
// readiness view.
type Consumer interface {
	Consume(ctx context.Context, handler Handler) error
	Healthy() bool
	ReadinessReason() (bool, string)
	AddGaugeSource(src metrics.GaugeSource)
}

// Trimmer trims source entries older than a cutoff while protecting entries the
// consumer group has not acknowledged.
type Trimmer interface {
	TrimAcked(ctx context.Context, stream, cutoffID string) (int64, error)
}

// ErrRetentionGroupAbsent reports that a trim was skipped because the backend's
// consumer group (or source) is not present. It is not a trim failure: retention
// must never recreate the group.
var ErrRetentionGroupAbsent = errors.New("stream: relay consumer group is absent")

// Inspector answers where one logical source delivery stands after the fact, so
// DLQ settlement reconciliation stays independent of the producing backend.
type Inspector interface {
	Inspect(ctx context.Context, source, group, messageID string) (delivery.Disposition, error)
}

// SchedulePublisher publishes one schedule occurrence cluster-wide,
// deduplicating each logical occurrence.
type SchedulePublisher interface {
	PublishOccurrence(ctx context.Context, o schedule.Occurrence) (published bool, err error)
}

// Backend owns one broker connection's lifecycle and constructs the
// broker-specific capabilities the worker needs. Implementations share their
// single connection across every method.
type Backend interface {
	io.Closer
	// Stream and Group identify the configured source for logging and retention.
	// They are empty when the backend has no such concept.
	Stream() string
	Group() string
	// EnsureGroup bootstraps the consumer group required before consumption.
	EnsureGroup(ctx context.Context) error
	NewConsumer(cfg ConsumerConfig) Consumer
	NewTrimmer() Trimmer
	NewDeliveryInspector() Inspector
	NewPublisher(logger *slog.Logger, metrics *metrics.Registry) SchedulePublisher
}
