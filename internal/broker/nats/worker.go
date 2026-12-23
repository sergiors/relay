package nats

import (
	"context"
	"time"

	broker "relay/internal/broker"
	"relay/internal/observability/metrics"
)

// WorkerMetricsInterval is how often the worker surface samples gauge sources
// registered through broker.Consumer.AddGaugeSource. It matches the Redis
// backend's DefaultMetricsInterval so worker-wide gauges (dead-letter depth,
// schedule outbox) are observed on the same cadence whichever transport is
// configured.
const WorkerMetricsInterval = 15 * time.Second

// Backend implements the worker's broker-neutral contract while retaining its
// transport-specific consumer internally.
var _ broker.Backend = (*Backend)(nil)

// EnsureGroup provisions or binds the configured stream, durable consumer, and
// invocation-state bucket. The bucket is required before any delivery can be
// claimed, so binding it here ensures startup fails closed on an incompatible
// resource instead of deferring the failure to the first delivery.
func (b *Backend) EnsureGroup(ctx context.Context) error {
	if err := b.ensureGroup(ctx); err != nil {
		return err
	}
	return b.BindInvocationState(ctx)
}

// NewConsumer constructs a transport consumer through the broker-neutral
// contract. The NATS durable consumer is the shared identity from
// Config.Consumer, so broker.ConsumerConfig.Consumer (NODE_ID) is deliberately
// not applied here; the node identity names the connection instead.
//
// Terminal invocation-state expiry is a bucket concern
// (Config.InvocationRetention), not a per-delivery TTL, so
// broker.ConsumerConfig.InvocationRetention has no transport equivalent here.
// Pending state never expires; only settled records are removed after the
// retention window.
func (b *Backend) NewConsumer(cfg broker.ConsumerConfig) broker.Consumer {
	return &WorkerConsumer{
		Consumer: b.newConsumer(transportConsumerConfig(cfg)),
		metrics:  cfg.Metrics,
		interval: WorkerMetricsInterval,
	}
}

// transportConsumerConfig maps the broker-neutral consumer settings onto the
// transport core's acquisition settings.
func transportConsumerConfig(cfg broker.ConsumerConfig) ConsumerConfig {
	return ConsumerConfig{
		Log:             cfg.Log,
		MaxBuffered:     cfg.MaxBufferedEvents,
		Metrics:         cfg.Metrics,
		MaxEventBytes:   cfg.MaxEventBytes,
		DLQStore:        cfg.DLQStore,
		ScheduleRunner:  cfg.ScheduleRunner,
		SettlementFence: cfg.SettlementFence,
	}
}

// WorkerConsumer adapts one transport consumer to broker.Consumer. It shares
// the transport consumer's readiness and delivery lifecycle and adds the
// periodic gauge refresh the worker-neutral consumer contract exposes.
type WorkerConsumer struct {
	*Consumer

	metrics  *metrics.Registry
	interval time.Duration
	sources  []metrics.GaugeSource
}

var _ broker.Consumer = (*WorkerConsumer)(nil)

// Consume runs the shared delivery lifecycle until ctx is cancelled, sampling
// the registered gauge sources on the worker interval in its own goroutine. The
// refresher is joined before Consume returns so no gauge source can outlive the
// consumer that owns it.
func (c *WorkerConsumer) Consume(ctx context.Context, handler broker.Handler) error {
	stop := c.startGaugeRefresher(ctx)
	defer stop()
	return c.Consumer.Consume(ctx, handler)
}

// AddGaugeSource registers src on the single periodic refresher Consume drives,
// mirroring the Redis consumer's contract: a nil source or receiver is ignored,
// and it must be called before Consume.
func (c *WorkerConsumer) AddGaugeSource(src metrics.GaugeSource) {
	if c == nil || src == nil {
		return
	}
	c.sources = append(c.sources, src)
}

func (c *WorkerConsumer) startGaugeRefresher(ctx context.Context) func() {
	if c.metrics == nil || len(c.sources) == 0 {
		return func() {}
	}
	interval := c.interval
	if interval <= 0 {
		interval = WorkerMetricsInterval
	}
	sources := append([]metrics.GaugeSource(nil), c.sources...)
	refreshCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		metrics.NewRefresher(interval, sources...).Start(refreshCtx)
	}()
	return func() {
		cancel()
		<-done
	}
}
