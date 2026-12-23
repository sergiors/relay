package redis

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/redis/go-redis/v9"

	broker "relay/internal/broker"
	"relay/internal/broker/redis/redisopts"
	"relay/internal/observability/metrics"
)

// Config identifies one Redis stream source. It is the explicit constructor
// input; the worker maps its validated REDIS_* environment surface onto it.
type Config struct {
	// Address is the Redis address or DSN (REDIS_URI), including credentials
	// when required. It is never logged or echoed in an error.
	Address string
	// Stream is the Redis stream Relay consumes (REDIS_STREAM).
	Stream string
	// Group is the consumer group Relay consumes through (REDIS_GROUP).
	Group string
}

// Backend is the Redis implementation of the broker-neutral backend contract. It
// owns the single go-redis client the worker shares across consumption,
// retention, settlement inspection, and schedule publication.
type Backend struct {
	client *redis.Client
	stream string
	group  string
}

// Open resolves a Redis address or DSN, creates its client, and returns the
// backend that owns it. A nil logger is rejected and a malformed DSN is
// reported without echoing credentials. Open performs no network I/O;
// EnsureGroup is the first server round trip.
func Open(cfg Config, logger *slog.Logger) (*Backend, error) {
	if logger == nil {
		return nil, fmt.Errorf("redis: logger is required")
	}
	opts, err := options(cfg.Address)
	if err != nil {
		return nil, err
	}
	return &Backend{
		client: redis.NewClient(opts),
		stream: cfg.Stream,
		group:  cfg.Group,
	}, nil
}

// options builds go-redis options from a plain address or Redis DSN.
func options(address string) (*redis.Options, error) {
	return redisopts.Parse(address, "REDIS_URI")
}

func (b *Backend) Close() error { return b.client.Close() }

func (b *Backend) Stream() string { return b.stream }

func (b *Backend) Group() string { return b.group }

func (b *Backend) EnsureGroup(ctx context.Context) error {
	return EnsureGroup(ctx, b.client, b.stream, b.group)
}

func (b *Backend) NewConsumer(cfg broker.ConsumerConfig) broker.Consumer {
	return NewConsumer(ConsumerConfig{
		Client:              b.client,
		Stream:              b.stream,
		Group:               b.group,
		Consumer:            cfg.Consumer,
		Log:                 cfg.Log,
		Metrics:             cfg.Metrics,
		MaxBufferedEvents:   cfg.MaxBufferedEvents,
		MaxEventBytes:       cfg.MaxEventBytes,
		InvocationRetention: cfg.InvocationRetention,
		DLQStore:            cfg.DLQStore,
		ScheduleRunner:      cfg.ScheduleRunner,
		SettlementFence:     cfg.SettlementFence,
	})
}

func (b *Backend) NewTrimmer() broker.Trimmer {
	return NewAckedTrimmer(b.client, b.group)
}

func (b *Backend) NewDeliveryInspector() broker.Inspector {
	return NewDeliveryInspector(b.client)
}

func (b *Backend) NewPublisher(
	logger *slog.Logger, reg *metrics.Registry,
) broker.SchedulePublisher {
	return NewPublisher(b.client, b.stream, logger, reg)
}

var (
	_ broker.Backend           = (*Backend)(nil)
	_ broker.Consumer          = (*Consumer)(nil)
	_ broker.Trimmer           = (*AckedTrimmer)(nil)
	_ broker.Inspector         = (*DeliveryInspector)(nil)
	_ broker.SchedulePublisher = (*SchedulePublisher)(nil)
)
