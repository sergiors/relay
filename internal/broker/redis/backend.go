package redis

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/redis/go-redis/v9"

	broker "relay/internal/broker"
	"relay/internal/observability/metrics"
)

// Backend is the Redis implementation of the broker-neutral backend contract. It
// owns the single go-redis client the worker shares across consumption,
// retention, settlement inspection, and schedule publication.
type Backend struct {
	client *redis.Client
	stream string
	group  string
}

// Open resolves a Redis address or DSN, creates its client, and returns the
// backend that owns it. A malformed DSN is reported without echoing credentials.
// Open performs no network I/O; EnsureGroup is the first server round trip.
func Open(address, stream, group string) (*Backend, error) {
	opts, err := options(address)
	if err != nil {
		return nil, err
	}
	return &Backend{
		client: redis.NewClient(opts),
		stream: stream,
		group:  group,
	}, nil
}

// options builds go-redis options from a plain address or Redis DSN.
func options(address string) (*redis.Options, error) {
	if strings.HasPrefix(address, "redis://") || strings.HasPrefix(address, "rediss://") {
		opts, err := redis.ParseURL(address)
		if err != nil {
			// Do not wrap the parse error because it may contain credentials.
			return nil, errors.New("redis: invalid REDIS_URI DSN (credentials not shown)")
		}
		return opts, nil
	}
	return &redis.Options{Addr: address}, nil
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
