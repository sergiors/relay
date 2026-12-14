package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	"relay/internal/delivery"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
)

// Backend is the NATS JetStream transport core. It owns the single NATS
// connection shared by acquisition, native retention, fail-closed settlement
// inspection, and publication. It is not wired to the worker and deliberately
// does not satisfy broker.Backend: acquisition returns transport messages
// without running handlers or settling workload.
type Backend struct {
	conn   *natsio.Conn
	js     jetstream.JetStream
	config Config
	log    *slog.Logger
}

// Open validates cfg, connects to the NATS server, and returns the backend that
// owns the connection. Connection errors are redacted so URI credentials never
// reach logs. It performs the first network round trip.
func Open(cfg Config) (*Backend, error) {
	return OpenWithLogger(cfg, slog.Default())
}

// OpenWithLogger opens a backend and reports connection lifecycle diagnostics.
func OpenWithLogger(cfg Config, logger *slog.Logger) (*Backend, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	conn, err := natsio.Connect(cfg.URI,
		natsio.Name(cfg.NodeID),
		natsio.Timeout(5*time.Second),
		natsio.MaxReconnects(-1),
		natsio.ReconnectWait(2*time.Second),
		natsio.DisconnectErrHandler(func(_ *natsio.Conn, err error) {
			logger.Warn("NATS connection disconnected", "reason", redactedError(err))
		}),
		natsio.ReconnectHandler(func(_ *natsio.Conn) {
			logger.Info("NATS connection reconnected")
		}),
		natsio.ClosedHandler(func(conn *natsio.Conn) {
			logger.Info("NATS connection closed", "reason", redactedError(conn.LastError()))
		}),
	)
	if err != nil {
		logger.Error("NATS connection failed", "reason", redactedError(err))
		return nil, fmt.Errorf("nats: connect: %w", redactedError(err))
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		logger.Error("NATS JetStream initialization failed", "reason", redactedError(err))
		return nil, fmt.Errorf("nats: jetstream: %w", redactedError(err))
	}
	logger.Info("NATS connection established")
	return &Backend{conn: conn, js: js, config: cfg, log: logger}, nil
}

// Close closes the shared connection. Messages already delivered but unacked
// remain recoverable on the server and are redelivered by the durable consumer.
func (b *Backend) Close() error {
	if b == nil || b.conn == nil {
		return nil
	}
	b.log.Info("NATS connection closing")
	b.conn.Close()
	return nil
}

func (b *Backend) Stream() string { return b.config.Stream }

func (b *Backend) Group() string { return b.config.Consumer }

// EnsureGroup creates the configured stream and durable consumer when absent
// and validates an existing stream covers the configured subject. It never
// rewrites an existing operator-owned stream or consumer configuration, so a
// mismatched source fails instead of silently changing retention or filters.
func (b *Backend) EnsureGroup(ctx context.Context) error {
	stream, err := b.ensureStream(ctx)
	if err != nil {
		b.log.Error("NATS stream initialization failed", "reason", redactedError(err))
		return err
	}
	b.log.Info("NATS stream initialized")
	_, err = b.ensureConsumer(ctx, stream)
	if err != nil {
		b.log.Error("NATS consumer initialization failed", "reason", redactedError(err))
	} else {
		b.log.Info("NATS consumer initialized")
	}
	return err
}

func (b *Backend) ensureStream(ctx context.Context) (jetstream.Stream, error) {
	stream, err := b.js.Stream(ctx, b.config.Stream)
	if err == nil {
		info, infoErr := stream.Info(ctx)
		if infoErr != nil {
			return nil, fmt.Errorf("nats: stream %q info: %w", b.config.Stream, redactedError(infoErr))
		}
		if !subjectCovered(info.Config.Subjects, b.config.Subject) {
			return nil, fmt.Errorf(
				"nats: stream %q subjects %v do not cover configured subject %q",
				b.config.Stream, info.Config.Subjects, b.config.Subject,
			)
		}
		cfg := info.Config
		if cfg.Retention != jetstream.WorkQueuePolicy ||
			cfg.Storage != jetstream.FileStorage ||
			cfg.Duplicates != b.config.DuplicateWindow ||
			cfg.MaxAge != 0 ||
			cfg.MaxMsgs != -1 || cfg.MaxBytes != -1 || cfg.MaxMsgSize != -1 ||
			cfg.MaxMsgsPerSubject != -1 ||
			cfg.Discard != jetstream.DiscardNew {
			return nil, fmt.Errorf("nats: stream %q has incompatible retention, storage, duplicate window, or limits", b.config.Stream)
		}
		return stream, nil
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, fmt.Errorf("nats: stream %q: %w", b.config.Stream, redactedError(err))
	}

	created, err := b.js.CreateStream(ctx, jetstream.StreamConfig{
		Name:       b.config.Stream,
		Subjects:   []string{b.config.Subject},
		Retention:  jetstream.WorkQueuePolicy,
		Storage:    jetstream.FileStorage,
		MaxMsgs:    -1,
		MaxBytes:   -1,
		MaxAge:     0,
		Discard:    jetstream.DiscardNew,
		Duplicates: b.config.DuplicateWindow,
	})
	if err == nil {
		return created, nil
	}
	// Another node may have created the stream between the lookup and create.
	// Re-read it rather than treating the benign race as a startup failure.
	if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		return b.ensureStream(ctx)
	}
	return nil, fmt.Errorf("nats: create stream %q: %w", b.config.Stream, redactedError(err))
}

func (b *Backend) ensureConsumer(
	ctx context.Context, stream jetstream.Stream,
) (jetstream.Consumer, error) {
	consumer, err := stream.Consumer(ctx, b.config.Consumer)
	if err == nil {
		info, infoErr := consumer.Info(ctx)
		if infoErr != nil {
			return nil, fmt.Errorf(
				"nats: consumer %q info: %w", b.config.Consumer, redactedError(infoErr),
			)
		}
		cfg := info.Config
		if cfg.AckPolicy != jetstream.AckExplicitPolicy ||
			cfg.AckWait != b.config.AckWait ||
			cfg.MaxDeliver != -1 ||
			cfg.MaxAckPending != DefaultMaxAckPending ||
			cfg.FilterSubject != b.config.Subject ||
			cfg.DeliverPolicy != jetstream.DeliverAllPolicy ||
			cfg.ReplayPolicy != jetstream.ReplayInstantPolicy {
			return nil, fmt.Errorf(
				"nats: consumer %q has incompatible acknowledgment, delivery, or filter configuration",
				b.config.Consumer,
			)
		}
		return consumer, nil
	}
	if !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return nil, fmt.Errorf("nats: consumer %q: %w", b.config.Consumer, redactedError(err))
	}

	consumer, err = stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       b.config.Consumer,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       b.config.AckWait,
		MaxDeliver:    -1,
		MaxAckPending: DefaultMaxAckPending,
		FilterSubject: b.config.Subject,
		ReplayPolicy:  jetstream.ReplayInstantPolicy,
	})
	if err == nil {
		return consumer, nil
	}
	if errors.Is(err, jetstream.ErrConsumerNameAlreadyInUse) {
		return b.ensureConsumer(ctx, stream)
	}
	return nil, fmt.Errorf(
		"nats: create consumer %q: %w", b.config.Consumer, redactedError(err),
	)
}

// NewConsumer constructs one transport acquisition consumer over the shared
// connection. It deliberately returns *Consumer instead of broker.Consumer:
// this core has no handler dispatch, invocation state, or settlement.
func (b *Backend) NewConsumer(cfg ConsumerConfig) *Consumer {
	return newConsumer(b, cfg)
}

// NewTrimmer returns a native no-op: JetStream stream limits (MaxAge and the
// work-queue retention policy) own source retention. Relay's Redis ACK-aware
// trimming has no direct equivalent here and must not be emulated by deleting
// recoverable work.
func (b *Backend) NewTrimmer() broker.Trimmer {
	return nativeTrimmer{}
}

// NewDeliveryInspector returns the fail-closed inspector: this backend cannot
// prove the settlement of an arbitrary source delivery without per-invocation
// state, so it never reports one settled.
func (b *Backend) NewDeliveryInspector() broker.Inspector {
	return unsupportedInspector{}
}

func (b *Backend) NewPublisher(
	logger *slog.Logger, reg *metrics.Registry,
) broker.SchedulePublisher {
	return NewPublisherForStream(b.js, b.config.Stream, b.config.Subject, logger, reg)
}

// PublishEvent publishes an already encoded Relay envelope to the configured
// subject. It does not claim delivery or deduplicate ordinary events.
func (b *Backend) PublishEvent(ctx context.Context, payload []byte, headers map[string][]string) error {
	msg := natsio.NewMsg(b.config.Subject)
	msg.Data = append([]byte(nil), payload...)
	for name, values := range headers {
		for _, value := range values {
			msg.Header.Add(name, value)
		}
	}
	carrier := tracing.CarrierFromContext(ctx)
	for _, key := range []string{
		tracing.TraceparentKey, tracing.TracestateKey, tracing.BaggageKey,
	} {
		if !hasHeader(msg.Header, key) {
			if value := carrier[key]; value != "" {
				msg.Header.Set(key, value)
			}
		}
	}
	ack, err := b.js.PublishMsg(ctx, msg)
	if err != nil {
		b.log.Error("NATS event publication failed", "reason", redactedError(err))
		return fmt.Errorf("nats: publish event: %w", redactedError(err))
	}
	if ack.Stream != b.config.Stream {
		err = fmt.Errorf("nats: publish event acknowledged by stream %q, expected %q", ack.Stream, b.config.Stream)
		b.log.Error("NATS event publication failed", "reason", err)
		return err
	}
	return nil
}

func hasHeader(headers natsio.Header, key string) bool {
	for name := range headers {
		if strings.EqualFold(name, key) {
			return true
		}
	}
	return false
}

type nativeTrimmer struct{}

func (nativeTrimmer) TrimAcked(context.Context, string, string) (int64, error) {
	return 0, nil
}

// ErrSettlementInspectionUnsupported reports that the NATS backend cannot
// answer whether a delivery has been settled. Returning an error keeps durable
// DLQ rows unsettled instead of guessing that they are safe to delete.
var ErrSettlementInspectionUnsupported = errors.New(
	"nats: delivery settlement inspection is not implemented",
)

type unsupportedInspector struct{}

func (unsupportedInspector) Inspect(context.Context, string, string, string) (delivery.Disposition, error) {
	return delivery.Unknown, ErrSettlementInspectionUnsupported
}

var (
	_ broker.Trimmer           = nativeTrimmer{}
	_ broker.Inspector         = unsupportedInspector{}
	_ broker.SchedulePublisher = (*SchedulePublisher)(nil)
)
