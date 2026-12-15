package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
)

// Backend is the NATS JetStream transport core. It owns the single NATS
// connection shared by acquisition, native retention, evidence-based settlement
// inspection, publication, and durable invocation state. The transport core
// itself deliberately does not satisfy broker.Backend: acquisition returns
// transport messages without running handlers, and acknowledgment is an
// explicitly invoked component operation rather than a dispatch path.
// WorkerBackend adapts it to the worker's broker-neutral contract behind the
// operational configuration gate.
type Backend struct {
	conn   *natsio.Conn
	js     jetstream.JetStream
	config Config
	log    *slog.Logger

	// generation is the resource generation observed when the stream and
	// consumer were bound. Every delivery identity, state record, and
	// acknowledgment proof is scoped to it.
	generationMu sync.Mutex
	generation   ResourceGeneration

	kvMu sync.Mutex
	kv   jetstream.KeyValue
}

// Open validates cfg, connects to the NATS server, reports lifecycle
// diagnostics to logger, and returns the backend that owns the connection.
// Connection errors are redacted so URI credentials never reach logs. It
// performs the first network round trip.
func Open(cfg Config, logger *slog.Logger) (*Backend, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		return nil, fmt.Errorf("nats: logger is required")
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

// EnsureGroup binds the configured stream and durable consumer when present
// and validates that their configuration is compatible. It never administers
// operator-owned resources. Binding also records the resource generation and
// fails closed when a resource was replaced under the same name.
func (b *Backend) EnsureGroup(ctx context.Context) error {
	stream, err := b.ensureStream(ctx)
	if err != nil {
		b.log.Error("NATS stream initialization failed", "reason", redactedError(err))
		return err
	}
	b.log.Info("NATS stream initialized")
	_, _, err = b.ensureConsumer(ctx, stream)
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
			cfg.Duplicates < b.config.DuplicateWindow ||
			cfg.MaxAge != 0 ||
			cfg.MaxMsgs != -1 ||
			cfg.MaxBytes != -1 ||
			cfg.MaxMsgsPerSubject != -1 ||
			cfg.Discard != jetstream.DiscardNew {
			return nil, fmt.Errorf("nats: stream %q has incompatible retention, storage, duplicate window, eviction limits, or discard policy", b.config.Stream)
		}
		if err := b.observeStreamCreation(info.Created); err != nil {
			return nil, err
		}
		return stream, nil
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, fmt.Errorf("nats: stream %q: %w", b.config.Stream, redactedError(err))
	}
	return nil, fmt.Errorf("nats: required stream %q does not exist: %w", b.config.Stream, redactedError(err))
}

func (b *Backend) ensureConsumer(
	ctx context.Context, stream jetstream.Stream,
) (jetstream.Consumer, jetstream.ConsumerInfo, error) {
	consumer, err := stream.Consumer(ctx, b.config.Consumer)
	if err == nil {
		info, infoErr := consumer.Info(ctx)
		if infoErr != nil {
			return nil, jetstream.ConsumerInfo{}, fmt.Errorf(
				"nats: consumer %q info: %w", b.config.Consumer, redactedError(infoErr),
			)
		}
		cfg := info.Config
		if cfg.AckPolicy != jetstream.AckExplicitPolicy ||
			cfg.AckWait < b.config.AckWait ||
			cfg.MaxDeliver != -1 ||
			cfg.MaxAckPending < DefaultMaxAckPending ||
			cfg.FilterSubject != b.config.Subject ||
			cfg.DeliverPolicy != jetstream.DeliverAllPolicy {
			return nil, jetstream.ConsumerInfo{}, fmt.Errorf(
				"nats: consumer %q has incompatible acknowledgment, delivery, or filter configuration",
				b.config.Consumer,
			)
		}
		if err := b.observeConsumerCreation(info.Created); err != nil {
			return nil, jetstream.ConsumerInfo{}, err
		}
		return consumer, *info, nil
	}
	if !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return nil, jetstream.ConsumerInfo{}, fmt.Errorf(
			"nats: consumer %q: %w",
			b.config.Consumer, redactedError(err),
		)
	}
	return nil, jetstream.ConsumerInfo{}, fmt.Errorf(
		"nats: required consumer %q does not exist: %w",
		b.config.Consumer, redactedError(err),
	)
}

// BindInvocationState looks up and validates the externally provisioned
// key-value bucket configured by KVBucket. It never creates or reconfigures the
// bucket: the stream/consumer bootstrap path is separate, and a missing or
// incompatible bucket fails closed. The bucket must use file storage, keep no
// TTL or stream-level message/byte limit, and report its configured name. The first successful
// bind is cached for the lifetime of the shared connection.
func (b *Backend) BindInvocationState(ctx context.Context) error {
	_, err := b.ensureKV(ctx)
	return err
}

// InvocationState returns the durable invocation state of one acquired message.
// The state is scoped by the message's NATS stream, consumer, sequence, and
// resource generation, so distinct deliveries never share a record and a sequence
// reused by a recreated resource cannot observe an older record. The configured
// bucket is bound lazily (lookup only) and shared by every delivery on this
// backend.
func (b *Backend) InvocationState(
	ctx context.Context, message TransportMessage, logger *slog.Logger,
) (State, error) {
	if err := b.validateDeliveryIdentity(message.Identity); err != nil {
		return nil, err
	}
	kv, err := b.ensureKV(ctx)
	if err != nil {
		return nil, err
	}
	return NewInvocationState(ctx, kv, message.Identity, logger), nil
}

// stateStore binds the invocation-state bucket and returns the compare-and-set
// adapter used by settlement and inspection. The bucket is looked up lazily and
// cached by ensureKV; it is never created.
func (b *Backend) stateStore(ctx context.Context) (stateStore, error) {
	kv, err := b.ensureKV(ctx)
	if err != nil {
		return nil, err
	}
	return jetStreamStateStore{kv: kv}, nil
}

// ackFloor reads the configured durable consumer's contiguous acknowledgment
// floor for one delivery. It verifies that the reported stream and consumer are
// the requested ones and that their current resource generation is the one the
// delivery was acquired from, so a floor from another scope or from a replaced
// resource can never prove settlement here. The generation comparison is a
// client-side metadata check, not a fence: it cannot make an acknowledgment
// atomic with the resource's lifetime.
func (b *Backend) ackFloor(
	ctx context.Context, identity MessageIdentity,
) (jetstream.SequencePair, error) {
	if !identity.valid() {
		return jetstream.SequencePair{}, fmt.Errorf(
			"nats: acknowledgment floor requires a complete delivery identity, got %s",
			identity)
	}
	if identity.Stream != b.config.Stream ||
		identity.Consumer != b.config.Consumer {
		return jetstream.SequencePair{}, fmt.Errorf(
			"nats: acknowledgment floor for %s does not belong to stream %q consumer %q",
			identity, b.config.Stream, b.config.Consumer)
	}
	stream, err := b.js.Stream(ctx, identity.Stream)
	if err != nil {
		return jetstream.SequencePair{}, fmt.Errorf(
			"nats: acknowledgment floor stream %q: %w",
			identity.Stream, redactedError(err))
	}
	streamInfo, err := stream.Info(ctx)
	if err != nil {
		return jetstream.SequencePair{}, fmt.Errorf(
			"nats: acknowledgment floor stream %q info: %w",
			identity.Stream, redactedError(err))
	}
	consumer, err := stream.Consumer(ctx, identity.Consumer)
	if err != nil {
		return jetstream.SequencePair{}, fmt.Errorf(
			"nats: acknowledgment floor consumer %q: %w",
			identity.Consumer, redactedError(err))
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return jetstream.SequencePair{}, fmt.Errorf(
			"nats: acknowledgment floor consumer %q info: %w",
			identity.Consumer, redactedError(err))
	}
	if info.Stream != identity.Stream || info.Name != identity.Consumer {
		return jetstream.SequencePair{}, fmt.Errorf(
			"nats: acknowledgment floor consumer %q reported stream %q consumer %q",
			identity.Consumer, info.Stream, info.Name)
	}
	observed := NewResourceGeneration(streamInfo.Created, info.Created)
	if observed != identity.Generation {
		return jetstream.SequencePair{}, fmt.Errorf(
			"%w: acknowledgment floor of %s belongs to generation %s",
			ErrResourceReplaced, identity, observed)
	}
	return jetstream.SequencePair{
		Stream:   info.AckFloor.Stream,
		Consumer: info.AckFloor.Consumer,
	}, nil
}

func (b *Backend) ensureKV(ctx context.Context) (jetstream.KeyValue, error) {
	b.kvMu.Lock()
	defer b.kvMu.Unlock()
	if b.kv != nil {
		return b.kv, nil
	}
	kv, err := b.js.KeyValue(ctx, b.config.KVBucket)
	if err != nil {
		b.log.Error("NATS invocation-state bucket unavailable",
			"bucket", b.config.KVBucket, "reason", redactedError(err))
		return nil, fmt.Errorf(
			"nats: bind key-value bucket %q: %w", b.config.KVBucket, redactedError(err))
	}
	status, err := kv.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf(
			"nats: key-value bucket %q status: %w", b.config.KVBucket, redactedError(err))
	}
	cfg := status.Config()
	streamStatus, ok := status.(interface{ StreamInfo() *jetstream.StreamInfo })
	if !ok || streamStatus.StreamInfo() == nil {
		return nil, fmt.Errorf("nats: key-value bucket %q has no backing stream information", b.config.KVBucket)
	}
	streamCfg := streamStatus.StreamInfo().Config
	switch {
	case status.Bucket() != b.config.KVBucket:
		return nil, fmt.Errorf(
			"nats: key-value bucket %q reported name %q", b.config.KVBucket, status.Bucket())
	case status.TTL() != 0:
		return nil, fmt.Errorf(
			"nats: key-value bucket %q has a TTL of %s; invocation state must not expire",
			b.config.KVBucket, status.TTL())
	case cfg.MaxBytes != -1:
		return nil, fmt.Errorf(
			"nats: key-value bucket %q has a byte limit of %d; invocation state must not be evicted",
			b.config.KVBucket, cfg.MaxBytes)
	case streamCfg.MaxMsgs != -1:
		return nil, fmt.Errorf(
			"nats: key-value bucket %q has a stream message limit of %d; invocation state must not be evicted",
			b.config.KVBucket, streamCfg.MaxMsgs)
	case streamCfg.MaxBytes != -1 || streamCfg.MaxAge != 0:
		return nil, fmt.Errorf(
			"nats: key-value bucket %q has backing stream eviction or expiry limits; invocation state must not be evicted",
			b.config.KVBucket)
	case status.History() < 1 || streamCfg.MaxMsgsPerSubject != status.History():
		return nil, fmt.Errorf(
			"nats: key-value bucket %q has per-key history %d with backing stream limit %d; invocation state must retain exactly its configured history",
			b.config.KVBucket, status.History(), streamCfg.MaxMsgsPerSubject)
	case cfg.Storage != jetstream.FileStorage:
		return nil, fmt.Errorf(
			"nats: key-value bucket %q uses non-file storage; invocation state must survive restarts",
			b.config.KVBucket)
	}
	b.kv = kv
	b.log.Info("NATS invocation-state bucket bound", "bucket", b.config.KVBucket)
	return kv, nil
}

// NewConsumer constructs one transport acquisition consumer over the shared
// connection. It deliberately returns *Consumer instead of broker.Consumer:
// this core has no handler dispatch or settlement wiring.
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

// NewDeliveryInspector returns the durable-evidence inspector. It proves a
// delivery settled only from recorded acknowledgment evidence or from the
// consumer's contiguous acknowledgment floor covering the recorded attempt; any
// other state, a read failure, or a missing record is Unknown.
func (b *Backend) NewDeliveryInspector() broker.Inspector {
	return newDeliveryInspector(b.config, b.log, b, b)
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
	ack, err := b.js.PublishMsg(ctx, msg,
		jetstream.WithExpectStream(b.config.Stream),
	)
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

var (
	_ broker.Trimmer           = nativeTrimmer{}
	_ broker.Inspector         = (*DeliveryInspector)(nil)
	_ broker.SchedulePublisher = (*SchedulePublisher)(nil)
)
