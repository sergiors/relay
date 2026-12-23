package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "relay/internal/broker"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/observability/metrics"
	"relay/internal/observability/tracing"
	"relay/internal/processing"
)

const defaultMaxBufferedMessages = 16

// ConsumerConfig configures one transport acquisition consumer. Acquisition
// uses Log and MaxBuffered; the delivery lifecycle Consume starts also needs the
// broker-neutral processing settings the worker normally supplies.
type ConsumerConfig struct {
	// Log receives transport diagnostics. It is required.
	Log *slog.Logger
	// MaxBuffered bounds every acquisition and the number of deliveries Consume
	// may hold in flight at once. Zero selects a small default.
	MaxBuffered int
	// Metrics receives shared processing telemetry. A nil registry selects a new
	// one, so Consume never panics on an unset option.
	Metrics *metrics.Registry
	// MaxEventBytes caps a delivery's raw payload before decode. Consume
	// requires a positive value.
	MaxEventBytes int
	// DLQStore is the durable dead-letter store. Consume requires it: settlement
	// acknowledges and marks dead-letter rows through the same durable path.
	DLQStore dlq.Store
	// ScheduleRunner executes a validated schedule occurrence directly.
	ScheduleRunner processing.ScheduleHandler
	// SettlementFence fences snapshot-based settlement authorization against
	// the shared deployment desired generation while the CAS commits. Nil in
	// standalone mode.
	SettlementFence broker.DeploymentSettlementFence
	// DispatchTimeout bounds how long one dispatch may extend the server ack
	// window with InProgress. It must cover the longest handler execution plus
	// Relay's infrastructure margin; zero selects DefaultDispatchTimeout. When it
	// elapses the keepalive stops, so a stuck worker cannot hold the delivery
	// forever.
	DispatchTimeout time.Duration
}

// ackHandle is the private part of an acquired message that settlement and
// delivery timing may use. It is deliberately narrower than jetstream.Msg: the
// handle can verify its own identity, confirm an acknowledgment, and extend the
// server-side ack window, and it never leaves this package.
type ackHandle interface {
	Metadata() (*jetstream.MsgMetadata, error)
	DoubleAck(ctx context.Context) error
	InProgress() error
}

// TransportMessage is one message acquired from the configured subject. It
// exposes only transport facts. The JetStream handle stays private: settlement
// is the only operation allowed to use it, and a message reconstructed from its
// identity alone cannot be acknowledged. An acquired message that is never
// settled stays pending on the server and is redelivered after the consumer's
// ack window.
type TransportMessage struct {
	// Identity scopes the sequence to the configured stream, durable consumer,
	// and the resource generation observed when the delivery was acquired. It is
	// not a fencing token: Relay compares the observed generation at lifecycle
	// boundaries and fails closed when it changed.
	Identity MessageIdentity
	// Sequence is retained as a convenience; Identity.Sequence is authoritative.
	Sequence uint64
	// Subject is the concrete subject the message was published to.
	Subject string
	// DeliveryAttempt is the server-side delivery count, starting at 1.
	DeliveryAttempt uint64
	// Payload is the unmodified message body.
	Payload []byte
	// Headers is a copy of every message header, including trace context.
	Headers map[string][]string

	ack ackHandle
}

// MessageIdentity is the transport identity of one acquired NATS delivery. The
// stream/consumer names and sequence identify it within one resource generation;
// Generation names the stream and consumer generation Relay bound, so a sequence
// reused by a recreated resource is a different delivery and never shares durable
// state. It is not a fencing token.
type MessageIdentity struct {
	Stream   string
	Consumer string
	Sequence uint64
	// Generation names the resource generation Relay bound: the stream creation
	// timestamp and the durable consumer identity (or legacy creation timestamp).
	// A zero value means the generation is unknown and no durable state may be
	// bound to it.
	Generation ResourceGeneration
}

// valid reports whether the identity fully scopes one delivery to one resource
// generation.
func (i MessageIdentity) valid() bool {
	return i.Stream != "" && i.Consumer != "" && i.Sequence != 0 &&
		i.Generation.known()
}

// DeliveryMessage converts payload and supported headers to the broker-neutral
// processing shape. NATS identity remains separate.
func (m TransportMessage) DeliveryMessage() delivery.Message {
	result := delivery.Message{
		ID:    m.Identity.String(),
		Body:  delivery.BodyPresent,
		Value: delivery.Field{State: delivery.FieldString, Text: string(m.Payload)},
	}
	if format, ok := headerValue(m.Headers, "format"); ok {
		result.Format = delivery.Field{State: delivery.FieldString, Text: format}
	}
	for _, key := range []string{
		tracing.TraceparentKey, tracing.TracestateKey, tracing.BaggageKey,
	} {
		if value, ok := headerValue(m.Headers, key); ok {
			if result.TraceCarrier == nil {
				result.TraceCarrier = make(map[string]string)
			}
			result.TraceCarrier[key] = value
		}
	}
	return result
}

// String returns an unambiguous encoding of the scoped transport identity. The
// generation precedes the sequence so a delivery from a replaced resource can
// never be encoded as an earlier one.
func (i MessageIdentity) String() string {
	return fmt.Sprintf("%q:%q:%d:%d:%d",
		i.Stream, i.Consumer,
		i.Generation.StreamCreatedNanos, i.Generation.ConsumerCreatedNanos,
		i.Sequence)
}

func headerValue(headers map[string][]string, key string) (string, bool) {
	for name, values := range headers {
		if strings.EqualFold(name, key) && len(values) > 0 {
			return values[0], true
		}
	}
	return "", false
}

// Consumer is the NATS transport acquisition core. Acquire pulls raw messages
// from the durable consumer and returns them without decoding, executing
// handlers, acknowledging, or negatively acknowledging: this core has no
// dispatch/settlement lifecycle, so it never settles workload.
type Consumer struct {
	backend     *Backend
	log         *slog.Logger
	maxBuffered int

	metrics         *metrics.Registry
	maxEventBytes   int
	dlqStore        dlq.Store
	scheduleRunner  processing.ScheduleHandler
	settlementFence broker.DeploymentSettlementFence
	dispatchTimeout time.Duration

	mu       sync.Mutex
	consumer jetstream.Consumer
	// ackWindow is the effective minimum redelivery window discovered from the
	// bound consumer's own configuration. It is the AckWait, lowered by any
	// shorter BackOff interval, because BackOff overrides AckWait after a failed
	// acknowledgement. Zero until the consumer is bound.
	ackWindow time.Duration

	ready         atomic.Bool
	healthy       atomic.Bool
	failureLogged atomic.Bool
	reason        atomic.Pointer[string]
}

func newConsumer(backend *Backend, cfg ConsumerConfig) *Consumer {
	if cfg.Log == nil {
		panic("nats: consumer logger is required")
	}
	maxBuffered := cfg.MaxBuffered
	if maxBuffered < 1 {
		maxBuffered = defaultMaxBufferedMessages
	}
	dispatchTimeout := resolveDispatchTimeout(cfg.DispatchTimeout)
	return &Consumer{
		backend:         backend,
		log:             cfg.Log,
		maxBuffered:     maxBuffered,
		metrics:         cfg.Metrics,
		maxEventBytes:   cfg.MaxEventBytes,
		dlqStore:        cfg.DLQStore,
		scheduleRunner:  cfg.ScheduleRunner,
		settlementFence: cfg.SettlementFence,
		dispatchTimeout: dispatchTimeout,
	}
}

// Acquire fetches up to limit messages from the durable consumer and returns
// them as transport messages. The configured bound caps every pull; a
// non-positive limit uses that bound.
// Acquired messages remain pending until the ack window expires; cancellation
// or a fetch failure leaves them recoverable.
//
// Every acquisition first confirms the bound consumer's resource generation, so a
// consumer recreated under the same name is detected before any delivery is
// stamped with the generation Relay still believes it owns. That check costs one
// server round trip per pull and is not a fence: a replacement committed between
// the check and the following read is caught by the next boundary (the next
// acquisition, settlement, or inspection).
func (c *Consumer) Acquire(ctx context.Context, limit int) ([]TransportMessage, error) {
	consumer, generation, err := c.boundConsumer(ctx)
	if err != nil {
		reason := "nats: consumer initialization failed"
		if errors.Is(err, ErrResourceReplaced) {
			reason = "nats: consumer resource was replaced"
		}
		c.noteFailure(reason, redactedError(err))
		return nil, err
	}
	limit = boundedFetchLimit(limit, c.maxBuffered)

	batch, err := consumer.Fetch(
		limit,
		jetstream.FetchMaxWait(c.backend.config.FetchWait),
	)
	if err != nil {
		c.noteFailure("nats: fetch failed", redactedError(err))
		return nil, fmt.Errorf("nats: fetch: %w", redactedError(err))
	}

	messages := make([]TransportMessage, 0, limit)
	var metadataErr error
	for msg := range batch.Messages() {
		acquired, err := transportMessage(msg, generation)
		if err != nil {
			// Keep draining the batch so the pull request completes; the
			// unacknowledged message remains recoverable on the server.
			metadataErr = err
			continue
		}
		messages = append(messages, acquired)
	}
	if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) {
		c.noteFailure("nats: fetch batch failed", redactedError(err))
		return messages, fmt.Errorf("nats: fetch batch: %w", redactedError(err))
	}
	if metadataErr != nil {
		c.noteFailure("nats: message metadata failed", metadataErr)
		return messages, metadataErr
	}

	c.ready.Store(true)
	c.noteSuccess()
	return messages, nil
}

func boundedFetchLimit(limit, max int) int {
	if limit < 1 || limit > max {
		return max
	}
	return limit
}

// Healthy reports whether the consumer is connected and its last acquisition
// succeeded.
func (c *Consumer) Healthy() bool {
	return c.ready.Load() && c.healthy.Load() && c.backend.conn.IsConnected()
}

// ReadinessReason returns the live readiness state and a bounded explanation.
// The reason is empty while ready.
func (c *Consumer) ReadinessReason() (bool, string) {
	if !c.backend.conn.IsConnected() {
		return false, "nats: disconnected"
	}
	if !c.ready.Load() {
		return false, "nats: no successful acquisition yet"
	}
	if !c.healthy.Load() {
		if reason := c.currentReason(); reason != "" {
			return false, reason
		}
		return false, "nats: consumer unhealthy"
	}
	return true, ""
}

func (c *Consumer) ensureConsumer(ctx context.Context) (jetstream.Consumer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.consumer != nil {
		return c.consumer, nil
	}
	stream, err := c.backend.bindStream(ctx)
	if err != nil {
		return nil, err
	}
	consumer, info, _, err := c.backend.ensureConsumer(ctx, stream)
	if err != nil {
		return nil, err
	}
	c.consumer = consumer
	c.ackWindow = effectiveRedeliveryWindow(info.Config, c.backend.config.AckWait)
	return consumer, nil
}

// boundConsumer returns the bound consumer together with the resource generation
// to stamp on newly acquired deliveries. It confirms that the consumer is the one
// Relay observed at bind time: a consumer recreated under the same name restarts
// its own sequence, so acquisition stops instead of stamping deliveries from
// another generation. The generation is read from the server on every call, which
// is not a fence but a lifecycle boundary.
func (c *Consumer) boundConsumer(
	ctx context.Context,
) (jetstream.Consumer, ResourceGeneration, error) {
	consumer, err := c.ensureConsumer(ctx)
	if err != nil {
		return nil, ResourceGeneration{}, err
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return nil, ResourceGeneration{}, fmt.Errorf(
			"nats: consumer %q info: %w",
			c.backend.config.Consumer, redactedError(err),
		)
	}
	if info.Stream != c.backend.config.Stream ||
		info.Name != c.backend.config.Consumer {
		return nil, ResourceGeneration{}, fmt.Errorf(
			"nats: consumer %q reported stream %q consumer %q",
			c.backend.config.Consumer, info.Stream, info.Name,
		)
	}
	generation, err := c.backend.boundGeneration()
	if err != nil {
		return nil, ResourceGeneration{}, err
	}
	observed, err := consumerGenerationIdentity(*info)
	if err != nil {
		return nil, ResourceGeneration{}, fmt.Errorf(
			"nats: consumer %q generation: %w",
			c.backend.config.Consumer, redactedError(err))
	}
	if observed != generation.ConsumerCreatedNanos {
		return nil, ResourceGeneration{}, fmt.Errorf(
			"%w: consumer %q", ErrResourceReplaced, c.backend.config.Consumer)
	}
	return consumer, generation, nil
}

// effectiveAckWindow returns the bound consumer's effective redelivery window,
// falling back to the configured minimum before the first bind. The read is
// synchronized because binding stores it and dispatches read it concurrently.
func (c *Consumer) effectiveAckWindow() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ackWindow > 0 {
		return c.ackWindow
	}
	if c.backend == nil {
		return 0
	}
	return c.backend.config.AckWait
}

func (c *Consumer) noteSuccess() {
	wasHealthy := c.healthy.Swap(true)
	c.failureLogged.Store(false)
	if !wasHealthy {
		c.log.Info("NATS consumer readiness restored")
	}
	c.setReason("")
}

func (c *Consumer) noteFailure(reason string, err error) {
	c.healthy.Store(false)
	if c.failureLogged.CompareAndSwap(false, true) {
		c.log.Warn("NATS consumer readiness lost", "reason", reason, "error", redactedError(err))
	}
	c.setReason(reason)
}

func (c *Consumer) setReason(reason string) {
	c.reason.Store(&reason)
}

func (c *Consumer) currentReason() string {
	if reason := c.reason.Load(); reason != nil {
		return *reason
	}
	return ""
}

func transportMessage(msg jetstream.Msg, generation ResourceGeneration) (TransportMessage, error) {
	meta, err := msg.Metadata()
	if err != nil {
		return TransportMessage{}, fmt.Errorf(
			"nats: message metadata on %q: %w", msg.Subject(), redactedError(err),
		)
	}
	return TransportMessage{
		Identity: MessageIdentity{
			Stream:     meta.Stream,
			Consumer:   meta.Consumer,
			Sequence:   meta.Sequence.Stream,
			Generation: generation,
		},
		Sequence:        meta.Sequence.Stream,
		Subject:         msg.Subject(),
		DeliveryAttempt: meta.NumDelivered,
		Payload:         append([]byte(nil), msg.Data()...),
		Headers:         copyHeaders(msg.Headers()),
		ack:             msg,
	}, nil
}

func copyHeaders(headers natsio.Header) map[string][]string {
	if len(headers) == 0 {
		return nil
	}
	cloned := make(map[string][]string, len(headers))
	for name, values := range headers {
		cloned[name] = append([]string(nil), values...)
	}
	return cloned
}
