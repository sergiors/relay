package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/delivery"
	"relay/internal/observability/tracing"
)

const defaultMaxBufferedMessages = 16

// ConsumerConfig configures one transport acquisition consumer.
type ConsumerConfig struct {
	// Log receives transport diagnostics. A nil logger selects slog.Default.
	Log *slog.Logger
	// MaxBuffered bounds every acquisition. Zero selects a small default.
	MaxBuffered int
}

// ackHandle is the private part of an acquired message that settlement may use.
// It is deliberately narrower than jetstream.Msg: the handle can verify its own
// identity and confirm an acknowledgment, and it never leaves this package.
type ackHandle interface {
	Metadata() (*jetstream.MsgMetadata, error)
	DoubleAck(ctx context.Context) error
}

// TransportMessage is one message acquired from the configured subject. It
// exposes only transport facts. The JetStream handle stays private: settlement
// is the only operation allowed to use it, and a message reconstructed from its
// identity alone cannot be acknowledged. An acquired message that is never
// settled stays pending on the server and is redelivered after the consumer's
// ack window.
type TransportMessage struct {
	// Identity scopes the sequence to the configured stream and durable consumer.
	// It is not safe across stream/consumer recreation and is not a generation fence.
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

// MessageIdentity is a transport-scoped message identity, not a recreation-safe
// identifier or a claim that the underlying stream generation is unchanged.
type MessageIdentity struct {
	Stream   string
	Consumer string
	Sequence uint64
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

// String returns an unambiguous encoding of the scoped transport identity.
func (i MessageIdentity) String() string {
	return fmt.Sprintf("%q:%q:%d", i.Stream, i.Consumer, i.Sequence)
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

	mu       sync.Mutex
	consumer jetstream.Consumer

	ready         atomic.Bool
	healthy       atomic.Bool
	failureLogged atomic.Bool
	reason        atomic.Pointer[string]
}

func newConsumer(backend *Backend, cfg ConsumerConfig) *Consumer {
	maxBuffered := cfg.MaxBuffered
	if maxBuffered < 1 {
		maxBuffered = defaultMaxBufferedMessages
	}
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	return &Consumer{
		backend:     backend,
		log:         log,
		maxBuffered: maxBuffered,
	}
}

// Acquire fetches up to limit messages from the durable consumer and returns
// them as transport messages. The configured bound caps every pull; a
// non-positive limit uses that bound.
// Acquired messages remain pending until the ack window expires; cancellation
// or a fetch failure leaves them recoverable.
func (c *Consumer) Acquire(ctx context.Context, limit int) ([]TransportMessage, error) {
	consumer, err := c.ensureConsumer(ctx)
	if err != nil {
		c.noteFailure("nats: consumer initialization failed", redactedError(err))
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
		acquired, err := transportMessage(msg)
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
	stream, err := c.backend.ensureStream(ctx)
	if err != nil {
		return nil, err
	}
	consumer, err := c.backend.ensureConsumer(ctx, stream)
	if err != nil {
		return nil, err
	}
	c.consumer = consumer
	return consumer, nil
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

func transportMessage(msg jetstream.Msg) (TransportMessage, error) {
	meta, err := msg.Metadata()
	if err != nil {
		return TransportMessage{}, fmt.Errorf(
			"nats: message metadata on %q: %w", msg.Subject(), redactedError(err),
		)
	}
	return TransportMessage{
		Identity: MessageIdentity{
			Stream: meta.Stream, Consumer: meta.Consumer, Sequence: meta.Sequence.Stream,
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
