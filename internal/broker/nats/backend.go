package nats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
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
// inspection, publication, and durable invocation state. Acquisition returns
// transport messages without running handlers, and acknowledgment is an
// explicitly invoked component operation rather than a dispatch path.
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

	// cleanupMu serializes terminal-state cleanup passes, and cleanupCursor is
	// the last backing-stream revision those passes inspected. Both belong to
	// this backend so a pass resumes incrementally instead of restarting at the
	// oldest record every time.
	cleanupMu     sync.Mutex
	cleanupCursor uint64

	// stateLocks coordinates local mutations of one delivery record across
	// sibling State handles on this backend.
	stateLocks stateMutationLocks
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

// EnsureGroup provision-or-binds the configured stream and durable consumer,
// creates a missing resource with Relay's safe defaults, and validates an
// existing one without modifying it. Concurrent provisioning races resolve by
// reading and validating the resource another writer created. Binding also
// records the resource generation and fails closed when a resource was replaced
// under the same name.
func (b *Backend) ensureGroup(ctx context.Context) error {
	stream, streamInfo, streamCreated, err := b.ensureStream(ctx)
	if err != nil {
		b.log.Error("NATS stream initialization failed", "reason", redactedError(err))
		return err
	}
	b.log.Info(
		"NATS stream initialized", streamLogAttrs(
			b.config.Stream, streamInfo, streamCreated)...)
	// Provision the bucket before the consumer so an interrupted first startup
	// leaves the durable pair complete. A stream without its bucket cannot be
	// recovered automatically on the next start.
	if _, err := b.provisionKV(ctx, kvProvisioning{
		streamCreated:   streamCreated,
		streamCreatedAt: streamInfo.Created,
		streamReplicas:  streamInfo.Config.Replicas,
	}); err != nil {
		b.log.Error(
			"NATS invocation-state bucket unavailable", "reason", redactedError(err))
		return err
	}
	_, consumerInfo, consumerCreated, err := b.ensureConsumer(ctx, stream)
	if err != nil {
		b.log.Error("NATS consumer initialization failed", "reason", redactedError(err))
		return err
	}
	b.log.Info(
		"NATS consumer initialized", consumerLogAttrs(
			b.config.Consumer, consumerInfo, consumerCreated)...)
	return nil
}

func (b *Backend) lookupStream(ctx context.Context) (
	jetstream.Stream, *jetstream.StreamInfo, error,
) {
	stream, err := b.js.Stream(ctx, b.config.Stream)
	if err != nil {
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf(
			"nats: stream %q: %w", b.config.Stream, redactedError(err))
	}

	info, err := stream.Info(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"nats: stream %q info: %w", b.config.Stream, redactedError(err))
	}
	if !subjectCovered(info.Config.Subjects, b.config.Subject) {
		return nil, nil, fmt.Errorf(
			"nats: stream %q subjects %v do not cover configured subject %q",
			b.config.Stream, info.Config.Subjects, b.config.Subject)
	}

	if err := b.validateStreamConfig(info.Config); err != nil {
		return nil, nil, err
	}
	return stream, info, nil
}

// validateStreamConfig reports whether an existing stream can safely hold
// Relay's at-least-once workload. WorkQueue and Limits retention are accepted,
// but only when no stream setting can remove a message Relay has not
// acknowledged: file storage, DiscardNew, no age or per-message expiry, no
// roll-up purge capability, and no per-subject limit that evicts old messages.
// A finite per-subject limit is compatible only with
// DiscardNewPerSubject, because otherwise the server removes the oldest message
// for that subject even when the stream's discard policy is DiscardNew. Under
// these settings capacity rejects new publications instead of evicting stored
// work, so the consumer's contiguous acknowledgment floor cannot advance over
// an unacked delivery. Interest retention is rejected because a message can be
// removed whenever no durable consumer is interested, including before or
// between consumer bindings, so an event could be lost before Relay ever
// acquires it.
func (b *Backend) validateStreamConfig(cfg jetstream.StreamConfig) error {
	switch cfg.Retention {
	case jetstream.WorkQueuePolicy, jetstream.LimitsPolicy:
	case jetstream.InterestPolicy:
		return fmt.Errorf(
			"nats: stream %q is incompatible: InterestPolicy removes messages "+
				"when no durable consumer is interested, so an event can be lost "+
				"before Relay acquires it",
			b.config.Stream)
	default:
		return fmt.Errorf(
			"nats: stream %q is incompatible: unsupported retention policy %s",
			b.config.Stream, cfg.Retention)
	}
	if cfg.Storage != jetstream.FileStorage {
		return fmt.Errorf(
			"nats: stream %q is incompatible: %s storage; Relay requires file "+
				"storage so messages survive restarts",
			b.config.Stream, cfg.Storage)
	}
	if cfg.MaxAge != 0 {
		return fmt.Errorf(
			"nats: stream %q is incompatible: messages expire after %s; Relay "+
				"requires no age expiration so an unresolved message is never removed",
			b.config.Stream, cfg.MaxAge)
	}
	if cfg.AllowMsgTTL || cfg.SubjectDeleteMarkerTTL > 0 {
		return fmt.Errorf(
			"nats: stream %q is incompatible: per-message TTLs can expire an "+
				"unresolved message; Relay requires no message expiry",
			b.config.Stream)
	}
	if cfg.AllowRollup {
		return fmt.Errorf(
			"nats: stream %q is incompatible: roll-up headers can purge unresolved "+
				"messages; Relay requires capacity backpressure instead of eviction",
			b.config.Stream)
	}
	if cfg.Discard != jetstream.DiscardNew {
		return fmt.Errorf(
			"nats: stream %q is incompatible: discard policy %s can evict "+
				"recoverable messages; Relay requires DiscardNew so capacity "+
				"rejects new publications",
			b.config.Stream, cfg.Discard)
	}
	if cfg.MaxMsgsPerSubject > 0 && !cfg.DiscardNewPerSubject {
		return fmt.Errorf(
			"nats: stream %q is incompatible: per-subject limit %d evicts the "+
				"oldest message for that subject unless DiscardNewPerSubject is "+
				"set; Relay cannot let an unresolved message be evicted",
			b.config.Stream, cfg.MaxMsgsPerSubject)
	}
	if cfg.Duplicates < b.config.DuplicateWindow {
		return fmt.Errorf(
			"nats: stream %q is incompatible: duplicate window %s is shorter "+
				"than Relay's %s schedule publication window",
			b.config.Stream, cfg.Duplicates, b.config.DuplicateWindow)
	}
	return nil
}

func (b *Backend) ensureStream(
	ctx context.Context,
) (jetstream.Stream, *jetstream.StreamInfo, bool, error) {
	stream, info, err := b.lookupStream(ctx)
	if err == nil {
		if err := b.observeStreamCreation(info.Created); err != nil {
			return nil, nil, false, err
		}
		return stream, info, false, nil
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, nil, false, err
	}

	// A surviving invocation-state bucket beside a missing source stream means
	// the source was lost while durable state lives on. Creating a fresh stream
	// would silently attach new work to state Relay did not create alongside it.
	stream, info, err = b.guardFreshProvisioning(ctx)
	if err != nil {
		return nil, nil, false, err
	}
	if stream != nil {
		// A peer created both resources after the initial lookup; bind its
		// stream and leave its bucket for the observe-only path below.
		return stream, info, false, nil
	}

	createdStream, createErr := b.js.CreateStream(ctx, b.config.streamConfig())
	if createErr == nil {
		info, err := b.createdStreamInfo(ctx, createdStream)
		if err != nil {
			return nil, nil, false, err
		}
		return createdStream, info, true, nil
	}
	if !errors.Is(createErr, jetstream.ErrStreamNameAlreadyInUse) {
		return nil, nil, false, fmt.Errorf(
			"nats: create stream %q: %w", b.config.Stream, redactedError(createErr))
	}
	// Another process may have created the stream concurrently; read and
	// validate that resource instead of retrying or modifying it. That process
	// owns the bucket for this fresh stream, so this backend only observes it.
	stream, info, lookupErr := b.lookupStream(ctx)
	if lookupErr != nil {
		if errors.Is(lookupErr, jetstream.ErrStreamNotFound) {
			return nil, nil, false, fmt.Errorf(
				"nats: create stream %q: %w", b.config.Stream, redactedError(createErr))
		}
		return nil, nil, false, lookupErr
	}
	if err := b.observeStreamCreation(info.Created); err != nil {
		return nil, nil, false, err
	}
	return stream, info, false, nil
}

// guardFreshProvisioning decides whether a missing source stream may be created.
// A configured invocation-state bucket that already exists means the source may
// have been lost while durable state survived, so Relay must not create a stream
// beside it. If the bucket exists only because a peer recreated both resources
// after the caller's initial lookup, the peer's stream is returned instead. Both
// resources missing is the only state that permits fresh automatic setup.
func (b *Backend) guardFreshProvisioning(
	ctx context.Context,
) (jetstream.Stream, *jetstream.StreamInfo, error) {
	_, err := b.lookupKV(ctx)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	// The bucket exists. Check whether the stream also exists now: a peer may
	// have created both between the caller's lookup and this check.
	stream, info, lookupErr := b.lookupStream(ctx)
	switch {
	case lookupErr == nil:
		if err := b.observeStreamCreation(info.Created); err != nil {
			return nil, nil, err
		}
		return stream, info, nil
	case errors.Is(lookupErr, jetstream.ErrStreamNotFound):
		return nil, nil, fmt.Errorf(
			"nats: stream %q is missing but invocation-state bucket %q exists; "+
				"refusing to create a source stream beside surviving durable state",
			b.config.Stream, b.config.KVBucket)
	default:
		return nil, nil, lookupErr
	}
}

// createdStreamInfo validates the stream this startup just created and records
// its generation.
func (b *Backend) createdStreamInfo(
	ctx context.Context, stream jetstream.Stream,
) (*jetstream.StreamInfo, error) {
	info, err := stream.Info(ctx)
	if err != nil {
		return nil, fmt.Errorf(
			"nats: stream %q info: %w", b.config.Stream, redactedError(err))
	}
	if !subjectCovered(info.Config.Subjects, b.config.Subject) {
		return nil, fmt.Errorf(
			"nats: stream %q subjects %v do not cover configured subject %q",
			b.config.Stream, info.Config.Subjects, b.config.Subject)
	}
	if err := b.observeStreamCreation(info.Created); err != nil {
		return nil, err
	}
	return info, nil
}

// bindStream looks up and validates the configured stream without creating it.
// Lazy consumers bind only resources startup already provisioned, so a stream
// lost mid-run fails closed instead of being replaced under live durable state.
func (b *Backend) bindStream(ctx context.Context) (jetstream.Stream, error) {
	stream, info, err := b.lookupStream(ctx)
	if err != nil {
		return nil, err
	}
	if err := b.observeStreamCreation(info.Created); err != nil {
		return nil, err
	}
	return stream, nil
}

func (b *Backend) lookupConsumer(
	ctx context.Context, stream jetstream.Stream,
) (jetstream.Consumer, jetstream.ConsumerInfo, error) {
	consumer, err := stream.Consumer(ctx, b.config.Consumer)
	if err != nil {
		if errors.Is(err, jetstream.ErrConsumerNotFound) {
			return nil, jetstream.ConsumerInfo{}, err
		}
		return nil, jetstream.ConsumerInfo{}, fmt.Errorf(
			"nats: consumer %q: %w", b.config.Consumer, redactedError(err))
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return nil, jetstream.ConsumerInfo{}, fmt.Errorf(
			"nats: consumer %q info: %w", b.config.Consumer, redactedError(err))
	}

	cfg := info.Config
	if cfg.AckPolicy != jetstream.AckExplicitPolicy ||
		cfg.MaxDeliver != -1 ||
		cfg.FilterSubject != b.config.Subject ||
		cfg.DeliverPolicy != jetstream.DeliverAllPolicy {
		return nil, jetstream.ConsumerInfo{}, fmt.Errorf(
			"nats: consumer %q has incompatible acknowledgment, delivery, or filter configuration",
			b.config.Consumer)
	}

	return consumer, *info, nil
}

func (b *Backend) ensureConsumer(
	ctx context.Context, stream jetstream.Stream,
) (jetstream.Consumer, jetstream.ConsumerInfo, bool, error) {
	consumer, info, err := b.lookupConsumer(ctx, stream)
	if err == nil {
		if err := b.observeConsumer(info); err != nil {
			return nil, jetstream.ConsumerInfo{}, false, err
		}
		return consumer, info, false, nil
	}
	if !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return nil, jetstream.ConsumerInfo{}, false, err
	}

	identity, err := newConsumerGenerationIdentity()
	if err != nil {
		return nil, jetstream.ConsumerInfo{}, false, err
	}
	cfg := b.config.consumerConfig()
	cfg.Metadata = map[string]string{
		consumerGenerationMetadataKey: strconv.FormatInt(identity, 10),
	}
	createdConsumer, createErr := stream.CreateConsumer(ctx, cfg)
	if createErr == nil {
		info, infoErr := createdConsumer.Info(ctx)
		if infoErr != nil {
			return nil, jetstream.ConsumerInfo{}, false, fmt.Errorf(
				"nats: consumer %q info: %w", b.config.Consumer,
				redactedError(infoErr))
		}
		if err := b.observeConsumer(*info); err != nil {
			return nil, jetstream.ConsumerInfo{}, false, err
		}
		return createdConsumer, *info, true, nil
	}

	consumer, info, lookupErr := b.lookupConsumer(ctx, stream)
	if lookupErr != nil {
		if errors.Is(lookupErr, jetstream.ErrConsumerNotFound) {
			return nil, jetstream.ConsumerInfo{}, false, fmt.Errorf(
				"nats: create consumer %q: %w", b.config.Consumer,
				redactedError(createErr))
		}
		return nil, jetstream.ConsumerInfo{}, false, lookupErr
	}
	if err := b.observeConsumer(info); err != nil {
		return nil, jetstream.ConsumerInfo{}, false, err
	}

	return consumer, info, false, nil
}

// BindInvocationState looks up and validates the configured key-value bucket.
// It never creates one: startup provisioning creates a missing bucket only
// beside a source stream it also created. An existing bucket is validated and
// never reconfigured. The bucket must use file storage, keep no TTL or
// stream-level message/byte limit, and report its configured name. The first
// successful bind is cached for the lifetime of the shared connection.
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
	store, err := b.stateStore(ctx)
	if err != nil {
		return nil, err
	}
	return newInvocationStateForIdentity(
		ctx, store, message.Identity, logger), nil
}

// stateStore binds the invocation-state bucket and returns the compare-and-set
// adapter used by settlement and inspection. The bucket is looked up lazily and
// cached by ensureKV; it is never created.
func (b *Backend) stateStore(ctx context.Context) (stateStore, error) {
	kv, err := b.ensureKV(ctx)
	if err != nil {
		return nil, err
	}
	return jetStreamStateStore{kv: kv, locks: &b.stateLocks}, nil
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

	observed, err := NewResourceGenerationFromConsumer(streamInfo.Created, info)
	if err != nil {
		return jetstream.SequencePair{}, fmt.Errorf(
			"nats: acknowledgment floor consumer %q generation: %w",
			identity.Consumer, redactedError(err))
	}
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

type keyValueBinding struct {
	kv        jetstream.KeyValue
	status    jetstream.KeyValueStatus
	config    jetstream.KeyValueConfig
	streamCfg jetstream.StreamConfig
}

func (b *Backend) lookupKV(ctx context.Context) (keyValueBinding, error) {
	kv, err := b.js.KeyValue(ctx, b.config.KVBucket)
	if err != nil {
		if errors.Is(err, jetstream.ErrBucketNotFound) {
			return keyValueBinding{}, err
		}
		return keyValueBinding{}, fmt.Errorf(
			"nats: bind key-value bucket %q: %w", b.config.KVBucket, redactedError(err))
	}
	status, err := kv.Status(ctx)
	if err != nil {
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q status: %w", b.config.KVBucket, redactedError(err))
	}
	streamStatus, ok := status.(interface{ StreamInfo() *jetstream.StreamInfo })
	if !ok || streamStatus.StreamInfo() == nil {
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q has no backing stream information", b.config.KVBucket)
	}
	cfg := status.Config()
	streamCfg := streamStatus.StreamInfo().Config
	switch {
	case status.Bucket() != b.config.KVBucket:
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q reported name %q", b.config.KVBucket, status.Bucket())
	case !subjectCovered(streamCfg.Subjects, "$KV."+b.config.KVBucket+".>"):
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q backing stream subjects %v do not cover %q",
			b.config.KVBucket, streamCfg.Subjects, "$KV."+b.config.KVBucket+".>")
	case status.TTL() != 0:
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q has a TTL of %s; invocation state must not expire",
			b.config.KVBucket, status.TTL())
	case cfg.MaxBytes != -1:
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q has a byte limit of %d; invocation state must not be evicted",
			b.config.KVBucket, cfg.MaxBytes)
	case streamCfg.MaxMsgs != -1:
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q has a stream message limit of %d; invocation state must not be evicted",
			b.config.KVBucket, streamCfg.MaxMsgs)
	case streamCfg.MaxBytes != -1 || streamCfg.MaxAge != 0 || streamCfg.AllowMsgTTL:
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q has backing stream eviction or expiry limits; invocation state must not be evicted",
			b.config.KVBucket)
	case status.History() < 1 || streamCfg.MaxMsgsPerSubject != status.History():
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q has per-key history %d with backing stream limit %d; invocation state must retain exactly its configured history",
			b.config.KVBucket, status.History(), streamCfg.MaxMsgsPerSubject)
	case cfg.Storage != jetstream.FileStorage:
		return keyValueBinding{}, fmt.Errorf(
			"nats: key-value bucket %q uses non-file storage; invocation state must survive restarts",
			b.config.KVBucket)
	}
	return keyValueBinding{kv: kv, status: status, config: cfg, streamCfg: streamCfg}, nil
}

// kvProvisioning describes the source stream state observed when startup binds
// the invocation-state bucket. It lets a missing bucket be created only when
// this same startup created the stream, and lets a peer's concurrent creation
// be awaited without ever recreating bucket state that was lost.
type kvProvisioning struct {
	streamCreated   bool
	streamCreatedAt time.Time
	streamReplicas  int
}

// ensureKV binds the invocation-state bucket for lazy callers. It never creates
// a missing bucket: a delivery-time or cleanup-time bind has no fresh source
// stream to justify provisioning, so a missing bucket fails closed.
func (b *Backend) ensureKV(ctx context.Context) (jetstream.KeyValue, error) {
	return b.bindKV(ctx, kvProvisioning{}, false)
}

// provisionKV binds or, only when this startup created the source stream,
// creates the invocation-state bucket.
func (b *Backend) provisionKV(
	ctx context.Context, provision kvProvisioning,
) (jetstream.KeyValue, error) {
	return b.bindKV(ctx, provision, true)
}

func (b *Backend) bindKV(
	ctx context.Context, provision kvProvisioning, allowProvision bool,
) (jetstream.KeyValue, error) {
	b.kvMu.Lock()
	defer b.kvMu.Unlock()
	if b.kv != nil {
		return b.kv, nil
	}
	binding, created, err := b.bindOrProvisionKV(ctx, provision, allowProvision)
	if err != nil {
		return nil, err
	}
	b.kv = binding.kv
	b.log.Info(
		"NATS invocation-state bucket bound",
		kvLogAttrs(b.config.KVBucket, binding, created)...)
	return binding.kv, nil
}

func (b *Backend) bindOrProvisionKV(
	ctx context.Context, provision kvProvisioning, allowProvision bool,
) (keyValueBinding, bool, error) {
	binding, err := b.lookupKV(ctx)
	if err == nil {
		return binding, false, nil
	}
	if !errors.Is(err, jetstream.ErrBucketNotFound) {
		return keyValueBinding{}, false, err
	}
	if !allowProvision {
		return keyValueBinding{}, false, b.missingKVBucket()
	}
	if provision.streamCreated {
		return b.createKVBinding(ctx, provision.streamReplicas)
	}
	return b.awaitKVBinding(ctx, provision.streamCreatedAt)
}

// createKVBinding creates the bucket this startup owns and reads it back for
// validation. A concurrent creation is bound and validated rather than
// recreated. The create attempt happens once; only the read-back is retried
// within a bounded, cancel-aware grace, because a bucket that still cannot be
// observed is not something retrying creation would fix.
func (b *Backend) createKVBinding(
	ctx context.Context, replicas int,
) (keyValueBinding, bool, error) {
	createErr := b.createKV(ctx, replicas)
	created := createErr == nil
	if created {
		binding, err := b.lookupKV(ctx)
		if err == nil {
			return binding, true, nil
		}
		if !errors.Is(err, jetstream.ErrBucketNotFound) {
			return keyValueBinding{}, false, err
		}
	}
	// The bucket may already belong to a concurrent provisioner whose creation
	// won the race, or this creation succeeded but is not yet readable.
	binding, err := b.awaitNewKVBinding(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrBucketNotFound) {
			cause := createErr
			if cause == nil {
				cause = err
			}
			return keyValueBinding{}, false, fmt.Errorf(
				"nats: create key-value bucket %q: %w",
				b.config.KVBucket, redactedError(cause))
		}
		return keyValueBinding{}, false, err
	}
	return binding, created, nil
}

// awaitNewKVBinding polls for a bucket that a just-created stream should own.
// It never creates anything and gives up after the shared provisioning grace.
func (b *Backend) awaitNewKVBinding(
	ctx context.Context,
) (keyValueBinding, error) {
	deadline := time.Now().Add(DefaultProvisioningGrace)
	for {
		binding, err := b.lookupKV(ctx)
		if err == nil {
			return binding, nil
		}
		if !errors.Is(err, jetstream.ErrBucketNotFound) {
			return keyValueBinding{}, err
		}
		if !time.Now().Before(deadline) {
			return keyValueBinding{}, err
		}
		if !sleepContext(ctx, kvProvisioningPollInterval) {
			return keyValueBinding{}, ctx.Err()
		}
	}
}

// awaitKVBinding waits, within a bounded grace period, for a bucket that a peer
// provisioner is expected to create when the source stream was created moments
// ago. It never creates the bucket: once the grace expires, a missing bucket
// beside a stream that is not fresh is treated as possible state loss and fails
// closed. Cancellation stops the wait immediately.
func (b *Backend) awaitKVBinding(
	ctx context.Context, streamCreatedAt time.Time,
) (keyValueBinding, bool, error) {
	missing := b.missingKVBucket()
	if !streamProvisioningFresh(streamCreatedAt) {
		return keyValueBinding{}, false, missing
	}
	b.log.Info(
		"NATS invocation-state bucket pending; waiting for concurrent provisioning",
		"bucket", b.config.KVBucket, "grace", DefaultProvisioningGrace)
	timer := time.NewTimer(DefaultProvisioningGrace)
	defer timer.Stop()
	ticker := time.NewTicker(kvProvisioningPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return keyValueBinding{}, false, ctx.Err()
		case <-timer.C:
			return keyValueBinding{}, false, missing
		case <-ticker.C:
			binding, err := b.lookupKV(ctx)
			if err == nil {
				return binding, false, nil
			}
			if !errors.Is(err, jetstream.ErrBucketNotFound) {
				return keyValueBinding{}, false, err
			}
		}
	}
}

func (b *Backend) missingKVBucket() error {
	return fmt.Errorf(
		"nats: invocation-state bucket %q is missing for an existing stream",
		b.config.KVBucket)
}

// streamProvisioningFresh reports whether a source stream could still be inside
// the provisioning window of the peer that will create its bucket. A creation
// instant at or after now is treated as fresh, so a server clock ahead of the
// local one cannot disable the bounded wait.
func streamProvisioningFresh(created time.Time) bool {
	if created.IsZero() {
		return false
	}
	return time.Since(created) <= DefaultProvisioningGrace
}

func (b *Backend) createKV(ctx context.Context, replicas int) error {
	cfg := b.config.keyValueStreamConfig()
	if replicas > 0 {
		// Invocation state shares the source stream's durability.
		cfg.Replicas = replicas
	}
	if _, err := b.js.CreateStream(ctx, cfg); err != nil {
		return redactedError(err)
	}
	return nil
}

func streamLogAttrs(stream string, info *jetstream.StreamInfo, created bool) []any {
	cfg := info.Config
	return []any{
		"stream", stream,
		"created", created,
		"subjects", cfg.Subjects,
		"retention", cfg.Retention.String(),
		"storage", cfg.Storage.String(),
		"max_msgs", cfg.MaxMsgs,
		"max_bytes", cfg.MaxBytes,
		"max_age", cfg.MaxAge,
		"allow_msg_ttl", cfg.AllowMsgTTL,
		"allow_rollup", cfg.AllowRollup,
		"max_msgs_per_subject", cfg.MaxMsgsPerSubject,
		"discard_new_per_subject", cfg.DiscardNewPerSubject,
		"duplicate_window", cfg.Duplicates,
		"discard", cfg.Discard.String(),
		"replicas", cfg.Replicas,
	}
}

func consumerLogAttrs(consumer string, info jetstream.ConsumerInfo, created bool) []any {
	cfg := info.Config
	return []any{
		"consumer", consumer,
		"stream", info.Stream,
		"created", created,
		"ack_policy", cfg.AckPolicy.String(),
		"ack_wait", cfg.AckWait,
		"max_deliver", cfg.MaxDeliver,
		"max_ack_pending", cfg.MaxAckPending,
		"filter_subject", cfg.FilterSubject,
		"deliver_policy", cfg.DeliverPolicy.String(),
		"replay_policy", cfg.ReplayPolicy.String(),
		"replicas", cfg.Replicas,
		"backoff", cfg.BackOff,
	}
}

func kvLogAttrs(bucket string, binding keyValueBinding, created bool) []any {
	return []any{
		"bucket", bucket,
		"created", created,
		"storage", binding.config.Storage.String(),
		"history", binding.status.History(),
		"ttl", binding.status.TTL(),
		"max_bytes", binding.config.MaxBytes,
		"max_value_size", binding.config.MaxValueSize,
		"stream_max_msgs", binding.streamCfg.MaxMsgs,
		"stream_max_bytes", binding.streamCfg.MaxBytes,
		"stream_max_age", binding.streamCfg.MaxAge,
		"stream_max_msgs_per_subject", binding.streamCfg.MaxMsgsPerSubject,
		"replicas", binding.streamCfg.Replicas,
	}
}

// NewConsumer constructs one transport acquisition consumer over the shared
// connection. It deliberately returns *Consumer instead of broker.Consumer:
// this core has no handler dispatch or settlement wiring.
func (b *Backend) newConsumer(cfg ConsumerConfig) *Consumer {
	return newConsumer(b, cfg)
}

// NewTrimmer returns a native no-op: the stream's retention policy owns source
// retention, and Relay must not emulate its Redis ACK-aware trimming by deleting
// work that settlement still depends on.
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
