package nats

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// ErrResourceReplaced reports that the source stream or durable consumer Relay
// bound was deleted and recreated under the same name. JetStream restarts
// sequences with the new resource, so Relay stops instead of mixing two
// generations in one durable record.
var ErrResourceReplaced = errors.New("nats: transport resource was replaced")

// consumerGenerationMetadataKey stores Relay's durable consumer identity in the
// create-only durable consumer configuration. JetStream persists consumer
// configuration across server restarts, while a restored consumer's reported
// Created timestamp is reconstructed by the server and may differ from the
// value observed before the restart (nats-server 2.11.8 writes the metadata
// file slightly after the in-memory consumer is created). The identity is
// therefore created once with the consumer and compared across every bind,
// acquisition, settlement, floor, and inspection boundary. Existing consumers
// created before this metadata existed keep the legacy creation-timestamp
// identity; Relay never modifies an existing consumer to add it.
const consumerGenerationMetadataKey = "relay.consumer_generation"

// ResourceGeneration identifies the generation of the transport resources one
// delivery belongs to: the source stream and its durable consumer. The source
// stream half is the creation timestamp the JetStream server reports for the
// stream, which is persisted across restarts. The consumer half is Relay's
// durable consumer identity recorded in the consumer's create-only metadata when
// Relay created it, or the server-reported consumer creation timestamp for a
// pre-existing consumer without that identity. Both change when a resource is
// deleted and recreated under the same name.
//
// The generation is not a fencing token. It is client-visible resource
// metadata: it cannot prove that no third party replaced a resource between two
// observations, it is not compared atomically with an acknowledgment, and two
// resources created in the same nanosecond are indistinguishable. A replacement
// committed while Relay is binding could also mix the two halves into a
// generation that never existed; that is still a distinct key space, and the
// next bind or restart either refuses it or binds the replacement. Relay uses
// these values only to keep durable state from crossing a replacement boundary it
// can observe, and fails closed when the observed generation no longer matches
// the one it bound.
type ResourceGeneration struct {
	StreamCreatedNanos int64
	// ConsumerCreatedNanos is Relay's durable consumer identity for a consumer
	// created by a Relay that records one, or the legacy creation timestamp for
	// a consumer created before that identity existed. It remains an opaque
	// positive integer in every persisted format.
	ConsumerCreatedNanos int64
}

// NewResourceGeneration derives the delivery generation from the creation
// timestamps JetStream reports for the source stream and its durable consumer.
// A zero timestamp stays zero, and the generation is then unknown. Callers
// deriving the generation of a Relay-bound consumer from JetStream metadata
// should use NewResourceGenerationFromConsumer so the durable consumer identity
// is honored.
func NewResourceGeneration(streamCreated, consumerCreated time.Time) ResourceGeneration {
	return ResourceGeneration{
		StreamCreatedNanos:   creationNanos(streamCreated),
		ConsumerCreatedNanos: creationNanos(consumerCreated),
	}
}

// NewResourceGenerationFromConsumer derives the delivery generation from the
// source stream's creation timestamp and a durable consumer observed through
// JetStream. A consumer carrying Relay's durable identity uses it; an older or
// operator-provisioned consumer without that identity falls back to its
// server-reported creation timestamp. The returned generation is incomplete
// (zero) when either half cannot be observed.
func NewResourceGenerationFromConsumer(
	streamCreated time.Time, consumer *jetstream.ConsumerInfo,
) (ResourceGeneration, error) {
	if consumer == nil {
		return ResourceGeneration{}, fmt.Errorf(
			"nats: cannot derive a resource generation without consumer info")
	}
	streamNanos := creationNanos(streamCreated)
	if streamNanos <= 0 {
		return ResourceGeneration{}, fmt.Errorf(
			"nats: stream reports no usable creation time")
	}
	consumerIdentity, err := consumerGenerationIdentity(*consumer)
	if err != nil {
		return ResourceGeneration{}, err
	}
	return ResourceGeneration{
		StreamCreatedNanos:   streamNanos,
		ConsumerCreatedNanos: consumerIdentity,
	}, nil
}

// newConsumerGenerationIdentity returns a fresh non-zero identity for a durable
// consumer Relay is about to create.
func newConsumerGenerationIdentity() (int64, error) {
	var buf [8]byte
	for {
		if _, err := rand.Read(buf[:]); err != nil {
			return 0, fmt.Errorf("nats: generate consumer generation: %w", err)
		}
		identity := int64(binary.BigEndian.Uint64(buf[:]) & 0x7fffffffffffffff)
		if identity > 0 {
			return identity, nil
		}
	}
}

// consumerGenerationIdentity extracts the durable consumer identity from
// JetStream consumer metadata. A malformed stored identity fails closed rather
// than silently falling back to a timestamp that could alias another consumer
// generation. A consumer without the metadata keeps the legacy creation
// timestamp identity so pre-existing consumers remain bindable.
func consumerGenerationIdentity(consumer jetstream.ConsumerInfo) (int64, error) {
	if value, ok := consumer.Config.Metadata[consumerGenerationMetadataKey]; ok {
		identity, err := strconv.ParseInt(value, 10, 64)
		if err != nil || identity <= 0 {
			return 0, fmt.Errorf(
				"nats: consumer %q has an invalid durable identity", consumer.Name)
		}
		return identity, nil
	}
	nanos := creationNanos(consumer.Created)
	if nanos <= 0 {
		return 0, fmt.Errorf(
			"nats: consumer %q reports no durable identity or usable creation time",
			consumer.Name)
	}
	return nanos, nil
}

func creationNanos(created time.Time) int64 {
	if created.IsZero() {
		return 0
	}
	return created.UnixNano()
}

// known reports whether both generation components are present: the stream
// creation timestamp and the consumer identity.
func (g ResourceGeneration) known() bool {
	return g.StreamCreatedNanos > 0 && g.ConsumerCreatedNanos > 0
}

// String renders the generation for diagnostics.
func (g ResourceGeneration) String() string {
	return fmt.Sprintf("%d:%d", g.StreamCreatedNanos, g.ConsumerCreatedNanos)
}

// observeStreamCreation records the source stream's creation timestamp and fails
// closed once the same stream name reports a different one. It is a lifecycle
// boundary, not a fence: it runs when Relay binds the resource, so a replacement
// performed while no Relay process is running is caught at the next bind.
func (b *Backend) observeStreamCreation(created time.Time) error {
	nanos := creationNanos(created)
	if nanos <= 0 {
		return fmt.Errorf(
			"nats: stream %q reports no usable creation time", b.config.Stream)
	}
	b.generationMu.Lock()
	defer b.generationMu.Unlock()
	switch {
	case b.generation.StreamCreatedNanos == 0:
		b.generation.StreamCreatedNanos = nanos
	case b.generation.StreamCreatedNanos != nanos:
		return fmt.Errorf("%w: stream %q", ErrResourceReplaced, b.config.Stream)
	}
	return nil
}

// observeConsumer records the durable consumer identity observed on the
// configured consumer and fails closed once an already bound consumer name
// reports a different one. A recreated consumer has a different identity and
// restarts its own sequence, so its state must not be reused.
func (b *Backend) observeConsumer(info jetstream.ConsumerInfo) error {
	identity, err := consumerGenerationIdentity(info)
	if err != nil {
		return err
	}
	return b.observeConsumerIdentity(identity)
}

func (b *Backend) observeConsumerIdentity(identity int64) error {
	b.generationMu.Lock()
	defer b.generationMu.Unlock()
	switch {
	case b.generation.ConsumerCreatedNanos == 0:
		b.generation.ConsumerCreatedNanos = identity
	case b.generation.ConsumerCreatedNanos != identity:
		return fmt.Errorf("%w: consumer %q", ErrResourceReplaced, b.config.Consumer)
	}
	return nil
}

// errGenerationNotBound reports that this process has not bound the configured
// stream and consumer yet, so it has no generation to compare against.
var errGenerationNotBound = errors.New("nats: transport resource generation is not bound")

// boundGeneration returns the resource generation this backend observed when it
// bound the stream and consumer. An incomplete binding reports
// errGenerationNotBound: no delivery identity is ever derived from unknown
// resource metadata, but a read-only or settlement path may be handed an
// identity that carries its own generation.
func (b *Backend) boundGeneration() (ResourceGeneration, error) {
	b.generationMu.Lock()
	defer b.generationMu.Unlock()
	if !b.generation.known() {
		return ResourceGeneration{}, fmt.Errorf(
			"%w: stream %q consumer %q",
			errGenerationNotBound, b.config.Stream, b.config.Consumer)
	}
	return b.generation, nil
}

// verifyConsumerGeneration reports whether the configured durable consumer still
// belongs to the delivery's resource generation. It is called immediately before
// an acknowledgment request so that a replacement Relay already observed stops
// the ACK instead of letting it reach a delivery of the replacement at the same
// sequence. It is a metadata comparison made before the request, never an atomic
// fence.
func (b *Backend) verifyConsumerGeneration(
	ctx context.Context, identity MessageIdentity,
) error {
	if !identity.valid() ||
		identity.Stream != b.config.Stream ||
		identity.Consumer != b.config.Consumer {
		return fmt.Errorf(
			"nats: delivery identity %q does not belong to stream %q consumer %q",
			identity.String(), b.config.Stream, b.config.Consumer,
		)
	}
	stream, err := b.js.Stream(ctx, identity.Stream)
	if err != nil {
		return fmt.Errorf(
			"nats: consumer %q generation: %w", identity.Consumer, redactedError(err))
	}
	// stream.Consumer fetches fresh ConsumerInfo from the server and stores it
	// on the returned handle. Reading that just-fetched observation avoids a
	// duplicate CONSUMER.INFO request while preserving the pre-ACK boundary;
	// never substitute info cached by an earlier bind or acquisition.
	consumer, err := stream.Consumer(ctx, identity.Consumer)
	if err != nil {
		return fmt.Errorf(
			"nats: consumer %q generation: %w", identity.Consumer, redactedError(err))
	}
	return validateConsumerGeneration(consumer.CachedInfo(), identity)
}

func validateConsumerGeneration(
	info *jetstream.ConsumerInfo, identity MessageIdentity,
) error {
	if info == nil {
		return fmt.Errorf(
			"nats: consumer %q generation: consumer lookup returned no info",
			identity.Consumer)
	}
	if info.Stream != identity.Stream || info.Name != identity.Consumer {
		return fmt.Errorf(
			"nats: consumer %q reported stream %q consumer %q",
			identity.Consumer, info.Stream, info.Name)
	}
	observed, err := consumerGenerationIdentity(*info)
	if err != nil {
		return fmt.Errorf(
			"nats: consumer %q generation: %w",
			identity.Consumer, redactedError(err))
	}
	if observed != identity.Generation.ConsumerCreatedNanos {
		return fmt.Errorf(
			"%w: consumer %q", ErrResourceReplaced, identity.Consumer)
	}
	return nil
}

// validateDeliveryIdentity checks that one delivery identity belongs to the
// configured stream and consumer, carries a complete resource generation, and —
// once this process has bound resources — matches the generation it bound. A
// handle from another generation therefore can never read, claim, authorize, or
// settle this process's state.
func (b *Backend) validateDeliveryIdentity(identity MessageIdentity) error {
	if !identity.valid() ||
		identity.Stream != b.config.Stream ||
		identity.Consumer != b.config.Consumer {
		return fmt.Errorf(
			"nats: delivery identity %q does not belong to stream %q consumer %q",
			identity.String(), b.config.Stream, b.config.Consumer,
		)
	}
	generation, err := b.boundGeneration()
	if err != nil {
		if errors.Is(err, errGenerationNotBound) {
			return nil
		}
		return err
	}
	if identity.Generation != generation {
		return fmt.Errorf(
			"%w: delivery %s belongs to generation %s, bound generation is %s",
			ErrResourceReplaced, identity, identity.Generation, generation,
		)
	}
	return nil
}
