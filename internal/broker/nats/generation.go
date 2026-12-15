package nats

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrResourceReplaced reports that the source stream or durable consumer Relay
// bound was deleted and recreated under the same name. JetStream restarts
// sequences with the new resource, so Relay stops instead of mixing two
// generations in one durable record.
var ErrResourceReplaced = errors.New("nats: transport resource was replaced")

// ResourceGeneration identifies the generation of the transport resources one
// delivery belongs to: the source stream and its durable consumer. It is derived
// from the creation timestamps the JetStream server reports for those resources,
// which change when either is deleted and recreated under the same name.
//
// Creation timestamps are not fencing tokens. They are client-visible resource
// metadata: they cannot prove that no third party replaced a resource between two
// observations, they are not compared atomically with an acknowledgment, and two
// resources created in the same nanosecond are indistinguishable. A replacement
// committed while Relay is binding could also mix the two halves into a
// generation that never existed; that is still a distinct key space, and the
// next bind or restart either refuses it or binds the replacement. Relay uses
// these values only to keep durable state from crossing a replacement boundary it
// can observe, and fails closed when the observed generation no longer matches
// the one it bound.
type ResourceGeneration struct {
	StreamCreatedNanos   int64
	ConsumerCreatedNanos int64
}

// NewResourceGeneration derives the delivery generation from the creation
// timestamps JetStream reports for the source stream and its durable consumer. A
// zero timestamp stays zero, and the generation is then unknown.
func NewResourceGeneration(streamCreated, consumerCreated time.Time) ResourceGeneration {
	return ResourceGeneration{
		StreamCreatedNanos:   creationNanos(streamCreated),
		ConsumerCreatedNanos: creationNanos(consumerCreated),
	}
}

func creationNanos(created time.Time) int64 {
	if created.IsZero() {
		return 0
	}
	return created.UnixNano()
}

// known reports whether both resource creation timestamps were observed.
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

// observeConsumerCreation records the durable consumer's creation timestamp and
// fails closed once the same consumer name reports a different one. A recreated
// consumer restarts its own sequence, so its state must not be reused.
func (b *Backend) observeConsumerCreation(created time.Time) error {
	nanos := creationNanos(created)
	if nanos <= 0 {
		return fmt.Errorf(
			"nats: consumer %q reports no usable creation time", b.config.Consumer)
	}
	b.generationMu.Lock()
	defer b.generationMu.Unlock()
	switch {
	case b.generation.ConsumerCreatedNanos == 0:
		b.generation.ConsumerCreatedNanos = nanos
	case b.generation.ConsumerCreatedNanos != nanos:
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
	consumer, err := stream.Consumer(ctx, identity.Consumer)
	if err != nil {
		return fmt.Errorf(
			"nats: consumer %q generation: %w", identity.Consumer, redactedError(err))
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return fmt.Errorf(
			"nats: consumer %q generation: %w", identity.Consumer, redactedError(err))
	}
	if info.Stream != identity.Stream || info.Name != identity.Consumer {
		return fmt.Errorf(
			"nats: consumer %q reported stream %q consumer %q",
			identity.Consumer, info.Stream, info.Name)
	}
	if creationNanos(info.Created) != identity.Generation.ConsumerCreatedNanos {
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
