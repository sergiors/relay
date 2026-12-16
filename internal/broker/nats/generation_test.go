package nats

import (
	"errors"
	"testing"
	"time"

	"relay/internal/testutil"
)

func testStreamCreated() time.Time {
	return time.Unix(0, 1700000000000000001).UTC()
}

func testConsumerCreated() time.Time {
	return time.Unix(0, 1700000000000000002).UTC()
}

func newGenerationBackend() *Backend {
	return &Backend{
		config: Config{Stream: "events", Consumer: "relay"},
		log:    testutil.DiscardLogger(),
	}
}

// bindTestGeneration binds the backend to the fixture generation so delivery
// identities built by the shared fixtures match it.
func bindTestGeneration(t *testing.T, backend *Backend) {
	t.Helper()
	if err := backend.observeStreamCreation(
		time.Unix(0, testGeneration.StreamCreatedNanos).UTC(),
	); err != nil {
		t.Fatalf("observe stream creation: %v", err)
	}
	if err := backend.observeConsumerCreation(
		time.Unix(0, testGeneration.ConsumerCreatedNanos).UTC(),
	); err != nil {
		t.Fatalf("observe consumer creation: %v", err)
	}
}

func TestResourceGenerationBindingDetectsReplacement(t *testing.T) {
	backend := newGenerationBackend()
	if _, err := backend.boundGeneration(); err == nil {
		t.Fatal("an unbound backend reported a resource generation")
	}
	if err := backend.observeStreamCreation(testStreamCreated()); err != nil {
		t.Fatalf("observe stream creation: %v", err)
	}
	if _, err := backend.boundGeneration(); err == nil {
		t.Fatal("a partially bound backend reported a resource generation")
	}
	if err := backend.observeConsumerCreation(testConsumerCreated()); err != nil {
		t.Fatalf("observe consumer creation: %v", err)
	}
	generation, err := backend.boundGeneration()
	if err != nil {
		t.Fatalf("boundGeneration: %v", err)
	}
	want := NewResourceGeneration(testStreamCreated(), testConsumerCreated())
	if generation != want {
		t.Fatalf("boundGeneration = %s, want %s", generation, want)
	}

	if err := backend.observeStreamCreation(testStreamCreated()); err != nil {
		t.Fatalf("re-observing the same stream failed: %v", err)
	}
	replaced := testStreamCreated().Add(time.Second)
	if err := backend.observeStreamCreation(replaced); !errors.Is(err, ErrResourceReplaced) {
		t.Fatalf("recreated stream error = %v, want ErrResourceReplaced", err)
	}
	if err := backend.observeConsumerCreation(
		testConsumerCreated().Add(time.Second),
	); !errors.Is(err, ErrResourceReplaced) {
		t.Fatalf("recreated consumer error = %v, want ErrResourceReplaced", err)
	}
	if err := backend.observeStreamCreation(time.Time{}); err == nil {
		t.Fatal("a missing stream creation time was accepted")
	}
	if err := backend.observeConsumerCreation(time.Time{}); err == nil {
		t.Fatal("a missing consumer creation time was accepted")
	}
}

func TestValidateDeliveryIdentityRequiresBoundGeneration(t *testing.T) {
	backend := newGenerationBackend()
	identity := settlementTestIdentity(4)
	if err := backend.validateDeliveryIdentity(identity); err != nil {
		t.Fatalf("an unbound backend rejected a complete delivery identity: %v",
			err)
	}
	incomplete := identity
	incomplete.Generation = ResourceGeneration{}
	if err := backend.validateDeliveryIdentity(incomplete); err == nil {
		t.Fatal("an identity without a resource generation was accepted")
	}
	bindTestGeneration(t, backend)
	if err := backend.validateDeliveryIdentity(identity); err != nil {
		t.Fatalf("validateDeliveryIdentity: %v", err)
	}

	foreignGeneration := identity
	foreignGeneration.Generation.ConsumerCreatedNanos++
	if err := backend.validateDeliveryIdentity(foreignGeneration); !errors.Is(
		err, ErrResourceReplaced) {
		t.Fatalf("foreign generation error = %v, want ErrResourceReplaced", err)
	}

	foreignStream := identity
	foreignStream.Stream = "other"
	if err := backend.validateDeliveryIdentity(foreignStream); err == nil {
		t.Fatal("a delivery from another stream was accepted")
	}
}

func TestSettleDeliveryRefusesHandleFromAnotherGeneration(t *testing.T) {
	backend := newGenerationBackend()
	bindTestGeneration(t, backend)
	identity := settlementTestIdentity(5)
	identity.Generation.StreamCreatedNanos++
	message := TransportMessage{
		Identity: identity,
		ack:      newTestAckHandle(identity, 1),
	}
	if _, err := backend.SettleDelivery(
		t.Context(), message, &markDLQStore{},
	); !errors.Is(err, ErrResourceReplaced) {
		t.Fatalf("SettleDelivery error = %v, want ErrResourceReplaced", err)
	}
	if _, err := backend.AuthorizeSettlement(
		t.Context(), message, testutil.DiscardLogger(), &markDLQStore{}, nil,
	); !errors.Is(err, ErrResourceReplaced) {
		t.Fatalf("AuthorizeSettlement error = %v, want ErrResourceReplaced", err)
	}
}
