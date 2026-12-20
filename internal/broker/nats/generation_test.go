package nats

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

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
	if err := backend.observeConsumer(jetstream.ConsumerInfo{
		Name:    "relay",
		Created: time.Unix(0, testGeneration.ConsumerCreatedNanos).UTC(),
	}); err != nil {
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
	if err := backend.observeConsumer(jetstream.ConsumerInfo{
		Name:    "relay",
		Created: testConsumerCreated(),
	}); err != nil {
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
	if err := backend.observeConsumer(jetstream.ConsumerInfo{
		Name:    "relay",
		Created: testConsumerCreated().Add(time.Second),
	}); !errors.Is(err, ErrResourceReplaced) {
		t.Fatalf("recreated consumer error = %v, want ErrResourceReplaced", err)
	}
	if err := backend.observeStreamCreation(time.Time{}); err == nil {
		t.Fatal("a missing stream creation time was accepted")
	}
	if err := backend.observeConsumer(jetstream.ConsumerInfo{
		Name:    "relay",
		Created: time.Time{},
	}); err == nil {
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

func TestConsumerGenerationIdentityPrefersDurableMetadata(t *testing.T) {
	const durableIdentity int64 = 424242
	created := testConsumerCreated()
	consumer := jetstream.ConsumerInfo{
		Name:    "relay",
		Created: created,
		Config: jetstream.ConsumerConfig{
			Durable: "relay",
			Metadata: map[string]string{
				consumerGenerationMetadataKey: strconv.FormatInt(durableIdentity, 10),
			},
		},
	}

	identity, err := consumerGenerationIdentity(consumer)
	if err != nil {
		t.Fatalf("consumerGenerationIdentity: %v", err)
	}
	if identity != durableIdentity {
		t.Fatalf("consumer identity = %d, want durable metadata identity %d",
			identity, durableIdentity)
	}

	generation, err := NewResourceGenerationFromConsumer(
		testStreamCreated(), &consumer)
	if err != nil {
		t.Fatalf("NewResourceGenerationFromConsumer: %v", err)
	}
	want := ResourceGeneration{
		StreamCreatedNanos:   testGeneration.StreamCreatedNanos,
		ConsumerCreatedNanos: durableIdentity,
	}
	if generation != want {
		t.Fatalf("resource generation = %s, want %s", generation, want)
	}

	restarted := consumer
	restarted.Created = created.Add(3 * time.Millisecond)
	restartedGeneration, err := NewResourceGenerationFromConsumer(
		testStreamCreated(), &restarted)
	if err != nil {
		t.Fatalf("NewResourceGenerationFromConsumer after restart: %v", err)
	}
	if restartedGeneration != generation {
		t.Fatalf(
			"resource generation after creation-timestamp drift = %s, want %s",
			restartedGeneration, generation)
	}

	replaced := consumer
	replaced.Config.Metadata = map[string]string{
		consumerGenerationMetadataKey: strconv.FormatInt(durableIdentity+1, 10),
	}
	replacedGeneration, err := NewResourceGenerationFromConsumer(
		testStreamCreated(), &replaced)
	if err != nil {
		t.Fatalf("NewResourceGenerationFromConsumer for replacement: %v", err)
	}
	if replacedGeneration == generation {
		t.Fatal("a replaced consumer kept the previous durable identity")
	}
}

func TestConsumerGenerationIdentityFallsBackToLegacyCreationTime(t *testing.T) {
	consumer := jetstream.ConsumerInfo{
		Name:    "relay",
		Created: testConsumerCreated(),
		Config:  jetstream.ConsumerConfig{Durable: "relay"},
	}
	identity, err := consumerGenerationIdentity(consumer)
	if err != nil {
		t.Fatalf("consumerGenerationIdentity: %v", err)
	}
	if identity != testGeneration.ConsumerCreatedNanos {
		t.Fatalf("legacy consumer identity = %d, want creation timestamp %d",
			identity, testGeneration.ConsumerCreatedNanos)
	}
	generation, err := NewResourceGenerationFromConsumer(
		testStreamCreated(), &consumer)
	if err != nil {
		t.Fatalf("NewResourceGenerationFromConsumer: %v", err)
	}
	if want := NewResourceGeneration(
		testStreamCreated(), testConsumerCreated()); generation != want {
		t.Fatalf("legacy generation = %s, want %s", generation, want)
	}
}

func TestConsumerGenerationIdentityRejectsInvalidDurableIdentity(t *testing.T) {
	for _, value := range []string{"", "0", "-1", "not-a-number"} {
		consumer := jetstream.ConsumerInfo{
			Name:    "relay",
			Created: testConsumerCreated(),
			Config: jetstream.ConsumerConfig{
				Durable:  "relay",
				Metadata: map[string]string{consumerGenerationMetadataKey: value},
			},
		}
		if _, err := consumerGenerationIdentity(consumer); err == nil {
			t.Fatalf("invalid durable identity %q was accepted", value)
		}
	}

	consumer := jetstream.ConsumerInfo{Name: "relay"}
	if _, err := consumerGenerationIdentity(consumer); err == nil {
		t.Fatal("a consumer with neither durable identity nor creation time was accepted")
	}
	if _, err := NewResourceGenerationFromConsumer(testStreamCreated(), nil); err == nil {
		t.Fatal("missing consumer info was accepted")
	}
	if _, err := NewResourceGenerationFromConsumer(time.Time{}, &consumer); err == nil {
		t.Fatal("missing stream creation time was accepted")
	}
}

func TestObserveConsumerUsesDurableIdentityAcrossCreationDrift(t *testing.T) {
	backend := newGenerationBackend()
	consumer := jetstream.ConsumerInfo{
		Name:    "relay",
		Created: testConsumerCreated(),
		Config: jetstream.ConsumerConfig{
			Durable: "relay",
			Metadata: map[string]string{
				consumerGenerationMetadataKey: strconv.FormatInt(9001, 10),
			},
		},
	}
	if err := backend.observeConsumer(consumer); err != nil {
		t.Fatalf("first observeConsumer: %v", err)
	}
	drifted := consumer
	drifted.Created = consumer.Created.Add(2 * time.Millisecond)
	if err := backend.observeConsumer(drifted); err != nil {
		t.Fatalf("observeConsumer after creation drift: %v", err)
	}
	replaced := consumer
	replaced.Config.Metadata = map[string]string{
		consumerGenerationMetadataKey: strconv.FormatInt(9002, 10),
	}
	if err := backend.observeConsumer(replaced); !errors.Is(
		err, ErrResourceReplaced) {
		t.Fatalf("observeConsumer replacement error = %v, want ErrResourceReplaced",
			err)
	}
}

func TestValidateConsumerGenerationRejectsReplacementAndMissingInfo(t *testing.T) {
	identity := settlementTestIdentity(7)
	valid := jetstream.ConsumerInfo{
		Stream:  "events",
		Name:    "relay",
		Created: testConsumerCreated(),
	}
	if err := validateConsumerGeneration(&valid, identity); err != nil {
		t.Fatalf("validateConsumerGeneration(valid): %v", err)
	}
	if err := validateConsumerGeneration(nil, identity); err == nil {
		t.Fatal("validateConsumerGeneration accepted missing consumer info")
	}
	foreignStream := valid
	foreignStream.Stream = "other"
	if err := validateConsumerGeneration(&foreignStream, identity); err == nil {
		t.Fatal("validateConsumerGeneration accepted another stream's consumer")
	}
	foreignName := valid
	foreignName.Name = "other"
	if err := validateConsumerGeneration(&foreignName, identity); err == nil {
		t.Fatal("validateConsumerGeneration accepted another consumer's info")
	}
	replaced := valid
	replaced.Config.Metadata = map[string]string{
		consumerGenerationMetadataKey: strconv.FormatInt(
			identity.Generation.ConsumerCreatedNanos+1, 10),
	}
	if err := validateConsumerGeneration(
		&replaced, identity,
	); !errors.Is(err, ErrResourceReplaced) {
		t.Fatalf("validateConsumerGeneration(replaced) error = %v, want ErrResourceReplaced", err)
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
