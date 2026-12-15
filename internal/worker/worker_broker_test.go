//go:build !integration && !e2e

package worker

import (
	"strings"
	"testing"
	"time"

	brokernats "relay/internal/broker/nats"
	"relay/internal/config"
	"relay/internal/testutil"
)

// TestOpenBrokerNATSRequiresResolvedSettings proves the NATS composition seam
// validates the resolved transport settings before any client exists, and never
// falls back to the Redis requirements.
func TestOpenBrokerNATSRequiresResolvedSettings(t *testing.T) {
	_, err := openBroker(config.Config{Broker: config.BrokerNATS}, testutil.DiscardLogger())
	if err == nil {
		t.Fatal("openBroker(nats without settings) = nil error, want a configuration error")
	}
	if !strings.Contains(err.Error(), "URI is required") {
		t.Fatalf("openBroker(nats) error = %q, want a missing NATS URI error", err)
	}
	for _, redisOnly := range []string{"REDIS_URI", "REDIS_STREAM", "REDIS_GROUP"} {
		if strings.Contains(err.Error(), redisOnly) {
			t.Fatalf("openBroker(nats) error = %q, must not require %s", err, redisOnly)
		}
	}
}

// TestOpenBrokerRejectsUnrecognizedSelection proves the composition seam stays
// defensive even if the configuration guard is bypassed: a selection the
// configuration layer did not approve never constructs a backend.
func TestOpenBrokerRejectsUnrecognizedSelection(t *testing.T) {
	_, err := openBroker(config.Config{Broker: "amqp"}, testutil.DiscardLogger())
	if err == nil {
		t.Fatal("openBroker(unrecognized selection) = nil error, want a not-implemented error")
	}
	if !strings.Contains(err.Error(), "not implemented") {
		t.Fatalf("openBroker(unrecognized selection) error = %q, want a not-implemented error", err)
	}
}

// TestOpenBrokerRejectsInvalidRedisURI proves a malformed address is reported
// before any client is used, preserving the worker's pre-resource failure.
func TestOpenBrokerRejectsInvalidRedisURI(t *testing.T) {
	_, err := openBroker(config.Config{
		Broker:      config.BrokerRedis,
		RedisURI:    "redis://default:s3cr3t-pw@:63799x",
		RedisStream: "events",
		RedisGroup:  "relay",
	}, testutil.DiscardLogger())
	if err == nil {
		t.Fatal("openBroker(invalid redis URI) = nil error, want error")
	}
	if strings.Contains(err.Error(), "s3cr3t-pw") {
		t.Fatalf("error leaks credentials: %q", err.Error())
	}
}

// TestNATSBrokerConfigMapsResolvedSettings pins the mapping from the worker
// configuration onto the transport core: NODE_ID is the connection name, while
// the shared NATS_* namespace names the stream, subject, durable consumer, and
// state bucket.
func TestNATSBrokerConfigMapsResolvedSettings(t *testing.T) {
	retention := 12 * time.Hour
	cfg := config.Config{
		Broker:              config.BrokerNATS,
		NodeID:              "node-a",
		InvocationRetention: retention,
		NATS: config.NATSConfig{
			URI:                 "nats://nats:4222",
			Stream:              "relay_stream",
			Subject:             "relay.events",
			Consumer:            "relay_workers",
			KVBucket:            "relay_state_bucket",
			InvocationRetention: retention,
		},
	}
	want := brokernats.Config{
		URI:                 "nats://nats:4222",
		NodeID:              "node-a",
		Stream:              "relay_stream",
		Subject:             "relay.events",
		Consumer:            "relay_workers",
		KVBucket:            "relay_state_bucket",
		InvocationRetention: &retention,
	}
	got := natsBrokerConfig(cfg)
	if got.InvocationRetention == nil || *got.InvocationRetention != retention {
		t.Fatalf("natsBrokerConfig invocation retention = %v, want %s",
			got.InvocationRetention, retention)
	}
	got.InvocationRetention = nil
	want.InvocationRetention = nil
	if got != want {
		t.Fatalf("natsBrokerConfig = %+v, want %+v", got, want)
	}
}
