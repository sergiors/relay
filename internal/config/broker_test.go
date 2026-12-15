package config

import (
	"strings"
	"testing"
)

// TestLoadBroker pins the closed BROKER selector: unset/empty defaults to redis,
// the value is matched case-insensitively with surrounding whitespace ignored,
// nats is a recognized selector whose operational support is gated by Load, and
// any other value is invalid. There is no fallback alias.
func TestLoadBroker(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    string
		wantErr string
	}{
		{"unset", "", BrokerRedis, ""},
		{"empty", "   ", BrokerRedis, ""},
		{"explicit redis", "redis", BrokerRedis, ""},
		{"mixed case redis", " Redis ", BrokerRedis, ""},
		{"nats recognized", "nats", BrokerNATS, ""},
		{"mixed case nats", "NATS", BrokerNATS, ""},
		{"kafka invalid", "kafka", "", "invalid BROKER"},
		{"unknown invalid", "amqp", "", "invalid BROKER"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("BROKER", tt.value)
			got, err := LoadBroker()
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("LoadBroker() = %q, nil; want error containing %q", got, tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("LoadBroker() error = %q, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadBroker() error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("LoadBroker() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestLoadDefaultsToRedisBroker proves the unset default flows through Load and
// keeps the existing Redis path intact: the REDIS_* values are required and
// resolved exactly as before.
func TestLoadDefaultsToRedisBroker(t *testing.T) {
	setRequiredEnv(t)
	cfg := mustLoad(t)
	if cfg.Broker != BrokerRedis {
		t.Fatalf("Broker = %q, want %q", cfg.Broker, BrokerRedis)
	}
	if cfg.RedisURI != "redis:6379" || cfg.RedisStream != "stream" || cfg.RedisGroup != "group" {
		t.Fatalf("redis settings = %+v, want the sentinel values", cfg)
	}
}

// TestLoadExplicitRedisBroker proves an explicit BROKER=redis follows the same
// configuration path as the default.
func TestLoadExplicitRedisBroker(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("BROKER", "redis")
	cfg := mustLoad(t)
	if cfg.Broker != BrokerRedis {
		t.Fatalf("Broker = %q, want %q", cfg.Broker, BrokerRedis)
	}
	if cfg.RedisStream != "stream" || cfg.RedisGroup != "group" {
		t.Fatalf("redis settings = %+v, want the sentinel values", cfg)
	}
}

// TestLoadNATSRequiresApprovedSettings proves the approved NATS configuration
// TestLoadNATSRequiresURI proves the approved NATS surface fails closed on a
// missing endpoint, while no Redis setting is read for the NATS selection.
func TestLoadNATSRequiresURI(t *testing.T) {
	t.Setenv("BROKER", "nats")
	t.Setenv("REDIS_URI", "")
	t.Setenv("REDIS_STREAM", "")
	t.Setenv("REDIS_GROUP", "")
	t.Setenv("REDIS_STREAM_RETENTION", "not-a-duration")
	t.Setenv("REDIS_INVOCATION_RETENTION", "not-a-duration")
	t.Setenv("NATS_URI", "")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() with BROKER=nats = nil error, want a missing-setting error")
	}
	if !strings.Contains(err.Error(), "NATS_URI") {
		t.Fatalf("Load() error = %q, want it to name NATS_URI", err)
	}
	for _, variable := range []string{"REDIS_URI", "REDIS_STREAM", "REDIS_GROUP"} {
		if strings.Contains(err.Error(), variable) {
			t.Fatalf("Load() error = %q, must not require %s for BROKER=nats", err, variable)
		}
	}
}

// TestLoadNATSValidatedSettingsStillGated proves the operational gate runs after
// the approved NATS settings validate and before DATABASE_URI, NODE_ID, or any
// broker client is required; the returned Config still carries the resolved NATS
// surface for the worker composition.
func TestLoadNATSValidatedSettingsStillGated(t *testing.T) {
	t.Setenv("BROKER", "nats")
	setNATSEnv(t)
	t.Setenv("DATABASE_URI", "")
	t.Setenv("NODE_ID", "")
	t.Setenv("REDIS_URI", "")
	t.Setenv("REDIS_STREAM", "")
	t.Setenv("REDIS_GROUP", "")

	cfg, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() with BROKER=nats = nil error, want not-implemented error")
	}
	if !strings.Contains(err.Error(), "not implemented") {
		t.Fatalf("Load() error = %q, want not implemented", err)
	}
	for _, variable := range []string{"DATABASE_URI", "NODE_ID", "REDIS_URI"} {
		if strings.Contains(err.Error(), variable) {
			t.Fatalf("Load() error = %q, must fail before requiring %s", err, variable)
		}
	}
	wantNATS := NATSConfig{
		URI:                 "nats://nats:4222",
		Stream:              DefaultNATSStream,
		Subject:             DefaultNATSSubject,
		Consumer:            DefaultNATSConsumer,
		KVBucket:            DefaultNATSKVBucket,
		InvocationRetention: DefaultInvocationRetention,
	}
	if cfg.NATS != wantNATS {
		t.Fatalf("Config.NATS = %+v, want the resolved surface %+v", cfg.NATS, wantNATS)
	}
}

// TestLoadNATSConfigDefaults pins the approved namespace defaults and proves no
// NATS_GROUP alias is honored.
func TestLoadNATSConfigDefaults(t *testing.T) {
	setNATSEnv(t)
	cfg, err := LoadNATSConfig()
	if err != nil {
		t.Fatalf("LoadNATSConfig: %v", err)
	}
	want := NATSConfig{
		URI:                 "nats://nats:4222",
		Stream:              DefaultNATSStream,
		Subject:             DefaultNATSSubject,
		Consumer:            DefaultNATSConsumer,
		KVBucket:            DefaultNATSKVBucket,
		InvocationRetention: DefaultInvocationRetention,
	}
	if cfg != want {
		t.Fatalf("LoadNATSConfig = %+v, want %+v", cfg, want)
	}
	if want.Stream != "events" || want.Subject != "events" ||
		want.Consumer != "relay" || want.KVBucket != "relay_state" {
		t.Fatalf("approved NATS defaults changed: %+v", want)
	}
}

// TestLoadNATSConfigOverrides proves every approved namespace setting is read
// from its own variable.
func TestLoadNATSConfigOverrides(t *testing.T) {
	setNATSEnv(t)
	t.Setenv("NATS_STREAM", "custom_stream")
	t.Setenv("NATS_SUBJECT", "custom.events")
	t.Setenv("NATS_CONSUMER", "custom_consumer")
	t.Setenv("NATS_KV_BUCKET", "custom_state")

	cfg, err := LoadNATSConfig()
	if err != nil {
		t.Fatalf("LoadNATSConfig: %v", err)
	}
	if cfg.Stream != "custom_stream" ||
		cfg.Subject != "custom.events" ||
		cfg.Consumer != "custom_consumer" ||
		cfg.KVBucket != "custom_state" {
		t.Fatalf("LoadNATSConfig = %+v, want the override values", cfg)
	}
}

// TestLoadNATSConfigIgnoresGroupAlias proves NATS_GROUP is not an alias for the
// durable consumer.
func TestLoadNATSConfigIgnoresGroupAlias(t *testing.T) {
	setNATSEnv(t)
	t.Setenv("NATS_GROUP", "unapproved")

	cfg, err := LoadNATSConfig()
	if err != nil {
		t.Fatalf("LoadNATSConfig: %v", err)
	}
	if cfg.Consumer != DefaultNATSConsumer {
		t.Fatalf("Consumer = %q, want %q (NATS_GROUP must not be honored)",
			cfg.Consumer, DefaultNATSConsumer)
	}
}

func TestLoadNATSConfigRequiresURI(t *testing.T) {
	setNATSEnv(t)
	t.Setenv("NATS_URI", "")
	_, err := LoadNATSConfig()
	if err == nil || !strings.Contains(err.Error(), "NATS_URI") {
		t.Fatalf("LoadNATSConfig() error = %v, want it to name NATS_URI", err)
	}
}

func TestLoadNATSConfigRejectsInvalidNamespaceValues(t *testing.T) {
	tests := []struct {
		name, variable, value, wantError string
	}{
		{"stream", "NATS_STREAM", "bad.stream", "NATS_STREAM"},
		{"wildcard subject", "NATS_SUBJECT", "events.*", "NATS_SUBJECT"},
		{"invalid subject", "NATS_SUBJECT", "events..created", "NATS_SUBJECT"},
		{"consumer", "NATS_CONSUMER", "bad consumer", "NATS_CONSUMER"},
		{"bucket", "NATS_KV_BUCKET", "bad/bucket", "NATS_KV_BUCKET"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setNATSEnv(t)
			t.Setenv(tt.variable, tt.value)
			_, err := LoadNATSConfig()
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("LoadNATSConfig() error = %v, want error naming %s", err, tt.wantError)
			}
		})
	}
}

// TestLoadUnknownBrokerInvalid proves an unrecognized selector, including kafka,
// is rejected as invalid before backend settings are read.
func TestLoadUnknownBrokerInvalid(t *testing.T) {
	for _, value := range []string{"rabbitmq", "kafka"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("BROKER", value)
			t.Setenv("REDIS_URI", "")

			_, err := Load(discardLogger())
			if err == nil {
				t.Fatalf("Load() with BROKER=%s = nil error, want invalid error", value)
			}
			if !strings.Contains(err.Error(), "invalid BROKER") {
				t.Fatalf("Load() error = %q, want invalid BROKER", err)
			}
			if strings.Contains(err.Error(), "REDIS_URI") {
				t.Fatalf("Load() error = %q, must not require REDIS_URI for BROKER=%s", err, value)
			}
		})
	}
}

// TestLoadDatabaseURIIndependentOfBrokerSettings proves DATABASE_URI is required
// independently of the Redis settings: with every REDIS_* value present, an
// empty DATABASE_URI still fails startup and names the database variable.
func TestLoadDatabaseURIIndependentOfBrokerSettings(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("DATABASE_URI", "")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() without DATABASE_URI = nil error, want an error")
	}
	if !strings.Contains(err.Error(), "DATABASE_URI") {
		t.Fatalf("Load() error = %q, want it to name DATABASE_URI", err)
	}
}

// TestLoadRedisBrokerRequiresRedisSettings proves the Redis backend keeps its
// existing required settings; the guard was not dropped when the broker moved to
// the front of configuration.
func TestLoadRedisBrokerRequiresRedisSettings(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("BROKER", "redis")
	t.Setenv("REDIS_STREAM", "")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() without REDIS_STREAM = nil error, want an error")
	}
	if !strings.Contains(err.Error(), "REDIS_STREAM") {
		t.Fatalf("Load() error = %q, want it to name REDIS_STREAM", err)
	}
}
