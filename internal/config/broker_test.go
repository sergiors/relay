package config

import (
	"os"
	"strings"
	"testing"
)

// TestLoadBroker pins the required, closed BROKER selector: missing/empty is an
// error, the value is matched case-insensitively with surrounding whitespace
// ignored, nats is a recognized operational selector, and any other value is
// invalid. There is no fallback alias.
func TestLoadBroker(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    string
		wantErr string
	}{
		{"empty", "", "", "BROKER"},
		{"whitespace only", "   ", "", "BROKER"},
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

// TestLoadRequiresBrokerBeforeBackendSettings proves BROKER is mandatory: a
// missing or empty selection fails Load before any backend-specific settings
// are required or read, even when both Redis and NATS values are configured.
func TestLoadRequiresBrokerBeforeBackendSettings(t *testing.T) {
	for _, value := range []string{"", "   "} {
		t.Run("BROKER="+value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("BROKER", value)
			setNATSEnv(t)
			t.Setenv("REDIS_URI", "")
			t.Setenv("REDIS_STREAM", "")
			t.Setenv("REDIS_GROUP", "")
			t.Setenv("NATS_URI", "")

			_, err := Load(discardLogger())
			if err == nil {
				t.Fatal("Load() without BROKER = nil error, want a required BROKER error")
			}
			if !strings.Contains(err.Error(), "BROKER") {
				t.Fatalf("Load() error = %q, want it to name BROKER", err)
			}
			for _, variable := range []string{
				"REDIS_URI", "NATS_URI", "NATS_STREAM", "NATS_SUBJECT",
				"NATS_CONSUMER", "NATS_KV_BUCKET",
			} {
				if strings.Contains(err.Error(), variable) {
					t.Fatalf("Load() error = %q, must not require %s before selecting a broker", err, variable)
				}
			}
		})
	}
}

// TestLoadBrokerTrulyUnsetFailsBeforeBackendSettings proves a BROKER variable
// that is absent (not merely set to an empty or whitespace value) fails Load
// before any backend-specific or shared infrastructure setting is required:
// with every such setting empty or invalid, the error still names only BROKER.
func TestLoadBrokerTrulyUnsetFailsBeforeBackendSettings(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("BROKER", "")
	if err := os.Unsetenv("BROKER"); err != nil {
		t.Fatalf("unset BROKER: %v", err)
	}
	if value, ok := os.LookupEnv("BROKER"); ok {
		t.Fatalf("BROKER = %q, want truly unset", value)
	}

	setNATSEnv(t)
	t.Setenv("REDIS_URI", "")
	t.Setenv("REDIS_STREAM", "")
	t.Setenv("REDIS_GROUP", "")
	t.Setenv("REDIS_STREAM_RETENTION", "not-a-duration")
	t.Setenv("REDIS_INVOCATION_RETENTION", "not-a-duration")
	t.Setenv("NATS_URI", "")
	t.Setenv("DATABASE_URI", "")
	t.Setenv("NODE_ID", "")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() with BROKER unset = nil error, want a required BROKER error")
	}
	if !strings.Contains(err.Error(), "BROKER") {
		t.Fatalf("Load() error = %q, want it to name BROKER", err)
	}
	for _, variable := range []string{
		"REDIS_URI", "REDIS_STREAM", "REDIS_GROUP",
		"REDIS_STREAM_RETENTION", "REDIS_INVOCATION_RETENTION",
		"NATS_URI", "NATS_STREAM", "NATS_SUBJECT", "NATS_CONSUMER",
		"NATS_KV_BUCKET", "DATABASE_URI", "NODE_ID",
	} {
		if strings.Contains(err.Error(), variable) {
			t.Fatalf("Load() error = %q, must not require %s before BROKER", err, variable)
		}
	}
}

// TestLoadExplicitRedisBroker proves BROKER=redis resolves the Redis settings
// without requiring any NATS setting.
func TestLoadExplicitRedisBroker(t *testing.T) {
	setRequiredEnv(t)
	for _, variable := range []string{
		"NATS_URI", "NATS_STREAM", "NATS_SUBJECT", "NATS_CONSUMER", "NATS_KV_BUCKET",
	} {
		t.Setenv(variable, "")
	}
	cfg := mustLoad(t)
	if cfg.Broker != BrokerRedis {
		t.Fatalf("Broker = %q, want %q", cfg.Broker, BrokerRedis)
	}
	if cfg.RedisURI != "redis:6379" || cfg.RedisStream != "stream" || cfg.RedisGroup != "group" {
		t.Fatalf("redis settings = %+v, want the sentinel values", cfg)
	}
}

// TestLoadNATSRequiresAllSettings proves every NATS setting fails closed when
// BROKER=nats, while no Redis setting is read for the NATS selection.
func TestLoadNATSRequiresAllSettings(t *testing.T) {
	for _, missing := range []string{
		"NATS_URI", "NATS_STREAM", "NATS_SUBJECT", "NATS_CONSUMER", "NATS_KV_BUCKET",
	} {
		t.Run(missing, func(t *testing.T) {
			t.Setenv("BROKER", "nats")
			setNATSEnv(t)
			t.Setenv("REDIS_URI", "")
			t.Setenv("REDIS_STREAM", "")
			t.Setenv("REDIS_GROUP", "")
			t.Setenv("REDIS_STREAM_RETENTION", "not-a-duration")
			t.Setenv("REDIS_INVOCATION_RETENTION", "not-a-duration")
			t.Setenv(missing, "")

			_, err := Load(discardLogger())
			if err == nil {
				t.Fatal("Load() with BROKER=nats = nil error, want a missing-setting error")
			}
			if !strings.Contains(err.Error(), missing) {
				t.Fatalf("Load() error = %q, want it to name %s", err, missing)
			}
			for _, variable := range []string{"REDIS_URI", "REDIS_STREAM", "REDIS_GROUP"} {
				if strings.Contains(err.Error(), variable) {
					t.Fatalf("Load() error = %q, must not require %s for BROKER=nats", err, variable)
				}
			}
		})
	}
}

// TestLoadNATSRequiresSharedStateAndIdentity proves the operational NATS
// selection keeps the backend-independent requirements: DATABASE_URI and
// NODE_ID must be present before the worker can start, while no Redis setting is
// read.
func TestLoadNATSRequiresSharedStateAndIdentity(t *testing.T) {
	t.Setenv("BROKER", "nats")
	setNATSEnv(t)
	t.Setenv("REDIS_URI", "")
	t.Setenv("REDIS_STREAM", "")
	t.Setenv("REDIS_GROUP", "")
	t.Setenv("REDIS_STREAM_RETENTION", "not-a-duration")
	t.Setenv("REDIS_INVOCATION_RETENTION", "not-a-duration")
	t.Setenv("DATABASE_URI", "")
	t.Setenv("NODE_ID", "")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() with BROKER=nats = nil error, want DATABASE_URI error")
	}
	if !strings.Contains(err.Error(), "DATABASE_URI") {
		t.Fatalf("Load() error = %q, want it to name DATABASE_URI", err)
	}
	for _, variable := range []string{"REDIS_URI", "REDIS_STREAM", "REDIS_GROUP"} {
		if strings.Contains(err.Error(), variable) {
			t.Fatalf("Load() error = %q, must not require %s for BROKER=nats", err, variable)
		}
	}
}

// TestLoadNATSResolvesOperationalConfig proves a complete NATS selection loads
// through the normal config path: the approved surface is recorded, the shared
// state/identity requirements are honored (and NODE_ID validated), the shared
// 48h invocation retention is selected without reading Redis retention, and the
// Redis-only source-stream window stays zero so the worker does not run the
// Redis trimming loop for JetStream's native retention.
func TestLoadNATSResolvesOperationalConfig(t *testing.T) {
	t.Setenv("BROKER", "nats")
	setNATSEnv(t)
	t.Setenv("REDIS_URI", "")
	t.Setenv("REDIS_STREAM", "")
	t.Setenv("REDIS_GROUP", "")
	t.Setenv("REDIS_STREAM_RETENTION", "not-a-duration")
	t.Setenv("REDIS_INVOCATION_RETENTION", "not-a-duration")
	t.Setenv("DATABASE_URI", "postgres://relay:relay@localhost:5432/relay?sslmode=disable")
	t.Setenv("NODE_ID", "nats-worker")

	cfg := mustLoad(t)
	if cfg.Broker != BrokerNATS {
		t.Fatalf("Broker = %q, want %q", cfg.Broker, BrokerNATS)
	}
	wantNATS := NATSConfig{
		URI:                 testNATSURI,
		Stream:              testNATSStream,
		Subject:             testNATSSubject,
		Consumer:            testNATSConsumer,
		KVBucket:            testNATSKVBucket,
		InvocationRetention: DefaultInvocationRetention,
	}
	if cfg.NATS != wantNATS {
		t.Fatalf("Config.NATS = %+v, want the resolved surface %+v", cfg.NATS, wantNATS)
	}
	if cfg.DatabaseURI != "postgres://relay:relay@localhost:5432/relay?sslmode=disable" {
		t.Fatalf("DatabaseURI = %q, want the configured DSN", cfg.DatabaseURI)
	}
	if cfg.NodeID != "nats-worker" {
		t.Fatalf("NodeID = %q, want %q", cfg.NodeID, "nats-worker")
	}
	if cfg.StreamRetention != 0 {
		t.Fatalf("StreamRetention = %v, want 0 for native JetStream retention", cfg.StreamRetention)
	}
	if cfg.InvocationRetention != DefaultInvocationRetention {
		t.Fatalf("InvocationRetention = %v, want %v", cfg.InvocationRetention, DefaultInvocationRetention)
	}
	if cfg.DLQRetention != DefaultDLQRetention {
		t.Fatalf("DLQRetention = %v, want %v", cfg.DLQRetention, DefaultDLQRetention)
	}
	if cfg.RedisURI != "" || cfg.RedisStream != "" || cfg.RedisGroup != "" {
		t.Fatalf("redis settings = %q/%q/%q, want empty for BROKER=nats",
			cfg.RedisURI, cfg.RedisStream, cfg.RedisGroup)
	}
}

// TestLoadNATSConfigResolvesSettings pins the resolved NATS settings and their
// shared invocation retention; no NATS_GROUP alias is honored.
func TestLoadNATSConfigResolvesSettings(t *testing.T) {
	setNATSEnv(t)
	cfg, err := LoadNATSConfig()
	if err != nil {
		t.Fatalf("LoadNATSConfig: %v", err)
	}
	want := NATSConfig{
		URI:                 testNATSURI,
		Stream:              testNATSStream,
		Subject:             testNATSSubject,
		Consumer:            testNATSConsumer,
		KVBucket:            testNATSKVBucket,
		InvocationRetention: DefaultInvocationRetention,
	}
	if cfg != want {
		t.Fatalf("LoadNATSConfig = %+v, want %+v", cfg, want)
	}
}

// TestLoadNATSConfigOverrides proves every setting is read from its own
// variable.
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
	if cfg.Consumer != testNATSConsumer {
		t.Fatalf("Consumer = %q, want %q (NATS_GROUP must not be honored)",
			cfg.Consumer, testNATSConsumer)
	}
}

func TestLoadNATSConfigRequiresEachSetting(t *testing.T) {
	for _, variable := range []string{
		"NATS_URI", "NATS_STREAM", "NATS_SUBJECT", "NATS_CONSUMER", "NATS_KV_BUCKET",
	} {
		t.Run(variable, func(t *testing.T) {
			setNATSEnv(t)
			t.Setenv(variable, "")
			_, err := LoadNATSConfig()
			if err == nil || !strings.Contains(err.Error(), variable) {
				t.Fatalf("LoadNATSConfig() error = %v, want it to name %s", err, variable)
			}
		})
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
			setRequiredEnv(t)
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
	t.Setenv("REDIS_STREAM", "")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() without REDIS_STREAM = nil error, want an error")
	}
	if !strings.Contains(err.Error(), "REDIS_STREAM") {
		t.Fatalf("Load() error = %q, want it to name REDIS_STREAM", err)
	}
}
