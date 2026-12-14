package config

import (
	"strings"
	"testing"
)

// TestLoadBroker pins the closed BROKER selector: unset/empty defaults to redis,
// the value is matched case-insensitively with surrounding whitespace ignored,
// nats is recognized but not implemented, kafka is unsupported, and an unknown
// value is invalid. There is no fallback alias.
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
		{"nats not implemented", "nats", "", "not implemented"},
		{"mixed case nats", "NATS", "", "not implemented"},
		{"kafka unsupported", "kafka", "", "unsupported"},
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

// TestLoadNATSNotImplementedBeforeRedis proves a recognized non-Redis selection
// fails before any Redis setting is read, required, or validated: only BROKER is
// set, and even a malformed Redis retention value cannot change the reported
// cause.
func TestLoadNATSNotImplementedBeforeRedis(t *testing.T) {
	t.Setenv("BROKER", "nats")
	t.Setenv("REDIS_URI", "")
	t.Setenv("REDIS_STREAM", "")
	t.Setenv("REDIS_GROUP", "")
	t.Setenv("REDIS_STREAM_RETENTION", "not-a-duration")
	t.Setenv("REDIS_INVOCATION_RETENTION", "not-a-duration")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() with BROKER=nats = nil error, want not-implemented error")
	}
	if !strings.Contains(err.Error(), "not implemented") {
		t.Fatalf("Load() error = %q, want not implemented", err)
	}
	for _, variable := range []string{"REDIS_URI", "REDIS_STREAM", "REDIS_GROUP"} {
		if strings.Contains(err.Error(), variable) {
			t.Fatalf("Load() error = %q, must not require %s for BROKER=nats", err, variable)
		}
	}
}

// TestLoadKafkaUnsupported proves KAFKA is recognized as an unsupported broker
// rather than reported as an unknown value, and fails before backend settings
// are read.
func TestLoadKafkaUnsupported(t *testing.T) {
	t.Setenv("BROKER", "kafka")
	t.Setenv("REDIS_URI", "")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() with BROKER=kafka = nil error, want unsupported error")
	}
	if !strings.Contains(err.Error(), "unsupported") {
		t.Fatalf("Load() error = %q, want unsupported", err)
	}
	if strings.Contains(err.Error(), "REDIS_URI") {
		t.Fatalf("Load() error = %q, must not require REDIS_URI for BROKER=kafka", err)
	}
}

// TestLoadUnknownBrokerInvalid proves an unrecognized selector is rejected as
// invalid.
func TestLoadUnknownBrokerInvalid(t *testing.T) {
	t.Setenv("BROKER", "rabbitmq")

	_, err := Load(discardLogger())
	if err == nil {
		t.Fatal("Load() with an unknown BROKER = nil error, want invalid error")
	}
	if !strings.Contains(err.Error(), "invalid BROKER") {
		t.Fatalf("Load() error = %q, want invalid BROKER", err)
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
