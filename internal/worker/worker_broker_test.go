//go:build !integration && !e2e

package worker

import (
	"strings"
	"testing"

	"relay/internal/config"
)

// TestOpenBrokerRejectsUnimplementedSelection proves the composition seam never
// constructs a backend for a selection configuration did not approve, even if
// that guard is bypassed.
func TestOpenBrokerRejectsUnimplementedSelection(t *testing.T) {
	_, err := openBroker(config.Config{Broker: config.BrokerNATS})
	if err == nil {
		t.Fatal("openBroker(nats) = nil error, want not-implemented error")
	}
	if !strings.Contains(err.Error(), "not implemented") {
		t.Fatalf("openBroker(nats) error = %q, want not implemented", err)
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
	})
	if err == nil {
		t.Fatal("openBroker(invalid redis URI) = nil error, want error")
	}
	if strings.Contains(err.Error(), "s3cr3t-pw") {
		t.Fatalf("error leaks credentials: %q", err.Error())
	}
}
