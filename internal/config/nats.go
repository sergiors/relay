package config

import (
	"fmt"
	"strings"
	"time"
)

// Approved NATS namespace defaults. Only the server endpoint is required; the
// stream, subject, durable consumer, and the reserved key-value bucket follow
// the approved contract and may be overridden explicitly.
const (
	DefaultNATSStream              = "events"
	DefaultNATSSubject             = "events"
	DefaultNATSConsumer            = "relay"
	DefaultNATSKVBucket            = "relay_state"
	DefaultNATSInvocationRetention = DefaultInvocationRetention
)

// NATSConfig is the validated connection and source identity for the NATS
// transport core (internal/broker/nats).
//
// The backend is not operational: BROKER=nats passes this validation and then
// fails startup as not implemented before any client is constructed. The
// settings exist so the approved configuration surface is defined and
// fail-closed while the operational backend remains gated. Config.NATS records
// this surface during Load so the worker's transport-core composition is defined
// and testable even though startup still rejects the selection.
type NATSConfig struct {
	// URI is the NATS server endpoint (NATS_URI), including credentials when
	// required. It is never logged. There is no default endpoint.
	URI string
	// Stream is the JetStream stream (NATS_STREAM); it defaults to "events".
	Stream string
	// Subject is the concrete event subject (NATS_SUBJECT); it defaults to
	// "events".
	Subject string
	// Consumer is the durable pull-consumer identity (NATS_CONSUMER); it
	// defaults to "relay".
	Consumer string
	// KVBucket is the externally provisioned key-value bucket name
	// (NATS_KV_BUCKET), defaulting to "relay_state". The transport core binds it
	// for durable invocation state; it never creates or reconfigures it.
	KVBucket string
	// InvocationRetention is the terminal invocation-state retention window.
	// NATS uses the shared 48h default without reading Redis-specific settings.
	InvocationRetention time.Duration
}

// LoadNATSConfig resolves the approved NATS settings. Only NATS_URI is
// required; the remaining values fall back to the approved defaults. There is
// no fallback to Redis and no NATS_GROUP alias.
func LoadNATSConfig() (NATSConfig, error) {
	uri, err := requiredEnv("NATS_URI")
	if err != nil {
		return NATSConfig{}, err
	}
	cfg := NATSConfig{
		URI:                 uri,
		Stream:              getEnv("NATS_STREAM", DefaultNATSStream),
		Subject:             getEnv("NATS_SUBJECT", DefaultNATSSubject),
		Consumer:            getEnv("NATS_CONSUMER", DefaultNATSConsumer),
		KVBucket:            getEnv("NATS_KV_BUCKET", DefaultNATSKVBucket),
		InvocationRetention: DefaultNATSInvocationRetention,
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{"NATS_STREAM", cfg.Stream},
		{"NATS_CONSUMER", cfg.Consumer},
		{"NATS_KV_BUCKET", cfg.KVBucket},
	} {
		if !validNATSName(field.value) {
			return NATSConfig{}, fmt.Errorf("%s must contain only ASCII letters, digits, underscores, or hyphens", field.name)
		}
	}
	if !validNATSSubject(cfg.Subject) {
		return NATSConfig{}, fmt.Errorf("NATS_SUBJECT must be a concrete NATS subject without wildcards or empty tokens")
	}
	return cfg, nil
}

func validNATSName(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') &&
			(r < '0' || r > '9') && r != '_' && r != '-' {
			return false
		}
	}
	return true
}

func validNATSSubject(subject string) bool {
	if subject == "" || strings.HasPrefix(subject, ".") || strings.HasSuffix(subject, ".") {
		return false
	}
	for _, token := range strings.Split(subject, ".") {
		if token == "" {
			return false
		}
		for _, r := range token {
			if r <= ' ' || r > '~' || r == '*' || r == '>' {
				return false
			}
		}
	}
	return true
}

// errNATSNotImplemented is the operational gate. It is returned after the
// approved NATS settings validate and before any broker client, database, or
// Docker resource is touched.
func errNATSNotImplemented() error {
	return fmt.Errorf(
		"BROKER %q is recognized but not implemented; only %q is currently supported",
		BrokerNATS, BrokerRedis,
	)
}
