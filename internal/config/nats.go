package config

import (
	"fmt"
	"strings"
	"time"
)

// Shared terminal invocation-state retention used by the NATS transport. It is
// independent of the Redis-specific retention settings.
const DefaultNATSInvocationRetention = DefaultInvocationRetention

// NATSConfig is the validated connection and source identity for the NATS
// transport core (internal/broker/nats).
//
// The settings exist so the approved configuration surface is defined and
// validated at startup. Config.NATS records this surface during Load so the
// worker's transport-core composition is wired from resolved values.
type NATSConfig struct {
	// URI is the NATS server endpoint (NATS_URI), including credentials when
	// required. It is never logged.
	URI string
	// Stream is the JetStream stream (NATS_STREAM).
	Stream string
	// Subject is the concrete event subject (NATS_SUBJECT).
	Subject string
	// Consumer is the durable pull-consumer identity (NATS_CONSUMER).
	Consumer string
	// KVBucket is the key-value bucket name (NATS_KV_BUCKET). The transport
	// core creates it only alongside a source stream it creates during the same
	// startup; otherwise the bucket must already exist.
	KVBucket string
	// InvocationRetention is the terminal invocation-state retention window.
	// NATS uses the shared 48h default without reading Redis-specific settings.
	InvocationRetention time.Duration
}

// LoadNATSConfig resolves the required NATS settings. All five NATS variables
// are required when BROKER=nats and have no defaults. There is no fallback to
// Redis and no NATS_GROUP alias.
func LoadNATSConfig() (NATSConfig, error) {
	uri, err := requiredEnv("NATS_URI")
	if err != nil {
		return NATSConfig{}, err
	}
	stream, err := requiredEnv("NATS_STREAM")
	if err != nil {
		return NATSConfig{}, err
	}
	subject, err := requiredEnv("NATS_SUBJECT")
	if err != nil {
		return NATSConfig{}, err
	}
	consumer, err := requiredEnv("NATS_CONSUMER")
	if err != nil {
		return NATSConfig{}, err
	}
	kvBucket, err := requiredEnv("NATS_KV_BUCKET")
	if err != nil {
		return NATSConfig{}, err
	}
	cfg := NATSConfig{
		URI:                 uri,
		Stream:              stream,
		Subject:             subject,
		Consumer:            consumer,
		KVBucket:            kvBucket,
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
			return NATSConfig{}, fmt.Errorf(
				"%s must contain only ASCII letters, digits, underscores, or hyphens",
				field.name)
		}
	}
	if !validNATSSubject(cfg.Subject) {
		return NATSConfig{}, fmt.Errorf(
			"NATS_SUBJECT must be a concrete NATS subject without wildcards or empty tokens",
		)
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
	for token := range strings.SplitSeq(subject, ".") {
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
