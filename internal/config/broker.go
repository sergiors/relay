package config

import (
	"fmt"
	"os"
	"strings"
)

// Broker selection values. BROKER is a required, closed set over the
// operational transports: Redis Streams and NATS JetStream. A missing or empty
// value and any other value are startup errors; there is no fallback.
const (
	BrokerRedis = "redis"
	BrokerNATS  = "nats"
)

// LoadBroker resolves the required BROKER selection. Missing or whitespace-only
// values fail before any backend-specific setting is read. Values are matched
// case-insensitively; the error names the raw value. Both redis and nats are
// operational selectors; Load validates the selected backend's settings. Any
// other value is invalid.
func LoadBroker() (string, error) {
	raw := strings.TrimSpace(os.Getenv("BROKER"))
	if raw == "" {
		return "", fmt.Errorf("required environment variable BROKER is not set")
	}
	switch strings.ToLower(raw) {
	case BrokerRedis:
		return BrokerRedis, nil
	case BrokerNATS:
		return BrokerNATS, nil
	default:
		return "", fmt.Errorf(
			"invalid BROKER %q: must be %q or %q", raw, BrokerRedis, BrokerNATS,
		)
	}
}
