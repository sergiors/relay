package config

import (
	"fmt"
	"os"
	"strings"
)

// Broker selection values. BROKER is a closed set: Redis Streams is the only
// operational transport and NATS is recognized, configured, and then rejected by
// the operational gate. Any other value is a startup error; there is no
// fallback.
const (
	BrokerRedis = "redis"
	BrokerNATS  = "nats"

	DefaultBroker = BrokerRedis
)

// LoadBroker resolves BROKER. Unset or whitespace-only selects DefaultBroker
// (redis), matching every other optional selector's default. Values are matched
// case-insensitively; the error names the raw value. Both redis and nats are
// recognized selectors; Load validates the selected backend's settings and keeps
// NATS operability gated before any broker client is constructed. Any other
// value is invalid.
func LoadBroker() (string, error) {
	raw := strings.TrimSpace(os.Getenv("BROKER"))
	if raw == "" {
		return DefaultBroker, nil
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
