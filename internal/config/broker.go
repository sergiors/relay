package config

import (
	"fmt"
	"os"
	"strings"
)

// Broker selection values. BROKER is a closed set: Redis Streams is the only
// implemented transport, NATS is recognized but not implemented, and Kafka is
// unsupported. An unrecognized value is a startup error; there is no fallback.
const (
	BrokerRedis = "redis"
	BrokerNATS  = "nats"
	BrokerKafka = "kafka"

	DefaultBroker = BrokerRedis
)

// LoadBroker resolves BROKER. Unset or whitespace-only selects DefaultBroker
// (redis), matching every other optional selector's default. Values are matched
// case-insensitively; the error names the raw value. Selecting NATS fails
// startup with an explicit not-implemented error BEFORE any broker connection is
// constructed, so no Redis settings are read for it. Kafka is recognized as
// unsupported, and any other value is invalid.
func LoadBroker() (string, error) {
	raw := strings.TrimSpace(os.Getenv("BROKER"))
	if raw == "" {
		return DefaultBroker, nil
	}
	switch strings.ToLower(raw) {
	case BrokerRedis:
		return BrokerRedis, nil
	case BrokerNATS:
		return "", fmt.Errorf(
			"BROKER %q is recognized but not implemented; only %q is currently supported",
			raw, BrokerRedis,
		)
	case BrokerKafka:
		return "", fmt.Errorf(
			"BROKER %q is unsupported; only %q is currently supported",
			raw, BrokerRedis,
		)
	default:
		return "", fmt.Errorf(
			"invalid BROKER %q: must be %q", raw, BrokerRedis,
		)
	}
}
