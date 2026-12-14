package worker

import (
	"fmt"

	broker "relay/internal/broker"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/config"
)

// openBroker constructs the configured broker backend and its shared connection.
// Configuration already rejects every non-Redis selection, so the default branch
// is defensive: it keeps the worker from silently constructing a backend for a
// selection the configuration layer did not approve.
func openBroker(cfg config.Config) (broker.Backend, error) {
	switch cfg.Broker {
	case config.BrokerRedis:
		return brokerredis.Open(cfg.RedisURI, cfg.RedisStream, cfg.RedisGroup)
	default:
		return nil, fmt.Errorf("broker %q is not implemented", cfg.Broker)
	}
}
