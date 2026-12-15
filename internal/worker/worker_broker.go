package worker

import (
	"fmt"
	"log/slog"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/config"
)

// openBroker constructs the configured broker backend and its shared connection.
// The worker owns the backend lifecycle through broker.Backend and never imports
// a broker client directly. The default branch is defensive: it keeps the worker
// from silently constructing a backend for a selection the configuration layer
// did not approve.
func openBroker(cfg config.Config, logger *slog.Logger) (broker.Backend, error) {
	switch cfg.Broker {
	case config.BrokerRedis:
		return brokerredis.Open(cfg.RedisURI, cfg.RedisStream, cfg.RedisGroup)
	case config.BrokerNATS:
		return brokernats.OpenWorker(natsBrokerConfig(cfg), logger)
	default:
		return nil, fmt.Errorf("broker %q is not implemented", cfg.Broker)
	}
}

// natsBrokerConfig maps the resolved worker configuration onto the NATS
// transport core's settings. The durable consumer is the shared NATS_CONSUMER
// identity; NODE_ID names the connection instead.
func natsBrokerConfig(cfg config.Config) brokernats.Config {
	return brokernats.Config{
		URI:                 cfg.NATS.URI,
		NodeID:              cfg.NodeID,
		Stream:              cfg.NATS.Stream,
		Subject:             cfg.NATS.Subject,
		Consumer:            cfg.NATS.Consumer,
		KVBucket:            cfg.NATS.KVBucket,
		InvocationRetention: &cfg.NATS.InvocationRetention,
	}
}
