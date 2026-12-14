// Package broker defines the broker-neutral event-transport contract the worker
// composes.
//
// A backend owns its shared connection, consumer-group bootstrap, consumer
// construction, retention trimming, settlement inspection, and schedule
// publication. The worker owns the backend's lifecycle through Backend and never
// imports a broker client directly.
//
// Redis Streams is the only implemented backend (internal/broker/redis). NATS is
// recognized by configuration but not implemented, and Relay has no fallback
// backend or fake production implementation.
package broker
