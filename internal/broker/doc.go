// Package broker defines the broker-neutral event-transport contract the worker
// composes.
//
// A backend owns its shared connection, consumer-group bootstrap, consumer
// construction, retention trimming, settlement inspection, and schedule
// publication. The worker owns the backend's lifecycle through Backend and never
// imports a broker client directly.
//
// Redis Streams is the only operational backend (internal/broker/redis).
// internal/broker/nats is an opt-in transport core: the worker adapts it to this
// contract through WorkerBackend, but the configuration gate still rejects
// BROKER=nats, so it is never constructed by an operational worker. Relay has no
// fallback backend or fake production implementation.
package broker
