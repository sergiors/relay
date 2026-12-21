// Package broker defines the broker-neutral event-transport contract the worker
// composes.
//
// A backend owns its shared connection, consumer-group bootstrap, consumer
// construction, retention trimming, settlement inspection, and schedule
// publication. The worker owns the backend's lifecycle through Backend and never
// imports a broker client directly.
//
// Two operational backends implement this contract: Redis Streams
// (internal/broker/redis) and NATS JetStream (internal/broker/nats). The worker
// selects one through the required BROKER setting; the NATS backend directly
// implements this contract. Relay has no default, fallback backend, or fake
// production implementation.
package broker
