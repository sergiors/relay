// Package nats is the opt-in integration host for Relay's NATS JetStream
// transport backend.
//
// The tests live in package nats_test and carry the "integration" and "nats"
// build tags, so default integration targets require neither NATS nor a NATS
// client. TEST_NATS_URI must be set explicitly; there is no default endpoint.
//
// These tests prove the transport core only: stream/durable bootstrap,
// at-least-once dispatch and acknowledgment, readiness, schedule publication
// deduplication, native retention, and the fail-closed settlement inspector.
// Bootstrap pins WorkQueue+File retention, unlimited stream count/bytes/age,
// DiscardNew, and consumer-wide MaxAckPending=1000 (shared across nodes), with
// AckWait=30s and MaxDeliver=-1. Publish pressure must not expire or evict
// unresolved messages. nats.go reconnects indefinitely with a 2s wait plus its
// default 100ms plain/1s TLS jitter; there is no application retry loop.
// Connection readiness is distinct from stream/consumer resource readiness.
// They do not exercise invocation state, DLQ persistence, settlement
// reconciliation, or clustered NATS. The production worker does not construct
// this backend: BROKER=nats remains a configuration error.
package nats
