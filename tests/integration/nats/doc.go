// Package nats is the opt-in integration host for Relay's NATS JetStream
// transport backend.
//
// The tests live in package nats_test and carry the "integration" and "nats"
// build tags, so default integration targets require neither NATS nor a NATS
// client. TEST_NATS_URI must be set explicitly; there is no default endpoint.
//
// These tests prove the transport core: binding externally provisioned
// stream/durable resources, at-least-once acquisition, readiness, schedule
// publication deduplication, native retention, the fail-closed settlement
// inspector, and durable invocation state in a real key-value bucket. State
// resilience pins convergent concurrent mutations, durability across a client
// restart, and conservative behavior under caller cancellation, unreadable or
// lost records, and bound-bucket loss. Settlement authorization pins the
// terminal-state and delivery-bound dead-letter-row requirements, the
// monotonic flag that blocks new claims, schedule-rejection evidence, and
// fail-closed behavior on corrupt authorized records; those dead-letter rows
// persist in schema-isolated PostgreSQL, so TEST_DATABASE_URI must be set
// explicitly for this suite too. The suite does not control the server and
// does not claim server-restart coverage.
//
// The source stream requires WorkQueue+File retention, unlimited message/byte/
// age limits, DiscardNew, and a duplicate window at least as large as Relay's
// configured publication window. The consumer requires explicit ACKs,
// unlimited delivery, a matching filter, deliver-all policy, an ACK wait at
// least as long as Relay's configured minimum, and MaxAckPending >= 1000.
// The invocation-state bucket requires file storage, no TTL, no global
// count/byte/age eviction, and a per-key history equal to its KV configuration.
// Publish pressure must not expire or evict unresolved messages. nats.go
// reconnects indefinitely with a 2s wait plus default jitter; there is no
// application retry loop. Connection readiness is distinct from resource
// readiness. Test fixtures own resource provisioning and cleanup; production
// Relay never administers them. The suite does not exercise settlement
// reconciliation or clustered NATS; dead-letter persistence appears only
// where settlement authorization requires it, never as automatic routing.
// BROKER=nats remains gated and
// the worker does not construct this backend.
package nats
