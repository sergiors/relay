// Package nats is the opt-in integration host for Relay's NATS JetStream
// transport backend.
//
// The tests live in package nats_test and carry the "integration" and "nats"
// build tags, so default integration targets require neither NATS nor a NATS
// client. TEST_NATS_URI must be set explicitly; there is no default endpoint.
//
// These tests prove the transport core: binding externally provisioned
// stream/durable resources, at-least-once acquisition, readiness, schedule
// publication deduplication, native retention, server-confirmed settlement
// acknowledgement with durable evidence, evidence-based settlement inspection,
// and durable invocation state in a real key-value bucket. State
// resilience pins convergent concurrent mutations, durability across a client
// restart, and conservative behavior under caller cancellation, unreadable or
// lost records, and bound-bucket loss. Generation coverage pins the
// resource-generation identity of a delivery: an ordinary redelivery and a
// second node keep one identity and one record, a recreated stream or consumer
// under the same names is detected and refused by the bound process, a reused
// sequence addresses a fresh record with fresh evidence, the acknowledgment floor
// of a replacement cannot prove an older intent, and terminal compaction stays
// per generation while records from the previous key grammar are preserved.
// The suite controls no server, so it proves client-observed metadata and client
// restarts, never a controlled server restart; that coverage is deferred.
// Settlement authorization pins the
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
// Relay never administers them. Settlement coverage acknowledges an authorized
// delivery with a server-confirmed DoubleAck, proves it through recorded evidence
// and the delivery inspector, retries the idempotent dead-letter settlement
// mark, refuses an unauthorized delivery, and keeps a stale handle from
// acknowledging again. An acknowledgment-floor scenario seeds the intent the
// component persists before an ACK (a lost reply cannot be produced
// deterministically through the public API), acknowledges a later delivery while
// an earlier one stays pending, and pins that the gap keeps the delivery
// unknown until the floor covers both recorded sequences. The ambiguous
// DoubleAck fallback itself needs a controllable connection or persistence fault
// and remains unit-tested. The settlement-evidence scenarios pair real
// JetStream with real schema-isolated PostgreSQL rows: a confirmed
// acknowledgment settles the row only after durable evidence exists (a store
// probe observes the record at every mark), a failed row mark leaves the row
// unsettled and is retried through the inspector's Settled answer the worker's
// reconciliation uses, bound invocation-state loss fails closed with every row
// preserved, and durable evidence survives a client restart. A lost
// acknowledgment confirmation is simulated only at the application level — a
// fire-and-forget Ack whose reply is never read, never a network fault — and
// stays Unknown until the contiguous floor covers the recorded intent, even
// though the WorkQueue body is already gone. Attempt-ordering coverage pins
// that a later attempt's intent yields to the earliest observed attempt so a
// confirmed earlier-handle ACK cannot strand, and that concurrent handles for
// one delivery (the first delivery and its redelivery, which carry different
// consumer sequences) never regress recorded evidence and never mark rows
// without proof. The suite does not exercise clustered NATS;
// dead-letter persistence appears only where settlement authorization requires
// it, never as automatic routing. Worker-adapter coverage drives the same
// broker-neutral surface the worker composes (OpenWorker/WorkerBackend/
// WorkerConsumer): startup binding covers the invocation-state bucket,
// readiness follows live acquisition, a delivery is handled and settled,
// inspection answers Settled, the trimmer stays a native no-op, and
// cancellation joins the consume loop. BROKER=nats remains gated, so no
// operational worker constructs this backend.
package nats
