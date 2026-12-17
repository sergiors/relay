// Package nats is the opt-in integration host for Relay's NATS JetStream
// transport backend.
//
// The tests live in package nats_test and carry the "integration" and "nats"
// build tags, so default integration targets require neither NATS nor a NATS
// client. TEST_NATS_URI must be set explicitly; there is no default endpoint.
//
// These tests prove the transport core: create-only provision-or-bind
// of the stream, durable consumer, and invocation-state bucket (a missing
// stream or consumer is created with safe defaults, and a missing bucket
// is created only alongside a stream Relay created in the same EnsureGroup
// call; an existing resource is validated and never modified or
// reconfigured, a bucket missing beside an existing stream fails closed
// instead of being created, and a stream missing beside a surviving
// bucket fails closed too), at-least-once acquisition, readiness,
// schedule publication deduplication, native retention, server-confirmed
// settlement acknowledgement with durable evidence, evidence-based
// settlement inspection,
// and durable invocation state in a real key-value bucket. State
// resilience pins convergent concurrent mutations, durability across a client
// restart, and conservative behavior under caller cancellation, unreadable or
// lost records, and bound-bucket loss. Generation coverage pins the
// resource-generation identity of a delivery: an ordinary redelivery and a
// second node keep one identity and one record, a recreated stream or consumer
// under the same names is detected and refused by the bound process, a reused
// sequence addresses a fresh record with fresh evidence, the acknowledgment floor
// of a replacement cannot prove an older intent, and terminal expiry stays
// per generation while records from the previous key grammar are preserved.
// Outside the opt-in server-restart scenarios the suite controls no server:
// it proves client-observed metadata and client restarts. The restart
// scenarios (TEST_NATS_RESTART, run through make test-integration-nats-restart;
// they need a Docker daemon and neither TEST_NATS_URI nor TEST_DATABASE_URI,
// and they start no compose server) provision their own disposable JetStream
// container with a private file-storage volume on the daemon at DOCKER_HOST,
// gracefully stop and start only that container, and assert persistence of
// the stored source message, the invocation-state record's key, revision, and
// bytes, a pending unacknowledged delivery and its completed state read back
// through the surviving connection under both WorkQueue and Limits retention,
// claim fencing with attempt accounting, the schedule publication duplicate
// window, and a stable resource generation across the restart. The generation
// derives from the source stream's creation timestamp plus Relay's durable
// consumer identity recorded when Relay creates the consumer; the raw
// consumer creation timestamp is deliberately not asserted because the
// server legitimately rewrites it while persisting the consumer. Every
// consumer in these scenarios is created by the production EnsureGroup path
// and carries that identity. A pre-existing consumer without it keeps its
// server-reported creation timestamp as a legacy tokenless identity and stays
// exposed to that timestamp drift until recreated; restart-stability is not
// claimed for tokenless consumers here (the fallback itself is unit-tested at
// the derivation layer). Identity-dependent steps — the fresh bind accepting
// a pre-restart delivery identity, the completed-state rebind, and the
// settlement resume with its retention-dependent post-ACK source count — run
// behind the generation assertions and stop the run before them on any
// mismatch. The scenarios control only their own container — never an
// externally managed server — and claim one server's restart only: no
// cluster, no network partition, no hard kill.
// Settlement authorization pins the
// terminal-state and delivery-bound dead-letter-row requirements, the
// monotonic flag that blocks new claims, schedule-rejection evidence, and
// fail-closed behavior on corrupt authorized records; those dead-letter rows
// persist in schema-isolated PostgreSQL, so the PostgreSQL-backed settlement
// scenarios require TEST_DATABASE_URI explicitly (the standard
// test-integration-nats target enforces it), while the standalone
// server-restart target requires neither URI — only a Docker daemon.
//
// A stream Relay creates uses WorkQueue retention with file storage and
// DiscardNew, no maximum age, unlimited MaxMsgs/MaxBytes/MaxMsgsPerSubject,
// and exactly the configured duplicate window. An existing stream is
// accepted only when its subjects cover the configured subject and it
// already uses WorkQueue or Limits retention with file storage and
// DiscardNew, has no maximum age, no per-message TTL or subject-delete
// marker TTL, no roll-up headers, and a duplicate window at least the
// configured minimum. Finite MaxMsgs and MaxBytes values are accepted on
// such a stream, because DiscardNew refuses a publication at capacity
// instead of evicting unresolved work; a finite MaxMsgsPerSubject also
// requires DiscardNewPerSubject, because otherwise the server evicts the
// oldest message for that subject. An existing stream outside that
// contract (for example Interest retention, Limits retention with
// DiscardOld, memory storage, a nonzero maximum age, per-message TTLs,
// roll-up headers, an evicting per-subject limit, or a duplicate window
// below the configured minimum) is rejected untouched. A consumer Relay creates
// uses explicit ACKs, unlimited delivery, the configured ACK wait,
// MaxAckPending 1000, a matching filter, and deliver-all policy; an
// existing consumer must match on ACK policy, delivery bound, filter, and
// deliver policy. A bucket Relay creates — only when it also created the
// stream in the same EnsureGroup call — uses file storage, no TTL, no
// global count/byte/age eviction, and one retained revision per key; a
// bucket missing beside an existing stream fails closed instead of being
// created, and the lazy bind (BindInvocationState/InvocationState) never
// creates one. An existing bucket is validated against the same
// requirements, including backing-stream subjects covering
// $KV.<bucket>.>, and rejected when unsafe. Publish pressure must not
// expire or evict unresolved messages. nats.go reconnects indefinitely with
// a 2s wait plus default jitter; there is no application retry loop.
// Connection readiness is distinct from resource readiness. Test fixtures
// own cleanup and, where a scenario needs specific settings, provisioning;
// production provisioning is create-only: Relay creates a missing
// resource under those rules, validates an existing one untouched, and
// never updates or reconfigures it. Settlement coverage acknowledges an
// authorized delivery with a server-confirmed DoubleAck, proves it through
// recorded evidence and the delivery inspector, retries the idempotent
// dead-letter settlement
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
// stays Unknown until the contiguous floor covers the recorded intent,
// regardless of whether the WorkQueue body is already gone or the Limits
// body remains stored. Attempt-ordering coverage pins
// that a later attempt's intent yields to the earliest observed attempt so a
// confirmed earlier-handle ACK cannot strand, and that concurrent handles for
// one delivery (the first delivery and its redelivery, which carry different
// consumer sequences) never regress recorded evidence and never mark rows
// without proof. The opt-in clustered scenarios (TEST_NATS_CLUSTER, run
// through make test-integration-nats-cluster; they need a Docker daemon
// and neither TEST_NATS_URI nor TEST_DATABASE_URI, and they start no
// compose server) provision their own disposable three-server
// file-backed JetStream cluster and pin Relay-created effective
// replication, create-only binding of externally provisioned R3
// resources, pending-delivery settlement resumption and stable resource
// generation across stream-leader loss with quorum intact, claim
// fencing with attempt accounting and schedule deduplication across
// leader loss, and quorum loss refusing confirmation until recovery
// resumes the same delivery identity.
// dead-letter persistence appears only where settlement authorization requires
// it, never as automatic routing. Worker-adapter coverage drives the same
// broker-neutral surface the worker composes (Open/Backend/WorkerConsumer):
// startup binding covers the invocation-state bucket,
// readiness follows live acquisition, a delivery is handled and settled,
// inspection answers Settled, the trimmer stays a native no-op, and
// cancellation joins the consume loop. BROKER=nats is an operational
// selection, so the same composition is reachable from the worker's normal
// startup path; this suite still avoids a full worker (it controls no app tree)
// and leaves real-worker startup, readiness, and shutdown to the E2E suite.
package nats
