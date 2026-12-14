// Package nats is the test-tree host for opt-in capability tests against a
// real NATS JetStream server.
//
// The tests themselves live in package nats_test and are additionally guarded
// by the "nats" build tag, so the regular integration targets never require
// NATS. The suite requires an explicit TEST_NATS_URI endpoint and has no
// default: run it through make ci-local-nats-test (Compose-local server), or
// set TEST_NATS_URI and invoke the make test-integration-nats /
// test-integration-nats-race targets (no PostgreSQL or Redis is required).
// Every scenario uses per-run unique stream, consumer, subject, and bucket
// names with bounded operation contexts, so tests are independent of each
// other and of other suites.
//
// Phase 5A experiments cover:
//   - a test-only KV CAS settlement model: monotonic claims, terminal
//     invocation evidence, a required DLQ-persisted marker, one authorization
//     winner, retry takeover, worker restart, and late ACK after authorization;
//   - an evidence matrix showing why consumer aggregates and the ack floor
//     cannot prove which deliveries are pending, acked, or gapped;
//   - delete/recreate of consumers, streams, and KV buckets with reused names,
//     sequences, and revisions, including unsafe stale ACK/CAS handles;
//   - a real file-backed server container stop/start (same container, same
//     volume) verifying stream, durable consumer, acked/unacked messages, KV
//     value/revision, and the message-id dedup record. This experiment is
//     opt-in via TEST_NATS_RESTART=1, requires Docker, and still requires
//     TEST_NATS_URI. Run it with make test-integration-nats-restart.
//
// Recoverable-state retention (KV):
//   - a default bucket reports no TTL and keeps values, revisions, and full
//     history across a bounded wait;
//   - a conditional delete (LastRevision) is rejected with
//     ErrKeyRevisionMismatch after a newer write, leaving the newer value
//     intact, and only the current revision can delete;
//   - Delete is a non-destructive tombstone: the delete marker stays in
//     history, the key reads as absent, a tombstoned revision is not readable
//     as a value, and recreating the key continues the monotonic revision
//     sequence instead of restarting it.
//
// Publication dedup and window expiry:
//   - a duplicate survives the publishing client's disconnect and is
//     reported as a duplicate of the original sequence by a brand-new client
//     connection, while new message ids are still stored;
//   - a forced transport reconnect of the same client keeps the dedup record;
//   - a short (seconds) duplicate window is asserted against the exact window
//     StreamInfo reports: dedup holds inside it and expires after it, without
//     waiting out a production-size horizon.
//
// Bounded stream retention:
//   - LimitsPolicy with DiscardOld silently drops the oldest message at the
//     message-count and byte limits (the dropped work is no longer
//     deliverable to any consumer), while DiscardNew rejects the publication
//     with the pinned server's 503/10077 "maximum messages exceeded" /
//     "maximum bytes exceeded" API error and leaves stored state untouched;
//   - InterestPolicy retains messages while a consumer has them undelivered
//     or unacked and removes them as that consumer acks; deleting the last
//     consumer drops the unacked work, and publications with no consumer are
//     not stored;
//   - WorkQueuePolicy removes messages only on ack, keeps queued entries when
//     their consumer is deleted (a replacement durable inherits them), and
//     the pinned server rejects an overlapping second durable with 400/10100
//     "filtered consumer not unique on workqueue stream" while accepting a
//     disjoint durable;
//   - MaxAge expires unacked work: the message leaves the stream, is never
//     redelivered, and its ack only clears the consumer's pending record. The
//     pinned server rejects a duplicate window larger than MaxAge.
//
// The CAS settlement record is illustrative test state, not a production
// protocol. Its root claim CAS does not fence per-invocation writes:
// TestCASSettlementEvidenceTOCTOUIsNotClosedByRootCAS demonstrates that an
// invocation can be regressed after the evidence digest is computed but before
// the claim CAS, and the authorization still commits. A safe protocol would
// need an aggregate-key-fenced transition or an equivalent version vector.
// The suite also does not prove Relay's PostgreSQL DLQ persistence; it only
// models a required marker in NATS KV.
//
// Explicitly not covered here: process/network fault injection, clustered
// (replicated, R>1) stream and KV behavior, destructive KV purge
// (Purge/PurgeDeletes) semantics, per-key TTL and limit markers, and object
// stores. The restart experiment is a container stop/start controlled by the
// test, not a Compose-service restart and not a filesystem or network
// partition.
package nats
