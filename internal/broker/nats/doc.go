// Package nats implements Relay's broker-neutral contract over NATS JetStream.
//
// This is the transport core. A Backend owns one NATS connection, the source
// stream, one durable pull consumer, and a binding to the externally
// provisioned invocation-state key-value bucket. It binds existing resources,
// acquires raw envelopes without settling workload, reports live readiness,
// publishes events and schedule occurrences, and serves durable per-delivery
// invocation state. It never creates or mutates JetStream resources.
//
// The stream uses WorkQueue retention with file storage, unlimited message
// count, byte, and age limits, and DiscardNew. When the stream is full, publish
// backpressure/errors are preferred over evicting unresolved messages.
// MaxMsgsPerSubject is unlimited. The shared durable consumer requires
// MaxAckPending >= 1000 across all nodes, AckWait >= the configured minimum
// (30s by default), and MaxDeliver=-1; unresolved messages are neither expired
// nor dropped by Relay.
//
// Publication names the expected stream in the JetStream request, so a publish
// acknowledged by any other stream fails instead of being accepted. The stream's
// duplicate window must be at least Relay's configured window; a larger
// operator-set window is compatible.
//
// nats.go reconnects indefinitely (MaxReconnects=-1), waiting 2s plus its
// default jitter (100ms without TLS, 1s with TLS). There is no second
// application retry loop. Connection-ready and stream/consumer resource-ready
// are separate conditions.
//
// # Invocation state
//
// Durable invocation state is stored in the configured NATS_KV_BUCKET. The
// bucket is operator-provisioned: Relay only looks it up and binds it, never
// creating or reconfiguring it. Binding requires file-backed storage, a zero
// TTL, and unlimited bucket and backing-stream message and byte limits, because
// state must survive restarts and must not expire or be evicted while a delivery
// is recoverable. Relay performs no state cleanup or deletion.
//
// One JSON record per delivery holds every invocation marker, the one-time
// classification claim, the pinned schedule descriptor, any reserved schedule
// rejection, and trace lineages. The record key is derived deterministically
// and injectively from the acquired message's stream, consumer, and sequence, so
// distinct deliveries never share state. Every transition is a revision
// compare-and-set with a bounded, cancellation-aware retry loop; a conflict is
// re-evaluated, and an ambiguous failure is reported rather than failed open.
//
// The identity is not a generation fence. If the source stream or consumer is
// recreated while the bucket persists, a reused sequence can observe an older
// record; recreate the bucket together with its source. Relay has no automatic
// expiry or garbage collection for these keys.
// If an individual record is missing, it cannot be distinguished from an
// untouched delivery: the next claim starts at attempt one. This is the
// at-least-once recovery boundary, so handler side effects must remain
// idempotent.
//
// Settlement authorization is a separate durable transition on that record. It
// is recorded only after every recorded invocation is terminal, no recoverable
// state remains, and every required dead-letter row has been persisted through
// the caller-supplied dead-letter store. Authorization is monotonic and blocks
// any new claim; a failure before authorization leaves terminal handler state
// intact so the same stable-ID rows can be retried idempotently. Authorization
// is not broker settlement: this core still never acknowledges the source
// delivery, so settlement inspection remains fail-closed.
//
// # Deliberately not implemented
//
// The worker does not construct this backend (BROKER=nats remains a fail-fast
// configuration error), and this core does not dispatch handlers or settle
// workload:
//
//   - no handler dispatch or ACK/DLQ routing;
//   - no automatic dead-letter classification for exhaustion or malformed
//     envelopes (only explicit settlement authorization persists caller-supplied
//     rows);
//   - settlement inspection remains fail-closed (NewDeliveryInspector reports
//     ErrSettlementInspectionUnsupported instead of guessing);
//   - application-level retention trimming remains a native no-op, because
//     JetStream stream limits own retention.
//
// The NATS message body is the Relay envelope value itself (the JSON event,
// Debezium change, tombstone sentinel, or schedule envelope). There is no Redis
// field map, so an optional "format" header carries the envelope format marker
// and the trace headers carry W3C trace context directly.
//
// The consumer intentionally performs acquisition only: it exposes no
// acknowledgment handle and never dispatches, acknowledges, or negatively
// acknowledges workload. Acquired messages remain pending and are redelivered
// by JetStream after the ack window.
package nats
