// Package nats implements Relay's broker-neutral contract over NATS JetStream.
//
// This is the transport core. A Backend owns one NATS connection, the source
// stream, one durable pull consumer, and a binding to the externally
// provisioned invocation-state key-value bucket. It binds existing resources,
// acquires raw envelopes without dispatching handlers, reports live readiness,
// publishes events and schedule occurrences, serves durable per-delivery
// invocation state, and acknowledges explicitly authorized deliveries. It never
// creates or mutates JetStream resources.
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
// rejection, trace lineages, and the acknowledgment intent and evidence. The
// record key is derived deterministically and injectively from the acquired
// message's stream, consumer, and sequence, so distinct deliveries never share
// state. Every transition is a revision compare-and-set with a bounded,
// cancellation-aware retry loop; a conflict is re-evaluated, and an ambiguous
// failure is reported rather than failed open.
//
// The identity is not a generation fence. If the source stream or consumer is
// recreated while the bucket persists, a reused sequence can observe an older
// record, including its settlement authorization, acknowledgment intent, and
// evidence; recreate the bucket together with its source. Relay has no automatic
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
// intact so the same stable-ID rows can be retried idempotently.
//
// # Settlement
//
// Settlement is a component operation, not a dispatch path. Only a delivery with
// durable settlement authorization is acknowledged, and only through the private
// handle returned by Acquire; a message reconstructed from its identity alone
// cannot be settled.
//
// Before the acknowledgment request is sent, an acknowledgment intent is
// persisted on the delivery's single record. It carries the exact stream,
// consumer, and stream sequence observed on the acquired handle, and the
// consumer sequence of the earliest attempt observed for the delivery. The
// intent is lowered, never raised, before an older handle acknowledges, so any
// confirmed attempt from the same stream, consumer, and stream sequence is at or
// above the recorded earliest attempt and can establish evidence. The delivery
// is then acknowledged with DoubleAck, so a successful request is the server's
// confirmation. Confirmed settlement is recorded as durable evidence and read
// back before the delivery's dead-letter rows are marked settled. If that record
// write cannot be confirmed, the rows stay unsettled unless the consumer's
// contiguous acknowledgment floor itself covers the recorded attempt. A failed
// mark is retried by a later settlement attempt or by worker reconciliation.
//
// When an acknowledgment request fails or its outcome is ambiguous, settlement
// is proven only by the durable consumer's contiguous acknowledgment floor. The
// floor is a sequence pair, and proof requires both the recorded stream sequence
// and the recorded consumer sequence to be at or below it, so the observation is
// tied to the exact delivery attempt Relay held. Because the floor advances only
// over contiguous acknowledgments, an earlier unacknowledged delivery, an
// out-of-order gap, or a missing consumer keeps it below this delivery. The
// outcome then stays Unknown: it is never inferred from an aggregate pending
// count or from a missing message. Relay never resends an ambiguous ACK blindly
// and never reports an unproven delivery as settled. A confirmed ACK whose
// evidence write fails and whose floor is still blocked leaves the dead-letter
// rows unsettled and reports the acknowledgment without durable evidence.
//
// The floor proof assumes the operator-provisioned WorkQueue stream removes
// messages only when they are acknowledged and that Relay's durable consumer is
// not reset or recreated behind it. Relay never administers either resource;
// manual stream or consumer intervention invalidates the high-water mark.
//
// Repeated and concurrent settlement calls are idempotent. Recorded evidence
// short-circuits a second acknowledgment, a concurrent attempt's evidence is
// honored, and a stale handle from an earlier redelivery only retries the
// dead-letter mark.
//
// # Settlement inspection
//
// NewDeliveryInspector answers the DLQ reconciliation question from the same
// durable evidence. Settled requires recorded evidence, or a recorded intent
// whose earliest attempt is covered by the consumer's contiguous acknowledgment
// floor. A missing record, an
// unauthorized delivery, an attempted acknowledgment without proof, a gap below
// the delivery, or an unreadable floor is Unknown (with an error when state or
// the floor cannot be read), so dead-letter rows are preserved.
//
// # Deliberately not implemented
//
// The worker does not construct this backend (BROKER=nats remains a fail-fast
// configuration error), and this core does not dispatch handlers or route dead
// letters:
//
//   - no handler dispatch or automatic ACK/DLQ routing;
//   - no automatic dead-letter classification for exhaustion or malformed
//     envelopes (only explicit settlement authorization persists caller-supplied
//     rows);
//   - application-level retention trimming remains a native no-op, because
//     JetStream stream limits own retention.
//
// The NATS message body is the Relay envelope value itself (the JSON event,
// Debezium change, tombstone sentinel, or schedule envelope). There is no Redis
// field map, so an optional "format" header carries the envelope format marker
// and the trace headers carry W3C trace context directly.
//
// The consumer performs acquisition only: it returns transport messages and
// never dispatches handlers. An acquired message that is never settled remains
// pending and is redelivered by JetStream after the ack window.
package nats
