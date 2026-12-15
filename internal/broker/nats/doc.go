// Package nats implements Relay's broker-neutral contract over NATS JetStream.
//
// This is the transport core. A Backend owns one NATS connection, the source
// stream, one durable pull consumer, and a binding to the externally
// provisioned invocation-state key-value bucket. It binds existing resources,
// acquires raw envelopes, can run the shared broker-neutral delivery lifecycle
// over them when explicitly driven by an embedding component, reports live
// readiness, publishes events and schedule occurrences, serves durable
// per-delivery invocation state, and acknowledges explicitly authorized
// deliveries. It never creates or mutates JetStream resources, and the worker
// never constructs it.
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
// # Delivery lifecycle
//
// Consume is a component entry point, not worker wiring: it runs the shared
// processing.Processor over acquired messages, so decode, dispatch ordering, and
// disposition are the broker-neutral path and this package supplies only NATS
// transport facts and durable state transitions. A successful or otherwise
// terminal delivery is acknowledged only after settlement authorization is
// durable; exhaustion and invalid schedule occurrences persist their required
// dead-letter rows first. A confirmed tombstone or an unmatched event claims its
// one-time classification at acknowledgement, so an otherwise empty record has
// the evidence authorization requires. A pre-handler decode failure (a malformed
// or oversized envelope) claims the same classification and persists one
// placeholder row before settlement, so it is dead-lettered rather than retried
// forever; the claim and the stable row ID make a retry after a failed write
// idempotent. A redelivery whose record is already settlement-authorized skips
// the handler without claiming a new attempt and retries settlement, so an
// unproven ACK is recovered instead of staying pending forever. A record that is
// merely terminal but not yet authorized still reaches the runner's normal skip
// path.
//
// Retries use JetStream native redelivery. A retryable failure or a protected
// claim leaves the delivery pending, and the server redelivers it after the ack
// window; there is no application retry loop and no negative acknowledgement.
// Relay deliberately does not call Nak or NakWithDelay: retry pacing belongs to
// the durable invocation markers and native redelivery, and a negative
// acknowledgement would add a competing timer that could shorten or override the
// persisted backoff.
//
// While a handler dispatch runs, InProgress extends the server ack window,
// scoped to that dispatch and bounded by its context, so a handler that outlives
// the window is not duplicated. The interval is derived from the bound
// consumer's own effective window — its AckWait, lowered by any shorter BackOff
// interval, because BackOff overrides AckWait after a failed acknowledgement —
// not from the configured minimum alone. Extension stops when InProgress fails
// (a stale handle whose delivery moved) and at DispatchTimeout even if the
// handler has not returned, so a stuck worker cannot hold the delivery forever;
// an earlier context cancellation wins. Consume is not worker-wired, so the
// dispatch context is not assumed to carry the runner's per-invocation deadline;
// the default bound is the supported 15-minute handler cap, and an embedding
// caller may raise it to its own execution horizon.
// A confirmed ACK records durable evidence before the delivery's dead-letter rows
// are marked settled; an unproven acknowledgment leaves them unsettled for
// reconciliation.
//
// # Invocation state
//
// Durable invocation state is stored in the configured NATS_KV_BUCKET. The
// bucket is operator-provisioned: Relay only looks it up and binds it, never
// creating or reconfiguring it. Binding requires file-backed storage, a zero
// TTL, and unlimited bucket and backing-stream message and byte limits, because
// state must survive restarts and must not expire or be evicted while a delivery
// is recoverable. Relay performs no automatic expiry or scheduled cleanup;
// terminal records are compacted to a durable settlement receipt only by an
// explicit, bounded cleanup pass, and their keys are never deleted.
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
// expiry or garbage collection for these keys: a terminal record is compacted to
// a durable settlement receipt only by an explicit cleanup pass, and only once
// confirmed settlement evidence is older than the configured retention window.
// Cleanup never removes a record and never rewrites an unresolved, unsettled,
// unauthorized, intent-only, malformed, or foreign one, so native JetStream
// redelivery and dead-letter reconciliation keep their authoritative state. A
// receipt preserves authorization and evidence, so a stale handle for an already
// settled delivery cannot claim a new attempt. The bucket therefore needs
// capacity for terminal records until compaction runs, and running it is an
// operational responsibility; a compacted receipt stays until the bucket is
// recreated with its source.
// Each pass examines at most 1000 KV keys and stores no cursor; a later pass can
// revisit the same prefix, so compaction does not guarantee progress through a
// bucket larger than one pass.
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
// configuration error):
//
//   - no worker wiring or operational activation;
//   - application-level retention trimming remains a native no-op, because
//     JetStream stream limits own retention.
//
// The NATS message body is the Relay envelope value itself (the JSON event,
// Debezium change, tombstone sentinel, or schedule envelope). There is no Redis
// field map, so an optional "format" header carries the envelope format marker
// and the trace headers carry W3C trace context directly.
//
// An acquired message that is never settled remains pending and is redelivered
// by JetStream after the ack window. Consume drives that lifecycle only when an
// embedding component calls it; it is not wired into the worker.
package nats
