// Package nats implements Relay's broker-neutral contract over NATS JetStream.
//
// This is the transport core. A Backend owns one NATS connection, the source
// stream, one durable pull consumer, and an invocation-state key-value bucket.
// It creates a missing source stream and
// durable consumer with safe defaults, and binds existing resources without
// modifying them. A missing bucket is created only when the same startup also
// creates the source stream; a bucket missing beside an existing stream fails
// closed, and a surviving bucket beside a missing stream fails closed too,
// because either shape may mean durable state was lost. It
// acquires raw envelopes, can run the shared broker-neutral delivery lifecycle
// over them when explicitly driven by an embedding component, reports live
// readiness, publishes events and schedule occurrences, serves durable
// per-delivery invocation state, and acknowledges explicitly authorized
// deliveries. Open validates its explicit Config and non-nil logger, and
// Backend implements broker.Backend directly. BROKER=nats is an operational
// selection: the worker constructs it from validated NATS_* settings and shares
// the broker-neutral consumer path with the Redis backend.
//
// The stream uses WorkQueue or Limits retention with file storage and
// DiscardNew. It must not expire messages by age or per-message TTL, and
// roll-up headers, which can purge pending work, must be disabled. Finite
// message and byte capacity is compatible because DiscardNew rejects new
// publications rather than evicting recoverable messages. A finite
// per-subject capacity also requires DiscardNewPerSubject, because otherwise
// the server evicts the oldest message for that subject even under DiscardNew.
// WorkQueue removes a message when it is acknowledged; Limits retains it, so
// acknowledgment-floor settlement still works because the floor advances only
// over contiguous acknowledgments, never because a message is absent. Under
// Limits, acknowledged messages keep consuming capacity until the stream is
// purged or expanded, and a recreated consumer replays them, so WorkQueue
// remains the preferred operator choice. Interest retention is rejected: a
// message can be removed whenever no durable consumer is interested, including
// before or between consumer bindings, so an event could be lost before Relay
// acquires it. The duplicate window must cover Relay's 14-day schedule
// publication guarantee. The shared durable consumer requires MaxDeliver=-1;
// unresolved messages are neither expired nor dropped by Relay, and neither
// MaxAckPending nor AckWait has a minimum.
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
// Consume runs the shared processing.Processor over acquired messages, so
// decode, dispatch ordering, and disposition are the broker-neutral path and
// this package supplies only NATS transport facts and durable state transitions.
// A successful or otherwise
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
// Shared processing performs one bounded historical exhaustion recovery pass for
// an event delivery that would otherwise settle (handler success or terminal
// exhaustion). Pre-persist authorization validation exposes uncovered canonical
// exhausted obligations with their exact invocation identity and attempt (for
// example a removed app or handler whose marker still owes a dead-letter row)
// without persisting rows or authorizing settlement; the processor writes their
// dead letters and reauthorizes against the latest compare-and-set revision.
// Unresolved running or failed entries (including elapsed deadlines) and
// malformed records refuse settlement and leave the delivery pending with no
// handler re-execution. A complete current matching snapshot supplied on the
// delivery context retires complete entries and elapsed (unprotected)
// running/failed entries for invocations no longer matched in the same KV
// revision CAS that records authorization; exhausted entries remain
// obligations, matching or still-protected claims keep refusing, and an
// incomplete, absent, or unattested snapshot retires nothing. Each entry
// records the deployment generation that admitted it, and the CAS refuses to
// retire an entry admitted by a generation newer than the snapshot's (failing
// closed on unknown generation in a deployed snapshot). A configured settlement
// fence holds the shared deployment desired lock across the authorization CAS
// and verifies the snapshot generation still matches the shared desired
// generation, so a publication or restoration advancing the desired revision
// leaves the delivery pending. No read snapshot is final
// authorization: every supplied row is validated pre-persist and revalidated
// inside the latest CAS.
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
// an earlier context cancellation wins. The worker supplies the runner's
// per-invocation deadline through the dispatch context; the default bound is the
// supported 15-minute handler cap, and an embedding caller may raise it to its
// own execution horizon.
// A confirmed ACK records durable evidence before the delivery's dead-letter rows
// are marked settled; an unproven acknowledgment leaves them unsettled for
// reconciliation.
//
// # Invocation state
//
// Durable invocation state is stored in the configured NATS_KV_BUCKET. Relay
// creates it only alongside a source stream freshly created in the same startup
// and mirrors that stream's replica count so state has the same durability as
// the work it records. When the stream already exists but the bucket is missing,
// startup waits a bounded grace for a peer that is still provisioning the same
// fresh stream, then fails closed instead of creating a fresh bucket; a bucket
// missing beside an established stream fails closed immediately. A missing
// source stream beside an existing bucket also fails closed, because the source
// may have been lost while durable state survived. Automatic setup is therefore
// allowed only when both are missing, and that case cannot prove no earlier
// state was lost. Existing buckets are only bound, never reconfigured. Binding
// requires file-backed storage, a zero TTL, and unlimited bucket and
// backing-stream message and byte limits, because state must survive restarts
// and must not expire or be evicted while a delivery is recoverable. The worker
// runs terminal-state expiry periodically: settled records with confirmed
// settlement evidence older than the configured retention window are deleted in
// bounded passes, while pending state stays durable indefinitely.
//
// One JSON record per delivery holds every invocation marker, the one-time
// classification claim, the pinned schedule descriptor, any reserved schedule
// rejection, trace lineages, and the acknowledgment intent and evidence. The
// record key is derived deterministically and injectively from the acquired
// message's stream, consumer, resource generation, and sequence, so distinct
// deliveries never share state. Every transition is a revision compare-and-set
// with a bounded, cancellation-aware retry loop; a conflict is re-evaluated, and
// an ambiguous failure is reported rather than failed open.
//
// # Resource generation
//
// A delivery identity includes the resource generation Relay bound: the source
// stream's creation timestamp and the durable consumer's identity. When Relay
// creates the consumer it records an opaque durable identity in the consumer's
// create-only metadata, because a JetStream server can restore a consumer with a
// new in-memory creation timestamp after a restart. A pre-existing consumer
// without that metadata keeps its server-reported creation timestamp as a legacy
// identity; Relay never modifies an existing consumer to add the identity, so a
// legacy consumer remains exposed to that server timestamp drift until it is
// recreated. Deleting and recreating either resource under the same name restarts
// sequences, so a reused (stream, consumer, sequence) is a different delivery,
// with a different key, acknowledgment intent, evidence, dead-letter delivery ID,
// and inspection answer. The previous generation's records stay authoritative for
// the deliveries they describe until expiry, and no record is read as another
// generation: no evidence for one generation can ever be produced from another.
// A stale handle held across the boundary can still write an inert acknowledgment
// intent on its own generation's record before the generation check refuses its
// ACK. That write belongs to the retired generation, never yields evidence, and
// never authorizes a claim on the replacement.
//
// The generation is client-visible resource metadata, not a fencing token. Relay
// compares it at lifecycle boundaries it can observe — resource binding,
// acquisition, state binding once resources are bound, settlement authorization,
// acknowledgment-floor proof, inspection, and terminal expiry — and fails closed
// when the observed generation no longer matches. It cannot make an acknowledgment
// atomic with the resource's lifetime, cannot detect a replacement committed
// between two observations, and cannot distinguish two resources created in the
// same nanosecond. A replacement is therefore a destructive administrative event:
// stop every Relay process using these resources, let in-flight work quiesce,
// retire the durable state, and bind the replacement generation before restarting.
// A bound process refuses to continue and must be restarted.
//
// The bucket has no cross-generation cleanup. Terminal records from a retired
// generation are removed by the same retention-based expiry as current records,
// but never under another generation's key. A bucket recreated without its
// source is treated as lost state: a missing record cannot be distinguished from
// an untouched delivery, so the next claim starts at attempt one.
//
// Cleanup removes only settled records whose confirmed settlement evidence is at
// least Config.InvocationRetention old (DefaultInvocationRetention, 48h), and
// reclaims their deletion markers from the backing stream. Zero or negative
// disables expiry and leaves terminal state persistent, matching Redis with
// terminal retention disabled. Pending state never expires. Each pass is
// serialized on the backend and examines at most 1000 Relay-owned revisions
// starting after a per-backend cursor; later passes continue through a bucket
// larger than one pass and wrap for the next cycle after reaching the end of the
// backing stream. A record is eligible only when its key round-trips to the
// identity carried by its evidence and both name the same resource generation.
// Records written under the previous key grammar are preserved untouched because
// they cannot be bound to a resource generation; unresolved, unsettled,
// unauthorized, intent-only, malformed, foreign, or unreadable records are also
// preserved, so native JetStream redelivery and dead-letter reconciliation keep
// their authoritative state.
//
// Expiry is a conditional delete on the exact revision read: a record changed by
// another writer conflicts and is re-evaluated. Within the retention window
// terminal markers and settlement authorization make stale same-generation
// transitions fail closed. Once the key is deleted, its deletion tombstone is
// indistinguishable from an untouched delivery: JetStream Create can write a
// fresh record over it, so a same-generation stale handle can claim attempt one.
// This matches the Redis backend's terminal TTL expiry, where an expired hash
// likewise forgets every marker and receipt; it is not a stronger post-expiry
// guarantee. Inspection also reports Unknown once the record is gone, preserving
// dead-letter rows, matching an expired Redis ACK receipt for a bodyless
// delivery. A later sweep reclaims a delete or purge tombstone for a valid
// Relay-owned delivery key by purging that exact key subject through the
// exclusive sequence immediately after the marker: the server removes the
// marker and older revisions of that key while any newer revision, other keys,
// operator keys, previous-grammar keys, and generationless keys stay untouched.
// Cleanup never recreates or reconfigures the stream or bucket, and with
// per-key history above one a live key retains prior revisions until its
// per-subject limit evicts them. If an individual record is missing, it cannot
// be distinguished from an untouched delivery: the next claim starts at attempt
// one. This is the at-least-once recovery boundary, so handler side effects must
// remain idempotent.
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
// consumer, resource generation, and stream sequence observed on the acquired
// handle, and the consumer sequence of the earliest attempt observed for the
// delivery. The intent is lowered, never raised, before an older handle
// acknowledges, so any confirmed attempt from the same stream, consumer,
// generation, and stream sequence is at or above the recorded earliest attempt
// and can establish evidence. Immediately before the request, Relay also confirms
// that the bound consumer still reports the delivery's generation; a replacement
// it can observe stops the ACK instead of letting it reach the replacement's
// delivery at the same sequence. That comparison is made before the request and
// is not a fence. The delivery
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
// The floor proof assumes the stream never removes a message Relay has not
// acknowledged: WorkQueue retention removes a message only when it is
// acknowledged, and Limits retention with DiscardNew and no age expiration
// rejects new publications at capacity instead of evicting stored messages.
// Limits with eviction or expiry is rejected at bind time because it could let
// the floor advance past a delivery without its ACK. The proof also assumes
// Relay's durable consumer is not reset or recreated behind the record. Relay
// never administers either resource; manual stream purge, limit changes, or
// consumer intervention invalidates the high-water mark. The floor is read only
// when the current stream and consumer metadata still reports the delivery's
// own resource generation, so a replacement cannot prove an older delivery. That
// comparison is a client-side metadata check made before the floor is read, not a
// fence around the acknowledgment.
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
// the delivery, a floor reported by a different resource generation, or an
// unreadable floor is Unknown (with an error when state or the floor cannot be
// read), so dead-letter rows are preserved. A recorded evidence document still
// answers Settled for the generation it names, even after that resource was
// replaced, because the rows it protects describe that generation's delivery.
//
// # Operational composition
//
// BROKER=nats constructs this backend directly through Open: the worker opens
// the connection, creates missing source resources and conditionally creates
// the invocation-state bucket, then binds the resources during preflight,
// supplies the shared broker-neutral consumer settings, runs the shared
// processing path, and schedules terminal-state expiry on the configured
// invocation retention. Existing resources must have the
// compatible settings described above; incompatible resources fail startup.
//
// Source retention remains native: application-level trimming is a no-op because
// JetStream stream limits own retention. The transport suite controls no server,
// so client-observed resource replacement and client restarts are covered, while
// a controlled server restart and clustered NATS remain outside its contract.
//
// The NATS message body is the Relay envelope value itself (the JSON event,
// Debezium change, tombstone sentinel, or schedule envelope). There is no Redis
// field map, so an optional "format" header carries the envelope format marker
// and the trace headers carry W3C trace context directly.
//
// An acquired message that is never settled remains pending and is redelivered
// by JetStream after the ack window. Consume drives that lifecycle for the
// worker's operational consumer.
package nats
