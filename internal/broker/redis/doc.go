// Package redis owns Relay's Redis adapters, including the Stream consumer.
//
// It owns:
//   - the key and field grammar, consumer-group bootstrap, and generation
//     fencing;
//   - source-stream retention trimming and read-only settlement inspection;
//   - the XREADGROUP consumer loop, reclaim/recovery, ACK, and DLQ coordination;
//   - the invocation-state lifecycle store and its atomic Lua transitions;
//   - consumer health/readiness and stream metrics;
//   - cluster-wide schedule-occurrence publication (publish-if-new Lua).
//
// It deliberately knows nothing about event matching or handler execution: the
// shared processing path (internal/processing) and the runner own those. The
// worker composes the backend through internal/broker; this package owns the
// Redis client's construction and lifecycle (connection, consumer-group
// bootstrap, consumer, retention, inspection, and publication). The worker never
// imports go-redis.
//
// Lua script bodies, arguments, result shapes, key formats, and
// lifecycle/settlement/retention semantics are owned here and versioned with
// the invocation-state grammar. Settlement coverage is validated atomically
// inside the ACK Lua script.
//
// The consumer manages the consumer-group lifecycle and message delivery:
//   - Group creation: XGROUP CREATE with MKSTREAM and an opaque Redis
//     stream/group generation token are updated atomically, tolerating
//     BUSYGROUP without rotating the token, via the package-level EnsureGroup
//     (Consumer.EnsureGroup binds this consumer to it). The worker runs it as
//     the FIRST step of its external-dependency preflight,
//     before any app is loaded or fingerprinted and before the state DB and
//     runtime workload initialization (the Redis client and tracing already
//     exist; the Docker manager is opened afterwards, see internal/worker), so a
//     Redis stream/group problem short-circuits startup; the startup bootstrap
//     is not deferred until just before Consume. An embedder uses it before
//     Consume. A group lost later is repaired on demand (next bullet).
//   - Group loss: a confirmed NOGROUP on XREADGROUP/XAUTOCLAIM/XPENDING or the
//     ACK script triggers the same XGROUP CREATE ... 0 MKSTREAM recovery, with
//     BUSYGROUP treated as success. Only NOGROUP does; generic outages keep the
//     existing backoff and never recreate a group that was not lost. There is
//     no distributed lock: each process repairs its own view. A recovery
//     replays the stream backlog from ID 0, so deliveries read under the old
//     group may run again (at least once). Each XREADGROUP/XAUTOCLAIM captures
//     the shared token before issuing the command; the atomic ACK script checks
//     it before terminal-state writes or XACK. This fences stale deliveries even
//     when the same consumer name owns both the old and replayed PEL entry.
//     The token is only a fencing generation, not a stream position,
//     checkpoint, or lock. Missing token metadata is repaired only after
//     confirming the existing group, never by resetting it. Readiness stays
//     unhealthy until a normal XREADGROUP issued after the recovery succeeds.
//   - Consumption: an XREADGROUP loop that hands each decoded event to a Handler
//   - Envelope decoding: each entry carries its payload in `value`, with an
//     optional `format=raw` marker; every other field is ignored. The
//     internal/envelope package decodes raw JSON, schedule envelopes, and
//     Debezium changes (normalized to one connector-specific location field —
//     collectionName for MongoDB, tableName for PostgreSQL — plus
//     recordType/newImage/oldImage) before this package classifies or matches
//     anything. A confirmed Debezium tombstone is acknowledged without
//     execution.
//   - Schedule occurrences: messages whose decode is recognized as a schedule
//     envelope (see internal/schedule) ride this same consumer-group / PEL /
//     XAUTOCLAIM / retry / DLQ machinery but bypass event matching: when a
//     ScheduleRunner is wired they validate the occurrence against the current
//     template and invoke the named app/schedule directly. A message that claims
//     schedule identity (source=="relay.schedule") but is structurally
//     incomplete, malformed, or carries an occurrence_id that does not match the
//     derived identity is NEVER treated as an ordinary event: it is
//     dead-lettered as a non-retryable failure, so a malformed claim can neither
//     fall through to pattern matching nor be ACKed as unmatched.
//   - Recovery: XAUTOCLAIM reclaims idle pending messages, with retry counts
//     sourced from XPENDING so delivery counts survive restarts. Reclaim is
//     message-ownership recovery only; whether a reclaimed message's invocation
//     is actually executed is decided at run time from per-invocation state
//     (complete / running-until-deadline / next-attempt-until-deadline /
//     exhausted / eligible). MinPendingIdle defaults to DefaultReclaimInterval
//     (1m) and is a message-level recovery-pacing backstop; it never defines
//     retry timing. A reclaimed entry whose stream body no longer exists
//     (trimmed or XDEL'd before acknowledgement) is never processed as success:
//     it is surfaced via a WARN log and the missing_payload_total counter and
//     its dangling PEL reference is cleared; no handler attempt, retry, or DLQ
//     entry is fabricated (Redis 7+ reports such entries in XAUTOCLAIM's purged
//     deleted-id array; older servers return them with nil values).
//   - Dead-lettering: exhausted or malformed messages are persisted to the
//     durable PostgreSQL DLQ BEFORE the original is acknowledged. PostgreSQL is
//     the sole DLQ persistence, admin view, and retention store; Redis remains
//     the broker and the invocation-state authority. Each entry is inserted
//     idempotently by a stable ID derived from the logical source delivery
//     identity (source stream, group, message ID) plus the invocation identity,
//     so a crash, an ambiguous transaction, or a failed ACK can never duplicate
//     or lose a row. Exhaustion is per-invocation: when every non-complete
//     matched invocation is exhausted, the whole message is routed to the DLQ
//     and one row is written PER exhausted invocation, each carrying its exact
//     app/handler and handler attempt count. Before a real invocation's row is
//     written, its retained exhausted marker is re-read from Redis and its
//     attempt/token identity must still match the runner's attribution, so a
//     stale claim can never create an entry. A malformed message that never
//     reached a handler produces a single row with the "-" placeholder and an
//     explicit handler_attempts of 0. A message whose raw `value` exceeds
//     MAX_EVENT_BYTES is checked at extraction time (before decode, envelope
//     classification, matching, and invocation-state migration) and routed the
//     same non-retryable way with the same "-" placeholder, but its DLQ `event`
//     field is a small diagnostic summary (EventOversizedError reports the
//     measured bytes and configured max) rather than the oversized payload; such
//     an entry is intentionally non-replayable. Each row also stores the exact
//     logical handler payload (ReplayPayload), separate from the diagnostic
//     `event` body, so replay never re-derives it.
//   - DLQ idempotency: the stable row ID is the idempotency key. A redelivery
//     (after an ACK failure, a crash, or a partially-written multi-entry write)
//     re-inserts only the missing rows; an already-committed row is left
//     untouched. The original is ACKed only after every required row is
//     committed, so a PostgreSQL write failure leaves the message pending.
//   - DLQ settlement: every row for one logical source delivery shares a
//     delivery_id and starts UNSETTLED. Only after a settled ACK result does the
//     stream mark that delivery settled. If the process crashes between the ACK
//     and that update, a bounded worker reconciliation asks Redis (through the
//     settlement inspector) for the exact
//     source stream/group/message disposition in one atomic read: PENDING
//     (still in the PEL), UNREAD (body exists and the group has not reached it),
//     SETTLED (the group passed a body that still exists, or an ACK receipt
//     proves a bodyless delivery was acknowledged), or UNKNOWN (body absent
//     without an ACK receipt). Only SETTLED marks a row; PENDING, UNREAD,
//     UNKNOWN, and every Redis error preserve it, so "not pending" is never
//     mistaken for settlement. The receipt lives in the invocation-state hash
//     for the configured retention window; if it expires before a bodyless
//     delivery is reconciled, settlement remains unknown and the DLQ row stays
//     unsettled rather than risking false cleanup. Its bounded pages advance
//     a delivery-ID cursor and wrap, so permanently pending rows cannot starve
//     later deliveries. Admin removal and retention delete settled rows only.
//     Settlement is an advisory PostgreSQL mark, not an atomic cross-system
//     claim: a group recreation immediately after a SETTLED observation can
//     replay the source, which is at-least-once and re-inserts the same
//     idempotent row. The payload is private JSONB; event/replay-payload/reason
//     and broker diagnostic identity bytes are base64 inside it so arbitrary
//     bytes (including NUL and invalid UTF-8) survive JSONB losslessly.
//   - Invocation state: per-handler lifecycle is recorded in a Redis hash
//     (relay:invocation:{stream}:{group}:{msgID}, field "<app>/<handler>" →
//     "ok" when complete, "running:<deadline_ms>:<attempt>:<token>" while an
//     attempt is protected, "next_attempt_at:<deadline_ms>:<attempt>:<token>"
//     while a failed attempt waits out its retry backoff, or
//     "exhausted:<attempt>:<token>" when terminal; stream/group names are
//     percent-encoded in the key) so a redelivered message skips handlers that
//     already completed, are still
//     within an active attempt deadline or retry backoff, or are exhausted; the
//     message is acknowledged when all matching invocations are complete.
//     Malformed event-path markers fail closed on TryStart instead of being
//     overwritten; schedule admission retains its unparseable-as-eligible
//     semantics.
//     Complete atomic invocation coverage: the ACK Lua script scans every
//     non-reserved invocation field before writing or XACKing. "ok" is complete;
//     every canonical exhausted marker must match a supplied
//     {invocation, attempt} obligation; unresolved running or retry markers
//     (active or elapsed), noncanonical nonterminal values, malformed markers,
//     and missing or mismatched covered obligations refuse with no write and no
//     XACK. Reserved "__" sibling fields are skipped. When the only unmet
//     obligations are uncovered canonical exhausted markers, the same atomic
//     refusal returns bounded uncovered metadata without writing or XACKing so
//     shared processing can persist their dead letters and revalidate settlement
//     once; unresolved, noncanonical, or malformed state never yields recovery
//     metadata and keeps the delivery pending. A complete current matching
//     snapshot supplied on the delivery context retires complete markers and
//     elapsed (unprotected) running/retry markers for invocations no longer
//     matched inside the same ACK Lua script; exhausted markers remain
//     obligations, matching or still-protected claims keep refusing, and an
//     incomplete or absent snapshot retires nothing. Each claimed marker
//     records the deployment generation from the matching view in a reserved
//     sibling field; the Lua script retires a marker only when that generation
//     is no newer than the attested snapshot (and fails closed on unknown
//     generation in a deployed snapshot), so a stale node cannot retire a
//     newer generation's obligation. A configured settlement fence holds the
//     shared deployment desired lock while the ACK Lua script commits and
//     verifies the snapshot generation still matches the shared desired
//     generation; a concurrent publication makes the delivery stay pending.
//     The missing-payload
//     exceptional path clears dangling references without handler settlement.
//     No handler is re-executed during recovery.
//     While the message is recoverable the key is PERSISTENT (no TTL). The ACK
//     script (ackAndRetainTerminal) stages terminal state persistently before
//     XACK, then applies the configured invocation retention
//     (REDIS_INVOCATION_RETENTION, default 48h) after confirmed removal; this
//     keeps a failed ACK from expiring state while pending. A replayed terminal
//     hash is made persistent while its exact ID is in the PEL, then receives a
//     fresh retention window after confirmed XACK. DLQ ACKs also retain a
//     receipt in the same hash to prove settlement if the source body is later
//     trimmed; ordinary stateless ACKs create no hash. An UNREAD entry after a
//     group recreation, a PEL entry owned by another
//     consumer, or an UNKNOWN bodyless entry without a receipt is never
//     acknowledged: no terminal marker or TTL is written and the delivery stays
//     replayable. A schedule occurrence additionally pins an immutable
//     admission descriptor under the reserved "__schedule" field, atomically
//     with its first successful claim (see ScheduleDescriptor and
//     TryStartScheduled), so the handler/timeout/retries it was admitted under
//     are stable through retry/reclaim/DLQ even if the schedule is later changed
//     or removed; the descriptor is a sibling field, never an invocation ID, and
//     it is never a DLQ/attribution key. The schedule occurrence's `value` (its
//     envelope with occurrence_id/scheduled_at) is stored verbatim in its DLQ
//     row, preserving occurrence provenance, while the replay payload is
//     Occurrence.Payload().
//
// Deadlines are integer Unix MILLISECONDS end to end. An active
// running/next_attempt_at marker is protected iff now_ms < deadline_ms and
// eligible iff now_ms >= deadline_ms: the comparison is exact (a
// length-then-lexicographic compare of decimal strings inside the Lua script),
// with no clock-skew fudge and no Lua floating point.
//
// Each successful claim generates a crypto-random, opaque token BEFORE the EVAL
// and persists it only on a win, so "<attempt>:<token>" is the claim identity.
// Every transition that originates from an active claim (fail/retry, complete,
// exhaust) CASes BOTH attempt and token against the current active marker, and
// the atomic DLQ append CASes the same exhausted identity; a mismatch is an
// explicit stale/refused result (false/error), never a silent overwrite.
// Terminal exhausted markers retain their claim identity
// ("exhausted:<attempt>:<token>") so the DLQ-persistence step can validate the
// exact exhausted claim and can never attribute a row to a newer exhausted
// marker or a success. Tokens are never logged, used as metric labels, or
// written to the DLQ.
//
// Invocation-state transitions are atomic: every lifecycle write (claim,
// failure, completion, exhaustion, classification, trace) and the terminal
// ACK+retention switch are single Lua scripts, so concurrent replicas cannot
// both start the same invocation, a stale claim can never overwrite a newer
// claim's or a terminal marker, and a message can never leave the PEL while its
// hash is left unretained. Dead-letter persistence itself is a PostgreSQL
// idempotent insert before the ACK; it is not part of a Redis script.
//
// The per-invocation state machine is:
//
//	unseen (absent) --TryStart--> running:<deadline_ms>:<n>:<token>
//	running --RecordFailure--> next_attempt_at:<deadline_ms>:<n>:<token>   (same claim)
//	running/next_attempt_at --(now_ms >= deadline_ms)--> eligible --> running:<...#<n+1>:<new token>>
//	running/next_attempt_at --MarkComplete--> ok                (terminal success, CASed on the claim)
//	running/next_attempt_at --MarkExhausted--> exhausted:<n>:<token>    (terminal, CASed on the claim)
//	exhausted:<n>:<token> --validated + PostgreSQL insert--> source ACK (row persisted idempotently)
//
// "ok" and exhausted are terminal: TryStart never re-opens them, and
// MarkComplete never downgrades an exhausted marker (success must not resurrect
// a message already routed to the DLQ). `handler_attempts` is the runner's
// persisted attempt count, distinct from the Redis stream delivery count.
//
// TryStart is the persisted attempt boundary: it is the only place handler_attempts
// advances, and every active-claim transition (failure/retry, completion,
// exhaustion) is CASed on the attempt+token it returns. The runner calls it only
// after the concurrency slots and the warm-budget admission have been granted, so
// a PRE-claim capacity rejection (a slot timeout or a saturated warm budget)
// records no attempt and charges no retry or DLQ. There is a deliberate
// claim-before-execute window: a crash (or a create-time warm-budget race) AFTER a
// confirmed claim but BEFORE the handler starts leaves the running marker
// persisted, so its deadline simply elapses and the next delivery claims the NEXT
// attempt. That deadline is the invocation's claim-protection horizon: the
// handler timeout plus Relay's bounded infrastructure preparation and teardown
// windows (the runner derives it; the stream persists it verbatim). It therefore
// also protects a claimed invocation whose container is still being acquired or
// started, which is why a container cold start cannot be mistaken for an expired
// claim. The handler's own timeout remains a separate, shorter bound applied by
// the runtime at dispatch. The unexecuted attempt is therefore spent — the
// configured retry budget
// bounds normal failing executions but does NOT cap admitted claims across
// repeated crashes, so the persisted count can exceed 1+retries before any real
// failure. Crucially, TryStart CLAIMS but does NOT itself EXHAUST: it carries no
// retry budget and never writes an exhausted marker, so a crash ALONE can never
// dead-letter a message — it only raises the persisted count. Exhaustion, and
// therefore the DLQ, still requires a later delivery whose handler actually RUNS
// and FAILS after the persisted count has reached 1+retries (the first such real
// failure exhausts); repeated lost claims can make that eventual real failure
// exhaust with a larger persisted attempt count. This is at-most-one-attempt of
// exposure per crash and is accepted: it is bounded, the message is never lost,
// the handler never runs in the window, and closing it would require a two-phase
// claim/execute transaction that at-least-once delivery does not provide. A
// Redis/transport error on TryStart is a genuinely unknown outcome and is handled
// separately (see below): nothing is claimed and the handler must not run.
//
// The trace lineage is a sibling hash field (never part of the lifecycle value).
// While the message is
// recoverable (still in the PEL) every mutation keeps the hash PERSISTENT — no
// TTL — so a reclaim always observes the marker and carries its attempt forward
// instead of resetting the attempt count, no matter how long the message sat
// pending. Only after a successful ACK does the state switch to terminal
// retention (a reserved marker plus the configured invocation retention,
// REDIS_INVOCATION_RETENTION, default 48h; empty/0/negative disables it so the
// marker is written but the hash stays persistent). A running marker that is
// not renewed (a crash) does not expire out of Redis —
// the persistent hash keeps it — but its deadline simply elapses, after which
// TryStart treats the marker as eligible: reclaim then starts attempt n+1 with a
// fresh token, so there is no permanent lock. Race ordering is defined by Redis's
// single-threaded script execution: among simultaneous claims exactly one sees
// the absent marker or a deadline that has elapsed and starts, and every later
// claim observes the new marker.
//
// A Redis/transport error on TryStart is NOT failed open: the claim outcome is
// unknown, so the runner leaves the message pending and does not execute the
// handler on that delivery (an ambiguous claim could race a replica that won).
// A malformed event-path marker is likewise refused fail-closed (error, no
// write); the schedule admission script keeps its established semantics.
//
// A refused (stale/terminal) transition result is likewise not an ACK: the
// runner treats it as unresolved and leaves the message pending, so a superseded
// claim's outcome can never acknowledge or dead-letter a newer claim's message.
//
// Key Guarantees:
//   - A message is acknowledged only after the handler succeeds or every
//     required DLQ row is committed to PostgreSQL (at-least-once, never
//     exactly-once)
//   - A lost consumer group (NOGROUP) is recreated at ID 0, so every entry
//     still in the stream is replayed. This is a deliberate durability
//     limitation: the PEL is lost with the group, handlers may run again, and
//     an entry whose body was already trimmed cannot be recovered. Relay never
//     recreates a group for a generic outage. Its shared generation-token fence
//     prevents a completion that crosses a recreation from acknowledging a
//     replayed PEL entry, even when the same consumer name owns both deliveries;
//     per-invocation claim fencing separately prevents concurrent attempts for
//     the same invocation.
//   - A message whose invocation is protected (running on another replica or
//     waiting out a retry backoff) is left pending, never acknowledged — this
//     is what prevents the cross-replica ACK hazard where a reclaiming replica
//     could ack a message another replica is still processing
//   - Invocation state is at-least-once, not exactly-once: a crash between a
//     handler's side effect and its MarkComplete re-runs the handler, so handlers
//     must remain idempotent. State read/mark/retain failures are logged and
//     fail open (re-run) rather than becoming a new failure source; a retention
//     failure leaves the hash persistent (a leak) rather than losing it. Two
//     exceptions fail closed and leave the message pending (no handler run, no
//     ACK): an ambiguous TryStart claim (Redis/transport error), because running
//     a duplicate could race a replica that won the same claim, and a
//     makeRecoverable failure, because a legacy-TTL hash that could not be made
//     persistent may expire mid-delivery, so the state cannot be relied on. An
//     event TryStart over a malformed marker also fails closed, and settlement
//     refuses unresolved nonterminal (including expired running/retry) or
//     malformed state without settling or re-executing a handler.
//   - The terminal ACK and its retention are one atomic operation
//     (ackAndRetainTerminal), so the message cannot leave the PEL before its
//     hash carries the terminal marker; a failed ACK stages only a persistent
//     marker and never leaves an expiring TTL on still-pending state.
//   - A pending entry whose stream body no longer exists is data loss, not a
//     success: it is counted as missing_payload_total, never run through a
//     handler, and never turned into a fabricated payload or DLQ entry.
//   - Source-stream retention is opt-in and only trims ACKED entries once the
//     Relay consumer group and every other group have acknowledged them. The
//     production trimmer lives here. Group existence and
//     XTRIM ... ACKED are one atomic script; a missing Relay group
//     skips the trim (it never trims without the group and never recreates it).
//     When Redis does not support ACKED (pre-8.2), retention disables itself.
//   - Transient Redis failures are logged and retried, never fatal
//   - Redis outages are survived: the consume loop backs off with bounded,
//     jittered exponential backoff (1s..30s cap) and the consumer exposes a
//     health state (Healthy) fed by real operations, so an embedder or
//     orchestrator can observe readiness without a separate PING
//   - Shutdown cancellation leaves messages pending and changes no persisted
//     retry/exhaustion state: a cancellation that lands before the claim claims
//     no attempt, and one that lands after a confirmed claim leaves the claim in
//     place (spent, never rolled back) while writing no retry backoff and no
//     exhausted marker. The claimed attempt's running deadline simply elapses,
//     so a later delivery claims the next attempt and no shutdown can consume
//     the retry budget or dead-letter work. This is narrower than "cancellation
//     charges nothing": the runner's failure telemetry is still incremented for
//     a post-claim execution error before its cancellation guard suppresses the
//     persisted transition
//   - The persisted handler attempt advances ONLY on a confirmed TryStart claim,
//     which the runner issues after the concurrency and warm-budget capacity gates;
//     a pre-claim capacity rejection charges no retry or DLQ. A crash (or a
//     create-time warm-budget race) between a confirmed claim and the handler start
//     consumes the claimed attempt, because the claim — not the executor dispatch —
//     advances the persisted attempt count. That claim alone never exhausts (a
//     crash alone cannot DLQ): the terminal exhausted marker is written only by a
//     later real failed attempt via MarkExhausted. The configured retry budget
//     bounds normal failing executions but does NOT cap admitted claims across
//     repeated crashes. The bounded exposure is documented above
//   - Panic boundary: processMessage registers a recover so a panic in the
//     handler handoff (including runner code outside its per-invocation
//     recover) is converted into the standard failure path — the message is
//     left pending (no ACK) and a later reclaim retries it (at-least-once).
//     This is defense in depth behind the runner's per-invocation boundary,
//     which already converts executor panics into normal failed attempts so
//     retry/exhaustion state machinery runs. Panics in Consume/reclaimLoop
//     are outside message processing and are deliberately NOT
//     recovered: they remain fatal
//
// Usage: NewConsumer, then EnsureGroup, then Consume with a Handler. The
// group bootstrap may be done either through Consumer.EnsureGroup or the
// package-level EnsureGroup(ctx, client, stream, group); both delegate to the
// single implementation here. The worker runs the
// package-level form as the first external-dependency preflight step before
// Consume. A later NOGROUP is repaired by the same implementation, without any
// distributed coordination.
//
// The package knows nothing about matching or execution; it delegates each
// decoded event to the caller's Handler. Schedule-occurrence messages are a
// notable exception: they are routed to the ScheduleRunner seam (when wired),
// which validates the occurrence against the current template and executes the
// named app's schedule by its stable schedule name directly without event
// matching. A ScheduleRunner that reports ErrInvocationObsolete (the app or
// schedule NAME was removed while the occurrence was pending) causes the message
// to be acknowledged — an obsolete occurrence is terminal and is never retried
// or dead-lettered. A ScheduleRunner that reports ErrScheduleInvalid (the
// occurrence is well-formed but is not a real firing of the current schedule
// definition) causes the message to be dead-lettered — an invalid claim is
// terminal and is never retried or ACKed as success. Either rejection is
// RESERVED in the message's invocation-state hash before it is reported, so it
// is atomic against a concurrent admission: a rejection arriving after another
// replica admitted the occurrence is refused and adopts the admitted descriptor
// instead, and a reserved rejection permanently prevents any later admission
// (F-030). A replica whose app is absent reserves the obsolete rejection through
// the reserve-only boundary (InvocationState.ReserveScheduleRejection) instead of
// adopting, because it can never execute an adopted descriptor: an ACTIVE marker
// (running/backoff, whether or not a descriptor is pinned) keeps the message
// pending. A TERMINAL marker completes the admitted invocation's real
// disposition instead of being cancelled — a "ok" marker is ACKed, and an
// exhausted marker is dead-lettered (idempotently — PostgreSQL already holds the
// row, so the insert is a no-op) and then ACKed — including when a descriptor is
// pinned (a current-version delivery pinned + claimed, then completed/exhausted
// but crashed before its ACK/DLQ). A rejection reservation can therefore never
// leave a terminal disposition stuck or drop a DLQ entry.

package redis
