// Registry and its instrumentation.
//
// This file defines the nil-safe Registry facade over a dedicated Prometheus
// registry, including the counters/histograms/gauges, the instrumented mutation
// and readback methods, the Prometheus exposition Handler, and the Snapshot /
// AppStatsSnapshot gather routines. It deliberately holds NO lifecycle
// code and NO routing — the HTTP server (Server), the gauge refresher
// (Refresher), and the periodic snapshot logger (MetricsLogger) each live in
// their own file.
package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
)

// Label is a single key/value pair attached to a labeled metric. Label sets are
// low-cardinality and bounded by the fixed sets callers pass; they should never
// carry high-cardinality values such as message or event IDs.
type Label struct {
	Name, Value string
}

// metricNamespacePrefix is the Prometheus namespace for Relay-owned metrics:
// every canonical (registered) metric name carries it, both to avoid colliding
// with other exporters' series and to make scraping dashboards unambiguous.
// The internal/registry/exposition path serves the prefixed name as the
// canonical metric name; the unprefixed form is only ever surfaced in
// human-readable log snapshots (see metricDisplayName). The exported Metric*
// name constants below are built from this prefix — hard-coded unprefixed
// metric-name strings must not appear anywhere else.
const metricNamespacePrefix = "relay_"

// Metric name constants. These are the CANONICAL (Prometheus-facing, prefixed)
// names callers must use for every Inc/Add/SetGauge/Counter/Observe call and
// lookup, because the Registry routes all updates and reads through its
// name-keyed maps by exactly these strings. They exist to prevent scattered
// prefixed literals: a call site needs a metric name only via one of these
// constants, which stay in lockstep with the registrations in New by
// construction.
const (
	// The three canonical event-classification counters form a closed partition
	// of the logical incoming events the runner handled:
	// relay_events_received_total == relay_events_matched_total +
	// relay_events_unmatched_total. Each logical event is classified exactly
	// once across redeliveries and retries (see
	// invocation.State.ClaimClassification), so redelivering the same
	// message does not increment them again. Schedule occurrences bypass event
	// matching entirely and are deliberately NOT classified here (they have
	// their own schedule counters); malformed messages never reach the runner
	// and are not classified either.
	MetricEventsReceived  = metricNamespacePrefix + "events_received_total"
	MetricEventsMatched   = metricNamespacePrefix + "events_matched_total"
	MetricEventsUnmatched = metricNamespacePrefix + "events_unmatched_total"

	MetricRetries                      = metricNamespacePrefix + "retries_total"
	MetricDLQEntries                   = metricNamespacePrefix + "dlq_entries_total"
	MetricHandlerSuccess               = metricNamespacePrefix + "handler_success_total"
	MetricHandlerFailure               = metricNamespacePrefix + "handler_failure_total"
	MetricConcurrencyWaits             = metricNamespacePrefix + "concurrency_waits_total"
	MetricScheduleOccurrencesPublished = metricNamespacePrefix + "schedule_occurrences_published_total"
	MetricScheduleOccurrencesDuplicate = metricNamespacePrefix + "schedule_occurrences_duplicate_total"
	MetricSchedulePublishFailures      = metricNamespacePrefix + "schedule_publish_failures_total"
	// Bounded publication-recovery counters. MetricSchedulePublishRetries counts
	// each RETRY of a failed schedule publication within the bounded backoff
	// budget (the initial failed attempt is NOT a retry; it is already counted
	// by MetricSchedulePublishFailures). MetricSchedulePublishExhausted counts
	// occurrences whose BOUNDED IMMEDIATE retry loop was exhausted. It is NOT a
	// terminal loss: when the failed publication attempt was persisted to the
	// PostgreSQL outbox, the durable retry worker keeps republishing that occurrence
	// (with the same identity), across restarts, until it resolves (published or
	// a clean duplicate) or its 7-day retention expires. Only with no outbox
	// configured does exhaustion here leave no durable copy. It is deliberately
	// not a handler exhaustion (that is function_dlq_total) and not a confirmed
	// drop.
	// MetricScheduleCatchUp counts occurrences republished by the startup
	// catch-up scan (each is subject to the same atomic dedup, so a catch-up that
	// another worker already published shows as a duplicate, not here).
	MetricSchedulePublishRetries   = metricNamespacePrefix + "schedule_publish_retries_total"
	MetricSchedulePublishExhausted = metricNamespacePrefix + "schedule_publish_exhausted_total"
	MetricScheduleCatchUp          = metricNamespacePrefix + "schedule_catchup_total"
	// MetricScheduleCatchupSkipped counts the older missed occurrences the
	// bounded latest-only catch-up intentionally DISCARDS: per schedule, every
	// occurrence in the recovery horizon that is strictly older than the single
	// latest one the scan republishes. It is process-local and unlabeled; it is
	// counted at the decision point on each scan (startup and a recovery scan
	// each count the instants they discard), and it deliberately makes no
	// cluster-wide de-duplication claim. Occurrences outside the horizon, future
	// occurrences, the published latest occurrence itself, and schedules with no
	// candidate are never counted.
	MetricScheduleCatchupSkipped = metricNamespacePrefix + "schedule_catchup_skipped_occurrences_total"
	// Durable schedule-publication recovery. The exact occurrence intent of every
	// due tick is written to the local state DB BEFORE it is published
	// (intent-first durability), so a crash between persistence and publication
	// recovers it; a publication that does not resolve is retried by a background
	// worker until it publishes or is confirmed a clean duplicate. These counters
	// describe the durable path specifically;
	// the publish outcomes themselves are still counted by
	// schedule_occurrences_published_total, schedule_occurrences_duplicate_total,
	// and schedule_publish_failures_total, which the same publisher increments.
	// MetricSchedulePendingPersisted counts every occurrence intent newly written
	// to the outbox, not only failed first publishes (a re-persist of an
	// already-present occurrence is not counted); MetricSchedulePendingRetries
	// counts publication attempts made by the
	// durable retry worker. MetricSchedulePendingExpired counts records removed
	// because their retention deadline passed without resolving: expiration is
	// its own terminal outcome, deliberately NOT counted as a publish failure,
	// success, or duplicate (no publisher call is made).
	MetricSchedulePendingPersisted = metricNamespacePrefix + "schedule_pending_persisted_total"
	MetricSchedulePendingRetries   = metricNamespacePrefix + "schedule_pending_retries_total"
	MetricSchedulePendingExpired   = metricNamespacePrefix + "schedule_pending_expired_total"
	// Scheduler storage state. The schedule scheduler requires a usable durable
	// publication store (the local PostgreSQL outbox) before it may evaluate or
	// publish occurrences: publication must be persistable before it is
	// attempted. The one-hot gauge exposes the current state, and the transition
	// counters make a pause and its recovery observable without scraping the
	// gauge over time. Deliberately excluded from worker readiness: schedule
	// firing is not a prerequisite for consuming external events.
	MetricSchedulerState      = metricNamespacePrefix + "scheduler_state"
	MetricSchedulerDegraded   = metricNamespacePrefix + "scheduler_degraded_total"
	MetricSchedulerRecoveries = metricNamespacePrefix + "scheduler_recoveries_total"
	// Durable schedule-publication outbox gauges, sampled periodically (and
	// READ-ONLY) from the scheduler's currently installed outbox. MetricSchedule
	// OutboxDepth is the number of unresolved outbox records currently in
	// schedule_pending; MetricScheduleOutboxOldestAge is the age of the oldest
	// such record (derived from its first-insert instant, never from its
	// scheduled instant or retry deadline). Both are process-local and unlabeled:
	// the outbox is this worker's own local store, so this is deliberately not a
	// distributed/cluster aggregate.
	MetricScheduleOutboxDepth     = metricNamespacePrefix + "schedule_outbox_depth"
	MetricScheduleOutboxOldestAge = metricNamespacePrefix + "schedule_outbox_oldest_age_seconds"
	MetricHandlerInvocations      = metricNamespacePrefix + "handler_invocations_total"
	// MetricAppBuildFailures counts failed app image and dependency-image
	// builds. It is APP lifecycle (whether an app could be prepared), not handler
	// execution, so it keeps the app_ namespace alongside the app identity
	// label — matching MetricAppBuild, the build-duration histogram.
	MetricAppBuildFailures = metricNamespacePrefix + "app_build_failures_total"
	// MetricAppEventsMatched counts an app once per logical event for
	// which at least one of its rules matched — an apps-engaged counter,
	// distinct from the message-level MetricEventsMatched (an event matching two
	// apps counts once globally and once per app here). Like the
	// global counters it is classified once per logical event across
	// redeliveries. It is an APP lifecycle/engagement counter, so it keeps the
	// app_ namespace.
	MetricAppEventsMatched = metricNamespacePrefix + "app_events_matched_total"

	// MetricFunction* are handler-EXECUTION counters (attempts, retries,
	// exhaustion), not app lifecycle: their HELP describes handler work, so they
	// carry the function_ namespace rather than app_. Their identity dimension is
	// still the "app" LABEL (the app the handler belongs to), which is what
	// AppStatsSnapshot and app lifecycle cleanup key on — only the metric name
	// reflects that they count executions, not apps.
	MetricFunctionHandlerSuccess = metricNamespacePrefix + "function_handler_success_total"
	MetricFunctionHandlerFailure = metricNamespacePrefix + "function_handler_failure_total"
	MetricFunctionRetries        = metricNamespacePrefix + "function_retries_total"
	MetricFunctionDLQ            = metricNamespacePrefix + "function_dlq_total"
	MetricHandlerDuration        = metricNamespacePrefix + "handler_duration_seconds"
	MetricAppBuild               = metricNamespacePrefix + "app_build_seconds"
	MetricPendingEntries         = metricNamespacePrefix + "pending_entries"
	MetricPendingOldestAge       = metricNamespacePrefix + "pending_oldest_age_seconds"
	// MetricStreamGroupLag is the configured consumer group's lag on the
	// configured stream — the number of stream entries not yet delivered to that
	// group — as reported by XINFO GROUPS (Redis's own lag semantics). A lag
	// Redis cannot determine is left unobserved rather than reported as zero.
	// MetricDLQDepth is the APPROXIMATE row count of the durable PostgreSQL DLQ
	// table, estimated from pg_class.reltuples rather than a COUNT(*) scan; it
	// may lag recent inserts/deletes and read 0 until the table is analyzed. Both
	// are unlabeled: the group lag is sampled by the stream-metrics source, and
	// the DLQ depth by the worker's PostgreSQL sampler. The state database is
	// shared by every worker configured with it, so per-worker observations report
	// the same underlying depth and must not be summed as if disjoint.
	MetricStreamGroupLag      = metricNamespacePrefix + "stream_group_lag_entries"
	MetricDLQDepth            = metricNamespacePrefix + "dlq_depth"
	MetricBufferedEvents      = metricNamespacePrefix + "buffered_events"
	MetricInFlightInvocations = metricNamespacePrefix + "in_flight_invocations"
	// MetricMissingPayload counts reclaimed PEL entries whose stream body no
	// longer exists (trimmed or XDEL'd before the entry was acknowledged). Such
	// an entry can never be processed: there is no payload to hand to a handler,
	// so it is neither a retry nor a DLQ entry nor a handler attempt. It is a
	// high-signal operational anomaly (typically an unsafe external trim or a
	// hand XDEL racing Relay's own retention), surfaced so it is never mistaken
	// for successful processing.
	MetricMissingPayload = metricNamespacePrefix + "missing_payload_total"

	// MetricEventsOversized counts delivered messages whose raw `value` exceeded
	// MAX_EVENT_BYTES and were therefore rejected before decode,
	// matching, or handler execution and routed non-retryably to the DLQ. It is
	// an unlabeled anomaly counter: the event ID and byte size are deliberately
	// never labels (both are high-cardinality). It counts once per processing
	// delivery that rejects the message, so a redelivery of the same oversized
	// entry counts again.
	MetricEventsOversized = metricNamespacePrefix + "events_oversized_total"

	// MetricBuildOutputTruncated counts Docker build responses whose retained
	// diagnostic reached the internal buildOutputRetention bound (1 MiB) — the
	// stream output and the Docker error message together — and had further bytes
	// discarded. The stream is still fully drained; only the retained diagnostic
	// is bounded. It is an unlabeled anomaly counter: the app
	// name and byte size are deliberately never labels (the app dimension is
	// already carried by the build duration/failure families).
	MetricBuildOutputTruncated = metricNamespacePrefix + "app_build_output_truncated_total"

	// MetricAppStatus is the one-hot lifecycle status gauge. Exactly one
	// status series per app holds 1 (the app's current public status)
	// and every other allowed status holds 0, so a dashboard can read the
	// app's lifecycle without summing series. The status label is a closed
	// set (AppStatuses below), so cardinality is bounded by
	// app × 6; the values mirror the state package's public lifecycle
	// statuses by convention — this leaf observability package deliberately does
	// not import state. A status write creates/updates all six series eagerly
	// (one-hot); an app removal/prune deletes all of them.
	MetricAppStatus = metricNamespacePrefix + "app_status"

	// MetricRedisReadErrors counts failed Redis READ commands by the finite
	// RedisOp* operation label. It exists to separate an actual read failure
	// (Redis unreachable, command rejected) from the health/backoff transition
	// logging noteOutcome performs: the label identifies WHICH read failed, and
	// no raw error value is ever attached (that would be unbounded). There is
	// deliberately no reconnect counter: go-redis exposes no reliable
	// reconnection callback (the DialHook fires per dial, not per recovery), so
	// the closest signal is the consumer's transition-only "connection
	// recovered" log, not a metric.
	MetricRedisReadErrors = metricNamespacePrefix + "redis_read_errors_total"

	// MetricGroupRecoveries counts consumer-group recovery attempts after a
	// NOGROUP error, labeled by the finite result set (created/existing/failed).
	// It is separate from redis_read_errors_total: a NOGROUP is not a transport
	// failure but a destructive group loss that Relay repairs by creating the
	// group at ID 0. "created" means this process actually created the group;
	// "existing" means another actor had already created it (BUSYGROUP), which
	// still replayed the stream backlog. Cardinality is fixed at three series
	// per worker.
	MetricGroupRecoveries = metricNamespacePrefix + "consumer_group_recoveries_total"

	// Service reconcile observability. MetricServiceReconciles counts every
	// ServiceReconciler pass outcome (changed/unchanged/pending/error), including
	// the periodic no-op verification passes; MetricServiceReconcileDuration
	// observes each pass's wall-clock duration. Both are labeled by the bounded
	// app dimension, and the outcome label is a closed four-value set.
	MetricServiceReconciles        = metricNamespacePrefix + "service_reconciles_total"
	MetricServiceReconcileDuration = metricNamespacePrefix + "service_reconcile_duration_seconds"

	// Warm-container pool observability. The state gauge is labeled by
	// app and by a fixed state set (idle/busy/starting); acquires are split
	// into the warm (reused idle container) and cold (freshly started) outcomes;
	// discards are labeled by the finite existing discard reasons; the acquire
	// histogram is observed for SUCCESSFUL acquires only; waits counts acquires
	// that had to block at the pool bound. Capacity is the app's resolved
	// per-app concurrency (the pool's bound).
	MetricRuntimeContainers               = metricNamespacePrefix + "runtime_containers"
	MetricRuntimePoolCapacity             = metricNamespacePrefix + "runtime_pool_capacity"
	MetricRuntimeContainerAcquires        = metricNamespacePrefix + "runtime_container_acquires_total"
	MetricRuntimeContainerDiscards        = metricNamespacePrefix + "runtime_container_discards_total"
	MetricRuntimeContainerAcquireDuration = metricNamespacePrefix + "runtime_container_acquire_duration_seconds"
	MetricRuntimeContainerWaits           = metricNamespacePrefix + "runtime_container_waits_total"

	// Global warm-container budget (MAX_WARM_CONTAINERS). Unlike the per-app
	// pool series these are worker-global, unlabeled gauges: the capacity is the
	// configured hard bound and the usage is the number of counted slots (live
	// warm execution containers plus in-flight starts and pre-admitted counted
	// permits). Waits counts admissions that had to block at the global bound
	// when no slot or unreserved idle candidate was available, whether or not
	// admission later succeeded. Persistent service containers are excluded.
	MetricRuntimeWarmCapacity   = metricNamespacePrefix + "runtime_warm_capacity"
	MetricRuntimeWarmContainers = metricNamespacePrefix + "runtime_warm_containers"
	MetricRuntimeWarmWaits      = metricNamespacePrefix + "runtime_warm_waits_total"
)

// metricHelp carries the Prometheus HELP text for EVERY registered metric,
// keyed by canonical (relay_-prefixed) name. Every collector in New is
// registered with metricHelp[name], so this map is the single place a name's
// semantics are documented for a scrape; a name missing here would expose an
// empty HELP. TestMetricMetadata gathers every family and fails unless each has
// non-empty, sentence-case HELP, so adding a collector without documenting it
// fails the build.
//
// The text is deliberately semantic, not tautological: it states what a value
// counts or measures, over what unit of work, and — where the distinction
// matters — what it deliberately excludes (redeliveries, schedule occurrences,
// skipped protected invocations). Several families are easy to misread:
//   - The three event-classification counters form a closed partition
//     (received == matched + unmatched) and are claimed exactly once per
//     logical event across redeliveries/retries, so they must be documented
//     together.
//   - MetricRetries counts stream MESSAGE reclaims (a reclaimed message the
//     consumer re-delivers), not handler retries; MetricFunctionRetries counts
//     failed handler executions that will be retried. They answer different
//     questions.
//   - MetricDLQEntries counts successful PostgreSQL DLQ entry WRITES (one per
//     exhausted invocation, plus a placeholder for a malformed message), not
//     invocations that exhausted their retries; MetricFunctionDLQ counts the
//     exhaustion commit, which may precede the actual write.
//   - The handler invocation counters are per rule EXECUTION, not per logical
//     event, and span the event, schedule, and manual invocation paths. That is
//     why the per-app handler-execution counters are named function_* (execution
//     work) while carrying the app label (the app the handler belongs to);
//     app_events_matched_total and the app lifecycle families keep app_.
var metricHelp = map[string]string{
	MetricEventsReceived:  "Logical incoming events (messages that decoded to an event object) handled by the runner, classified exactly once per logical event across redeliveries/retries. Schedule occurrences are excluded.",
	MetricEventsMatched:   "Logical incoming events for which at least one app rule matched, classified exactly once per logical event across redeliveries/retries. A handler failure does not move an event out of this class.",
	MetricEventsUnmatched: "Logical incoming events for which no app rule matched, classified exactly once per logical event across redeliveries/retries. Unmatched events are acknowledged and never retried.",

	MetricRetries:                      "Message reclaims: idle pending entries the stream consumer reclaimed and re-delivered, counted once per reclaim even when the message is not processed (buffer full) or every invocation is skipped as protected. This is a redelivery counter, not handler retries; distinct from function_retries_total, which counts failed handler executions.",
	MetricDLQEntries:                   "Successful dead-letter writes: entries actually inserted into the durable PostgreSQL DLQ, counted once per successful idempotent insert. One write per exhausted invocation, plus one placeholder write for a malformed message that never reached a handler. A failed or already-existing row is not counted, and invocation exhaustion is counted separately by function_dlq_total.",
	MetricHandlerSuccess:               "Successful handler executions across event, schedule, and manual invocations, counted once per handler attempt.",
	MetricHandlerFailure:               "Failed handler attempts across event, schedule, and manual invocations, counted once per attempt; a failed attempt that will retry is counted here too.",
	MetricConcurrencyWaits:             "Concurrency slot acquisitions that had to block before executing an invocation, regardless of eventual success; each blocked acquisition counts once per slot (worker-global and per-app).",
	MetricScheduleOccurrencesPublished: "Schedule occurrences newly published to the event stream by this worker after the distributed publish-if-new check.",
	MetricScheduleOccurrencesDuplicate: "Schedule occurrences skipped because another worker had already published them; the publish-if-new check is a clean no-op.",
	MetricSchedulePublishFailures:      "Schedule occurrence publish attempts that failed, including envelope encoding errors and Redis script errors; a failed attempt is counted here before any bounded retry.",
	MetricSchedulePublishRetries:       "Retries of a failed schedule occurrence publication within the bounded backoff budget; the initial failed attempt is counted by schedule_publish_failures_total and every subsequent re-attempt counts here.",
	MetricSchedulePublishExhausted:     "Schedule occurrences whose BOUNDED IMMEDIATE publication retry loop was exhausted without a success or duplicate. This is not a terminal loss: the occurrence's exact intent was already written to the durable PostgreSQL outbox BEFORE the publish (intent-first durability), so the retry worker keeps republishing it until it resolves (published or a clean duplicate) or its 7-day retention expires; only with no outbox configured does exhaustion leave no durable copy. It is not a handler exhaustion (see function_dlq_total).",
	MetricScheduleCatchUp:              "Schedule occurrences processed by the startup catch-up scan (the latest missed occurrence per schedule within the bounded horizon). Each is subject to the atomic publish-if-new, so the scan's published/duplicate split is counted by schedule_occurrences_published_total / schedule_occurrences_duplicate_total.",
	MetricScheduleCatchupSkipped:       "Older missed schedule occurrences the bounded latest-only catch-up intentionally discarded: for each schedule, the occurrences inside the recovery horizon that are strictly older than the single latest one the scan republishes. Counted at the decision point on every scan (startup and each recovery scan), per process; occurrences outside the horizon, future occurrences, the published latest occurrence, schedules with no candidate, and publish outcomes are never counted. This is a local count of a deliberately bounded policy, not a cluster-wide measure of lost occurrences.",
	MetricSchedulePendingPersisted:     "Schedule occurrences newly persisted to the durable local retry outbox. The exact occurrence intent is written BEFORE the tick is published (intent-first durability), so a crash between persistence and publication recovers it; a re-persist of an occurrence already present is not counted. The occurrence is retried until it publishes or is confirmed a clean duplicate, then the outbox row is deleted.",
	MetricSchedulePendingRetries:       "Publication attempts made by the durable schedule-publication retry worker for occurrences persisted in the local outbox; a resolved attempt removes the outbox row, a failed one reschedules it.",
	MetricSchedulePendingExpired:       "Durable schedule-publication outbox records removed because their 7-day retention deadline passed without resolving. Expiration is a terminal outcome distinct from publication: no publish attempt is made for an expired record, so it is counted neither as a success, a failure, nor a duplicate.",
	MetricSchedulerState:               "Current scheduler storage state as a one-hot gauge: exactly one state series is 1 and every other allowed state is 0. Running means a usable durable outbox is installed and live jobs are enabled; degraded means schedule publication is paused because an outbox operation failed; unavailable means no usable outbox could be opened. Schedule firing is not a prerequisite for consuming external events.",
	MetricSchedulerDegraded:            "Transitions of the schedule scheduler into the degraded state because a durable outbox operation (save, claim, reschedule, delete, or next-due query) failed; each transition counts once, so repeated failures in one degraded episode count once.",
	MetricSchedulerRecoveries:          "Transitions of the schedule scheduler back to running after being degraded or unavailable, once a usable outbox is installed again and the bounded recovery (pending-row retry plus latest-only catch-up) has completed.",
	MetricScheduleOutboxDepth:          "Current number of unresolved durable schedule-publication records in this worker's local outbox (schedule_pending), sampled read-only on the periodic metrics pass. Records that have passed retention are still counted until the bounded cleanup removes them. It is a local store depth, not a cluster-wide backlog; with no outbox installed it is left unobserved rather than reported as zero.",
	MetricScheduleOutboxOldestAge:      "Current age in seconds of the oldest unresolved durable schedule-publication record in this worker's local outbox, derived from the record's first-insert instant (its retention deadline minus the retention window), never from its scheduled instant or retry deadline. Sampled read-only on the periodic metrics pass; with no outbox installed it is left unobserved rather than reported as zero.",

	MetricHandlerInvocations:              "Handler invocation outcomes by app and handler, counted once per handler attempt; outcome is success or failure.",
	MetricAppBuildFailures:                "App image and dependency-image build failures by app.",
	MetricAppEventsMatched:                "Logical events for which at least one of this app's rules matched, counted once per logical event per app across redeliveries/retries (deduped across the app's matching rules). A handler failure does not move an event out of this class.",
	MetricFunctionHandlerSuccess:          "Successful handler executions attributed to the app, counted once per handler attempt across event, schedule, and manual invocations.",
	MetricFunctionHandlerFailure:          "Failed handler attempts attributed to the app, counted once per attempt; a failed attempt that will retry is counted here too.",
	MetricFunctionRetries:                 "Handler retries: failed handler attempts attributed to the app that will be retried according to the rule's retry budget (handler retries, not stream message reclaims).",
	MetricFunctionDLQ:                     "Invocations attributed to the app that exhausted their retry budget and were marked terminal for the dead-letter queue, counted once per exhausted invocation. This counts the exhaustion COMMIT, not a successful DLQ write: it is incremented when the invocation's terminal exhausted marker is committed, which happens before the message-level PostgreSQL insert (that write occurs after every exhausted sibling invocation in the same delivery has finished and is counted by dlq_entries_total only on a new row).",
	MetricRuntimeContainerAcquires:        "Successful warm-container pool acquires by app and outcome; warm leases an existing idle container, cold starts a fresh container.",
	MetricRuntimeContainerDiscards:        "Warm-container pool container discards by app and finite teardown reason.",
	MetricRuntimeContainerWaits:           "Warm-container pool acquires that had to block at the pool's capacity bound, regardless of eventual success.",
	MetricHandlerDuration:                 "Handler attempt duration in seconds by app and handler, observed for each success and each failure attributed to a handler attempt.",
	MetricAppBuild:                        "App image and dependency-image build duration in seconds by app.",
	MetricRuntimeContainerAcquireDuration: "Warm-container pool acquire duration in seconds by app, observed for successful acquires only and including any capacity wait.",

	MetricPendingEntries:        "Current number of pending (delivered but unacknowledged) entries in the Redis consumer group, sampled from XPENDING.",
	MetricPendingOldestAge:      "Current age in seconds of the oldest pending entry in the Redis consumer group, sampled from XPENDING.",
	MetricStreamGroupLag:        "Current number of entries in the configured Redis stream not yet delivered to the configured consumer group, sampled from XINFO GROUPS using Redis's own lag semantics. Scope is that configured stream/group, which every process/worker configured with the same stream and group shares; each Registry is process-local, so repeated per-worker observations of the same group are the same underlying value and must not be summed as if disjoint. A lag Redis reports as undeterminable is left at its last observed value rather than reported as zero.",
	MetricDLQDepth:              "APPROXIMATE number of rows in the durable PostgreSQL dead-letter table, estimated from pg_class.reltuples rather than an exact COUNT(*). It may lag recent DLQ inserts/deletes and can read 0 until PostgreSQL analyzes the table. Scope is the shared state database, which every worker configured with it uses — it is not partitioned per worker — so each process-local Registry reports the same underlying estimate and repeated per-worker observations must not be summed as if disjoint. Not a count of exhausted invocations (function_dlq_total) or of successful DLQ writes (dlq_entries_total).",
	MetricBufferedEvents:        "Current number of events held in the stream consumer's local in-flight buffer, set on each acquire and release.",
	MetricInFlightInvocations:   "Current number of invocations executing in this worker, set on each concurrency-slot acquire and release.",
	MetricMissingPayload:        "Reclaimed pending entries whose stream body no longer exists (trimmed or deleted before acknowledgement), counted once per entry when its dangling PEL reference is cleared. These entries cannot be processed and are neither handler attempts nor DLQ entries; a nonzero value signals an unsafe trim or an external delete racing Relay.",
	MetricEventsOversized:       "Delivered messages whose raw value exceeded MAX_EVENT_BYTES, counted once per processing delivery that rejects the message before decode, envelope classification, event matching, invocation-state migration, or handler execution and routes it non-retryably to the DLQ. A redelivery of the same oversized entry counts again. Unlabeled: the event ID and byte size are never labels.",
	MetricBuildOutputTruncated:  "Docker build responses whose retained diagnostic reached the internal 1 MiB build-output retention bound and had further output discarded; the response stream is still fully drained, only the retained diagnostic is bounded. Unlabeled: the app name and byte size are never labels.",
	MetricRuntimeContainers:     "Current number of warm-container pool containers by app and state (idle, busy, or starting).",
	MetricRuntimePoolCapacity:   "Current resolved per-app concurrency bound of the warm-container pool (template concurrency clipped to MAX_CONCURRENT_INVOCATIONS).",
	MetricRuntimeWarmCapacity:   "Configured hard per-worker bound on warm execution containers across all apps (MAX_WARM_CONTAINERS). Persistent service containers are excluded.",
	MetricRuntimeWarmContainers: "Current number of warm-budget slots counted against the worker-global MAX_WARM_CONTAINERS bound: live idle and busy regular pooled containers plus in-flight starts and pre-admitted counted permits not yet attached to a container. Persistent service containers and stale-version throwaway containers are excluded.",
	MetricRuntimeWarmWaits:      "Invocations whose warm-budget admission had to block at the worker-global MAX_WARM_CONTAINERS bound because no slot or unreserved idle candidate was available, including when every warm execution container was busy or idle candidates were reserved by other admissions. Counted once per admission that blocks, even if it later succeeds; only an admission that remains blocked past its wait bound leaves the invocation pending without charging a handler attempt.",

	MetricAppStatus:                "Current public lifecycle status of the app as a one-hot gauge: exactly one status series is 1 and every other allowed status is 0.",
	MetricRedisReadErrors:          "Failed Redis read commands by the finite operation that failed; one increment per failed command.",
	MetricGroupRecoveries:          "Consumer-group recovery attempts after a NOGROUP error, by finite result: created when XGROUP CREATE succeeded, existing when the group was already present (BUSYGROUP), and failed when the attempt returned an error. Any created/existing result means Relay observed a lost group and consumption resumes from ID 0, replaying the stream backlog.",
	MetricServiceReconciles:        "Service convergence passes by app and outcome; counted once per ServiceReconciler pass, including periodic no-op verification passes.",
	MetricServiceReconcileDuration: "Service convergence pass duration in seconds by app, observed for every pass (changed, unchanged, or failed).",
}

// AppStatuses is the closed set of public lifecycle statuses surfaced by
// MetricAppStatus. It mirrors the state package's persisted statuses
// (preparing/building/reconciling/ready/degraded/unavailable) by convention;
// this leaf observability package does not import state, so the two lists are
// kept in sync deliberately. The order here is the canonical one-hot order.
var AppStatuses = []string{
	"preparing",
	"building",
	"reconciling",
	"ready",
	"degraded",
	"unavailable",
}

// Scheduler state label values for the one-hot MetricSchedulerState gauge.
// They are a closed, low-cardinality set and mirror internal/cron's internal
// scheduler states by convention (this leaf package does not import cron):
// running means a usable outbox is installed and live jobs are enabled;
// degraded means the scheduler was running and paused because an outbox
// operation failed; unavailable means no usable outbox could be opened, so the
// scheduler has never fired on this worker.
const (
	SchedulerStateRunning     = "running"
	SchedulerStateDegraded    = "degraded"
	SchedulerStateUnavailable = "unavailable"
)

// SchedulerStates is the closed set of scheduler states surfaced by
// MetricSchedulerState, in the canonical one-hot order.
var SchedulerStates = []string{
	SchedulerStateRunning,
	SchedulerStateDegraded,
	SchedulerStateUnavailable,
}

// Redis read operation label values: the finite set of Redis READ commands the
// stream consumer issues. Each labels MetricRedisReadErrors by which command
// failed; pending_gauge is the periodic XPENDING depth sampler, which is
// instrumented through the same counter but is distinct from a reclaim-path
// pending read so the two never double count one command. group_lag is the
// sampler's XINFO GROUPS observation.
const (
	RedisOpReadGroup    = "read_group"
	RedisOpPending      = "pending"
	RedisOpAutoclaim    = "autoclaim"
	RedisOpPendingGauge = "pending_gauge"
	RedisOpGroupLag     = "group_lag"
)

// Consumer-group recovery result label values for MetricGroupRecoveries. The
// set is closed: created means this process created the group, existing means
// it was already present (BUSYGROUP), and failed means the attempt returned an
// error and will be retried with bounded backoff. Both created and existing
// indicate a NOGROUP observation, so the consumer's group generation advances.
const (
	GroupRecoveryCreated  = "created"
	GroupRecoveryExisting = "existing"
	GroupRecoveryFailed   = "failed"
)

// Service reconcile outcome label values. A pass that changed container state
// is "changed", a fully-converged verification pass is "unchanged", a pass that
// ended with backend work still pending is "pending", and a pass that issued no
// terminal change but recorded at least one error is "error".
const (
	ServiceOutcomeChanged   = "changed"
	ServiceOutcomeUnchanged = "unchanged"
	ServiceOutcomePending   = "pending"
	ServiceOutcomeError     = "error"
)

// Runtime pool gauge label values. They are a closed set so the
// runtime_containers gauge's cardinality stays bounded by app × 3.
const (
	RuntimeStateIdle     = "idle"
	RuntimeStateBusy     = "busy"
	RuntimeStateStarting = "starting"
)

// Runtime acquire outcome label values: warm means an existing idle pooled
// container was leased; cold means a fresh container was started.
const (
	RuntimeOutcomeWarm = "warm"
	RuntimeOutcomeCold = "cold"
)

// buckets are the histogram bucket boundaries. prometheus.DefBuckets is used
// because the observed durations (handler execution and image builds) span the
// sub-second-to-minute range those buckets are designed for, and the project
// has no measured latency SLO to justify a bespoke curve.
var buckets = prometheus.DefBuckets

// gaugeObservation is one successful gauge sample together with the instant it
// was observed. The pair travels together so a caller can order two samples by
// when they were actually observed rather than by an unrelated row write time.
type gaugeObservation struct {
	value float64
	at    time.Time
}

// backlogObservation is one complete successful Redis consumer-group backlog
// sample: the pending depth and oldest-pending age observed together, with the
// instant that pair became valid. Storing it as one value makes a snapshot read
// the pair atomically.
type backlogObservation struct {
	entries          float64
	oldestAgeSeconds float64
	at               time.Time
}

// Registry is a thin, nil-safe facade over a dedicated Prometheus registry. It
// deliberately does NOT use the global default registry: each Registry owns its
// own prometheus.NewRegistry() so instances never leak collectors to one another
// and tests get an isolated instance per test.
type Registry struct {
	reg *prometheus.Registry

	// Typed handles for quick typed getters and labeled routing.
	counters map[string]prometheus.Counter
	gauges   map[string]prometheus.Gauge

	counterVecs   map[string]*labeledCounterVec
	histogramVecs map[string]*labeledHistogramVec
	gaugeVecs     map[string]*labeledGaugeVec

	// gaugeObservedMu guards gaugeObserved and pendingBacklog, the
	// successful-observation metadata for gauges whose freshness cannot be
	// inferred from the Prometheus value alone. The pending backlog pair is
	// stored as one value so a snapshot can never mix a new depth with an old
	// age. It is separate from the collectors because it is Relay-side state,
	// not a scrape-time metric.
	gaugeObservedMu sync.RWMutex
	gaugeObserved   map[string]gaugeObservation
	pendingBacklog  backlogObservation

	// restoredMu guards restoredDiscards, the Relay-side per-app discard
	// aggregate restored from persisted state at startup (see SeedAppStat).
	restoredMu sync.RWMutex

	// restoredDiscards maps an app name to the cumulative warm-container
	// pool discard total recovered from PostgreSQL at worker startup. Persisted
	// discards are stored as one per-app aggregate across the real, finite
	// teardown reasons, so the total cannot be reconstructed into causal
	// per-reason series. Rather than invent a synthetic Prometheus reason (which
	// would make an a-causal `reason="restored"` series look like a real teardown
	// cause), the restored aggregate is kept here and added to the live per-reason
	// series when a cumulative total is reported (RuntimePoolCounters and
	// AppStatsSnapshot). This keeps the exposed per-reason series strictly
	// causal while the restored total stays monotonic across restarts. It is a
	// metrics-internal baseline, never exposed on /metrics; SeedAppStat
	// seeds it, and RemoveApp / SweepAppMetrics / DeleteRuntimePool
	// clear it alongside the app's series.
	restoredDiscards map[string]int64

	// appTimestampsMu guards appTimestamps, the per-app latest
	// execution-history timestamps (see SetAppTimestamp for the semantics
	// and the deliberate non-Prometheus representation).
	appTimestampsMu sync.RWMutex

	// appTimestamps maps an app name to its latest per-kind unix-seconds
	// timestamps. It is the latest-known-value stage of the per-app stats
	// pipeline: the runner overwrites entries as executions happen, and the
	// worker's periodic PostgreSQL snapshot (via AppStatsSnapshot) persists
	// whatever it last read. Timestamps are RELAY-side state (when did this
	// app's handler last run?), not scrape-time observations, so they are
	// deliberately NOT Prometheus vecs — a gauge that flips forward on every
	// execution would be misuse, and the worker must read a coherent
	// latest-value struct rather than scrape four series. Removal paths
	// (RemoveApp / SweepAppMetrics) delete entries alongside the
	// app's series so a removed app cannot linger here.
	appTimestamps map[string][appTimestampCount]int64
}

// AppTimestampKind selects exactly one of the four per-app
// execution-history timestamps (see SetAppTimestamp). The constants are
// ordered to also serve as indexes into an app's timestamp array.
type AppTimestampKind int

const (
	// AppTimestampExecution is the last handler-execution attempt: set
	// when an invocation attempt actually begins (when TryStart claims the
	// invocation on the event path, or when the schedule path begins
	// executing). Retries are executions: every claimed attempt updates it.
	AppTimestampExecution AppTimestampKind = iota
	// AppTimestampSuccess is the last successful handler execution.
	AppTimestampSuccess
	// AppTimestampFailure is the last failed handler execution attempt
	// (a failed attempt that will still retry counts here — it is not
	// reserved for DLQ-routed failures).
	AppTimestampFailure
	// AppTimestampDLQ is the last invocation that exhausted its retries
	// (the exhaustion commit), i.e. the last retry exhaustion, not a
	// successfully written DLQ entry. It is the DLQ attribution point, set
	// only where the runner commits an exhausted invocation — not on every
	// failure, and not on a message-level DLQ write.
	AppTimestampDLQ

	// appTimestampCount bounds the kind space (array size below).
	appTimestampCount
)

// SetAppTimestamp records the latest value for exactly one of the four
// kinds on app. The runner always passes time.Now(), and startup seeding
// (SeedAppStat) passes the persisted value BEFORE any live execution, so a
// simple overwrite is the correct update rule — there is never a case where a
// caller supplies an older value that must lose to a newer one. Zero values may
// be passed (they stand for "never observed"); seeding deliberately skips them
// before calling, so a persisted zero/empty never materializes as an entry. A
// nil receiver is a no-op; unknown kinds are ignored. It is nil-safe.
func (r *Registry) SetAppTimestamp(name string, kind AppTimestampKind, ts int64) {
	if r == nil || kind < 0 || kind >= appTimestampCount {
		return
	}
	r.appTimestampsMu.Lock()
	defer r.appTimestampsMu.Unlock()
	if r.appTimestamps == nil {
		r.appTimestamps = make(map[string][appTimestampCount]int64)
	}
	arr := r.appTimestamps[name]
	arr[kind] = ts
	r.appTimestamps[name] = arr
}

// deleteAppTimestamps drops app's timestamp entry entirely. It is
// shared by RemoveApp and SweepAppMetrics so both retirement paths
// clear the Relay-side timestamps too, not only the Prometheus series. The
// caller must hold appTimestampsMu.
func (r *Registry) deleteAppTimestamps(name string) {
	delete(r.appTimestamps, name)
}

// restoredDiscardsFor returns the internal per-app discard baseline seeded
// from persisted state. It takes restoredMu so SeedAppStat can run
// concurrently with readers; a missing entry reads 0. It is nil-safe.
func (r *Registry) restoredDiscardsFor(name string) int64 {
	if r == nil {
		return 0
	}
	r.restoredMu.RLock()
	defer r.restoredMu.RUnlock()
	return r.restoredDiscards[name]
}

// deleteRestoredDiscards drops app's internal restored discard baseline.
// It is shared by RemoveApp, SweepAppMetrics, and DeleteRuntimePool
// so every retirement path clears the Relay-side baseline alongside the
// app's Prometheus series.
func (r *Registry) deleteRestoredDiscards(name string) {
	r.restoredMu.Lock()
	delete(r.restoredDiscards, name)
	r.restoredMu.Unlock()
}

// labeledCounterVec pairs a CounterVec with the canonical order of its label
// names, so IncLabels can map an incoming []Label onto the fixed label positions
// WithLabelValues expects.
type labeledCounterVec struct {
	order []string
	vec   *prometheus.CounterVec
}

// labeledHistogramVec does the same for HistogramVecs.
type labeledHistogramVec struct {
	order []string
	vec   *prometheus.HistogramVec
}

// labeledGaugeVec pairs a GaugeVec with the canonical order of its label names,
// so SetGaugeLabels can map an incoming []Label onto the fixed label positions.
type labeledGaugeVec struct {
	order []string
	vec   *prometheus.GaugeVec
}

// New returns an empty Registry backed by a fresh, dedicated Prometheus
// registry registered with the fixed collectors callers use.
func New() *Registry {
	reg := prometheus.NewRegistry()

	// Register the standard Go runtime and process collectors on this dedicated
	// registry (never the global default), so a scrape exposes the same
	// runtime/process families the Prometheus client library conventionally
	// exports: go_*, process_*, and the runtime/metrics families. They are
	// registered here, next to the Relay-owned collectors, because /metrics is
	// served from this one registry — no second registry or global exists.
	// Registration is process-lifetime and never removed: app lifecycle cleanup
	// only deletes app-labelled series, never these.
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	r := &Registry{
		reg:           reg,
		counters:      make(map[string]prometheus.Counter, 6),
		gauges:        make(map[string]prometheus.Gauge, 2),
		counterVecs:   make(map[string]*labeledCounterVec, 7),
		histogramVecs: make(map[string]*labeledHistogramVec, 2),
		gaugeVecs:     make(map[string]*labeledGaugeVec, 1),
		gaugeObserved: make(map[string]gaugeObservation, 2),
	}

	// Unlabeled counters fed by the runner, stream, and manager (worker reads
	// these via Counter in snapshotStats).
	for _, name := range []string{
		MetricEventsReceived,
		MetricEventsMatched,
		MetricEventsUnmatched,
		MetricRetries,
		MetricDLQEntries,
		MetricHandlerSuccess,
		MetricHandlerFailure,
		// MetricConcurrencyWaits counts each time an invocation's acquisition
		// of a concurrency slot had to block (regardless of eventual success) —
		// a cheap proxy for slot contention in the runner.
		MetricConcurrencyWaits,
		// MetricScheduleOccurrences* are the cluster-wide schedule coordination
		// counters (see internal/schedule). They are Prometheus-only: they are
		// deliberately NOT wired into the PostgreSQL stats snapshot.
		MetricScheduleOccurrencesPublished,
		MetricScheduleOccurrencesDuplicate,
		MetricSchedulePublishFailures,
		MetricSchedulePublishRetries,
		MetricSchedulePublishExhausted,
		MetricScheduleCatchUp,
		MetricScheduleCatchupSkipped,
		// Durable schedule-publication recovery counters (see internal/cron's
		// durable retry worker). Prometheus-only, like the other schedule counters.
		MetricSchedulePendingPersisted,
		MetricSchedulePendingRetries,
		MetricSchedulePendingExpired,
		// Scheduler storage-state transition counters (see internal/cron). They
		// count entries into degraded and recoveries back to running; the
		// current state itself is the one-hot MetricSchedulerState gauge.
		MetricSchedulerDegraded,
		MetricSchedulerRecoveries,
		// MetricMissingPayload is a stream-layer anomaly counter fed by the
		// consumer when it clears a dangling PEL entry (see the constant's doc).
		MetricMissingPayload,
		// MetricEventsOversized is a stream-layer anomaly counter fed by the
		// consumer when it rejects a message whose raw value exceeds
		// MAX_EVENT_BYTES (see the constant's doc).
		MetricEventsOversized,
		// MetricBuildOutputTruncated counts build responses whose retained
		// diagnostic was cut at the internal retention bound (see the constant's
		// doc).
		MetricBuildOutputTruncated,
		// MetricRuntimeWarmWaits counts invocations whose admission had to block
		// at the worker-global MAX_WARM_CONTAINERS bound because no slot or
		// unreserved idle candidate was available, regardless of eventual outcome
		// (see metricHelp).
		MetricRuntimeWarmWaits,
	} {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: metricHelp[name]})
		reg.MustRegister(c)
		r.counters[name] = c
	}

	// Handler invocation outcomes, broken out by app and handler. The
	// outcome label (success/failure) is the first of the canonical order; the
	// runner passes labels unsorted, so routing matches by name below.
	handlerInvocations := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricHandlerInvocations,
		Help: metricHelp[MetricHandlerInvocations],
	}, []string{"outcome", "app", "handler"})
	reg.MustRegister(handlerInvocations)
	r.counterVecs[MetricHandlerInvocations] = &labeledCounterVec{
		order: []string{"outcome", "app", "handler"},
		vec:   handlerInvocations,
	}

	// App image/dependency build failures, per app. App names are validated to
	// [a-z0-9][a-z0-9._-]* and bounded by the app count, so this label is
	// low-cardinality. It is app lifecycle, so the name is app_-prefixed like
	// MetricAppBuild.
	buildFailures := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricAppBuildFailures,
		Help: metricHelp[MetricAppBuildFailures],
	}, []string{"app"})
	reg.MustRegister(buildFailures)
	r.counterVecs[MetricAppBuildFailures] = &labeledCounterVec{
		order: []string{"app"},
		vec:   buildFailures,
	}

	// Per-app operational counters, fed by the runner and read by the
	// worker's AppStatsSnapshot. Each is keyed by app name only, so
	// the worker can enumerate per-app attribution without scraping the
	// multi-label handler_invocations_total vec. The app label is
	// low-cardinality (bounded by the app count), matching app_build_failures_total.
	//
	// Semantics (see runner.Handle): MetricAppEventsMatched counts a
	// app once per logical event for which at least one of its rules
	// matched — a apps-engaged counter, distinct from the message-level
	// MetricEventsMatched. handler success/failure are per rule execution.
	// MetricFunctionRetries counts every failing rule execution that will be
	// retried (a retry driver); MetricFunctionDLQ counts an app once when
	// its failing rule execution is the one that exhausts the rule's retry
	// budget (attempt >= 1+retries, per-invocation) and the invocation's
	// terminal exhausted marker is committed. It is incremented at that
	// exhaustion commit, which may precede the actual message-level DLQ write
	// (that happens after all exhausted siblings in the same delivery finish)
	// and may never be followed by one if that write fails — so it counts
	// exhaustions, not successfully written DLQ entries (dlq_entries_total).
	//
	// The four handler-execution counters carry the function_ namespace while
	// their identity label stays "app": they count handler work attributed to an
	// app, not app lifecycle, and their HELP says so.
	for _, name := range []string{
		MetricAppEventsMatched,
		MetricFunctionHandlerSuccess,
		MetricFunctionHandlerFailure,
		MetricFunctionRetries,
		MetricFunctionDLQ,
	} {
		vec := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: metricHelp[name]}, []string{"app"})
		reg.MustRegister(vec)
		r.counterVecs[name] = &labeledCounterVec{order: []string{"app"}, vec: vec}
	}

	// Handler and image-build durations. Both are histograms; the old hand-rolled
	// duration aggregates (count/sum/max) are superseded, so there is no _max
	// series anymore — a histogram's bucket bounds convey the same spread.
	handlerDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    MetricHandlerDuration,
		Help:    metricHelp[MetricHandlerDuration],
		Buckets: buckets,
	}, []string{"app", "handler"})
	reg.MustRegister(handlerDuration)
	r.histogramVecs[MetricHandlerDuration] = &labeledHistogramVec{
		order: []string{"app", "handler"},
		vec:   handlerDuration,
	}

	// Image builds are always labeled by app (see runtime/manager.go); there
	// is deliberately no unlabeled build timer, which would otherwise collide
	// with the labeled histogram under the same name.
	buildDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    MetricAppBuild,
		Help:    metricHelp[MetricAppBuild],
		Buckets: buckets,
	}, []string{"app"})
	reg.MustRegister(buildDuration)
	r.histogramVecs[MetricAppBuild] = &labeledHistogramVec{
		order: []string{"app"},
		vec:   buildDuration,
	}

	// Backlog gauges fed by the stream consumer's XPENDING sampler and the
	// worker's PostgreSQL DLQ depth sampler. MetricStreamGroupLag (XINFO GROUPS)
	// is set by PendingGaugeSource; MetricDLQDepth is set by the worker's
	// dlqDepthGauge.
	for _, name := range []string{
		MetricPendingEntries,
		MetricPendingOldestAge,
		MetricStreamGroupLag,
		MetricDLQDepth,
	} {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: metricHelp[name]})
		reg.MustRegister(g)
		r.gauges[name] = g
	}

	// Buffer/backpressure gauges. MetricBufferedEvents is the stream consumer's
	// current in-flight local buffer occupancy (events read from Redis but not
	// yet finished); MetricInFlightInvocations is the runner's current globally
	// executing invocation count. Both are set on acquire/release.
	for _, name := range []string{
		MetricBufferedEvents,
		MetricInFlightInvocations,
		// Global warm-container budget gauges: the configured bound and the
		// current counted warm execution containers (MAX_WARM_CONTAINERS).
		MetricRuntimeWarmCapacity,
		MetricRuntimeWarmContainers,
	} {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: metricHelp[name]})
		reg.MustRegister(g)
		r.gauges[name] = g
	}

	// Warm-container pool observability. All four are app-scoped (the
	// existing low-cardinality label) plus a small closed value set, and all are
	// wired from the runtime pool's authoritative state (see
	// internal/runtime/container_cache.go). They are added to appMetrics so
	// a removed app's series are deleted alongside its other series.
	poolContainers := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: MetricRuntimeContainers,
		Help: metricHelp[MetricRuntimeContainers],
	}, []string{"app", "state"})
	reg.MustRegister(poolContainers)
	r.gaugeVecs[MetricRuntimeContainers] = &labeledGaugeVec{
		order: []string{"app", "state"},
		vec:   poolContainers,
	}

	poolCapacity := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: MetricRuntimePoolCapacity,
		Help: metricHelp[MetricRuntimePoolCapacity],
	}, []string{"app"})
	reg.MustRegister(poolCapacity)
	r.gaugeVecs[MetricRuntimePoolCapacity] = &labeledGaugeVec{
		order: []string{"app"},
		vec:   poolCapacity,
	}

	containerAcquires := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricRuntimeContainerAcquires,
		Help: metricHelp[MetricRuntimeContainerAcquires],
	}, []string{"app", "outcome"})
	reg.MustRegister(containerAcquires)
	r.counterVecs[MetricRuntimeContainerAcquires] = &labeledCounterVec{
		order: []string{"app", "outcome"},
		vec:   containerAcquires,
	}

	containerDiscards := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricRuntimeContainerDiscards,
		Help: metricHelp[MetricRuntimeContainerDiscards],
	}, []string{"app", "reason"})
	reg.MustRegister(containerDiscards)
	r.counterVecs[MetricRuntimeContainerDiscards] = &labeledCounterVec{
		order: []string{"app", "reason"},
		vec:   containerDiscards,
	}

	containerAcquireDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    MetricRuntimeContainerAcquireDuration,
		Help:    metricHelp[MetricRuntimeContainerAcquireDuration],
		Buckets: buckets,
	}, []string{"app"})
	reg.MustRegister(containerAcquireDuration)
	r.histogramVecs[MetricRuntimeContainerAcquireDuration] = &labeledHistogramVec{
		order: []string{"app"},
		vec:   containerAcquireDuration,
	}

	// Waits count acquires that had to block at the pool bound (regardless of
	// eventual success), mirroring concurrency_waits_total at the pool layer.
	containerWaits := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricRuntimeContainerWaits,
		Help: metricHelp[MetricRuntimeContainerWaits],
	}, []string{"app"})
	reg.MustRegister(containerWaits)
	r.counterVecs[MetricRuntimeContainerWaits] = &labeledCounterVec{
		order: []string{"app"},
		vec:   containerWaits,
	}

	// App lifecycle status as a one-hot gauge. The status label is the
	// closed AppStatuses set; SetAppStatus writes all six series for a
	// app atomically (one 1, five 0), and the status removal path deletes
	// them all alongside the app's other series.
	appStatusVec := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: MetricAppStatus,
		Help: metricHelp[MetricAppStatus],
	}, []string{"app", "status"})
	reg.MustRegister(appStatusVec)
	r.gaugeVecs[MetricAppStatus] = &labeledGaugeVec{
		order: []string{"app", "status"},
		vec:   appStatusVec,
	}

	// Scheduler storage state as a one-hot gauge. The state label is the closed
	// SchedulerStates set; SetSchedulerState writes all three series atomically
	// (one 1, two 0), so a dashboard reads the scheduler's state without
	// summing series. It is process-global (no app label): the scheduler's
	// durable outbox is shared by every app's schedules on this worker.
	schedulerStateVec := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: MetricSchedulerState,
		Help: metricHelp[MetricSchedulerState],
	}, []string{"state"})
	reg.MustRegister(schedulerStateVec)
	r.gaugeVecs[MetricSchedulerState] = &labeledGaugeVec{
		order: []string{"state"},
		vec:   schedulerStateVec,
	}

	// Durable schedule-publication outbox gauges, sampled read-only by the
	// scheduler's periodic metrics source from its currently installed outbox
	// (see internal/cron). They are process-global and unlabeled: the outbox is
	// this worker's own local store.
	for _, name := range []string{
		MetricScheduleOutboxDepth,
		MetricScheduleOutboxOldestAge,
	} {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: metricHelp[name]})
		reg.MustRegister(g)
		r.gauges[name] = g
	}

	// Redis read failures, labeled solely by the finite operation set. No error
	// text is ever attached (unbounded cardinality); the caller logs the error.
	redisReadErrors := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricRedisReadErrors,
		Help: metricHelp[MetricRedisReadErrors],
	}, []string{"operation"})
	reg.MustRegister(redisReadErrors)
	r.counterVecs[MetricRedisReadErrors] = &labeledCounterVec{
		order: []string{"operation"},
		vec:   redisReadErrors,
	}

	// Consumer-group recreations after NOGROUP, labeled by the finite result.
	groupRecoveries := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricGroupRecoveries,
		Help: metricHelp[MetricGroupRecoveries],
	}, []string{"result"})
	reg.MustRegister(groupRecoveries)
	// Materialize the closed result set at zero so the family is present from
	// startup (stable dashboards and predictable scrape output) even before a
	// group is ever lost.
	for _, result := range []string{
		GroupRecoveryCreated, GroupRecoveryExisting, GroupRecoveryFailed,
	} {
		groupRecoveries.WithLabelValues(result)
	}
	r.counterVecs[MetricGroupRecoveries] = &labeledCounterVec{
		order: []string{"result"},
		vec:   groupRecoveries,
	}

	// Service convergence passes: outcome counter (changed/unchanged/error) and
	// duration histogram, both by the bounded app label.
	serviceReconciles := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricServiceReconciles,
		Help: metricHelp[MetricServiceReconciles],
	}, []string{"app", "outcome"})
	reg.MustRegister(serviceReconciles)
	r.counterVecs[MetricServiceReconciles] = &labeledCounterVec{
		order: []string{"app", "outcome"},
		vec:   serviceReconciles,
	}

	serviceReconcileDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    MetricServiceReconcileDuration,
		Help:    metricHelp[MetricServiceReconcileDuration],
		Buckets: buckets,
	}, []string{"app"})
	reg.MustRegister(serviceReconcileDuration)
	r.histogramVecs[MetricServiceReconcileDuration] = &labeledHistogramVec{
		order: []string{"app"},
		vec:   serviceReconcileDuration,
	}

	return r
}

// Handler returns the Prometheus exposition handler for this registry —
// nothing more. Routing of paths and methods is the Server's job (see
// server.go), which wraps this handler behind its mux; this method only
// exposes the registry through promhttp.HandlerFor, so a nil receiver returns
// a valid handler serving an empty body and callers never get a nil
// http.Handler (a scrape of a metrics-disabled process never errors).
func (r *Registry) Handler() http.Handler {
	if r == nil {
		return http.HandlerFunc(
			func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			},
		)
	}
	return promhttp.HandlerFor(r.reg, promhttp.HandlerOpts{})
}

// Add increments the named counter by n. A nil receiver is a no-op.
func (r *Registry) Add(name string, n int64) {
	if r == nil {
		return
	}
	if c, ok := r.counters[name]; ok {
		c.Add(float64(n))
	}
}

// Inc increments the named counter by one. A nil receiver is a no-op.
func (r *Registry) Inc(name string) {
	r.Add(name, 1)
}

// AddLabels adds n to the labeled counter for name. The label subset is mapped
// onto the metric's canonical label order (values are picked by name, so the
// caller's argument order does not matter). A nil receiver is a no-op; an
// unknown metric name is ignored.
func (r *Registry) AddLabels(name string, labels []Label, n int64) {
	if r == nil {
		return
	}
	if lc, ok := r.counterVecs[name]; ok {
		lc.vec.WithLabelValues(r.values(lc.order, labels)...).Add(float64(n))
	}
}

// IncLabels increments the labeled counter by one. The label subset is mapped
// onto the metric's canonical label order (values are picked by name, so the
// caller's argument order does not matter). A nil receiver is a no-op; an
// unknown metric name is ignored.
func (r *Registry) IncLabels(name string, labels []Label) {
	r.AddLabels(name, labels, 1)
}

// SeedCounter sets the unlabeled counter name to v by adding v to it. It is
// used at worker startup to bridge the process-lifetime registry onto the
// cumulative totals persisted in the state database, so the first snapshot
// never resets them. A nil receiver is a no-op; an unknown name is ignored.
func (r *Registry) SeedCounter(name string, v int64) {
	r.Add(name, v)
}

// SeedAppStat restores an app's persisted cumulative counters into the
// per-app CounterVecs, and its persisted execution-history timestamps into
// the timestamp map (zero values are SKIPPED: a persisted zero/empty timestamp
// stands for "never observed" and must not materialize as an entry that could
// later look newer than nothing). It is the labeled counterpart of SeedCounter:
// the worker calls it at startup for every app_stats row so idle apps
// keep their prior totals instead of being reset by the first snapshot. A nil
// receiver is a no-op.
func (r *Registry) SeedAppStat(f AppStat) {
	if r == nil {
		return
	}
	labels := []Label{{Name: "app", Value: f.App}}
	r.AddLabels(MetricAppEventsMatched, labels, f.EventsMatchedTotal)
	r.AddLabels(MetricFunctionHandlerSuccess, labels, f.HandlerSuccessTotal)
	r.AddLabels(MetricFunctionHandlerFailure, labels, f.HandlerFailureTotal)
	r.AddLabels(MetricFunctionRetries, labels, f.RetriesTotal)
	r.AddLabels(MetricFunctionDLQ, labels, f.DLQTotal)
	// Restore the cumulative warm-container pool counters. Acquires split cleanly
	// over the warm/cold outcome set, so they are added back to their causal
	// series. Discards were persisted as one aggregate across the real reasons
	// and cannot be reconstructed causally, so the total is kept as an internal
	// per-app baseline (restoredDiscards) and folded into the cumulative
	// total read back by RuntimePoolCounters / AppStatsSnapshot — the
	// exposed per-reason series stay strictly causal. Seeding a pool series also
	// makes an app with pool activity but no event counters surface in
	// AppStatsSnapshot.
	if f.WarmAcquiresTotal > 0 {
		r.AddLabels(MetricRuntimeContainerAcquires,
			[]Label{{Name: "app", Value: f.App}, {Name: "outcome", Value: RuntimeOutcomeWarm}}, f.WarmAcquiresTotal)
	}
	if f.ColdStartsTotal > 0 {
		r.AddLabels(MetricRuntimeContainerAcquires,
			[]Label{{Name: "app", Value: f.App}, {Name: "outcome", Value: RuntimeOutcomeCold}}, f.ColdStartsTotal)
	}
	if f.DiscardedTotal > 0 {
		r.restoredMu.Lock()
		if r.restoredDiscards == nil {
			r.restoredDiscards = make(map[string]int64)
		}
		r.restoredDiscards[f.App] += f.DiscardedTotal
		r.restoredMu.Unlock()
	}
	r.appTimestampsMu.Lock()
	if r.appTimestamps == nil {
		r.appTimestamps = make(map[string][appTimestampCount]int64)
	}
	arr := r.appTimestamps[f.App]
	if f.LastExecution > 0 {
		arr[AppTimestampExecution] = f.LastExecution
	}
	if f.LastSuccess > 0 {
		arr[AppTimestampSuccess] = f.LastSuccess
	}
	if f.LastFailure > 0 {
		arr[AppTimestampFailure] = f.LastFailure
	}
	if f.LastDLQ > 0 {
		arr[AppTimestampDLQ] = f.LastDLQ
	}
	// Store the (possibly untouched) array only when at least one timestamp was
	// seeded — an app with no counters and no timestamps gains nothing.
	if f.LastExecution > 0 || f.LastSuccess > 0 || f.LastFailure > 0 || f.LastDLQ > 0 {
		r.appTimestamps[f.App] = arr
	}
	r.appTimestampsMu.Unlock()
}

// ObserveDuration records a single duration observation against the labeled
// histogram for name (see ObserveDurationLabels). A nil receiver is a no-op.
// The only caller that once used the unlabeled form (MetricAppBuild in
// runtime/manager.go) now records the labeled version, so an unlabeled histogram
// is unnecessary and this method routes to the labeled one.
func (r *Registry) ObserveDuration(name string, d time.Duration) {
	r.ObserveDurationLabels(name, nil, d)
}

// ObserveDurationLabels records a single duration observation under a labeled
// key. A nil receiver is a no-op; an unknown metric name is ignored.
func (r *Registry) ObserveDurationLabels(name string, labels []Label, d time.Duration) {
	if r == nil {
		return
	}
	if lh, ok := r.histogramVecs[name]; ok {
		lh.vec.WithLabelValues(r.values(lh.order, labels)...).Observe(d.Seconds())
	}
}

// SetGauge sets the named gauge to v (replacing any previous value). A nil
// receiver is a no-op.
func (r *Registry) SetGauge(name string, v float64) {
	r.SetGaugeLabels(name, nil, v)
}

// SetGaugeLabels sets the named gauge to v. For an unlabeled gauge the labels
// must be empty; for a labeled gauge (the warm-container pool gauges) the label
// subset is mapped onto the metric's canonical label order by name, exactly as
// IncLabels does for counters — the caller's argument order does not matter. A
// nil receiver is a no-op; an unknown name is ignored.
func (r *Registry) SetGaugeLabels(name string, labels []Label, v float64) {
	if r == nil {
		return
	}
	if gv, ok := r.gaugeVecs[name]; ok {
		gv.vec.WithLabelValues(r.values(gv.order, labels)...).Set(v)
		return
	}
	// Labeled set on an unlabeled gauge is a no-op (the old contract).
	if len(labels) != 0 {
		return
	}
	if g, ok := r.gauges[name]; ok {
		g.Set(v)
	}
}

// SetGaugeObserved sets an unlabeled gauge and records the instant its value was
// successfully observed. The timestamp is Relay-side metadata for consumers
// that must order samples of a shared external quantity; it is deliberately not
// a Prometheus metric. A nil receiver or unknown gauge is a no-op, and a zero
// instant records no observation.
func (r *Registry) SetGaugeObserved(name string, v float64, at time.Time) {
	if r == nil {
		return
	}
	if _, ok := r.gauges[name]; !ok {
		return
	}
	r.SetGauge(name, v)
	if at.IsZero() {
		return
	}
	r.gaugeObservedMu.Lock()
	if r.gaugeObserved == nil {
		r.gaugeObserved = make(map[string]gaugeObservation, 2)
	}
	r.gaugeObserved[name] = gaugeObservation{value: v, at: at}
	r.gaugeObservedMu.Unlock()
}

// GaugeObservation returns the last value recorded by SetGaugeObserved and its
// observation instant. ok is false when the gauge was never recorded that way
// (for example it was set with SetGauge, or this is a fresh registry); value is
// still the live gauge reading so callers can fall back to it. A nil receiver
// returns (0, zero, false).
func (r *Registry) GaugeObservation(name string) (value float64, at time.Time, ok bool) {
	if r == nil {
		return 0, time.Time{}, false
	}
	r.gaugeObservedMu.RLock()
	observation, found := r.gaugeObserved[name]
	r.gaugeObservedMu.RUnlock()
	if found {
		return observation.value, observation.at, true
	}
	return r.Gauge(name), time.Time{}, false
}

// SetPendingBacklogObserved publishes the Redis consumer-group backlog pair and
// its successful-observation instant atomically. The pending depth and oldest
// pending age are one observation of the same PEL, so storing and exposing them
// together prevents a concurrent snapshot from persisting a new depth with an
// old age (or the reverse) marked fresh. A nil receiver, an unknown gauge, or a
// zero instant is a no-op, preserving the previously observed pair.
func (r *Registry) SetPendingBacklogObserved(
	entries, oldestAgeSeconds float64, at time.Time,
) {
	if r == nil || at.IsZero() {
		return
	}
	if _, ok := r.gauges[MetricPendingEntries]; !ok {
		return
	}
	if _, ok := r.gauges[MetricPendingOldestAge]; !ok {
		return
	}
	r.gaugeObservedMu.Lock()
	r.SetGauge(MetricPendingEntries, entries)
	r.SetGauge(MetricPendingOldestAge, oldestAgeSeconds)
	if r.gaugeObserved == nil {
		r.gaugeObserved = make(map[string]gaugeObservation, 2)
	}
	r.gaugeObserved[MetricPendingEntries] = gaugeObservation{value: entries, at: at}
	r.gaugeObserved[MetricPendingOldestAge] = gaugeObservation{value: oldestAgeSeconds, at: at}
	r.pendingBacklog = backlogObservation{
		entries:          entries,
		oldestAgeSeconds: oldestAgeSeconds,
		at:               at,
	}
	r.gaugeObservedMu.Unlock()
}

// PendingBacklogObservation returns the complete backlog pair recorded by
// SetPendingBacklogObserved and the instant it was observed. ok is false until a
// successful observation exists (for example after only a failed XPENDING
// sample), in which case the prior pair must be preserved; the returned values
// are then the current live gauges, still read under the same lock as the pair
// update so a caller never observes a mixed depth/age pair. It never reads the
// two gauges separately for an observed pair.
func (r *Registry) PendingBacklogObservation() (
	entries, oldestAgeSeconds float64, at time.Time, ok bool,
) {
	if r == nil {
		return 0, 0, time.Time{}, false
	}
	r.gaugeObservedMu.RLock()
	defer r.gaugeObservedMu.RUnlock()
	observation := r.pendingBacklog
	if observation.at.IsZero() {
		return r.Gauge(MetricPendingEntries), r.Gauge(MetricPendingOldestAge), time.Time{}, false
	}
	return observation.entries, observation.oldestAgeSeconds, observation.at, true
}

// SetAppStatus writes the one-hot lifecycle status series for an app:
// exactly the series for status is set to 1 and every other allowed
// AppStatuses value is set to 0, so the exposed set is always coherent and
// bounded by app × len(AppStatuses). The write is a no-op for an
// unknown status (only the closed set is representable) and for a nil receiver.
// It creates any missing series, so an app's first status write surfaces all
// six series rather than only the current one. It never touches Prometheus
// counters (one-hot gauges are set, not incremented).
func (r *Registry) SetAppStatus(name, status string) {
	if r == nil || !isAppStatus(status) {
		return
	}
	for _, s := range AppStatuses {
		v := 0.0
		if s == status {
			v = 1
		}
		r.SetGaugeLabels(MetricAppStatus, []Label{{Name: "app", Value: name}, {Name: "status", Value: s}}, v)
	}
}

// RemoveAppStatus deletes every MetricAppStatus series labeled
// app=name, so a removed/pruned app leaves no stale one-hot status
// behind. It is idempotent and nil-safe. RemoveApp/SweepAppMetrics
// also delete these series through the shared app-scoped cleanup (the vec is
// in appMetrics and classified partial); this method exists for the status
// observer's explicit removal so a status removal never has to go through the
// broader cleanup.
func (r *Registry) RemoveAppStatus(name string) {
	if r == nil {
		return
	}
	r.deleteApp(MetricAppStatus, name)
}

// isAppStatus reports whether status is one of the closed AppStatuses.
func isAppStatus(status string) bool {
	for _, s := range AppStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// SetSchedulerState writes the one-hot scheduler storage-state series: exactly
// the series for state is set to 1 and every other SchedulerStates value is set
// to 0, so the exposed set is always coherent and bounded by len(SchedulerStates).
// The write is a no-op for an unknown state (only the closed set is
// representable) and for a nil receiver. It creates any missing series, so the
// scheduler's first state write surfaces all three series rather than only the
// current one.
func (r *Registry) SetSchedulerState(state string) {
	if r == nil || !isSchedulerState(state) {
		return
	}
	for _, s := range SchedulerStates {
		v := 0.0
		if s == state {
			v = 1
		}
		r.SetGaugeLabels(MetricSchedulerState, []Label{{Name: "state", Value: s}}, v)
	}
}

// isSchedulerState reports whether state is one of the closed SchedulerStates.
func isSchedulerState(state string) bool {
	for _, s := range SchedulerStates {
		if s == state {
			return true
		}
	}
	return false
}

// Counter returns the current value of the unlabeled counter with the given
func (r *Registry) Counter(name string) int64 {
	if r == nil {
		return 0
	}
	c, ok := r.counters[name]
	if !ok {
		return 0
	}
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		return 0
	}
	return int64(m.Counter.GetValue())
}

// AppStat is the per-app operational snapshot read from the
// app-labeled per-app CounterVecs (app_events_matched_total plus the
// function_* handler-execution counters). It is the metrics-side view the
// worker maps into the state layer's app_stats table.
type AppStat struct {
	App string
	// EventsMatchedTotal counts an app once per logical event at least one
	// of its rules matched. HandlerSuccessTotal/HandlerFailureTotal are per rule
	// execution. RetriesTotal counts failed handler attempts that will retry
	// (handler retries, not stream message reclaims). DLQTotal counts the
	// exhaustion COMMIT for an invocation — not a successful DLQ entry write
	// (that is dlq_entries_total).
	EventsMatchedTotal  int64
	HandlerSuccessTotal int64
	HandlerFailureTotal int64
	RetriesTotal        int64
	DLQTotal            int64

	// Warm-container pool cumulative counters, read from the pool CounterVecs.
	// DiscardedTotal is the sum of the live, causal per-reason series PLUS the
	// internal restored baseline (persisted state seeded at startup), so it stays
	// monotonic across restarts without exposing a synthetic reason series. They
	// are the metrics-side source for the persisted per-app pool counters
	// and the standalone CLI's Runtime pool section.
	WarmAcquiresTotal int64
	ColdStartsTotal   int64
	DiscardedTotal    int64

	// Unix-seconds timestamps (0 = never observed), fed by SetAppTimestamp
	// and seeded from PostgreSQL at startup (see SeedAppStat). They mirror the
	// runner's execution-history attribution:
	//   - LastExecution: the last handler-execution attempt (retries included,
	//     since every claimed attempt is an execution).
	//   - LastSuccess / LastFailure: the last successful / failed handler
	//     execution (a failed attempt that will retry counts as a failure).
	//   - LastDLQ: the last invocation that exhausted its retries (the
	//     exhaustion commit, NOT a successfully written DLQ entry and NOT
	//     every failure).
	LastExecution int64
	LastSuccess   int64
	LastFailure   int64
	LastDLQ       int64
}

// AppStatsSnapshot reads the per-app CounterVecs — the five
// operational counters (events matched, handler success/failure, retries, DLQ)
// plus the warm-container pool acquires/discards counters
// (discards summed across every live reason, plus the internal restored
// baseline) — and, for every app that has at
// least one series, fills the four execution-history timestamp fields from the
// timestamp map (an app with counters but no timestamp entry gets zeros). A
// timestamp-only entry (in place but no series,
// i.e. all counters zero) does NOT create a snapshot entry on its own: the
// series absence and Prometheus's zero-value lazy semantics make such an entry
// inconsistent with the counters, and the state layer's case-guarded upsert
// preserves persisted timestamps across empty incoming values anyway — so
// dropping a timestamp-only read here never erases PostgreSQL history.
// It is nil-safe and returns nil when no app has been attributed yet. The
// app-labeled Relay-specific metrics are gathered here, so this Relay-specific
// helper lives here rather than in the worker.
func (r *Registry) AppStatsSnapshot() []AppStat {
	if r == nil {
		return nil
	}
	// Read the timestamp map under its lock FIRST, so a timestamp entry alone
	// (all counters benignly zero) still surfaces in the snapshot, and counters
	// then fill the (possibly zero) timestamp fields for counter-only
	// apps.
	tsByFn := make(map[string][appTimestampCount]int64)
	r.appTimestampsMu.RLock()
	for fn, arr := range r.appTimestamps {
		tsByFn[fn] = arr
	}
	r.appTimestampsMu.RUnlock()
	// Gather the whole registry once and group the app-labeled
	// per-app series by app name. The label order is fixed to ["app"], so the
	// single label value is the name.
	families, err := r.reg.Gather()
	if err != nil {
		return nil
	}
	byName := make(map[string]*AppStat)
	for _, f := range families {
		name := f.GetName()
		if !isAppMetric(name) {
			continue
		}
		for _, m := range f.GetMetric() {
			fn := labelValue(m, "app")
			if fn == "" {
				continue
			}
			fs := byName[fn]
			if fs == nil {
				fs = &AppStat{App: fn}
				byName[fn] = fs
			}
			v := int64(m.Counter.GetValue())
			switch name {
			case MetricAppEventsMatched:
				fs.EventsMatchedTotal = v
			case MetricFunctionHandlerSuccess:
				fs.HandlerSuccessTotal = v
			case MetricFunctionHandlerFailure:
				fs.HandlerFailureTotal = v
			case MetricFunctionRetries:
				fs.RetriesTotal = v
			case MetricFunctionDLQ:
				fs.DLQTotal = v
			case MetricRuntimeContainerAcquires:
				switch labelValue(m, "outcome") {
				case RuntimeOutcomeWarm:
					fs.WarmAcquiresTotal += v
				case RuntimeOutcomeCold:
					fs.ColdStartsTotal += v
				}
			case MetricRuntimeContainerDiscards:
				fs.DiscardedTotal += v
			}
		}
	}
	// Fold the internal restored discard baseline into the cumulative
	// per-app total. Persisted discards could not be reconstructed into
	// causal per-reason series, so the baseline lives outside Prometheus; adding
	// it here keeps DiscardedTotal monotonic across restarts (and lets an app
	// with ONLY a restored discard total still surface, preserving the prior
	// behavior of the removed synthetic series). The exposed per-reason series
	// remain strictly causal.
	r.restoredMu.RLock()
	for fn, baseline := range r.restoredDiscards {
		if baseline == 0 {
			continue
		}
		fs := byName[fn]
		if fs == nil {
			fs = &AppStat{App: fn}
			byName[fn] = fs
		}
		fs.DiscardedTotal += baseline
	}
	r.restoredMu.RUnlock()
	// Merge the timestamp map into the grouped stats: only apps that
	// already surfaced via series get their timestamp fields filled (see the
	// doc comment's rationale for NOT creating timestamp-only entries).
	for fn, arr := range tsByFn {
		if fs, ok := byName[fn]; ok {
			fs.LastExecution = arr[AppTimestampExecution]
			fs.LastSuccess = arr[AppTimestampSuccess]
			fs.LastFailure = arr[AppTimestampFailure]
			fs.LastDLQ = arr[AppTimestampDLQ]
		}
	}
	if len(byName) == 0 {
		return nil
	}
	out := make([]AppStat, 0, len(byName))
	for _, fs := range byName {
		out = append(out, *fs)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].App < out[j].App })
	return out
}

// isAppMetric reports whether name is one of the per-app CounterVecs
// read by AppStatsSnapshot. It includes the warm-container pool counters
// (acquires and discards) so their cumulative totals are persisted alongside
// the operational counters; the pool's gauges/histogram are deliberately absent
// (they are not cumulative per-app snapshots).
func isAppMetric(name string) bool {
	switch name {
	case MetricAppEventsMatched,
		MetricFunctionHandlerSuccess,
		MetricFunctionHandlerFailure,
		MetricFunctionRetries,
		MetricFunctionDLQ,
		MetricRuntimeContainerAcquires,
		MetricRuntimeContainerDiscards:
		return true
	}
	return false
}

// appMetrics lists the labeled vecs that carry the app label, in
// registration order. App lifecycle cleanup iterates it so a removed
// app's series are deleted across every app-scoped collector in one
// pass. Global (unlabeled) metrics are deliberately absent: they are
// process-lifetime and never deleted.
var appMetrics = []string{
	MetricHandlerInvocations,
	MetricAppBuildFailures,
	MetricAppEventsMatched,
	MetricFunctionHandlerSuccess,
	MetricFunctionHandlerFailure,
	MetricFunctionRetries,
	MetricFunctionDLQ,
	MetricHandlerDuration,
	MetricAppBuild,
	MetricRuntimeContainers,
	MetricRuntimePoolCapacity,
	MetricRuntimeContainerAcquires,
	MetricRuntimeContainerDiscards,
	MetricRuntimeContainerAcquireDuration,
	MetricRuntimeContainerWaits,
	MetricAppStatus,
	MetricServiceReconciles,
	MetricServiceReconcileDuration,
}

// isAppCarryingMetric reports whether name is one of the labeled vecs that
// carry the app label (see appMetrics). It is the sweep's filter: a
// family is only swept when its series are app-scoped, so global metrics
// are never touched.
func isAppCarryingMetric(name string) bool {
	for _, n := range appMetrics {
		if n == name {
			return true
		}
	}
	return false
}

// appRemovedRuntimeMetrics lists the warm-container pool vecs for the
// narrow deletion performed by DeleteRuntimePool. It is a subset of
// appMetrics.
var appRemovedRuntimeMetrics = []string{
	MetricRuntimeContainers,
	MetricRuntimePoolCapacity,
	MetricRuntimeContainerAcquires,
	MetricRuntimeContainerDiscards,
	MetricRuntimeContainerAcquireDuration,
	MetricRuntimeContainerWaits,
}

// DeleteRuntimePool deletes only the warm-container pool series labeled
// app=name, leaving every other app-scoped collector untouched. It is
// the runtime's own cleanup hook: containerCache.removeApp calls it while
// holding the removal tombstone (both the cache lock and, when a pool exists,
// the pool lock), so no concurrent pool metric writer can recreate a deleted
// series. The broader Registry.RemoveApp (the worker's hook) deletes all of
// an app's series too; this narrower method lets the runtime be
// self-sufficient without reaching into the runner's collectors. Nil-safe and
// idempotent, and it does not create any series.
func (r *Registry) DeleteRuntimePool(name string) {
	if r == nil {
		return
	}
	for _, n := range appRemovedRuntimeMetrics {
		r.deleteApp(n, name)
	}
	// Drop the internal restored discard baseline too, so a removed app's
	// restored aggregate is not folded into a (now nonexistent) pool total.
	r.deleteRestoredDiscards(name)
}

// RemoveApp deletes every metric series labeled app=<name> across all
// app-scoped vecs. Global metrics and other apps' series are
// untouched. Nil-safe; unknown names are a no-op. It is the reconciliation-time
// cleanup: when an app directory vanishes, the wired RemoveApp hook
// (see internal/worker) calls this so its stale Prometheus series do not linger
// on /metrics after PostgreSQL state is dropped.
//
// MetricHandlerInvocations and MetricHandlerDuration carry a second
// variable label alongside app (outcome/handler respectively), and
// prometheus DeleteLabelValues requires a value for EVERY variable label — so
// those two are deleted by partial match on the app label. Every
// single-app-label vec is deleted by label value. DeletePartialMatch and
// DeleteLabelValues each lock the vec's metricMap internally, so no additional
// lock is taken here. It is idempotent: calling it repeatedly (or for a name
// with no series) is safe and a no-op. The Relay-side timestamp entry is deleted
// alongside the series, so a removed app never lingers in
// AppStatsSnapshot via its timestamps.
func (r *Registry) RemoveApp(name string) {
	if r == nil {
		return
	}
	for _, n := range appMetrics {
		r.deleteApp(n, name)
	}
	r.appTimestampsMu.Lock()
	r.deleteAppTimestamps(name)
	r.appTimestampsMu.Unlock()
	r.deleteRestoredDiscards(name)
}

// SweepAppMetrics deletes stale app-scoped series for every app
// name NOT in live. It is used by the worker's stats flush to enforce the
// "removed app => no exposed series" invariant even when an in-flight
// invocation recreates a series after RemoveApp: the live set comes from
// the state database (state.AppNames), and any series whose app is not
// live is swept. Global metrics and live apps' series are untouched.
// Nil-safe; a Gather error returns silently (metrics are best-effort).
func (r *Registry) SweepAppMetrics(live map[string]bool) {
	if r == nil {
		return
	}
	families, err := r.reg.Gather()
	if err != nil {
		return
	}
	for _, f := range families {
		name := f.GetName()
		if !isAppCarryingMetric(name) {
			continue
		}
		// Collect the app label values present in this family, then delete
		// each that is not live. Deleting inside the same pass is fine: gathered
		// metrics are a snapshot, and the delete APIs lock the vec internally.
		for _, m := range f.GetMetric() {
			fn := labelValue(m, "app")
			if fn == "" || live[fn] {
				continue
			}
			r.deleteApp(name, fn)
		}
	}
	// Sweep the timestamp map with the same live set, so a removed app's
	// Relay-side execution-history entry is dropped alongside its series.
	r.appTimestampsMu.Lock()
	for fn := range r.appTimestamps {
		if !live[fn] {
			delete(r.appTimestamps, fn)
		}
	}
	r.appTimestampsMu.Unlock()
	// Sweep the internal restored discard baseline with the same live set so a
	// removed app's restored aggregate is not folded into a future snapshot.
	r.restoredMu.Lock()
	for fn := range r.restoredDiscards {
		if !live[fn] {
			delete(r.restoredDiscards, fn)
		}
	}
	r.restoredMu.Unlock()
}

// deleteApp removes every series labeled app=fn from the named vec,
// using the delete strategy appropriate to its label set. It is shared by
// RemoveApp and SweepAppMetrics so both retirement paths behave
// identically. Each vec that carries app plus another variable label — the
// counter MetricHandlerInvocations (outcome,app,handler), the histogram
// MetricHandlerDuration (app,handler), and the runtime pool gauges/counters
// (app,state/outcome/reason) — is deleted by partial match: prometheus
// DeleteLabelValues requires a value for EVERY variable label, so passing only
// the app name matches nothing on a multi-label vec. Every
// single-app-label vec is deleted by label value directly.
//
// WARNING: any NEW vec carrying the app label must be added to
// appMetrics AND, when it has more than the single app variable
// label, classified for DeletePartialMatch by setting the `partial` flag below —
// otherwise app lifecycle cleanup silently misses it.
func (r *Registry) deleteApp(name, fn string) {
	partial := isPartialAppMetric(name)
	if lc, ok := r.counterVecs[name]; ok {
		if partial {
			lc.vec.DeletePartialMatch(prometheus.Labels{"app": fn})
		} else {
			lc.vec.DeleteLabelValues(fn)
		}
		return
	}
	if lh, ok := r.histogramVecs[name]; ok {
		if partial {
			lh.vec.DeletePartialMatch(prometheus.Labels{"app": fn})
		} else {
			// MetricAppBuild, MetricRuntimeContainerAcquireDuration.
			lh.vec.DeleteLabelValues(fn)
		}
		return
	}
	if gv, ok := r.gaugeVecs[name]; ok {
		if partial {
			gv.vec.DeletePartialMatch(prometheus.Labels{"app": fn})
		} else {
			gv.vec.DeleteLabelValues(fn)
		}
	}
}

// isPartialAppMetric reports whether the named app-carrying vec has
// more than the single app variable label, and therefore must be deleted
// with DeletePartialMatch (see deleteApp).
func isPartialAppMetric(name string) bool {
	switch name {
	case MetricHandlerInvocations,
		MetricHandlerDuration,
		MetricRuntimeContainers,
		MetricRuntimeContainerAcquires,
		MetricRuntimeContainerDiscards,
		MetricAppStatus,
		MetricServiceReconciles:
		return true
	}
	return false
}

// labelValue returns the value of the named label on a gathered metric, or ""
// when absent.
func labelValue(m *dto.Metric, name string) string {
	for _, l := range m.GetLabel() {
		if l.GetName() == name {
			return l.GetValue()
		}
	}
	return ""
}

// Gauge returns the current value of the unlabeled gauge with the given name,
// or 0 when it has not been registered. A nil receiver returns 0.
func (r *Registry) Gauge(name string) float64 {
	if r == nil {
		return 0
	}
	g, ok := r.gauges[name]
	if !ok {
		return 0
	}
	var m dto.Metric
	if err := g.Write(&m); err != nil {
		return 0
	}
	return m.Gauge.GetValue()
}

// GaugeLabels returns the current value of the labeled gauge name under the
// given label subset, or 0 when the metric or series has no value yet. It is the
// read counterpart of SetGaugeLabels used by the `relay app inspect`
// runtime-pool section (which reads live gauges) and by tests. A nil receiver
// returns 0.
func (r *Registry) GaugeLabels(name string, labels []Label) float64 {
	if r == nil {
		return 0
	}
	gv, ok := r.gaugeVecs[name]
	if !ok {
		return 0
	}
	var m dto.Metric
	if err := gv.vec.WithLabelValues(r.values(gv.order, labels)...).Write(&m); err != nil {
		return 0
	}
	return m.Gauge.GetValue()
}

// CounterLabels returns the current value of the labeled counter name under the
// given label subset, or 0 when the metric or series has no value yet. A nil
// receiver returns 0.
func (r *Registry) CounterLabels(name string, labels []Label) int64 {
	if r == nil {
		return 0
	}
	lc, ok := r.counterVecs[name]
	if !ok {
		return 0
	}
	var m dto.Metric
	if err := lc.vec.WithLabelValues(r.values(lc.order, labels)...).Write(&m); err != nil {
		return 0
	}
	return int64(m.Counter.GetValue())
}

// HistogramLabels returns the observation count and sum (seconds) of the labeled
// histogram name under the given label subset. A metric or series with no
// observations reads (0, 0). A nil receiver returns (0, 0). It is the read
// counterpart of ObserveDurationLabels, used by tests (the warm-container
// acquire histogram is otherwise only visible on /metrics).
func (r *Registry) HistogramLabels(name string, labels []Label) (count uint64, sum float64) {
	if r == nil {
		return 0, 0
	}
	lh, ok := r.histogramVecs[name]
	if !ok {
		return 0, 0
	}
	want := r.values(lh.order, labels)
	families, err := r.reg.Gather()
	if err != nil {
		return 0, 0
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if labelValuesMatch(m, lh.order, want) {
				return m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()
			}
		}
	}
	return 0, 0
}

// labelValuesMatch reports whether m carries exactly the wanted value for every
// label in order. It is used by the histogram reader, which finds a series in a
// gathered family rather than creating one.
func labelValuesMatch(m *dto.Metric, order, want []string) bool {
	for i, name := range order {
		if labelValue(m, name) != want[i] {
			return false
		}
	}
	return true
}

// RuntimePoolCounters reads the cumulative warm-container pool counters for one
// app: warm acquires, cold starts, and discards (all reasons summed). It is
// a convenience for the runtime's PoolSnapshot, and it reads only EXISTING
// series from a single Gather — unlike CounterLabels it never creates a
// zero-valued series as a side effect of an inspect read. A nil receiver
// returns zeros.
func (r *Registry) RuntimePoolCounters(name string) (warm, cold, discarded int64) {
	if r == nil {
		return 0, 0, 0
	}
	families, err := r.reg.Gather()
	if err != nil {
		return 0, 0, 0
	}
	for _, f := range families {
		switch f.GetName() {
		case MetricRuntimeContainerAcquires:
			for _, m := range f.GetMetric() {
				if labelValue(m, "app") != name {
					continue
				}
				switch labelValue(m, "outcome") {
				case RuntimeOutcomeWarm:
					warm += int64(m.Counter.GetValue())
				case RuntimeOutcomeCold:
					cold += int64(m.Counter.GetValue())
				}
			}
		case MetricRuntimeContainerDiscards:
			for _, m := range f.GetMetric() {
				if labelValue(m, "app") == name {
					discarded += int64(m.Counter.GetValue())
				}
			}
		}
	}
	// Add the internal restored baseline so the cumulative total stays monotonic
	// across restarts without exposing a synthetic reason series.
	discarded += r.restoredDiscardsFor(name)
	return warm, cold, discarded
}

// ownsMetric reports whether name is one of the Relay-owned collectors this
// Registry registered in New, keyed by canonical metric name. It is the
// membership test the human-readable Snapshot uses to stay scoped to Relay
// metrics: the standard Go runtime and process collectors share the exposition
// registry, but their constantly changing values must never make the periodic
// log snapshot non-deterministic or drown the Relay families in log noise. It
// is nil-safe.
func (r *Registry) ownsMetric(name string) bool {
	if r == nil {
		return false
	}
	if _, ok := r.counters[name]; ok {
		return true
	}
	if _, ok := r.gauges[name]; ok {
		return true
	}
	if _, ok := r.counterVecs[name]; ok {
		return true
	}
	if _, ok := r.histogramVecs[name]; ok {
		return true
	}
	if _, ok := r.gaugeVecs[name]; ok {
		return true
	}
	return false
}

// Snapshot renders every Relay-owned metric as a logfmt-style line, one per
// metric, sorted for deterministic output. The standard Go runtime and process
// collectors are part of the exposition registry but are deliberately NOT
// rendered here: this output is the periodic human log (the MetricsLogger), and
// live runtime values would make it non-deterministic and noisy. Names are
// rendered via metricDisplayName, i.e. WITHOUT the relay_ namespace prefix —
// this output is purely for human logs; the /metrics exposition keeps the
// canonical prefixed names. The shapes are:
//
//	name count=N
//	name{a=1,b=2} value=V
//	name{a=1,b=2} count=N sum=1.230
//
// Counters render as `count=N`, gauges as `value=V`, and histograms as
// `count=N sum=X.XXX` (seconds). It returns "" when empty or when r is nil.
func (r *Registry) Snapshot() string {
	if r == nil {
		return ""
	}
	families, err := r.reg.Gather()
	if err != nil {
		return ""
	}
	var lines []string
	for _, f := range families {
		if !r.ownsMetric(f.GetName()) {
			continue
		}
		switch f.GetType() {
		case dto.MetricType_COUNTER:
			for _, m := range f.GetMetric() {
				if m.Counter.GetValue() == 0 {
					continue
				}
				lines = append(lines, fmt.Sprintf("%s count=%d", sampleName(f.GetName(), m), int64(m.Counter.GetValue())))
			}
		case dto.MetricType_GAUGE:
			for _, m := range f.GetMetric() {
				lines = append(lines, fmt.Sprintf("%s value=%g", sampleName(f.GetName(), m), m.Gauge.GetValue()))
			}
		case dto.MetricType_HISTOGRAM:
			for _, m := range f.GetMetric() {
				h := m.GetHistogram()
				if h.GetSampleCount() == 0 {
					continue
				}
				lines = append(lines, fmt.Sprintf("%s count=%d sum=%.3f",
					sampleName(f.GetName(), m), int64(h.GetSampleCount()), h.GetSampleSum()))
			}
		}
	}
	if len(lines) == 0 {
		return ""
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// sampleName renders a single gathered metric as "name" or "name{a=1,b=2}" in
// the logfmt convention, using the family's label set (sorted by name). The
// family name goes through metricDisplayName (the relay_ prefix is stripped):
// this is the single log/display boundary — the Prometheus exposition path
// renders the canonical prefixed name directly and never passes through here.
func sampleName(familyName string, m *dto.Metric) string {
	familyName = metricDisplayName(familyName)
	if len(m.GetLabel()) == 0 {
		return familyName
	}
	parts := make([]string, 0, len(m.GetLabel()))
	for _, l := range m.GetLabel() {
		parts = append(parts, fmt.Sprintf("%s=%s", l.GetName(), l.GetValue()))
	}
	sort.Strings(parts)
	return familyName + "{" + strings.Join(parts, ",") + "}"
}

// metricDisplayName maps a canonical metric name onto its human-readable
// display form by stripping the relay_ namespace prefix. It is applied ONLY at
// the log/display boundary (sampleName, feeding Snapshot and thus the
// MetricsLogger) — the Prometheus exposition must keep emitting the canonical
// prefixed names.
func metricDisplayName(name string) string {
	return strings.TrimPrefix(name, metricNamespacePrefix)
}

// values maps a []Label onto the labeled collector's canonical label positions
// by name. Labels for unknown positions are ignored; a duplicate label name
// collapses into the first matching slot (last write wins within the loop, but
// callers always pass distinct names).
func (r *Registry) values(order []string, labels []Label) []string {
	vals := make([]string, len(order))
	for _, l := range labels {
		for i, n := range order {
			if n == l.Name {
				vals[i] = l.Value
			}
		}
	}
	return vals
}
