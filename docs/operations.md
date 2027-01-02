# Operations

This guide covers running Relay, monitoring it, and handling recovery. For
environment variables, see [Configuration](configuration.md); for commands, see
[CLI](cli.md).

## Runtime lifecycle

`relay start` runs in the foreground. Use Docker, systemd, Kubernetes, or another
process manager to supervise it.

At startup Relay requires the configured event broker (Redis Streams or NATS
JetStream), PostgreSQL, Docker, and any configured `NETWORKS` networks. A
missing dependency or configured network stops startup.
See [Configuration](configuration.md) for network settings.

Relay and Docker Engine must have a working route for handler execution.
Host-based or remote-engine deployments without that route are unsupported.

Docker access is highly privileged, even with a read-only socket mount, and
workload networking does not isolate apps from a compromised Relay process. See
[Installation](installation.md#configuration) for Docker access requirements.

Changes under `/apps` are applied live; a failed app update leaves its previous
working version available.

If an app image disappears from Docker while a worker is running, Relay checks
the image before starting a new event or schedule invocation. A confirmed
missing image leaves the delivery pending without spending a retry attempt or
writing a dead-letter entry, and prompts the normal app reconciler to prepare
the current version again. If the image disappears after an invocation has
begun, the failed attempt follows the normal retry and dead-letter policy. If
that recovery preparation fails transiently, the previous version stays active
and the pending recovery is retried automatically with bounded pacing; repeated
failures coalesce and do not require another invocation. Recovery uses the
existing deployment and source checks and does not restart the worker.

Shutdown is graceful and ordered. Relay stops accepting work and waits for
operations that still use shared dependencies before closing them. A stuck
dependency-using operation can extend shutdown beyond the cleanup timeout rather
than allowing its dependencies to close underneath it. The worker's manager
step reserves the configured execution grace plus a termination allowance for
force-kill and removal, so an idle runtime image can actually use its window;
the aggregate shutdown budget still shortens the effective time when earlier
steps take too long. See
[Runtime shutdown grace](configuration.md#runtime-shutdown-grace).

### Node identity loss

Each concurrent worker must have a unique, stable `NODE_ID`. If a worker loses
that identity, it becomes unready and exits so its supervisor can restart or
alert. Detection is periodic, so it is not instantaneous. See
[Configuration](configuration.md#required).

A worker starting with a `NODE_ID` that another live session still holds waits
up to two minutes for the holder to release it. Only a confirmed database lock
conflict is retried; connection, authentication, and schema failures fail
immediately. If startup still fails, Relay does not take over the identity:
stop the process using that `NODE_ID`, confirm it has exited, and use the
reported PostgreSQL backend (pid, user, application, client) or `pg_locks` and
`pg_stat_activity` to identify the holder. A crashed process releases the lock
when PostgreSQL ends its session; a partitioned host can take longer because
the dead connection must first be detected.

## State paths and persistence

Relay uses these locations:

- `/apps`: authoritative app configuration and source.
- `/var/lib/relay`: persistent local secrets and Git configuration/checkout.
- `/run/relay`: temporary runtime files; not persistent state.
- PostgreSQL (`DATABASE_URI`): app status, node statistics, and pending
  scheduled occurrences.

PostgreSQL is required at worker startup, but `/apps` remains the source of truth
for matching, builds, and reconciliation. Replacing the database removes its
state view, statistics, and unpublished scheduled occurrences; it does not
remove `/apps` or local secret files. Post-start state-view write failures do
not stop event processing.

When multiple Relay processes share a Docker daemon, they must use the same
PostgreSQL database. Separate state databases on one daemon are unsupported.

### Managed runtime images

Managed runtimes use their configured base image by default. Operators can pin
that configured image to a registry digest with `relay runtime update`; use
`relay runtime check` to compare a selection with the current registry image.
Updates resolve the configured tag and require a multi-platform image index.
They do not pull or build images, restart the worker, or deploy apps. Running
workers pick up a changed selection during reconciliation and reprepare only the
apps using that runtime; a worker that is not running reads the selection at
startup.

`check` and `update` need Docker Engine access and registry credentials. See
[CLI](cli.md#relay-runtime) for command behavior and credential setup.

## Health and statistics

`relay health` reports the running worker's readiness and live Redis, Docker,
and configured-network health. It requires a running worker. PostgreSQL scheduler
degradation, tracing, app-level status, and service convergence do not by
themselves make the worker unready. There is no HTTP health endpoint.

`relay stats` reads persisted counters from PostgreSQL and works without a
running worker. Bare `relay stats` shows the current node's snapshot;
`--node <id>` selects one explicit node and `--all` aggregates every node.
See the [CLI guide](cli.md#relay-stats) for selector details.
The snapshot may lag live metrics by about five seconds. Backlog gauges show
the Redis consumer group's pending entries and oldest pending age.

`relay stats reset` resets the current node's cumulative totals;
`stats reset --all` resets every node's. Neither form resets backlog gauges
or Prometheus counters.

## Observability

### Metrics

Set `METRICS_ADDR` to expose Prometheus metrics at `/metrics`. Useful metrics
include:

- `relay_events_received_total`, `relay_events_matched_total`, and
  `relay_events_unmatched_total` for external event classification.
- `relay_handler_success_total`, `relay_handler_failure_total`,
  `relay_function_retries_total`, and `relay_dlq_entries_total` for handler and
  DLQ activity. Stream reclaims and handler retries are different counts.
- `relay_pending_entries`, `relay_pending_oldest_age_seconds`,
  `relay_buffered_events`, and `relay_in_flight_invocations` for workload and
  backlog.
- `relay_runtime_container_acquires_total{app,outcome="warm"|"cold"}`,
  `relay_runtime_container_discards_total{app,reason}`, and
  `relay_runtime_container_acquire_duration_seconds{app}` for pooled-container
  reuse, disposal, and successful acquire latency. The histogram includes
  capacity wait time; failed acquires are not observed. Discard reasons include
  `warm_eviction`, `idle_timeout`, `image_changed`, `resources_changed`,
  `shutdown`, `app_removed`, `concurrency_shrink`, `timeout`, `process_exit`,
  and `protocol_error`.
- `relay_runtime_containers{app,state="idle"|"busy"|"starting"}` and
  `relay_runtime_pool_capacity{app}` for per-app pool state and effective
  concurrency. `relay_runtime_warm_capacity`,
  `relay_runtime_warm_containers`, and `relay_runtime_warm_waits_total` are
  worker-global warm-pool metrics. Warm-container usage includes counted starts
  and permits, so it is not always an exact physical-container count.
- `relay_runtime_container_waits_total{app}` for per-app container waits and
  `relay_concurrency_waits_total` for blocked per-app or worker-global
  invocation-slot acquisitions.
- `relay_consumer_group_recoveries_total` for lost-group recovery attempts,
  labeled `created`, `existing`, or `failed`. A `created`/`existing` result means
  the stream backlog was replayed.
- `relay_schedule_occurrences_published_total`,
  `relay_schedule_occurrences_duplicate_total`, and
  `relay_schedule_pending_expired_total` for schedule publication.
- `relay_app_status` and `relay_service_reconciles_total` for app and service
  health.

Schedule occurrences bypass event classification, but share execution, retry,
recovery, and DLQ handling with events. Metric labels use bounded app/handler
and outcome values; message IDs and raw errors are not labels.

The metrics endpoint is worker-local. Do not sum worker gauges to infer a
single worker's capacity or treat them as cluster backlog. Redis exposes
`relay_pending_entries` and `relay_pending_oldest_age_seconds`; NATS currently
has no matching pending/backlog gauge. `relay_buffered_events` is Redis
consumer-local buffer occupancy; Relay does not currently export the same gauge
for NATS. `relay_retries_total` counts Redis message reclaims, while
`relay_function_retries_total{app}` counts handler retries.

Example PromQL (replace `job`/`instance` selectors with your scrape labels):

```promql
# Warm reuse fraction over five minutes, across the selected workers.
sum(increase(relay_runtime_container_acquires_total{outcome="warm"}[5m]))
/
clamp_min(sum(increase(relay_runtime_container_acquires_total[5m])), 1e-9)

# Cold acquire rate per second.
sum by (app) (rate(relay_runtime_container_acquires_total{outcome="cold"}[5m]))

# Worker-global capacity evictions per second.
sum by (app) (rate(relay_runtime_container_discards_total{reason="warm_eviction"}[5m]))

# Warm-pool utilization, kept separate for each scraped worker.
max by (job, instance) (relay_runtime_warm_containers)
/
clamp_min(max by (job, instance) (relay_runtime_warm_capacity), 1)

# Per-app busy pool fraction of its effective concurrency.
relay_runtime_containers{state="busy"}
/ on (job, instance, app) clamp_min(relay_runtime_pool_capacity, 1)
```

`rate` and `increase` account for counter resets. Worker-global gauges have no
Relay node label; use scrape-target labels to keep workers separate. The
per-app busy fraction describes pool occupancy, not total invocation
saturation: Relay does not expose a matching per-worker global invocation
capacity gauge. Compare `relay_in_flight_invocations` with configured
`MAX_CONCURRENT_INVOCATIONS` in the worker's deployment configuration.

### Dispatch and container capacity troubleshooting

1. Compare warm and cold acquisition rates with `warm_eviction` and other
   discard reasons over the same window. High occupancy alone does not establish
   efficient reuse; a full pool can still churn during repeated fan-out.
   Reuse is preferred when a compatible idle container exists, and idle capacity
   is taken from surplus replicas or inactive apps before an active app's last
   useful replica.
2. Check per-app busy/starting gauges, effective pool capacity, and invocation
   slot waits. `relay_concurrency_waits_total` includes both per-app and
   worker-global slot waits; `relay_runtime_warm_waits_total` counts admissions
   that waited for warm capacity or coverage. These waits happen before a
   handler attempt is claimed, so waiting messages stay pending without
   spending retries.
3. Compare the frequently active application working set with
   `MAX_WARM_CONTAINERS`. Repeated cross-app fan-out, or more concurrently
   active apps than the budget can hold, can churn when that budget cannot
   retain the active set. Some evictions and cold starts are expected for an
   undersized working set; size the budget from active app diversity,
   concurrency, observed usage, and host memory rather than expecting a fixed
   per-app count or zero evictions.
4. Check host and container memory, CPU pressure, builds, and other host
   services. Configured per-container memory limits are not observed usage.
5. If resources permit, adjust the warm budget, then reassess cold acquisitions,
   evictions, completion latency, throughput, and host pressure. The change is
   worker configuration and requires a restart.
6. If resources do not permit more retained containers, consider reducing app
   concurrency or delivery admission only when that trade-off fits the
   workload; either can reduce useful parallelism.
7. If Redis pending age or depth rises while local buffering is low, check
   consumer readiness and broker connectivity. For NATS backlog, use JetStream
   consumer/server monitoring because Relay has no equivalent backlog gauge.

### Tracing

Tracing is opt-in through OTLP environment variables. Relay propagates W3C
TraceContext and Baggage through stream messages and handler invocations. A
tracing setup error is non-fatal; Relay continues without tracing. See
[Configuration](configuration.md#environment-owned-by-other-libraries).

Managed Python and Node.js invocation images install the OpenTelemetry SDK and
OTLP trace exporters and can run a provider for each warm container. Node.js
`nodejs24.x` and `nodejs26.x` invocation images support OTLP `grpc` and
`http/protobuf` (the default); the trace-specific protocol and endpoint variables
take precedence over their generic counterparts. Relay-provided Node.js service
images for service-only apps include the OpenTelemetry API, but not the managed
SDK or exporters. In an app that also declares handlers, its shared image
includes the SDK for those invocations; the entrypoint service still does not
initialize Relay's managed provider. Python service-only images likewise
install only the API and do not initialize a managed provider.

Managed providers are best-effort. `OTEL_SDK_DISABLED=true` or the absence of a
configured OTLP endpoint means no managed provider/exporter is created; Relay
does not guess a localhost collector. Relay inherits only the standard,
non-secret worker variables: SDK disable, generic and trace-specific OTLP
endpoint, protocol, timeout, compression, and insecure flags, the trace sampler
and its argument, and batch span processor settings. The managed provider
refuses an effective endpoint that carries user information, a query string, or
a fragment. Worker endpoints with these components are omitted rather than
rewritten; use `OTEL_EXPORTER_OTLP_HEADERS` for authentication. For gRPC, the
endpoint scheme selects the default transport security (`http://` is plaintext,
`https://` is TLS), so a plaintext collector with an `http://` endpoint needs no
extra setting. A bare authority-form endpoint such as `collector:4317` needs
`OTEL_EXPORTER_OTLP_INSECURE=true` (or the trace-specific form) for plaintext.
Relay's own service name and resource attributes are never inherited. The
managed service name defaults to the app name; an app's explicit
`OTEL_SERVICE_NAME` (or a non-empty `service.name` in its
`OTEL_RESOURCE_ATTRIBUTES`) takes precedence, and an empty app
`OTEL_SERVICE_NAME` falls back to the app name when no resource attribute names
the service. The managed Node.js provider is trace-only: Relay does not enable
metrics, logs, or automatic instrumentation.

Application `OTEL_*` values and secrets are applied for the invocation and
override inherited worker values. The trace-specific endpoint and protocol
variables take precedence over generic ones; an app's generic value also
overrides an inherited worker trace-specific value. Relay never writes exporter
headers, certificates, client keys, or other authentication values into Docker
`Config.Env` or any container-creation configuration. An application that
supplies them through its own environment or secrets still exposes them to its
invocation process on the per-invocation environment frame; Relay does not log
or persist those values, and only hashes them privately to decide when a
process must be replaced. This includes app-only provider inputs
such as Python's `OTEL_PYTHON_TRACER_PROVIDER` and `OTEL_CONFIG_FILE`: Relay
neither interprets nor injects them, but a changed value replaces the warm
process. For an invocation container, an application can set
`RELAY_OTEL_PROVIDER=application` in its own environment to keep provider
creation and shutdown under application control (for example, for a custom SDK
provider). Unset, empty, or `managed` selects Relay-managed behavior. Any other
non-empty value is invalid: Relay emits a fixed diagnostic (without echoing the
value) and skips provider creation rather than silently falling back to
Relay-managed behavior or overwriting an application provider.
Relay also leaves alone a provider registered by the application before managed
setup. With application ownership, Relay does not shut down the app's provider.
Before importing a Node.js handler, Relay installs an AsyncLocalStorage context
manager if none is registered—even with `RELAY_OTEL_PROVIDER=application`—so
lazy imports receive incoming context; a later app SDK context-manager
registration cannot replace it, while the application-owned provider remains
under application control.
Changes to app-supplied OTEL settings or secret values replace the warm process
so its process-lifetime provider starts with the new configuration.

The provider is process-lifetime: Relay can detect provider inputs supplied
through the application environment, but not a provider registered later in
application code or configuration changed through a source Relay cannot observe;
those changes take effect only in a new container. At shutdown Relay sends an
idle, capable execution bootstrap an authenticated notice carrying the actual
remaining grace, then closes the execution channel and waits before
force-killing the container. The window is the configured
`RUNTIME_SHUTDOWN_GRACE_PERIOD` capped by the remaining manager shutdown
context minus the termination allowance; it is never half of that context.
Python and Node use one monotonic local deadline for shutdown work: Python
closes application container-dependency resources first, then flushes its
provider, and the flush gets only the time cleanup did not use; Node flushes
its provider within the same deadline. Older images that do not advertise the
extension only observe channel close and use their local fallback, so a
configured grace shorter than that fallback can truncate their cleanup. A
shorter window or a timed-out export may abandon an unfinished flush, and a
busy container (an invocation still in flight) keeps the immediate teardown, so
it is not flushed. See
[Runtime shutdown grace](configuration.md#runtime-shutdown-grace).

Execution containers join Relay's internal control network plus any configured
`NETWORKS`; the bundled Compose collector network is not attached automatically.
To export app traces, give Relay and the execution containers a least-privilege
network that can reach the collector (for example a dedicated telemetry network
added through `NETWORKS`) and set the OTLP endpoint to an address reachable from
inside an execution container. A loopback endpoint such as `127.0.0.1` is not
reachable from a separate container.

#### Python zuvloop slow callbacks

With `PYTHON_ZUVLOOP=true`, eligible Python event and schedule handlers run on
zuvloop. zuvloop emits `zuvloop.slow_callback` spans and loop metrics through
OpenTelemetry, but only while a real tracing or meter provider is installed.
Relay's managed provider is installed on the first invocation when an OTLP
endpoint is configured; with no endpoint, or with `OTEL_SDK_DISABLED=true`,
zuvloop has no provider and emits no slow-callback spans. If the app owns the
provider (`RELAY_OTEL_PROVIDER=application` or a provider registered earlier),
the same provider requirement applies. See
[Configuration](configuration.md#python-event-loop-and-slow-callbacks) for the
two instrumentation settings and their precedence.

The spans are best-effort diagnostics, not an invocation record. They carry
wall duration, a callback representation, the loop thread ID, an awaiting call
graph captured after the callback returns, and optional `cpu_time`; Relay does
not attach invocation identity, so they do not reliably join the invocation's
trace. The call graph's last await is the next suspension point, not proof of
the slow work. Callback strings can contain application data. Monitoring adds
per-callback clock reads (and, with CPU time enabled, a thread CPU-clock read)
while a provider is installed; keep the threshold useful rather than very
small.

Settings are applied per invocation on the warm process and reverted to the
worker baseline afterward, so duration and CPU settings follow only the
invocation that supplied them. zuvloop samples the
CPU-time flag when a callback starts, so a value applied during one invocation
governs later callbacks; the callback already in progress keeps the value it
started with. Monitoring itself is armed once a provider exists and is
re-checked every 10 seconds by default, so with a managed provider installed
after loop startup there can be a short delay before the first slow-callback
signal. Relay does not force a re-arm. A changed app environment does not by
itself replace the warm process unless it also changes a managed-provider
input.

### Logging

`LOG_LEVEL` controls Relay worker logs, not handler logs or output. Handler
stdout and stderr are available through native Docker container logs. Python
standard `logging` records are written to stderr as timestamp, level,
`[logger]`, and message. Python keeps its default `WARNING` threshold unless
the application configures logging. The bootstrap installs a default handler
before loading app handlers, so a later bare `logging.basicConfig()` will not
replace it; apps should explicitly configure or add handlers, or use
`dictConfig`, to customize logging. Node `console` records are not filtered:
`console.log`/`info` use a UTC ISO timestamp and `INFO` prefix on stdout;
`console.debug` uses `DEBUG` on stdout; `console.warn` and `console.error` use
`WARN` and `ERROR` prefixes on stderr.
Runtime bootstraps write `INIT_START` once per process and `START`/`END` lines
with the invocation request ID. Completed successful and handled-failure
invocations also emit a `REPORT` line after `END`, with duration in milliseconds
and available memory values. Memory values are cgroup/container-wide;
`Container Memory Peak` covers the container's lifetime since creation and may
include warm-reuse history. Unavailable memory fields are omitted. Interrupted
invocations produce neither `END` nor `REPORT`. These lifecycle lines and direct
writes to stdout or stderr remain plain output: lifecycle records are single
lines without runtime console/logging prefixes, and direct writes remain
unformatted. Lifecycle lines do not alter or enrich handler output. Treat handler
output as application data and avoid printing secrets.

Example: `REPORT RequestId: abc Duration: 12.34 ms Memory Used: 45 MiB Container Memory Peak: 78 MiB`

## Secrets

The default `local` provider reads files under `/var/lib/relay/secrets` and
accepts flat names only. The optional Infisical provider uses Universal Auth
with a Machine Identity and resolves the same provider-neutral secret references
used by app templates, including hierarchical references whose leading segments
select folders under `INFISICAL_SECRET_PATH`. See
[Installation](installation.md#infisical-provider) for setup and
[Configuration](configuration.md) for its environment variables.

Relay validates Infisical configuration at startup but does not contact
Infisical until a secret is needed. Each worker has its own provider instance,
access token, and five-minute cache. A value is refreshed after its cache entry
expires; an expired value is never served as a fallback. Rotation is therefore
visible on a subsequent resolution after cache expiry, not immediately. If
Infisical is unavailable or rejects the request, secret resolution fails closed:
functions do not run without the value, and service reconciliation preserves a
healthy existing container when replacement cannot resolve its environment.
Workers may observe a rotation at different times within that cache window.

Use one shared Machine Identity for the Relay workers, with read-only access
limited to the required Infisical project, environment, base path, and every
folder a template references. Do not grant write or broader project access.
Supply its credentials only to Relay; Relay does not put them in app
environments, images, state, or logs. Resolved values are not stored in
PostgreSQL, images, or Relay logs, and `relay app inspect` shows references
only. See [Apps](apps.md#environment-and-secrets) for workload-specific
exposure, including service environment variables.

`relay secret ls` lists names from the single active provider: local files by
default, or the configured Infisical scope (not recursive) when configured. It
does not display secret values. `relay secret set` and `relay secret rm` operate
only on flat local files and fail when Infisical is active; manage Infisical
secrets in Infisical. Relay uses one provider at a time and does not fall back
between local files and Infisical.
Anyone with Docker daemon access can inspect container environments and mounted
data. Treat Docker access as access to Relay's secrets.

## Git-managed apps

Configure an SSH repository as the app source:

```sh
relay git keygen
relay git set git@github.com:acme/repo.git --ref main --path apps
relay git sync
```

Add the public key from `git keygen` to the repository as a read-only deploy key.
`git set` saves the SSH repository and optional ref, app path, and webhook secret;
it does not deploy apps. Run `git sync` to deploy the latest revision from the
configured ref to `/apps`. It removes apps no longer present in the selected
source, so review the repository and path before syncing. Each app's source is
scoped to its own directory: a `.gitignore` above the app (for example at the
repository root) does not exclude the app or any of its files. See
[Apps](apps.md) for source-selection details.
Changing or removing the Git source on a running worker requires restarting it.

Relay verifies SSH host keys using its managed `known_hosts` file and does not
silently replace a changed host key.

Git updates are manual unless you configure a GitHub push webhook. Configure a
webhook secret with `--webhook-secret NAME` and expose the webhook listener using
`GIT_WEBHOOK_ADDR`; the production Compose file does not configure or expose that
endpoint. A webhook requests deployment of the revision in the push.

When a Git source is configured, nodes using the same repository, ref, and path
receive the deployed revision. Give each node access to the repository with its
own read-only deploy key. Nodes can fall behind while offline or while fetching
or activating an update. A failed update leaves the previous working apps active;
Relay retries, and the node catches up when it is available and the problem is
resolved.

At startup Relay verifies that `/apps` matches the last successfully
materialized revision. If an authorized app is missing or its content or
template identity no longer matches, the node refuses to consume events rather
than expose an incomplete registry. Otherwise, an event for that app could
appear unmatched and be acknowledged before its handler is restored. Relay exits
on this authorization inconsistency; it does not confuse it with an image-build
failure. After authorization succeeds, a build failure keeps the app registered
as unavailable, so matching events remain pending rather than being acknowledged.

Resolve the reported source or materialization problem. Then restart the node or
let its supervisor restart it; the next startup attempts to materialize the
published revision and verifies the resulting app set again. The production
Compose service uses `restart: unless-stopped`; configure an equivalent restart
policy with other supervisors. If app source content changes after verification
but before preparation completes, Relay rejects the changed generation and keeps
the app registered as unavailable; matching events remain pending while Relay
reconciles the authorized revision. A node with no previously deployed revision
also waits for its first successful deploy instead of starting with no apps.

Check the desired revision and node/app progress with:

```sh
relay git sync
relay deploy status
```

`relay deploy status` shows the desired generation and commit, whether it is
pinned, and each node's desired and current revision plus app status. A node
that is behind continues serving its previous apps; check its status and error
while it retries.

To pause updates, pin the current revision:

```sh
relay deploy pin
```

While pinned, `git sync` and webhook updates are blocked. To deploy a particular
commit from the configured repository, use `rollback`; this also pins the
selected revision:

```sh
relay deploy rollback 0123456789abcdef0123456789abcdef01234567
relay deploy unpin
```

`unpin` allows a future sync or webhook update; it does not immediately change
the current revision. Without a configured Git source, apps run from local
`/apps`. With Git configured, local `/apps` edits are not deployed and Relay
restores the selected Git revision.

## Redis recovery and reliability

Messages that are not acknowledged remain pending in the Redis consumer group
and are eligible for reclaim. Reclaim is a recovery mechanism, not the handler
retry timer. Transport or state errors leave unresolved work pending rather than
acknowledging it.

If Relay observes that its consumer group or the stream is missing, it recreates
the group at ID 0 and replays the entries still present in the stream. This is
deliberate at-least-once recovery, not a silent reset: the previous pending list
is gone, so already-read messages can run again, and entries whose bodies were
already trimmed cannot be recovered. Relay logs the recovery, reports not ready
while it is outstanding, and resumes normal readiness only after a successful
read. A group that another node already recreated is reused (Redis reports it as
existing); Relay never recreates a group for an ordinary Redis outage and does
not take a cluster-wide lock.

Relay writes required PostgreSQL DLQ rows before acknowledging a source message.
It marks those rows settled only when Redis proves the exact source delivery is
settled: the message left the group's pending list because the group had already
passed it. Rows are preserved while the source is still pending, not yet read by
a recreated group, or unknown. Redis and PostgreSQL cannot be updated atomically,
so a group recreation immediately after a settled observation can replay the
source; that replay is at least once and re-inserts the same idempotent row. See
[Events](events.md#execution-retries-and-delivery) and
[Schedules](schedules.md#recovery-and-availability) for workload-specific
behavior.

When a DLQ source body is gone, settlement requires an ACK receipt retained
with invocation state for `REDIS_INVOCATION_RETENTION` (48h by default). If that
receipt expires before reconciliation, the delivery remains unknown and its DLQ
row stays unsettled indefinitely; `DLQ_RETENTION` cannot remove unsettled rows.
Choose invocation retention long enough to cover expected reconciliation
outages.

Source-stream retention (`REDIS_STREAM_RETENTION`) trims only entries every
consumer group has acknowledged. Relay checks that its own group still exists
and issues the trim in one atomic step; while the group is absent it skips trims
and keeps checking instead of trimming unprotected or recreating the group.

Before an event is acknowledged, Relay revalidates complete invocation-state
coverage atomically with the ACK. Terminal exhausted invocations whose app or
handler is no longer matched are recovered and dead-lettered first. State that
still has an unresolved running or retry marker (including an expired one) or
corrupt or noncanonical markers is refused fail-closed: the delivery stays
pending and no handler is re-executed during recovery. Unresolved nonterminal
markers are not automatically dead-lettered or cleared in this release; they
require a later resolution or operator handling.

## Upgrades, drains, and rollbacks

Drain pending work before any disruptive maintenance: stop accepting new
events, let in-flight handlers and dead-letter writes finish, and confirm the
source has no remaining pending deliveries whose state you intend to change.
Stopping a worker leaves unacknowledged deliveries pending so another worker or
a later start can reclaim them; it does not convert or delete invocation state.

Upgrades and rollbacks do not rewrite invocation state. Completed and exhausted
markers and PostgreSQL dead letters remain as written; pending deliveries left
by unresolved or malformed state remain pending and require diagnosis. Do not
delete unsettled DLQ rows during a drain, upgrade, or rollback, because they
still protect source deliveries that may be replayed. For NATS resource
replacement, follow the quiescence steps in
[Development](development.md#replacing-nats-resources).

## NATS recovery and limitations

With `BROKER=nats`, deliveries Relay has not acknowledged stay pending on the
durable consumer and are redelivered by the server after the ACK window;
everything else follows the common delivery semantics and the DLQ controls
below, which this section does not change.

Verified: restarting a single JetStream server over its persistent file storage
preserves the Relay-created stream, durable consumer, and invocation-state
bucket with their identity, keeps a pending unacknowledged delivery and its
durable invocation state, and lets a running backend's connection recover on
its own. This is proven by the opt-in restart suite, which provisions and
restarts its own disposable server (see
[Development](development.md#nats-service)). A separate real-worker E2E test
gracefully restarts a test-owned JetStream server over file storage while a
handler is running. It verifies that the worker remains running, loses and
regains readiness, preserves the protected invocation claim and pending
delivery, settles the work after reconnection, and processes a later event.
Clustered operation is likewise proven by opt-in suites that provision
their own disposable three-server, file-backed cluster. The backend
integration suite proves that Relay-created resources keep the
server-assigned single-replica default, that externally provisioned
three-replica resources are bound create-only, and that a pending
delivery's claim fencing, durable settlement authorization, and
confirmed settlement survive stream-leader loss with quorum intact,
while quorum loss blocks confirmation until recovery resumes the same
delivery identity. The real-worker E2E suite proves that a running
worker's in-flight claim, pending delivery, and settlement survive
stream-leader loss, and that the worker reports not-ready without
quorum and processes new work after quorum is repaired. Broader network
partitions and abrupt NATS server termination remain unverified; Relay
does not manage or orchestrate NATS cluster failover.

Initial startup is create-only under the documented provisioning rules: a
missing stream or durable consumer is created with safe defaults, and a
consumer missing beside an existing stream is provisioned the same way. The
stream and its bucket are paired more strictly: a missing invocation-state
bucket beside an existing stream fails closed instead of being created, and so
does a missing stream beside a surviving bucket.

A running, bound backend never adopts a generation it has not bound: stream
or invocation-state bucket loss or replacement and consumer replacement all
fail closed with an error instead of being recreated or rebound. A deleted
durable consumer differs only in side effect: the next bind attempt
provisionally creates a fresh, empty consumer under the same name, but the
currently bound process refuses that new generation — only a worker restart
can acquire it, and it starts a fresh, empty generation rather than recovered
state. Relay never migrates durable state across generations: records written
under the old generation stay with it and are never read as the new
generation's. Investigate a suspected administrative deletion before
restarting the worker, and do not rely on startup provisioning or a recreated
consumer to restore prior-generation state.

A durable consumer created by Relay carries a durable identity, so it keeps its
generation across such a restart. A pre-existing tokenless consumer — one
created outside Relay or before that identity existed — keeps its
server-reported creation timestamp as its identity instead. nats-server can
rewrite that timestamp while persisting the consumer across a restart, so
tokenless consumers remain vulnerable to that timestamp drift until they are
recreated; Relay never modifies an existing consumer to add the identity. To
avoid this limitation, an operator can pre-provision a compatible consumer with
`relay.consumer_generation` metadata set to a positive base-10 integer before
Relay first binds it. Relay accepts that metadata as the generation identity but
does not validate or update it beyond requiring a positive integer. Keep the
value unchanged for the lifetime of that consumer generation, including server
restarts, and choose a different value when recreating the consumer; otherwise
Relay cannot distinguish the replacement from the prior generation. Relay
generates a random positive value when it creates a consumer itself.

## DLQ controls

The DLQ is a durable PostgreSQL table. `relay dlq inspect` shows the original
message value; replay uses the separately stored logical handler payload.
Malformed and oversized messages are not replayable. Only settled entries may
be removed or expired. Replay requires a running worker and is at least once, so
handlers should be idempotent. See [CLI](cli.md#relay-dlq).

## Reliability model and limitations

- Event and schedule delivery is at least once, not exactly once. A handler can
  run again after a crash, an ambiguous completion, or a lost consumer group.
- A lost stream/group is recreated at ID 0 and replayed from the entries still
  present. Pending state from the lost group is unrecoverable, and entries whose
  bodies were trimmed cannot be replayed.
- Source-stream retention requires Redis 8.2+ and the Relay consumer group to
  exist; Relay skips trims while the group is absent rather than trimming
  without protection.
- Event retry count is configured per rule; backoff and reclaim timing are not
  configurable. See [Events](events.md#execution-retries-and-delivery).
- Event settlement recovers terminal exhausted obligations for removed apps and
  handlers and dead-letters them before the ACK. It also retires completed
  invocations and elapsed unprotected running/retry markers no longer matched by
  the current configuration, but only from an attested matching view at the same
  or a newer deployment generation than the marker's admitting generation: a
  stale node from an older deployment generation never retires a newer
  generation's obligation. Still-protected claims, running/retry markers for
  currently matched invocations, malformed state, or invalid invocation generation
  markers, and incomplete or unattested matching views keep the delivery pending;
  coordinated deployments additionally require the snapshot generation to remain
  the shared desired generation through the broker settlement commit, so a later
  publication leaves the delivery pending. Recovery never re-executes handlers. In coordinated deployments, nonterminal
  markers without a provable admitting generation stay pending until their
  matching handler is restored and can resolve them.
- Schedule publication is deduplicated cluster-wide. Handler execution remains
  at least once, and publication recovery is bounded. See
  [Schedules](schedules.md#recovery-and-availability).
- Resource limits apply per container. Increasing concurrency or service
  replicas increases aggregate resource use.
- Ephemeral storage is backed by Docker-managed anonymous volumes on the host's
  Docker storage. Relay enforces no per-container disk quota and provides no
  disk-pressure protection; provision host capacity for all concurrently running
  containers and services. See
  [Services](services.md#storage-lifetime-and-isolation).
- Relay reclaims anonymous volumes through Docker container removal. If the
  Docker daemon leaves an anonymous volume after a create fails before returning
  a container ID, Relay cannot correlate or remove that unattached volume; Relay
  does not globally prune volumes, so operator cleanup may be needed.
- Workload network policy is not implemented. Relay verifies configured Docker
  networks but does not create or remove them.
