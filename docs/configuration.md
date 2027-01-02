# Configuration

Relay reads its settings from environment variables. Required variables and
invalid startup settings cause `relay start` to fail. See
[Installation](installation.md) for deployment setup.

## Required

| Variable       | Purpose                                                                                                                              |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `BROKER`       | Event broker selection (`redis` or `nats`). Required; there is no default or fallback. Case-insensitive.                             |
| `DATABASE_URI` | PostgreSQL state database. Required at worker startup regardless of `BROKER`.                                                        |
| `NODE_ID`      | Stable node identity, unique among concurrent workers and reused across restarts. Up to 128 ASCII letters, digits, `.`, `_`, or `-`. |

The Redis consumer name uses `NODE_ID`; there is no generated or hostname
fallback. See [Operations](operations.md#node-identity-loss).

## Broker

Relay operates two event brokers: Redis Streams and NATS JetStream. `BROKER` is
required and selects the backend; a missing or empty value fails startup before
any backend-specific setting is read. `BROKER=redis` uses Redis Streams and
`BROKER=nats` validates its `NATS_*` settings without reading Redis settings;
the worker creates missing application resources during supported initial
provisioning. Any other value is invalid. There is no default or fallback
backend.

| Variable | Default | Purpose and accepted values                                                                                               |
| -------- | ------- | ------------------------------------------------------------------------------------------------------------------------- |
| `BROKER` | —       | Required event broker. `redis` and `nats` are operational; missing, empty, or other values are invalid. Case-insensitive. |

With `BROKER=redis`, these settings are required:

| Variable       | Purpose                                                                                              |
| -------------- | ---------------------------------------------------------------------------------------------------- |
| `REDIS_URI`    | Redis address (`host:port`, `redis://…`, or `rediss://…`).                                           |
| `REDIS_STREAM` | Stream Relay consumes.                                                                               |
| `REDIS_GROUP`  | Consumer group. A new group starts at the beginning of the stream, so it can read existing messages. |

With `BROKER=nats`, these settings are all required and have no defaults:

| Variable         | Purpose                                                                                                                   |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `NATS_URI`       | NATS server endpoint, including credentials when required.                                                                |
| `NATS_STREAM`    | JetStream stream name.                                                                                                    |
| `NATS_SUBJECT`   | Concrete event publication and consumer-filter subject.                                                                   |
| `NATS_CONSUMER`  | Shared durable pull-consumer identity.                                                                                    |
| `NATS_KV_BUCKET` | JetStream key-value bucket for durable invocation state. An existing bucket must meet Relay's compatibility requirements. |

A NATS worker therefore also requires `DATABASE_URI` and `NODE_ID`. Relay
creates missing stream and durable consumer resources using the configured
names. It creates a missing key-value bucket only when the same startup freshly
creates the source stream. If the stream already exists but the bucket is
missing, startup fails closed because the missing state could reflect data loss;
the reverse, a surviving bucket beside a missing stream, also fails closed.
Existing resources are only bound: Relay never updates or reconfigures them, and
startup fails closed if they are incompatible.

Existing streams must cover `NATS_SUBJECT`, use WorkQueue or Limits
retention, use file storage, use `DiscardNew`, disallow age and per-message TTL
expiration and roll-up headers, and provide a duplicate window at least as
large as Relay's 14-day schedule publication guarantee. Finite message and byte
limits are accepted; with `DiscardNew`, capacity rejects new publications rather
than evicting recoverable messages. A finite per-subject limit additionally
requires `DiscardNewPerSubject`; without it the server evicts the oldest message
for that subject even under `DiscardNew`. WorkQueue is preferred because it
removes a message on acknowledgment. With Limits retention, acknowledged
messages stay in the stream until it is purged or expanded, so finite capacity
eventually rejects new publications and a recreated consumer replays retained
messages. Interest retention is rejected because a message can be removed
whenever no durable consumer is interested, including before or between
consumer bindings. Age expiration, per-message TTLs, roll-up headers, or a
discard policy that evicts stored messages are rejected because they could
remove unresolved work and let settlement recovery advance past a delivery
without its acknowledgment. Existing durable consumers must use
explicit ACKs, unlimited delivery, the exact `NATS_SUBJECT` filter, and
deliver-all policy; there is no minimum `MaxAckPending` or `AckWait`. Relay
discovers and logs effective resource settings at startup and never changes
existing resources. New resources use file storage to survive server restarts,
WorkQueue retention so acknowledged messages are removed, `DiscardNew` to avoid
evicting pending work, unlimited capacity and age, and a 14-day duplicate
window. The longer window preserves Relay's schedule publication guarantee
instead of JetStream's short native default. Consumers use explicit ACKs,
unlimited delivery, and deliver-all.

An existing key-value bucket must use file storage, have no TTL, and have
unlimited bucket/backing-stream message and byte limits. Its configured name
must match, and per-key history must be positive and match the backing stream's
per-subject message limit. A bucket Relay creates inherits the source stream's
replica count. Relay does not modify existing buckets. Settled invocation
records whose confirmed settlement is older than 48 hours are deleted;
pending invocation state never expires. See
[development](development.md#nats-service) for cleanup and bucket lifecycle.

If the stream exists but the state bucket is missing, Relay cannot determine
whether durable invocation state was lost, so it fails closed rather than
creating a fresh bucket. A bucket still being created by a peer for a stream
that was created moments ago is awaited for a bounded grace first. Conversely,
if the stream is missing but the bucket exists, the source stream may have been
lost while durable state survived, so Relay fails closed instead of creating a
stream beside that state. Fresh automatic setup is therefore allowed only when
both the stream and bucket are missing. Relay cannot prove in that case that no
previous state was lost; treat a missing stream or bucket as a possible
state-loss incident and investigate before allowing processing to resume.
See [development](development.md#nats-service) for local service targets.

Redis connection and retention settings (`REDIS_URI`, `REDIS_STREAM`,
`REDIS_GROUP`, `REDIS_STREAM_RETENTION`, and `REDIS_INVOCATION_RETENTION`) are
read, required, and validated only for the Redis backend. NATS settings are read
only for the NATS selection; its invocation-state cleanup uses the shared 48-hour
default and never reads Redis retention settings. `DATABASE_URI` and `NODE_ID`
are required independently of `BROKER` for every operational backend.

All Relay nodes in one deployment must use the same broker and compatible
broker namespace settings. With Redis, nodes must share the same stream and
consumer group. Relay does not validate broker configuration across nodes at
runtime; inconsistent settings can split event processing. Changing brokers or
namespaces does not migrate pending deliveries or persisted broker state, and
Relay provides no cross-broker failover.

## Optional

| Variable                                | Default                                                   | Purpose and accepted values                                                                     |
| --------------------------------------- | --------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `LOG_LEVEL`                             | `INFO`                                                    | `DEBUG`, `INFO`, `WARN`, or `ERROR`, case-insensitive; `WARNING` is not accepted.               |
| `MAX_CONCURRENT_INVOCATIONS`            | `8`                                                       | Positive integer; maximum concurrently executing invocations per worker.                        |
| `MAX_CONCURRENT_BUILDS`                 | `2`                                                       | Positive integer; concurrent image builds per worker.                                           |
| `MAX_WARM_CONTAINERS`                   | `8`                                                       | Positive integer; worker-wide cap on pooled execution containers.                               |
| `MAX_BUFFERED_EVENTS`                   | `16`                                                      | Positive integer; maximum messages held locally by one worker.                                  |
| `MAX_EVENT_BYTES`                       | `256KiB`                                                  | Raw Redis `value` size limit; accepts binary sizes up to `1MiB`.                                |
| `WARM_CONTAINER_IDLE_TIMEOUT`           | `5m`                                                      | Positive Go duration.                                                                           |
| `RUNTIME_SHUTDOWN_GRACE_PERIOD`         | `30s`                                                     | Positive Go duration of at least `1s`; idle execution-container cleanup window at shutdown.     |
| `HOT_RELOAD`                            | `false`                                                   | Boolean; mount live source for supported runtimes instead of baking it into the image.          |
| `PYTHON_ZUVLOOP`                        | `false`                                                   | Boolean; use `zuvloop` for Python event and schedule handlers.                                  |
| `PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION` | `0.1`                                                     | Finite positive seconds; zuvloop slow-callback threshold for eligible handlers.                 |
| `PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME` | `false`                                                   | Boolean; include thread CPU time on zuvloop slow-callback spans.                                |
| `METRICS_ADDR`                          | unset                                                     | Listen address for Prometheus metrics; empty disables metrics.                                  |
| `GIT_WEBHOOK_ADDR`                      | unset                                                     | Listen address for the optional GitHub webhook. Requires a configured webhook secret.           |
| `DISCOVERY_ADDR`                        | unset                                                     | Listen address for the read-only discovery API (Traefik HTTP provider). Empty disables it.      |
| `NETWORKS`                              | unset                                                     | Optional comma-separated existing, operator-managed Docker networks for app connectivity.       |
| `REDIS_STREAM_RETENTION`                | `24h`                                                     | Age window for trimming acknowledged stream entries; see below.                                 |
| `DLQ_RETENTION`                         | `168h`                                                    | Age window for settled PostgreSQL DLQ rows; see below.                                          |
| `REDIS_INVOCATION_RETENTION`            | `48h`                                                     | Retention for terminal invocation state after ACK.                                              |
| `STATS_RETENTION`                       | `168h`                                                    | Retention for stale node statistics.                                                            |
| `ROUTING_HOST_OVERRIDE`                 | unset                                                     | With `HOT_RELOAD`, replaces routed hosts' registrable domain; unset/blank keeps declared hosts. |
| `SERVICE_BIND_ADDR`                     | unset                                                     | Static host IP routed services publish their port on; unset keeps them internal-only.           |
| `SERVICE_ADVERTISE_ADDR`                | `SERVICE_BIND_ADDR` when unset, empty, or whitespace-only | Static IP advertised as the backend address; defaults to bind.                                  |
| `SECRETS_PROVIDER`                      | `local`                                                   | `local` or `infisical`; selects the worker-wide secret provider.                                |
| `INFISICAL_SITE_URL`                    | `https://app.infisical.com`                               | Infisical HTTPS origin; used only with `SECRETS_PROVIDER=infisical`.                            |
| `INFISICAL_PROJECT_ID`                  | Required with Infisical                                   | Infisical project; required only with `SECRETS_PROVIDER=infisical`.                             |
| `INFISICAL_ENVIRONMENT`                 | Required with Infisical                                   | Infisical environment; required only with `SECRETS_PROVIDER=infisical`.                         |
| `INFISICAL_SECRET_PATH`                 | `/`                                                       | Base folder for Infisical secret references; used only with Infisical and must begin with `/`.  |
| `INFISICAL_CLIENT_ID`                   | Required with Infisical                                   | Universal Auth Machine Identity client ID.                                                      |
| `INFISICAL_CLIENT_SECRET`               | Required with Infisical                                   | Universal Auth client secret.                                                                   |

Set `INFISICAL_SITE_URL` to the self-hosted HTTPS origin when applicable. Other
Infisical settings are ignored with the local provider. When Infisical is
selected, missing required values or an invalid HTTPS URL fail startup; Relay
never falls back to local files. `INFISICAL_SECRET_PATH` is the base folder for
template references; a hierarchical reference such as `services/api-token`
resolves under it.

With a configured Git source, Relay deploys apps from Git; otherwise, it uses
the local `/apps` directory. See [Git-managed apps](operations.md#git-managed-apps).

Invalid values for required and tuning settings fail startup. Invalid retention
values are logged and disable the corresponding retention behavior. Networks
listed in `NETWORKS` must already exist; Relay does not create or remove these
workload networks. `NETWORKS` is optional, and an empty value is valid.

Relay automatically manages the connectivity used to execute handlers; users
do not configure an internal execution network. `NETWORKS` is optional
additional connectivity for app containers, and every listed network must
already exist. Networks marked `relay.network.role=execution-control` are
reserved and rejected for `NETWORKS`. This marker does not prove ownership or
isolate containers. Most worker settings require a restart to change.
App-level concurrency and resources are documented in [Apps](apps.md).

Boolean settings accept `1`, `t`, `true`, `0`, `f`, or `false` (with
`strconv.ParseBool` case variants such as `TRUE` and `False`). Durations use Go
syntax such as `90s` or `1h30m`; retention settings do not accept a `d` suffix.
`PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION` is the exception: it is a bare numeric
number of seconds (for example `0.05`), not a Go duration string.

Read-only admin commands need only the settings required for that command. For
example, `relay dlq` needs `DATABASE_URI`, while `relay health` asks the running
worker and does not initialize Redis or Docker clients in the CLI process.

App templates may define their own environment variables and secret references,
including a `DATABASE_URL` key. Those are application configuration passed to
handlers; they are unrelated to Relay's own `DATABASE_URI` connection setting.

### Concurrency and backpressure

These limits have different scopes:

- `MAX_CONCURRENT_INVOCATIONS` limits executing work per worker. An app's
  `concurrency` is capped by this value; an app that does not set it defaults
  to `2`. Its effective per-worker cap is the lower of the app value and this
  worker limit.
- `MAX_BUFFERED_EVENTS` limits messages held locally after Redis delivers them;
  with NATS it limits the consumer batch held locally. It does not limit the
  Redis consumer group's pending-list backlog.
- `MAX_WARM_CONTAINERS` limits pooled execution containers across apps (details
  below).
- `MAX_CONCURRENT_BUILDS` limits image builds per worker and is independent of
  execution capacity.

When execution capacity is unavailable, messages remain pending and are retried
by recovery without spending a handler retry. Limits are per worker, so their
aggregate capacity increases with the number of workers. Service containers are
not included in the warm-container limit. See [Events](events.md#execution-retries-and-delivery)
for delivery behavior.

For example, ten apps each configured with concurrency `2` have a potential
20-container retained working set, even though a worker invocation limit of
`8` permits at most eight invocations to execute at once. A buffer of `16`
holds at most sixteen locally admitted deliveries. Retaining that full
20-container working set requires a warm budget of at least `20`; the default
is `8`. This is a planning example, not a minimum or automatic sizing rule.
Each limit has its own scope and may cause backpressure independently.

One workload-specific tuning example (not a set of defaults) is:

```dotenv
MAX_CONCURRENT_INVOCATIONS=8
MAX_BUFFERED_EVENTS=16
MAX_WARM_CONTAINERS=20
```

Validate these values against observed workload and available host memory; a
larger warm pool can increase concurrent memory use.

### Warm-container bound

`MAX_WARM_CONTAINERS` is a shared, worker-wide cap on pooled execution
containers, both idle and busy. It is not a per-app allocation and does not
require a fixed number of containers per app; Relay retains and starts
containers from this budget as workload demand and available capacity dictate.
Reuse is preferred: an invocation uses a compatible idle container for its app
and image when one is available.

When the budget is full and a new container is needed, Relay frees capacity
from an idle container, preferring a surplus replica or an idle container from
an app without active pending work over an app's last useful replica. Busy
containers are never stopped for capacity. An app that already has execution
capacity waits for its own container instead of taking another app's protected
capacity while that capacity can still serve it. If no usable capacity is
available within the admission wait, the invocation stays pending rather than
claiming a handler attempt, so capacity backpressure does not consume a retry
or create a dead-letter entry. Persistent service containers are outside this
limit. Changing the setting requires a worker restart.

Spare capacity can be used for extra replicas of an app, up to its configured
concurrency. When the budget is smaller than the number of apps with active
work, Relay continues rotating capacity among eligible apps so each progresses;
cold starts and capacity-driven evictions are expected in that undersized
working set. A larger budget reduces churn but does not guarantee zero
evictions under every workload.

Capacity accounting also includes in-flight container starts and reserved
capacity permits. Reserving an idle container transfers its existing counted
slot; it does not add another slot. A stale-generation throwaway may briefly
exist outside this regular warm-pool cap. `WARM_CONTAINER_IDLE_TIMEOUT` applies
to healthy idle pooled containers; it is separate from capacity-driven eviction.

The configured `resources.memory` value is a per-container hard limit (default
`128MiB`), not a measurement of actual use. Size host memory from observed
container use under representative load, then include Docker/runtime overhead,
build activity, the operating system, and operational headroom. Concurrency and
warm-pool settings affect how many containers can coexist; neither guarantees a
specific memory footprint or prevents host-level memory pressure. A rough
conceptual estimate is the sum of retained containers' observed usage plus
overhead and headroom.

### Runtime shutdown grace

`RUNTIME_SHUTDOWN_GRACE_PERIOD` is the best-effort cleanup window for an idle
execution container when the worker stops. Relay first stops admitting work and
waits for operations that use shared dependencies, then closes idle execution
channels and gives their bootstraps a chance to finish provider cleanup before
force-killing the container. The default is `30s`; values must be positive Go
durations of at least `1s`. Shorter or malformed values fail startup rather than
being silently clamped.

The configured value is an upper bound, not a promise. Relay always keeps its
own hard deadline: a nearly exhausted worker shutdown budget can shorten the
window, and busy containers are still torn down immediately. Capable Node and
Python bootstraps receive the actual remaining window over the authenticated
execution channel; older images only observe channel close and use their local
fallback. Persistent service containers use Docker's own stop behavior and are
unaffected by this setting. Lowering the value below the app's telemetry flush
needs may truncate an in-flight export. Changing it requires a worker restart.

Python container-scoped dependencies are finalized during this graceful
shutdown, before Relay shuts down its managed telemetry provider:

```python
async def get_client():
    client = create_client()

    try:
        yield client
    finally:
        await client.aclose()
```

Cleanup receives the time remaining in the effective shutdown window, not a
separate fixed allocation. It should still use reasonable application-level
timeouts. Cleanup is not guaranteed during immediate or forced termination;
applications must not rely on it as their only mechanism for durable writes.

### Hot reload

`HOT_RELOAD` controls how source reaches runtime-backed containers:

- `false` (default): source is baked into the app image. Source changes prepare
  a new image before replacing the active version.
- `true`: Python and Node mount the live app directory read-only. Source-only
  edits reuse existing images; managed services restart and pooled execution
  containers are replaced. Other runtimes continue using baked source.

The mount exposes the app directory to the handler container, so enable hot
reload only for source trees the app may read. Changing the setting requires a
worker restart. Recursive read-only binds require Docker API 1.44 or newer and
daemon/kernel/runtime support (Moby requires Linux kernel 5.12 or newer). Relay
asks Docker to fail container creation if it cannot enforce that mode.
`HOT_RELOAD` does not make the source tree private from the host or from the
privileged Relay control plane.

### Python event loop and slow callbacks

`PYTHON_ZUVLOOP` applies to Python event and schedule handlers only. When enabled,
Relay installs the pinned `zuvloop` package in eligible app images and uses it
for handler invocations. It does not affect services or Node apps. Changing the
setting requires a worker restart.

The two instrumentation settings are zuvloop-only. Relay injects and applies
them only in the managed zuvloop invocation bootstrap of an app image that
declares at least one event or schedule handler and was built with
`PYTHON_ZUVLOOP=true`. Services, service-only apps, and images built while
`PYTHON_ZUVLOOP` is disabled never receive them, and a standard asyncio loop
ignores them if the app sets the names itself.

- `PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION` is the slow-callback threshold in
  seconds. It must be a finite positive number; the default `0.1` is zuvloop's
  own default. Zero, negative, `NaN`, `Inf`, and non-numeric values are
  rejected at worker startup.
- `PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME` is a boolean (Relay's usual
  `1`/`0`/`true`/`false` forms). When true, slow-callback spans include the
  callback's thread CPU time in seconds as `cpu_time`, in addition to wall
  duration. The default is off to avoid a thread CPU-clock read on every
  monitored callback.

Both are worker-level baselines. An app may set the same names in its template
`env` to override either value for its invocations; Relay applies the
invocation's effective environment exactly, and removing the app override
restores the worker baseline. Values are applied on the warm process before
each handler import and reverted to the worker baseline when the invocation
ends, so idle or background callbacks do not keep an app override. They do not
require rebuilding an image or replacing a container. Invalid app-provided values fail that invocation (the handler does
not run) and do not affect later invocations. Because the worker-level values
are validated at startup regardless of whether `PYTHON_ZUVLOOP` is enabled, a
bad worker value stops `relay start`.

zuvloop emits slow-callback telemetry only once a real OpenTelemetry tracing or
meter provider is installed. Relay's managed provider is installed on the first
invocation when the app configures an OTLP endpoint; without one, or with
`OTEL_SDK_DISABLED=true`, there is no provider and no slow-callback spans.
`RELAY_OTEL_PROVIDER=application` leaves the provider to the app; the same
gating applies. See [Tracing](operations.md#tracing) for provider ownership and
export configuration.

zuvloop samples `slow_callback_cpu_time_enabled` when a callback starts, so a
value applied during one invocation governs later callbacks rather than the
callback already in progress. With a stable app setting it is effective on the
next invocation; toggling it on a single warm invocation may not affect the
current measurement. Slow-callback monitoring is armed once a provider exists,
with a periodic re-check every 10 seconds by default, so timing also depends on
when Relay's managed provider was installed. The wall-duration threshold is
read per callback. Relay applies both values every invocation but does not force
zuvloop to re-arm monitoring.

Slow-callback spans are standalone diagnostic spans. They carry the callback
duration, the callback representation, the loop thread ID, and an awaiting call
graph, and (with CPU time enabled) a `cpu_time`. The call graph is captured
after the callback returns, so its last await identifies the next suspension
point rather than necessarily the work that was slow. Relay does not add
invocation identity to these spans, so do not expect them to join the
invocation's trace; correlate by service, time, and the diagnostic strings.
Callback representations and call graphs can contain application data and are
truncated by zuvloop, but they should still be handled according to the
telemetry backend's data policy. Monitoring adds per-callback clock reads while
a provider is installed; it is not free, so keep the threshold at a useful
level.

### Event size limit

`MAX_EVENT_BYTES` limits the raw Redis `value`, not the full stream entry. It
accepts an integer byte count or a binary size such as `256KiB` or `1MiB`; the
default is `256KiB` and the maximum is `1MiB`. Zero, negative, decimal-unit, or
larger values are invalid.

Oversized messages are dead-lettered before decoding or execution. Relay stores a
bounded diagnostic summary rather than the oversized body. The limit is checked
after Redis has delivered the entry, so it does not cap Redis or network memory.
Changing it requires a worker restart.

### Log levels

`LOG_LEVEL` filters Relay's own logs. Handler stdout and stderr use native
Docker container logs, not Relay forwarding, and are unaffected by this
setting. Warm containers can run different handlers over time; Relay does not
enrich their output with per-invocation context.

### Retention windows

Retention settings are independent and do not change retry or ACK behavior:

| Setting                      | Default         | What expires                                                                                                                                                         |
| ---------------------------- | --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `REDIS_STREAM_RETENTION`     | `24h`           | Acknowledged entries in the source stream. Requires Redis 8.2 or newer; pending entries are protected, and trims are skipped while Relay's consumer group is absent. |
| `DLQ_RETENTION`              | `168h` (7 days) | Settled PostgreSQL DLQ entries. Unsettled or actively replayed entries are retained.                                                                                 |
| `REDIS_INVOCATION_RETENTION` | `48h`           | Terminal invocation state and DLQ settlement receipts after ACK.                                                                                                     |
| `STATS_RETENTION`            | `168h` (7 days) | Statistics for retired nodes; a worker never deletes its own row.                                                                                                    |

Retention values use Go duration syntax (`168h`, not `7d`). Unset values use the
defaults. An explicitly empty value disables retention; zero, negative, or
malformed values also disable it and log a warning. Retention configuration
does not fail startup. An empty `REDIS_INVOCATION_RETENTION` leaves terminal
state persistent. See
[Operations](operations.md#state-paths-and-persistence) for stored data and
[Events](events.md#dead-letter-queue) for DLQ behavior.

### Service routing

Routing is handled by an external proxy. Relay provides service discovery
through its HTTP API, allowing the proxy to discover available services and
route traffic to their published host ports.

The proxy independently manages its entrypoints, TLS, certificates, and
routing configuration.

A service that declares a `host` is published in Relay's service registry and
in the optional discovery API. The discovery API is enabled only when
`DISCOVERY_ADDR` is set (for example `:8082`) and exposes:

- `GET /discovery/traefik` — a Traefik HTTP-provider dynamic configuration.

Other paths return `404`; other methods, including `HEAD`, return `405` with
`Allow: GET`. The endpoint has no authentication and exposes internal host and
replica topology, so bind it to a private address or restrict access at the
network boundary. A registry read failure returns `503` (rather than an empty
configuration), which lets Traefik
keep its last successful routes. Configure Traefik to poll the endpoint, for
example:

```yaml
providers:
  http:
    endpoint: "http://relay:8082/discovery/traefik"
    pollInterval: "5s"
    pollTimeout: "5s"
```

A provider reaches each service replica through its published host port, so
`SERVICE_BIND_ADDR` must be set and the advertised address (which defaults to
the bind address) must be reachable from the proxy. See
[Service publication](#service-publication).

When `HOT_RELOAD` is enabled, `ROUTING_HOST_OVERRIDE` replaces the registrable
domain (the public suffix plus one label) of every routed service's `host` with
the configured value, preserving the leading subdomain labels. For example,
`api.example.com` becomes `api.localhost` with
`ROUTING_HOST_OVERRIDE=localhost`, which lets the development compose file
reach services through the local proxy. A host with no registrable domain, such
as an IP address or a single-label name, is kept unchanged. Unset, empty, or
whitespace-only keeps each declared host, and the setting is ignored entirely
when `HOT_RELOAD` is false.

This is a development convenience, not a production domain-suffix mapping.
Services whose declared hosts have the same leading labels can still collide,
so use distinct `path` values or separate deployments. A duplicate `host`/`path`
within one template is rejected at parse time; across apps, discovery omits
ambiguous routes.

Distinct paths on the same host are supported, and a path route strips its
prefix before forwarding. Overlapping prefixes are ordered with explicit
priorities, so the longest matching prefix wins.

### Service publication

`SERVICE_BIND_ADDR` optionally publishes the TCP port of every routed service
(one declaring a `host`) on a single static host IP. Each replica gets a
Docker-allocated host port, so several replicas can publish at once. Unrouted
services remain internal-only, and leaving the setting unset preserves
internal-only behavior for every service.

The value must be one static IPv4 or IPv6 address literal. Relay does not
resolve hostnames, select an interface, or guess a family, and it binds exactly
the configured address rather than widening publication to every interface.
Wildcard (`0.0.0.0`, `::`), multicast, IPv4 broadcast
(`255.255.255.255`), IPv4-mapped IPv6 (`::ffff:192.0.2.1`), and zone-scoped
IPv6 forms are rejected. Relay cannot detect a subnet broadcast address without
a prefix, so always supply a unicast host address. Loopback and link-local
unicast addresses are accepted, but they limit reachability to the local host
or link; Relay does not verify that the address exists on the host.

`SERVICE_ADVERTISE_ADDR` is the address shown to operators and clients; it
defaults to `SERVICE_BIND_ADDR` when unset, empty, or whitespace-only, and may
differ, for example when the host is reached through another address. Setting a
non-empty value without `SERVICE_BIND_ADDR` is a configuration error because
nothing is published. It is discovery/presentation metadata: changing it never
replaces a container, but it does change the backend addresses in the discovery
response.

Docker still listens only on `SERVICE_BIND_ADDR`. If `SERVICE_ADVERTISE_ADDR`
differs, the operator must ensure traffic to `advertisedIP:hostPort` reaches the
bound interface and port through forwarding or NAT; advertising a different
mesh IP alone does not make the port listen there. In a multi-node deployment,
set each node's bind address to a host IP that exists on that node and is
usable/reachable from the routing provider. The advertise address must identify
that node. Both settings are read at worker startup, so restart the worker after
changing either one.

Publishing a host port does not by itself make a service reachable outside the
host. Open the chosen ports in the host firewall, and configure any routing,
VPN, or NAT between clients and the host yourself; Relay does not manage those.
Binding to a specific IP selects the interface Docker listens on but is not a
complete network isolation boundary, because anything that can reach the host
address can reach the published port. The discovery API advertises the
`SERVICE_ADVERTISE_ADDR` with each replica's Docker-allocated host port, so the
proxy must be able to reach that address and port range.

## Environment owned by other libraries

Relay passes these settings to its clients; it does not parse them as Relay
configuration:

- Docker: `DOCKER_HOST`, `DOCKER_TLS_VERIFY`, `DOCKER_CERT_PATH`.
- OpenTelemetry: standard `OTEL_EXPORTER_OTLP_*`, `OTEL_SDK_DISABLED`,
  `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, sampler, and batch-processor
  variables.

Tracing is disabled by default. Configure an OTLP endpoint to enable it; setup
errors are non-fatal and Relay continues untraced. Relay uses W3C TraceContext
and Baggage propagation. An allowlisted, non-secret subset of these variables is
also inherited by managed Python and Node.js invocation containers. Relay's own
service name and resource attributes, and exporter authentication values, are
not inherited from the worker; app-supplied `OTEL_*` values remain on the normal
per-invocation environment frame. `RELAY_OTEL_PROVIDER` is an app-only
provider-ownership setting, not a worker setting. See
[Operations](operations.md#tracing).

Relay's managed provider is enabled by an effective OTLP endpoint and does not
use SDK auto-configuration for exporter selection. As a result,
`OTEL_TRACES_EXPORTER=none` alone does not disable Relay-managed export when an
endpoint is configured. To disable the managed provider, remove both
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `OTEL_EXPORTER_OTLP_ENDPOINT` from the
effective worker/app configuration, or set `OTEL_SDK_DISABLED=true`. Disabling
the SDK does not disable W3C context propagation.
