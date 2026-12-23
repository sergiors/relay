# Development

Relay requires Go 1.27 to build the binary:

```sh
go build -o relay ./cmd
```

To run the binary against your own Redis, PostgreSQL, and Docker Engine:

```sh
BROKER=redis \
REDIS_URI=localhost:6379 \
REDIS_STREAM=events \
REDIS_GROUP=relay \
NODE_ID=relay-1 \
DATABASE_URI='postgres://relay:relay@localhost:5432/relay?sslmode=disable' \
./relay start
```

Relay reads apps from the fixed `/apps` root. `BROKER` is required and selects
the event broker (`redis` or `nats`). `NODE_ID` is the required, stable
identity for the Redis consumer and persisted statistics; it must be unique
among concurrent workers and reused across restarts. `DATABASE_URI` is required
and points to the shared state database. See
[operations](operations.md#state-paths-and-persistence) and
[configuration](configuration.md) for details.

Run formatting, static analysis, and tests with the repository's Makefile:

```sh
make fmt
make vet
make test
make test-unit
make test-race
make test-integration
make test-integration-race
make test-e2e
make test-e2e-race
make test-e2e-incontainer
make test-all
```

`make test` and `make test-unit` run the fast, unit-only suite. `make test-race`
runs that suite with the race detector. Integration and E2E targets run the
physical `tests/integration/...` and `tests/e2e/...` trees directly, plus
explicit package-local white-box integration suites listed in the Makefile;
each package has a 20-minute timeout. Ordinary E2E runs only from
`tests/e2e/...`. `make test-e2e-incontainer` runs the nested control-network
topology case in its dedicated container. `make test-all` runs unit,
integration, and E2E tests without the race detector.
`make test-integration-race` and `make test-e2e-race` run the corresponding
tagged suites with the race detector. `GOTEST` can replace the Go test command
(for example, `make test-integration GOTEST="go test -json"`), and `GOCACHE`
can select the Go build cache. Formatting uses `go fmt ./...`, and vet runs
`go vet ./...`.

Unit tests stay beside implementation. In mixed packages, unit test files are
excluded from tagged builds with `!integration && !e2e`; shared test helpers
remain available to both. Tagged tests that stay package-local keep the
build tags and package paths, not filename suffixes. Update the Makefile's
explicit white-box integration package list when a new package-local suite is
necessary to preserve private guarantees. New black-box tests should go under
`tests/integration/<area>` or `tests/e2e/<area>` where practical. The nested
control-network E2E remains beside the runtime manager because it validates a
private, real-container topology. The runner's Redis delivery tests use fake
executors and remain integration tests, not real-app E2E.

Unit tests require Go only. Integration tests fail if a required dependency is
unavailable: PostgreSQL (`TEST_DATABASE_URI`), Redis (`TEST_REDIS_URI`), Docker,
Node 24+, Python 3.14+, and Git. Test connection URIs have no default endpoints;
Compose and CI set them explicitly. E2E dependencies vary by package: CLI and
discovery E2E tests use PostgreSQL but do not require Docker; runtime E2E tests
require a reachable Docker daemon. The complete `test-e2e` target requires
PostgreSQL and Docker.

To run integration tests against host services, provide both URIs explicitly:

```sh
TEST_DATABASE_URI='postgres://relay:relay@localhost:5432/relay?sslmode=disable' \
TEST_REDIS_URI='redis://localhost:6379' \
make test-integration
```

The control-network E2E case must run inside a Linux Docker container, not as a
host Go process. `make test-e2e` and `make test-e2e-race` run
`./internal/runtime` in `golang:1.27`, mounting the project and Docker socket;
`make test-e2e-incontainer` runs that scope directly. Its
`e2e && relayincontainer` build constraint keeps it out of the normal host E2E
run, while the runtime package scope excludes unrelated E2E packages. The test
container must keep Docker's default container-ID hostname (do not pass
`--hostname`). Running
the Make targets from local DinD CI or the GitHub Ubuntu integration job
provides this setup.

The local CI runner is available through Make:

```sh
make ci-local-unit
make ci-local-python
make ci-local-node
make ci-local-integration
make ci-local-e2e
make ci-local-benchmark-runtime
make ci-local
make ci-local-full
make ci-local-nats
make ci-local-nats-down
make ci-local-nats-clean
```

Unit, Python, and Node-only commands do not start Docker-in-Docker, PostgreSQL,
or Redis. Integration commands start PostgreSQL and Redis; E2E commands start
PostgreSQL. The opt-in NATS targets additionally start NATS.
`ci-local-benchmark-runtime` starts PostgreSQL, Redis, and NATS, then runs the
opt-in runtime benchmark as root inside the scoped CI container against its
private Docker daemon. Complete CI commands start both services. The runner
starts its private Docker daemon only for Docker-backed suites. The standard
`ci-local`
mirrors pull-request CI, including
unit race tests and normal integration/E2E tests. `ci-local-full` additionally
runs integration and E2E race suites. `make ci-local-down` stops all local
services, including NATS when started, while preserving volumes. `make
ci-local-clean` removes only this Compose project's containers and named volumes,
including `nats-data` and its private Docker image/build cache; it does not prune
or affect the host Docker daemon.
The project name defaults to
`relay-ci-<directory>-<path-hash>` and can be overridden with
`CI_LOCAL_PROJECT`. All local CI services and runners use this project, so NATS
and the runner share a network without sharing state across worktrees.

## NATS service

NATS JetStream is an operational broker selection (`BROKER=nats`). A worker
configuration requires `NATS_URI`, `NATS_STREAM`, `NATS_SUBJECT`,
`NATS_CONSUMER`, and `NATS_KV_BUCKET` (no defaults), plus `DATABASE_URI` and
`NODE_ID`. The worker does not read Redis settings. Startup provisions missing
streams and durable consumers without modifying existing resources. It creates
the KV bucket only when that same startup creates the source stream; an existing
stream with a missing bucket, or a missing stream with an existing bucket, fails
closed. See [configuration](configuration.md) and
[operations](operations.md) for requirements and behavior. NATS exists as an
optional Compose-managed service plus opt-in integration and real-worker E2E
suites; no default test target starts it.

```sh
make ci-local-nats        # start the JetStream-enabled service and wait for readiness
make ci-local-nats-test   # start it and run the opt-in transport suite in the CI runner
make ci-local-nats-e2e    # start it and run the real-worker E2E in the CI runner
make ci-local-nats-restart-test  # run the opt-in server-restart suite (needs only Docker)
make ci-local-nats-cluster-test  # run the opt-in clustered suite (needs only Docker)
make ci-local-nats-cluster-e2e   # run the real-worker clustered E2E in the CI runner
make ci-local-nats-down   # stop it, preserving its data volume
make ci-local-nats-clean  # remove the container and its nats-data volume
```

`ci-local-nats-down` preserves PostgreSQL, Redis, and CI caches;
`ci-local-nats-clean` removes only the NATS container and its `nats-data`
volume. `make ci-local-down` and `make ci-local-clean` include the NATS
service alongside the other local CI containers and volumes. The
`ci-local-nats-restart-test` target does not start the compose NATS service:
each restart scenario provisions its own disposable, file-backed server
container through the CI runner's nested Docker daemon and removes it
afterwards, so it needs no `TEST_NATS_URI` or `TEST_DATABASE_URI`. The service
is not published to a host port, so host runs must set `TEST_NATS_URI` to an
explicit reachable endpoint:

```sh
TEST_NATS_URI=nats://localhost:4222 TEST_DATABASE_URI=postgres://... make test-integration-nats
TEST_NATS_URI=nats://localhost:4222 TEST_DATABASE_URI=postgres://... make test-integration-nats-race
TEST_NATS_URI=nats://localhost:4222 TEST_DATABASE_URI=postgres://... make test-e2e-nats
make test-integration-nats-restart   # needs only Docker, no TEST_* URIs
make test-integration-nats-cluster   # needs only Docker, no TEST_* URIs
```

`make test-e2e-nats` invokes the real worker entry point with the production
`BROKER=nats` selection. It provisions isolated resources, then verifies
production startup creates missing resources and reuses compatible existing
ones. It prepares real Node and Python apps under Relay's fixed `/apps` root,
and covers
missing/incompatible resources, control-socket readiness, handler callbacks from
Docker workload containers, filtering and multi-handler matching, durable
settlement evidence, dead-letter persistence before acknowledgment, schedule
execution across a sequential restart, and graceful shutdown. Linux-tagged
scenarios also verify network interruption recovery, recovery after a worker
process is killed, and a real worker remaining operational across a restart of
its private file-backed JetStream server. It therefore runs as root inside the
scoped CI container (`ci-local-nats-e2e`), which provides temporary `/apps` and
`/run/relay` filesystems; on a host it requires root, those paths, and reachable
NATS/PostgreSQL and Docker endpoints. Non-Linux hosts omit the Linux-tagged
scenarios; use the scoped CI target for the full suite.

The integration suite lives under `tests/integration/nats` behind the
`integration` and `nats` build tags and exercises `internal/broker/nats`
directly: creating or binding to compatible work-queue streams and durable
consumers, bounded acquisition that never settles workload by itself,
identity-preserving redelivery, confirmed event and schedule publication,
schedule message-id deduplication, durable invocation-state claims and schedule
admission against a real key-value bucket, server-confirmed settlement
acknowledgement with durable evidence and evidence-based inspection, and the
resource-generation identity of a delivery: a redelivery and a second node keep
one identity and one record, a recreated stream or consumer is detected and
refused, a reused sequence addresses a fresh record, a replacement's
acknowledgment floor cannot prove an older intent, and state, evidence, and
terminal expiry stay isolated per generation. Generation identity comes from
the source stream's creation timestamp plus the durable consumer identity
Relay records when it creates the consumer; a pre-existing tokenless consumer
keeps its server-reported creation timestamp as a legacy identity and stays
exposed to that timestamp's drift across a server restart until it is
recreated, so restart stability is not claimed for tokenless consumers.

The opt-in server-restart suite (`make ci-local-nats-restart-test`, or
`make test-integration-nats-restart` on a host with a Docker daemon) provisions
its own disposable single server with persistent file storage, gracefully stops
and starts it, and verifies that stored source messages, the invocation-state
record, an unacknowledged pending delivery and its resumed settlement under
both WorkQueue and Limits retention, claim fencing with attempt accounting, the
schedule publication duplicate window, and the durable-identity-derived
generation all reload from storage. It controls only its own container.
The opt-in clustered suite (`make ci-local-nats-cluster-test`, or
`TEST_NATS_CLUSTER=1 make test-integration-nats-cluster` on a host with a
Docker daemon) provisions its own disposable three-server, file-backed
JetStream cluster and verifies Relay-created resources' effective
replication, create-only binding of externally provisioned R3 resources,
pending-delivery settlement and claim fencing across stream-leader loss
with quorum intact, schedule deduplication across leader loss, and
quorum loss blocking confirmation until recovery resumes the same
delivery identity. The real-worker E2E suite also verifies a test-owned
TCP interruption and recovery to a single JetStream server, plus a real
worker surviving a graceful restart of its test-owned file-backed server
and, in the opt-in clustered scenarios (`make ci-local-nats-cluster-e2e`),
leader loss and quorum loss/recovery of its test-owned cluster,
including dead-letter persistence before settlement and schedule
execution. Broader network partitions and abrupt NATS server termination
remain unverified.

The integration suite also runs the shared broker-neutral delivery settlement
conformance suite (`internal/testutil/brokertest`) under both supported source
retention policies (WorkQueue and Limits), covering successful settlement,
retryable failure, exhaustion with dead-letter persistence/marking, and
malformed placeholder delivery. It also drives the worker's broker-neutral
adapter (`Open`/`Backend`/`WorkerConsumer`) against real JetStream and
PostgreSQL: startup binding covers the invocation-state bucket, readiness tracks
live acquisition, a delivery is handled and settled through the worker's
contract, the settlement inspector reports it settled, the trimmer stays a
native no-op, and cancellation joins the consume loop.

The worker composes the transport core through the same broker-neutral contract
as Redis. It keeps durable invocation state in the configured key-value bucket
and enforces per-invocation claim fencing. It records durable, monotonic
settlement authorization after terminal invocation state and required
dead-letter rows have been persisted, then acknowledges an authorized delivery
with a server-confirmed DoubleAck, stores durable evidence, and only then marks
its
dead-letter rows settled. If the evidence write cannot be confirmed and the
consumer's acknowledgment floor does not yet cover the recorded attempt, the rows
stay unsettled and the attempt reports the confirmed ACK without durable evidence.
Shared processing performs one bounded historical exhaustion recovery pass after
a settlement refusal: pre-persist validation exposes uncovered canonical
exhausted obligations from the durable record without persisting rows or
authorizing settlement, those dead letters are written, and one reauthorization
pass validates the latest KV revision before authorization commits. A complete,
attested matching snapshot retires complete entries and elapsed unprotected
running/failed entries for invocations no longer matched in that same CAS, but
only when the entry's admitting deployment generation is no newer than the
snapshot's; exhausted entries remain obligations, while still-protected claims,
currently matched markers, malformed records, newer-generation markers, and
incomplete, unattested, or absent snapshots refuse settlement and leave the
delivery pending without re-executing a handler. In coordinated deployments the
settlement adapter holds the shared-mode deployment desired lock across the
broker's atomic ACK or authorization CAS and commits only while the snapshot
generation is still the shared desired generation, so independent settlements
remain concurrent while publication or restoration ordering (which take the
exclusive mode, as activation checks do) cannot authorize retirement from a
stale snapshot.

An embedding component can drive the shared processing path through `Consume`,
which uses the broker-neutral processor for decode, dispatch ordering, and
disposition. Before an event settles, an atomic settlement refusal returns
bounded uncovered terminal exhausted obligations (obligations that outlived the
current matched set) without writing or acknowledging; the processor writes
their dead letters and performs one revalidated settlement against the latest
KV revision. A complete, attested matching snapshot retires complete entries and
elapsed unprotected running/failed entries for invocations no longer matched
only when the marker's admitting deployment generation is no newer than the
snapshot's; exhausted entries stay obligations, currently matched or
still-protected claims are not retired, and newer-generation markers, incomplete
or unattested snapshots, or malformed state keep the delivery pending without
re-executing a handler. Retries use
JetStream native redelivery: a retryable failure or a protected claim leaves the
delivery pending, and no `Nak`/`NakWithDelay` is sent.
While a handler dispatch runs, `InProgress` extends the server ack window using
the bound consumer's effective `AckWait` (or a shorter `BackOff`), stopped by
ownership loss, context cancellation, or the dispatch bound (the supported
15-minute handler cap by default). A confirmed tombstone or unmatched event
claims its classification at acknowledgement so an otherwise empty record is
authorizable. A malformed or oversized envelope fails before a handler runs,
claims the same classification, and persists one placeholder dead-letter row
before settlement; the claim and stable row ID make a retry after a failed write
idempotent. A redelivery whose record is already settlement-authorized skips the
handler without claiming a new attempt and retries settlement, so an unproven ACK
is recovered rather than stuck pending; terminal-but-unauthorized state still
reaches the runner's normal skip path.

An acquired delivery that is never acknowledged stays pending. When an
acknowledgment reply is lost, the delivery is proven settled only when the
consumer's contiguous acknowledgment floor reaches the recorded stream sequence
and the earliest consumer attempt recorded before an ACK; an earlier
unacknowledged delivery blocks that floor, so a gap keeps the outcome unknown
instead of being inferred as settled.

Relay creates a missing stream and durable consumer with safe defaults during
initial provisioning, then reuses compatible existing resources without changing
them. Existing streams must use WorkQueue or Limits retention, file storage,
`DiscardNew`, no maximum age or per-message TTL, no roll-up headers, and a
duplicate window at least as large as Relay's 14-day schedule guarantee. Finite
message and byte limits are compatible, because `DiscardNew` rejects new
publications rather than evicting pending work. A finite per-subject limit also
requires `DiscardNewPerSubject`; without it the server evicts the oldest message
for that subject even under `DiscardNew`. WorkQueue is preferred because
acknowledgment removes a message; under Limits, acknowledged messages stay in
the stream until it is purged or expanded, so finite capacity eventually rejects
new publications and a recreated consumer replays retained messages. Interest
retention and any evicting, purging, or expiring configuration are rejected
because they could remove unresolved work and let acknowledgment-floor
settlement advance past a delivery without its acknowledgment. Consumers require
explicit ACKs, unlimited delivery,
the configured filter, and deliver-all policy; there is no minimum
`MaxAckPending` or `AckWait`, and Relay adapts keepalives to discovered AckWait
and BackOff settings. A missing state bucket is created only when the same
startup creates the stream, inheriting that stream's replica count; it fails
closed beside an existing stream, after a bounded grace for a peer that is still
provisioning a freshly created stream. A missing stream beside an existing
bucket also fails closed, because the source may have been lost while durable
state survived; automatic setup is allowed only when both are missing. Existing
buckets require file storage, no TTL, and no bucket/backing-stream global
message or byte limits. Their per-key
history must match the backing stream's per-subject limit; a history of one
retains the current record and is compatible. The
worker runs an initial terminal-state expiry pass and retries it periodically
using the shared 48-hour invocation retention window (NATS does not read
`REDIS_INVOCATION_RETENTION`). Cleanup deletes a settled record only after
confirmed settlement evidence is older than the retention window; pending,
unresolved, unsettled, intent-only, unauthorized, malformed, foreign, or
unreadable records are always preserved, so pending invocation state remains
durable indefinitely. Expiry uses a conditional delete on the exact KV revision
that was read: a record changed by another writer conflicts and is re-evaluated
instead of being removed. Each explicit pass is serialized on its backend and
examines at most 1000 Relay-owned backing-stream revisions after a per-backend
revision cursor, so repeated passes advance through a larger bucket and wrap for
the next cycle rather than restarting at the oldest record every time. Delete and
purge markers for valid Relay-owned delivery keys are reclaimed on a later pass
by purging that exact key subject through the exclusive sequence immediately
after the marker: the NATS server removes the marker and older revisions of that
key while leaving any newer revision, other keys, operator keys, and malformed
or noncanonical keys untouched. Cleanup does not
create, recreate, or reconfigure the stream or bucket. A Relay-created bucket
retains one revision per key, so deletion leaves only a delete marker until that
marker is reclaimed; KV history greater than one retains prior revisions of live
keys until JetStream evicts them, and a marker purge also removes the key's
older revisions.

This matches Redis terminal-state expiry rather than a stronger post-expiry
contract. Within the retention window, terminal markers and settlement
authorization make stale same-generation transitions fail closed. Once the
record is gone, an absent key is indistinguishable from an untouched delivery:
JetStream `Create` can overwrite the deletion tombstone with a fresh record, so
a same-generation stale handle can claim attempt one, and inspection reports
Unknown so dead-letter rows are preserved. Redis behaves the same after its
terminal hash TTL expires: all markers and ACK receipts disappear, the
at-least-once boundary applies, and a bodyless receipt no longer proves
settlement. Generation checks cannot distinguish a stale same-generation handle
in either backend. Handlers must therefore remain idempotent, and dead-letter
reconciliation should settle rows within the retention window.

State keys are scoped by the stream, the durable consumer, and the generation
of both resources, so a sequence reused after a resource is recreated
addresses a new record instead of an older one. The same generation scopes
acknowledgment intents and evidence, dead-letter delivery identities, inspection
answers, and terminal expiry. Relay compares it when it binds resources, when
it acquires a delivery, before it sends a settlement acknowledgment, before it
proves settlement from the acknowledgment floor, during inspection, and during
terminal expiry; a process that has bound resources also compares it when it
binds or authorizes durable state. Whenever the comparison finds that a resource
was replaced, Relay stops and fails closed; it does not continue against the
replacement.

The generation is derived from the source stream's creation time as reported
by the NATS server plus Relay's durable consumer identity, recorded when Relay
creates the consumer; a pre-existing tokenless consumer falls back to the
server's consumer creation timestamp as its identity. It is client-visible
metadata, not a fence: it cannot make an acknowledgment atomic with a
resource's lifetime, cannot detect a replacement committed between two
observations, and cannot distinguish two resources created in the same
nanosecond. A replacement is therefore a destructive, operator-controlled
event.

### Replacing NATS resources

State written by an earlier version of this transport core (the previous key
grammar) is not read by this version. It is preserved untouched, never rewritten
or deleted. Dead-letter provenance written by that earlier version carries the
previous message-identity grammar; it is not parsed, so inspection reports those
deliveries as unknown and their rows are preserved. There is no supported live
migration between grammars: adopt the current format with fresh resources.

To replace the source stream, its durable consumer, or the state bucket:

1. Stop every Relay process that uses the resources. A running process keeps the
   generation it bound and will refuse to continue anyway, but stopping first
   prevents a stale process or cached connection from submitting work at all.
2. Let in-flight operations quiesce. Deliveries that were never acknowledged stay
   pending on the server, and a dead-letter settlement mark may still be running;
   wait until no Relay process is active before changing resources.
3. Retire or preserve the previous durable state. The bucket holds invocation
   markers, settlement authorization, acknowledgment intents and evidence for the
   deliveries of the generation being replaced, and the dead-letter rows in
   PostgreSQL name those deliveries. Keep both until dead-letter reconciliation
   for that generation has finished. Retaining the bucket is safe: the old records
   are inert once the source is replaced, and the worker's retention expiry
   removes settled records after the configured window. Retiring the bucket
   remains a separate operator action.
4. Use distinct namespaces when the old and new resources must coexist. A
   resource generation is fixed when Relay binds, so an operator who needs two
   live sources at once must use different stream, consumer, and bucket names.
5. Recreate the stream and durable consumer and, when retiring state, the bucket;
   verify the required capabilities described above; then restart Relay so it
   binds the replacement generation.

Deleting the state bucket or its backing stream destroys the records it holds.
That administrative data loss is irrecoverable: a delivery whose record is gone
cannot be distinguished from an untouched delivery and starts again at attempt
one, and a dead-letter row whose delivery has no durable evidence can only be
reconciled as unknown, so it is preserved rather than settled. A bucket restored
from a snapshot can prove only the deliveries of the generation it names; records
that predate a source replacement stay inert.

Terminal state is retained for the configured invocation retention window after
confirmed settlement and then removed by cleanup, mirroring Redis terminal TTL.
After removal a same-generation stale handle observes an absent record like an
untouched delivery, and dead-letter rows whose delivery has no retained evidence
remain unknown and are preserved, exactly as with an expired Redis receipt.
Reclaiming pending or unsettled records still belongs to the bucket lifecycle
(step 3 above), not to cleanup.

JetStream stream limits own retention, so Relay's ACK-aware trimming is a
documented no-op rather than a destructive substitute. Schedule deduplication is
bounded by the stream's duplicate window rather than a permanent marker, and a
recreated stream starts with an empty window. Controlled restart coverage is
opt-in and limited to the disposable single server the restart suite provisions
itself (see the NATS service section), complemented by the opt-in clustered
suite's disposable three-server cluster; network partitions beyond
whole-server loss and hard kills remain unverified. A missing
individual state record is indistinguishable from an untouched delivery, so it
starts again at attempt one; this is the at-least-once recovery boundary and
handlers must be idempotent. Initial startup can create missing application
resources, but Relay does not recreate resources lost after startup or repair
incompatible resources.

## Broker benchmark

`make benchmark-broker` runs an opt-in microbenchmark of the broker delivery
path from `benchmarks/`. It publishes one identical unmatched JSON event through
the real Redis and NATS adapters and settles it through the shared processing
and settlement path, with a handler that classifies the event exactly like the
runner's unmatched path. It needs all three test URIs set explicitly — there is
no default endpoint and no default target runs it:

```sh
TEST_REDIS_URI='redis://localhost:6379' \
TEST_NATS_URI='nats://localhost:4222' \
TEST_DATABASE_URI='postgres://relay:relay@localhost:5432/relay?sslmode=disable' \
make benchmark-broker
```

The fixed workload is the baseline buffer-16 matrix on both brokers: 10k and
100k events per run (NATS under WorkQueue retention). Every scenario runs one
warmup run followed by three measured runs. Default output is concise: a
median comparison table with publication throughput, settlement throughput,
settlement completion, PostgreSQL marks per event, runner CPU/allocation, and
correctness. Correctness checks exact handler and classification counts, an
empty pending set (Redis) or zero pending/ack-pending over a drained WorkQueue
stream (NATS), sampled production inspection reporting Settled, zero
dead-letter rows, zero PostgreSQL settlement marks on the unmatched workload
(durable state proves no rows to mark), and invocation-state deltas for each
run.

Settle completion is observed by polling every 200ms, so completion times are
quantized to that grid — most visibly for the 10k scenarios, where a single
poll interval is a large share of the measured window. Each poll also issues
backend probes (an XPENDING summary on Redis, two consumer-info round trips on
NATS) whose cost and cadence differ by broker and sit inside the measured
settle window.

Set `BENCHMARK_DETAIL=1` to enable detailed per-run output and profiling. That
mode logs Redis `INFO` command/CPU deltas and sampled memory peaks, NATS
`/varz` samples when reachable, PostgreSQL counter and mark-timing deltas,
Go runtime/getrusage figures, and writes standard Go profiles (one CPU profile
per measured run plus heap, allocs, and block profiles) and `summary.md` to a
unique directory under the project-local `benchmarks/artifacts/` tree.
Connectivity is driven only by the three `TEST_*` variables.

The benchmark provisions only test-owned unique streams, consumer groups,
durable consumers, key-value buckets, and a temporary PostgreSQL schema, and
removes exactly those resources afterwards; it never modifies the configured
services. The scoped CI Compose services publish no host ports, so the benchmark
cannot reach them from the host as-is: either publish endpoints and point the
`TEST_*` variables at them, or run the suite as a runner container on the
project's network:

```sh
docker compose -p relay-ci-<project> -f compose.ci.yaml run --rm --no-deps \
  --entrypoint /bin/sh ci -c \
  'su-exec ci env GOCACHE=/home/ci/.cache/go-build \
      go test -tags=benchmark -timeout 60m -count=1 -v \
      -run "^TestBrokerBenchmark$" ./benchmarks'
```

For detailed artifacts from the ephemeral runner, create the host output
directory and add `-v "$PWD/benchmarks/artifacts:/src/benchmarks/artifacts"`
to the `docker compose run` command. The directory is git-ignored.

### Runtime benchmark

`make benchmark-runtime` runs an opt-in real-worker benchmark over the actual
Relay binary, real Node 24 and Python 3.14 application containers, Redis
Streams, and NATS JetStream. It is not part of any default test target and
requires root with Relay's fixed `/apps` and `/run/relay` paths, a reachable
Docker daemon, and explicit `TEST_*` endpoints. Use the scoped CI runner:

```sh
make ci-local-benchmark-runtime
```

On a Linux host running as root with those paths, the equivalent explicit form
is:

```sh
TEST_REDIS_URI='redis://localhost:6379' \
TEST_NATS_URI='nats://localhost:4222' \
TEST_DATABASE_URI='postgres://relay:relay@localhost:5432/relay?sslmode=disable' \
make benchmark-runtime
```

The matrix has one excluded warm-up run (`min(size, 1000)` events) and three
measured runs per scenario/broker/size. Build, pull, worker/app preparation,
and warm-container cold starts happen before the measured windows. All scenarios
use explicit app `concurrency: 2` (the template default), per-container limits
`memory: 256MiB`, `cpus: 1`, `pids: 128`, and the same payload and templates for
both brokers. Default worker settings are left in place (`MAX_BUFFERED_EVENTS=16`,
`MAX_CONCURRENT_INVOCATIONS=8`, `MAX_WARM_CONTAINERS=8`); the effective
concurrency values are reported from the worker startup log. At 1k events the
scenarios are minimal Python, minimal Node, an explicitly marked ~100ms
simulated Python sleep, three sequential matching Node handlers (one settled
event equals three invocations), and a two-worker minimal Python scaling case.
Minimal Python and minimal Node also run at 10k events. Minimal workloads use
`python:3.14-slim` and `node:24-alpine`.

The output reports individual measured runs and medians: published events/s,
completed handler invocations/s, confirmed settled events/s, publish,
execution/callback, settle, and total durations, per-event latency
p50/p95/p99 correlated by unique event IDs, handler work duration and Relay
handler-attempt mean, Relay process CPU/RSS, broker CPU/memory, app-container
CPU/memory, failed invocations, and unresolved deliveries. Correctness asserts
exact callback and per-handler invocation counts, zero failed invocations,
broker reclaims, and DLQ rows, and confirmed source settlement (Redis group
PEL/lag zero; NATS consumer pending and ack-pending and WorkQueue stream
messages zero). Resource metrics that cannot be gathered reliably are reported
as `n/a` with a note. Settlement polling continues after callbacks while
resources are sampled; Redis and NATS use different settlement queries, so
broker resource values include harness polling overhead.

The benchmark also records the worker persistence settings it applies
(`REDIS_STREAM_RETENTION=24h`, `REDIS_INVOCATION_RETENTION=48h`, shared
`DLQ_RETENTION=168h` and `STATS_RETENTION=168h`) and the durability
configuration of the scoped Compose services it actually uses. In that scoped
environment Redis has `appendonly=no`, the default RDB save policy (`3600 1`,
`300 100`, `60 10000`), and no mounted volume for `/data`; NATS has a named
`nats-data` volume mounted at `/data` and uses JetStream file storage. That is
a scoped test-service configuration difference, not a universal production
deployment claim: Redis durability in this environment relies on the service's
default snapshot policy inside the container, while NATS JetStream file storage
is backed by its named volume.

The harness provisions only test-owned apps, worker processes, control
networks, containers, images, streams, consumer groups, durable consumers,
key-value buckets, and isolated PostgreSQL schemas, and removes exactly those
resources afterwards. It never modifies the configured services. Published
events are issued sequentially while the prepared worker consumes concurrently,
so the execution/callback window includes the publication overlap; settlement
is measured from the final callback to confirmed source settlement. These are
shared-daemon/CI-container measurements, not Docker Desktop capacity claims.

`GOTEST` also passes through the local Compose runner; for JSON output use
`make GOTEST='go test -json' ci-local` or `make GOTEST='go test -json' ci-local-full`.

GitHub's regular CI workflow runs on pushes to `main` and pull requests. The
full integration/E2E race suites run separately on the weekly schedule or when
the `Integration race tests` workflow is manually dispatched.

The public handler libraries are independently managed and have no monorepo
workspace. They are optional for Relay's execution, but should be normal
application dependencies when handlers import their public interfaces.

- [Python library](../packages/python): run `uv sync --locked`, `uv run mypy`,
  `uv build`, and `uv run pytest`.
- [Node.js library](../packages/node): run `pnpm install --frozen-lockfile`,
  `pnpm test`, and `pnpm pack --dry-run` to validate the declarations,
  TypeScript/JSDoc examples, and publishable package.

See the repository's [`AGENTS.md`](../AGENTS.md) for additional development
conventions and focused test guidance.
