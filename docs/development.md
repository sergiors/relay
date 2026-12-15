# Development

Relay requires Go 1.27 to build the binary:

```sh
go build -o relay ./cmd
```

To run the binary against your own Redis, PostgreSQL, and Docker Engine:

```sh
REDIS_URI=localhost:6379 \
REDIS_STREAM=events \
REDIS_GROUP=relay \
NODE_ID=relay-1 \
DATABASE_URI='postgres://relay:relay@localhost:5432/relay?sslmode=disable' \
./relay start
```

Relay reads apps from the fixed `/apps` root. `NODE_ID` is the required,
stable identity for the Redis consumer and persisted statistics; it must be
unique among concurrent workers and reused across restarts. `DATABASE_URI` is
required and points to the shared state database. See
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
make ci-local
make ci-local-full
make ci-local-nats
make ci-local-nats-down
make ci-local-nats-clean
```

Unit, Python, and Node-only commands do not start Docker-in-Docker, PostgreSQL,
or Redis. Integration commands start PostgreSQL and Redis; E2E commands start
PostgreSQL. Complete CI commands start both services. The runner starts its
private Docker daemon only for Docker-backed suites. The standard `ci-local`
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

## Optional NATS service

Relay has no operational NATS backend. `BROKER=nats` validates its `NATS_*`
settings and then fails startup as not implemented, and the worker never
constructs a NATS client. NATS exists as an optional Compose-managed service
plus an opt-in transport-core test suite; no default test target starts it.

```sh
make ci-local-nats        # start the JetStream-enabled service and wait for readiness
make ci-local-nats-test   # start it and run the opt-in transport suite in the CI runner
make ci-local-nats-down   # stop it, preserving its data volume
make ci-local-nats-clean  # remove the container and its nats-data volume
```

`ci-local-nats-down` preserves PostgreSQL, Redis, and CI caches;
`ci-local-nats-clean` removes only the NATS container and its `nats-data`
volume. `make ci-local-down` and `make ci-local-clean` include the NATS
service alongside the other local CI containers and volumes. The service is
not published to a host port, so host runs must set `TEST_NATS_URI` to an
explicit reachable endpoint:

```sh
TEST_NATS_URI=nats://localhost:4222 make test-integration-nats
TEST_NATS_URI=nats://localhost:4222 make test-integration-nats-race
```

The suite lives under `tests/integration/nats` behind the `integration` and
`nats` build tags and exercises `internal/broker/nats` directly: binding to
externally provisioned work-queue streams and durable consumers, bounded
acquisition that never settles workload by itself, identity-preserving
redelivery, confirmed event and schedule publication,
schedule message-id deduplication, durable invocation-state claims and schedule
admission against a real key-value bucket, and server-confirmed settlement
acknowledgement with durable evidence and evidence-based inspection.

The transport core is not operational and is not wired into the worker. It keeps
durable invocation state in the configured key-value bucket and enforces
per-invocation claim fencing. It records durable, monotonic settlement
authorization after terminal invocation state and required dead-letter rows have
been persisted, then acknowledges an authorized delivery with a
server-confirmed DoubleAck, stores durable evidence, and only then marks its
dead-letter rows settled. If the evidence write cannot be confirmed and the
consumer's acknowledgment floor does not yet cover the recorded attempt, the rows
stay unsettled and the attempt reports the confirmed ACK without durable evidence.

An embedding component can drive the shared processing path through `Consume`,
which uses the broker-neutral processor for decode, dispatch ordering, and
disposition. Retries use JetStream native redelivery: a retryable failure or a
protected claim leaves the delivery pending, and no `Nak`/`NakWithDelay` is sent.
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

Operators provision the stream, durable consumer, and key-value bucket; Relay
only looks them up and validates required capabilities. The stream uses
WorkQueue retention and file storage, with no age, message, or byte limits
that can evict pending events. Its duplicate window must be at least Relay's
configured publication window. The durable consumer requires explicit ACKs,
unlimited delivery, a matching filter, deliver-all policy, an ACK wait no
shorter than Relay's configured minimum, and at least 1000 pending ACKs. The
bucket requires file storage, no TTL, and no bucket/backing-stream global
message or byte limits. Its per-key history must match the configured KV
history; a history of one retains the current record and is compatible. Relay
never deletes state keys automatically and performs no scheduled cleanup. An
explicit terminal-state compaction pass can reduce a settled record to a durable
settlement receipt only after confirmed settlement evidence is older than the
configured retention window; unresolved, unsettled, or unreadable records are
always preserved, and receipt keys are never deleted because a stale handle could
otherwise resurrect a settled delivery. Bucket capacity for terminal receipts is
an operational responsibility. The default compaction age is 48 hours, matching
Redis terminal-state retention. Each explicit pass examines at most 1000 KV keys
and stores no cursor; repeated passes may revisit the same prefix, so cleanup
does not guarantee progress through a larger bucket. A representative
one-invocation JSON record shrinks from 579 to 468 bytes; actual size varies with
invocation names, descriptors, rejection details, and trace context. Compaction
removes trace lineages and completed-claim retry detail, but keeps terminal
markers, schedule metadata, settlement authorization, ACK intent, and confirmed
evidence. It replaces the latest value without reducing the number of keys: one
receipt remains for every settled delivery, so storage grows with settled
delivery volume until the bucket is recreated with its source. KV history
greater than one also retains prior revisions until JetStream evicts them;
compaction reduces stored payload only as those revisions age out. A history of
one retains only the current compacted value.
State keys are scoped by stream, consumer, and sequence; recreating the source
stream or consumer while the bucket persists can make an old key collide with
a new delivery, so recreate the bucket with its source. JetStream stream limits
own retention, so Relay's ACK-aware trimming is a documented no-op rather than
a destructive substitute. Schedule deduplication is bounded by the stream's
duplicate window rather than a permanent marker. NATS clustering and actual
network fault injection remain unverified. A missing
individual state record is indistinguishable from an untouched delivery, so it
starts again at attempt one; this is the at-least-once recovery boundary and
handlers must be idempotent. Do not treat the NATS package as production ready
or as a replacement for the Redis backend.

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
