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

Relay has no production NATS backend; NATS exists only as an optional
Compose-managed service for manual exploration, and no default test target
starts it.

```sh
make ci-local-nats        # start the JetStream-enabled service and wait for readiness
make ci-local-nats-down   # stop it, preserving its data volume
make ci-local-nats-clean  # remove the container and its nats-data volume
```

`ci-local-nats-down` preserves PostgreSQL, Redis, and CI caches;
`ci-local-nats-clean` removes only the NATS container and its `nats-data`
volume. `make ci-local-down` and `make ci-local-clean` include the NATS
service alongside the other local CI containers and volumes. The service is
not published to a host port.

The repository keeps `github.com/nats-io/nats.go` pinned in `go.mod` for future
backend work, but no package currently imports it. `go mod tidy` may remove the
pin until an implementation imports it.

Observations from earlier native JetStream exploration, retained as caveats
for any future NATS work:

- A late ACK is not a delivery-attempt fence: it can suppress a redelivery
  that another attempt still expects, so at-least-once redelivery is not
  guaranteed by ACK timing alone.
- Delete/recreate identities (consumers, streams, KV buckets) can permit
  stale ACK or CAS operations against a reused name.
- A root-level CAS claim does not fence writes under separate invocation
  keys, and separate KV operations are not multi-key transactions.
- The default KV bucket has no TTL. Conditional revision deletes reject stale
  revisions, but delete markers remain in history and revisions continue.
- Message deduplication survives disconnect/reconnect; its expiry follows the
  stream's configured duplicate window. `MaxAge` must not be shorter than that
  window.
- With `DiscardOld`, stream limits evict older messages; `DiscardNew` rejects
  new publishes. Limit violations return 503/10077.
- Interest retention can drop work when its last consumer is deleted.
  WorkQueue retention keeps unacked work after consumer deletion and rejects
  overlapping durable consumers (400/10100).
- Full settlement and invocation-state safety and liveness, clustered stream
  and KV behavior, and comprehensive fault injection remain unverified. The
  illustrative model also did not prove PostgreSQL DLQ persistence.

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
