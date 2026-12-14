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
make ci-local-nats-test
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
NATS is available separately through `make ci-local-nats`, which starts the
optional JetStream-enabled service and waits for readiness. Its data persists in
the worktree-specific Compose volume; existing test targets do not start it. The
service is not published to the host.
`make ci-local-nats-down` stops only NATS while preserving its data;
`make ci-local-nats-clean` removes only the NATS container and its `nats-data`
volume, preserving PostgreSQL, Redis, and CI caches. The project name defaults to
`relay-ci-<directory>-<path-hash>` and can be overridden with
`CI_LOCAL_PROJECT`. All local CI services and runners use this project, so NATS
and the runner share a network without sharing state across worktrees. The local
CI runner has `TEST_NATS_URI=nats://nats:4222` configured for tests that opt into
NATS.

The NATS capability suite is opt-in and separate from the regular integration
targets. Run it in the worktree-scoped CI runner:

```sh
make ci-local-nats-test
```

That target starts only NATS, then runs `make test-integration-nats` through the
CI runner's `nats` mode with `--no-deps`. The mode runs only the NATS suite as
the `ci` user; it does not start Docker-in-Docker, PostgreSQL, or Redis, and it
does not run a separate `go vet`. It uses the Compose service's
`TEST_NATS_URI=nats://nats:4222`. The suite uses the `integration` and `nats` build
tags, so `make test-integration` never requires NATS. Each run creates uniquely
named streams, consumers, and KV buckets and deletes them on completion.

The spike uses `github.com/nats-io/nats.go v1.53.1` as an experimental,
test-only dependency; no production package imports it. That stable release
supports the pinned NATS 2.11 server and the JetStream API used by the suite,
while avoiding the unrelated dependency upgrades required by the latest release.

To run the host targets directly, provide an explicit reachable endpoint:

```sh
TEST_NATS_URI=nats://host:4222 make test-integration-nats
TEST_NATS_URI=nats://host:4222 make test-integration-nats-race
TEST_NATS_URI=nats://host:4222 make test-integration-nats-restart
```

All three host Make targets fail when `TEST_NATS_URI` is unset; they do not
supply an implicit endpoint.
The race target uses `-race -count=1` with a bounded timeout and is intentionally
not part of the standard integration or full CI targets because NATS is opt-in.
Use the existing `make ci-local-nats-down` and `make ci-local-nats-clean` targets
to stop or remove the Compose-local service.

`test-integration-nats-restart` runs only the restart persistence experiment.
It also requires Docker and starts a uniquely named NATS container and volume
from the pinned `nats:2.11.8-alpine` image. The experiment stages a file-backed
stream, durable consumer, acked and unacked messages, KV value/revision, and a
message-id dedup record, then stops and starts the same container without
removing the volume and verifies all of that state. Cleanup removes only that
unique container and volume. `TEST_NATS_URI` must still be set explicitly; the
shared server is not restarted under the other tests.

The scenarios also include a test-only KV CAS settlement model (with an
explicit evidence TOCTOU demonstration), a consumer aggregate/ack-floor evidence
matrix, delete/recreate stale-handle experiments for consumers, streams, and KV
buckets, and the restart persistence experiment. They test default-bucket
no-TTL and tombstone behavior, dedup persistence across disconnect/reconnect and
expiry within a short window, and bounded stream retention policies. The CAS
model is illustrative, not production-quality: root claim CAS does not fence
per-invocation writes. The suite does not cover process/network fault injection,
clustered stream or KV behavior, destructive KV purge semantics, per-key TTL or
limit markers, or object stores; it remains a capability check, not full
invocation-lifecycle conformance.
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
