# AGENTS.md

Compact repository guide for coding agents. Prefer code, `README.md`, and package
docs when details here disagree. Update this file when architectural boundaries,
invariants, or shared engineering practices change.

Relay is an event-driven app runner (Go 1.27, module `relay`; main package
`./cmd`).
Producers publish to Redis Streams or NATS JetStream, Relay's operational event brokers; Relay
matches events to app handlers and runs them in isolated Docker containers.
`relay start` owns the long-running worker; admin commands communicate with it or
read persistent state.

## Boundaries

- `cmd/main.go` is the sole final error/exit boundary. `internal/cli` builds and
  parses commands and returns errors; `internal/worker` owns lifecycle,
  readiness, control socket, and dependency wiring.
- `deployment` owns source-driven coordinated deployments: the shared desired
  revision, per-node materialization, and per-app activation progress. A
  configured local Git source activates it; there is no mode flag, while an
  invalid/corrupt source config fails startup instead of falling back. It uses
  the existing `git` materialization and reconciler/runtime paths and has no
  leader or executor.
- `config` resolves configuration. `app` owns discovery, validation, model,
  and fingerprinting; source selection policy is separate in `source`. `event`
  matches patterns; `envelope` decodes the transport payload (raw JSON,
  normalized Debezium, schedule claims, tombstones) before matching or
  execution; `runner` dispatches and manages attempts; `invocation` owns the
  broker-neutral invocation lifecycle contract; `processing` and `delivery` own
  the broker-neutral decode/dispatch/disposition path; `broker` owns the
  broker-neutral backend contract the worker composes (shared connection
  lifecycle, group bootstrap, consumer construction, retention trimming,
  settlement inspection, and schedule publication); `broker/redis` is its only
  operational implementation and owns every Redis adapter: key and field grammar,
  consumer-group bootstrap/fencing, retention trimming, settlement inspection,
  the XREADGROUP consumer/recovery loop, ACK/DLQ coordination, the
  invocation-state store with its Lua transitions, consumer readiness/metrics,
  and cluster-wide schedule publication. `broker/nats` is an operational
  transport core (stream/durable bootstrap, readiness,
  event/schedule publication, bounded message acquisition, a KV-backed
  `invocation.State`, an explicit component `Consume` that runs the shared
  processing path with native-redelivery and ack-timing bounds,
  server-confirmed component acknowledgment with durable intent/evidence,
  evidence-based settlement inspection, and resource-generation-scoped delivery
  identity) constructed for `BROKER=nats`: `Open` constructs it directly as the
  broker-neutral backend, and its dispatch reuses the worker's
  shared processing and settlement loops.
- `schedule` owns occurrence identity and semantic validation; `broker/redis`
  owns the Redis publish-if-new adapter; `cron` owns timing, catch-up, and
  durable publication retry. `reconciler` owns reload and service
  convergence, including the Docker health observer that only hints pending
  healthcheck candidates. `runtime` owns Docker integration; language engines
  live in `runtime/python` and `runtime/node`. `state` owns PostgreSQL, including
  the durable dead-letter rows; `observability` owns telemetry.
- `internal/backoff` owns the shared pacing algorithm; callers retain retry
  policy.

## Invariants to preserve

- `/apps` is the source of truth. PostgreSQL is required at worker startup, but
  app state is only a view: it must not drive matching, builds, or reconciliation.
  Post-start state-write failures are non-fatal. Staged Docker build contexts
  live under private temp storage, not `/apps` or state storage.
- `BROKER` is a required, closed selector over operational transports: missing
  or empty is an error before any backend-specific setting is read; `redis` and
  `nats` are the only valid values; there is no default or implicit fallback.
  Redis connection and retention settings are read,
  required, and validated only for the Redis backend, while `DATABASE_URI` and
  `NODE_ID` are required for every operational selection. The worker owns the
  backend lifecycle through `broker.Backend`
  and must not import go-redis. Both backend packages expose
  `Open(cfg Config, logger *slog.Logger) (*Backend, error)` and require an
  explicit non-nil logger. `broker/nats` is an operational backend wired to
  `BROKER=nats`: the worker maps the validated NATS surface through `Open` and
  the returned `Backend`, which directly implements `broker.Backend`. NATS
  initialization creates missing streams and consumers with safe defaults,
  never modifies existing resources, and creates a missing invocation-state
  bucket only when the same startup creates the source stream. If the source
  stream already exists but the bucket is missing, startup fails closed.
  `NATS_URI`, `NATS_STREAM`, `NATS_SUBJECT`, `NATS_CONSUMER`, and
  `NATS_KV_BUCKET` are all required when `BROKER=nats` and have no defaults.
  Invocation-state cleanup uses the shared 48h default
  without reading Redis retention settings: pending state stays durable
  indefinitely and only confirmed settled records expire. There is no fake
  backend, fallback backend, or URI alias. Delivery identity is scoped by the stream and durable-consumer creation
  generation: a reused sequence after a replacement is a new delivery, a bound
  process fails closed when it observes the replacement, and durable state is
  never migrated across generations.
- Delivery is at-least-once; handlers may run again and should be idempotent.
  ACK only after every matched invocation is terminal and required DLQ rows
  are committed to PostgreSQL. Claim transitions are atomic and fenced: an
  ambiguous `TryStart` result must not execute. Rejecting work for capacity
  before claim must not spend an attempt. Event settlement validates complete
  durable invocation coverage through a mandatory typed settlement result:
  atomic refusal returns bounded uncovered terminal exhausted obligations for
  one shared recovery and revalidation pass, while unresolved nonterminal or
  malformed state keeps the delivery pending and is never re-executed during
  recovery. The runner publishes its current matched invocation snapshot
  (active, unavailable, and pending-desired rules); a complete snapshot is
  applied atomically at the final broker settlement boundary to retire complete
  or elapsed unprotected markers for invocations no longer matched, preserving
  protected claims and exhausted obligations, while an incomplete or absent
  snapshot retires nothing. Matching snapshots carry the registry deployment
  generation and a reconciliation-convergence attestation; durable markers
  record the generation that admitted them, and the atomic settlement boundary
  refuses to retire any marker admitted by a newer generation. Every durable
  invocation marker explicitly records generation 0 in standalone mode or a
  positive coordinated generation; missing or malformed generation is invalid
  state, remains preserved, and cannot execute or retire. Coordinated deployments
  additionally hold the shared-mode deployment desired lock across the broker's
  atomic ACK/settlement-authorization commit and verify the snapshot generation
  still equals the shared desired generation, so independent settlements remain
  concurrent while a publication or restoration (which takes the exclusive mode,
  like activation checks) leaves the delivery pending rather than settling from
  a stale snapshot.
- DLQ rows are inserted before the source ACK and marked settled only after a
  confirmed ACK (or reconciliation proves the source delivery is no longer
  pending). Admin removal and retention delete settled rows only.
- Without a configured local Git source, `/apps` stays authoritative with no
  coordination dependency. With one, only the materialized/published Git
  generation authorizes app reconciliation; local `/apps` drift is ignored and
  restored, never published. The shared desired revision is a separate
  PostgreSQL row, never the global app lifecycle row. A node materialization
  commits its complete authorization and applied generation atomically; a later
  failure report never rolls that commit back, and startup does not consume a
  recovered authorization that the local tree cannot prove still matches it.
- Unavailable apps and valid pending generations remain matched and pending;
  availability alone must not cause ACK or DLQ. Keep the old active generation
  serving until its replacement is prepared. A committed active service replica
  that later becomes unhealthy is not replaced for health alone. Committed
  generation and healthcheck retry eligibility are Docker-owned metadata (strictly
  labeled volumes and immutable container labels), never PostgreSQL app state;
  PostgreSQL must not drive matching, builds, or reconciliation.
- Schedule identity is app + stable schedule name + absolute scheduled instant.
  Persist the exact intent to the PostgreSQL outbox before Redis publication;
  the execution descriptor is pinned at the first successful claim
  (`TryStartScheduled`). See `schedule`, `cron`, and `broker/redis` package
  docs for lifecycle details.
- Docker cleanup is restricted to strict Relay ownership labels, never names or
  global pruning. Keep invocation secret values out of Docker config, labels,
  logs, metrics, traces, and state; service environment is the documented
  exception.
- `NODE_ID` is required and is the node's single stable identity: the Redis
  consumer name, the `relay.node_id` container-ownership label, and the
  persisted-stats node key. It must be unique per concurrent node and stable
  across restarts; there is no hostname or generated fallback. `InstanceID` is a
  fresh per-process fencing token, never configured.
- Invocation concurrency, runtime image build concurrency, and worker-global
  warm execution containers are separate limits. Do not conflate their scope or
  backpressure semantics; consult `README.md` and runtime/runner docs.
- Shutdown must join work that can use shared dependencies before closing those
  dependencies.

## Working conventions

- Return wrapped errors (`%w`); do not print or log an error that a caller will
  report. Thread contexts and propagate cancellation. Inject dependencies and
  keep interfaces narrow.
- Use `slog` with fixed messages and structured attributes. Never expose secret
  values or use high-cardinality IDs as metric labels. Comments should explain
  invariants, not narrate code.
- Redis Lua scripts remain embedded with `go:embed` and composed once during
  package initialization. Keep shared preambles cohesive, prefer shallow
  control flow and descriptive identifiers, and preserve atomic validation
  before writes plus exact ownership and numeric-string comparisons. Benchmark
  meaningful hot-path changes.
- Prefer existing abstractions and seams over parallel frameworks. Internal APIs
  and persisted internal state have no compatibility promise unless documented.
- Relay does not require backward compatibility with obsolete configuration,
  storage formats, invocation markers, APIs, or internal protocols unless
  explicitly requested. Remove superseded implementations; do not add legacy
  parsers, compatibility aliases, fallback grammars, or migration logic without
  approval. Keep production code, tests, and documentation aligned with the
  current supported contract while preserving generic malformed-state
  validation and durable delivery safety.
- `relay apps` aliases `relay app ls`.

## Development context

- Code, tests, benchmarks, and the Makefile describe only the current supported
  contract. Do not keep historical development phase labels, private review
  identifiers, one-off comparisons, temporary extracted scripts, or
  development-only variants.
- Benchmarks exercise current production paths and must run from a portable
  source checkout without requiring Git history.
- Lifecycle, execution, and scenario-phase names are domain behavior, not
  development process labels.

## Engineering and testability

Design code for maintainability, reliability, and testability from the start.
Code should be naturally testable without introducing unnecessary abstractions.

- Separate business logic from infrastructure access and lifecycle
  orchestration.
- Core behavior should be unit-testable without PostgreSQL, Redis, Docker,
  networking, or other external services.
- Prefer explicit dependency injection over hidden dependencies and global
  state.
- Introduce small, consumer-owned interfaces only when they represent a
  meaningful boundary or enable useful substitution.
- Depend on behavior rather than concrete infrastructure implementations where
  substitution is genuinely necessary.
- Keep data structures and simple values concrete. Do not introduce interfaces
  for types that do not need behavioral substitution.
- Prefer straightforward constructors with explicit dependencies. Avoid
  redundant constructors, test-only wrappers, and unnecessary initialization.
- Keep orchestration functions focused on wiring, startup, and shutdown.
  Extract business decisions into cohesive, independently testable functions.
- Prefer deterministic tests using lightweight fakes, controlled inputs,
  and explicit clocks where necessary.
- Test observable behavior, including failures, retries, cancellation,
  and concurrency. Avoid tests coupled to implementation details.
- Reserve integration tests for behavior that genuinely requires external
  systems, such as database transactions, ownership fencing, Redis delivery,
  and Docker lifecycle operations.
- Do not introduce abstractions solely to make mocking possible. Choose the
  simplest design that provides meaningful testability.
- Prefer production code that is naturally testable over production code
  modified exclusively for tests.

## Code organization

- Keep functions focused on one responsibility.
- Organize files by cohesive responsibilities, not arbitrary size limits.
- Use consistent naming across packages, files, types, and functions.
- Prefer existing patterns over introducing parallel implementations.
- Remove obsolete wrappers, redundant helpers, and unused abstractions when
  they are no longer needed.
- Avoid mixing infrastructure concerns with business decisions.
- Preserve clear package boundaries and minimize unnecessary dependencies.
- Refactor only what is necessary for the task. Avoid unrelated changes.

## Code comments

- Write comments only when they explain something the code cannot make clear
  on its own.
- Prefer self-explanatory names and simple code over explanatory comments.
- Explain non-obvious decisions, invariants, constraints, and important
  trade-offs when necessary.
- Do not narrate what functions, variables, or individual statements do.
- Avoid redundant comments that merely repeat function or type names.
- Keep comments concise, accurate, and relevant to the current implementation.
- Remove or update comments when the code changes.
- Preserve Go documentation comments where required for exported APIs.

## Change discipline

- Inspect existing implementations, call sites, and tests before editing.
- Understand the relevant invariants and failure scenarios before changing
  concurrency, persistence, or lifecycle behavior.
- Prefer the smallest coherent change that solves the underlying problem.
- Consider testability during implementation, not as a later refactoring task.
- Add or update focused unit tests for behavior changes.
- Do not weaken assertions or remove tests merely to make them pass.
- Preserve existing behavior unless the task explicitly changes its contract.
- Report validation failures accurately, distinguishing existing failures
  from regressions introduced by the change.
- Preserve unrelated working-tree changes.
- Do not create commits unless explicitly requested.

## Documentation guidelines

Public documentation (`README.md` and `docs/`) is written for Relay users and
operators, not for its implementers.

- Document how to install, configure, use, and operate Relay.
- Focus on user-facing behavior, configuration, guarantees, limitations, and
  actionable troubleshooting.
- Explain what Relay does and what users should expect, not how its internals
  implement that behavior.
- Avoid internal algorithms, ownership protocols, implementation-specific
  labels, resource naming, and lifecycle details unless they are necessary for
  an operational task.
- Keep implementation details in code, comments, and tests rather than
  duplicating them in public documentation.
- Avoid repeating explanations across documents. Keep each topic in its most
  relevant document and link to it elsewhere.
- Prefer concise, practical explanations and examples over exhaustive
  descriptions.
- When implementing a feature, update the relevant user-facing documentation
  without documenting every internal change.

If an internal implementation changes without affecting users, public
documentation should generally not need to change. Document operational
requirements and limitations when they affect installation, configuration,
or troubleshooting.

## Validation

- `make fmt`, `make vet`
- `make test` / `make test-unit` (unit-only), `make test-race` (unit race)
- `make test-integration` / `make test-integration-race` (positive
  `integration`-tagged packages, 20m per-package timeout)
- `make test-e2e` / `make test-e2e-race` (positive `e2e`-tagged packages,
  20m per-package timeout), `make test-all` (unit + integration + E2E)
- The optional Compose NATS service backs the operational NATS broker: `make
  ci-local-nats` starts it, `ci-local-nats-test` runs the opt-in `broker/nats`
  transport suite in the CI runner, `ci-local-nats-e2e` runs the real-worker
  NATS E2E in the CI runner, `ci-local-nats-down` stops it, and
  `ci-local-nats-clean` removes it with its volume. Host runs use `make
  test-integration-nats` or `make test-e2e-nats` with an explicit
  `TEST_NATS_URI` and `TEST_DATABASE_URI` (the settlement scenarios persist
  dead-letter rows; the E2E uses Docker and Relay's fixed runtime paths). No
  default test target starts it.
- Focus a test with `go test ./internal/<package> -run '^TestName$'`; add
  `-tags=integration` or `-tags=e2e` when needed. Tagged tests in the physical
  trees focus the same way via `./tests/<integration|e2e>/<area>`.

Unit tests stay beside their implementation. In packages that mix unit and
tagged tests, unit test files use `!integration && !e2e`; shared `_test.go`
helpers remain available to every applicable build. Integration and E2E tests
run from the physical `tests/integration/...` and `tests/e2e/...` trees plus
the explicitly listed white-box integration packages in the Makefile.
Package-local test selection uses build tags and package paths, not filename
suffix discovery. Add a package to that list when a new package-local
integration suite is necessary to preserve private guarantees. New black-box
tests should live under `tests/integration/<area>` or `tests/e2e/<area>` when
that can be done without exposing production internals. The nested
control-network E2E remains in `internal/runtime` and runs in its dedicated
in-container target.
Redis delivery through the runner's fake executor is component integration,
not real-app E2E. Full integration/E2E race runs are available locally and in
the scheduled/manual workflow, not standard PR CI.

Unit tests require Go only. Integration/E2E tests fail rather than skip when
required dependencies are unavailable: PostgreSQL (`TEST_DATABASE_URI`), Redis
(`TEST_REDIS_URI`) for integration, Docker (client uses `FromEnv`) for
Docker-backed suites, plus Node 24, Python 3.14, and Git where needed. Test
connection URIs have no default endpoints; Compose and CI set them explicitly.
The local `ci-local-unit`, `ci-local-python`, and `ci-local-node` targets do not
start Docker-in-Docker or the PostgreSQL/Redis services. Use `ci-local-clean` to
remove only the local CI Compose project's named volumes and cached images.

For behavior and detailed contracts, consult `README.md`, `docs/*.md`, relevant
`internal/*/doc.go` files, `Makefile`, and `.github/workflows/ci.yaml`. In
particular, see the `app`, `source`, `event`, `runner`, `broker/redis`, `schedule`,
`cron`, `runtime`, `reconciler`, and `state` package docs rather than duplicating
their implementation details here.
