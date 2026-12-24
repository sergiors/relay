# Benchmarks

Relay's opt-in benchmarks measure different parts of delivery and execution;
their results are not interchangeable. `benchmark-broker` compares Redis and
NATS delivery, `benchmark-storage` measures state retention and cleanup,
`benchmark-redis-settlement` and `benchmark-coordinated-settlement` measure
Redis settlement costs, and `benchmark-runtime` exercises the real worker and
app containers. Results are workload measurements, not universal deployment
claims.

## Prerequisites and commands

Benchmark tests require the `benchmark` build tag and are excluded from default
test targets. Make targets require explicit endpoints; none have default test
URIs.

| Target                             | Required environment                                   | Additional requirements                                                                   |
| ---------------------------------- | ------------------------------------------------------ | ----------------------------------------------------------------------------------------- |
| `benchmark-broker`                 | `TEST_REDIS_URI`, `TEST_NATS_URI`, `TEST_DATABASE_URI` | Reachable Redis, NATS, PostgreSQL                                                         |
| `benchmark-storage`                | `TEST_REDIS_URI`, `TEST_NATS_URI`                      | Reachable Redis and NATS                                                                  |
| `benchmark-redis-settlement`       | `TEST_REDIS_URI`                                       | Reachable Redis                                                                           |
| `benchmark-coordinated-settlement` | `TEST_REDIS_URI`, `TEST_DATABASE_URI`                  | Reachable Redis and PostgreSQL                                                            |
| `benchmark-runtime`                | `TEST_REDIS_URI`, `TEST_NATS_URI`, `TEST_DATABASE_URI` | Linux root, Docker, writable `/apps` and `/run/relay`, Node 24 and Python 3.14 app images |

The runtime benchmark requires Linux root because each child worker uses a
private mount namespace and tmpfs mount to isolate `/run/relay`. The simplest
invocation is:

```sh
make ci-local-benchmark-runtime
```

This CI target starts PostgreSQL, Redis, and NATS, then runs the benchmark as
root inside its isolated Docker-in-Docker (DinD) CI container. For direct runs,
provide all three `TEST_*` variables explicitly. Other benchmark targets can be
run individually:

```sh
make benchmark-broker
make benchmark-storage
make benchmark-redis-settlement
make benchmark-coordinated-settlement
make benchmark-runtime
```

## Runtime benchmark

`benchmark-runtime` runs one Relay binary with real Node 24 and Python 3.14
apps against Redis and NATS. It reports isolated-event latency separately from
multi-event throughput. Each cell has one excluded warm-up; isolated-event
cells then have five measured one-event runs, while throughput cells have three
measured runs per size. Throughput warm-up is capped at 1,000 events. Build,
image pulls, worker/app preparation, and container cold starts are outside the
measured windows; measurements use prepared warm containers. Runtime worker and
app concurrency and resource limits are reported with each artifact.

The bounded workload matrix includes pure Node I/O with three matching handlers
in one app, Python same-app I/O with three or five handlers, and Python
cross-app I/O with three, five, or ten apps. I/O fan-out throughput cells use
500 events. There is no ten-handler same-app I/O cell.

`BENCHMARK_RUNTIME_PATTERN` selects Go subtests using `-run`; it defaults to
`^TestRuntimeBenchmark$`, which runs the full matrix. Make forwards the
selection through the CI target unchanged. For example, run only the Redis
isolated-event subtest for the five-app Python cross-app I/O scenario:

```sh
BENCHMARK_RUNTIME_PATTERN='^TestRuntimeBenchmark$/^cross-app-io-5-python$/^redis_isolated$' \
  make ci-local-benchmark-runtime
```

Selected runs still write the normal artifact format, but omitted cells are
missing rather than zero. Treat such artifacts as incomplete and do not compare
their summaries as though they represented the full matrix.

### Reading runtime measurements

The throughput table distinguishes three rates:

- **Published events/s** is the number of source events divided by the publish
  window.
- **Completed invocations/s** is the expected event × matching-handler count
  divided by the window from phase start through the final expected callback.
- **Settled events/s** is confirmed source events (requested events minus
  unresolved deliveries, bounded to zero) divided by the full window through
  confirmed source settlement; unknown settlement counts contribute zero.

Publishing is sequential and may overlap worker execution. Per-event latency
is measured from that event's publish issue time to its final expected handler
callback. “Handler work” is the duration reported by the handler before its
callback; “Relay handler mean” is separately calculated from the worker's
`relay_handler_duration_seconds` metrics delta. Neither is the end-to-end event
latency.

Settlement time starts at the final expected callback and ends when the
benchmark observes confirmed settlement. Redis is settled when the consumer
group pending entries and lag are zero; NATS requires zero pending and
ack-pending consumer messages and zero messages in the WorkQueue stream. The
harness checks settlement every 25 ms, so observed completion is quantized by
that polling cadence (plus query latency).

Handler-reported start/end timestamps are used to observe valid intervals,
maximum concurrent invocations, overlaps, and overlap pairs. Callback arrival
order differences from configured app/handler order are reported as
observations, not correctness failures. Resource sampling occurs within the
measured window: Relay CPU/RSS every 100 ms and app container CPU/memory every
1 s. Broker resource values include the harness's polling overhead.

Redis message reclaims (redeliveries of pending stream messages) and handler
retries are reported per run as aggregate worker metric counts. Nonzero message
reclaims are reported but do not by themselves fail an otherwise correct
at-least-once workload; the benchmark does not attribute reclaims to unique
events. Handler failures, handler retries, dead-letter entries, PostgreSQL DLQ
rows, and settlement/backlog checks remain strict correctness assertions.

Latency percentiles summarize samples within a run or across the five
isolated-event runs, as indicated by the table. Small sample counts limit the
meaning of tail percentiles: one-event samples, in particular, cannot support a
stable p95 or p99 interpretation. Prefer the sample count and individual
latencies alongside percentiles, and avoid treating close results as
meaningfully different.

## Other benchmark workloads

- `benchmark-broker` compares Redis and NATS on unmatched events, including
  classification, callbacks, pending work, settlement inspection, and
  dead-letter state. Its settlement completion polling is 200 ms; probe
  overhead is part of the window.
- `benchmark-storage` compares Redis terminal-state expiry and ACK-aware stream
  trimming with NATS invocation-state cleanup.
- `benchmark-redis-settlement` measures the production Redis settlement script
  across marker cardinalities and sequential/concurrent settlement patterns.
- `benchmark-coordinated-settlement` measures direct Redis settlement calls
  with the PostgreSQL shared deployment lock; its single-run cells are not
  medians and it does not measure full worker processing.

## Results and troubleshooting

Runtime artifacts default to
`benchmarks/artifacts/runtime/<run-id>/{results.json,summary.md}`. The run ID
uses a UTC timestamp and adds a numeric suffix if that directory already
exists. `BENCHMARK_OUTPUT_DIR` optionally overrides the output **directory
base**; relative values resolve from the module root, and the run-ID directory
is created beneath that base. The CI Compose project mount retains the default
artifacts after the temporary runner exits. Output files are mode `0644`;
ownership is best-effort adopted from the project root so host users can read
files produced by the root CI container.

Each run directory may also contain `checkpoints/`, holding per-cell
recoverable evidence for that run. Checkpoints are scoped to the current run
only: they are not resumed into, reused by, or merged with another run.

JSON contains machine-readable results; Markdown is the human-readable report.
Keep the command and non-secret environment details with results, and compare
only materially similar hosts, service versions, daemon configuration, and
workloads.

- **Registry or DinD startup failure:** confirm the CI runner can reach its
  configured image registry and start its private Docker daemon; use the scoped
  `ci-local-benchmark-runtime` target rather than host Docker for the full
  Linux/root setup.
- **Callback timeout:** check that workload containers can reach the callback
  listener and that the host/network permits the benchmark's callback route.
- **Unresolved deliveries:** inspect the reported Redis pending/lag or NATS
  pending/ack-pending/stream counts; the run is not correct until settlement is
  confirmed.
- **Slow or failed fan-out:** check worker/app concurrency and resource
  saturation; each event may require several distinct invocations, and
  available capacity bounds progress.
- **Artifact permission trouble:** verify the chosen output base is writable
  and that the project-root ownership can be applied on the mounted filesystem;
  ownership adjustment is best-effort, but artifact writes and file modes are
  required.
