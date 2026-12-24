// Package benchmarks is the opt-in broker microbenchmark host for Relay's
// event delivery path.
//
// The benchmark sources are gated by the "benchmark" build tag. The broker
// delivery benchmark drives the fixed baseline workload: one identical
// unmatched JSON event published through the real Redis and NATS adapters and
// settled through the shared processing and settlement path, with a handler
// that mirrors the production runner's unmatched-event behavior. Both brokers
// run 10k and 100k events at buffer 16, one warmup run then three measured
// runs, and report concise medians and correctness. BENCHMARK_DETAIL=1 enables
// per-run evidence and Go profiles under the project-local benchmarks/artifacts
// tree.
//
// The storage lifecycle benchmark measures invocation-state storage rather than
// delivery rate: three repeated cycles at 10k and 100k events against the same
// test-owned Redis stream/group and the same NATS stream, durable consumer, and
// key-value bucket. It reports Redis invocation-key counts, memory, stream
// length/storage, terminal TTL expiry, and production ACKED trimming, plus NATS
// live/terminal records, deletion markers, backing-stream message and byte
// counts, and bounded production cleanup passes with accelerated retention.
// JetStream physical disk is reported as n/a because the server store path is
// not exposed safely through the configured URI. Dedicated guard scenarios
// assert that protected, unsettled, unconfirmed, and not-yet-expired state
// survives cleanup and trimming, and that expired records' deletion markers are
// purged by an exact subject and exclusive sequence without touching newer
// revisions or other keys; deletion markers alone do not imply physical
// reclaim.
//
// The coordinated-settlement benchmark measures the current embedded production
// Redis atomic ACK Lua under PostgreSQL's real shared deployment-desired lock,
// alongside standalone, matching-generation settlement, completed-removal, and
// stale snapshot refusal scenarios, at 1/3/10 completed invocation markers and
// empty matching with concurrency 1/4/8/16/32/64. It is a direct
// settlement-boundary benchmark, not full Worker processing. PostgreSQL pool
// DBStats and isolated lock-hold duration are not exposed by the current State
// API and are reported as unavailable rather than inferred. It requires
// explicit TEST_REDIS_URI and TEST_DATABASE_URI and runs via
// make benchmark-coordinated-settlement.
//
// The runtime benchmark (`make benchmark-runtime`) measures the actual Relay
// binary worker and real Node 24 and Python 3.14 application containers against
// both brokers. It provisions test-owned /apps apps, stream/consumer/KV
// resources, and isolated PostgreSQL schemas per broker/scenario/workload/size,
// leaves default worker settings in place, and reports a separate isolated-event
// workload (one event per run, five measured runs after warm-up) from
// multi-event throughput (three measured runs after warm-up). The bounded
// representative matrix covers distinct app/handler invocation identities with
// single, same-app (3 Node and 3/5 Python I/O fanout, 2 CPU, 3 minimal Node),
// and cross-app (2 minimal/mixed, 3/5/10 I/O fanout, and a 4-app uneven case with
// explicit 10/50/100ms waits plus fixed-iteration CPU) topology, plus a
// simulated-100ms Python sleep and a two-worker scaling case. CPU and mixed work
// use deterministic fixed iteration/data-transformation loops sized from local
// runs (Python 20000/10000 iterations; Node 2000000/1000000 iterations), never
// time-deadline loops. Those sizing runs used different local runtimes (Python
// 3.15/Node 26) than the provisioned Python 3.14/Node 24 containers; container
// handler durations are measured and reported. The matrix is not a full
// Cartesian product: selected fanout sizes use 500 throughput events, uneven uses
// 200, and there is no 10-handler same-app cell or 10k fanout run; the exact
// scope and omitted combinations are in docs/benchmarks.md and the results
// JSON metadata. Every event has unique correlation and every invocation
// callback verifies its distinct app/handler identity. Build, pull, preparation,
// and warm-container cold starts happen before measured windows. Execution
// overlap (maximum concurrent invocations, overlapping invocations, overlap
// pairs) is computed from handler-reported start/end intervals and reported as
// an observation; callback order variants are also observed, never assumed or
// failed. The report and artifacts include per-run and median publish,
// execution/callback, settle, and total durations, events/s, invocation/s,
// settled events/s, isolated latency samples, per-event latency p50/p95/p99,
// handler duration, Relay and broker CPU/memory, app-container resources, failed
// invocations, handler retries, Redis message reclaims, unresolved deliveries,
// and confirmed source settlement. Redis message reclaims are reported per run
// as aggregate redelivery counts and do not alone fail an otherwise correct
// at-least-once workload; the benchmark does not attribute reclaims to unique
// events.
//
// Results are written under benchmarks/artifacts/runtime/<run-id>/ by default:
// results.json (machine-readable) and sibling summary.md (concise
// human-readable), validated before successful exit. BENCHMARK_OUTPUT_DIR
// optionally overrides the artifact base directory; relative paths resolve from
// the module root, and artifacts still land under <override>/<run-id>/.
// Failed runs retain an incomplete results.json and summary.md with per-cell
// status and sanitized failure diagnostics; missing or failed cells are not
// counted as successful. Each cell outcome is also persisted immediately as an
// atomic per-cell checkpoint under <run-id>/checkpoints/ carrying the run ID,
// schema and source metadata, cell identity, status, and result or failure.
// Final export reconciles checkpoints from the current run: only valid complete
// OK checkpoints matching the run and source become measurements, failed
// checkpoints restore failures only, and invalid or mismatched checkpoints are
// rejected. Selected-subtest reruns still write a new run ID and leave
// unselected cells missing; there is no cross-run resume or consolidation, so
// combine partial runs only as separate incomplete evidence or rerun the full
// matrix. The results JSON includes source HEAD when available,
// a deterministic source-tree fingerprint that requires no Git history or
// repository metadata and excludes `.git` metadata, generated benchmark
// artifacts, and the configured output base and all descendant run
// directories from source hashing,
// platform, available CPUs, Docker and PostgreSQL versions (or
// unavailable/null), runtime and broker versions, workload settings, matrix
// scope/omissions, cell coverage, and measurements without URIs, payloads, or
// secrets. It requires Linux root with writable fixed /apps and /run/relay
// paths (each worker child creates a private mount namespace and tmpfs over
// /run/relay for control-socket isolation), Docker, and the three TEST_*
// endpoints; use make ci-local-benchmark-runtime in the scoped CI container,
// where the project bind mount persists default artifacts to
// benchmarks/artifacts/runtime/<run-id>/ and BENCHMARK_RUNTIME_PATTERN and
// BENCHMARK_OUTPUT_DIR are forwarded unchanged.
//
// Connectivity for the delivery and runtime benchmarks comes only from
// TEST_REDIS_URI, TEST_NATS_URI, and TEST_DATABASE_URI; the storage benchmark
// needs only TEST_REDIS_URI and TEST_NATS_URI and uses no database. The runtime
// benchmark also requires the scoped runner's Docker daemon. The only other
// environment inputs are the optional BENCHMARK_DETAIL switch and the runtime
// BENCHMARK_RUNTIME_PATTERN subtest selector and BENCHMARK_OUTPUT_DIR directory
// override; there is no default endpoint and no default target runs any
// benchmark.
//
// Every broker resource is a test-owned unique stream, group, durable
// consumer, or key-value bucket (and, for the delivery and runtime benchmarks,
// an isolated PostgreSQL schema and test-owned app/worker resources); scenario
// cleanup removes exactly those resources and never touches configured
// services, shared volumes, or pre-existing images, and no data is purged or
// resources recreated outside them.
package benchmarks
