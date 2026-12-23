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
// resources, and isolated PostgreSQL schemas per broker/scenario/size, leaves
// default worker settings in place, and reports one excluded warm-up plus three
// measured runs per cell; build, pull, preparation, and warm-container cold
// starts happen before measured windows. The fixed matrix covers minimal Python and Node,
// explicit ~100ms simulated Python work, three sequential matching Node
// handlers, and a two-worker minimal Python scaling case at 1k events, plus 10k
// events for minimal Python and Node. It reports medians and individual runs for
// publish, execution/callback, settle, and total durations, events/s,
// invocation/s, settled events/s, per-event latency p50/p95/p99, handler
// duration, Relay and broker CPU/memory, app-container resources, failed
// invocations, unresolved deliveries, and confirmed source settlement. It
// requires Linux root with /apps and /run/relay, Docker, and the three TEST_*
// endpoints; use make ci-local-benchmark-runtime in the scoped CI container.
//
// Connectivity for the delivery and runtime benchmarks comes only from
// TEST_REDIS_URI, TEST_NATS_URI, and TEST_DATABASE_URI; the storage benchmark
// needs only TEST_REDIS_URI and TEST_NATS_URI and uses no database. The runtime
// benchmark also requires the scoped runner's Docker daemon. There is no other
// environment input except the optional BENCHMARK_DETAIL switch, no default
// endpoint, and no default target runs any benchmark.
//
// Every broker resource is a test-owned unique stream, group, durable
// consumer, or key-value bucket (and, for the delivery and runtime benchmarks,
// an isolated PostgreSQL schema and test-owned app/worker resources); scenario
// cleanup removes exactly those resources and never touches configured
// services, shared volumes, or pre-existing images, and no data is purged or
// resources recreated outside them.
package benchmarks
