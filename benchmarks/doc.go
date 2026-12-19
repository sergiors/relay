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
// Connectivity for the delivery benchmark comes only from TEST_REDIS_URI,
// TEST_NATS_URI, and TEST_DATABASE_URI; the storage benchmark needs only
// TEST_REDIS_URI and TEST_NATS_URI and uses no database. There is no other
// environment input except the optional BENCHMARK_DETAIL switch, no default
// endpoint, and no default target runs either benchmark.
//
// Every broker resource is a test-owned unique stream, group, durable
// consumer, or key-value bucket (and, for the delivery benchmark, an isolated
// PostgreSQL schema); scenario cleanup removes exactly those resources and
// never touches configured services, shared volumes, or images, and no data
// is purged or resources recreated outside them.
package benchmarks
