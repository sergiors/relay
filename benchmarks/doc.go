// Package benchmarks is the opt-in broker microbenchmark host for Relay's
// event delivery path.
//
// broker_test.go, behind the "benchmark" build tag, drives the fixed baseline
// workload: one identical unmatched JSON event published through the real Redis
// and NATS adapters and settled through the shared processing and settlement
// path, with a handler that mirrors the production runner's unmatched-event
// behavior. Both brokers run 10k and 100k events at buffer 16, one warmup run
// then three measured runs, and report concise medians and correctness.
// BENCHMARK_DETAIL=1 enables per-run evidence and Go profiles under the
// project-local benchmarks/artifacts tree.
//
// Connectivity comes only from TEST_REDIS_URI, TEST_NATS_URI, and
// TEST_DATABASE_URI; there is no other environment input except the optional
// BENCHMARK_DETAIL switch, no default endpoint, and no default target runs it.
//
// Every broker resource is a test-owned unique stream, group, durable
// consumer, or key-value bucket in an isolated PostgreSQL schema; scenario
// cleanup removes exactly those resources and never touches configured
// services, shared volumes, or images.
package benchmarks
