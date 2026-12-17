// Package benchmarks is the opt-in broker microbenchmark host for Relay's
// event delivery path.
//
// broker_test.go, behind the "benchmark" build tag, drives a fixed workload:
// one identical unmatched JSON event published through the real Redis and NATS
// adapters and settled through the shared processing and settlement path, with
// a handler that mirrors the production runner's unmatched-event behavior
// (one-time ClaimClassification, events_received/events_unmatched counters,
// nil result). Each broker runs 1k, 10k, and 100k events per run at buffer 16
// plus a 10k buffering sweep at 16/32/64 on both brokers (NATS under WorkQueue
// retention); every scenario performs one warmup run then three measured runs
// and reports medians in a comparison table.
//
// Connectivity comes only from TEST_REDIS_URI, TEST_NATS_URI, and
// TEST_DATABASE_URI (make benchmark-broker guards them); there is no other
// environment input, no default endpoint, and no default target runs it.
// Per run the harness asserts exact handler and classification counts, an
// empty Redis PEL or a NATS consumer with zero pending/ack-pending over a
// drained WorkQueue stream, sampled production inspection reporting Settled,
// zero dead-letter rows, and persistence deltas for invocation-state records
// and PostgreSQL rows. Evidence per run: Redis INFO commandstats/CPU deltas
// and sampled memory peaks, NATS /varz samples when reachable, PostgreSQL
// settlement-mark
// counts and elapsed time through a test-only counting dlq.Store wrapper,
// Go memstats/getrusage, and standard Go profiles (one CPU profile per
// measured run; heap, allocs, and block profiles at the end) written to a
// unique directory under os.TempDir() together with summary.md.
//
// Every broker resource is a test-owned unique stream, group, durable
// consumer, or key-value bucket in an isolated PostgreSQL schema; scenario
// cleanup removes exactly those resources and never touches configured
// services, shared volumes, or images.
package benchmarks
