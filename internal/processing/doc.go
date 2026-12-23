// Package processing owns the broker-neutral orchestration of one source
// delivery: decoding the envelope, selecting the dispatch path, classifying the
// handler outcome, and choosing whether the delivery is settled, left pending,
// or dead-lettered.
//
// It deliberately contains no broker client, command, acknowledgement mechanic,
// or durable invocation state. A broker adapter implements Coordinator to
// perform the operations specific to its transport: preparing and injecting
// invocation state, invoking a handler with adapter-owned telemetry, atomically
// acknowledging a delivery against its ownership generation, committing dead
// letters before the acknowledgement, and clearing a bodyless source reference.
//
// The orchestration preserves the adapter's guarantees rather than weakening
// them: it never settles a delivery before the handler succeeds or every
// required dead letter is committed, and it leaves a delivery pending whenever
// the outcome is unresolved.
//
// Event settlement uses a mandatory typed Settlement result: an adapter's
// atomic settlement refusal returns bounded uncovered canonical exhausted
// obligations (for example for removed apps or handlers) without writing or
// acknowledging. The processor merges them with any attributed exhaustion,
// persists the required dead letters, and performs one revalidated settlement
// attempt using the latest durable state. Conflicting attempts or an oversized
// aggregate are refused, unresolved noncanonical or malformed state keeps the
// delivery pending, and recovery never executes a handler.
//
// Matching eligibility: the processor installs a per-delivery context scope and
// the runner records the current matching snapshot into it (active, unavailable,
// and pending-desired matches). The adapter reads that snapshot at settlement
// and atomically retires markers for invocations no longer matched, while
// incomplete or absent snapshots retire nothing and protected claims and
// exhausted obligations remain mandatory. The snapshot carries the deployment
// generation and its convergence attestation; marker admission generations are
// compared inside the adapter's atomic settlement so a stale deployment
// generation cannot retire a marker admitted by a newer one. A recorded
// incomplete or unattested snapshot also leaves the event delivery pending
// without settlement, so a fresh delivery cannot be acknowledged from a
// generation whose matching view is not yet complete. When a broker settlement
// fence is configured, the adapter revalidates the snapshot generation against
// the shared desired revision while its atomic settlement commit runs, so a
// publication advancing or restoring configuration cannot race a stale
// snapshot's retirement.
package processing
