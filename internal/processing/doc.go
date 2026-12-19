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
package processing
