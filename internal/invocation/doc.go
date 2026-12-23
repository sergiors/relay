// Package invocation defines Relay's broker-neutral invocation lifecycle
// contract.
//
// The runner consumes this contract from the delivery context so it can decide
// whether to execute a matched invocation and how to account for a claimed
// handler attempt. A broker adapter implements State against its own durable
// invocation state and injects it before dispatching a delivery; this package
// knows nothing about Redis streams, Lua scripts, acknowledgement mechanics, or
// message identifiers.
//
// Matching eligibility is the second broker-neutral input: the processor opens
// a per-delivery scope, the runner records the current matching snapshot
// (including unavailable and pending-desired matches), and the adapter applies
// it atomically at its final settlement boundary to retire durable markers for
// invocations no longer matched. An incomplete or absent snapshot retires
// nothing; protected claims and exhausted obligations are always preserved.
// In coordinated deployments the snapshot also carries its deployment
// generation and convergence attestation, and each durable marker records the
// generation that admitted it: settlement refuses to retire a marker admitted
// by a generation newer than the attested snapshot, so nodes from different
// deployment generations can never cross-authorize retirement.
package invocation
