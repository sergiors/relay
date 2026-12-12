// Package invocation defines Relay's broker-neutral invocation lifecycle
// contract.
//
// The runner consumes this contract from the delivery context so it can decide
// whether to execute a matched invocation and how to account for a claimed
// handler attempt. A broker adapter implements State against its own durable
// invocation state and injects it before dispatching a delivery; this package
// knows nothing about Redis streams, Lua scripts, acknowledgement mechanics, or
// message identifiers.
package invocation
