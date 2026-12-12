// Package delivery defines the broker-neutral settlement disposition of one
// logical source delivery and the delivery-attempt context used to attribute
// retries.
//
// It deliberately contains no broker client, command, or interface: each broker
// adapter translates its own delivery state into a Disposition, and consuming
// packages declare the narrow inspection interface they need. This keeps DLQ
// settlement reconciliation independent of the broker that produced the
// delivery while preserving the conservative rule that only a provably settled
// delivery may settle durable dead-letter state.
package delivery
