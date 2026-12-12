package delivery

import "errors"

// ErrSuperseded reports that a broker adapter cannot settle a delivery because
// the ownership scope that produced it is no longer current (for example, the
// consumer group that delivered it was recreated while the handler ran). It is
// not a transport failure: the adapter must leave the delivery pending, and the
// completion must not be attributed to the replayed entry.
var ErrSuperseded = errors.New("delivery superseded by ownership generation change")

// Disposition is the broker-neutral settlement disposition of one logical
// source delivery. It is deliberately richer than a boolean: "not pending" is
// not proof of settlement.
type Disposition uint8

const (
	// Unknown means the broker cannot prove the delivery is resolved: the
	// source body is gone and no acknowledgement receipt proves settlement.
	// Missing data is not settlement, so callers must preserve anything that
	// depends on it. It is the zero value so an uninitialized result is
	// conservative.
	Unknown Disposition = iota
	// Pending means the source still holds the delivery in a consumer group's
	// pending list, so it remains recoverable and must be preserved.
	Pending
	// Unread means the source body still exists but the group has not reached
	// it yet. It will be delivered again, so it is not settled.
	Unread
	// Settled means the source proves the delivery is resolved: the group has
	// passed an extant body, or an acknowledgement receipt proves a now-bodyless
	// delivery was acknowledged.
	Settled
)

// String renders a disposition as a fixed, low-cardinality label suitable for
// logs. Unrecognized values render as "unknown" so a zero or corrupt result is
// never mistaken for settlement.
func (d Disposition) String() string {
	switch d {
	case Pending:
		return "pending"
	case Unread:
		return "unread"
	case Settled:
		return "settled"
	default:
		return "unknown"
	}
}
