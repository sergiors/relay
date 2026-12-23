package redis

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/redis/go-redis/v9"

	"relay/internal/delivery"
)

// DeliveryState is the Redis adapter's name for the broker-neutral disposition
// defined by internal/delivery. The Redis inspector translates its atomic
// script result into this type, so settlement reconciliation depends only on
// the neutral type.
type DeliveryState = delivery.Disposition

const (
	// DeliveryUnknown means the body is gone and no ACK receipt proves
	// settlement. Missing data is not settlement, so the caller must preserve
	// anything that depends on it. It is the zero value so an uninitialized
	// result is conservative.
	DeliveryUnknown = delivery.Unknown
	// DeliveryPending means the message is still in the exact source group's
	// PEL (under any consumer, including a dangling reference whose body was
	// deleted). It remains recoverable and must be preserved.
	DeliveryPending = delivery.Pending
	// DeliveryUnread means the entry body exists but the group has not reached
	// it yet (its last-delivered ID is before the message). It will be
	// delivered again, so it is not settled.
	DeliveryUnread = delivery.Unread
	// DeliverySettled means the group's last-delivered ID proves it passed a
	// body that still exists, or an ACK receipt proves a now-bodyless delivery
	// was acknowledged.
	DeliverySettled = delivery.Settled
)

//go:embed lua/delivery_inspect.lua
var deliveryInspectLua string

// deliveryInspectScript answers, atomically, where one message ID stands in one
// consumer group. It verifies the stream exists and is a stream, finds the
// exact group and its last-delivered ID, checks the exact PEL entry and source
// body, and reads the per-delivery ACK receipt when the body is gone. IDs are
// compared component-wise by digit length then lexicographically (canonical
// decimals), never as whole strings or lossy numbers.
//
// Returned status: 1 pending, 2 unread, 3 settled, 4 unknown. A confirmed
// missing stream/group is a NOGROUP error reply (the caller preserves rows);
// WRONGTYPE, ACL, protocol, and other Redis errors stay generic errors and are
// never reported as settled.
//
// KEYS[1] = source stream; KEYS[2] = invocation-state hash;
// ARGV[1] = group, ARGV[2] = message ID, ARGV[3] = ACK receipt field.
var deliveryInspectScript = redis.NewScript(luaStreamHelpers + deliveryInspectLua)

// DeliveryInspector answers the broker question settlement reconciliation
// needs: is one logical source delivery still recoverable from its consumer
// group, already settled, not yet delivered, or unknown? It is a read-only
// Redis adapter owned by this package; the PostgreSQL DLQ store never performs
// broker I/O.
type DeliveryInspector struct {
	client *redis.Client
}

// NewDeliveryInspector builds the reconciliation adapter for client. A nil
// client makes every query fail, so reconciliation preserves unsettled rows.
func NewDeliveryInspector(client *redis.Client) *DeliveryInspector {
	return &DeliveryInspector{client: client}
}

// Inspect reports the exact disposition of messageID for the source stream and
// group. It performs one atomic read-only script, so the stream/group
// existence, the PEL entry, the source entry, and the group's last-delivered
// ID are observed consistently.
//
// Any error — a confirmed NOGROUP, an unavailable stream, a wrong-type key, or
// another Redis failure — is returned so the caller preserves anything that
// depends on the answer. Ambiguity is never reported as DeliverySettled.
func (i *DeliveryInspector) Inspect(
	ctx context.Context,
	source,
	group,
	messageID string,
) (delivery.Disposition, error) {
	if i == nil || i.client == nil {
		return delivery.Unknown, fmt.Errorf("delivery inspector: Redis client is not configured")
	}
	if source == "" || group == "" || messageID == "" {
		return delivery.Unknown, fmt.Errorf("delivery inspector: incomplete source delivery identity")
	}
	status, err := deliveryInspectScript.Run(ctx, i.client,
		[]string{source, InvocationStateKey(source, group, messageID)},
		group, messageID, AckReceiptField).Int64()
	if err != nil {
		return delivery.Unknown, fmt.Errorf("inspect source delivery %s/%s/%s: %w",
			source, group, messageID, err)
	}
	switch status {
	case 1:
		return delivery.Pending, nil
	case 2:
		return delivery.Unread, nil
	case 3:
		return delivery.Settled, nil
	case 4:
		return delivery.Unknown, nil
	default:
		return delivery.Unknown, fmt.Errorf(
			"delivery inspector: unexpected status %d for %s/%s/%s",
			status, source, group, messageID)
	}
}

// Pending reports whether messageID is still in the exact source group's PEL.
// It is the boolean view used by callers that genuinely only need PEL
// membership (not settlement); reconciliation must use Inspect, because "not
// pending" can mean unread or unknown and only DeliverySettled is safe to
// settle.
//
// Any Redis error is returned so the caller preserves its rows.
func (i *DeliveryInspector) Pending(
	ctx context.Context,
	source,
	group,
	messageID string,
) (bool, error) {
	state, err := i.Inspect(ctx, source, group, messageID)
	if err != nil {
		return false, err
	}
	return state == DeliveryPending, nil
}
