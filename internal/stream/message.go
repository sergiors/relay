package stream

import (
	"github.com/redis/go-redis/v9"

	"relay/internal/delivery"
)

// deliveryFromRedis translates one Redis stream entry into the broker-neutral
// message the shared processing path consumes. It extracts only the transport
// fields Relay interprets: `value`, optional `format`, and the flat trace
// headers. A nil Values map (a PEL entry whose body was trimmed or deleted)
// stays a missing body, while a present but empty map stays present so the
// shared path rejects it as malformed rather than treating it as data loss.
func deliveryFromRedis(msg redis.XMessage) delivery.Message {
	if msg.Values == nil {
		return delivery.Message{ID: msg.ID}
	}
	return delivery.Message{
		ID:           msg.ID,
		Body:         delivery.BodyPresent,
		Value:        redisField(msg.Values, "value"),
		Format:       redisField(msg.Values, "format"),
		TraceCarrier: traceCarrierFromMessage(msg.Values),
	}
}

// redisField maps one Redis entry field to its typed neutral state. A present
// non-string field is malformed input, not a missing field.
func redisField(values map[string]any, name string) delivery.Field {
	raw, ok := values[name]
	if !ok {
		return delivery.Field{State: delivery.FieldMissing}
	}
	text, ok := raw.(string)
	if !ok {
		return delivery.Field{State: delivery.FieldMalformed}
	}
	return delivery.Field{State: delivery.FieldString, Text: text}
}
