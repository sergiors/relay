package redis

import "strings"

// AckReceiptField proves source settlement for DLQ reconciliation. It lives in
// the invocation-state hash and shares its retention, so a missing body without
// this receipt remains unknown.
const AckReceiptField = "__ack_confirmed"

// InvocationStateKey returns the Redis key holding a message's invocation-state
// hash. The key is scoped by stream and group so multiple groups/consumers
// reading the same message ID never collide, and by msgID so each message has
// its own hash. The "relay:" prefix keeps the namespace Relay-owned.
//
// Percent-encoding makes the encoding injective: Redis stream/group names are
// arbitrary strings and colons are legal in them, so raw concatenation could
// alias two distinct (stream, group) pairs onto one key. The ":" separators are
// unambiguous because any literal ":" in a component is escaped as "%3A" (and
// "%" as "%25" so the escape itself cannot be forged by a name containing
// "%3A"). msgID is a Redis stream ID ("<ms>-<seq>", digits and dashes only, as
// reported verbatim by go-redis), so it is safe to leave raw; it is encoded too
// only for uniformity.
func InvocationStateKey(stream, group, msgID string) string {
	return "relay:invocation:" +
		EncodeComponent(stream) + ":" +
		EncodeComponent(group) + ":" +
		EncodeComponent(msgID)
}

// EncodeComponent percent-encodes a single key component so the ":" separators
// in key grammar are unambiguous. Only "%" and ":" need escaping: "%" first so
// a name containing a literal "%3A" cannot be mistaken for an escaped ":".
func EncodeComponent(s string) string {
	s = strings.ReplaceAll(s, "%", "%25")
	return strings.ReplaceAll(s, ":", "%3A")
}

// GroupGenerationKey returns the key holding the opaque fencing token of one
// stream/group ownership generation.
func GroupGenerationKey(stream, group string) string {
	return "relay:stream-group-generation:" +
		EncodeComponent(stream) + ":" + EncodeComponent(group)
}
