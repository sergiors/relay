// Package redis owns the concrete Redis adapters that are separable from
// Relay's stream consumer and invocation lifecycle.
//
// It owns:
//   - consumer-group bootstrap and generation fencing (stream/group names are
//     percent-encoded into the shared key grammar);
//   - read-only settlement disposition inspection for DLQ reconciliation;
//   - source-stream retention trimming guarded by the Relay consumer group's
//     existence;
//   - the Redis key and field grammar those adapters share with the stream
//     consumer.
//
// It deliberately does NOT own the XREADGROUP consumer, reclaim loop, ACK
// scripts, or invocation-state lifecycle store. Those remain in
// internal/stream until their per-message state and in-package lifecycle tests
// can move with them; this is a staged boundary, not a second broker
// implementation. internal/stream and internal/worker consume these adapters;
// no script or key grammar is duplicated there.
//
// Lua script bodies, arguments, result shapes, key formats, and
// lifecycle/settlement/retention semantics are preserved exactly.
package redis
