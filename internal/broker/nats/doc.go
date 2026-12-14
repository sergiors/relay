// Package nats implements Relay's broker-neutral contract over NATS JetStream.
//
// This is the transport core only. A Backend owns one NATS connection, the
// source stream, and one durable pull consumer. It can bootstrap the stream and
// consumer, acquire raw envelopes without settling workload, report live
// readiness, and publish events and schedule occurrences.
//
// The stream uses WorkQueue retention with file storage, unlimited message
// count, byte, and age limits, and DiscardNew. When the stream is full, publish
// backpressure/errors are preferred over evicting unresolved messages.
// MaxMsgsPerSubject is unlimited. The shared durable consumer pins
// MaxAckPending=1000 across all nodes, AckWait=30s, and MaxDeliver=-1; unresolved
// messages are neither expired nor dropped by Relay.
//
// nats.go reconnects indefinitely (MaxReconnects=-1), waiting 2s plus its
// default jitter (100ms without TLS, 1s with TLS). There is no second
// application retry loop. Connection-ready and stream/consumer resource-ready
// are separate conditions.
//
// Deliberately NOT implemented here, and therefore not claimed as complete:
//
//   - invocation state and per-invocation claim fencing;
//   - settlement inspection (NewDeliveryInspector reports
//     ErrSettlementInspectionUnsupported instead of guessing);
//   - dead-letter routing for handler exhaustion or malformed envelopes;
//   - application-level retention trimming (JetStream stream limits own
//     retention, so NewTrimmer is a native no-op).
//
// The NATS message body is the Relay envelope value itself (the JSON event,
// Debezium change, tombstone sentinel, or schedule envelope). There is no Redis
// field map, so an optional "format" header carries the envelope format marker
// and the trace headers carry W3C trace context directly.
//
// The consumer intentionally performs acquisition only: it exposes no
// acknowledgment handle and never dispatches, acknowledges, or negatively
// acknowledges workload. Acquired messages remain pending and are redelivered
// by JetStream after the ack window. The worker does not construct this backend;
// BROKER=nats remains a fail-fast configuration error.
package nats
