# Events

Publish events to the broker selected by `BROKER`:

- **Redis Streams:** Put the payload in the stream entry's `value` field.
- **NATS JetStream:** Publish the payload directly as the message body on
  `NATS_SUBJECT`, without a `value` wrapper.

To force raw event decoding, set the Redis field or NATS header `format` to
`raw`. Trace context (`traceparent`, `tracestate`, and `baggage`) uses Redis
fields or NATS headers when tracing is enabled.

Decoded external events are matched against app rules. Every matching handler
runs as a one-shot function. A rule may target a workflow instead; see
[Workflows](workflows.md). Schedule occurrences use the same stream, but are
dispatched directly to their configured destination; they do not use event
matching. See [Schedules](schedules.md).

## Event formats

### Raw JSON

An ordinary JSON object is delivered to matching rules without normalization.
For example, publish the same event with the CLI for your broker:

```sh
redis-cli XADD events '*' value '{"type":"course.completed","studentId":"123"}'
```

```sh
nats pub "$NATS_SUBJECT" '{"type":"course.completed","studentId":"123"}'
```

Use `format=raw` when an object intentionally resembles a Debezium or schedule
envelope:

```sh
redis-cli XADD events '*' format raw value '{"source":"custom","op":"c"}'
```

Invalid JSON, invalid recognized envelopes, and unknown `format` markers are
sent to the DLQ without running a handler. On Redis this also applies to a
missing or non-string `value` or a non-string `format`.

### Debezium CDC

For Debezium Server's Redis sink, use `extended` format:
`debezium.sink.redis.message.format=extended`. Relay reads the change from
`value`; compact format is not supported. MongoDB and PostgreSQL records may use
schema-enabled or schemaless JSON.

Relay normalizes supported changes to a handler event with the same common fields
for both connectors. The connector-specific name field is `collectionName` for
MongoDB and `tableName` for PostgreSQL. For example, a MongoDB event is:

```json
{
  "collectionName": "users",
  "recordType": "UPDATE",
  "newImage": {},
  "oldImage": null
}
```

The corresponding PostgreSQL event uses `tableName` instead:

```json
{
  "tableName": "users",
  "recordType": "UPDATE",
  "newImage": {},
  "oldImage": null
}
```

`source.collection` (MongoDB) supplies `collectionName`; `source.table`
(PostgreSQL) supplies `tableName`. The other normalized fields are the same.
Operations `c`, `u`, and `d` become `INSERT`, `UPDATE`, and `DELETE`. Snapshot
operation `r` becomes `INSERT`; it represents an existing captured row, not a
new database write. Each document image is an object or `null`; a missing image
remains `null`. Invalid recognized changes are dead-lettered rather than treated
as raw events.

MongoDB Extended JSON values are normalized recursively before matching and
execution:

- A canonical `$oid` becomes a string; other forms remain wrapped.
- `$date` becomes an RFC3339 UTC timestamp.
- Supported numeric wrappers become JSON numbers without silently losing
  precision.
- Decimal and binary values retain their Extended JSON representation. A
  `$timestamp` wrapper is retained while its safe numeric `t`/`i` values may be
  normalized.

Only exact single-key Extended JSON wrappers are converted; objects with
additional fields remain application data. Malformed, out-of-range, or
sub-nanosecond dates are rejected. Decimal values are not converted to floating
point; invalid numeric wrappers remain wrapped. PostgreSQL images are not subject
to MongoDB-specific normalization. Values too large for a safe numeric
conversion remain exact, but numeric matching operators may not match those
values.

A Debezium tombstone is acknowledged without execution when the payload is exactly
the default null-value sentinel `default`. `format=raw` takes precedence, and
custom null-value sentinels are not recognized.

## Event matching

Declare event rules in an app's `template.yaml`. This MongoDB CDC example matches
`collectionName`; for PostgreSQL CDC, use `tableName` in its place:

```yaml
events:
  - handler: events.created.handler
    name: created-user
    pattern:
      recordType: [INSERT]
      collectionName: [users]
    timeout: 20s
    retries: 2
```

`name` is optional and identifies a rule independently of its destination. If
omitted, the effective name is the handler reference, or the workflow reference
for a workflow rule. Explicit names must be unique within the app. Use distinct
names when multiple rules target the same handler or workflow; each matching
rule then has independent retry and completion state. Names are stable across
declaration reordering. Renaming a rule gives it a new identity; an event that
is still pending may be processed again under the new identity, consistent with
Relay's at-least-once delivery guarantee.

A rule may name a `workflow` instead of a `handler`; exactly one destination is
allowed and the workflow must be declared in the same app. See
[Workflows](workflows.md). Workflow execution is not enabled in this release:
matching a workflow destination leaves the event pending rather than
acknowledging it or dispatching the workflow name as a handler.

`timeout` bounds the handler itself (default `6s`, max `15m`), including the
app's lazy imports and initialization once the request is dispatched. Relay
bounds container preparation separately, so a cold start does not consume it
and the invocation's total wall time can exceed `timeout`. See
[Apps](apps.md#timeouts-and-retries) for details.

A pattern is a tree of field conditions. Alternatives in a field's list are
**OR**; sibling fields and nested conditions are **AND**. A bare value means
equality, and nested maps match object fields:

```yaml
pattern:
  newImage:
    status: [COMPLETED, VERIFIED]
    certificate: [{ exists: false }]
    completed_at: [{ gt: "now()-5m" }]
```

Supported operators:

| Operator                 | Meaning                                                       |
| ------------------------ | ------------------------------------------------------------- |
| `prefix`, `suffix`       | String prefix or suffix                                       |
| `exists`                 | Whether the field is present; `null` counts as present        |
| `gt`, `gte`, `lt`, `lte` | Numeric comparison or comparison with a `now()`-relative time |

Temporal operands use `now()` or `now()±duration`, such as `now()-5m`. The
cutoff is evaluated at match time. Event values must be valid RFC3339 strings;
offsets are compared as instants. Missing, null, or invalid date values do not
match. Use `exists: false` to match an absent field; a present `null` field does
not count as absent. See [Apps](apps.md) for the complete template reference.

Unknown operators and invalid pattern structures fail template validation.
Patterns are limited to depth 8 and a canonical JSON size of 4096 Unicode code
points.

Every rule is evaluated independently. Multiple rules may match one event,
including multiple named rules targeting the same handler, and each matching
rule runs once for that delivery. Unmatched events are
acknowledged without retry.

## Execution, retries, and delivery

Relay runs matching handlers sequentially for one message; separate messages may
run concurrently, subject to worker and app concurrency limits. Handler output
is available through Docker container logs.

Delivery is **at least once**, not exactly once. A handler may run again after a
crash, so handlers that cause side effects should be idempotent. Relay
acknowledges a message only after every matched invocation is terminal: it
succeeded or was dead-lettered after exhausting its retry budget.

If the Redis consumer group is lost, Relay recreates it at ID 0 when it next
observes the loss and replays the entries still present in the stream. The lost
pending list cannot be recovered, so messages Relay had already read can run
again, and an entry whose body was already trimmed cannot be recovered at all.
Relay reports itself not ready while that recovery is outstanding and resumes
only after normal consumption succeeds. See
[Operations](operations.md#redis-recovery-and-reliability) for the operational
details.

JetStream uses a durable consumer to redeliver unacknowledged messages. If a
running worker detects that its stream or durable consumer was replaced, it
stops consuming and must be restarted. See
[NATS recovery and limitations](operations.md#nats-recovery-and-limitations).

`retries` is the number of additional attempts (default `4`, maximum `100`).
Backoff is fixed at 1m, 2m, 5m, then 10m for later retries. Events remain
pending while an app is unavailable, a handler is running or in backoff, or
execution capacity is unavailable. Capacity rejections do not consume a retry.
Redis reclaims pending messages for recovery after about one minute; JetStream
redelivers after the consumer's acknowledgment window. Neither mechanism
shortens handler backoff. See [Configuration](configuration.md)
for concurrency and buffer limits.

## Size limit

`MAX_EVENT_BYTES` (default `256KiB`, maximum `1MiB`) limits the Redis `value`
or NATS message body.
Oversized messages are dead-lettered before decoding or execution, with a bounded
diagnostic summary instead of the full payload. The setting limits the message
body after broker delivery; it does not limit transport overhead. See
[Configuration](configuration.md#event-size-limit).

## Dead-letter queue

Relay stores dead letters durably in PostgreSQL before acknowledging their
source message. A row is written per exhausted invocation. Malformed and
oversized messages cannot be replayed. Relay keeps rows unsettled until it
confirms the acknowledgment or verifies settlement with the source broker.
A missing message alone is not proof. Only settled rows can be removed or expired.

For replayable rows, inspection preserves the original payload. Replay uses the logical handler
input: normalized Debezium event, unchanged raw event, or schedule handler
payload. Replay is also at least once; keep handlers idempotent. See
[CLI](cli.md#relay-dlq) for inspection, replay, and
removal commands, and [Operations](operations.md#dlq-controls) for recovery
guarantees.
