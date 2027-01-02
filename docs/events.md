# Events

Relay reads messages from the configured Redis Stream. Put the JSON object in
`value`; unrelated fields do not affect envelope decoding or event matching.
`format=raw` is optional and forces a message to be treated as a raw event.
Trace context fields (`traceparent`, `tracestate`, and `baggage`) are used for
distributed tracing when tracing is enabled.

Decoded external events are matched against app rules. Every matching handler
runs as a one-shot function. Schedule occurrences use the same stream, but are
dispatched directly to their configured handler; they do not use event matching.
See [Schedules](schedules.md).

## Event formats

### Raw JSON

An ordinary JSON object in `value` is delivered to matching rules without
normalization. For example:

```sh
redis-cli XADD events '*' value '{"type":"course.completed","studentId":"123"}'
```

Use `format=raw` when an object intentionally resembles a Debezium or schedule
envelope:

```sh
redis-cli XADD events '*' format raw value '{"source":"custom","op":"c"}'
```

The value must be a JSON object. Missing or non-string `value` fields,
non-string or unknown `format` markers, invalid JSON, and invalid recognized
envelopes are sent to the DLQ without running a handler.

### Debezium CDC

Use Debezium Server's Redis sink in `extended` format:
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

A Debezium tombstone is acknowledged without execution when `value` is exactly
the default null-value sentinel `default`. `format=raw` takes precedence, and
custom null-value sentinels are not recognized.

## Event matching

Declare event rules in an app's `template.yaml`. This MongoDB CDC example matches
`collectionName`; for PostgreSQL CDC, use `tableName` in its place:

```yaml
events:
  - handler: events.created.handler
    pattern:
      recordType: [INSERT]
      collectionName: [users]
    timeout: 20s
    retries: 2
```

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

Every rule is evaluated independently. Multiple rules may match one event, and
each matching handler runs once for that delivery. Unmatched events are
acknowledged without retry.

## Execution, retries, and delivery

Relay may execute matching handlers concurrently for one message. The number
executing at once is bounded by the existing per-worker invocation limit and
each app's per-worker `concurrency` limit; worker capacity is shared with other
work. There is no guaranteed start, execution, or completion order between
matching handlers.

For example, one `order.paid` event could match independent handlers for
enrollment creation, invoice processing, search indexing, and notification
delivery. Eligible handlers may overlap, subject to the worker and per-app
limits. Do not rely on sibling order or assume their external side effects are
transactionally atomic.
Handler output is available through Docker container logs.

Each invocation has its own timeout and retry budget. A handler failure does not
cancel its other matching handlers; successful siblings remain successful and
are not rerun just because another sibling needs a retry. Relay settles the event
only after all matched invocations are terminal: each succeeded or was
dead-lettered after exhausting its retry budget. Delivery is **at least once**,
not exactly once: an invocation may run again after a crash or uncertain
settlement, so handlers that cause side effects should be idempotent.
Matched handlers are independent; Relay does not make their external side effects
atomic. A retryable or unresolved sibling keeps the source delivery pending even
when another sibling has succeeded.

Applications that relied on matching handlers running sequentially to coordinate
side effects must add their own coordination or combine the dependent work in one
handler. Concurrent execution provides no ordering guarantee.

If the Redis consumer group is lost, Relay recreates it at ID 0 when it next
observes the loss and replays the entries still present in the stream. The lost
pending list cannot be recovered, so messages Relay had already read can run
again, and an entry whose body was already trimmed cannot be recovered at all.
Relay reports itself not ready while that recovery is outstanding and resumes
only after normal consumption succeeds. See
[Operations](operations.md#redis-recovery-and-reliability) for the operational
details.

`retries` is the number of additional attempts (default `4`, maximum `100`).
Backoff is fixed at 1m, 2m, 5m, then 10m for later retries. Events remain
pending while an app is unavailable, a handler is running or in backoff, or
execution capacity is unavailable. Capacity rejections do not consume a retry.
Pending messages are reclaimed for recovery after about one minute; reclaim is a
recovery backstop, not the retry timer. See [Configuration](configuration.md)
for concurrency and buffer limits.

`MAX_CONCURRENT_INVOCATIONS`, app `concurrency`, `MAX_BUFFERED_EVENTS`, and
`MAX_WARM_CONTAINERS` are separate worker-local bounds. The buffer is the
maximum number of deliveries held locally at the broker consumer boundary, not
the Redis consumer group's pending-list backlog. With NATS, Relay does not
currently expose a matching pending/backlog gauge. Relay reuses compatible idle
containers and may retain extra replicas when warm capacity is spare; when the
warm budget is smaller than the active app working set, capacity rotates among
eligible apps and some cold starts or evictions can occur. Waiting for
invocation slots or warm capacity stays before the handler claim, so it does
not spend a retry. See
[Configuration](configuration.md#concurrency-and-backpressure) for scopes and
capacity planning.

Before acknowledging an event, Relay also checks durable invocation state for
work that is no longer matched by the current configuration, such as an app or
handler removed while its message was pending. Terminal exhausted invocations
still receive their own dead-letter rows with their recorded attempt counts,
replay payload, and trace metadata before the source is acknowledged. A
completed invocation or an elapsed, unprotected running/retry marker for an
invocation no longer matched is retired as the delivery settles, provided the
matching view is from the same or a newer deployment generation than the
generation that admitted the marker. A node still serving an older deployment
generation never retires a marker admitted by a newer generation. A still
protected claim (its deadline has not elapsed), a running/retry marker for a
currently matched invocation, corrupt or malformed state, a marker from a newer
or invalid invocation generation, or an incomplete or unattested matching view
is never treated as complete: the message remains pending until the state is
resolved, and recovery never re-executes a handler. In coordinated deployments
the settlement boundary also verifies that the matching snapshot is still the
shared desired generation, so a concurrent deployment publication or restored
handler makes the delivery stay pending rather than acknowledge from a stale
configuration. If the shared desired row is absent or has generation zero, a
snapshot-bearing settlement fails closed and leaves the delivery pending.

An exhausted invocation is persisted to the DLQ only when the matching snapshot
is complete and attested. If the snapshot is incomplete or unattested, DLQ
persistence is deferred until reconciliation can provide a valid snapshot; Relay
does not acknowledge the delivery or persist exhausted-invocation DLQ rows from
that unproven view.

## Size limit

`MAX_EVENT_BYTES` (default `256KiB`, maximum `1MiB`) limits the raw `value` size.
Oversized messages are dead-lettered before decoding or execution, with a bounded
diagnostic summary instead of the full payload. The setting limits the message
body after Redis has delivered it; it does not limit Redis entry overhead. See
[Configuration](configuration.md#event-size-limit).

## Dead-letter queue

Relay stores dead letters durably in PostgreSQL before acknowledging their
source message. A row is written per exhausted invocation, including terminal
exhausted invocations recovered from durable state after their app or handler
was removed. Malformed and oversized messages cannot be replayed. Rows remain
unsettled until Redis proves the source delivery is settled; a source that is
still pending, unread after a group recreation, or unknown (its entry is gone
with no proof it was delivered) keeps the row. Only settled rows can be removed
or expired.

Malformed invocation-state markers are refused fail-closed: the delivery
remains pending and no handler is re-executed until the state is resolved.

Inspection preserves the original Redis `value`. Replay uses the logical handler
input: normalized Debezium event, unchanged raw event, or schedule handler
payload. Replay is also at least once; keep handlers idempotent. See
[CLI](cli.md#relay-dlq) for inspection, replay, and
removal commands, and [Operations](operations.md#dlq-controls) for recovery
guarantees.
