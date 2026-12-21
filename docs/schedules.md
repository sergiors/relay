# Schedules

A schedule is a trigger for a one-shot function or a workflow. Each firing
creates an occurrence and publishes it to the same Redis stream or JetStream
subject used for external events. Relay dispatches an occurrence directly to its configured
destination; event patterns are not evaluated. See [Events](events.md) for the
shared retry and DLQ behavior.

An app must also declare at least one event rule or service; schedules alone do
not make a valid app. See [Apps](apps.md).

## Configure a schedule

Each schedule needs a stable, app-unique `name`, exactly one destination
(`handler` or `workflow`), and a cron expression:

```yaml
schedules:
  - name: nightly-cleanup
    handler: jobs.cleanup.handler
    cron: "0 3 * * *"
    timezone: Europe/Rome # optional; defaults to UTC
    timeout: 20s
    retries: 2 # additional attempts; defaults to 4, maximum 100
```

A schedule may target a declared workflow instead:

```yaml
schedules:
  - name: nightly-reconcile
    workflow: order-flow
    cron: "0 3 * * *"
```

See [Workflows](workflows.md). Workflow execution is not enabled in this
release: a workflow occurrence is held pending rather than acknowledged or
dispatched as a handler named after the workflow.

Schedule handler timeouts follow the same rules as event handlers: `timeout`
(default `6s`, max `15m`) bounds the handler itself after dispatch, while Relay's
container preparation is bounded separately and does not consume it. See
[Apps](apps.md#timeouts-and-retries).

Relay accepts standard five-field cron expressions and the descriptors
`@hourly`, `@daily`/`@midnight`, `@weekly`, `@monthly`, and
`@yearly`/`@annually`. Schedules have minute granularity. Seconds-based
expressions and `@every` are not supported. Use the `timezone` field for an IANA
timezone; embedded `TZ=` and `CRON_TZ=` prefixes are rejected.

Changing the cron, timezone, handler, timeout, or retries under the same name
updates that schedule without affecting other schedules. Multiple schedules may
use the same handler.

## Occurrence identity and delivery

An occurrence is identified by its app, schedule name, and absolute scheduled
instant in UTC. Changing the timezone does not change the identity of an
occurrence.

Relay checks that an occurrence matches the schedule and a real firing time.
Invalid schedule messages are dead-lettered without running a handler. If a
schedule is removed before an occurrence is admitted, that occurrence is
obsolete and acknowledged.

The scheduled handler receives only this payload:

```json
{ "source": "relay.schedule", "scheduled_at": "2026-10-31T03:00:00Z" }
```

Every worker may evaluate every schedule. Redis suppresses duplicate
publication for 14 days from the first successful publication. On JetStream,
Relay uses the occurrence ID as the message ID; duplicates are suppressed
within the stream's duplicate window. Relay creates streams with a 14-day
window and requires at least that long on existing streams.

Both windows cover Relay's seven-day publication retry period. After the
broker's window expires, publishing the same occurrence can create another
entry. Even a single entry can be delivered more than once, so schedule
handlers should be idempotent.

## Changes to schedules

Before an occurrence starts, Relay resolves the current app and schedule by name.
Changes to the handler or retry settings therefore apply to work that has not
started; if the schedule has been removed, that occurrence is acknowledged as
obsolete.

Once Relay accepts an occurrence for execution, its handler, timeout, and retry
settings remain fixed. Later configuration changes or schedule removal do not
cancel it.

## Recovery and availability

Relay records each due occurrence in PostgreSQL before publishing it to the broker.
If publication is ambiguous or the broker is unavailable, Relay retries the same
occurrence across restarts. Unresolved publications are retried for up to seven
days; expired occurrences are not published.

On startup, Relay also performs a bounded catch-up for the latest missed
occurrence per schedule within the previous 24 hours. Older missed occurrences
are intentionally skipped. Catch-up and publication retries use the same
deduplication, so they do not create a second entry for an occurrence already
published.

Schedule occurrences share the Redis consumer group or JetStream durable
consumer with external events. The same [broker recovery rules](events.md#execution-retries-and-delivery)
apply to both.

Schedule firing pauses if PostgreSQL is unavailable and resumes when it
recovers. This does not stop event consumption or make the worker unready.
PostgreSQL is required when the worker starts. See
[Operations](operations.md#state-paths-and-persistence) and
[Configuration](configuration.md#retention-windows).

If Relay crashes before saving a due occurrence while PostgreSQL is unavailable,
that occurrence can be lost. Startup catch-up may recover the latest missed
occurrence within 24 hours; it does not replay every missed firing.
