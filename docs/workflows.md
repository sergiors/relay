# Workflows

A workflow is a declarative state machine in an app's `template.yaml`. Events
and schedules can target a workflow by name instead of a single handler. The
workflow graph is validated strictly at load time.

> Workflow execution is not enabled in this release. Relay validates and accepts
> workflow definitions, but an event or schedule that targets one is held
> pending: it is not executed, acknowledged, dead-lettered, or dispatched as a
> handler named after the workflow.

## Configure a workflow

```yaml
runtime: nodejs24.x

events:
  - workflow: order-flow
    pattern:
      type: [order.created]

schedules:
  - name: nightly-reconcile
    workflow: order-flow
    cron: "0 3 * * *"

workflows:
  - name: order-flow
    start: load
    timeout: 24h
    steps:
      - name: load
        task: orders.load
        timeout: 30s
        retries: 2
        next: decide
        catch: failed
      - name: decide
        switch:
          - when:
              status: [paid]
            next: pause
        default: failed
      - name: pause
        wait: 5m
        next: done
      - name: done
        succeed: true
      - name: failed
        fail: order could not be completed
```

Every event rule and schedule has exactly one destination: either `handler`
(`module.function`) or `workflow`. A workflow destination must name a workflow
declared in the same app. Schedule names remain the schedule identity. Effective
Event names are unique per app. Event
rules may share a destination when they have distinct effective names; each
rule has independent delivery state.

Event and Schedule `timeout`/`retries` options apply only to handler
destinations. Workflow destinations use the workflow timeout and task retry
settings instead, so handler-only options are rejected for them.

Workflow and step names follow the same format as app names
(`[a-z0-9][a-z0-9._-]*`, up to 63 characters, no trailing dot).

## Workflow fields

| Field | Required | Meaning |
| --- | --- | --- |
| `name` | yes | Stable workflow identity, unique per app. |
| `start` | yes | The first step. It must name a declared step. |
| `timeout` | no | Total workflow budget. Default `90d`, minimum `1s`, maximum `90d`. |
| `steps` | yes | Non-empty list of workflow steps. |

## Steps

Each step declares exactly one kind: `task`, `switch`, `wait`, `succeed`, or
`fail`. Unknown keys are rejected rather than ignored.

### Task

```yaml
- name: load
  task: orders.load
  timeout: 30s # optional, default 6s, max 15m
  retries: 2 # optional additional attempts, default 4, max 100
  next: decide # success transition
  catch: failed # optional failure transition
```

A task invokes one handler. `next` is required; `catch` is optional. A task
failure follows its retry budget and then takes `catch` if configured. Without
`catch`, a failed task terminates the invocation.

### Switch

```yaml
- name: decide
  switch:
    - when:
        status: [paid]
      next: pause
  default: failed
```

`switch` is an ordered list of cases. Each case has a `when` condition and a
`next` transition. `when` uses the same pattern language as event rules
(alternatives are OR, sibling fields are AND, nested maps and operators are
supported). Cases are evaluated in order and the first match wins. `default` is
required and is used when no case matches.

The `default` may also be written inside a switch mapping:

```yaml
- name: decide
  switch:
    cases:
      - when:
          status: [paid]
        next: pause
    default: failed
```

### Wait

```yaml
- name: pause
  wait: 5m
  next: done
```

`wait` is a delay from `1s` to `90d`. `next` is required.

### Succeed and fail

```yaml
- name: done
  succeed: true
- name: failed
  fail: order could not be completed
```

Both are terminal steps. `succeed` must be `true`. `fail` requires a non-empty
reason. Terminal steps cannot declare transitions.

## Graph rules

Template validation rejects a workflow that:

- has no steps, an unknown `start`, duplicate step names, or transition targets
  that do not name a declared step;
- has a step unreachable from `start`;
- has no `succeed` or `fail` step;
- uses an unknown key, an empty switch, a missing switch default, or more than
  one step kind.

Loops are allowed, including a branch that can loop indefinitely at runtime.
Validation requires every step to be structurally reachable from `start` and
at least one terminal step to be reachable; it does not require every possible
path to terminate. The workflow timeout bounds future execution. A task
handler, workflow-level timeout, wait, and switch condition are validated at
load time. Editing a workflow changes the app's source fingerprint like any
other `template.yaml` change.
