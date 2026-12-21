// Package app is the pure decision layer for Relay apps.
//
// This package reads the /apps root and models what the runtime needs:
//   - Discovery: a direct subdirectory is an app candidate only when it
//     contains template.yaml (TemplateFile). A directory without it is not an
//     app — even if it holds unrelated files — so discovery skips it, and live
//     reload treats a name that previously was an app as removed. Relay-owned
//     transient staging directories (IsReservedDir, git's ".sync-" created
//     directly under the root during materialization) are ignored entirely:
//     never an app, never an invalid desired definition, never logged — so a
//     live sync cannot surface a spurious invalid/unavailable state.
//   - Validation: templates are parsed and validated, including per-rule
//     timeout resolution and handler form. Loader.LoadWithDiagnostics surfaces
//     each PRESENT app candidate that cannot be loaded (invalid path,
//     invalid/unreadable template) so a caller can record the invalid desired
//     state instead of silently leaving a stale view; Load keeps its historical
//     skip-and-log behavior. A directory without template.yaml is not a
//     candidate and is never reported, and a directory that vanished is a
//     removal, never an invalid definition. A deterministic parse/validation
//     failure carries the SHA-256 identity of the exact bytes that were read
//     (TemplateIdentity/InvalidTemplateError), and LoadWithDiagnosticsUsing can
//     consult the caller's persisted state to skip re-parsing an identity that
//     is already recorded as invalid. File/read/path failures never carry an
//     identity, so a transient read can never reuse an earlier one.
//   - Model: rules pair destinations (a handler or a workflow) with patterns.
//     This package owns the declarative model (Template/EventRule/Pattern/
//     Workflow and the parser that produces them); the matching behavior that
//     evaluates events against a pattern lives in internal/event, which
//     consumes these types read-only.
//   - Fingerprinting: a deterministic hash of an app's SELECTED source
//     (internal/source: files included after applying the app's .gitignore
//     rules) gates reconciler rebuilds; applicable ignore files are hashed too,
//     so a rule edit is a source change. A template that needs no runtime (its
//     only services use the external `image` source) builds no image from
//     source, so FingerprintApp narrows its fingerprint to template.yaml
//     ALONE — an irrelevant source edit can never look like a desired-state
//     change, and the tree is not scanned. Runtime-only configuration (the
//     top-level `resources` mapping and service `ephemeral`/`healthcheck`
//     settings) is excluded from BOTH fingerprint paths (stripTemplateResources),
//     so editing it never changes the digest and never triggers a rebuild.
//
// Resource limits:
//   - `resources` (optional) declares per-container memory/CPU/PID limits for
//     every container the app runs (event/schedule/manual invocations and
//     both service source kinds). Memory uses binary suffixes (KiB/MiB/GiB)
//     only; cpus is a finite number > 0 (fractional allowed); pids is a positive
//     integer. Each field is optional and resolved independently, defaulting to
//     128MiB / 1 CPU / 128 PIDs; malformed, zero, or negative values are
//     rejected. Limits are per container, so an app's aggregate ceiling is
//     the configured limit times its concurrently running containers. The
//     effective limits are exposed via Template.ResourceLimits /
//     ResourceLimits.Fingerprint; the runtime maps them onto Docker's HostConfig
//     and keys its warm-container generation on the fingerprint, so a
//     resource-only change rotates containers without a rebuild.
//
// Key Features:
//   - A rule that omits a timeout resolves to DefaultTimeout; zero, negative,
//     unparseable, or over-MaxTimeout values are rejected. MaxTimeout caps every
//     rule's handler timeout (the wall time the handler itself may run). Relay's
//     bounded infrastructure preparation and teardown are separate internal
//     windows and do not consume it, so a claim's persisted protection horizon
//     can exceed MaxTimeout by that fixed allowance.
//   - A rule that omits `retries` resolves to retry.DefaultRetries (4): the
//     number of additional executions attempted after the initial one, so a
//     failing invocation is attempted 1 + Retries times in total. `retries`
//     must be an integer in [retry.MinRetries, retry.MaxRetries] (0..100); a
//     negative, above-max, or non-integer value (e.g. "abc", "1.5") fails
//     template validation. `retries: 0` is valid (only the initial attempt).
//     The cap is enforced at this parse boundary — both event and schedule
//     entries resolve through the shared internal/retry policy — so the
//     downstream 1 + Retries attempt arithmetic can never overflow and an
//     unbounded retry budget can never be persisted. The policy package also
//     owns the total attempt budget and the per-invocation retry backoff; the
//     stream layer only persists and enforces the resulting marker.
//
// Env and secrets:
//   - `env` maps an env-var name to a literal string value, injected into every
//     execution container at runtime. Values are literal — never masked, never
//     treated as secret-looking. Empty values are allowed (flag-like variables).
//   - `secrets` maps an env-var name to a secret reference (a SecretRef). The
//     reference is resolved to a value immediately before each execution by the
//     runner; the value never lives in this package, in the image, or in the
//     fingerprint. A variable may not be defined in both `env` and `secrets`.
//   - Env-var names must match [A-Za-z_][A-Za-z0-9_]*; secret references must
//     be valid secret references (see ValidSecretReference): one or more
//     secret-name segments joined by '/'. All validation errors are value-free.
//
// Schedules:
//   - `schedules` (optional) is a list of cron-triggered handlers. Each entry
//     requires `handler` (module.function) and `cron`; `timezone` is optional
//     and defaults to UTC (resolved with time.LoadLocation), and `timeout` is
//     identical to event rules. Cron validation is delegated to gocron/v2 (no
//     Relay cron regexes); an invalid cron expression, timezone, or timeout
//     fails template validation. An embedded TZ=/CRON_TZ= prefix is rejected.
//   - Only minute-granularity schedules are accepted: the standard 5-field form
//     and the calendar descriptors (@hourly, @daily/@midnight, @weekly,
//     @monthly, @yearly/@annually).
//     The 6-field (seconds) form is rejected because gocron's callback exposes
//     no scheduled-due instant, so a per-second occurrence could not be
//     identified deterministically across workers (breaking cluster-wide dedup);
//     the `@every <duration>` descriptor is rejected because it is anchored to
//     each worker's own job start rather than a shared calendar instant.
//
// Workflows:
//   - `workflows` (optional) declares named state machines. Each workflow has a
//     unique name, a `start` step, an optional `timeout` (default and maximum
//     90d, minimum 1s), and a non-empty `steps` list. A step is exactly one of
//     task (handler plus optional timeout/retries, `next`, and `catch`), switch
//     (ordered `when`/`next` cases plus a required `default`), wait (1s..90d plus
//     `next`), succeed, or fail. Mappings are decoded strictly: unknown keys are
//     rejected, and a key belonging to another step kind is rejected too.
//   - Event rules and schedules name exactly one destination: `handler` or
//     `workflow`. A workflow destination must resolve to a workflow declared in
//     the same app. Event rule names are unique; omitted names resolve to the
//     destination reference. Named Event rules may share a destination when
//     their effective names differ. Schedule names remain the schedule identity.
//     Workflow task handlers participate in the app's image source and module
//     extraction.
//   - Graph validation requires every step to be reachable from `start` and at
//     least one terminal (succeed/fail) to be reachable from `start`. Cycles,
//     including cycles with no exit, are allowed and bounded by the workflow
//     timeout.
//   - Workflow EXECUTION is not part of this package (or this phase). A matched
//     workflow destination is fail-closed by the runner: it is never dispatched
//     as a handler and is left pending (not ACKed, not dead-lettered).
//
// Service health checks:
//   - An `entrypoint` service may declare `healthcheck` with optional `path`
//     (default "/"), `interval` (default 10s), `timeout` (default 3s), `retries`
//     (default 3), `start_period` (default 10s), and `headers` (default none).
//     Durations are Go duration strings; the resolved values are positive,
//     timeout does not exceed interval, and retries stays within [1, 10]. The
//     check is an HTTP GET on 127.0.0.1:<port><path>; a 2xx/3xx response with
//     a complete body is healthy, while a truncated or aborted body is a
//     failed exchange. The path is validated as a safe absolute URL path and
//     used exactly as configured; a trailing slash is significant and is not
//     canonicalized away.
//   - `headers` maps HTTP header names to values sent with every probe. Names
//     must be HTTP tokens and unique case-insensitively; values must be
//     explicit YAML strings, may be empty, and are sent verbatim. CR, LF, NUL,
//     other unsupported controls, and characters outside Latin-1 are rejected.
//     An omitted or empty mapping is equivalent to no headers; a null mapping
//     or a null header value is rejected rather than coerced to an empty
//     string.
//   - A healthcheck on an external `image` service is rejected at parse time:
//     Relay does not assume a shell or probe tool inside an image it does not
//     build. It never reports readiness it cannot prove.
//   - The `healthcheck` mapping is decoded strictly: a key that is not one of
//     path/interval/timeout/retries/start_period/headers is a template error
//     naming the unknown key and the accepted ones, so a typo cannot silently
//     fall back to Relay's defaults. Header names and values must be strings;
//     nested mappings, sequences, and null values are rejected. (Other template
//     mappings keep yaml.v3's ignore-unknown-fields behavior.)
//   - Healthcheck settings (like the top-level `resources` mapping and service
//     `ephemeral`) are runtime-only and excluded from the image fingerprint.
//
// The package reads the /apps tree and has no filesystem side effects beyond
// that read except CaptureSourceSnapshot (and CaptureSourceSnapshotIn), which
// writes a private, temporary on-disk snapshot of the SELECTED source. That
// snapshot is owned by the CALLER, which must release it with
// SourceSnapshot.Discard (a deferred call covers success, error, and
// cancellation). The runtime Manager captures inside its own private build-temp
// session, defers that Discard, and uses the snapshot root as the image build
// context. This package owns neither Docker execution nor the Manager
// lifecycle; building, execution, and Redis are owned elsewhere.
package app
