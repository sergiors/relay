// Package reconciler watches the apps root and swaps app images live.
//
// This package drives live reload while a Builder (satisfied by the runtime
// Manager) does the image build:
//   - Watch: recursive fsnotify on the apps root; an atomically replaced app
//     directory is re-registered on its current tree (old detached-inode watches
//     are released first), and symlinks are not followed
//   - Watch recovery: a directory whose registration or walk failed is retried
//     with bounded exponential backoff, without abandoning the rest of the tree;
//     recoverable fsnotify read/overflow errors trigger a watch rescan plus a
//     coalesced full reconcile for the missed gap. Duplicate exchange
//     notifications for an already-current inode are coalesced. A terminal
//     watcher/channel close stops the loops and is returned by Start.
//   - Debounce: per-app timers coalesce edit storms into one reconcile
//   - Rebuild: a changed fingerprint gates a per-app rebuild, committed to
//     the runner's registry as an atomic swap
//   - Fallback: a failed build or invalid template retains the previous version;
//     a periodic pass retries and catches events the watcher missed
//   - Image-loss recovery: an execution-time missing-image hint for the exact
//     published generation bypasses the unchanged skip through the normal
//     reconcile path; if that pass does not replace the failed generation, the
//     intent stays pending and the pump re-drives it with bounded exponential
//     pacing, coalescing repeated hints without a debounce timer
//
// Key Guarantees:
//   - In coordinated deployments, only the materialized/published Git
//     generation authorizes reconciliation. A local addition, edit, or deletion
//     is drift: it never writes a desired generation or swaps the registry, and
//     the deployment coordinator restores the authorized revision. This periodic
//     pass is the primary drift verifier and records each successful content
//     verification, so the coordinator's independent backstop hashes only apps
//     this pass has not verified recently; the pass also sweeps authorized names
//     that are not candidates on disk (including an app startup filtered out
//     because it had already drifted). A newly authorized generation advances
//     the same gate for the live reconciler.
//   - A healthy app is never replaced until its replacement is ready
//   - A previously-failed (unavailable) build is retried when its fingerprint
//     is stable, so a broken app recovers without further edits
//   - Event-loss safety during preparation: at the earliest safe point after a
//     template parses (before the source fingerprint walk and image build) the
//     desired generation's event rules are published into the registry as a
//     PENDING, non-runnable entry. Matching is registry-only, so without this a
//     delivery arriving during a brand-new app's first build (or an existing
//     app's rebuild to new rules) would match nothing and be ACKed as unmatched.
//     A pending match is matched-but-unavailable: it holds the message pending
//     and never executes, claims a TryStart, exhausts, ACKs, or DLQs. The active
//     generation is retained throughout, so v1 rules stay executable while v2 is
//     prepared; a build failure retains both v1 and the v2 pending rules; success
//     installs the new active generation and clears the pending entry atomically
//     (Registry.Replace). An invalid or removed desired definition, an unchanged
//     no-build path, and an unavailable-placeholder reconcile all clear pending
//     so no removed rule keeps gating events.
//   - Live/periodic reload applies the SAME discovery path policy as startup
//     (app.ReadTemplateSource, which LoadSingle also uses): a legal
//     single-element name, a real direct-child directory of the root, never a
//     symlink, and a template.yaml present. An invalid path (bad name, symlink —
//     even to an in-root or outside target, non-directory) RETAINS the
//     previously-loaded app rather than removing or replacing it. A truly
//     missing directory is a removal, and so is a known app whose directory
//     remains but no longer contains template.yaml: a template-less directory is
//     not an app candidate, so it follows the single remove lifecycle. An
//     unknown template-less directory (one that was never an app) is ignored
//     with no warning and no state write. A deterministic parse/validation
//     failure whose exact byte identity is still persisted as invalid is
//     recognized without re-parsing, so an unchanged invalid input does not
//     churn state across cycles or restarts.
//   - Relay-owned transient staging directories (app.IsReservedDir, e.g.
//     git's ".sync-*" created directly under the apps root during
//     materialization) are never apps: their events and periodic entries
//     are filtered before a debounce/reconcile is armed, so a live sync cannot
//     surface a warning, a state write, or a degraded/unavailable transition for
//     a directory that is merely mid-copy.
//   - The watcher arms a per-app debounce only for a directory that currently
//     has a template.yaml or for a name this worker already knows (registry,
//     pending rules, or a startup fencing token). Unrelated writes in a
//     never-app directory therefore cause no reconcile churn, while template
//     creation, deletion, and rename stay responsive.
//
// Usage: New, then PrepareWatch (establish change detection synchronously),
// then Seed each startup app with its already-computed fingerprint, then
// Start (which reuses the watcher). Establishing the watch BEFORE seeding is
// what makes a supplied seed safe: a change after the watch is observed as an
// event, and a change before it is caught by the first reconcile's rescan
// because the seeded value is older. Start returns a non-nil error only for a
// watcher-construction failure or a terminal watcher/channel failure after its
// loops started; a normal lifecycle cancellation returns nil.
//
// When Config.State is set, reconcile outcomes are recorded into the local
// state database (a persisted, read-mostly state view) — success, failure
// (retaining the prior active version), unchanged-skip, removal, and invalid
// desired definitions. A present-but-invalid desired definition (an invalid
// path or an invalid/unreadable template) records a failed view via
// State.RecordInvalidDesired while preserving the previous active generation and
// leaving the runtime registry untouched; it is never treated as a removal. A
// genuinely missing directory, or a known app whose template.yaml disappeared,
// instead removes the entry through the same lifecycle. A directory that never
// had a template is not an app and is ignored entirely. The database is never
// the source of truth: the worker also writes it (startup discovery, the
// periodic stats flush), and state writes never drive reconcile decisions and
// never fail the reconcile loop; errors are only logged.
//
// When Config.UpdateSchedules is set, it is called after an app's new
// version is swapped into the registry (discovery and update paths only, never
// the skip path or a failed build) so the scheduler can converge its cron jobs
// to the template's schedules. Removal drops the old generation's schedules via
// RemoveAppResources instead.
//
// When Config.Audit is set, it is called once per periodic audit pass before
// that pass reconciles the apps. It is the re-drive point for DEFERRED image
// cleanup: an image whose bounded removal retries were exhausted (a persistent
// service container still referenced it) or whose removal failed is owned by the
// runner as a retained retirement, and the periodic pass retries it once the
// reference state may have changed. It is deliberately attached to the existing
// audit cycle — not a separate scheduler, and never a timer or goroutine per
// image.
//
// The service reconciler (services.go) is part of this package. Service
// convergence is driven by the Config hooks UpdateServices/RemoveServices (both
// nil-safe), which the worker wires to a *ServiceReconciler constructed from the
// runtime Manager's Docker seam. Removal has ONE contract: the hook enqueues the
// removal without blocking the serial pump, RemoveAppResources drops the removed
// generation's non-image resources eagerly, and image retirement runs from the
// settlement callback and is skipped when a live published generation exists
// again. A removal is also subject to the coordinator's operation fence: a newer
// desired state of the same app (a re-add) supersedes an EXECUTING removal at
// its destructive boundaries, so the containers and their convergence markers
// are preserved for the request that will replace them instead of being torn
// down and recreated. The check sits immediately before each Docker stop (after
// the node-scoped listing) and, for the unscoped batch, immediately before its
// single removal call; a stop already submitted is allowed to settle, and the
// settlement hook still runs exactly once. A queued obsolete removal still
// performs no destructive work. The worker also wires its stable NODE_ID
// (WithNodeID), so that reconciler only converges, adopts, removes, and sweeps
// containers stamped with its own relay.node_id: a restart of the SAME identity
// still adopts its running services, while another worker's containers on a
// shared daemon are never touched. A service's source (entrypoint or image) is
// resolved to a runnable image BEFORE any container action; a source that cannot
// be resolved leaves the service's existing healthy containers untouched. Under
// HOT_RELOAD a source-only change to a source-mounted entrypoint service is
// applied by an in-place restart (the same Docker container, same image, same
// bind) rather than a replace; the applied source fingerprint is tracked in
// memory because the container's relay.source label is immutable. A dependency
// or configuration change still replaces the container through the normal
// start-before-stop path.
//
// Reconcile owns its timeouts: it receives the LIFECYCLE context (the worker
// passes its caller-derived context, never a pass-wide short deadline) and a
// reconcile timeout injected into the *ServiceReconciler, and derives a FRESH
// bound for each normal Docker operation itself. Lifecycle cancellation still
// cancels normal operations promptly.
//
// A service pass can be PENDING when the Docker backend accepts a replacement
// but cannot confirm terminal convergence (for example, a running replacement
// whose Docker healthcheck is still starting). Pending is not failure: the pass
// preserves every usable old generation, releases its worker and one-pass image
// lease, and retains the logical request (callbacks and desired state) in the
// ServiceCoordinator. Pending never reports app ready/deployment active and
// never retires the old app image. The coordinator resumes the CURRENT stored
// desired state on an explicit Notify or an observation wake when no retry is
// scheduled, or on a due per-app deadline; a wake carries no desired
// authorization and never invokes this package's app reconcile, fingerprint, or
// build path. A scheduled deadline is never bypassed by a periodic observation.
// Wait and the exclusive housekeeping barrier observe only active backend work,
// so externally pending requests do not starve housekeeping.
//
// A healthcheck-driven pending pass reports its wake concepts separately rather
// than as one ambiguous "startup deadline": a still-starting candidate supplies
// its exact DURABLE terminal startup deadline, measured from the instant Docker
// actually started it (a restart reconstructs the same instant); a pass that must
// look again sooner supplies a SOFT next-observation hint (typically one polling
// interval from now, and never a terminal bound); and a failed candidate supplies
// a hard RetryNotBefore recorded in Docker-owned state when the failure is
// observed, together with its immutable attempt label. Notify cannot bypass the
// hard window and no attempt cutoff exists. The coordinator retains the hard
// window and both observation wakes, and schedules the earliest of them; an
// observer hint may also wake the request early. A pass that converges most slots
// but records an independent error (for example a marker write that could not be
// persisted) still returns PENDING with that error, so the retained
// candidates/deadlines are never dropped and the deployment is never marked
// concluded. The Docker health observer polls only registered pending candidates
// at a bounded cadence and calls Notify on a state/health transition; it never
// starts, stops, or authorizes work, and it retires a startup-recovered
// registration once the coordinator has accepted service work for that app.
// Pending in one replica slot does not stop other slots or services from being
// attempted:
// stale/excess/removed stops are deferred until every desired slot has
// converged, remained pending, or failed. A committed active replica that later
// becomes unhealthy is not
// replaced for health alone; a Docker-owned committed-generation marker makes
// that distinction durable across restarts. A slot also retires the uncommitted
// containers of superseded generations — before a new candidate starts, or with
// the deferred stale stop when the slot is pending — so repeatedly superseding a
// desired generation cannot accumulate one container per past generation; the
// serving fallback, the marked committed replica, and the current generation's
// candidate are always kept. This metadata lives in Docker, not
// PostgreSQL, and never drives matching or builds. A service with no healthcheck
// keeps the historical running-is-converged and notify-only pending behavior.
// The operator-facing pass summary distinguishes creation from convergence:
// started/restarted/stopped/committed count VALIDATED, COMMIT-BOUND container
// transitions of one pass, while services/replicas (and a pending pass's
// candidates) are final-state counts, so adopting an already-healthy candidate
// can report committed=1 with started=0. A candidate that the backend merely
// created and that is still awaiting health is reported by the runtime's own
// start log line and by the pending summary's candidate count, not as a started
// replica. Per-replica lifecycle events name the phase explicitly: candidate
// created and candidate ready are observations, candidate committed is emitted
// only after the durable marker write succeeds, cleanup is reported when
// superseded or provisional containers are removed, and the pass summary's
// changed/unchanged/pending/error outcome is the terminal convergence line.
//
// Startup recovery of service convergence relies on the worker's unconditional
// startup service enqueue plus the Docker daemon's surviving containers. The
// Docker health observer reconstructs its candidate registrations at startup by
// enumerating uncommitted healthcheck candidates; it never depends on an
// in-memory registration from the previous process. The periodic app reconcile
// remains the fallback that re-observes services.
//
// Healthcheck candidate attempts, failure instants, and committed active
// generations are durable Docker-owned metadata: immutable container labels plus
// a tiny label-only Docker volume record the retry eligibility and the committed
// generation that distinguishes an active replica from an uncommitted candidate. Neither is a PostgreSQL table and neither drives app
// matching or builds. Process-local deadlines are only wake hints; the reconciler
// re-derives and enforces the same eligibility from Docker metadata after a
// restart. Notify never authorizes work and cannot bypass a hard retry deadline.
//
// Ordering on a rebuild: the new version is prepared and swapped in, schedules
// converge, persistent services converge to the new image, and only THEN is the
// superseded image retired (via the Config.Retire hook). Retiring after service
// converge ensures a service container still running on the old image is
// replaced first, so the old image becomes removable; the runner's reference
// guard is a second line of defense for partial failures. With the lifecycle
// service hook, retirement is deferred until the logical service request
// settles (success, failure, supersession, or cancellation) so a pending pass
// cannot retire a candidate generation prematurely.
//
// The package does NOT build images; it delegates image preparation and
// invocation to a Builder.
package reconciler
