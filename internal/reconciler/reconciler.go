package reconciler

import (
	"context"
	"io/fs"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/source"
	"relay/internal/state"
)

// Defaults for debounce and periodic reconciliation. They are fixed application
// constants; Config fields override them when non-zero (for tests).
const (
	DefaultDebounce  = 750 * time.Millisecond
	DefaultInterval  = 30 * time.Second
	DefaultQueueSize = 64
)

// Bounded retry pacing for an image-loss hint whose recovery reconcile did not
// replace the failed generation. The intent is local to the reconciler and
// capped at the periodic backstop cadence, so a persistent failure never spins
// the pump while a transient one is still retried promptly.
const (
	imageHintRetryBaseDelay = 1 * time.Second
	imageHintRetryMaxDelay  = DefaultInterval
)

// imageHint is one coalesced image-loss recovery intent: the earliest retry
// time (zero means due immediately) and how many recovery attempts failed.
type imageHint struct {
	retryAt  time.Time
	failures int
}

func imageHintRetryDelay(failures int) time.Duration {
	delay := imageHintRetryBaseDelay
	for i := 1; i < failures && delay < imageHintRetryMaxDelay; i++ {
		delay *= 2
		if delay > imageHintRetryMaxDelay {
			return imageHintRetryMaxDelay
		}
	}
	return delay
}

// Builder prepares an app image and executes invocations against it. It is
// a concrete-need interface so reconcile logic can be unit-tested without Docker
// or a Redis stream; the runtime Manager satisfies it in production.
type Builder interface {
	Prepare(
		ctx context.Context,
		fn app.App,
	) (*runtime.Prepared, error)
	Execute(
		ctx context.Context,
		prepared *runtime.Prepared,
		handler string,
		eventJSON []byte,
		extraEnv []string,
	) error
}

// selectionPreparer is the OPTIONAL extension of Builder implemented by the
// runtime Manager (but not by the test fakes). Its method accepts the source
// selection the reconciler already resolved to compute the app's
// fingerprint, so a rebuild does not re-derive the selection between the hash
// and the build: the tag the reconciler compared and the bytes the build stages
// come from one policy read. A Builder that does not implement it keeps the
// plain Prepare behavior; the reconciler falls back to Prepare for those.
type selectionPreparer interface {
	PrepareWithFingerprintAndSelection(
		ctx context.Context,
		fn app.App,
		fingerprint string,
		selection *source.Selection,
	) (*runtime.Prepared, error)
}

// selectionPublisher is the OPTIONAL extension implemented by the runtime
// Manager (not by test fakes). It refreshes the Manager's complete validated
// selection snapshot from the shared database once per reconciliation pass, and
// fences a prepared generation's registry publication against the authoritative
// per-runtime selection row. A Builder that does not implement it keeps the
// historical behavior: no live refresh and plain publication.
type selectionPublisher interface {
	RefreshRuntimeImageSelections(ctx context.Context) ([]string, error)
	PublishPrepared(
		ctx context.Context,
		prepared *runtime.Prepared,
		publish func() error,
	) error
}

// fencedSelectionBuilder is the COMPLETE optional preparation/publication pair.
// Both halves are required together: the publication-aware preparation defers
// warm-state side effects (and the selection identity is meaningful only when the
// matching fenced publication activates it). A Builder that implements only one
// half is an incomplete optional implementation and falls back to legacy plain
// Prepare/publication, which keeps its own immediate-activation contract.
type fencedSelectionBuilder interface {
	selectionPreparer
	selectionPublisher
}

// selectionIdentitySource is the OPTIONAL extension implemented by the runtime
// Manager (not by test fakes). It reports the current validated selection
// identity for a runtime, so a reconcile can compare every app's last published
// generation against the live snapshot. This is independent of the refresh
// change notification: even if a snapshot refresh already happened (including
// during startup publication), the per-app comparison still detects a pin that
// changed after that app was published.
type selectionIdentitySource interface {
	RuntimeImageSelectionIdentity(runtimeID string) string
}

// resourceSetter is the OPTIONAL extension of Builder implemented by the runtime
// Manager (but not by the test fakes). Resource limits deliberately do not
// participate in the image fingerprint, so a resource-only template change does
// NOT trigger a rebuild and therefore never reaches Prepare. The reconciler
// calls SetAppResources on its unchanged-fingerprint skip path so the live
// warm pool rotates containers to the new limits (idle ones discarded, busy ones
// drained) without touching the image. A Builder that does not implement it
// (fakes, non-Manager builders) ignores the change, exactly as before.
type resourceSetter interface {
	SetAppResources(name string, limits app.ResourceLimits)
}

// Config tunes the reconciler. A zero value applies the package defaults.
type Config struct {
	// Root is the apps root. Required.
	Root string
	// Debounce is how long an event storm for one app waits before its
	// single reconcile fires. Defaults to DefaultDebounce.
	Debounce time.Duration
	// Interval is the periodic reconciliation period, a backstop for watches that
	// miss events. Defaults to DefaultInterval. In a coordinated deployment this
	// pass is also the primary drift verifier: it compares every app against the
	// materialized authorization and reports drift (see DeploymentDrift). It
	// records each successful content verification so the deployment coordinator's
	// independent backstop can avoid hashing the same bytes again.
	Interval time.Duration
	// Fingerprint, when non-nil, replaces the package-level
	// app.SelectAndFingerprintApp that reconcileApp uses to derive
	// an app's source selection and content fingerprint. It is a narrow test
	// seam (production leaves it nil) so a test can count how many times ONE
	// reconcile resolves an app's identity without touching the filesystem.
	Fingerprint func(dir string, tmpl *app.Template) (*source.Selection, string, error)
	// State is an optional state-view sink. When non-nil, reconcile outcomes
	// (discovered/updated/removed/failed/skipped) are recorded in it; when nil
	// the reconciler behaves exactly as before (no state writes). Errors from
	// state calls are logged, never fatal.
	State *state.State
	// Retire, when set, is called after an app's registry entry is swapped
	// to a new image AND its persistent service containers have been converged
	// to that new image, passing the app name and the superseded image
	// reference (the version being replaced). Retiring after service converge
	// guarantees a running service container on the old image has been replaced
	// before the old image is retire-eligible; the runner-side reference guard is
	// the second line of defense for partial failures. It is how the runner
	// learns to retire an image once it is no longer in use. Nil-safe; a stale
	// or equal image is skipped by the caller. Ignoring the name is fine — the
	// image reference already embeds it.
	Retire func(name, oldImage string)
	// Audit, when set, is called once per periodic audit pass (the ticker's
	// missed-event backstop; see ticker), before that pass reconciles the apps.
	// It is the lifecycle re-drive hook for DEFERRED image cleanup: the runner
	// retains retirement ownership for an image whose bounded removal retries
	// were exhausted (e.g. a service container still referenced it) or whose
	// removal failed, and a periodic pass re-drives removal once the reference
	// state may have changed. It runs on the ticker goroutine and must not block
	// (the runner's re-drive only admits asynchronous cleanup). Nil-safe.
	Audit func()
	// UpdateSchedules, when set, is called after an app's new version is
	// prepared and swapped into the registry (both discovery and update paths;
	// never on the skip path), so the scheduler can converge its cron jobs to
	// the template's schedules. Nil-safe. It does NOT purge previously-published
	// schedule dedup keys or stream entries: those represent occurrences valid
	// when published and expire via the key TTL / stream retention.
	UpdateSchedules func(name string, tmpl *app.Template)
	// UpdateServices, when set, is called after an app's new version is
	// prepared and swapped into the registry (discovery and update paths; never
	// on the skip path and never on build failure), so the service reconciler
	// (services.go) can converge the app's persistent containers to the new
	// template+image.
	// It is ALSO called on the skip path (unchanged, already-available app)
	// when the app declares services, so crashed service replicas are
	// recreated within the periodic reconcile cadence without a separate
	// services-only loop — Reconcile is idempotent, so this is a cheap no-op
	// when converged. Nil-safe.
	//
	// It is the STATUS-LESS form: it reports no reconcile-start/complete
	// lifecycle to the state sink. The production worker wires
	// UpdateServicesWithStatus / UpdateServicesObservationWithStatus instead, so
	// this one is the fallback for a Builder, test, or embedding host that wants
	// service convergence without status reporting. When any status-aware hook is
	// set it takes precedence (see reconcileApp), so the two are never both
	// invoked for one convergence.
	UpdateServices                      func(name string, tmpl *app.Template, image string)
	UpdateServicesWithStatus            func(name string, tmpl *app.Template, image string, onReconcileStart func(), onComplete func(error))
	UpdateServicesObservationWithStatus func(name string, tmpl *app.Template, image string, onReconcileStart func(), onComplete func(error))
	// UpdateServicesWithLifecycle and UpdateServicesObservationWithLifecycle
	// are the lifecycle-aware service hooks. They carry the same status
	// callbacks plus a settlement hook that runs exactly once when the logical
	// request concludes (terminal convergence, supersession, or cancellation).
	// The reconciler uses them to defer old-image retirement while service
	// convergence is pending, without leaking the retirement when a newer
	// generation supersedes the request. When set they take precedence over the
	// status hooks above.
	UpdateServicesWithLifecycle            func(name string, tmpl *app.Template, image string, hooks ServiceRequestHooks)
	UpdateServicesObservationWithLifecycle func(name string, tmpl *app.Template, image string, hooks ServiceRequestHooks)
	// RemoveServices is the single app-removal contract. It starts the app's
	// service-container removal WITHOUT blocking the serial pump and takes
	// ownership of app retirement: the reconciler invokes it with a retired
	// callback that performs the deferred, freshness-gated image retirement. The
	// callback runs exactly once when service removal settles (removed,
	// superseded, or cancelled) and is a no-op when the app has a live published
	// generation again, so a valid re-add cannot lose its images. Nil-safe.
	RemoveServices func(name string, retired func())
	// RemoveAppResources is called SYNCHRONOUSLY when the app directory vanishes:
	// it drops the removed generation's non-image resources (schedules, metrics
	// series, reset baselines, warm execution containers, per-app semaphore). It
	// runs in the serial app pump, so it cannot race a newer generation's
	// registration; a later valid re-add republishes and re-registers whatever it
	// needs. A directory that is re-added with an INVALID template never
	// publishes, so this eager drop is what keeps its stale schedules and state
	// from surviving. It must NOT retire images, which stay governed by the
	// deferred settlement. Nil-safe.
	RemoveAppResources func(name string)
	// RetireAppImages performs the deferred image retirement from the removal
	// settlement. The reconciler skips it when the app has a live published
	// generation again (a valid re-add), so only truly dead generations' images
	// are retired. Nil-safe.
	RetireAppImages func(name string)
	// DeploymentProgress, when set, records per-app cluster activation progress
	// for the reconciler's currently authorized deployment generation. It is
	// independent of the public apps.status state view. Nil-safe.
	DeploymentProgress func(name, phase, errMessage string)
	// DeploymentDrift, when set, reports that local /apps content cannot be
	// reconciled as the authorized materialized generation: local drift, or an app
	// the materialization could not authorize but the live tree can now
	// fingerprint. The reconciler then leaves the active registry and state
	// untouched; the deployment coordinator re-materializes the authorized
	// revision. The coordinator also checks independently, so a long build in this
	// process's serial pump cannot delay detection.
	DeploymentDrift func(name, reason string)
}

// Watches Root, debounces per-app events, and swaps the registry when a
// app's content fingerprint changes.
type Reconciler struct {
	root     string
	debounce time.Duration
	interval time.Duration

	reg     *runner.Registry
	builder Builder
	log     *slog.Logger
	st      *state.State
	// fingerprint resolves an app's selection and content fingerprint. It
	// defaults to app.SelectAndFingerprintApp and is overridden by
	// Config.Fingerprint for tests that need to observe (or count) the ONE
	// resolution per reconcile.
	fingerprint func(dir string, tmpl *app.Template) (*source.Selection, string, error)
	// retire/updateSchedules/updateServices are optional image-lifecycle,
	// schedule-convergence, and service-convergence hooks (see Config).
	// removeServices starts the asynchronous removal and owns the settlement
	// callback; removeAppResources drops the removed generation's non-image
	// resources eagerly and retireAppImages performs the freshness-gated image
	// retirement.
	retire                              func(name, oldImage string)
	audit                               func()
	updateSchedules                     func(name string, tmpl *app.Template)
	updateServices                      func(name string, tmpl *app.Template, image string)
	updateServicesWithStatus            func(name string, tmpl *app.Template, image string, onReconcileStart func(), onComplete func(error))
	updateServicesObservationWithStatus func(name string, tmpl *app.Template, image string, onReconcileStart func(), onComplete func(error))
	updateServicesLifecycle             func(name string, tmpl *app.Template, image string, hooks ServiceRequestHooks)
	updateServicesObservationLifecycle  func(name string, tmpl *app.Template, image string, hooks ServiceRequestHooks)
	removeServices                      func(name string, retired func())
	removeAppResources                  func(name string)
	retireAppImages                     func(name string)
	deploymentProgress                  func(name, phase, errMessage string)
	deploymentDrift                     func(name, reason string)

	// deploymentEnabled is the coordinated gate; once enabled, generation 0 means
	// the configured-Git worker has no authorized desired revision yet, so no local
	// app is authorized (the gate stays active). deploymentGeneration is the
	// materialized generation whose tree is currently authorized in /apps.
	// deploymentFingerprints is the authoritative app -> fingerprint set computed
	// at materialization, deploymentInvalid the desired-but-unloadable apps (not
	// local drift), deploymentRemoved the apps absent from this generation (their
	// removal is authorized), and deploymentDriftReported suppresses repeated
	// local-drift reports for one name in one generation. It is deliberately not
	// touched by the desired-invalid re-verification path (see reverifyCooldown):
	// an invalid re-verification must never delay a later genuine local drift.
	deploymentEnabled    bool
	deploymentGeneration int64
	// deploymentRequired names the apps whose matching representation must be
	// reconciled under the current authorization epoch before the registry may
	// attest retirement eligibility for this generation. It is separate from the
	// authorization maps so a stale epoch's completion can never clear a newer
	// generation's requirements.
	deploymentRequired         map[string]struct{}
	deploymentRequiredEpoch    uint64
	deploymentFingerprints     map[string]string
	deploymentTemplates        map[string]string
	deploymentInvalid          map[string]string
	deploymentInvalidTemplates map[string]string
	deploymentRemoved          map[string]bool
	deploymentDriftReported    map[string]bool
	// deploymentEpoch identifies the currently installed authorization. It
	// advances on every SetDeploymentAuthorizationWithInvalid, so a content
	// verification recorded under one authorization can never be trusted after a
	// materialization or authorization update.
	deploymentEpoch uint64
	mu              sync.Mutex
	fingerprints    map[string]string // name -> last-reconciled fingerprint
	imageSelections map[string]string // name -> published runtime selection identity
	generations     map[string]uint64
	// verified records the last time a reconcile pass successfully read and
	// fingerprinted each app's current content, under the authorization epoch it
	// was verified against. The deployment coordinator's independent drift
	// backstop reads it through VerifiedSince, so it hashes only apps this
	// periodic pass has not verified in the current authorization since the
	// previous check: a long build in the serial pump then cannot delay drift
	// detection, while the steady state never hashes the same tree twice per
	// check window. It is a progress marker only; no reconcile decision reads it.
	verified map[string]verifiedContent
	// reverifyCooldown rate-limits the desired-invalid re-verification path to one
	// request per reconciler interval for the same effective authorization. A
	// successful same-generation materialization reinstalls the authorization and
	// re-enqueues the still-invalid app; this state, which authorization installs
	// never clear, keeps that from forcing a Git sync on every reconcile. A new
	// generation or a changed effective authorization retries immediately. It is
	// separate from deploymentDriftReported so invalid re-verification can never
	// suppress ordinary local drift, which never consults this state.
	reverifyCooldown map[string]reverifyCooldownEntry
	// fencingTokens carries the PostgreSQL-authoritative fencing token returned
	// by the desired-generation write that started each app's current
	// generation. It is deliberately SEPARATE from generations: generations is a
	// process-local counter used only to short-circuit this Reconciler's own
	// stale callbacks, while fencingTokens is the cross-worker fence persisted in
	// apps.fencing_token. A zero token means no guarded write may land.
	fencingTokens map[string]state.FencingToken
	timers        map[string]*time.Timer

	incoming chan string   // debounced, per-app trigger queue
	done     chan struct{} // closed on shutdown to unblock pump/timer sends
	// imageHints coalesces execution-time image-not-found hints by app and
	// failed published generation. imageHintWake is the coalesced pump wake, so
	// the runner's hint path never blocks and never resets a debounce timer. A
	// hint whose recovery reconcile fails stays pending with a bounded retry
	// deadline that the pump observes without a separate scheduler.
	imageHints    map[string]map[*runtime.Prepared]imageHint
	imageHintWake chan struct{}
	// shuttingDown is set under mu before done is closed, so a concurrent hint
	// cannot enqueue recovery after teardown began and the pump can refuse to
	// start recovery reconciliation once shutdown is underway.
	shuttingDown bool
	// resync is a coalesced request for a full reconcileAll pass. It is used
	// after the initial watch walk, a recoverable watch-delivery gap (an
	// fsnotify error reports lost or unread events), or after the root watch is
	// restored, so missed creates, removals, and content changes are observed
	// without waiting for the next periodic tick. The ticker goroutine consumes
	// it; eventLoop never walks the tree for reconciliation itself.
	resync chan struct{}

	ctx     context.Context
	w       *fsnotify.Watcher
	watches sync.Map // dir path -> watchEntry for tracked watches

	// watchMu guards watchRetries. Watcher mutations still happen only on the
	// eventLoop goroutine (and synchronously in PrepareWatch before it starts),
	// so registration/removal never races across goroutines. The mutex covers
	// only the small retry index; filesystem walks and fsnotify calls stay
	// outside it.
	watchMu      sync.Mutex
	watchRetries map[string]*watchRetryState
	// walkDir is the recursive-watch traversal seam. Production uses
	// filepath.WalkDir; tests may control callback timing without changing the
	// walk's cancellation and registration behavior.
	walkDir     func(string, fs.WalkDirFunc) error
	watchErrors <-chan error // optional eventLoop input seam for deterministic tests
	// watchWake coalesces "a retry was scheduled" notifications to eventLoop.
	// watchTerm carries the terminal watcher/channel failure to Start.
	watchWake chan struct{}
	watchTerm chan error

	// loops tracks the pump, ticker, and eventLoop goroutines Start launches, so
	// Start returns only after every loop has exited. This is what lets the
	// worker join the reconciler before closing the runtime manager and the state
	// DB: no reconcile can be pumped into a closed resource.
	loops sync.WaitGroup
}

// verifiedContent is one app's last successful content verification: when it
// happened and the authorization epoch it was verified against.
type verifiedContent struct {
	at    time.Time
	epoch uint64
}

// reverifyCooldownEntry is the last desired-invalid re-verification request for
// one app and the effective authorization it was made under.
type reverifyCooldownEntry struct {
	authorization string
	at            time.Time
}

// New builds a Reconciler. The registry must already be populated with the
// startup-loaded apps (available or not) so reconciliation can compare
// against and swap them.
func New(cfg Config, reg *runner.Registry, builder Builder, logger *slog.Logger) *Reconciler {
	if cfg.Debounce == 0 {
		cfg.Debounce = DefaultDebounce
	}

	if cfg.Interval == 0 {
		cfg.Interval = DefaultInterval
	}

	// The identity seam defaults to the package fingerprint entry point; a test
	// may inject one to observe the single per-reconcile resolution.
	fingerprint := cfg.Fingerprint
	if fingerprint == nil {
		fingerprint = app.SelectAndFingerprintApp
	}

	return &Reconciler{
		root:                                cfg.Root,
		debounce:                            cfg.Debounce,
		interval:                            cfg.Interval,
		reg:                                 reg,
		builder:                             builder,
		log:                                 logger,
		st:                                  cfg.State,
		fingerprint:                         fingerprint,
		retire:                              cfg.Retire,
		audit:                               cfg.Audit,
		updateSchedules:                     cfg.UpdateSchedules,
		updateServices:                      cfg.UpdateServices,
		updateServicesWithStatus:            cfg.UpdateServicesWithStatus,
		updateServicesObservationWithStatus: cfg.UpdateServicesObservationWithStatus,
		updateServicesLifecycle:             cfg.UpdateServicesWithLifecycle,
		updateServicesObservationLifecycle:  cfg.UpdateServicesObservationWithLifecycle,
		removeServices:                      cfg.RemoveServices,
		removeAppResources:                  cfg.RemoveAppResources,
		retireAppImages:                     cfg.RetireAppImages,
		deploymentProgress:                  cfg.DeploymentProgress,
		deploymentDrift:                     cfg.DeploymentDrift,
		fingerprints:                        map[string]string{},
		imageSelections:                     map[string]string{},
		generations:                         map[string]uint64{},
		verified:                            map[string]verifiedContent{},
		reverifyCooldown:                    map[string]reverifyCooldownEntry{},
		fencingTokens:                       map[string]state.FencingToken{},
		deploymentRequired:                  map[string]struct{}{},
		deploymentFingerprints:              map[string]string{},
		deploymentTemplates:                 map[string]string{},
		deploymentInvalid:                   map[string]string{},
		deploymentInvalidTemplates:          map[string]string{},
		deploymentRemoved:                   map[string]bool{},
		deploymentDriftReported:             map[string]bool{},
		timers:                              map[string]*time.Timer{},
		incoming:                            make(chan string, DefaultQueueSize),
		done:                                make(chan struct{}),
		imageHints:                          map[string]map[*runtime.Prepared]imageHint{},
		imageHintWake:                       make(chan struct{}, 1),
		resync:                              make(chan struct{}, 1),
		watchRetries:                        map[string]*watchRetryState{},
		watchWake:                           make(chan struct{}, 1),
		watchTerm:                           make(chan error, 1),
	}
}

// Seed records the fingerprint for a currently-loaded app so the first
// reconcile pass does not rebuild an app that was already prepared at
// startup. The fingerprint is SUPPLIED by the caller: it is the identity the
// prepared image was ACTUALLY built from (runtime.Prepared.Fingerprint, derived
// from the source snapshot Prepare captured), so Seed never re-reads the source
// tree and the seed describes what is really baked even if the tree changed
// during the build.
//
// It is called once during wiring, after PrepareWatch has established change
// detection and before Start. A change that lands between the caller's
// fingerprint computation and PrepareWatch, or DURING the build, is still
// detected: the first reconcile rescans the tree and finds it different from the
// recorded built identity, so it observes the change as a rebuild — never a
// missed update. An empty value is stored as-is; because no real fingerprint is
// empty, the first reconcile simply treats the app as changed and rebuilds
// it (the desired behavior for an unprepared app).
func (r *Reconciler) Seed(fn app.App, fingerprint string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fingerprints[fn.Name] = fingerprint
}

// SeedImageSelection records the runtime base-image selection identity the app's
// published generation was ACTUALLY built from. It is seeded from the same
// startup publication result that produced the fingerprint, so the first live
// pass compares the current validated snapshot against that built identity even
// if the snapshot changed between startup publication and the first pass. An
// empty identity is the unpinned state and is stored explicitly; a fake or
// non-runtime-backed builder that never calls this keeps the legacy
// source-fingerprint-only skip behavior.
func (r *Reconciler) SeedImageSelection(name, identity string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.imageSelections[name] = identity
}

// VerifiedSince reports the app names whose content this Reconciler successfully
// read and fingerprinted strictly after since, under the authorization epoch that
// is currently installed. A verification from an earlier authorization is never
// reported: a materialization or authorization update advances the epoch, so the
// deployment coordinator's independent drift backstop hashes the whole authorized
// set once after such an update instead of trusting pre-update timestamps. The
// strict comparison keeps a verification exactly on a window boundary from being
// trusted by two checks; the next check hashes it conservatively instead.
//
// Within one authorization the coordinator uses it to hash only authorized apps
// this Reconciler has not verified since the coordinator's previous check, so a
// build backlog in the single reconcile pump cannot delay drift detection while
// the steady state never hashes the same tree twice per interval. It is a
// progress marker, never an input to a reconcile decision.
func (r *Reconciler) VerifiedSince(since time.Time) map[string]struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]struct{}, len(r.verified))
	for name, entry := range r.verified {
		if entry.epoch == r.deploymentEpoch && entry.at.After(since) {
			out[name] = struct{}{}
		}
	}
	return out
}

// SetDeploymentAuthorization installs the coordinated deployment generation whose
// tree was materialized in /apps. It ALWAYS enables the coordinated gate; a
// generation of 0 (configured Git source but no desired revision yet) authorizes
// no local app, so local /apps remains inert. It does not disable the gate.
// fingerprints is the authoritative app -> content fingerprint set; invalid
// names are desired-but-unloadable apps (never local drift), and removed lists
// apps that belonged to the previous generation but are absent from this one, so
// their removal — and only their removal — is authorized. Any other local
// addition, edit, or deletion is treated as drift and never becomes a desired
// generation.
func (r *Reconciler) SetDeploymentAuthorization(
	generation int64,
	fingerprints map[string]string,
	templateIdentities map[string]string,
	removed []string,
) {
	r.SetDeploymentAuthorizationWithInvalid(
		generation, fingerprints, templateIdentities, nil, nil, removed)
}

// SetDeploymentAuthorizationWithInvalid installs the same coordinated
// authorization plus the desired-but-unloadable app set and their materialized
// template identities. Those apps are not local drift: the reconciler preserves
// any previous active registry entry and records/retains the invalid diagnostic.
func (r *Reconciler) SetDeploymentAuthorizationWithInvalid(
	generation int64,
	fingerprints map[string]string,
	templateIdentities map[string]string,
	invalid map[string]string,
	invalidTemplates map[string]string,
	removed []string,
) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deploymentEnabled = true
	// Advance the authorization epoch: every content verification recorded before
	// this update was made against a different authorization, so the coordinator's
	// independent backstop must not trust it.
	r.deploymentEpoch++
	r.deploymentGeneration = generation

	r.deploymentFingerprints = make(map[string]string, len(fingerprints))
	maps.Copy(r.deploymentFingerprints, fingerprints)

	r.deploymentTemplates = make(map[string]string, len(templateIdentities))
	maps.Copy(r.deploymentTemplates, templateIdentities)

	r.deploymentInvalid = make(map[string]string, len(invalid))
	maps.Copy(r.deploymentInvalid, invalid)

	r.deploymentInvalidTemplates = make(map[string]string, len(invalidTemplates))
	maps.Copy(r.deploymentInvalidTemplates, invalidTemplates)

	r.deploymentRemoved = make(map[string]bool, len(removed))
	for _, name := range removed {
		r.deploymentRemoved[name] = true
	}
	r.deploymentDriftReported = map[string]bool{}
	required := make(map[string]struct{}, len(fingerprints)+len(invalid)+len(removed))
	for name := range fingerprints {
		required[name] = struct{}{}
	}
	for name := range invalid {
		required[name] = struct{}{}
	}
	for _, name := range removed {
		if name != "" {
			required[name] = struct{}{}
		}
	}
	r.deploymentRequired = required
	r.deploymentRequiredEpoch = r.deploymentEpoch
	if r.reg != nil {
		r.reg.SetDeploymentAuthorizationGeneration(generation)
		if len(required) == 0 && generation > 0 {
			r.reg.AttestDeploymentGenerationWhenEmpty(generation)
		}
	}
}

// MarkDeploymentMatchingReady attests the matching view for a generation whose
// registry contents were already proven authoritative by startup validation.
// Live generation transitions leave the attestation cleared until reconciling
// every required name completes.
func (r *Reconciler) MarkDeploymentMatchingReady(generation int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.deploymentEnabled || generation <= 0 ||
		r.deploymentGeneration != generation {
		return
	}
	r.deploymentRequired = map[string]struct{}{}
	r.deploymentRequiredEpoch = r.deploymentEpoch
	if r.reg != nil {
		r.reg.AttestDeploymentGeneration(generation)
	}
}

// noteDeploymentMatchingReady records that name's registry matching
// representation now reflects the authorization captured by generation/epoch.
// When every name required by that authorization is ready, the registry is
// attested for retirement at that generation. A stale epoch/generation is
// ignored so an old pass cannot attest a newer authorization.
func (r *Reconciler) noteDeploymentMatchingReady(name string, generation int64, epoch uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.deploymentEnabled || generation <= 0 ||
		r.deploymentEpoch != epoch || r.deploymentGeneration != generation {
		return
	}
	if _, ok := r.deploymentRequired[name]; !ok {
		return
	}
	delete(r.deploymentRequired, name)
	if len(r.deploymentRequired) != 0 {
		return
	}
	if r.reg != nil {
		r.reg.AttestDeploymentGeneration(generation)
	}
}

// SeedFencingToken records the PostgreSQL fencing token returned by the exact
// startup discovery write for name. It seeds the cross-worker fence for the
// first live pass (notably the unchanged-service observation path) and must come
// from the caller's own discovery/persisting result — never from a later read of
// apps.fencing_token, which could claim another worker's generation. A zero
// token clears any seeded value, so guarded writes stay suppressed rather than
// guessing.
func (r *Reconciler) SeedFencingToken(name string, fencingToken state.FencingToken) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if fencingToken > 0 {
		r.fencingTokens[name] = fencingToken
		return
	}
	delete(r.fencingTokens, name)
}

// PrepareWatch creates the fsnotify watcher and installs the recursive watches
// SYNCHRONOUSLY, without starting the background loops. It is the ordering seam
// the worker uses to establish change detection BEFORE trusting the supplied
// startup fingerprints: the worker calls PrepareWatch, then Seed for each
// startup app, then Start. Any change after the watch is installed is
// observed as an fsnotify event; a change between the startup fingerprint scan
// and this point is also caught, because Seed stores the identity the image was
// ACTUALLY built from (the snapshot capture inside Prepare), and the first
// reconcile rescans the live tree and finds it different.
//
// It is idempotent: a watcher already prepared (Start called after
// PrepareWatch, or a second PrepareWatch) is reused as-is. An error creating the
// watcher itself is returned and leaves the reconciler unwatched. Individual
// directory watch registration failures during the initial walk are NOT
// returned and do NOT abandon the watcher: they are indexed for bounded-backoff
// retry (see addWatchRecursive and eventLoop), because one unreadable subtree
// must not disable change detection for every other app.
func (r *Reconciler) PrepareWatch(ctx context.Context) error {
	r.ctx = ctx
	if r.w != nil {
		return nil
	}
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	r.w = w
	r.addWatchRecursive(r.root)
	return nil
}

// Start runs the watch loop, the debounce pump, and the periodic ticker in
// background goroutines until ctx is cancelled or watch delivery fails
// terminally, then JOINS them before returning. It is intended to be called
// concurrently with the stream consumer; the caller can therefore use Start's
// return (or the worker's reconciler shutdown step) as a barrier that no further
// reconcile is in flight.
//
// Start first calls PrepareWatch, so a caller that already established the
// watch (the worker, to seed the supplied fingerprints safely) reuses it rather
// than installing a second one; a caller that did not (tests, standalone
// callers) gets the watcher created here. A watcher-construction error is
// returned without starting the loops. An unexpected close of the watcher's
// events or errors channel (after Startup, and not caused by ctx) is a terminal
// watcher failure: the event loop stops, Start tears the loops down, and returns
// the error so the caller can surface it instead of leaving a silently running
// reconciler with no change detection.
func (r *Reconciler) Start(ctx context.Context) error {
	if err := r.PrepareWatch(ctx); err != nil {
		return err
	}

	r.loops.Add(3)
	go r.pump()
	go r.ticker()
	go r.eventLoop()

	var watchErr error
	select {
	case <-ctx.Done():
	case watchErr = <-r.watchTerm:
	}
	// Mark shutdown and drop pending recovery hints BEFORE closing done, so a
	// hint arriving concurrently is rejected rather than accepted after
	// teardown began. close(done) then releases a pump parked on an empty queue
	// (or a dispatch blocked on a full queue) so the pump observes shutdown and
	// stops. It also releases the ticker (which may otherwise still be waiting
	// on its interval after a terminal watcher failure).
	r.mu.Lock()
	r.shuttingDown = true
	r.imageHints = map[string]map[*runtime.Prepared]imageHint{}
	r.mu.Unlock()
	close(r.done)
	_ = r.w.Close()
	// Stop any still-pending debounce timers so they cannot fire and dispatch a
	// stale name after we've begun tearing down.
	r.mu.Lock()
	for name, t := range r.timers {
		t.Stop()
		delete(r.timers, name)
	}
	r.mu.Unlock()
	// Join every loop. After this, no reconcile can be dispatched into the
	// runtime manager or the state DB, so the worker may close them.
	r.loops.Wait()
	return watchErr
}

// Enqueue debounces an event for name: only one reconcile fires after the
// debounce window, coalescing rapid editor saves.
func (r *Reconciler) Enqueue(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t, ok := r.timers[name]; ok {
		t.Reset(r.debounce)
		return
	}
	t := time.AfterFunc(r.debounce, func() {
		r.dispatch(name)
	})
	r.timers[name] = t
}

// HintImageNotFound records an execution-time image-not-found hint for name's
// exact published generation and wakes the serialized pump. It is nonblocking
// and coalesced by app and failed published generation: repeated failures for
// one generation collapse, and the pump drops a hint whose generation is no
// longer the registry's published generation before reconciling. While a
// failed recovery is waiting for its bounded retry, repeated hints for that
// same generation coalesce into the scheduled retry without bypassing it.
// Unlike Enqueue it never arms or resets a debounce timer, so continuous
// failures cannot starve recovery.
func (r *Reconciler) HintImageNotFound(name string, published *runtime.Prepared) {
	if r == nil || name == "" || published == nil || published.Image == "" {
		return
	}
	now := time.Now()
	r.mu.Lock()
	if r.shuttingDown || r.doneClosed() {
		r.mu.Unlock()
		return
	}
	if r.imageHints == nil {
		r.imageHints = map[string]map[*runtime.Prepared]imageHint{}
	}
	hints := r.imageHints[name]
	if hints == nil {
		hints = map[*runtime.Prepared]imageHint{}
		r.imageHints[name] = hints
	}
	if intent, ok := hints[published]; ok {
		if intent.retryAt.After(now) {
			r.mu.Unlock()
			return
		}
	} else {
		hints[published] = imageHint{}
	}
	wake := r.imageHintWake
	r.mu.Unlock()
	if wake != nil {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

// retryImageHint preserves a failed recovery intent with bounded pacing. A
// hint that arrived concurrently while the pass ran coalesces into this
// scheduled retry instead of forcing an immediate second attempt.
func (r *Reconciler) retryImageHint(name string, published *runtime.Prepared, failures int) {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.shuttingDown || r.doneClosed() {
		return
	}
	if r.imageHints == nil {
		r.imageHints = map[string]map[*runtime.Prepared]imageHint{}
	}
	hints := r.imageHints[name]
	if hints == nil {
		hints = map[*runtime.Prepared]imageHint{}
		r.imageHints[name] = hints
	}
	intent := hints[published]
	if !intent.retryAt.IsZero() && intent.retryAt.After(now) {
		return
	}
	intent.failures = failures
	intent.retryAt = now.Add(imageHintRetryDelay(failures))
	hints[published] = intent
}

// nextImageHintRetry reports the wait until the earliest scheduled image-hint
// retry, or false when no retry is pending.
func (r *Reconciler) nextImageHintRetry() (time.Duration, bool) {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.shuttingDown || r.doneClosed() {
		return 0, false
	}
	var earliest time.Time
	for _, hints := range r.imageHints {
		for _, intent := range hints {
			if intent.retryAt.IsZero() {
				continue
			}
			if earliest.IsZero() || intent.retryAt.Before(earliest) {
				earliest = intent.retryAt
			}
		}
	}
	if earliest.IsZero() {
		return 0, false
	}
	return earliest.Sub(now), true
}

// doneClosed reports whether the reconciler has already observed shutdown. It
// only reads the closed-once done channel, so it never races a close or panics.
func (r *Reconciler) doneClosed() bool {
	if r.done == nil {
		return false
	}
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// shutdownRequested reports whether teardown has begun, checking both the
// mutex-guarded mark set by Start and the closed done channel used by
// skeleton-pump tests.
func (r *Reconciler) shutdownRequested() bool {
	r.mu.Lock()
	closing := r.shuttingDown
	r.mu.Unlock()
	return closing || r.doneClosed()
}

// dispatch feeds an app into the single reconciler goroutine (the pump).
// The send blocks when the queue is full (there is no default case): the caller
// is a debounce timer goroutine, so backpressure simply delays that timer
// rather than dropping the reconcile. Both the debounce timers and the periodic
// pass converge here so no two reconciles of the same app ever run
// concurrently. incoming is never closed; done lets a sender parked on a full
// queue unblock at shutdown. If both cases are ready the select chooses at
// random, so done is not strictly prioritized, but either outcome is safe: a
// timer firing during teardown either enqueues into a queue the pump will stop
// draining, or returns without sending. Neither panics on a closed channel.
func (r *Reconciler) dispatch(name string) {
	select {
	case r.incoming <- name:
	case <-r.done:
	}
}

// pump consumes app names serially, so distinct apps can queue
// independently but no app is ever reconciled twice concurrently. It exits
// when done is closed, without relying on incoming ever being closed. A
// pending image-hint retry deadline is observed by the pump's own timer, so
// failed recovery re-drives through the same serialized loop with no extra
// scheduling goroutine.
func (r *Reconciler) pump() {
	defer r.loops.Done()
	var retryTimer *time.Timer
	var retry <-chan time.Time
	stopRetry := func() {
		if retryTimer == nil {
			return
		}
		if !retryTimer.Stop() {
			select {
			case <-retryTimer.C:
			default:
			}
		}
		retryTimer = nil
		retry = nil
	}
	defer stopRetry()
	armRetry := func() {
		stopRetry()
		wait, ok := r.nextImageHintRetry()
		if !ok {
			return
		}
		if wait < 0 {
			wait = 0
		}
		retryTimer = time.NewTimer(wait)
		retry = retryTimer.C
	}
	for {
		// Shutdown takes precedence over every ready input so no reconcile
		// (including recovery) starts once teardown has begun.
		if r.shutdownRequested() {
			return
		}
		armRetry()
		select {
		case name := <-r.incoming:
			if r.shutdownRequested() {
				return
			}
			r.mu.Lock()
			if t := r.timers[name]; t != nil {
				t.Stop()
				delete(r.timers, name)
			}
			r.mu.Unlock()
			r.reconcileApp(name)
		case <-r.imageHintWake:
			r.reconcileImageHints()
		case <-retry:
			retryTimer = nil
			retry = nil
			r.reconcileImageHints()
		case <-r.done:
			return
		}
	}
}

// reconcileImageHints drains the due coalesced image-loss hints on the pump
// and reconciles only apps whose current published generation is still one
// that failed. A stale hint for a superseded generation is dropped without a
// build, and the normal reconcileApp path retains deployment authorization,
// fingerprint, and publication fencing. If a pass does not replace the failed
// generation, the intent stays pending with bounded retry pacing and the pump
// re-drives it later. Shutdown drops pending recovery without starting any
// reconcile.
func (r *Reconciler) reconcileImageHints() {
	if r.shutdownRequested() {
		return
	}
	now := time.Now()
	r.mu.Lock()
	if r.shuttingDown || r.doneClosed() {
		r.imageHints = map[string]map[*runtime.Prepared]imageHint{}
		r.mu.Unlock()
		return
	}
	due := map[string]map[*runtime.Prepared]int{}
	for name, hints := range r.imageHints {
		for published, intent := range hints {
			if intent.retryAt.After(now) {
				continue
			}
			if due[name] == nil {
				due[name] = map[*runtime.Prepared]int{}
			}
			due[name][published] = intent.failures
			delete(hints, published)
		}
		if len(hints) == 0 {
			delete(r.imageHints, name)
		}
	}
	r.mu.Unlock()
	for name, failed := range due {
		if r.shutdownRequested() {
			return
		}
		current := r.reg.GetByName(name)
		if current == nil || current.Prepared() == nil {
			continue
		}
		published := current.Prepared()
		failures, ok := failed[published]
		if !ok {
			continue
		}
		attempt := failures + 1
		r.log.Info("App: image-missing recovery started",
			"app", name,
			"image", published.Image,
			"attempt", attempt,
			"outcome", "recovering",
		)
		r.reconcileAppHinted(name, published)
		if r.shutdownRequested() {
			return
		}
		after := r.reg.GetByName(name)
		if after != nil && after.Prepared() != nil &&
			after.Prepared() != published {
			r.log.Info("App: image-missing recovery succeeded",
				"app", name,
				"image", published.Image,
				"new_image", after.Prepared().Image,
				"attempt", attempt,
				"outcome", "recovered",
			)
			continue
		}
		r.log.Warn("App: image-missing recovery failed",
			"app", name,
			"image", published.Image,
			"attempt", attempt,
			"outcome", "failed",
		)
		r.retryImageHint(name, published, failures+1)
	}
}

// ticker periodically reconciles every known app, catching events the
// watcher missed. This periodic audit INTENTIONALLY re-hashes each app's
// selected content (reconcileApp's SelectAndFingerprintApp) even when
// no fsnotify event fired: it is the backstop for a missed create/add/remove,
// an fsnotify overflow, or a transient "unavailable" retry, and it is what makes
// change detection correct on Docker Desktop bind mounts, where fsnotify
// delivery is unreliable and stat-metadata-only schemes (mtime/size) miss
// same-size rapid edits. Every optimization in this file leaves that periodic
// hash in place; a no-event or metadata-only assumption would weaken
// correctness, so it is deliberately retained. An unchanged audit finds the
// same fingerprint and skips (no build), so the cost is the single read the
// backstop exists to perform.
//
// In a coordinated deployment this pass is the primary drift verifier: it
// compares each app against the materialized authorization and reports every
// mismatch as drift (see DeploymentDrift), including authorized names that are
// not candidates on disk (see missingNames). Each successful content
// fingerprint is recorded (VerifiedSince) so the deployment coordinator's
// independent drift backstop can hash only the apps this pass has not verified
// within one interval. That keeps the independent path prompt when a long build
// holds this serial pump, without re-hashing the whole tree every cadence.
//
// Each pass first fires the Config.Audit hook (when set): it is the re-drive
// point for deferred image cleanup, so an image whose bounded removal retries
// were exhausted while a service container still referenced it is removed once
// the reference state changes, without a timer or goroutine per image.
//
// The same loop also consumes the coalesced resync requests raised after the
// initial watch walk and by eventLoop after a recoverable watcher gap or a
// restored root watch. They run the same discovery sweep immediately (without
// the audit hook, which is specific to the periodic cadence) instead of waiting
// for the next tick.
func (r *Reconciler) ticker() {
	defer r.loops.Done()
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-r.done:
			return
		case <-r.resync:
			// A recoverable watch gap (or a restored root watch) may have
			// missed creates/removals, not only edits to known apps. Run the
			// same discovery sweep the periodic backstop uses, without waiting
			// for the interval. The eventLoop coalesces these requests.
			r.reconcileAll()
		case <-ticker.C:
			if r.audit != nil {
				r.audit()
			}
			r.reconcileAll()
		}
	}
}

// rctx returns the reconciler context or context.Background outside Start (tests).
func (r *Reconciler) rctx() context.Context {
	if r.ctx != nil {
		return r.ctx
	}
	return context.Background()
}
