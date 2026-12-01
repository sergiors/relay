//go:build !integration && !e2e

package reconciler

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"

	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// headersAddedToProbeTemplate is byte-identical to
// healthcheckPublishTemplate except for the healthcheck headers block: the
// exact edit shape whose content fingerprint must NOT change while the desired
// service configuration MUST.
const headersAddedToProbeTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: service
    entrypoint: service.js
    port: 3000
    healthcheck:
      path: /health
      headers:
        Host: api.internal
`

// retryProbeTemplate declares the shortest allowed probe interval so the
// health-retry window derived from an observed failure stays small in tests;
// retryProbeHeadersTemplate differs ONLY in the headers block.
const retryProbeTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: service.js
    entrypoint: service.js
    port: 3000
    healthcheck:
      path: /health
      interval: 1s
`

const retryProbeHeadersTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: service.js
    entrypoint: service.js
    port: 3000
    healthcheck:
      path: /health
      interval: 1s
      headers:
        Host: api.internal
`

// ephemeralBaseTemplate and ephemeralEditedTemplate differ ONLY in the
// per-service ephemeral destination: runtime-only configuration the image
// fingerprint deliberately strips, so it reaches the unchanged-fingerprint
// skip path exactly like a headers edit.
const ephemeralBaseTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: service
    entrypoint: service.js
    port: 3000
    ephemeral: [/run/cache]
`

const ephemeralEditedTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: service
    entrypoint: service.js
    port: 3000
    ephemeral: [/var/cache/nginx]
`

// servicePublicationKind labels which lifecycle hook the reconciler chose for
// one skip-path service publication: desired state supersedes pending
// coordinator work, an observation merely verifies it.
type servicePublicationKind string

const (
	publicationDesired     servicePublicationKind = "desired"
	publicationObservation servicePublicationKind = "observation"
)

// servicePublication records one lifecycle publication: the classification the
// reconciler chose, the probe headers it published, and the completion
// callbacks that actually fired for this exact publication.
type servicePublication struct {
	kind    servicePublicationKind
	headers map[string]string

	mu        sync.Mutex
	completes []error
}

func (p *servicePublication) complete(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.completes = append(p.completes, err)
}

func (p *servicePublication) completeCalls() []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]error(nil), p.completes...)
}

// probeHeaders copies the first service's probe request headers so a
// publication's payload can be asserted after later passes mutate nothing.
func probeHeaders(tmpl *app.Template) map[string]string {
	if tmpl == nil || len(tmpl.Services) == 0 ||
		tmpl.Services[0].Healthcheck == nil {
		return nil
	}
	headers := tmpl.Services[0].Healthcheck.Headers
	if len(headers) == 0 {
		return nil
	}
	return maps.Clone(headers)
}

// servicePublicationRecorder captures every lifecycle publication in order.
type servicePublicationRecorder struct {
	mu    sync.Mutex
	calls []*servicePublication
}

// record captures one publication and returns the hooks to forward: the
// completion callback is wrapped so a test observes whether the reconciler's
// status callbacks fired for this exact publication.
func (r *servicePublicationRecorder) record(
	kind servicePublicationKind, _ string, tmpl *app.Template, _ string,
	hooks ServiceRequestHooks,
) ServiceRequestHooks {
	entry := &servicePublication{kind: kind, headers: probeHeaders(tmpl)}
	if hooks.OnComplete != nil {
		onComplete := hooks.OnComplete
		hooks.OnComplete = func(err error) {
			entry.complete(err)
			onComplete(err)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, entry)
	return hooks
}

func (r *servicePublicationRecorder) all() []*servicePublication {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*servicePublication(nil), r.calls...)
}

func (r *servicePublicationRecorder) kinds() []servicePublicationKind {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]servicePublicationKind, len(r.calls))
	for i, call := range r.calls {
		out[i] = call.kind
	}
	return out
}

// wireLifecyclePublications mirrors the production worker's lifecycle wiring
// (worker.enqueueLiveServicesWithLifecycle and its observation twin): the
// desired hook publishes through EnqueueWithHooksLeased, the observation hook
// through EnqueueObservationWithHooksLeased. The test app's image is not
// Relay-owned and its prepared env is empty, so lease and preparedEnv are nil
// exactly as production would pass them for this shape.
func wireLifecyclePublications(
	cfg *Config, rec *servicePublicationRecorder, c *ServiceCoordinator,
) {
	cfg.UpdateServicesWithLifecycle = func(
		name string, tmpl *app.Template, image string, hooks ServiceRequestHooks,
	) {
		forward := rec.record(publicationDesired, name, tmpl, image, hooks)
		c.EnqueueWithHooksLeased(name, tmpl, image, nil, nil, forward)
	}
	cfg.UpdateServicesObservationWithLifecycle = func(
		name string, tmpl *app.Template, image string, hooks ServiceRequestHooks,
	) {
		forward := rec.record(publicationObservation, name, tmpl, image, hooks)
		c.EnqueueObservationWithHooksLeased(name, tmpl, image, nil, nil, forward)
	}
}

// recordLifecyclePublications wires both status-capable lifecycle hooks for
// classification-only tests that assert which publication the reconciler
// chooses without running a coordinator.
func recordLifecyclePublications(cfg *Config, rec *servicePublicationRecorder) {
	cfg.UpdateServicesWithLifecycle = func(
		name string, tmpl *app.Template, image string, hooks ServiceRequestHooks,
	) {
		rec.record(publicationDesired, name, tmpl, image, hooks)
	}
	cfg.UpdateServicesObservationWithLifecycle = func(
		name string, tmpl *app.Template, image string, hooks ServiceRequestHooks,
	) {
		rec.record(publicationObservation, name, tmpl, image, hooks)
	}
}

// recordingPendingDocker records every StartService spec beside the pending
// fake's contract (first start pending, later starts terminal), so a test can
// assert which probe configuration reached service reconciliation.
type recordingPendingDocker struct {
	*pendingServiceDocker
	mu    sync.Mutex
	specs []runtime.ServiceSpec
}

func (d *recordingPendingDocker) StartService(
	ctx context.Context, spec runtime.ServiceSpec, replica int,
) (string, error) {
	d.mu.Lock()
	d.specs = append(d.specs, spec)
	d.mu.Unlock()
	return d.pendingServiceDocker.StartService(ctx, spec, replica)
}

func (d *recordingPendingDocker) startedSpecs() []runtime.ServiceSpec {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]runtime.ServiceSpec(nil), d.specs...)
}

// lifecycleHarness is one app directory with an available seeded generation
// and a reconciler wired by cfgHook.
type lifecycleHarness struct {
	r       *Reconciler
	builder *fakeBuilder
	dir     string
	name    string
}

func newLifecycleHarness(
	t *testing.T, name, rawTemplate string, cfgHook func(*Config),
) lifecycleHarness {
	t.Helper()
	root := t.TempDir()
	dir := writeTemplateAppDir(t, root, name, rawTemplate)
	builder := &fakeBuilder{}
	initial := runner.NewPrepared(
		app.App{Name: name, Dir: dir, Template: mustParse(rawTemplate)},
		&runtime.Prepared{Name: name, Image: "img-" + name},
		builder,
	)
	r, _ := newTestReconciler(t, root, builder, []*runner.PreparedApp{initial}, cfgHook)
	return lifecycleHarness{r: r, builder: builder, dir: dir, name: name}
}

func (h lifecycleHarness) editTemplate(t *testing.T, raw string) {
	t.Helper()
	if err := os.WriteFile(
		filepath.Join(h.dir, "template.yaml"), []byte(raw), 0o644,
	); err != nil {
		t.Fatalf("write edited template: %v", err)
	}
}

func (h lifecycleHarness) fingerprint() string {
	h.r.mu.Lock()
	defer h.r.mu.Unlock()
	return h.r.fingerprints[h.name]
}

// TestHeadersOnlyEditPublishesDesiredSupersedingPendingRequest is the
// regression for a headers-only template edit reaching the unchanged-fingerprint
// skip path while the previous service request is still pending in the
// coordinator.
//
// Given an available app whose first lifecycle service pass ended externally
// pending, when ONLY the healthcheck headers block is edited on disk, then the
// next reconcile must publish the edit as DESIRED state (it supersedes the
// pending request and clears its wake), send the new headers to service
// reconciliation, keep the superseded request's callbacks from activating, and
// move neither the fingerprint nor the builder.
func TestHeadersOnlyEditPublishesDesiredSupersedingPendingRequest(t *testing.T) {
	// given an available app whose baseline service pass is pending in the
	// coordinator (the parsed probe declares no headers yet)
	docker := &recordingPendingDocker{
		pendingServiceDocker: newPendingServiceDocker(),
	}
	services := NewServiceReconciler(
		docker, nil, testutil.DiscardLogger(), testReconcileTimeout)
	coordinator := NewServiceCoordinator(services)
	lifecycle, cancel := context.WithCancel(context.Background())
	coordinator.Start(lifecycle)
	t.Cleanup(func() {
		cancel()
		joinCtx, joinCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer joinCancel()
		if err := coordinator.Join(joinCtx); err != nil {
			t.Errorf("join: %v", err)
		}
	})

	rec := &servicePublicationRecorder{}
	h := newLifecycleHarness(t, "svc-hc", healthcheckPublishTemplate,
		func(cfg *Config) {
			wireLifecyclePublications(cfg, rec, coordinator)
		})

	h.r.reconcileApp("svc-hc")
	baseline := rec.all()
	if len(baseline) != 1 || baseline[0].kind != publicationObservation {
		t.Fatalf("baseline publications = %v, want exactly one observation",
			rec.kinds())
	}
	select {
	case <-docker.pendingSignal:
	case <-time.After(2 * time.Second):
		t.Fatal("the baseline service pass never reached StartService")
	}
	waitCoordinator(t, coordinator)
	if got := docker.startCalls.Load(); got != 1 {
		t.Fatalf("StartService calls = %d, want 1 (the request must stay "+
			"pending without a wake)", got)
	}
	fpBefore := h.fingerprint()

	// when ONLY the healthcheck headers block is edited on disk
	h.editTemplate(t, headersAddedToProbeTemplate)
	h.r.reconcileApp("svc-hc")

	// then the unchanged-fingerprint pass classifies the edit as DESIRED
	// state, not an observation of the old configuration
	calls := rec.all()
	if len(calls) != 2 || calls[1].kind != publicationDesired {
		t.Fatalf("publications after the headers-only edit = %v, want "+
			"[observation desired]", rec.kinds())
	}
	wantHeaders := map[string]string{"Host": "api.internal"}
	if !maps.Equal(calls[1].headers, wantHeaders) {
		t.Fatalf("desired publication headers = %v, want %v",
			calls[1].headers, wantHeaders)
	}

	// then the superseded pending request concludes synchronously: its stale
	// completion callback must never activate before reconcileApp returns
	if got := baseline[0].completeCalls(); len(got) != 0 {
		t.Fatalf("superseded baseline completions = %v, want none (stale "+
			"callbacks must not activate)", got)
	}

	// then no rebuild happened and the fingerprint did not move
	if fpAfter := h.fingerprint(); fpAfter != fpBefore {
		t.Fatalf("fingerprint = %q, want the unchanged %q", fpAfter, fpBefore)
	}
	if got := h.builder.prepares(); got != 0 {
		t.Fatalf("Prepare calls = %d, want 0 (a headers-only edit must not "+
			"rebuild)", got)
	}

	// then service reconciliation converges the NEW headers with the
	// unchanged image, and the new publication's own completion fires once
	waitCoordinator(t, coordinator)
	specs := docker.startedSpecs()
	if len(specs) != 2 {
		t.Fatalf("StartService specs = %d, want exactly one more pass after "+
			"the edit", len(specs))
	}
	if specs[0].Healthcheck != nil && len(specs[0].Healthcheck.Headers) != 0 {
		t.Fatalf("baseline spec headers = %v, want none", specs[0].Healthcheck.Headers)
	}
	if specs[1].Healthcheck == nil ||
		!maps.Equal(specs[1].Healthcheck.Headers, wantHeaders) {
		got := map[string]string(nil)
		if specs[1].Healthcheck != nil {
			got = specs[1].Healthcheck.Headers
		}
		t.Fatalf("service reconciliation received headers = %v, want %v "+
			"(the old pending configuration must not be what converges)", got,
			wantHeaders)
	}
	if errs := calls[1].completeCalls(); len(errs) != 1 || errs[0] != nil {
		t.Fatalf("desired completions = %v, want exactly one success", errs)
	}
}

// TestRuntimeOnlyEditPublishesDesiredOnceThenObserves pins the publication
// classification across repeated passes: a runtime-only template edit (which
// the image fingerprint deliberately ignores) must publish DESIRED state
// exactly once, and a later periodic pass over the same accepted bytes must
// observe — not reclassify the same delta as another desired change, which
// would supersede pending work and reset retry eligibility on every tick.
func TestRuntimeOnlyEditPublishesDesiredOnceThenObserves(t *testing.T) {
	wantSequence := []servicePublicationKind{
		publicationObservation, publicationDesired, publicationObservation,
	}

	runPasses := func(
		t *testing.T, name, base, edited string,
	) *servicePublicationRecorder {
		t.Helper()
		rec := &servicePublicationRecorder{}
		h := newLifecycleHarness(t, name, base, func(cfg *Config) {
			recordLifecyclePublications(cfg, rec)
		})
		h.r.reconcileApp(name)
		fpBefore := h.fingerprint()
		h.editTemplate(t, edited)
		h.r.reconcileApp(name)
		h.r.reconcileApp(name)
		if fpAfter := h.fingerprint(); fpAfter != fpBefore {
			t.Fatalf("fingerprint = %q, want the unchanged %q (a runtime-only "+
				"edit never moves the skip key)", fpAfter, fpBefore)
		}
		if got := h.builder.prepares(); got != 0 {
			t.Fatalf("Prepare calls = %d, want 0 (a runtime-only edit must "+
				"not rebuild)", got)
		}
		return rec
	}

	assertSequence := func(t *testing.T, rec *servicePublicationRecorder) {
		t.Helper()
		if got := rec.kinds(); !slices.Equal(got, wantSequence) {
			t.Fatalf("publication kinds = %v, want %v (baseline observes; "+
				"the edit publishes desired once; a later pass over the "+
				"accepted bytes observes instead of reclassifying)", got,
				wantSequence)
		}
	}

	t.Run("headers-only edit", func(t *testing.T) {
		rec := runPasses(t, "svc-hc-headers", healthcheckPublishTemplate,
			headersAddedToProbeTemplate)
		assertSequence(t, rec)
		wantHeaders := map[string]string{"Host": "api.internal"}
		for _, call := range rec.all() {
			if call.kind == publicationDesired &&
				!maps.Equal(call.headers, wantHeaders) {
				t.Fatalf("desired publication headers = %v, want %v",
					call.headers, wantHeaders)
			}
		}
	})

	t.Run("ephemeral-only edit (pre-existing stale registry baseline)",
		func(t *testing.T) {
			rec := runPasses(t, "svc-hc-ephemeral", ephemeralBaseTemplate,
				ephemeralEditedTemplate)
			assertSequence(t, rec)
		})
}

// TestHeadersEditReachesServiceReconciliationBeforeStaleRetryDeadline pins
// the retry-window edge: while a failed health candidate holds a HARD retry
// window for the retained request, a headers-only edit must publish desired
// state that runs immediately — the stale retry eligibility belongs to the
// superseded request and must not block the new desired configuration — and
// the eventual replacement must converge under the new headers-bearing probe
// identity, with the superseded completion never activating.
func TestHeadersEditReachesServiceReconciliationBeforeStaleRetryDeadline(t *testing.T) {
	// given a converged candidate observed unhealthy: the baseline pass
	// records a hard health-retry window and its request stays pending
	f := newFakeDocker()
	md := newMarkerStoreDocker(f)
	hc := mustParse(retryProbeTemplate).Services[0].Healthcheck
	seedConvergedHealthService(f, "old-cand", "svc-retry", "service.js",
		"img-svc-retry", 3000, 0, hc, container.Unhealthy, 1)

	services := NewServiceReconciler(
		md, nil, testutil.DiscardLogger(), testReconcileTimeout)
	coordinator := NewServiceCoordinator(services)
	lifecycle, cancel := context.WithCancel(context.Background())
	coordinator.Start(lifecycle)
	t.Cleanup(func() {
		cancel()
		joinCtx, joinCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer joinCancel()
		if err := coordinator.Join(joinCtx); err != nil {
			t.Errorf("join: %v", err)
		}
	})

	rec := &servicePublicationRecorder{}
	h := newLifecycleHarness(t, "svc-retry", retryProbeTemplate,
		func(cfg *Config) {
			wireLifecyclePublications(cfg, rec, coordinator)
		})

	h.r.reconcileApp("svc-retry")
	waitCoordinator(t, coordinator)
	if kinds := rec.kinds(); len(kinds) != 1 ||
		kinds[0] != publicationObservation {
		t.Fatalf("baseline publications = %v, want exactly one observation",
			rec.kinds())
	}
	if got := f.resolveCount(); got != 1 {
		t.Fatalf("baseline service resolutions = %d, want 1", got)
	}
	deadline := scheduledDeadline(coordinator, "svc-retry")
	if deadline.IsZero() || !deadline.After(time.Now()) {
		t.Fatalf("scheduled deadline = %v, want the hard health-retry window",
			deadline)
	}
	fpBefore := h.fingerprint()

	// when the headers block is edited while that retry window is still running
	h.editTemplate(t, retryProbeHeadersTemplate)
	h.r.reconcileApp("svc-retry")

	// then the new desired configuration reaches service reconciliation BEFORE
	// the stale retry deadline: the window belonged to the superseded request
	// and must not hold the new configuration back
	cutoff := deadline.Add(-250 * time.Millisecond)
	if !time.Now().Add(200 * time.Millisecond).Before(cutoff) {
		t.Fatalf("retry deadline %v leaves no budget to observe the new "+
			"configuration arriving first", deadline)
	}
	deliveredBeforeDeadline := false
	pollUntil(t, "the new desired configuration to reach service "+
		"reconciliation before the stale retry deadline", func() bool {
		if !time.Now().Before(cutoff) {
			// Stop at the cutoff: the deadline must never be crossed, so
			// delivery after it is judged (failed) below, not accepted.
			return true
		}
		if f.resolveCount() >= 2 {
			deliveredBeforeDeadline = true
			return true
		}
		return false
	})
	if !deliveredBeforeDeadline {
		t.Fatalf("service resolutions before the stale retry deadline = %d, "+
			"want >= 2 (the new desired configuration must not be blocked by "+
			"the superseded request's retry eligibility)", f.resolveCount())
	}

	// then the pass classifies the edit as desired state carrying the new
	// headers
	calls := rec.all()
	if len(calls) != 2 || calls[1].kind != publicationDesired {
		t.Fatalf("publications after the headers-only edit = %v, want "+
			"[observation desired]", rec.kinds())
	}
	wantHeaders := map[string]string{"Host": "api.internal"}
	if !maps.Equal(calls[1].headers, wantHeaders) {
		t.Fatalf("desired publication headers = %v, want %v",
			calls[1].headers, wantHeaders)
	}

	// then the replacement converges under the NEW headers-bearing probe
	// identity
	wantLabel := runtime.ServiceHealthcheckLabel(
		mustParse(retryProbeHeadersTemplate).Services[0].Healthcheck)
	pollUntil(t, "the replacement under the headers-bearing probe identity",
		func() bool {
			last := md.lastStartedFor("svc-retry", "service.js")
			return last != nil && last.healthcheck == wantLabel
		})

	// then the superseded baseline completion never activates stale state,
	// and nothing rebuilt or moved the fingerprint
	if errs := calls[0].completeCalls(); len(errs) != 0 {
		t.Fatalf("superseded baseline completions = %v, want none", errs)
	}
	if got := h.builder.prepares(); got != 0 {
		t.Fatalf("Prepare calls = %d, want 0 (no rebuild)", got)
	}
	if fpAfter := h.fingerprint(); fpAfter != fpBefore {
		t.Fatalf("fingerprint = %q, want the unchanged %q", fpAfter, fpBefore)
	}
}
