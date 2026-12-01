//go:build !integration && !e2e

package reconciler

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"

	"relay/internal/app"
	"relay/internal/testutil"
)

// retryWindowTemplate is retryProbeTemplate with the longest practical test
// window: an observed failure records a 30-second hard retry eligibility, so
// no scheduled wake can fire while the test runs and every assertion about the
// recorded window is deterministic.
const retryWindowTemplate = `runtime: nodejs24.x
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
      interval: 30s
`

// TestUnrelatedRevisionChurnPreservesServiceRetryState pins the isolation
// contract between the shared deployment generation and one app's Docker-owned
// retry state (scenario: unrelated monorepo revisions preserve retry state).
//
// Given an available app whose healthcheck candidate was observed unhealthy —
// so its first pass recorded a durable attempt-1 retry window in Docker-owned
// metadata and its logical request stays pending — when several revisions that
// do NOT touch the app's effective configuration arrive (each modeled at the
// exact seam production delivers it: the coordinator's authorization handoff
// SetDeploymentAuthorization with a newer generation over the same
// fingerprint/identity set, followed by the re-enqueue of every authorized app
// that Coordinator.enqueueSnapshot performs after every materialization), then
// the reconciler's generation advances, each revision re-verifies the app
// through an OBSERVATION publication (never desired state that would supersede
// the pending request), and the retry attempt, the hard retry window, and the
// candidate set are preserved byte-for-byte: attempt still 1, RetryNotBefore
// still the original instant, no pass re-runs, no second candidate container,
// no rebuild, no completion.
//
// The real desired-row publication lives in the integration suites (it needs
// PostgreSQL), while the Docker-owned retry metadata lives behind the package's
// deterministic fakes (it needs the unit seams); the two cannot coexist under
// one build tag, so the generation advance is asserted at the reconciler's
// authorization seam — the production input that every materialized revision
// delivers to this path.
func TestUnrelatedRevisionChurnPreservesServiceRetryState(t *testing.T) {
	// given a converged candidate observed unhealthy: the baseline pass
	// records a hard health-retry window and its request stays pending
	f := newFakeDocker()
	md := newMarkerStoreDocker(f)
	hc := mustParse(retryWindowTemplate).Services[0].Healthcheck
	seedConvergedHealthService(f, "cand-1", "svc-a", "service.js",
		"img-svc-a", 3000, 0, hc, container.Unhealthy, 1)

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
	h := newLifecycleHarness(t, "svc-a", retryWindowTemplate,
		func(cfg *Config) {
			wireLifecyclePublications(cfg, rec, coordinator)
		})
	root := filepath.Dir(h.dir)
	tmpl := mustParse(retryWindowTemplate)
	fp, err := app.FingerprintApp(h.dir, tmpl)
	if err != nil {
		t.Fatalf("fingerprint %s: %v", h.name, err)
	}
	src, err := app.ReadTemplateSource(root, h.name)
	if err != nil {
		t.Fatalf("template source %s: %v", h.name, err)
	}
	tid := src.Identity

	h.r.reconcileApp(h.name)
	waitCoordinator(t, coordinator)
	if kinds := rec.kinds(); len(kinds) != 1 ||
		kinds[0] != publicationObservation {
		t.Fatalf("baseline publications = %v, want exactly one observation",
			rec.kinds())
	}
	baselineRetry, ok := md.markerState(h.name, "service.js", 0)
	if !ok || baselineRetry.CandidateAttempt != 1 ||
		baselineRetry.CandidateContainerID != "cand-1" ||
		!baselineRetry.RetryNotBefore.After(time.Now()) ||
		!baselineRetry.RetryNotBefore.Before(time.Now().Add(31*time.Second)) {
		t.Fatalf("baseline retry marker = (%+v, %v), want durable attempt-1 "+
			"eligibility within the 30s window", baselineRetry, ok)
	}
	baselineDeadline := scheduledDeadline(coordinator, h.name)
	if baselineDeadline.IsZero() ||
		!baselineRetry.RetryNotBefore.Equal(baselineDeadline) {
		t.Fatalf("scheduled deadline = %v, want the recorded hard retry "+
			"eligibility %v", baselineDeadline, baselineRetry.RetryNotBefore)
	}
	if got := f.resolveCount(); got != 1 {
		t.Fatalf("baseline service resolutions = %d, want 1", got)
	}
	if events := f.order(); len(events) != 0 {
		t.Fatalf("baseline events = %v, want none (the failure observation "+
			"touches no container)", events)
	}
	fpBefore := h.fingerprint()

	// when several revisions arrive that do not touch the app's effective
	// configuration: each bumps the authorization generation over the SAME
	// fingerprint/identity set and re-enqueues the authorized app, exactly
	// what the coordinator delivers after materializing such a revision
	for generation := int64(2); generation <= 4; generation++ {
		h.r.SetDeploymentAuthorization(generation,
			map[string]string{h.name: fp},
			map[string]string{h.name: tid}, nil)
		h.r.reconcileApp(h.name)
		waitCoordinator(t, coordinator)
	}

	// then the reconciler's generation advanced with the published revisions
	h.r.mu.Lock()
	gotGeneration := h.r.deploymentGeneration
	gotEnabled := h.r.deploymentEnabled
	h.r.mu.Unlock()
	if !gotEnabled || gotGeneration != 4 {
		t.Fatalf("deployment generation = %d (enabled %v), want the "+
			"authorized generation 4", gotGeneration, gotEnabled)
	}

	// then the retry attempt and hard window are preserved, not reset
	after, ok := md.markerState(h.name, "service.js", 0)
	if !ok {
		t.Fatal("retry marker disappeared across revisions (Docker-owned " +
			"retry state must be durable)")
	}
	if after.CandidateAttempt != baselineRetry.CandidateAttempt ||
		after.CandidateContainerID != baselineRetry.CandidateContainerID ||
		!after.RetryNotBefore.Equal(baselineRetry.RetryNotBefore) {
		t.Fatalf("retry marker = %+v, want the preserved baseline %+v "+
			"(attempt, candidate, and window must not reset on an unrelated "+
			"revision)", after, baselineRetry)
	}
	if got := scheduledDeadline(coordinator, h.name); !got.Equal(baselineDeadline) {
		t.Fatalf("scheduled deadline = %v, want the unchanged hard window %v",
			got, baselineDeadline)
	}

	// then no duplicate candidate was created and no pass re-ran: only the
	// baseline observation ever resolved, and no container was started,
	// stopped, or removed by any of the revisions
	if got := f.resolveCount(); got != 1 {
		t.Fatalf("service resolutions after the revisions = %d, want 1 "+
			"(an unrelated revision must not re-run service work)", got)
	}
	if got := f.countForApp(h.name); got != 1 {
		t.Fatalf("containers after the revisions = %d, want exactly the "+
			"original candidate", got)
	}
	if events := f.order(); len(events) != 0 {
		t.Fatalf("container events after the revisions = %v, want none "+
			"(no duplicate candidate may start)", events)
	}

	// then every revision published an OBSERVATION of the unchanged
	// configuration — never desired state, which would supersede the pending
	// request and reset its retry eligibility — and no terminal completion,
	// rebuild, or fingerprint movement happened
	if kinds := rec.kinds(); len(kinds) != 4 {
		t.Fatalf("publications = %v, want baseline plus one observation per "+
			"revision", rec.kinds())
	}
	for i, kind := range rec.kinds() {
		if kind != publicationObservation {
			t.Fatalf("publication %d = %q, want an observation (an unrelated "+
				"revision must not supersede the pending request)",
				i, kind)
		}
	}
	for _, call := range rec.all() {
		if errs := call.completeCalls(); len(errs) != 0 {
			t.Fatalf("completions = %v, want none while the retry is pending",
				errs)
		}
	}
	if got := h.builder.prepares(); got != 0 {
		t.Fatalf("prepare calls = %d, want 0 (no rebuild)", got)
	}
	if got := h.fingerprint(); got != fpBefore {
		t.Fatalf("fingerprint = %q, want the unchanged %q", got, fpBefore)
	}
}
