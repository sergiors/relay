//go:build !integration && !e2e

package reconciler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"

	"relay/internal/app"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// fairnessDocker layers a per-app external-pending contract over the marker
// store fake: StartService reports ErrServicePending on EVERY call for an app
// in pendingApps — its pass ends pending without ever touching a container —
// while every other app delegates to the real convergence machinery. Each
// pending start is counted per app so a test can prove which apps actually got
// worker opportunity.
type fairnessDocker struct {
	*markerStoreDocker
	mu          sync.Mutex
	pendingApps map[string]bool
	startsByApp map[string]int
}

func (d *fairnessDocker) StartService(
	ctx context.Context, spec runtime.ServiceSpec, replica int,
) (string, error) {
	d.mu.Lock()
	if d.pendingApps[spec.App] {
		d.startsByApp[spec.App]++
		d.mu.Unlock()
		return "", ErrServicePending
	}
	d.mu.Unlock()
	return d.markerStoreDocker.StartService(ctx, spec, replica)
}

func (d *fairnessDocker) startCount(app string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.startsByApp[app]
}

// TestServiceCoordinatorFairnessUnderPersistentFailures pins coordinator
// fairness while more apps are stuck than the two fixed workers (scenario:
// coordinator fairness under persistent failures).
//
// Given four permanently pending apps — more than the two coordinator workers
// — plus one app in a hard health-retry window (its failed candidate recorded
// durable eligibility, so no pass may run for it), when every app's request is
// enqueued, then each stuck app still gets a pass and every pending request
// releases its worker (Wait returns). When a healthy app is then deployed while
// repeated Notify hammers the whole failing set, the healthy app converges
// within a bounded time — the stuck requests never starve it — the hard retry
// window is respected throughout (no pass, no completion, no container work
// for the failed app, and its recorded attempt/window stay byte-identical),
// and pending requests still hold no worker when the dust settles.
//
// All barriers are observable state (Wait, completion channels, counters)
// under bounded deadlines; there are no fixed sleeps.
func TestServiceCoordinatorFairnessUnderPersistentFailures(t *testing.T) {
	f := newFakeDocker()
	md := newMarkerStoreDocker(f)
	stuck := []string{"stuck-0", "stuck-1", "stuck-2", "stuck-3"}
	pending := make(map[string]bool, len(stuck))
	for _, name := range stuck {
		pending[name] = true
	}
	docker := &fairnessDocker{
		markerStoreDocker: md,
		pendingApps:       pending,
		startsByApp:       map[string]int{},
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

	plainTmpl := serviceTemplate("", app.Service{
		Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1,
	})
	// A 30s probe interval keeps the failed app's hard retry window far beyond
	// the test's lifetime, so no scheduled wake can ever fire mid-assertion.
	hc := testServiceHealthcheck(30 * time.Second)
	retryTmpl := serviceTemplate("", app.Service{
		Name: "retry.js", Entrypoint: "retry.js", Port: 80, Replicas: 1,
		Healthcheck: hc,
	})
	seedConvergedHealthService(f, "cand-retry", "retry-stuck", "retry.js",
		"img-retry", 80, 0, hc, container.Unhealthy, 1)

	// given more permanently pending apps than the two workers, plus one app
	// whose failed candidate holds a hard retry window
	for _, name := range stuck {
		coordinator.Enqueue(name, plainTmpl, "img-"+name, nil)
	}
	var retryCompletes atomic.Int32
	coordinator.EnqueueWithStatus("retry-stuck", retryTmpl, "img-retry", nil,
		nil, func(error) { retryCompletes.Add(1) })

	// then every stuck app got worker opportunity and all pending requests
	// released their workers: the barrier below returns only when no app
	// holds active backend work
	waitCoordinator(t, coordinator)
	for _, name := range stuck {
		if got := docker.startCount(name); got < 1 {
			t.Fatalf("%s StartService calls = %d, want >= 1 (a pending app "+
				"beyond the worker count must still get a pass)", name, got)
		}
	}
	deadline := scheduledDeadline(coordinator, "retry-stuck")
	now := time.Now()
	if deadline.IsZero() || !deadline.After(now) ||
		deadline.After(now.Add(31*time.Second)) {
		t.Fatalf("scheduled deadline = %v, want the recorded hard retry "+
			"eligibility within the 30s window", deadline)
	}
	marker, ok := md.markerState("retry-stuck", "retry.js", 0)
	if !ok || marker.CandidateAttempt != 1 ||
		marker.CandidateContainerID != "cand-retry" ||
		!marker.RetryNotBefore.Equal(deadline) {
		t.Fatalf("retry marker = (%+v, %v), want attempt 1 on %q with the "+
			"window matching the wake", marker, ok, "cand-retry")
	}
	if events := f.order(); len(events) != 0 {
		t.Fatalf("events before the healthy deploy = %v, want none (stuck "+
			"passes pend before any container work)", events)
	}

	// when a healthy app converges while repeated Notify hammers every
	// failing request
	healthyDone := make(chan error, 1)
	coordinator.EnqueueWithStatus("healthy", plainTmpl, "img-healthy", nil,
		nil, func(err error) { healthyDone <- err })
	for round := 0; round < 5; round++ {
		for _, name := range stuck {
			coordinator.Notify(name)
		}
		coordinator.Notify("retry-stuck")
	}

	// then the healthy app gets worker opportunity within bounded time: the
	// stuck and retry-bound requests never starve it
	select {
	case err := <-healthyDone:
		if err != nil {
			t.Fatalf("healthy completion err = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the healthy app never got a worker: persistent failures " +
			"starved it")
	}
	waitCoordinator(t, coordinator)
	if got := f.countForApp("healthy"); got != 1 {
		t.Fatalf("healthy containers = %d, want exactly 1", got)
	}

	// then the repeated Notify rounds re-evaluated the stuck pending requests
	// (each got at least one more pass) without ever concluding them into
	// container work
	for _, name := range stuck {
		if got := docker.startCount(name); got < 2 {
			t.Fatalf("%s StartService calls after the Notify rounds = %d, "+
				"want >= 2 (repeated Notify must re-evaluate pending "+
				"requests)", name, got)
		}
	}

	// then the hard retry window held throughout: no completion, no second
	// recorded attempt, no moved window, and the only container any pass ever
	// STARTED is the healthy app's — the failed candidate was never
	// duplicated and never replaced before its eligibility
	if got := retryCompletes.Load(); got != 0 {
		t.Fatalf("retry-stuck completions = %d, want 0 (the hard window "+
			"was bypassed)", got)
	}
	after, ok := md.markerState("retry-stuck", "retry.js", 0)
	if !ok || after.CandidateAttempt != marker.CandidateAttempt ||
		!after.RetryNotBefore.Equal(marker.RetryNotBefore) {
		t.Fatalf("retry marker after the Notify rounds = (%+v, %v), want the "+
			"preserved attempt/window %+v", after, ok, marker)
	}
	if got := countEventPrefix(f.order(), "start:"); got != 1 {
		t.Fatalf("start events = %d, want exactly 1 (the healthy app's)",
			got)
	}
	if got := countEventPrefix(f.order(), "stop:"); got != 0 {
		t.Fatalf("stop events = %d, want 0 (the failed candidate must never "+
			"be stopped or replaced before its eligibility)", got)
	}
	if got := f.countForApp("retry-stuck"); got != 1 {
		t.Fatalf("retry-stuck containers = %d, want exactly the seeded "+
			"candidate (no duplicate candidate)", got)
	}
	for _, name := range stuck {
		if got := f.countForApp(name); got != 0 {
			t.Fatalf("%s containers = %d, want 0 (an externally pending "+
				"pass never creates a candidate)", name, got)
		}
	}

	// and pending requests still hold no worker after all the churn
	waitCoordinator(t, coordinator)
}
