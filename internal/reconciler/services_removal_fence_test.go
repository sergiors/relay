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

// fenceRemovalDocker adds two one-shot gates to the shared marker-store fake:
// the node-scoped removal's (non-destructive) container LISTING and its
// destructive STOP can each park the FIRST call after arming while the test
// moves the operation fence — exactly the two windows it protects. Later calls,
// and every call after release, pass straight through, and a parked call
// observes its own context cancellation, so shutdown stays bounded.
type fenceRemovalDocker struct {
	*markerStoreDocker
	mu          sync.Mutex
	listGate    chan struct{}
	listEntered chan struct{}
	listOnce    sync.Once
	stopGate    chan struct{}
	stopEntered chan struct{}
	stopOnce    sync.Once
}

func newFenceRemovalDocker() *fenceRemovalDocker {
	return &fenceRemovalDocker{
		markerStoreDocker: newMarkerStoreDocker(newFakeDocker()),
	}
}

// armListGate (re)arms the one-shot listing gate and returns
// (entered, release).
func (d *fenceRemovalDocker) armListGate() (chan struct{}, chan struct{}) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.listEntered = make(chan struct{})
	d.listGate = make(chan struct{})
	d.listOnce = sync.Once{}
	return d.listEntered, d.listGate
}

// armStopGate (re)arms the one-shot destructive-stop gate and returns
// (entered, release).
func (d *fenceRemovalDocker) armStopGate() (chan struct{}, chan struct{}) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stopEntered = make(chan struct{})
	d.stopGate = make(chan struct{})
	d.stopOnce = sync.Once{}
	return d.stopEntered, d.stopGate
}

// releaseGates opens every armed gate (idempotent), for teardown safety.
func (d *fenceRemovalDocker) releaseGates() {
	d.mu.Lock()
	list, stop := d.listGate, d.stopGate
	d.mu.Unlock()
	for _, gate := range []chan struct{}{list, stop} {
		if gate == nil {
			continue
		}
		select {
		case <-gate:
		default:
			close(gate)
		}
	}
}

func (d *fenceRemovalDocker) gateWait(
	ctx context.Context, gate chan struct{}, entered chan struct{},
	once *sync.Once,
) error {
	if gate == nil {
		return nil
	}
	first := false
	once.Do(func() {
		first = true
		if entered != nil {
			close(entered)
		}
		select {
		case <-gate:
		case <-ctx.Done():
		}
	})
	if first && ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func (d *fenceRemovalDocker) ServiceContainerList(
	ctx context.Context,
) ([]runtime.ServiceContainer, error) {
	d.mu.Lock()
	gate, entered := d.listGate, d.listEntered
	d.mu.Unlock()
	if err := d.gateWait(ctx, gate, entered, &d.listOnce); err != nil {
		return nil, err
	}
	return d.markerStoreDocker.ServiceContainerList(ctx)
}

func (d *fenceRemovalDocker) StopServiceContainers(
	ctx context.Context, containers []runtime.ServiceContainer,
) error {
	d.mu.Lock()
	gate, entered := d.stopGate, d.stopEntered
	d.mu.Unlock()
	if err := d.gateWait(ctx, gate, entered, &d.stopOnce); err != nil {
		return err
	}
	return d.markerStoreDocker.StopServiceContainers(ctx, containers)
}

// stopRequests returns a snapshot of every stop id ever REQUESTED (even ones
// a failure skipped), the strongest "no destructive call was issued" probe.
func (d *fenceRemovalDocker) stopRequests() []string {
	d.fakeDocker.mu.Lock()
	defer d.fakeDocker.mu.Unlock()
	return append([]string(nil), d.fakeDocker.stopRequests...)
}

// container returns a copy of the fake's container record for id.
func (d *fenceRemovalDocker) container(
	id string,
) (runtime.ServiceContainer, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ctr, ok := d.fakeDocker.ctrs[id]
	if !ok {
		return runtime.ServiceContainer{}, false
	}
	listed := runtime.ServiceContainer{
		ID:    ctr.id,
		App:   ctr.appName,
		State: ctr.state,
	}
	return listed, true
}

// fenceTmpl is the shared no-probe service template for the removal-fence
// tests: a converged no-probe replica commits its durable marker on the
// seeding pass, which is the exact state the fence must preserve or destroy.
func fenceTmpl() *app.Template {
	return serviceTemplate("nodejs24.x", app.Service{
		Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1,
	})
}

// newFenceCoordinator wires a started coordinator over a NODE-SCOPED
// reconciler on the gated fake (the post-listing fence exists only on the
// node-scoped removal path), with a bounded teardown.
func newFenceCoordinator(
	t *testing.T, docker *fenceRemovalDocker,
) (*ServiceCoordinator, *ServiceReconciler) {
	t.Helper()
	services := NewServiceReconciler(docker, nil, testutil.DiscardLogger(),
		testReconcileTimeout, WithNodeID(defaultFakeNodeID))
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
		docker.releaseGates()
	})
	return coordinator, services
}

// seedFenceApp converges app fn once through the node-scoped production pass
// (real marker write, real node-identity stamping) and returns the committed
// container's id.
func seedFenceApp(
	t *testing.T, services *ServiceReconciler, docker *fenceRemovalDocker,
	fn, image string,
) string {
	t.Helper()
	result := services.ApplyResult(
		context.Background(), fn, fenceTmpl(), image, nil, nil)
	if result.Err != nil || result.Pending() {
		t.Fatalf("seed result = %+v, want a terminal committed pass", result)
	}
	var committed string
	docker.fakeDocker.mu.Lock()
	for id, ctr := range docker.fakeDocker.ctrs {
		if ctr.appName == fn {
			committed = id
		}
	}
	docker.fakeDocker.mu.Unlock()
	if committed == "" {
		t.Fatalf("no container seeded for %s", fn)
	}
	return committed
}

// fenceMarkers returns the convergence markers currently stored for app fn.
func fenceMarkers(
	t *testing.T, docker *fenceRemovalDocker, fn string,
) []runtime.ServiceConvergenceState {
	t.Helper()
	states, err := docker.ListServiceConvergenceStates(context.Background())
	if err != nil {
		t.Fatalf("ListServiceConvergenceStates: %v", err)
	}
	var out []runtime.ServiceConvergenceState
	for _, state := range states {
		if state.App == fn {
			out = append(out, state)
		}
	}
	return out
}

// enqueueReadd publishes the re-added desired state through the coordinator's
// status-aware funnel and returns the completion channel.
func enqueueReadd(
	c *ServiceCoordinator, fn string,
) <-chan error {
	done := make(chan error, 1)
	c.EnqueueWithStatus(fn, fenceTmpl(), "img-a", nil, nil, func(err error) {
		select {
		case done <- err:
		default:
		}
	})
	return done
}

// awaitReadd waits for the re-add's convergence callback.
func awaitReadd(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("re-add convergence err = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the re-add's desired state never converged")
	}
}

// B.1 — an EXECUTING removal superseded by a re-add BEFORE its first
// destructive operation: the node-scoped post-listing fence rejects the stop,
// NO stop/removal request is ever issued, containers AND convergence markers
// are preserved together, the removal settles exactly once, and the newer
// desired request converges the surviving replica.
func TestExecutingRemovalSupersededBeforeStopPreservesContainersAndMarkers(t *testing.T) {
	docker := newFenceRemovalDocker()
	coordinator, services := newFenceCoordinator(t, docker)

	// given a committed replica + marker for the app
	committedID := seedFenceApp(t, services, docker, "fn", "img-a")
	markersBefore := fenceMarkers(t, docker, "fn")
	if len(markersBefore) != 1 ||
		markersBefore[0].CommittedContainerID != committedID {
		t.Fatalf("seeded markers = %+v, want the committed %q", markersBefore,
			committedID)
	}

	// when the removal executes and parks in the (non-destructive) listing,
	// a re-add supersedes it, and only then is the listing released
	listEntered, listRelease := docker.armListGate()
	var settle atomic.Int32
	coordinator.EnqueueRemoveWithSettlement("fn", func() { settle.Add(1) })
	select {
	case <-listEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("the removal never reached its container listing")
	}
	readdDone := enqueueReadd(coordinator, "fn")
	close(listRelease)

	// then the removal concludes WITHOUT any destructive operation, settled
	// exactly once, and the re-add converges the surviving replica
	waitForSettle(t, &settle, 1, "removal settlement after the fenced stop")
	awaitReadd(t, readdDone)
	if got := docker.stopRequests(); len(got) != 0 {
		t.Fatalf("destructive stop requests = %v, want NONE (the fence must "+
			"reject before the stop is issued)", got)
	}
	if got := countEventPrefix(docker.order(), "remove:"); got != 0 {
		t.Fatalf("removal events = %d, want 0", got)
	}
	ctr, ok := docker.container(committedID)
	if !ok || ctr.State != container.StateRunning {
		t.Fatalf("committed container %q = (%+v, %v), want still running",
			committedID, ctr, ok)
	}
	after := fenceMarkers(t, docker, "fn")
	if len(after) != 1 || after[0].CommittedContainerID != committedID {
		t.Fatalf("markers after the superseded removal = %+v, want the "+
			"preserved committed marker %q", after, committedID)
	}
	if got := settle.Load(); got != 1 {
		t.Fatalf("settlements = %d, want exactly 1", got)
	}
	waitCoordinator(t, coordinator)
}

// B.2 — a supersession observed AFTER the destructive stop was issued: the
// issued stop is allowed to settle (an issued Docker call cannot be
// cancelled), containers and markers are removed TOGETHER by that removal
// while the superseding re-add waits its turn, and the re-add then rebuilds a
// fresh committed replica from nothing.
func TestRemovalSupersededAfterIssuedStopSettlesThenReAddRebuilds(t *testing.T) {
	docker := newFenceRemovalDocker()
	coordinator, services := newFenceCoordinator(t, docker)

	committedID := seedFenceApp(t, services, docker, "fn", "img-a")

	// when the removal's destructive stop is issued and parked, and a re-add
	// supersedes the removal while that stop is in flight
	stopEntered, stopRelease := docker.armStopGate()
	var settle atomic.Int32
	coordinator.EnqueueRemoveWithSettlement("fn", func() { settle.Add(1) })
	select {
	case <-stopEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("the destructive stop never became issued")
	}
	readdDone := enqueueReadd(coordinator, "fn")
	// Arm the listing gate BEFORE releasing the stop so the superseding
	// re-add's first pass parks pre-work: the removal's terminal state
	// (containers AND markers gone) is observable without racing it.
	listEntered, listRelease := docker.armListGate()
	close(stopRelease)

	// then the issued stop settles: containers and markers are removed
	// TOGETHER by that removal, which settles exactly once even though it was
	// superseded mid-flight
	waitForSettle(t, &settle, 1, "settlement after the issued stop settled")
	select {
	case <-listEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("the re-add's pass never reached its container listing")
	}
	if stops := docker.order(); countEventPrefix(stops, "stop:") != 1 ||
		stops[len(stops)-1] != "stop:"+committedID {
		t.Fatalf("stop events = %v, want exactly the issued stop of %q",
			stops, committedID)
	}
	if _, ok := docker.container(committedID); ok {
		t.Fatalf("container %q survived the settled stop", committedID)
	}
	if markers := fenceMarkers(t, docker, "fn"); len(markers) != 0 {
		t.Fatalf("markers after the settled removal = %+v, want none "+
			"(markers and containers removed together)", markers)
	}
	if got := settle.Load(); got != 1 {
		t.Fatalf("settlements = %d, want exactly 1", got)
	}

	// and the re-add rebuilds: released from its listing, its pass starts a
	// NEW committed replica and writes a fresh marker
	close(listRelease)
	awaitReadd(t, readdDone)
	var fresh string
	docker.fakeDocker.mu.Lock()
	for id, ctr := range docker.fakeDocker.ctrs {
		if ctr.appName == "fn" {
			fresh = id
		}
	}
	docker.fakeDocker.mu.Unlock()
	if fresh == "" || fresh == committedID {
		t.Fatalf("rebuilt container = %q, want a FRESH container (not a "+
			"reused %q)", fresh, committedID)
	}
	markers := fenceMarkers(t, docker, "fn")
	if len(markers) != 1 || markers[0].CommittedContainerID != fresh {
		t.Fatalf("markers after rebuild = %+v, want the fresh committed %q",
			markers, fresh)
	}
	waitCoordinator(t, coordinator)
}

// B.4 — removal → re-add → removal again: the LATEST intent wins each time.
// The first (superseded) removal preserves everything and settles once; the
// re-add converges the surviving replica; the second removal executes fully
// and settles once, leaving no containers and no markers.
func TestRemovalReAddRemovalLatestWinsEachTime(t *testing.T) {
	docker := newFenceRemovalDocker()
	coordinator, services := newFenceCoordinator(t, docker)

	committedID := seedFenceApp(t, services, docker, "fn", "img-a")

	// removal 1 executes, parked pre-stop; the re-add supersedes it
	listEntered, listRelease := docker.armListGate()
	var settleFirst atomic.Int32
	coordinator.EnqueueRemoveWithSettlement("fn", func() { settleFirst.Add(1) })
	select {
	case <-listEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("the first removal never reached its container listing")
	}
	readdDone := enqueueReadd(coordinator, "fn")
	close(listRelease)

	// then the first removal concludes superseded: nothing destroyed, settled
	// exactly once, and the re-add converges the surviving replica
	waitForSettle(t, &settleFirst, 1, "first removal settlement")
	awaitReadd(t, readdDone)
	if got := countEventPrefix(docker.order(), "stop:"); got != 0 {
		t.Fatalf("stop events after the superseded removal = %d, want 0", got)
	}
	if _, ok := docker.container(committedID); !ok {
		t.Fatalf("container %q lost to the superseded removal", committedID)
	}
	if markers := fenceMarkers(t, docker, "fn"); len(markers) != 1 ||
		markers[0].CommittedContainerID != committedID {
		t.Fatalf("markers after the superseded removal = %+v, want the "+
			"preserved committed marker", markers)
	}
	waitCoordinator(t, coordinator)

	// when the removal arrives AGAIN (latest intent), it executes fully —
	// the one-shot listing gate is consumed, so nothing parks this time
	var settleSecond atomic.Int32
	coordinator.EnqueueRemoveWithSettlement("fn", func() { settleSecond.Add(1) })
	waitForSettle(t, &settleSecond, 1, "second removal settlement")

	// then the latest removal wins: no containers, no markers, one stop
	if got := docker.fakeDocker.countForApp("fn"); got != 0 {
		t.Fatalf("containers after the second removal = %d, want 0", got)
	}
	stops := docker.order()
	if countEventPrefix(stops, "stop:") != 1 {
		t.Fatalf("stop events = %v, want exactly the second removal's stop of "+
			"%q", stops, committedID)
	}
	if markers := fenceMarkers(t, docker, "fn"); len(markers) != 0 {
		t.Fatalf("markers after the second removal = %+v, want none", markers)
	}
	if settleFirst.Load() != 1 || settleSecond.Load() != 1 {
		t.Fatalf("settlements = (first %d, second %d), want exactly 1 each",
			settleFirst.Load(), settleSecond.Load())
	}
}

// B.5 — shutdown during an executing removal keeps its bounded contract: the
// parked listing observes the lifecycle cancellation and returns, NO
// destructive stop is ever issued, the removal still settles exactly once,
// Join drains within its bound, and the replica is left untouched (startup
// reconciliation owns it after a restart).
func TestShutdownDuringRemovalIsBoundedAndSettlesOnce(t *testing.T) {
	docker := newFenceRemovalDocker()
	services := NewServiceReconciler(docker, nil, testutil.DiscardLogger(),
		testReconcileTimeout, WithNodeID(defaultFakeNodeID))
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
		docker.releaseGates()
	})

	committedID := seedFenceApp(t, services, docker, "fn", "img-a")

	listEntered, _ := docker.armListGate()
	var settle atomic.Int32
	coordinator.EnqueueRemoveWithSettlement("fn", func() { settle.Add(1) })
	select {
	case <-listEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("the removal never reached its container listing")
	}

	// when the lifecycle is cancelled while the removal is parked in the
	// listing — the gate never releases, so only the cancellation can unblock
	// it, which is exactly the bounded-shutdown contract
	cancel()

	// then the removal settles exactly once, the coordinator joins within its
	// bound, and nothing destructive ever ran
	waitForSettle(t, &settle, 1, "settlement during shutdown")
	joinCtx, joinCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer joinCancel()
	if err := coordinator.Join(joinCtx); err != nil {
		t.Fatalf("join after shutdown during removal: %v", err)
	}
	if got := docker.stopRequests(); len(got) != 0 {
		t.Fatalf("destructive stop requests = %v, want NONE during shutdown",
			got)
	}
	ctr, ok := docker.container(committedID)
	if !ok || ctr.State != container.StateRunning {
		t.Fatalf("container %q = (%+v, %v), want untouched for post-restart "+
			"adoption", committedID, ctr, ok)
	}
	if got := settle.Load(); got != 1 {
		t.Fatalf("settlements = %d, want exactly 1", got)
	}
}

// waitForSettle blocks until the settlement hook has fired exactly want times
// within the bound.
func waitForSettle(t *testing.T, settle *atomic.Int32, want int32, what string) {
	t.Helper()
	testutil.WaitFor(t, 2*time.Second, what, func() bool {
		return settle.Load() == want
	})
}
