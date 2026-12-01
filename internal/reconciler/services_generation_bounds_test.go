//go:build !integration && !e2e

package reconciler

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"

	"relay/internal/app"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// generationFixture seeds slot 0 with exactly one committed healthy generation
// (a real pass over the "/health" probe commits it durably), then makes every
// replacement started afterwards never report healthy. It returns the fake, the
// committed fallback's id, a fresh-worker factory (each pass reloads the shared
// durable markers, so no process-local state bridges passes), and a template
// builder whose probe path selects the desired generation identity.
func generationFixture(
	t *testing.T, candidateHealth container.HealthStatus,
) (
	*fakeDocker,
	string,
	func() *ServiceReconciler,
	func(path string) *app.Template,
	*probeDocker,
) {
	t.Helper()
	f := newFakeDocker()
	pd := newProbeDocker(f)
	templateFor := func(path string) *app.Template {
		hc := testServiceHealthcheck(30 * time.Second)
		hc.Path = path
		return serviceTemplate("nodejs24.x", app.Service{
			Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1,
			Healthcheck: hc,
		})
	}
	newWorker := func() *ServiceReconciler {
		return NewServiceReconciler(pd, nil, testutil.DiscardLogger(),
			testReconcileTimeout)
	}

	// given a committed healthy generation serving the slot
	seed := healthApply(t, newWorker(), "fn", templateFor("/health"), "img-1")
	if seed.Pending() {
		t.Fatalf("seed result = %+v, want a terminal committed pass", seed)
	}
	fallback := newestServiceContainer(f, "fn", "service.js")
	if fallback == nil {
		t.Fatal("the seeding pass started no fallback container")
	}
	if state, ok := pd.markerState("fn", "service.js", 0); !ok ||
		state.CommittedContainerID != fallback.id {
		t.Fatalf("committed marker = (%+v, %v), want the fallback %q",
			state, ok, fallback.id)
	}
	if got := f.countForApp("fn"); got != 1 {
		t.Fatalf("seeded containers = %d, want exactly 1 committed fallback", got)
	}

	// every replacement started from here on stays unhealthy/starting under
	// its probe, so no generation can converge past the post-start observation
	f.startGate = func(id string, _ runtime.ServiceSpec, _ int) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if ctr, ok := f.ctrs[id]; ok {
			ctr.health = candidateHealth
		}
	}
	return f, fallback.id, newWorker, templateFor, pd
}

// newestServiceContainer returns a copy of the most recently started container
// for fn/entrypoint — start instant first, container ID as the deterministic
// tiebreak, never map iteration order.
func newestServiceContainer(f *fakeDocker, fn, entry string) *fakeContainer {
	f.mu.Lock()
	defer f.mu.Unlock()
	var newest *fakeContainer
	for _, ctr := range f.ctrs {
		if ctr.appName != fn || ctr.entrypoint != entry {
			continue
		}
		if newest == nil ||
			ctr.startedAt.After(newest.startedAt) ||
			(ctr.startedAt.Equal(newest.startedAt) && ctr.id > newest.id) {
			newest = ctr
		}
	}
	if newest == nil {
		return nil
	}
	copied := *newest
	return &copied
}

// assertSlotBounded asserts the slot's hard bound after a pass: exactly the
// committed fallback and the newest candidate remain for the app, the newest
// candidate carries the currently desired probe identity, and no uncommitted
// candidate of a superseded generation survived the pass.
func assertSlotBounded(
	t *testing.T, f *fakeDocker, fallbackID string, tmpl *app.Template, stage string,
) {
	t.Helper()
	current := newestServiceContainer(f, "fn", "service.js")
	if current == nil {
		t.Fatalf("%s: no service container exists", stage)
	}
	if ctr, ok := f.containerByID(current.id); !ok ||
		ctr.state != container.StateRunning {
		t.Fatalf("%s: current candidate %q = (%+v, %v), want still running",
			stage, current.id, ctr, ok)
	}
	wantIdentity := runtime.ServiceHealthcheckLabel(tmpl.Services[0].Healthcheck)
	if current.healthcheck != wantIdentity {
		t.Fatalf("%s: current candidate %q carries probe identity %q, want %q",
			stage, current.id, current.healthcheck, wantIdentity)
	}

	f.mu.Lock()
	var superseded []string
	containers := 0
	for _, ctr := range f.ctrs {
		if ctr.appName != "fn" {
			continue
		}
		containers++
		if ctr.id == fallbackID || ctr.id == current.id {
			continue
		}
		superseded = append(superseded, fmt.Sprintf(
			"%s (probe=%q health=%s)", ctr.id, ctr.healthcheck, ctr.health))
	}
	stops := append([]string(nil), f.stops...)
	f.mu.Unlock()
	sort.Strings(superseded)

	if len(superseded) > 0 {
		t.Fatalf("%s: uncommitted candidates of superseded generations survived: "+
			"%v; containers=%d want=%d (fallback=%q, current=%q); "+
			"stop events so far=%v",
			stage, superseded, containers, 2, fallbackID, current.id, stops)
	}
	if containers != 2 {
		t.Fatalf("%s: containers = %d, want exactly 2 "+
			"(committed fallback %q + current candidate %q)",
			stage, containers, fallbackID, current.id)
	}
	if _, ok := f.containerByID(fallbackID); !ok {
		t.Fatalf("%s: the committed fallback %q was stopped", stage, fallbackID)
	}
}

// Repeatedly superseding the desired probe identity must not accumulate one
// uncommitted candidate per superseded generation. Each generation's candidate
// stays pending — first under its post-start observation, then on a repeat
// pass through the starting/retry-eligibility early-return paths — and those
// pending paths must still prune the previous generation's uncommitted
// candidate once a newer candidate exists. The committed fallback keeps
// serving throughout; only the slot's stale cleanup is in question. Same-
// generation duplicate cleanup alone leaves every superseded generation's
// candidate behind, so the slot would grow by one container per supersession.
func TestReconcileSupersededGenerationCandidatesStayBounded(t *testing.T) {
	desiredProbes := []string{"/ready", "/ready-2", "/ready-3"}

	runScenario := func(t *testing.T, candidateHealth container.HealthStatus) {
		t.Helper()
		f, fallbackID, newWorker, templateFor, _ :=
			generationFixture(t, candidateHealth)

		// when successive distinct desired probe identities are submitted while
		// each current candidate never reports healthy — twice per identity, so
		// the current candidate's pending branch also runs while earlier
		// generations' candidates already occupy the slot
		for _, path := range desiredProbes {
			tmpl := templateFor(path)
			for round := 1; round <= 2; round++ {
				// then the pass stays pending on the current candidate ...
				result := healthApply(t, newWorker(), "fn", tmpl, "img-1")
				if !result.Pending() {
					t.Fatalf("probe %q round %d: result = %+v, want pending while "+
						"the candidate never reports healthy", path, round, result)
				}
				// ... and the slot keeps only the committed fallback plus the
				// newest candidate
				assertSlotBounded(t, f, fallbackID, tmpl,
					fmt.Sprintf("probe %q round %d", path, round))
			}
		}
	}

	t.Run("while every new candidate is still starting", func(t *testing.T) {
		runScenario(t, container.Starting)
	})

	t.Run("while every new candidate waits out retry eligibility",
		func(t *testing.T) {
			runScenario(t, container.Unhealthy)
		})
}

// stopGateDocker parks StopServiceContainers while a test-side gate is armed,
// mirroring the existing startGate seam on the cleanup/retire path: the FIRST
// stop call after armStopGate signals entered and waits for release (later
// calls, and every call after release, pass straight through).
type stopGateDocker struct {
	*probeDocker
	mu      sync.Mutex
	gate    chan struct{}
	entered chan struct{}
	once    sync.Once
}

func newStopGateDocker(t *testing.T) *stopGateDocker {
	t.Helper()
	return &stopGateDocker{probeDocker: newProbeDocker(newFakeDocker())}
}

// armStopGate arms the one-shot cleanup-stop gate and returns its barriers.
func (d *stopGateDocker) armStopGate() (entered, release chan struct{}) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.entered = make(chan struct{})
	d.gate = make(chan struct{})
	d.once = sync.Once{}
	return d.entered, d.gate
}

func (d *stopGateDocker) gateStop(ctx context.Context) error {
	d.mu.Lock()
	gate := d.gate
	entered := d.entered
	d.mu.Unlock()
	if gate == nil {
		return nil
	}
	first := false
	d.once.Do(func() {
		first = true
		if entered != nil {
			close(entered)
		}
	})
	if !first {
		return nil
	}
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// StopServiceContainersWithResult is the variant the pass's cleanup helper
// actually issues; both exported shapes park behind the same one-shot gate so
// no call path can bypass it.
func (d *stopGateDocker) StopServiceContainersWithResult(
	ctx context.Context, containers []runtime.ServiceContainer,
) (int, error) {
	if err := d.gateStop(ctx); err != nil {
		return 0, err
	}
	return d.probeDocker.StopServiceContainersWithResult(ctx, containers)
}

func (d *stopGateDocker) StopServiceContainers(
	ctx context.Context, containers []runtime.ServiceContainer,
) error {
	if err := d.gateStop(ctx); err != nil {
		return err
	}
	return d.probeDocker.StopServiceContainers(ctx, containers)
}

// retryTemplateFor mirrors generationFixture's template builder for tests that
// construct their own fixture around the same 30s probe (a window no test run
// can outlive).
func retryTemplateFor(path string) *app.Template {
	hc := testServiceHealthcheck(30 * time.Second)
	hc.Path = path
	return serviceTemplate("nodejs24.x", app.Service{
		Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1,
		Healthcheck: hc,
	})
}

// stopSnapshot returns a copy of the fake's recorded stop ids.
func stopSnapshot(f *fakeDocker) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.stops...)
}

// startCount returns how many container starts the fake has issued so far.
func startCount(f *fakeDocker) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return countEventPrefix(f.events, "start:")
}

// A.1 — successive starting candidates across four generations over ONE
// committed healthy fallback must stay bounded to exactly {fallback,
// current} after every supersession, each superseded candidate is stopped
// exactly once (no double-stops, no leaks), and the committed fallback is
// never among the stop victims.
func TestReconcileSuccessiveStartingGenerationsStopEachSupersededOnce(t *testing.T) {
	// given a committed healthy fallback and successors that never report healthy
	f, fallbackID, newWorker, templateFor, _ :=
		generationFixture(t, container.Starting)
	paths := []string{"/gen-a", "/gen-b", "/gen-c", "/gen-d"}

	prevID := ""
	for i, path := range paths {
		// when a new desired generation supersedes the previous candidate
		tmpl := templateFor(path)
		result := healthApply(t, newWorker(), "fn", tmpl, "img-1")
		if !result.Pending() {
			t.Fatalf("generation %d result = %+v, want pending while the "+
				"candidate never reports healthy", i+1, result)
		}
		// then the slot holds exactly the fallback plus the current candidate
		assertSlotBounded(t, f, fallbackID, tmpl,
			fmt.Sprintf("starting generation %d", i+1))
		current := newestServiceContainer(f, "fn", "service.js")
		if current == nil || current.id == fallbackID {
			t.Fatalf("current candidate = %+v, want a fresh candidate distinct "+
				"from the fallback", current)
		}
		stops := stopSnapshot(f)
		// then exactly one stop per supersession has accumulated — the previous
		// generation's candidate — and the fallback never appears among them
		if len(stops) != i {
			t.Fatalf("stops after generation %d = %v, want exactly %d "+
				"(one per superseded candidate)", i+1, stops, i)
		}
		if i > 0 && stops[i-1] != prevID {
			t.Fatalf("stops = %v, want the generation-%d candidate %q as the "+
				"latest stop", stops, i, prevID)
		}
		for _, stopped := range stops {
			if stopped == fallbackID {
				t.Fatalf("stops = %v, but the committed fallback %q must never "+
					"be a superseded-cleanup victim", stops, fallbackID)
			}
		}
		prevID = current.id
	}
}

// A.2 — successive unhealthy candidates across generations with NO committed
// marker anywhere: pickServiceFallback still designates the lowest-ID running
// container as the serving fallback, every other obsolete candidate is removed
// before its replacement starts, and the slot stays bounded to
// {fallback, current} throughout.
func TestReconcileUncommittedGenerationsKeepLowestFallbackBounded(t *testing.T) {
	// given an empty slot (no committed marker) whose candidates never healthy
	f := newFakeDocker()
	pd := newProbeDocker(f)
	newWorker := func() *ServiceReconciler {
		return NewServiceReconciler(pd, nil, testutil.DiscardLogger(),
			testReconcileTimeout)
	}
	f.startGate = func(id string, _ runtime.ServiceSpec, _ int) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if ctr, ok := f.ctrs[id]; ok {
			ctr.health = container.Unhealthy
		}
	}
	paths := []string{"/un-1", "/un-2", "/un-3", "/un-4"}

	first := healthApply(t, newWorker(), "fn", retryTemplateFor(paths[0]), "img-1")
	if !first.Pending() {
		t.Fatalf("first generation result = %+v, want pending", first)
	}
	firstCandidate := newestServiceContainer(f, "fn", "service.js")
	if firstCandidate == nil {
		t.Fatal("the first generation started no candidate")
	}
	if got := f.countForApp("fn"); got != 1 {
		t.Fatalf("containers after generation 1 = %d, want exactly 1", got)
	}
	// pickServiceFallback's choice: the lowest-ID running container of the slot
	fallbackID := firstCandidate.id

	for i, path := range paths[1:] {
		// when the next desired generation supersedes the previous candidate
		tmpl := retryTemplateFor(path)
		result := healthApply(t, newWorker(), "fn", tmpl, "img-1")
		if !result.Pending() {
			t.Fatalf("generation %d result = %+v, want pending", i+2, result)
		}
		// then only the fallback and the newest candidate remain, and every
		// intermediate obsolete candidate was removed before its replacement
		f.mu.Lock()
		alive := map[string]*fakeContainer{}
		for _, ctr := range f.ctrs {
			if ctr.appName == "fn" {
				alive[ctr.id] = ctr
			}
		}
		stops := append([]string(nil), f.stops...)
		f.mu.Unlock()
		current := newestServiceContainer(f, "fn", "service.js")
		if current == nil {
			t.Fatalf("generation %d: no current candidate", i+2)
		}
		if len(alive) != 2 {
			ids := make([]string, 0, len(alive))
			for id := range alive {
				ids = append(ids, id)
			}
			t.Fatalf("generation %d containers = %v (want exactly 2: the "+
				"pickServiceFallback survivor %q and the current candidate)",
				i+2, ids, fallbackID)
		}
		if _, ok := alive[fallbackID]; !ok {
			t.Fatalf("generation %d: the fallback %q was removed; alive=%v",
				i+2, fallbackID, stops)
		}
		if _, ok := alive[current.id]; !ok || current.id == fallbackID {
			t.Fatalf("generation %d: current candidate = %q, want a fresh "+
				"candidate alongside the fallback", i+2, current.id)
		}
		wantIdentity := runtime.ServiceHealthcheckLabel(tmpl.Services[0].Healthcheck)
		if current.healthcheck != wantIdentity {
			t.Fatalf("generation %d: current candidate carries probe %q, want %q",
				i+2, current.healthcheck, wantIdentity)
		}
	}
	// then the accumulated stops are exactly the obsolete intermediate
	// candidates, each once, and never the fallback: the FIRST candidate
	// becomes the slot's serving fallback (no marker exists, so
	// pickServiceFallback preserves it), and every later generation stops its
	// immediate predecessor.
	stops := stopSnapshot(f)
	if len(stops) != len(paths)-2 {
		t.Fatalf("stops = %v, want exactly %d (the first candidate is the "+
			"fallback; each later generation stops its predecessor once)",
			stops, len(paths)-2)
	}
	seen := map[string]int{}
	for _, id := range stops {
		seen[id]++
		if id == fallbackID {
			t.Fatalf("stops = %v, but the fallback %q must never be stopped",
				stops, fallbackID)
		}
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("candidate %q stopped %d times, want exactly once", id, n)
		}
	}
}

// newestForReplica returns a copy of the most recently started container for
// the given replica slot (deterministic: start instant, then container ID).
func newestForReplica(
	f *fakeDocker, fn, entry string, replica int,
) *fakeContainer {
	f.mu.Lock()
	defer f.mu.Unlock()
	var newest *fakeContainer
	for _, ctr := range f.ctrs {
		if ctr.appName != fn || ctr.entrypoint != entry ||
			ctr.replica != replica {
			continue
		}
		if newest == nil ||
			ctr.startedAt.After(newest.startedAt) ||
			(ctr.startedAt.Equal(newest.startedAt) && ctr.id > newest.id) {
			newest = ctr
		}
	}
	if newest == nil {
		return nil
	}
	copied := *newest
	return &copied
}

// A.3 — two replica slots bounded INDEPENDENTLY: a two-replica service seeded
// with both slots committed stays at exactly {fallback, current} per slot
// across successive generations, with one stop per slot per supersession and
// neither fallback ever touched.
func TestReconcileMultiReplicaGenerationsBoundedPerSlot(t *testing.T) {
	// given both replica slots committed with a healthy fallback
	f := newFakeDocker()
	pd := newProbeDocker(f)
	templateFor := func(path string) *app.Template {
		hc := testServiceHealthcheck(30 * time.Second)
		hc.Path = path
		return serviceTemplate("nodejs24.x", app.Service{
			Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 2,
			Healthcheck: hc,
		})
	}
	newWorker := func() *ServiceReconciler {
		return NewServiceReconciler(pd, nil, testutil.DiscardLogger(),
			testReconcileTimeout)
	}
	seed := healthApply(t, newWorker(), "fn", templateFor("/mrep-health"),
		"img-1")
	if seed.Pending() {
		t.Fatalf("seed result = %+v, want both slots committed terminally", seed)
	}
	fallbacks := map[int]string{}
	for replica := 0; replica < 2; replica++ {
		ctr := newestForReplica(f, "fn", "service.js", replica)
		if ctr == nil {
			t.Fatalf("slot %d has no committed fallback after seeding", replica)
		}
		fallbacks[replica] = ctr.id
	}
	if got := f.countForApp("fn"); got != 2 {
		t.Fatalf("seeded containers = %d, want 2 (one per slot)", got)
	}
	f.startGate = func(id string, _ runtime.ServiceSpec, _ int) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if ctr, ok := f.ctrs[id]; ok {
			ctr.health = container.Starting
		}
	}

	paths := []string{"/mrep-a", "/mrep-b", "/mrep-c"}
	for i, path := range paths {
		// when a new generation supersedes both slots at once
		tmpl := templateFor(path)
		result := healthApply(t, newWorker(), "fn", tmpl, "img-1")
		if !result.Pending() {
			t.Fatalf("generation %d result = %+v, want pending", i+1, result)
		}
		// then each slot independently keeps exactly its fallback + current
		wantIdentity := runtime.ServiceHealthcheckLabel(tmpl.Services[0].Healthcheck)
		for replica := 0; replica < 2; replica++ {
			f.mu.Lock()
			slot := 0
			for _, ctr := range f.ctrs {
				if ctr.appName == "fn" && ctr.replica == replica {
					slot++
				}
			}
			f.mu.Unlock()
			if slot != 2 {
				t.Fatalf("generation %d slot %d containers = %d, want exactly "+
					"2 (fallback %q + current)", i+1, replica, slot,
					fallbacks[replica])
			}
			if _, ok := f.containerByID(fallbacks[replica]); !ok {
				t.Fatalf("generation %d: slot %d fallback was stopped",
					i+1, replica)
			}
			current := newestForReplica(f, "fn", "service.js", replica)
			if current == nil || current.id == fallbacks[replica] ||
				current.healthcheck != wantIdentity {
				t.Fatalf("generation %d slot %d current = %+v, want a fresh "+
					"candidate carrying probe %q", i+1, replica, current,
					wantIdentity)
			}
		}
		// then each supersession stops exactly the two superseded candidates
		stops := stopSnapshot(f)
		wantStops := 2 * i
		if len(stops) != wantStops {
			t.Fatalf("stops after generation %d = %v, want exactly %d "+
				"(one per slot per supersession)", i+1, stops, wantStops)
		}
		for _, stopped := range stops {
			if stopped == fallbacks[0] || stopped == fallbacks[1] {
				t.Fatalf("stops = %v, but committed slot fallbacks %v must "+
					"never be cleanup victims", stops, fallbacks)
			}
		}
	}
	if got := f.countForApp("fn"); got != 4 {
		t.Fatalf("final containers = %d, want 4 (2 slots x {fallback, current})",
			got)
	}
}

// A.5 (pass-level gate) — the supersession authority is consulted at every
// commit boundary and never cached. Two windows are pinned: a request already
// superseded when the pass begins issues NO destructive operation at all, and
// a request superseded while the pass is parked INSIDE its cleanup stop still
// abandons the pass at the next boundary — the issued stop settles, nothing of
// the abandoned generation ever COMMITS (the marker keeps naming the previous
// generation), the serving fallback survives, and the pass's own abandoned
// candidate is retired by the successor desired pass (the F-1
// superseded-candidate cleanup), never left to accumulate.
func TestPassSupersededDuringCleanupWindowCommitsNothing(t *testing.T) {
	// given a committed fallback plus one superseded previous-generation
	// candidate occupying the slot
	newFixture := func(t *testing.T) (*stopGateDocker, *fakeDocker,
		func() *ServiceReconciler) {
		t.Helper()
		d := newStopGateDocker(t)
		worker := func() *ServiceReconciler {
			return NewServiceReconciler(d, nil, testutil.DiscardLogger(),
				testReconcileTimeout)
		}
		seed := healthApply(t, worker(), "fn", retryTemplateFor("/sb-health"),
			"img-1")
		if seed.Pending() {
			t.Fatalf("seed result = %+v, want a terminal committed fallback",
				seed)
		}
		d.fakeDocker.startGate = func(id string, _ runtime.ServiceSpec, _ int) {
			d.fakeDocker.mu.Lock()
			defer d.fakeDocker.mu.Unlock()
			if ctr, ok := d.fakeDocker.ctrs[id]; ok {
				ctr.health = container.Starting
			}
		}
		old := healthApply(t, worker(), "fn", retryTemplateFor("/sb-old"),
			"img-1")
		if !old.Pending() {
			t.Fatalf("previous generation = %+v, want pending", old)
		}
		return d, d.fakeDocker, worker
	}
	fallbackAndObsolete := func(t *testing.T, f *fakeDocker) (string, string) {
		t.Helper()
		var ids []string
		f.mu.Lock()
		for id := range f.ctrs {
			ids = append(ids, id)
		}
		f.mu.Unlock()
		if len(ids) != 2 {
			t.Fatalf("containers = %v, want the fallback + obsolete candidate",
				ids)
		}
		fb := newestServiceContainer(f, "fn", "service.js")
		if fb == nil {
			t.Fatal("no containers")
		}
		// deterministic: the committed fallback is the HEALTHY seeded one
		for _, id := range ids {
			f.mu.Lock()
			ctr := f.ctrs[id]
			f.mu.Unlock()
			if ctr.health == container.Healthy {
				return id, otherOf(ids, id)
			}
		}
		t.Fatal("no healthy fallback")
		return "", ""
	}

	t.Run("superseded before the pass issues nothing", func(t *testing.T) {
		d, f, worker := newFixture(t)
		fallbackID, obsoleteID := fallbackAndObsolete(t, f)
		entered, _ := d.armStopGate()
		startsBefore := startCount(f)

		// when the request is already superseded when the pass begins
		ctx := withReconcileAuthority(context.Background(), func() bool {
			return false
		})
		result := worker().ApplyResult(ctx, "fn", retryTemplateFor("/sb-new"),
			"img-1", nil, nil)

		// then the pass abandons without ANY destructive operation or start:
		// the cleanup gate was never entered, both containers survive, and the
		// marker still names the committed fallback
		if !result.Superseded {
			t.Fatalf("result = %+v, want Superseded", result)
		}
		select {
		case <-entered:
			t.Fatal("a cleanup stop was issued for an already-superseded pass")
		default:
		}
		if got := startCount(f); got != startsBefore {
			t.Fatalf("starts = %d, want %d (an already-superseded pass starts "+
				"nothing)", got, startsBefore)
		}
		if _, ok := f.containerByID(fallbackID); !ok {
			t.Fatalf("fallback %q lost", fallbackID)
		}
		if _, ok := f.containerByID(obsoleteID); !ok {
			t.Fatalf("obsolete candidate %q was destroyed by an "+
				"already-superseded pass", obsoleteID)
		}
		marker, ok := pdMarkerState(t, d, "fn", "service.js", 0)
		if !ok || marker.CommittedContainerID != fallbackID {
			t.Fatalf("marker = (%+v, %v), want the unchanged committed "+
				"fallback %q", marker, ok, fallbackID)
		}
	})

	t.Run("superseded during the cleanup stop commits nothing", func(t *testing.T) {
		d, f, worker := newFixture(t)
		fallbackID, obsoleteID := fallbackAndObsolete(t, f)
		startsBefore := startCount(f)

		// when the next generation's pass is superseded while parked INSIDE
		// its retire-before-start cleanup stop
		entered, release := d.armStopGate()
		supersededFlag := false
		ctx := withReconcileAuthority(context.Background(), func() bool {
			return !supersededFlag
		})
		resultCh := make(chan ServicePassResult, 1)
		go func() {
			resultCh <- worker().ApplyResult(ctx, "fn",
				retryTemplateFor("/sb-new"), "img-1", nil, nil)
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("the cleanup stop never became issued")
		}
		supersededFlag = true
		close(release)
		var result ServicePassResult
		select {
		case result = <-resultCh:
		case <-time.After(2 * time.Second):
			t.Fatal("the superseded pass never returned")
		}

		// then the pass abandons as superseded: the issued cleanup settles (the
		// obsolete candidate is gone), the committed fallback keeps serving, and
		// NOTHING of the abandoned generation commits — the marker still names
		// the previous generation
		if !result.Superseded {
			t.Fatalf("result = %+v, want Superseded (the authority must be "+
				"re-read at the post-cleanup boundary, not cached)", result)
		}
		if _, ok := f.containerByID(obsoleteID); ok {
			t.Fatalf("cleanup stop for %q did not settle despite being issued "+
				"before supersession", obsoleteID)
		}
		if _, ok := f.containerByID(fallbackID); !ok {
			t.Fatalf("committed fallback %q was stopped by the abandoned pass",
				fallbackID)
		}
		marker, ok := pdMarkerState(t, d, "fn", "service.js", 0)
		if !ok || marker.CommittedContainerID != fallbackID {
			t.Fatalf("marker = (%+v, %v), want the abandoned generation to "+
				"NEVER commit: the previous generation %q stays authoritative",
				marker, ok, fallbackID)
		}

		// and the pass's own abandoned candidate (started between the
		// pre-cleanup and post-start boundaries, when one exists) is retired by
		// the SUCCESSOR desired pass — superseded-candidate cleanup, so no
		// generation accumulates across abandonments
		abandoned := ""
		f.mu.Lock()
		for id, ctr := range f.ctrs {
			if ctr.appName == "fn" && id != fallbackID {
				abandoned = id
			}
		}
		f.mu.Unlock()
		successor := healthApply(t, worker(), "fn",
			retryTemplateFor("/sb-successor"), "img-1")
		if !successor.Pending() {
			t.Fatalf("successor pass = %+v, want pending (its candidate never "+
				"healthy)", successor)
		}
		successorCand := newestServiceContainer(f, "fn", "service.js")
		wantSuccessor := runtime.ServiceHealthcheckLabel(
			retryTemplateFor("/sb-successor").Services[0].Healthcheck)
		if successorCand == nil || successorCand.healthcheck != wantSuccessor {
			t.Fatalf("successor candidate = %+v, want a fresh candidate "+
				"carrying %q", successorCand, wantSuccessor)
		}
		if got := f.countForApp("fn"); got != 2 {
			t.Fatalf("containers after the successor pass = %d, want exactly "+
				"2 (fallback + successor candidate): any leftover of the "+
				"abandoned generation must be cleaned", got)
		}
		if abandoned != "" && abandoned != fallbackID &&
			f.indexOfEvent("stop:"+abandoned) < 0 {
			t.Fatalf("order = %v, want the successor pass to retire the "+
				"abandoned candidate %q", f.order(), abandoned)
		}
		if _, ok := f.containerByID(fallbackID); !ok {
			t.Fatalf("fallback %q lost during successor cleanup", fallbackID)
		}
		marker, ok = pdMarkerState(t, d, "fn", "service.js", 0)
		if !ok || marker.CommittedContainerID != fallbackID {
			t.Fatalf("marker after the successor pass = (%+v, %v), want the "+
				"fallback %q still committed (pending never commits)", marker,
				ok, fallbackID)
		}
		if got := startCount(f); got < startsBefore {
			t.Fatalf("starts = %d, want no decrease", got)
		}
	})
}

// otherOf returns the id in ids that is not self.
func otherOf(ids []string, self string) string {
	for _, id := range ids {
		if id != self {
			return id
		}
	}
	return ""
}

// pdMarkerState reads one committed/candidate marker through the stop-gate
// fixture's probe seam.
func pdMarkerState(
	t *testing.T, d *stopGateDocker, app, service string, replica int,
) (runtime.ServiceConvergenceState, bool) {
	t.Helper()
	return d.markerState(app, service, replica)
}

// A.6 — recovery after a worker restart: a fresh ServiceReconciler over the
// same Docker-owned marker store finds an obsolete leftover candidate from a
// superseded generation and cleans it while the current candidate waits out
// its durable window (attempt and window preserved — never reset), and once
// the window elapses the next fresh worker retries with the NEXT attempt in
// the sequence.
func TestFreshWorkerCleansObsoleteCandidatesPreservesAttemptSequence(t *testing.T) {
	// given worker1 committed the previous generation and recorded a durable
	// failure window for the current generation's candidate
	f := newFakeDocker()
	pd := newProbeDocker(f)
	newWorker := func() *ServiceReconciler {
		return NewServiceReconciler(pd, nil, testutil.DiscardLogger(),
			testReconcileTimeout)
	}
	oldTmpl := retryTemplateFor("/restart-old")
	newTmpl := retryTemplateFor("/restart-new")
	seed := healthApply(t, newWorker(), "fn", oldTmpl, "img-1")
	if seed.Pending() {
		t.Fatalf("seed result = %+v, want a terminal committed fallback", seed)
	}
	fallbackID := newestServiceContainer(f, "fn", "service.js").id
	f.startGate = func(id string, _ runtime.ServiceSpec, _ int) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if ctr, ok := f.ctrs[id]; ok {
			ctr.health = container.Unhealthy
		}
	}
	for round := 1; round <= 2; round++ {
		result := healthApply(t, newWorker(), "fn", newTmpl, "img-1")
		if !result.Pending() {
			t.Fatalf("current-generation round %d = %+v, want pending",
				round, result)
		}
	}
	candidateID := newestServiceContainer(f, "fn", "service.js").id
	marker, ok := pd.markerState("fn", "service.js", 0)
	if !ok || marker.CandidateAttempt != 1 ||
		!marker.RetryNotBefore.After(time.Now()) {
		t.Fatalf("durable failure marker = (%+v, %v), want attempt 1 with a "+
			"future window recorded by worker1", marker, ok)
	}
	// an obsolete leftover candidate of a SUPERSEDED middle generation — a
	// third probe identity, distinct from both the fallback's and the current
	// generation's, as an interrupted worker could leave behind
	midTmpl := retryTemplateFor("/restart-mid")
	seedConvergedHealthService(f, "zz-obsolete", "fn", "service.js", "img-1",
		80, 0, midTmpl.Services[0].Healthcheck, container.Unhealthy, 2)

	// when a fresh worker reconciles the current config over the shared
	// Docker-owned markers
	passA := healthApply(t, newWorker(), "fn", newTmpl, "img-1")
	// then it stays pending inside the SAME durable window (nothing reset) and
	// the obsolete candidate is cleaned while the fallback keeps serving
	if !passA.Pending() {
		t.Fatalf("fresh-worker pass = %+v, want pending inside the durable "+
			"window", passA)
	}
	after, ok := pd.markerState("fn", "service.js", 0)
	if !ok || after.CandidateAttempt != marker.CandidateAttempt ||
		!after.RetryNotBefore.Equal(marker.RetryNotBefore) {
		t.Fatalf("marker after restart = (%+v, %v), want the preserved "+
			"attempt/window %+v", after, ok, marker)
	}
	if idx := f.indexOfEvent("stop:zz-obsolete"); idx < 0 {
		t.Fatalf("order = %v, want the fresh worker to clean the obsolete "+
			"candidate", f.order())
	}
	if _, ok := f.containerByID(fallbackID); !ok {
		t.Fatalf("fallback %q was stopped during restart recovery", fallbackID)
	}
	if _, ok := f.containerByID(candidateID); !ok {
		t.Fatalf("current candidate %q was stopped inside its retry window",
			candidateID)
	}

	// when the durable window elapses, the next fresh worker retries with the
	// NEXT attempt — the sequence continues, it does not reset to 1
	pd.setRetryNotBefore("fn", "service.js", 0, time.Now().Add(-time.Second))
	passB := healthApply(t, newWorker(), "fn", newTmpl, "img-1")
	if !passB.Pending() {
		t.Fatalf("eligible retry pass = %+v, want pending (the new attempt "+
			"also never healthy)", passB)
	}
	replacement := newestServiceContainer(f, "fn", "service.js")
	if replacement == nil || replacement.healthcheckAttempt != 2 {
		t.Fatalf("replacement = %+v, want attempt 2 (continuation of the "+
			"durable sequence, not a reset to 1)", replacement)
	}
	if _, ok := f.containerByID(fallbackID); !ok {
		t.Fatalf("fallback %q stopped by the eligible retry", fallbackID)
	}
	if idx := f.indexOfEvent("stop:zz-obsolete"); idx < 0 {
		t.Fatalf("order = %v, want the obsolete candidate still cleaned",
			f.order())
	}
}

// A.7 — a scripted stop failure on the retire-before-start path records the
// error, refuses to start any new candidate that pass (the slot cannot grow
// while cleanup is broken), and the next pass performs the cleanup and
// proceeds with the replacement.
func TestSupersededCandidateStopFailureRefusesStartThenRecovers(t *testing.T) {
	// given a committed fallback and a pending superseded candidate
	f, fallbackID, newWorker, templateFor, _ :=
		generationFixture(t, container.Starting)
	first := healthApply(t, newWorker(), "fn", templateFor("/sf-1"), "img-1")
	if !first.Pending() {
		t.Fatalf("first generation = %+v, want pending", first)
	}
	obsoleteID := newestServiceContainer(f, "fn", "service.js").id
	startsBefore := startCount(f)

	// when the retire stop for the obsolete candidate fails
	f.mu.Lock()
	f.failStopFor = obsoleteID
	f.mu.Unlock()
	result := newWorker().ApplyResult(context.Background(), "fn",
		templateFor("/sf-2"), "img-1", nil, nil)

	// then the error is recorded and NO new candidate starts that pass
	if result.Err == nil ||
		!strings.Contains(result.Err.Error(), "superseded candidates") {
		t.Fatalf("result = %+v, want the superseded-candidates stop failure",
			result)
	}
	if got := startCount(f); got != startsBefore {
		t.Fatalf("starts = %d, want %d (a failed cleanup must refuse the "+
			"replacement start this pass)", got, startsBefore)
	}
	if _, ok := f.containerByID(obsoleteID); !ok {
		t.Fatal("the obsolete candidate vanished despite the stop failure")
	}
	if _, ok := f.containerByID(fallbackID); !ok {
		t.Fatalf("fallback %q missing after the failed cleanup", fallbackID)
	}
	if got := f.countForApp("fn"); got != 2 {
		t.Fatalf("containers after the failed cleanup = %d, want 2 "+
			"(fallback + unremoved candidate, no growth)", got)
	}

	// when the fault clears, the next pass cleans up and proceeds
	f.mu.Lock()
	f.failStopFor = ""
	f.mu.Unlock()
	retry := healthApply(t, newWorker(), "fn", templateFor("/sf-2"), "img-1")
	if !retry.Pending() {
		t.Fatalf("retry result = %+v, want pending once the start proceeds",
			retry)
	}
	stops := stopSnapshot(f)
	stoppedOnce := 0
	for _, id := range stops {
		if id == obsoleteID {
			stoppedOnce++
		}
	}
	if stoppedOnce != 1 {
		t.Fatalf("stops = %v, want the obsolete candidate stopped exactly "+
			"once after recovery", stops)
	}
	current := newestServiceContainer(f, "fn", "service.js")
	wantIdentity := runtime.ServiceHealthcheckLabel(
		templateFor("/sf-2").Services[0].Healthcheck)
	if current == nil || current.healthcheck != wantIdentity {
		t.Fatalf("current = %+v, want a fresh candidate carrying %q",
			current, wantIdentity)
	}
	if _, ok := f.containerByID(fallbackID); !ok {
		t.Fatalf("fallback %q lost during recovery", fallbackID)
	}
	if got := f.countForApp("fn"); got != 2 {
		t.Fatalf("containers after recovery = %d, want 2", got)
	}
}

// A.8 — successful convergence after several failed generations: once the
// current generation finally reports healthy, its candidate commits, the old
// committed fallback is retired strictly AFTER the commit, and exactly one
// container with a correct committed marker remains.
func TestFailedGenerationsThenHealthyCommitConvergesExactlyOnce(t *testing.T) {
	// given three superseded failed generations over one committed fallback
	f, fallbackID, newWorker, templateFor, pd :=
		generationFixture(t, container.Starting)
	paths := []string{"/conv-a", "/conv-b", "/conv-c"}
	for i, path := range paths {
		result := healthApply(t, newWorker(), "fn", templateFor(path), "img-1")
		if !result.Pending() {
			t.Fatalf("generation %d = %+v, want pending", i+1, result)
		}
		assertSlotBounded(t, f, fallbackID, templateFor(path),
			fmt.Sprintf("failed generation %d", i+1))
	}
	current := newestServiceContainer(f, "fn", "service.js")
	if current == nil {
		t.Fatal("no current candidate exists")
	}

	// when the current generation becomes healthy
	f.mu.Lock()
	f.startGate = nil
	f.mu.Unlock()
	f.setHealth(current.id, container.Healthy)
	final := healthApply(t, newWorker(), "fn", templateFor(paths[len(paths)-1]),
		"img-1")
	if final.Pending() || final.Superseded || final.Err != nil {
		t.Fatalf("final result = %+v, want a terminal committed convergence",
			final)
	}

	// then exactly the healthy generation remains, with the marker naming it
	if got := f.countForApp("fn"); got != 1 {
		t.Fatalf("containers = %d, want exactly the committed replacement", got)
	}
	if _, ok := f.containerByID(current.id); !ok {
		t.Fatal("the committed replacement is missing")
	}
	marker, ok := pd.markerState("fn", "service.js", 0)
	if !ok || marker.CommittedContainerID != current.id {
		t.Fatalf("committed marker = (%+v, %v), want the new generation %q",
			marker, ok, current.id)
	}
	// and the old fallback was retired strictly AFTER the commit was written
	order := f.order()
	commitAt := f.indexOfEvent("commit:" + current.id)
	stopAt := f.indexOfEvent("stop:" + fallbackID)
	if commitAt < 0 || stopAt < 0 || commitAt > stopAt {
		t.Fatalf("order = %v, want the commit of %q strictly before the stop "+
			"of the fallback %q", order, current.id, fallbackID)
	}
}

// A.9 — removal after several failed generations: the production removal
// operation cleans every container of the app AND its Docker-owned convergence
// markers, leaving nothing behind for the failed generations.
func TestRemovalAfterFailedGenerationsCleansContainersAndMarkers(t *testing.T) {
	// given a slot with a committed fallback and pending failed generations
	f, _, newWorker, templateFor, pd :=
		generationFixture(t, container.Starting)
	for i, path := range []string{"/rm-a", "/rm-b", "/rm-c"} {
		result := healthApply(t, newWorker(), "fn", templateFor(path), "img-1")
		if !result.Pending() {
			t.Fatalf("generation %d = %+v, want pending", i+1, result)
		}
	}
	if got := f.countForApp("fn"); got != 2 {
		t.Fatalf("pre-removal containers = %d, want the fallback + candidate",
			got)
	}

	// when the app is removed through the production removal operation
	newWorker().Remove(context.Background(), "fn")

	// then every container and every convergence marker for the app is gone
	if got := f.countForApp("fn"); got != 0 {
		t.Fatalf("containers after removal = %d, want 0", got)
	}
	states, err := pd.ListServiceConvergenceStates(context.Background())
	if err != nil {
		t.Fatalf("ListServiceConvergenceStates: %v", err)
	}
	for _, state := range states {
		if state.App == "fn" {
			t.Fatalf("marker %+v survived the app removal", state)
		}
	}
	order := f.order()
	if countEventPrefix(order, "remove:") != 2 {
		t.Fatalf("order = %v, want both the fallback and the candidate removed",
			order)
	}
}
