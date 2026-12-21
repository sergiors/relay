//go:build !integration && !e2e

package reconciler

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"

	"relay/internal/app"
	"relay/internal/routing"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// fakeContainer is one in-memory service container.
type fakeContainer struct {
	id      string
	appName string
	// entrypoint is the service's stable identity (relay.service, the template
	// service name). The historical field name is kept; fixtures set it to the
	// name (which equals the source string in most of them).
	entrypoint string
	// sourceRef is the configured source descriptor (relay.identity); when empty
	// it defaults to entrypoint, so a fixture that does not distinguish name from
	// source still converges.
	sourceRef string
	image     string
	imageID   string
	port      int
	bindAddr  string // relay.bind_addr as stamped at create (spec.BindAddr)
	// boundAddr is the host address the daemon ACTUALLY published the
	// service's port on; "" models a container whose bind label claims
	// publication but whose real mapping is missing (or, when it differs from
	// bindAddr, bound elsewhere). StartService stamps it beside the label —
	// production verifies the mapping before a start succeeds — so a
	// directly seeded container is the seam for the label-without-binding
	// regression.
	boundAddr              string
	replica                int
	state                  container.ContainerState
	entry                  []string // the long-lived process command passed to StartService
	environmentFingerprint string   // relay.environment as stamped at create (spec.Env's fingerprint); "" = unlabeled
	resources              string   // relay.resources as stamped at create (spec.Resources' fingerprint); "" = legacy/unlabeled
	ephemeral              string   // relay.ephemeral as stamped at create (canonical additional destinations)
	sourceID               string   // relay.source as stamped at create (spec.SourceMount.Identity); "" = no mount
	// ready is the backend's readiness observation reported through
	// ServiceContainerList; nil reports no signal (Docker's historical
	// running-is-converged behaviour), false keeps a config-matching running
	// candidate pending.
	ready    *bool
	labels   map[string]string
	networks []string // spec.Networks passed to StartService (the worker-global set)
	nodeID   string   // the node identity (relay.node_id) that owns the container
	// Docker-owned healthcheck metadata, as stamped at create: the
	// relay.healthcheck identity, the relay.healthcheck_attempt label, the
	// current health summary, and the durable create time. ""/zero matches an
	// unlabeled (probe-less) container.
	healthcheck        string
	healthcheckAttempt int
	health             container.HealthStatus
	createdAt          time.Time
	// startedAt is the durable start instant (Docker State.StartedAt); zero
	// models a daemon that reports no usable start time.
	startedAt time.Time
}

// effectiveSourceRef returns the container's configured source descriptor,
// defaulting to its service name when a fixture did not set one separately.
func (c *fakeContainer) effectiveSourceRef() string {
	if c.sourceRef != "" {
		return c.sourceRef
	}
	return c.entrypoint
}

// sourceMountIdentity mirrors production serviceLabels: the relay.source value a
// StartService call stamps for a HOT_RELOAD spec ("" when there is no mount).
func sourceMountIdentity(spec runtime.ServiceSpec) string {
	if spec.SourceMount == nil {
		return ""
	}
	return spec.SourceMount.Identity
}

// defaultFakeNodeID is the node identity containers get when started via
// StartService; ShutdownCleanup tests create containers for other workers by
// seeding f.ctrs directly.
const defaultFakeNodeID = "w1"

// fakeDocker is an in-memory Docker for Reconcile unit tests. Containers are
// keyed by a deterministic id so tests can inspect and manipulate them.
type fakeDocker struct {
	mu              sync.Mutex
	nextID          int
	ctrs            map[string]*fakeContainer
	stops           []string        // container ids stopped (in order), for ordering assertions
	stopRequests    []string        // raw stop-request ids, duplicates included, for exactly-once assertions
	failStopFor     string          // when non-empty, StopServiceContainers errors for this id
	failStart       map[int]error   // slot -> error injected into StartService, for replacement-failure tests
	events          []string        // ordered "start:<replica>" / "stop:<id>" / "remove:<fn>" transitions
	missingNetworks map[string]bool // NetworkExists reports false for these
	networkLookups  []string        // network names passed to NetworkExists, in order
	resolveErr      map[string]error
	resolveCalls    []string // identities passed to ResolveServiceImage, in order
	resolvedImages  map[string]string
	// mountIdentity, when a source reference has an entry, makes
	// ResolveServiceImage return an entrypoint source with a live source Mount
	// carrying that identity, so tests can exercise HOT_RELOAD convergence.
	mountIdentity map[string]string
	// sourceMounted is what the optional ServiceSourceMounted seam reports for
	// the fake: true models an app whose prepared generation runs from a live
	// HOT_RELOAD source mount (the production Manager's in-memory Prepare
	// record). The zero value keeps the historical "no mount" behavior.
	sourceMounted bool
	// startGate, when non-nil, is called AFTER a container is created and BEFORE
	// StartService returns, with the lock released. It lets a test park a
	// replacement at the exact post-start/pre-commit boundary (e.g. to enqueue a
	// newer desired state and prove supersession). It must not be set for tests
	// that do not want the block.
	startGate func(id string, spec runtime.ServiceSpec, replica int)
}

func newFakeDocker() *fakeDocker {
	return &fakeDocker{
		ctrs:            map[string]*fakeContainer{},
		missingNetworks: map[string]bool{},
		resolveErr:      map[string]error{},
		resolvedImages:  map[string]string{},
		failStart:       map[int]error{},
	}
}

// recordEvent appends one ordered transition. It is called with f.mu held.
func (f *fakeDocker) recordEvent(ev string) { f.events = append(f.events, ev) }

// ResolveServiceImage mirrors the production resolution shape without Docker:
// entrypoint sources resolve through runtime.ServiceEntry, and image sources
// resolve to the source reference (with a deterministic content ID). A resolveErr
// forces a resolution failure for the matching source reference.
func (f *fakeDocker) ResolveServiceImage(ctx context.Context, fnName string, tmpl *app.Template, svc app.Service, appImage string) (runtime.ServiceImage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	identity := svc.SourceRef()
	f.resolveCalls = append(f.resolveCalls, identity)
	if err := f.resolveErr[identity]; err != nil {
		return runtime.ServiceImage{}, err
	}
	switch svc.Source() {
	case app.ServiceSourceImage:
		id := f.resolvedImages[identity]
		if id == "" {
			id = identity + "-id"
		}
		return runtime.ServiceImage{Ref: identity, ID: id}, nil
	default:
		entry, err := runtime.ServiceEntry(tmpl.Runtime, svc.Entrypoint)
		if err != nil {
			return runtime.ServiceImage{}, err
		}
		img := runtime.ServiceImage{Ref: appImage, Entry: entry}
		if id := f.mountIdentity[identity]; id != "" {
			img.Mount = &runtime.SourceMount{HostPath: "/apps/" + fnName, Target: "/app", Identity: id}
		}
		return img, nil
	}
}

func (f *fakeDocker) StartService(_ context.Context, spec runtime.ServiceSpec, replica int) (string, error) {
	f.mu.Lock()
	f.recordEvent(fmt.Sprintf("start:%d", replica))
	if err := f.failStart[replica]; err != nil {
		f.mu.Unlock()
		return "", err
	}
	f.nextID++
	id := fmt.Sprintf("id-%d", f.nextID)
	f.ctrs[id] = &fakeContainer{
		id:         id,
		appName:    spec.App,
		entrypoint: spec.Name,
		sourceRef:  spec.SourceRef,
		image:      spec.Image,
		imageID:    spec.ImageID,
		port:       spec.Port,
		bindAddr:   spec.BindAddr,
		boundAddr:  spec.BindAddr,
		replica:    replica,
		state:      container.StateRunning,
		entry:      spec.Entry,
		// Mirror production's serviceLabels: a started container always carries
		// the effective environment fingerprint (relay.environment), even for an empty
		// env. Directly seeded fakeContainers omit it to model a legacy/unlabeled
		// container. It also carries the canonical relay.networks label (the
		// worker-global network set), so a converged pass sees the networks
		// match. The effective resource limits' fingerprint (relay.resources) is
		// stamped too, so a resource-only change replaces the container.
		environmentFingerprint: runtime.EnvironmentFingerprint(spec.Env),
		resources:              spec.Resources.OrDefault().Fingerprint(),
		ephemeral:              runtime.ServiceEphemeralLabel(spec.Ephemeral),
		sourceID:               sourceMountIdentity(spec),
		labels:                 spec.Labels,
		networks:               append([]string(nil), spec.Networks...),
		nodeID:                 defaultFakeNodeID,
		// Mirror production: a StartService that returns nil has confirmed the
		// container RUNNING and, with a probe, HEALTHY; the healthcheck identity
		// and durable attempt label are stamped from the spec.
		healthcheck:        runtime.ServiceHealthcheckLabel(spec.Healthcheck),
		healthcheckAttempt: spec.HealthcheckAttempt,
		createdAt:          time.Now(),
		startedAt:          time.Now(),
	}
	if spec.Healthcheck != nil {
		f.ctrs[id].health = container.Healthy
	}
	gate := f.startGate
	f.mu.Unlock()
	if gate != nil {
		gate(id, spec, replica)
	}
	return id, nil
}

func (f *fakeDocker) NetworkExists(_ context.Context, network string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.networkLookups = append(f.networkLookups, network)
	return !f.missingNetworks[network], nil
}

func (f *fakeDocker) ServiceContainerList(context.Context) ([]runtime.ServiceContainer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []runtime.ServiceContainer
	for _, c := range f.ctrs {
		out = append(out, runtime.ServiceContainer{
			ID:                     c.id,
			App:                    c.appName,
			Name:                   c.entrypoint,
			SourceRef:              c.effectiveSourceRef(),
			Image:                  c.image,
			ImageID:                c.imageID,
			State:                  c.state,
			Replica:                c.replica,
			Port:                   c.port,
			BindAddr:               c.bindAddr,
			NodeID:                 c.nodeID,
			EnvironmentFingerprint: c.environmentFingerprint,
			Resources:              c.resources,
			Ephemeral:              c.ephemeral,
			Networks:               runtime.NetworksLabel(c.networks...),
			SourceID:               c.sourceID,
			Ready:                  c.ready,
			Labels:                 c.labels,
			Healthcheck:            c.healthcheck,
			HealthcheckAttempt:     c.healthcheckAttempt,
			Health:                 c.health,
			CreatedAt:              c.createdAt,
			StartedAt:              c.startedAt,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (f *fakeDocker) StopServiceContainers(ctx context.Context, containers []runtime.ServiceContainer) error {
	_, err := f.StopServiceContainersWithResult(ctx, containers)
	return err
}

func (f *fakeDocker) StopServiceContainersWithResult(
	_ context.Context,
	containers []runtime.ServiceContainer,
) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var firstErr error
	completed := 0
	for _, sc := range containers {
		// Recorded before the map lookup: a duplicate request for the same id
		// would otherwise be masked by the delete below, hiding a double-stop.
		f.stopRequests = append(f.stopRequests, sc.ID)
		if sc.ID == f.failStopFor {
			if firstErr == nil {
				firstErr = fmt.Errorf("stop failed for %s", sc.ID)
			}
			continue
		}
		if c, ok := f.ctrs[sc.ID]; ok {
			f.stops = append(f.stops, c.id)
			f.recordEvent("stop:" + c.id)
			delete(f.ctrs, sc.ID)
			completed++
		}
	}
	return completed, firstErr
}

func (f *fakeDocker) RemoveAppServiceContainers(_ context.Context, fnName string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var toRemove []string
	for id, c := range f.ctrs {
		if c.appName == fnName {
			f.stops = append(f.stops, c.id)
			f.recordEvent("remove:" + c.id)
			toRemove = append(toRemove, id)
		}
	}
	for _, id := range toRemove {
		delete(f.ctrs, id)
	}
	return len(toRemove), nil
}

// setState mutates a container's state (for crash-replacement tests).
func (f *fakeDocker) setState(id string, st container.ContainerState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.ctrs[id]; ok {
		c.state = st
	}
}

// setMountIdentity sets the HOT_RELOAD identity ResolveServiceImage reports
// for a source reference (empty disables the mount).
func (f *fakeDocker) setMountIdentity(sourceRef, identity string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mountIdentity == nil {
		f.mountIdentity = map[string]string{}
	}
	if identity == "" {
		delete(f.mountIdentity, sourceRef)
		return
	}
	f.mountIdentity[sourceRef] = identity
}

// setSourceMounted flips the ServiceSourceMounted seam, modeling an app whose
// prepared generation runs from a live HOT_RELOAD source mount (or not).
func (f *fakeDocker) setSourceMounted(mounted bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sourceMounted = mounted
}

// ServiceSourceMounted implements the optional HOT_RELOAD reporter seam that
// the preparation retry policy and preparation identity consult for the
// EFFECTIVE probe (see serviceSourceMounted).
func (f *fakeDocker) ServiceSourceMounted(string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sourceMounted
}

// setResolveError forces ResolveServiceImage to fail for one source reference
// (nil clears the failure), modeling an unresolvable source/image.
func (f *fakeDocker) setResolveError(sourceRef string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resolveErr == nil {
		f.resolveErr = map[string]error{}
	}
	if err == nil {
		delete(f.resolveErr, sourceRef)
		return
	}
	f.resolveErr[sourceRef] = err
}

// networkLookupCount returns how many routing-network lookups ran.
func (f *fakeDocker) networkLookupCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.networkLookups)
}

// order returns the recorded transition sequence (start/stop/remove), so tests
// can assert the create/start-before-stop ordering of replacement.
func (f *fakeDocker) order() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.events...)
}

// stopRequestLog returns every id passed to StopServiceContainers, duplicates
// included — the raw view an exactly-once stop assertion needs.
func (f *fakeDocker) stopRequestLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.stopRequests...)
}

// startedCount returns how many containers StartService created (the fake
// bumps nextID only there), a start-free assertion's second witness alongside
// the ordered events.
func (f *fakeDocker) startedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nextID
}

// indexOfEvent returns the index of the first exact event, or -1.
func (f *fakeDocker) indexOfEvent(ev string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, got := range f.events {
		if got == ev {
			return i
		}
	}
	return -1
}

// containerByID returns a copy of the named container and whether it exists.
func (f *fakeDocker) containerByID(id string) (fakeContainer, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.ctrs[id]
	if !ok {
		return fakeContainer{}, false
	}
	return *c, true
}

// runningCount returns how many of fn/service's containers are running.
func (f *fakeDocker) runningCount(fn, service string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.ctrs {
		if c.appName == fn && c.entrypoint == service && c.state == container.StateRunning {
			n++
		}
	}
	return n
}

// replicas returns the sorted replica slots currently running for fn/service.
func (f *fakeDocker) replicas(fn, service string) []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	var slots []int
	for _, c := range f.ctrs {
		if c.appName == fn && c.entrypoint == service && c.state == container.StateRunning {
			slots = append(slots, c.replica)
		}
	}
	sort.Ints(slots)
	return slots
}

// countForApp returns how many containers belong to fn regardless of state.
func (f *fakeDocker) countForApp(fn string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.ctrs {
		if c.appName == fn {
			n++
		}
	}
	return n
}

// serviceTemplate builds a template with the given services. Runtimes default
// to nodejs24.x so ServiceEntry succeeds.
func serviceTemplate(runtimeName string, services ...app.Service) *app.Template {
	if runtimeName == "" {
		runtimeName = "nodejs24.x"
	}
	return &app.Template{Runtime: runtimeName, Services: services}
}

// serviceEnvironmentFingerprint is the relay.environment label a started container carries for the
// given port with no prepared env and no secrets — the exact shape the
// package-level reconcile test helper produces (BuildEnv appends PORT last).
// Directly seeded fakeContainers in converged-state tests set this so they model
// a container Relay itself created; omitting it models a legacy/unlabeled one.
func serviceEnvironmentFingerprint(port int) string {
	return runtime.EnvironmentFingerprint([]string{fmt.Sprintf("PORT=%d", port)})
}

// serviceResources is the relay.resources label a started container carries for
// a template that omits `resources` — the default limits' fingerprint. Directly
// seeded fakeContainers in converged-state tests set this so they model a
// container Relay itself created; omitting it models a legacy/unlabeled one.
func serviceResources() string {
	return app.DefaultResourceLimits().Fingerprint()
}

// reconcile runs Reconcile with a background LIFECYCLE context, no prepared env,
// no secrets, no service networks, and a discarded logger — the common shape
// across the service tests. The lifecycle context is unbounded; Reconcile
// derives its own per-operation bounds from the explicit timeout.
func reconcile(t *testing.T, d Docker, fn string, tmpl *app.Template, image string) (bool, error) {
	t.Helper()
	return Reconcile(context.Background(), testReconcileTimeout, d, fn, tmpl, image, nil, nil, nil, routing.HostOverride{}, testutil.DiscardLogger())
}

// reconcileNetworks runs Reconcile with an explicit worker-global network set,
// for the global-network tests.
func reconcileNetworks(t *testing.T, d Docker, fn string, tmpl *app.Template, image string, networks []string) (bool, error) {
	t.Helper()
	return Reconcile(context.Background(), testReconcileTimeout, d, fn, tmpl, image, nil, networks, nil, routing.HostOverride{}, testutil.DiscardLogger())
}

// reconcileOverride runs Reconcile with an explicit HOT_RELOAD-active routing
// override for the routing tests.
func reconcileOverride(t *testing.T, d Docker, fn string, tmpl *app.Template,
	image string, hostOverride string,
) (bool, error) {
	t.Helper()
	return Reconcile(context.Background(), testReconcileTimeout, d, fn, tmpl,
		image, nil, nil, nil, routing.NewHostOverride(hostOverride, true),
		testutil.DiscardLogger())
}

func TestReconcileInitialCreation(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 2})

	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 2 {
		t.Fatalf("running = %d, want 2", got)
	}
	slots := f.replicas("fn", "service.js")
	if len(slots) != 2 || slots[0] != 0 || slots[1] != 1 {
		t.Fatalf("slots = %v, want [0 1]", slots)
	}
	// Idempotent second pass is a no-op (replicas unchanged).
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 2 {
		t.Fatalf("running after idle reconcile = %d, want 2", got)
	}
}

func TestReconcileServiceEphemeralChangeReplacesAndUnchangedDoesNotChurn(t *testing.T) {
	f := newFakeDocker()
	svc := app.Service{
		Name: "cache", Entrypoint: "service.js", Port: 8080, Replicas: 1,
		Ephemeral: []string{"/run/cache"},
	}
	tmpl := serviceTemplate("nodejs24.x", svc)
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	first := fakeServiceContainers(f, "fn", "cache")
	if len(first) != 1 || first[0].ephemeral != "/run/cache" {
		t.Fatalf("initial container(s) = %+v, want one with /run/cache ephemeral", first)
	}

	transitions := len(f.order())
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("unchanged reconcile: %v", err)
	}
	if got := len(f.order()); got != transitions {
		t.Fatalf("unchanged ephemeral caused %d new transition(s), want no churn", got-transitions)
	}
	if after := fakeServiceContainers(f, "fn", "cache"); len(after) != 1 || after[0].id != first[0].id {
		t.Fatalf("unchanged ephemeral replaced the container: before=%+v after=%+v", first, after)
	}

	svc.Ephemeral = []string{"/var/cache/data"}
	changed := serviceTemplate("nodejs24.x", svc)
	if _, err := reconcile(t, f, "fn", changed, "img-1"); err != nil {
		t.Fatalf("ephemeral-change reconcile: %v", err)
	}
	current := fakeServiceContainers(f, "fn", "cache")
	if len(current) != 1 || current[0].id == first[0].id || current[0].ephemeral != "/var/cache/data" {
		t.Fatalf("changed ephemeral container(s) = %+v, want replacement with /var/cache/data", current)
	}
	order := f.order()
	if len(order) < transitions+2 || !strings.HasPrefix(order[transitions], "start:") || order[transitions+1] != "stop:"+first[0].id {
		t.Fatalf("replacement order = %v, want replacement start before old container stop", order)
	}
}

func fakeServiceContainers(f *fakeDocker, fn, service string) []fakeContainer {
	f.mu.Lock()
	defer f.mu.Unlock()
	var result []fakeContainer
	for _, current := range f.ctrs {
		if current.appName == fn && current.entrypoint == service {
			result = append(result, *current)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].id < result[j].id })
	return result
}

func TestReconcileScaleUp(t *testing.T) {
	f := newFakeDocker()
	svc := app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1}
	if _, err := reconcile(t, f, "fn", serviceTemplate("nodejs24.x", svc), "img-1"); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}

	svc.Replicas = 3
	if _, err := reconcile(t, f, "fn", serviceTemplate("nodejs24.x", svc), "img-1"); err != nil {
		t.Fatalf("reconcile 3: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 3 {
		t.Fatalf("running = %d, want 3", got)
	}
	slots := f.replicas("fn", "service.js")
	want := []int{0, 1, 2}
	if len(slots) != len(want) {
		t.Fatalf("slots = %v, want %v", slots, want)
	}
	for i := range want {
		if slots[i] != want[i] {
			t.Fatalf("slots = %v, want %v", slots, want)
		}
	}
}

func TestReconcileScaleDownKeepsLowestReplicas(t *testing.T) {
	f := newFakeDocker()
	svc := app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 3}
	if _, err := reconcile(t, f, "fn", serviceTemplate("nodejs24.x", svc), "img-1"); err != nil {
		t.Fatalf("reconcile 3: %v", err)
	}
	slots3 := f.replicas("fn", "service.js")
	if len(slots3) != 3 {
		t.Fatalf("slots after scale to 3 = %v, want 3 entries", slots3)
	}

	svc.Replicas = 1
	if _, err := reconcile(t, f, "fn", serviceTemplate("nodejs24.x", svc), "img-1"); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 1 {
		t.Fatalf("running = %d, want 1", got)
	}
	slots := f.replicas("fn", "service.js")
	if len(slots) != 1 || slots[0] != 0 {
		t.Fatalf("after scale-down kept slots = %v, want [0] (lowest replica)", slots)
	}
}

func TestReconcileServiceRemoved(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x",
		app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 2},
		app.Service{Name: "old.js", Entrypoint: "old.js", Port: 80, Replicas: 1},
	)
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := f.runningCount("fn", "old.js"); got != 1 {
		t.Fatalf("old.js running = %d, want 1", got)
	}

	// Remove old.js from the template; only service.js remains.
	reduced := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 2})
	if _, err := reconcile(t, f, "fn", reduced, "img-1"); err != nil {
		t.Fatalf("reconcile reduced: %v", err)
	}
	if got := f.runningCount("fn", "old.js"); got != 0 {
		t.Fatalf("old.js running after removal = %d, want 0", got)
	}
	if got := f.runningCount("fn", "service.js"); got != 2 {
		t.Fatalf("service.js running = %d, want 2", got)
	}
}

func TestReconcilePortChange(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	old := f.replicas("fn", "service.js")
	if len(old) != 1 {
		t.Fatalf("slots = %v, want 1", old)
	}

	// Change the port: the now-stale-config container must be replaced.
	changed := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 3000, Replicas: 1})
	if _, err := reconcile(t, f, "fn", changed, "img-1"); err != nil {
		t.Fatalf("reconcile changed: %v", err)
	}
	// The single container should still run (replaced), on the new port.
	f.mu.Lock()
	var running *fakeContainer
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "service.js" && c.state == container.StateRunning {
			running = c
		}
	}
	f.mu.Unlock()
	if running == nil {
		t.Fatal("no running container after port change")
	}
	if running.port != 3000 {
		t.Fatalf("port = %d, want 3000 (replaced on port change)", running.port)
	}
	if len(f.stops) == 0 {
		t.Fatal("expected the old-config container to be stopped on port change")
	}
}

func TestReconcileImageChangeReplacesAll(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 2})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile img-1: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 2 {
		t.Fatalf("running = %d, want 2", got)
	}

	// New image -> all stale -> replaced with the new image.
	if _, err := reconcile(t, f, "fn", tmpl, "img-2"); err != nil {
		t.Fatalf("reconcile img-2: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 2 {
		t.Fatalf("running after image change = %d, want 2", got)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "service.js" {
			if c.image != "img-2" {
				t.Errorf("container %s image = %q, want img-2", c.id, c.image)
			}
		}
	}
}

// A container running the OLD image (a rebuild left it on the superseded image)
// is never counted toward the desired replica count: it is stale and replaced,
// and exactly one new container on the desired image is started. This is the
// stale-by-image pin for the image-retirement ordering.
func TestReconcileServiceStaleByImage(t *testing.T) {
	f := newFakeDocker()
	// A running container for the old image on the desired app/entrypoint/
	// port/replica slot.
	f.ctrs["old-1"] = &fakeContainer{
		id: "old-1", appName: "fn", entrypoint: "service.js",
		image: "img-old", port: 80, replica: 0, state: container.StateRunning,
	}

	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, "img-new"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	// The old-image container was stopped.
	if len(f.stops) != 1 || f.stops[0] != "old-1" {
		t.Fatalf("stops = %v, want [old-1]", f.stops)
	}
	// Exactly one running container remains, on the desired image, replica 0. The
	// old-image container must NEVER have counted toward the desired replica.
	if got := f.runningCount("fn", "service.js"); got != 1 {
		t.Fatalf("running = %d, want exactly 1", got)
	}
	var running *fakeContainer
	f.mu.Lock()
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "service.js" && c.state == container.StateRunning {
			running = c
		}
	}
	f.mu.Unlock()
	if running == nil {
		t.Fatal("no running container after reconcile")
	}
	if running.image != "img-new" {
		t.Fatalf("started spec image = %q, want img-new (the desired image)", running.image)
	}
	if running.replica != 0 {
		t.Fatalf("started replica = %d, want 0", running.replica)
	}
}

func TestReconcileCrashedReplicaRecreated(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 2})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	slots0 := f.replicas("fn", "service.js")
	if len(slots0) != 2 {
		t.Fatalf("slots = %v, want 2", slots0)
	}

	// Crash one replica: mark it exited.
	f.mu.Lock()
	var toCrash string
	for id, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "service.js" && c.state == container.StateRunning {
			toCrash = id
			break
		}
	}
	f.mu.Unlock()
	f.setState(toCrash, container.StateExited)

	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile after crash: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 2 {
		t.Fatalf("running after crash recreation = %d, want 2", got)
	}
	// Both desired slots must be populated again.
	slots := f.replicas("fn", "service.js")
	if len(slots) != 2 || slots[0] != 0 || slots[1] != 1 {
		t.Fatalf("slots after crash = %v, want [0 1]", slots)
	}
}

func TestReconcileUnlabeledReplicaTreatedStale(t *testing.T) {
	// A Replica == -1 container (legacy/unlabeled) is always stale and replaced.
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	slots0 := f.replicas("fn", "service.js")
	if len(slots0) != 1 {
		t.Fatalf("slots = %v, want 1", slots0)
	}

	// Force the container to appear unlabeled (replica -1).
	f.mu.Lock()
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "service.js" {
			c.replica = -1
		}
	}
	f.mu.Unlock()

	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile unlabeled: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 1 {
		t.Fatalf("running = %d, want 1 (replaced on the labeled slot)", got)
	}
	f.mu.Lock()
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "service.js" {
			if c.replica != 0 {
				t.Fatalf("replica = %d, want 0 (relabeled on replacement)", c.replica)
			}
		}
	}
	f.mu.Unlock()
}

func TestReconcileLeavesOtherAppContainersUntouched(t *testing.T) {
	f := newFakeDocker()
	// Another app "other" pre-exists with a running container.
	if _, err := f.StartService(context.Background(), runtime.ServiceSpec{
		App:       "other",
		Name:      "svc.js",
		SourceRef: "svc.js", Port: 80, Image: "img-other",
	}, 0); err != nil {
		t.Fatalf("start other: %v", err)
	}

	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile fn: %v", err)
	}
	// "other"'s container is untouched.
	if got := f.runningCount("other", "svc.js"); got != 1 {
		t.Fatalf("other running = %d, want 1 (untouched)", got)
	}
	if got := f.countForApp("other"); got != 1 {
		t.Fatalf("other count = %d, want 1", got)
	}
}

func TestReconcileStopFailureDoesNotAbort(t *testing.T) {
	// A Stop failure is surfaced but convergence of the rest still proceeds.
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})

	// Inject a running container for a service that will be REMOVED from the
	// template, and make stopping that exact id fail.
	f.mu.Lock()
	f.ctrs["id-1"] = &fakeContainer{id: "id-1", appName: "fn", entrypoint: "old.js", image: "img-1", port: 80, replica: 0, state: container.StateRunning}
	f.mu.Unlock()
	f.failStopFor = "id-1"

	_, err := reconcile(t, f, "fn", tmpl, "img-1")
	if err == nil {
		t.Fatal("expected an error surfaced from the failing stop")
	}
	if !strings.Contains(err.Error(), "stop failed") {
		t.Fatalf("unexpected error: %v", err)
	}
	// service.js still converges (started), the failed stop container remains
	// but convergence of the non-failing work proceeded.
	if got := f.runningCount("fn", "service.js"); got != 1 {
		t.Fatalf("service.js running = %d, want 1 (convergence proceeds despite stop failure)", got)
	}
}

func TestRemoveAll(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 2})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := f.runningCount("fn", "service.js"); got != 2 {
		t.Fatalf("running = %d, want 2", got)
	}

	RemoveAll(context.Background(), f, "fn", testutil.DiscardLogger())
	if got := f.countForApp("fn"); got != 0 {
		t.Fatalf("count after RemoveAll = %d, want 0", got)
	}
}

func TestSweepOrphans(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "live", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile live: %v", err)
	}
	if _, err := f.StartService(context.Background(), runtime.ServiceSpec{
		App:       "ghost",
		Name:      "svc.js",
		SourceRef: "svc.js", Port: 80, Image: "img-ghost",
	}, 0); err != nil {
		t.Fatalf("start ghost: %v", err)
	}

	c := NewServiceReconciler(f, nil, testutil.DiscardLogger(), testReconcileTimeout)
	c.SweepOrphans(context.Background(), map[string]bool{"live": true})

	if got := f.runningCount("live", "service.js"); got != 1 {
		t.Fatalf("live running = %d, want 1 (untouched)", got)
	}
	if got := f.countForApp("ghost"); got != 0 {
		t.Fatalf("ghost count = %d, want 0 (orphaned)", got)
	}
}

// TestDiscoverOrphanContainersFiltersLiveAppsAndStopsNothing pins the split
// discovery half: it returns exactly the containers whose app is NOT live (the
// historical app-live predicate) and stops nothing — the caller decides removal
// after its ownership proof.
func TestDiscoverOrphanContainersFiltersLiveAppsAndStopsNothing(t *testing.T) {
	f := newFakeDocker()
	seed := func(id, appName string) {
		f.ctrs[id] = &fakeContainer{
			id: id, appName: appName, entrypoint: "svc.js", image: "img-1",
			port: 80, state: container.StateRunning,
		}
	}
	seed("live-1", "live")
	seed("ghost-b", "ghost")
	seed("ghost-a", "ghost")

	c := NewServiceReconciler(f, nil, testutil.DiscardLogger(), testReconcileTimeout)
	stale, err := c.DiscoverOrphanContainers(context.Background(), map[string]bool{"live": true})
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	ids := make([]string, 0, len(stale))
	for _, sc := range stale {
		ids = append(ids, sc.ID)
	}
	sort.Strings(ids)
	if len(ids) != 2 || ids[0] != "ghost-a" || ids[1] != "ghost-b" {
		t.Fatalf("discovered %v, want the two ghost containers only", ids)
	}
	if len(f.stops) != 0 {
		t.Fatalf("discovery stopped %v, want none (discovery must not remove)", f.stops)
	}
	if got := f.countForApp("live"); got != 1 {
		t.Fatalf("live count = %d, want 1 (untouched)", got)
	}
}

// TestRemoveOrphanContainersRemovesCapturedOnlyAndPreservesReplacement pins the
// property the snapshot-before-proof ordering relies on: removal stops exactly
// the captured containers and a container created AFTER the snapshot (a
// replacement owner's container, or one a concurrent reconcile left) survives
// untouched because removal never re-lists the daemon.
func TestRemoveOrphanContainersRemovesCapturedOnlyAndPreservesReplacement(t *testing.T) {
	f := newFakeDocker()
	for _, id := range []string{"ghost-a", "ghost-b"} {
		f.ctrs[id] = &fakeContainer{
			id: id, appName: "ghost", entrypoint: "svc.js", image: "img-1",
			port: 80, state: container.StateRunning,
		}
	}
	c := NewServiceReconciler(f, nil, testutil.DiscardLogger(), testReconcileTimeout)

	stale, err := c.DiscoverOrphanContainers(context.Background(), map[string]bool{"live": true})
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(stale) != 2 {
		t.Fatalf("discovered %+v, want 2", stale)
	}

	// A NEW orphan appears after the snapshot. Removal must not touch it: it was
	// not in the captured set, and removal must not re-list.
	f.ctrs["late"] = &fakeContainer{
		id: "late", appName: "ghost", entrypoint: "svc.js", image: "img-1",
		port: 80, state: container.StateRunning,
	}

	if err := c.RemoveOrphanContainers(context.Background(), stale); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if got := len(f.stops); got != 2 {
		t.Fatalf("stops = %v, want exactly the two captured containers", f.stops)
	}
	f.mu.Lock()
	_, alive := f.ctrs["late"]
	f.mu.Unlock()
	if !alive {
		t.Fatal("a container created after the snapshot must survive (removal must not re-list)")
	}
}

func TestBuildEnvOrdering(t *testing.T) {
	tmpl := &app.Template{
		Runtime: "nodejs24.x",
		Env:     map[string]string{"A": "template", "PORT": "9999"}, // PORT override attempt
		Secrets: map[string]app.SecretRef{"SECRET": "my-secret"},
	}
	provider := &fakeSecretResolver{values: map[string]string{"my-secret": "s3cr3t"}}

	env, err := BuildEnv(context.Background(), tmpl, 3000, []string{"PREPARED=1"}, provider)
	if err != nil {
		t.Fatalf("build env: %v", err)
	}
	want := []string{"PREPARED=1", "A=template", "PORT=9999", "SECRET=s3cr3t", "PORT=3000"}
	if len(env) != len(want) {
		t.Fatalf("env = %v, want %v", env, want)
	}
	for i := range want {
		if env[i] != want[i] {
			t.Fatalf("env[%d] = %q, want %q (full: %v)", i, env[i], want[i], env)
		}
	}
}

// TestBuildEnvForwardsFolderSecretRefVerbatim pins that service env building
// forwards a folder-qualified template reference to the resolver unchanged —
// folder segments included. Folder interpretation belongs to the provider
// (Infisical); the reconciler is a pass-through, exactly like the runner.
func TestBuildEnvForwardsFolderSecretRefVerbatim(t *testing.T) {
	const ref = "team/api-token"
	tmpl := &app.Template{
		Runtime: "nodejs24.x",
		Secrets: map[string]app.SecretRef{"SECRET": ref},
	}
	provider := &fakeSecretResolver{values: map[string]string{ref: "s3cr3t"}}

	env, err := BuildEnv(context.Background(), tmpl, 3000, nil, provider)
	if err != nil {
		t.Fatalf("build env: %v", err)
	}
	found := false
	for _, kv := range env {
		if kv == "SECRET=s3cr3t" {
			found = true
		}
	}
	if !found {
		t.Fatalf("env = %v, want SECRET resolved from the folder reference", env)
	}
	if seen := provider.resolvedNames(); len(seen) != 1 || seen[0] != ref {
		t.Fatalf("resolver saw %v, want exactly [%q] verbatim", seen, ref)
	}
}

func TestBuildEnvMissingProviderErrors(t *testing.T) {
	tmpl := &app.Template{
		Runtime: "nodejs24.x",
		Secrets: map[string]app.SecretRef{"SECRET": "my-secret"},
	}
	_, err := BuildEnv(context.Background(), tmpl, 3000, nil, nil)
	if err == nil {
		t.Fatal("expected an error when a secret is referenced but no provider is configured")
	}
}

// reconcileEnv runs Reconcile with a secret resolver and prepared env, for the
// env/secret staleness tests.
func reconcileEnv(t *testing.T, d Docker, fn string, tmpl *app.Template, image string, preparedEnv []string, secrets SecretResolver) (bool, error) {
	t.Helper()
	return Reconcile(context.Background(), testReconcileTimeout, d, fn, tmpl, image, preparedEnv, nil, secrets, routing.HostOverride{}, testutil.DiscardLogger())
}

// TestReconcileEnvChangeReplacesContainer: changing a template env value on an
// `image` source (whose image reference is unchanged) leaves the running
// container's environment stale, so it must be replaced. This is the core
// regression the relay.environment label exists to catch.
func TestReconcileEnvChangeReplacesContainer(t *testing.T) {
	f := newFakeDocker()
	start := serviceTemplate("", app.Service{Name: "ghcr.io/acme/api:1.2", Image: "ghcr.io/acme/api:1.2", Port: 8080, Replicas: 1})
	start.Env = map[string]string{"MODE": "a"}
	if _, err := reconcile(t, f, "fn", start, ""); err != nil {
		t.Fatalf("reconcile env=a: %v", err)
	}
	c := f.lastStartedFor("fn", "ghcr.io/acme/api:1.2")
	if c == nil || c.environmentFingerprint != runtime.EnvironmentFingerprint([]string{"MODE=a", "PORT=8080"}) {
		t.Fatalf("started container = %+v, want the env=a effective environment fingerprint", c)
	}

	// Same image reference, changed env value -> stale by environment fingerprint.
	changed := serviceTemplate("", app.Service{Name: "ghcr.io/acme/api:1.2", Image: "ghcr.io/acme/api:1.2", Port: 8080, Replicas: 1})
	changed.Env = map[string]string{"MODE": "b"}
	if _, err := reconcile(t, f, "fn", changed, ""); err != nil {
		t.Fatalf("reconcile env=b: %v", err)
	}
	if len(f.stops) != 1 {
		t.Fatalf("stops = %v, want the env-stale container replaced", f.stops)
	}
	c = f.lastStartedFor("fn", "ghcr.io/acme/api:1.2")
	if c == nil || c.environmentFingerprint != runtime.EnvironmentFingerprint([]string{"MODE=b", "PORT=8080"}) {
		t.Fatalf("replacement = %+v, want the env=b effective environment fingerprint", c)
	}
}

// TestReconcileEnvRemovedReplacesContainer: removing a template env makes the
// previous container stale (the desired effective env shrank), so it is replaced.
func TestReconcileEnvRemovedReplacesContainer(t *testing.T) {
	f := newFakeDocker()
	withEnv := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	withEnv.Env = map[string]string{"FEATURE": "on"}
	if _, err := reconcile(t, f, "fn", withEnv, "img-1"); err != nil {
		t.Fatalf("reconcile with env: %v", err)
	}

	withoutEnv := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "fn", withoutEnv, "img-1"); err != nil {
		t.Fatalf("reconcile without env: %v", err)
	}
	if len(f.stops) != 1 {
		t.Fatalf("stops = %v, want the container replaced when an env was removed", f.stops)
	}
	c := f.lastStartedFor("fn", "service.js")
	if c == nil || c.environmentFingerprint != runtime.EnvironmentFingerprint([]string{"PORT=80"}) {
		t.Fatalf("replacement = %+v, want the env-less effective environment fingerprint", c)
	}
}

// TestReconcileSecretRotationReplacesContainer: rotating a secret's VALUE (with
// an unchanged template and image, so the source fingerprint is unchanged) must
// replace the persistent container, because a long-lived container would
// otherwise serve the old secret forever. This is the behavior the per-invocation
// secret path gives event containers but the service path needs a container
// replacement for.
func TestReconcileSecretRotationReplacesContainer(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("", app.Service{Name: "ghcr.io/acme/api:1.2", Image: "ghcr.io/acme/api:1.2", Port: 8080, Replicas: 1})
	tmpl.Secrets = map[string]app.SecretRef{"TOKEN": "api-token"}

	provider := &fakeSecretResolver{values: map[string]string{"api-token": "v1"}}
	if _, err := reconcileEnv(t, f, "fn", tmpl, "", nil, provider); err != nil {
		t.Fatalf("reconcile v1: %v", err)
	}
	first := f.lastStartedFor("fn", "ghcr.io/acme/api:1.2")
	if first == nil {
		t.Fatal("no started container")
	}
	// The secret VALUE never appears in a label; only the digest does.
	for k, v := range first.labels {
		if strings.Contains(v, "v1") || strings.Contains(k, "TOKEN") {
			t.Fatalf("secret value/name leaked into label %q=%q", k, v)
		}
	}

	// Rotate the value: same template, same image, same fingerprint.
	provider.values["api-token"] = "v2"
	if _, err := reconcileEnv(t, f, "fn", tmpl, "", nil, provider); err != nil {
		t.Fatalf("reconcile v2: %v", err)
	}
	if len(f.stops) != 1 {
		t.Fatalf("stops = %v, want the secret-rotated container replaced", f.stops)
	}
	second := f.lastStartedFor("fn", "ghcr.io/acme/api:1.2")
	if second == nil {
		t.Fatal("no replacement container")
	}
	if second.environmentFingerprint == first.environmentFingerprint {
		t.Fatalf("environment fingerprint unchanged across secret rotation (%q); container would serve the old secret", second.environmentFingerprint)
	}
	if second.environmentFingerprint != runtime.EnvironmentFingerprint([]string{"TOKEN=v2", "PORT=8080"}) {
		t.Fatalf("replacement fingerprint = %q, want the v2 effective environment fingerprint", second.environmentFingerprint)
	}
}

// TestReconcileEnvUnchangedKeepsContainer: an unchanged effective env keeps the
// running container (no churn), pinning that the environment-fingerprint comparison is exact.
func TestReconcileEnvUnchangedKeepsContainer(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	tmpl.Env = map[string]string{"MODE": "stable"}
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	stopsSoFar := len(f.stops)
	changed, err := reconcile(t, f, "fn", tmpl, "img-1")
	if err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	if changed || len(f.stops) != stopsSoFar {
		t.Fatalf("an unchanged env must keep the container: changed=%v stops %d->%d", changed, stopsSoFar, len(f.stops))
	}
}

// TestReconcileLegacyContainerWithoutEnvironmentFingerprintReplaced: a running container with
// no relay.environment (created before the label existed, or otherwise unwritable)
// never matches a desired fingerprint, so it is replaced exactly once — the same
// missing-label semantics as relay.replica == -1.
func TestReconcileLegacyContainerWithoutEnvironmentFingerprintReplaced(t *testing.T) {
	f := newFakeDocker()
	f.ctrs["legacy-1"] = &fakeContainer{
		id: "legacy-1", appName: "fn", entrypoint: "service.js",
		image: "img-1", port: 80, replica: 0, state: container.StateRunning,
		// No environmentFingerprint: a pre-label container.
	}
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(f.stops) != 1 || f.stops[0] != "legacy-1" {
		t.Fatalf("stops = %v, want [legacy-1] (an unlabeled environment fingerprint is always stale)", f.stops)
	}
	if got := f.runningCount("fn", "service.js"); got != 1 {
		t.Fatalf("running = %d, want 1 (replacement started)", got)
	}
	c := f.lastStartedFor("fn", "service.js")
	if c == nil || c.environmentFingerprint != serviceEnvironmentFingerprint(80) {
		t.Fatalf("replacement = %+v, want a stamped environment fingerprint", c)
	}
}

// TestReconcileImageSourceEnvChangeReplaces: the env/secret comparison is
// source-agnostic — an `image` source (whose resolved image reference is
// unchanged by an env edit) is replaced on an env change.
func TestReconcileImageSourceEnvChangeReplaces(t *testing.T) {
	f := newFakeDocker()
	start := serviceTemplate("", app.Service{Name: "ghcr.io/acme/api:1.2", Image: "ghcr.io/acme/api:1.2", Port: 3000, Replicas: 1})
	start.Env = map[string]string{"MODE": "a"}
	if _, err := reconcile(t, f, "fn", start, ""); err != nil {
		t.Fatalf("reconcile env=a: %v", err)
	}

	changed := serviceTemplate("", app.Service{Name: "ghcr.io/acme/api:1.2", Image: "ghcr.io/acme/api:1.2", Port: 3000, Replicas: 1})
	changed.Env = map[string]string{"MODE": "b"}
	if _, err := reconcile(t, f, "fn", changed, ""); err != nil {
		t.Fatalf("reconcile env=b: %v", err)
	}
	if len(f.stops) != 1 {
		t.Fatalf("stops = %v, want the image-source env-stale container replaced", f.stops)
	}
	c := f.lastStartedFor("fn", "ghcr.io/acme/api:1.2")
	if c == nil || c.environmentFingerprint != runtime.EnvironmentFingerprint([]string{"MODE=b", "PORT=3000"}) {
		t.Fatalf("replacement = %+v, want the env=b effective environment fingerprint", c)
	}
}

type fakeSecretResolver struct {
	mu     sync.Mutex
	values map[string]string
	seen   []string
}

func (f *fakeSecretResolver) Resolve(_ context.Context, name string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen = append(f.seen, name)
	v, ok := f.values[name]
	if !ok {
		return "", fmt.Errorf("secret %q not found", name)
	}
	return v, nil
}

// resolvedNames returns every reference this resolver was asked for, in call
// order, verbatim.
func (f *fakeSecretResolver) resolvedNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.seen...)
}

// A template that removed its services (desired = empty) converges any leftover
// containers away. This is the startup path for services removed while Relay
// was down: the reconciler takes the skip path (fingerprint re-seeded), so the
// startup Apply — not the reconciler — must do this cleanup.
func TestReconcileEmptyDesiredRemovesLeftovers(t *testing.T) {
	f := newFakeDocker()
	// Two leftovers from a previous boot: one for a removed service, one for a
	// app that no longer declares any services at all.
	f.ctrs["leftover-1"] = &fakeContainer{id: "leftover-1", appName: "fn", entrypoint: "service.js", image: "img-old", port: 80, replica: 0, state: container.StateRunning}
	f.ctrs["leftover-2"] = &fakeContainer{id: "leftover-2", appName: "fn", entrypoint: "other.js", image: "img-old", port: 3000, replica: 0, state: container.StateRunning}

	tmpl := serviceTemplate("nodejs24.x") // no services
	if _, err := reconcile(t, f, "fn", tmpl, "img-new"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := f.countForApp("fn"); got != 0 {
		t.Fatalf("leftover containers = %d, want 0", got)
	}
}

// A reconcile whose service source cannot be resolved (here an entrypoint under
// an unsupported runtime) reports the failure and PRESERVES the existing
// containers: resolution happens before any container action, so a service that
// cannot produce a runnable image is never torn down for nothing.
func TestReconcileUnsupportedRuntimePreservesContainersAndFails(t *testing.T) {
	f := newFakeDocker()
	f.ctrs["keep-1"] = &fakeContainer{id: "keep-1", appName: "fn", entrypoint: "service.js", image: "img-old", port: 80, replica: 0, state: container.StateRunning}

	// An unsupported runtime makes ServiceEntry fail for any entrypoint.
	tmpl := serviceTemplate("rust", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	_, err := reconcile(t, f, "fn", tmpl, "img-new")
	if err == nil {
		t.Fatal("expected an error for the unresolvable entrypoint (unsupported runtime)")
	}
	if !strings.Contains(err.Error(), "unsupported runtime") {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := f.countForApp("fn"); got != 1 {
		t.Fatalf("existing containers must be preserved on a resolve failure, got %d", got)
	}
	if len(f.stops) != 0 {
		t.Fatalf("stops = %v, want none on a resolve failure", f.stops)
	}
}

// A nested entrypoint (a relative path inside the application directory)
// resolves via ServiceEntry and starts replicas with the correct launch path.
func TestReconcileNestedEntrypointResolvesAndStarts(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "app/service.js", Entrypoint: "app/service.js", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := f.runningCount("fn", "app/service.js"); got != 1 {
		t.Fatalf("running = %d, want 1", got)
	}
	// The started spec's Entry must be the /app-anchored nested launch path.
	f.mu.Lock()
	defer f.mu.Unlock()
	var started []string
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "app/service.js" {
			started = c.entry
		}
	}
	if len(started) != 2 || started[0] != "node" || started[1] != "/app/app/service.js" {
		t.Fatalf("entry = %v, want [node /app/app/service.js]", started)
	}
}

// A python3.14 service entrypoint resolves to module execution (python -m), and
// replicas start with that launch path.
func TestReconcilePythonServiceStartsWithModuleExecution(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("python3.14", app.Service{Name: "app/main.py", Entrypoint: "app/main.py", Port: 8000, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, "img-1"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := f.runningCount("fn", "app/main.py"); got != 1 {
		t.Fatalf("running = %d, want 1", got)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var started []string
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "app/main.py" {
			started = c.entry
		}
	}
	if len(started) != 3 || started[0] != "python" || started[1] != "-m" || started[2] != "app.main" {
		t.Fatalf("entry = %v, want [python -m app.main]", started)
	}
}

// A python service whose entrypoint is not a .py importable module cannot
// resolve its source (python.ServiceCommand errors): reconcile reports the
// failure, preserves existing containers, and never starts replicas.
func TestReconcilePythonNonPyEntrypointPreservesAndFails(t *testing.T) {
	f := newFakeDocker()
	f.ctrs["keep-1"] = &fakeContainer{id: "keep-1", appName: "fn", entrypoint: "app/main.js", image: "img-old", port: 8000, replica: 0, state: container.StateRunning}

	tmpl := serviceTemplate("python3.14", app.Service{Name: "app/main.js", Entrypoint: "app/main.js", Port: 8000, Replicas: 1})
	_, err := reconcile(t, f, "fn", tmpl, "img-new")
	if err == nil {
		t.Fatal("expected an error for the unresolvable python entrypoint")
	}
	if !strings.Contains(err.Error(), "python services require a .py") {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := f.countForApp("fn"); got != 1 {
		t.Fatalf("existing containers must be preserved on a resolve failure, got %d", got)
	}
	// The preserved container is the pre-existing one (never a fresh start for
	// the unresolvable source) and is still running.
	if got := f.runningCount("fn", "app/main.js"); got != 1 {
		t.Fatalf("preserved container must still run, got %d running", got)
	}
	if len(f.resolveCalls) != 1 || f.resolveCalls[0] != "app/main.js" {
		t.Fatalf("resolve calls = %v, want a single resolution attempt", f.resolveCalls)
	}
}

// TestReconcileUnchangedIsNoOp: a fully-converged state (one running container
// with the correct image, port, and replica label) is a pass that performs NO
// convergence action — it returns (false, nil) and stops/starts nothing.
func TestReconcileUnchangedIsNoOp(t *testing.T) {
	f := newFakeDocker()
	f.ctrs["id-1"] = &fakeContainer{
		id: "id-1", appName: "fn", entrypoint: "service.js",
		image: "img-1", port: 80, replica: 0, state: container.StateRunning,
		environmentFingerprint: serviceEnvironmentFingerprint(80), resources: serviceResources(),
	}
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})

	changed, err := reconcile(t, f, "fn", tmpl, "img-1")
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if changed {
		t.Fatalf("changed = true, want false (already converged)")
	}
	if len(f.stops) != 0 {
		t.Fatalf("stops = %v, want none for a no-op", f.stops)
	}
	if got := f.runningCount("fn", "service.js"); got != 1 {
		t.Fatalf("running = %d, want 1 (untouched)", got)
	}
}

// TestServiceReconcilerAdoptsConvergedContainerSameID pins the captured
// service-container audit finding: the service reconciler is label-derived and
// deliberately NOT process- or nodeID-scoped, so a FRESH reconciler standing
// in for a replacement incarnation that reuses NODE_ID ADOPTS a running,
// label-converged service container in place — the SAME physical Docker id, with
// no new start and no stop. This is why the shutdown service cleanup cannot rely
// on "a replacement only ever creates NEW ids" and instead gates removal on the
// fail-closed ownership proof (see guardIdentitySnapshotCleanup).
func TestServiceReconcilerAdoptsConvergedContainerSameID(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})
	logger := testutil.DiscardLogger()

	// Incarnation A converges one replica onto an empty daemon: id-1.
	a := NewServiceReconciler(f, nil, logger, testReconcileTimeout)
	if result := a.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil); result.Err != nil {
		t.Fatalf("incarnation A apply: %v", result.Err)
	}
	if _, ok := f.containerByID("id-1"); !ok {
		t.Fatal("incarnation A must have created id-1")
	}

	// Incarnation B reuses the same NODE_ID with a FRESH reconciler (empty
	// source-apply tracker). It must retain the converged, running id-1 in place.
	b := NewServiceReconciler(f, nil, logger, testReconcileTimeout)
	if result := b.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil); result.Err != nil {
		t.Fatalf("incarnation B apply: %v", result.Err)
	}
	if _, ok := f.containerByID("id-1"); !ok {
		t.Fatal("incarnation B must retain id-1 (adopted in place, not recreated)")
	}
	if _, ok := f.containerByID("id-2"); ok {
		t.Fatal("incarnation B started a NEW container (id-2); it must adopt id-1 in place")
	}
	if got := len(f.stops); got != 0 {
		t.Fatalf("stops = %v, want none (the adopted container is not replaced)", f.stops)
	}
	if got := f.runningCount("fn", "service.js"); got != 1 {
		t.Fatalf("running = %d, want 1", got)
	}
}

// TestReconcileListErrorSurfaces verifies a ServiceContainerList failure is
// surfaced (and no convergence action is attempted): without a listing the
// running set is unknowable, so Reconcile must not guess.
func TestReconcileListErrorSurfaces(t *testing.T) {
	d := &listErrDocker{err: fmt.Errorf("daemon down")}
	changed, err := reconcile(t, d, "fn", serviceTemplate("nodejs24.x"), "img-1")
	if err == nil {
		t.Fatal("expected the list error to surface")
	}
	if !strings.Contains(err.Error(), "list containers") {
		t.Fatalf("unexpected error: %v", err)
	}
	if changed {
		t.Fatal("changed = true on a list failure, want false")
	}
}

// listErrDocker is a Docker whose ServiceContainerList always fails.
type listErrDocker struct{ err error }

func (d *listErrDocker) ResolveServiceImage(
	_ context.Context, _ string, tmpl *app.Template, svc app.Service, appImage string,
) (runtime.ServiceImage, error) {
	entry, err := runtime.ServiceEntry(tmpl.Runtime, svc.Entrypoint)
	if err != nil {
		return runtime.ServiceImage{}, err
	}
	return runtime.ServiceImage{Ref: appImage, Entry: entry}, nil
}
func (d *listErrDocker) StartService(context.Context, runtime.ServiceSpec, int) (string, error) {
	return "", nil
}
func (d *listErrDocker) ServiceContainerList(context.Context) ([]runtime.ServiceContainer, error) {
	return nil, d.err
}
func (d *listErrDocker) StopServiceContainers(context.Context, []runtime.ServiceContainer) error {
	return nil
}
func (d *listErrDocker) RemoveAppServiceContainers(context.Context, string) (int, error) {
	return 0, nil
}
func (d *listErrDocker) NetworkExists(context.Context, string) (bool, error) { return true, nil }

// TestReconcileStartServiceFailureContinues verifies a StartService failure for
// one replica is reported while the remaining desired replicas are still
// attempted (fail() records the first error without aborting the loop).
func TestReconcileStartServiceFailureContinues(t *testing.T) {
	f := &startFailDocker{failReplica: 0}
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 2})

	_, err := reconcile(t, f, "fn", tmpl, "img-1")
	if err == nil {
		t.Fatal("expected the StartService failure to surface")
	}
	if !strings.Contains(err.Error(), "replica 0") {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := f.started; len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Fatalf("started replicas = %v, want [0 1] (replica 0 failed, replica 1 still attempted)", got)
	}
}

// startFailDocker records StartService attempts and fails one replica slot.
type startFailDocker struct {
	failReplica int
	started     []int
}

func (d *startFailDocker) ResolveServiceImage(
	_ context.Context, _ string, tmpl *app.Template, svc app.Service, appImage string,
) (runtime.ServiceImage, error) {
	entry, err := runtime.ServiceEntry(tmpl.Runtime, svc.Entrypoint)
	if err != nil {
		return runtime.ServiceImage{}, err
	}
	return runtime.ServiceImage{Ref: appImage, Entry: entry}, nil
}
func (d *startFailDocker) StartService(_ context.Context, _ runtime.ServiceSpec, replica int) (string, error) {
	d.started = append(d.started, replica)
	if replica == d.failReplica {
		return "", fmt.Errorf("start failed for replica %d", replica)
	}
	return "id", nil
}
func (d *startFailDocker) ServiceContainerList(context.Context) ([]runtime.ServiceContainer, error) {
	return nil, nil
}
func (d *startFailDocker) StopServiceContainers(context.Context, []runtime.ServiceContainer) error {
	return nil
}
func (d *startFailDocker) RemoveAppServiceContainers(context.Context, string) (int, error) {
	return 0, nil
}
func (d *startFailDocker) NetworkExists(context.Context, string) (bool, error) { return true, nil }

// captureLogger is a minimal in-memory slog writer used to assert the level and
// text of ServiceReconciler.ApplyResult's summary lines. ApplyResult (and
// Reconcile) run synchronously in this test, so a plain strings.Builder is safe.
type captureLogger struct{ buf strings.Builder }

func (c *captureLogger) Write(p []byte) (int, error) { return c.buf.Write(p) }

func (c *captureLogger) String() string { return c.buf.String() }

// TestApplyNoOpLogsDebugNotInfo: applying a converged state logs "Service:
// unchanged" at Debug and never the Info "Service: reconciled" — neither the
// first nor a repeated (idempotent) pass.
func TestApplyNoOpLogsDebugNotInfo(t *testing.T) {
	f := newFakeDocker()
	f.ctrs["id-1"] = &fakeContainer{
		id: "id-1", appName: "fn", entrypoint: "service.js",
		image: "img-1", port: 80, replica: 0, state: container.StateRunning,
		environmentFingerprint: serviceEnvironmentFingerprint(80), resources: serviceResources(),
	}
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})

	logger, capture := newCaptureLogger(slog.LevelDebug)
	c := NewServiceReconciler(f, nil, logger, testReconcileTimeout)

	c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil)
	c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil) // idempotent second pass

	out := capture.String()
	if !strings.Contains(out, "Service: unchanged") {
		t.Fatalf("expected no-op Apply to log \"Service: unchanged\", got:\n%s", out)
	}
	if !strings.Contains(out, "level=DEBUG") {
		t.Fatalf("expected the no-op pass at DEBUG level, got:\n%s", out)
	}
	if strings.Contains(out, "Service: reconciled") {
		t.Fatalf("no-op Apply must not log the Info \"Service: reconciled\" line, got:\n%s", out)
	}
}

// TestApplyChangedLogsInfo: a missing replica triggers a start, so Apply logs
// the Info "Service: reconciled" line (and performs the change).
func TestApplyChangedLogsInfo(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})

	logger, capture := newCaptureLogger(slog.LevelInfo)
	c := NewServiceReconciler(f, nil, logger, testReconcileTimeout)
	c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil)

	out := capture.String()
	if !strings.Contains(out, "Service: reconciled") {
		t.Fatalf("expected the changed Apply to log Info \"Service: reconciled\", got:\n%s", out)
	}
	if got := f.runningCount("fn", "service.js"); got != 1 {
		t.Fatalf("running = %d, want 1 (the start happened)", got)
	}
}

// TestApplyChangedStaleReplacement: a stale container (wrong image) is replaced
// on Apply, which logs Info and stops the old / starts the new with the desired
// image.
func TestApplyChangedStaleReplacement(t *testing.T) {
	f := newFakeDocker()
	f.ctrs["old-1"] = &fakeContainer{
		id: "old-1", appName: "fn", entrypoint: "service.js",
		image: "img-old", port: 80, replica: 0, state: container.StateRunning,
	}
	tmpl := serviceTemplate("nodejs24.x", app.Service{Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1})

	logger, capture := newCaptureLogger(slog.LevelInfo)
	c := NewServiceReconciler(f, nil, logger, testReconcileTimeout)
	c.ApplyResult(context.Background(), "fn", tmpl, "img-new", nil, nil)

	out := capture.String()
	if !strings.Contains(out, "Service: reconciled") {
		t.Fatalf("expected the stale-replacement Apply to log Info, got:\n%s", out)
	}
	if len(f.stops) != 1 || f.stops[0] != "old-1" {
		t.Fatalf("stops = %v, want [old-1]", f.stops)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var running *fakeContainer
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.entrypoint == "service.js" && c.state == container.StateRunning {
			running = c
		}
	}
	if running == nil {
		t.Fatal("no running container after stale replacement")
	}
	if running.image != "img-new" {
		t.Fatalf("started image = %q, want img-new (the desired image)", running.image)
	}
}

// TestApplyErrorLogsWarn: a stop failure makes Apply log the Warn
// "Service: reconciled with errors" line.
func TestApplyErrorLogsWarn(t *testing.T) {
	f := newFakeDocker()
	f.mu.Lock()
	f.ctrs["id-1"] = &fakeContainer{
		id: "id-1", appName: "fn", entrypoint: "old.js",
		image: "img-1", port: 80, replica: 0, state: container.StateRunning,
	}
	f.mu.Unlock()
	f.failStopFor = "id-1"
	tmpl := serviceTemplate("nodejs24.x")

	logger, capture := newCaptureLogger(slog.LevelWarn)
	c := NewServiceReconciler(f, nil, logger, testReconcileTimeout)
	c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil)

	out := capture.String()
	if !strings.Contains(out, "Service: reconciled with errors") {
		t.Fatalf("expected the failing Apply to log Warn, got:\n%s", out)
	}
	if !strings.Contains(out, "level=WARN") {
		t.Fatalf("expected the failing pass at WARN level, got:\n%s", out)
	}
}

// newCaptureLogger builds a slog.Logger (at the given level) writing into a
// captureLogger, and returns both.
func newCaptureLogger(level slog.Level) (*slog.Logger, *captureLogger) {
	c := &captureLogger{}
	h := slog.NewTextHandler(c, &slog.HandlerOptions{Level: level})
	return slog.New(h), c
}

// An image-source service starts with the external reference and its content ID,
// and no entrypoint override, so the image's own ENTRYPOINT/CMD is preserved.
func TestReconcileImageServiceStartPreservesImageEntrypoint(t *testing.T) {
	f := newFakeDocker()
	f.resolvedImages["ghcr.io/acme/api:1.2"] = "sha256:cafe"
	tmpl := serviceTemplate("", app.Service{Name: "ghcr.io/acme/api:1.2", Image: "ghcr.io/acme/api:1.2", Port: 8080, Replicas: 1})

	if _, err := reconcile(t, f, "fn", tmpl, ""); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	c := f.lastStartedFor("fn", "ghcr.io/acme/api:1.2")
	if c == nil {
		t.Fatal("no started container for the image service")
	}
	if c.image != "ghcr.io/acme/api:1.2" || c.imageID != "sha256:cafe" {
		t.Fatalf("image/imageID = %q/%q, want the external ref and its content id", c.image, c.imageID)
	}
	if c.entry != nil {
		t.Fatalf("entry = %v, want nil (preserve image ENTRYPOINT/CMD)", c.entry)
	}
}

// A changed external image CONTENT (a moved tag) replaces the running container,
// even though the image reference string is unchanged.
func TestReconcileImageContentChangeReplacesContainer(t *testing.T) {
	f := newFakeDocker()
	tmpl := serviceTemplate("", app.Service{Name: "ghcr.io/acme/api:latest", Image: "ghcr.io/acme/api:latest", Port: 8080, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, ""); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	first := f.lastStartedFor("fn", "ghcr.io/acme/api:latest")
	if first == nil || first.imageID != "ghcr.io/acme/api:latest-id" {
		t.Fatalf("first container = %+v", first)
	}

	// The tag now points at different bytes.
	f.mu.Lock()
	f.resolvedImages["ghcr.io/acme/api:latest"] = "sha256:moved"
	f.mu.Unlock()
	if _, err := reconcile(t, f, "fn", tmpl, ""); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	f.mu.Lock()
	var running []*fakeContainer
	for _, c := range f.ctrs {
		if c.appName == "fn" && c.state == container.StateRunning {
			running = append(running, c)
		}
	}
	f.mu.Unlock()
	if len(running) != 1 {
		t.Fatalf("running = %d, want 1", len(running))
	}
	if running[0].imageID != "sha256:moved" {
		t.Fatalf("running imageID = %q, want the moved content id", running[0].imageID)
	}
	if len(f.stops) == 0 {
		t.Fatal("expected the content-changed container to be stopped/replaced")
	}
}

// A pull resolution failure preserves the existing healthy container: it is
// neither stopped nor replaced, and the error surfaces.
func TestReconcileResolveFailurePreservesHealthyContainer(t *testing.T) {
	f := newFakeDocker()
	f.mu.Lock()
	f.resolvedImages["ghcr.io/acme/api:1.2"] = "sha256:cafe"
	f.mu.Unlock()
	tmpl := serviceTemplate("", app.Service{Name: "ghcr.io/acme/api:1.2", Image: "ghcr.io/acme/api:1.2", Port: 8080, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, ""); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	before := f.runningCount("fn", "ghcr.io/acme/api:1.2")
	if before != 1 {
		t.Fatalf("running after first reconcile = %d, want 1", before)
	}

	// The registry is now unreachable.
	f.mu.Lock()
	f.resolveErr["ghcr.io/acme/api:1.2"] = fmt.Errorf("pull failed: registry down")
	f.mu.Unlock()
	_, err := reconcile(t, f, "fn", tmpl, "")
	if err == nil || !strings.Contains(err.Error(), "registry down") {
		t.Fatalf("err = %v, want the resolve failure surfaced", err)
	}
	if got := f.runningCount("fn", "ghcr.io/acme/api:1.2"); got != 1 {
		t.Fatalf("running after a resolve failure = %d, want 1 (preserved)", got)
	}
	if len(f.stops) != 0 {
		t.Fatalf("stops = %v, want none on a resolve failure", f.stops)
	}
}

// A removed service whose NAME is no longer in the template is
// stopped regardless of source kind.
func TestReconcileRemovedImageServiceStopped(t *testing.T) {
	f := newFakeDocker()
	if _, err := f.StartService(context.Background(), runtime.ServiceSpec{
		App:       "fn",
		Name:      "ghcr.io/acme/old:1",
		SourceRef: "ghcr.io/acme/old:1", Port: 80, Image: "ghcr.io/acme/old:1",
	}, 0); err != nil {
		t.Fatalf("seed old service: %v", err)
	}
	tmpl := serviceTemplate("", app.Service{Name: "ghcr.io/acme/new:1", Image: "ghcr.io/acme/new:1", Port: 80, Replicas: 1})
	if _, err := reconcile(t, f, "fn", tmpl, ""); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if f.runningCount("fn", "ghcr.io/acme/old:1") != 0 {
		t.Fatal("removed image service container should be stopped")
	}
}

// TestLowestUsableStalePrefersActuallyReady pins the safety-net preference: an
// explicitly unready running container must never be chosen over an actually
// ready stale container as the last-resort survivor. Unknown readiness (nil)
// keeps Docker's historical behavior.
func TestLowestUsableStalePrefersActuallyReady(t *testing.T) {
	ready := true
	unready := false
	stale := []runtime.ServiceContainer{
		{ID: "a-unready", State: container.StateRunning, Ready: &unready},
		{ID: "b-ready", State: container.StateRunning, Ready: &ready},
	}
	got, ok := lowestUsableStale(stale)
	if !ok || got.ID != "b-ready" {
		t.Fatalf("lowestUsableStale = %q, want the actually-ready b-ready", got.ID)
	}

	// With no ready candidate, a running-but-unready container remains the
	// last-resort survivor rather than leaving the service with nothing.
	got, ok = lowestUsableStale(stale[:1])
	if !ok || got.ID != "a-unready" {
		t.Fatalf("lowestUsableStale = %q, want the unready last-resort fallback", got.ID)
	}

	// Unknown readiness is Docker's historical behavior: a running container
	// is ready.
	unknown := []runtime.ServiceContainer{{ID: "c-unknown", State: container.StateRunning}}
	got, ok = lowestUsableStale(unknown)
	if !ok || got.ID != "c-unknown" {
		t.Fatalf("lowestUsableStale = %q, want the unknown-readiness container", got.ID)
	}
}
