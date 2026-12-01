//go:build !integration && !e2e

package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

// Unit tests for Manager.RegistryServiceEndpoints over the scripted daemon:
// the eligibility contract (committed marker, node scope, running, Relay
// healthcheck readiness, verified host binding on the expected address) runs
// through the production client call path without a real Docker daemon.

const registryTestNodeID = "registry-test-node"

// listedService is one service container in a scripted GET /containers/json
// response. The zero value of optional fields omits the corresponding label or
// summary field, which is how the tests express unbound, unlabeled, and
// health-absent containers.
type listedService struct {
	ID       string
	App      string
	Service  string
	Replica  int
	NodeID   string
	BindAddr string // relay.bind_addr; empty omits the label (no publication)
	Probe    bool   // carries Relay's relay.healthcheck label ("probe-v1")
	// HC, when set, stamps relay.healthcheck with an EXACT identity (a current
	// or stale probe generation), taking precedence over Probe.
	HC     string
	State  string // Docker's list-level state; empty defaults to "running"
	Port   int    // relay.port; zero defaults to 8080
	Health string // Docker's list-level health summary; empty omits it
}

func listedServiceJSON(t *testing.T, c listedService) string {
	t.Helper()
	if c.State == "" {
		c.State = "running"
	}
	if c.Port == 0 {
		c.Port = 8080
	}
	labels := map[string]string{
		labelType:    ContainerTypeService,
		labelApp:     c.App,
		labelService: c.Service,
		labelNodeID:  c.NodeID,
		labelPort:    strconv.Itoa(c.Port),
		labelReplica: strconv.Itoa(c.Replica),
	}
	if c.BindAddr != "" {
		labels[labelBindAddr] = c.BindAddr
	}
	if c.HC != "" {
		labels[labelHealthcheck] = c.HC
	} else if c.Probe {
		labels[labelHealthcheck] = "probe-v1"
	}
	item := map[string]any{
		"Id":     c.ID,
		"State":  c.State,
		"Labels": labels,
	}
	if c.Health != "" {
		item["Health"] = map[string]string{"Status": c.Health}
	}
	return marshalRegistryJSON(t, item)
}

func serviceListJSON(items ...string) string {
	return "[" + strings.Join(items, ",") + "]"
}

// registryInspectJSON renders one GET /containers/<id>/json body. An empty
// hostIP reports NO published binding for the service port.
func registryInspectJSON(
	t *testing.T, id, status, health string, port int, hostIP, hostPort string,
) string {
	t.Helper()
	state := map[string]any{"Status": status, "Running": status == "running"}
	if health != "" {
		state["Health"] = map[string]string{"Status": health}
	}
	portKey := fmt.Sprintf("%d/tcp", port)
	published := []map[string]string{}
	if hostIP != "" {
		published = append(published,
			map[string]string{"HostIp": hostIP, "HostPort": hostPort})
	}
	return marshalRegistryJSON(t, map[string]any{
		"Id":    id,
		"State": state,
		"Config": map[string]any{
			"ExposedPorts": map[string]any{portKey: map[string]any{}},
		},
		"NetworkSettings": map[string]any{
			"Ports": map[string]any{portKey: published},
		},
	})
}

func marshalRegistryJSON(t *testing.T, value any) string {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("render scripted daemon response: %v", err)
	}
	return string(data)
}

// committedMarkerVolume renders the committed/candidate marker volume one
// replica slot carries on the scripted daemon.
func committedMarkerVolume(
	appName, serviceName, nodeID string, replica int,
	containerID, generation string,
) scriptedVolume {
	return scriptedVolume{
		Name: fmt.Sprintf("relay-state-%s-%s-%d", appName, serviceName, replica),
		Labels: withLabels(
			strictStateLabels(appName, serviceName, nodeID, replica),
			map[string]string{
				labelCommitted:  containerID,
				labelGeneration: generation,
				labelUpdatedAt:  "2026-01-02T03:04:05.000000000Z",
			}),
	}
}

// Given one daemon carrying every eligibility combination, when the registry
// collects endpoints, then ONLY the committed, running, correctly bound
// replicas of THIS node are returned — ready under Relay's healthcheck, or
// simply running when Relay applied none (an image-declared HEALTHCHECK never
// changes the decision) — while candidate, missing-marker, unhealthy,
// stopped, unbound, wrong-bind, foreign-node, empty-generation, and
// stale-after-list containers are all omitted; the batch is sorted by
// (app, service, replica, container).
func TestRegistryServiceEndpointsFiltersToCommittedHealthyBoundReplicas(t *testing.T) {
	markers := []scriptedVolume{
		committedMarkerVolume("alpha", "web", registryTestNodeID, 0, "c1", "gen-c1"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 1, "c2", "gen-c2"),
		// c3's slot is committed to a DIFFERENT container: c3 is a candidate.
		committedMarkerVolume("alpha", "web", registryTestNodeID, 2, "c-other", "gen-x"),
		// A service Relay gave no healthcheck: running-is-ready.
		committedMarkerVolume("alpha", "static", registryTestNodeID, 0, "c13", "gen-c13"),
		committedMarkerVolume("alpha", "db", registryTestNodeID, 0, "c5", "gen-c5"),
		committedMarkerVolume("alpha", "files", registryTestNodeID, 0, "c6", "gen-c6"),
		committedMarkerVolume("alpha", "dns", registryTestNodeID, 0, "c7", "gen-c7"),
		committedMarkerVolume("alpha", "mail", registryTestNodeID, 0, "c8", "gen-c8"),
		// c10's marker names it but carries no generation identity.
		committedMarkerVolume("alpha", "cache", registryTestNodeID, 0, "c10", ""),
		committedMarkerVolume("alpha", "queue", registryTestNodeID, 0, "c11", "gen-c11"),
		committedMarkerVolume("alpha", "rpc", registryTestNodeID, 0, "c12", "gen-c12"),
		// c4's slot (alpha/web/3) has no marker at all.
	}

	// The eligible higher replica is listed FIRST to prove the batch is
	// sorted, not echoing list order.
	listed := []listedService{
		{ID: "c2", App: "alpha", Service: "web", Replica: 1,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
		{ID: "c1", App: "alpha", Service: "web", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
		// No Relay healthcheck and an image-declared HEALTHCHECK reporting
		// unhealthy: running-is-ready, so this replica is still eligible.
		{ID: "c13", App: "alpha", Service: "static", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Health: "unhealthy"},
		// Candidate: committed marker names another container.
		{ID: "c3", App: "alpha", Service: "web", Replica: 2,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
		// No marker for this slot.
		{ID: "c4", App: "alpha", Service: "web", Replica: 3,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
		// Relay's probe reports unhealthy.
		{ID: "c5", App: "alpha", Service: "db", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "unhealthy"},
		// Not running.
		{ID: "c6", App: "alpha", Service: "files", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, State: "exited"},
		// No host publication label at all.
		{ID: "c7", App: "alpha", Service: "dns", Replica: 0,
			NodeID: registryTestNodeID, Probe: true, Health: "healthy"},
		// Bound, but its inspect will show a different host IP.
		{ID: "c8", App: "alpha", Service: "mail", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
		// Another node's container.
		{ID: "c9", App: "alpha", Service: "foreign", Replica: 0,
			NodeID: "another-node", BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
		// Committed to itself but with an empty generation identity.
		{ID: "c10", App: "alpha", Service: "cache", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
		// List says healthy; its inspect will report the container exited.
		{ID: "c11", App: "alpha", Service: "queue", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
		// List says healthy; its inspect will report the probe turned unhealthy.
		{ID: "c12", App: "alpha", Service: "rpc", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Probe: true, Health: "healthy"},
	}
	items := make([]string, 0, len(listed))
	for _, ctr := range listed {
		items = append(items, listedServiceJSON(t, ctr))
	}

	routes := []dockerRoute{
		{method: http.MethodGet, path: "/containers/json",
			body: serviceListJSON(items...)},
		{method: http.MethodGet, path: "/volumes",
			body: volumeListJSON(t, markers)},
		{method: http.MethodGet, path: "/containers/c1/json",
			body: registryInspectJSON(
				t, "c1", "running", "healthy", 8080, "127.0.0.1", "49155")},
		{method: http.MethodGet, path: "/containers/c13/json",
			body: registryInspectJSON(
				t, "c13", "running", "unhealthy", 8080, "127.0.0.1", "49157")},
		{method: http.MethodGet, path: "/containers/c2/json",
			body: registryInspectJSON(
				t, "c2", "running", "healthy", 8080, "127.0.0.1", "49156")},
		// Bound on an address other than the expected bind address.
		{method: http.MethodGet, path: "/containers/c8/json",
			body: registryInspectJSON(
				t, "c8", "running", "healthy", 8080, "10.0.0.9", "49160")},
		// The list snapshot was stale: the container exited since listing.
		{method: http.MethodGet, path: "/containers/c11/json",
			body: registryInspectJSON(t, "c11", "exited", "", 8080, "", "")},
		// The probe turned unhealthy between listing and inspection.
		{method: http.MethodGet, path: "/containers/c12/json",
			body: registryInspectJSON(
				t, "c12", "running", "unhealthy", 8080, "127.0.0.1", "49162")},
	}
	m := &Manager{
		cli:    newScriptedDockerClient(t, routes...),
		log:    testutil.DiscardLogger(),
		nodeID: registryTestNodeID,
	}

	got, err := m.RegistryServiceEndpoints(context.Background(), "127.0.0.1", nil)
	if err != nil {
		t.Fatalf("RegistryServiceEndpoints: %v", err)
	}
	// Sorted by (app, service, replica, container): "static" precedes "web".
	if len(got) != 3 || got[0].ContainerID != "c13" ||
		got[1].ContainerID != "c1" || got[2].ContainerID != "c2" {
		ids := make([]string, len(got))
		for i, endpoint := range got {
			ids[i] = endpoint.ContainerID
		}
		t.Fatalf("endpoints = %v, want [c13 c1 c2] (eligible only, sorted by "+
			"app/service/replica/container)", ids)
	}

	noProbe := got[0]
	if noProbe.Service != "static" || noProbe.Generation != "gen-c13" ||
		noProbe.HostIP != "127.0.0.1" || noProbe.HostPort != 49157 {
		t.Fatalf("c13 endpoint = %+v, want the verified bound facts of the "+
			"probe-less running replica", noProbe)
	}

	first := got[1]
	if first.App != "alpha" || first.Service != "web" || first.Replica != 0 ||
		first.InternalPort != 8080 || first.Generation != "gen-c1" ||
		first.HostIP != "127.0.0.1" || first.HostPort != 49155 {
		t.Fatalf("c1 endpoint = %+v, want the verified bound facts", first)
	}
	if first.Labels == nil || first.Labels[labelNodeID] != registryTestNodeID ||
		first.Labels[labelBindAddr] != "127.0.0.1" {
		t.Fatalf("c1 labels = %v, want the container's full label set", first.Labels)
	}
	if second := got[2]; second.HostPort != 49156 ||
		second.Generation != "gen-c2" || second.Replica != 1 {
		t.Fatalf("c2 endpoint = %+v, want its own verified facts", second)
	}
}

// Given SERVICE_BIND_ADDR unset (empty expected bind address), when the
// registry collects, then it disables itself with no result and never reaches
// the Docker daemon.
func TestRegistryServiceEndpointsDisabledWithoutBind(t *testing.T) {
	var listCalls, volumeCalls int
	cli := newScriptedDockerClient(t,
		dockerRoute{method: http.MethodGet, path: "/containers/json",
			body: "[]", onMatch: func() { listCalls++ }},
		dockerRoute{method: http.MethodGet, path: "/volumes",
			body: `{"Volumes":[]}`, onMatch: func() { volumeCalls++ }},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: registryTestNodeID}

	got, err := m.RegistryServiceEndpoints(context.Background(), "", nil)
	if err != nil {
		t.Fatalf("RegistryServiceEndpoints with no bind address: %v", err)
	}
	if got != nil {
		t.Fatalf("endpoints = %v, want nil while publication is disabled", got)
	}
	if listCalls != 0 || volumeCalls != 0 {
		t.Fatalf("docker calls = (%d container lists, %d volume lists), want none "+
			"(a disabled registry must not touch the daemon)",
			listCalls, volumeCalls)
	}
}

// Given an expected bind address that is not a usable unicast literal, when the
// registry collects, then it fails closed before any Docker call.
func TestRegistryServiceEndpointsRejectsInvalidBindAddr(t *testing.T) {
	m := &Manager{log: testutil.DiscardLogger()} // no client: rejected before use
	for _, value := range []string{"0.0.0.0", "example.com", "127.0.0.1:8080"} {
		got, err := m.RegistryServiceEndpoints(context.Background(), value, nil)
		if err == nil || !strings.Contains(err.Error(), "invalid bind address") {
			t.Errorf("RegistryServiceEndpoints(%q) = (%v, %v), want an "+
				"invalid-bind-address error", value, got, err)
		}
	}
}

// Given a daemon failure while discovering containers or markers, when the
// registry collects, then it returns NO result (nil, error) so the caller
// keeps its previously published snapshot instead of mistaking a failure for
// "nothing is serving".
func TestRegistryServiceEndpointsDiscoveryFailuresReturnNoResult(t *testing.T) {
	t.Run("container list fails", func(t *testing.T) {
		cli := newScriptedDockerClient(t, dockerRoute{
			method: http.MethodGet, path: "/containers/json",
			status: http.StatusInternalServerError,
			body:   `{"message":"daemon wedge"}`,
		})
		m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: registryTestNodeID}
		got, err := m.RegistryServiceEndpoints(context.Background(), "127.0.0.1", nil)
		if err == nil {
			t.Fatal("RegistryServiceEndpoints succeeded, want the list error")
		}
		if got != nil {
			t.Fatalf("endpoints = %v, want nil alongside a discovery error", got)
		}
	})

	t.Run("marker list fails", func(t *testing.T) {
		cli := newScriptedDockerClient(t,
			dockerRoute{method: http.MethodGet, path: "/containers/json",
				body: "[]"},
			dockerRoute{method: http.MethodGet, path: "/volumes",
				status: http.StatusInternalServerError,
				body:   `{"message":"volume api down"}`},
		)
		m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: registryTestNodeID}
		got, err := m.RegistryServiceEndpoints(context.Background(), "127.0.0.1", nil)
		if err == nil {
			t.Fatal("RegistryServiceEndpoints succeeded, want the marker error")
		}
		if got != nil {
			t.Fatalf("endpoints = %v, want nil alongside a discovery error", got)
		}
	})
}

// Given three verified candidates where one inspect fails with a daemon error
// and another container vanished (not found), when the registry collects, then
// the successfully verified endpoint is still returned ALONGSIDE the first
// inspect error — one unreadable container must not suppress every healthy
// endpoint — while the vanished container is omitted without an error.
func TestRegistryServiceEndpointsPartialInspectFailureReturnsVerifiedBatch(t *testing.T) {
	markers := []scriptedVolume{
		committedMarkerVolume("alpha", "web", registryTestNodeID, 0, "c-ok", "gen-ok"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 1, "c-broken", "gen-broken"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 2, "c-gone", "gen-gone"),
	}
	listed := serviceListJSON(
		listedServiceJSON(t, listedService{ID: "c-ok", App: "alpha",
			Service: "web", Replica: 0, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", Probe: true, Health: "healthy"}),
		listedServiceJSON(t, listedService{ID: "c-broken", App: "alpha",
			Service: "web", Replica: 1, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", Probe: true, Health: "healthy"}),
		listedServiceJSON(t, listedService{ID: "c-gone", App: "alpha",
			Service: "web", Replica: 2, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", Probe: true, Health: "healthy"}),
	)
	cli := newScriptedDockerClient(t,
		dockerRoute{method: http.MethodGet, path: "/containers/json", body: listed},
		dockerRoute{method: http.MethodGet, path: "/volumes",
			body: volumeListJSON(t, markers)},
		dockerRoute{method: http.MethodGet, path: "/containers/c-ok/json",
			body: registryInspectJSON(
				t, "c-ok", "running", "healthy", 8080, "127.0.0.1", "49201")},
		dockerRoute{method: http.MethodGet, path: "/containers/c-broken/json",
			status: http.StatusInternalServerError,
			body:   `{"message":"inspect failed"}`},
		dockerRoute{method: http.MethodGet, path: "/containers/c-gone/json",
			status: http.StatusNotFound,
			body:   `{"message":"no such container"}`},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: registryTestNodeID}

	got, err := m.RegistryServiceEndpoints(context.Background(), "127.0.0.1", nil)
	if err == nil {
		t.Fatal("RegistryServiceEndpoints succeeded, want the inspect error " +
			"reported alongside the verified batch")
	}
	if !strings.Contains(err.Error(), "inspect container c-broken") {
		t.Fatalf("error %q must identify the unreadable container", err)
	}
	if strings.Contains(err.Error(), "c-gone") {
		t.Fatalf("error %q must not report a vanished container: a not-found "+
			"inspect is an ordinary omission", err)
	}
	if len(got) != 1 || got[0].ContainerID != "c-ok" ||
		got[0].HostPort != 49201 {
		t.Fatalf("endpoints = %+v, want the one verified replica c-ok", got)
	}
}

// Given one node's committed replicas and a caller-supplied EFFECTIVE probe
// policy, when the registry collects, then an explicit policy decides
// publication: a matching, healthy replica is returned; starting, unhealthy,
// stale-identity (created under a different probe), unlabeled (created while
// HOT_RELOAD was active, policy now normal), uncommitted, stopped, and
// wrong-binding replicas are rejected — and one unhealthy replica never
// suppresses its healthy sibling. An app whose effective probe is nil
// (no declared probe, or HOT_RELOAD) ignores stale relay.healthcheck labels and
// Docker health entirely while still requiring running, ownership, the exact
// committed marker, and the verified binding. A nil policy keeps the legacy
// label-based gate byte-for-byte. A headers-only probe edit is a stale
// identity like any other probe edit.
func TestRegistryServiceEndpointsEffectiveProbePolicyGatesPublication(t *testing.T) {
	current := ServiceHealthcheckLabel(healthcheckSpec())
	staleSpec := healthcheckSpec()
	staleSpec.Interval = 30 * time.Second
	stale := ServiceHealthcheckLabel(staleSpec)
	// A probe edit that changed ONLY the request headers: same probe fields,
	// different identity.
	headersStaleSpec := healthcheckSpec()
	headersStaleSpec.Headers = map[string]string{"Host": "api.internal"}
	headersStale := ServiceHealthcheckLabel(headersStaleSpec)

	markers := []scriptedVolume{
		committedMarkerVolume("alpha", "web", registryTestNodeID, 0, "c-ok", "gen-ok"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 1, "c-start", "gen-start"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 2, "c-stale", "gen-stale"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 3, "c-unlabeled", "gen-unlabeled"),
		// The slot is committed to a different container: never eligible.
		committedMarkerVolume("alpha", "web", registryTestNodeID, 4, "c-other", "gen-other"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 5, "c-exited", "gen-exited"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 6, "c-bind", "gen-bind"),
		// Created before a headers-only probe edit: same probe fields,
		// different identity.
		committedMarkerVolume("alpha", "web", registryTestNodeID, 7, "c-hdr-stale",
			"gen-hdr-stale"),
		committedMarkerVolume("hot", "web", registryTestNodeID, 0, "c-hot", "gen-hot"),
	}
	listed := []listedService{
		// The eligible healthy replica of alpha/web.
		{ID: "c-ok", App: "alpha", Service: "web", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			HC: current, Health: "healthy"},
		// Docker still starting: rejected without suppressing c-ok.
		{ID: "c-start", App: "alpha", Service: "web", Replica: 1,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			HC: current, Health: "starting"},
		// Carries a STALE probe identity (created before a probe edit).
		{ID: "c-stale", App: "alpha", Service: "web", Replica: 2,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			HC: stale, Health: "healthy"},
		// Created while HOT_RELOAD was active (no label); the current policy is
		// a normal-mode probe, so it does not match. The list-level health is
		// the image's own HEALTHCHECK — never Relay's contract.
		{ID: "c-unlabeled", App: "alpha", Service: "web", Replica: 3,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			Health: "unhealthy"},
		// Committed to c-other: a candidate, not the active replica.
		{ID: "c-candidate", App: "alpha", Service: "web", Replica: 4,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			HC: current, Health: "healthy"},
		// Not running.
		{ID: "c-exited", App: "alpha", Service: "web", Replica: 5,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			HC: current, State: "exited"},
		// Healthy, but its inspect binds an unexpected host IP.
		{ID: "c-bind", App: "alpha", Service: "web", Replica: 6,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			HC: current, Health: "healthy"},
		// Healthy under a headers-only-edited probe identity: the policy's
		// probe (no headers) does not match it.
		{ID: "c-hdr-stale", App: "alpha", Service: "web", Replica: 7,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			HC: headersStale, Health: "healthy"},
		// HOT_RELOAD replica from a normal-mode era: stale label plus
		// starting/Ready=false health. The effective policy for "hot" is nil,
		// so none of that may gate it.
		{ID: "c-hot", App: "hot", Service: "web", Replica: 0,
			NodeID: registryTestNodeID, BindAddr: "127.0.0.1",
			HC: current, Health: "starting"},
	}
	items := make([]string, 0, len(listed))
	for _, ctr := range listed {
		items = append(items, listedServiceJSON(t, ctr))
	}

	routes := []dockerRoute{
		{method: http.MethodGet, path: "/containers/json",
			body: serviceListJSON(items...)},
		{method: http.MethodGet, path: "/volumes",
			body: volumeListJSON(t, markers)},
		{method: http.MethodGet, path: "/containers/c-ok/json",
			body: registryInspectJSON(
				t, "c-ok", "running", "healthy", 8080, "127.0.0.1", "49201")},
		// Discovery inspects a still-starting candidate once to fill its durable
		// start instant; the registry's own gates reject it before inspecting.
		{method: http.MethodGet, path: "/containers/c-start/json",
			body: registryInspectJSON(
				t, "c-start", "running", "starting", 8080, "127.0.0.1", "49206")},
		{method: http.MethodGet, path: "/containers/c-stale/json",
			body: registryInspectJSON(
				t, "c-stale", "running", "healthy", 8080, "127.0.0.1", "49202")},
		// The image's native health summary is never inspected as policy for a
		// legacy (label-less) replica: running plus a verified binding decides.
		{method: http.MethodGet, path: "/containers/c-unlabeled/json",
			body: registryInspectJSON(
				t, "c-unlabeled", "running", "unhealthy", 8080, "127.0.0.1", "49203")},
		// Under an effective-nil policy the inspect health is not policy
		// either: the starting replica still publishes.
		{method: http.MethodGet, path: "/containers/c-hot/json",
			body: registryInspectJSON(
				t, "c-hot", "running", "starting", 8080, "127.0.0.1", "49204")},
		// Bound on an address other than the expected bind address.
		{method: http.MethodGet, path: "/containers/c-bind/json",
			body: registryInspectJSON(
				t, "c-bind", "running", "healthy", 8080, "10.0.0.9", "49205")},
		// Only the legacy (nil-policy) pass inspects it: the explicit policy
		// rejects the stale headers identity before inspecting.
		{method: http.MethodGet, path: "/containers/c-hdr-stale/json",
			body: registryInspectJSON(
				t, "c-hdr-stale", "running", "healthy", 8080, "127.0.0.1", "49207")},
	}
	m := &Manager{
		cli:    newScriptedDockerClient(t, routes...),
		log:    testutil.DiscardLogger(),
		nodeID: registryTestNodeID,
	}
	// alpha/web runs under the declared probe; "hot" is HOT_RELOAD, so its
	// effective probe is nil; anything else declares none.
	policy := func(appName, service string) *app.ServiceHealthcheck {
		if appName == "alpha" && service == "web" {
			return healthcheckSpec()
		}
		return nil
	}
	endpointIDs := func(endpoints []RegistryServiceEndpoint) []string {
		ids := make([]string, 0, len(endpoints))
		for _, endpoint := range endpoints {
			ids = append(ids, endpoint.ContainerID)
		}
		return ids
	}

	got, err := m.RegistryServiceEndpoints(
		context.Background(), "127.0.0.1", policy)
	if err != nil {
		t.Fatalf("RegistryServiceEndpoints with an explicit policy: %v", err)
	}
	if ids := endpointIDs(got); !slices.Equal(ids, []string{"c-ok", "c-hot"}) {
		t.Fatalf("endpoints = %v, want [c-ok c-hot]: only the policy-matching "+
			"healthy alpha replica and the effective-nil hot replica publish "+
			"(the unhealthy c-start sibling never suppresses c-ok)", ids)
	}
	if ok := got[0]; ok.HostIP != "127.0.0.1" || ok.HostPort != 49201 ||
		ok.Generation != "gen-ok" || ok.Replica != 0 {
		t.Fatalf("c-ok endpoint = %+v, want its verified bound facts", ok)
	}
	if hot := got[1]; hot.HostIP != "127.0.0.1" || hot.HostPort != 49204 ||
		hot.Generation != "gen-hot" {
		t.Fatalf("c-hot endpoint = %+v, want its verified bound facts despite "+
			"the stale label and starting health", hot)
	}

	// A nil policy keeps the legacy label-based gate exactly: the stale-labeled
	// healthy replica, the stale headers-labeled healthy replica, and the
	// label-less (native-unhealthy) replica publish, while the starting labeled
	// replica and the stale-labeled starting HOT_RELOAD replica are rejected by
	// their own labels.
	legacy, err := m.RegistryServiceEndpoints(
		context.Background(), "127.0.0.1", nil)
	if err != nil {
		t.Fatalf("RegistryServiceEndpoints with a nil policy: %v", err)
	}
	if ids := endpointIDs(legacy); !slices.Equal(ids,
		[]string{"c-ok", "c-stale", "c-unlabeled", "c-hdr-stale"}) {
		t.Fatalf("legacy endpoints = %v, want [c-ok c-stale c-unlabeled "+
			"c-hdr-stale] (the historical label-presence gate, unchanged: the "+
			"identity value never gates a nil policy)", ids)
	}
}

// Given three committed, policy-matching replicas where one inspect fails with
// a daemon error and another vanished, when the registry collects under an
// explicit policy, then the verified endpoint is published ALONGSIDE the first
// inspect error — one unreadable container must not suppress every healthy
// endpoint — while the vanished container is omitted without an error.
func TestRegistryServiceEndpointsPartialInspectFailureUnderProbePolicy(t *testing.T) {
	current := ServiceHealthcheckLabel(healthcheckSpec())
	markers := []scriptedVolume{
		committedMarkerVolume("alpha", "web", registryTestNodeID, 0, "c-ok", "gen-ok"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 1, "c-broken", "gen-broken"),
		committedMarkerVolume("alpha", "web", registryTestNodeID, 2, "c-gone", "gen-gone"),
	}
	listed := serviceListJSON(
		listedServiceJSON(t, listedService{ID: "c-ok", App: "alpha",
			Service: "web", Replica: 0, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: current, Health: "healthy"}),
		listedServiceJSON(t, listedService{ID: "c-broken", App: "alpha",
			Service: "web", Replica: 1, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: current, Health: "healthy"}),
		listedServiceJSON(t, listedService{ID: "c-gone", App: "alpha",
			Service: "web", Replica: 2, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: current, Health: "healthy"}),
	)
	cli := newScriptedDockerClient(t,
		dockerRoute{method: http.MethodGet, path: "/containers/json", body: listed},
		dockerRoute{method: http.MethodGet, path: "/volumes",
			body: volumeListJSON(t, markers)},
		dockerRoute{method: http.MethodGet, path: "/containers/c-ok/json",
			body: registryInspectJSON(
				t, "c-ok", "running", "healthy", 8080, "127.0.0.1", "49301")},
		dockerRoute{method: http.MethodGet, path: "/containers/c-broken/json",
			status: http.StatusInternalServerError,
			body:   `{"message":"inspect failed"}`},
		dockerRoute{method: http.MethodGet, path: "/containers/c-gone/json",
			status: http.StatusNotFound,
			body:   `{"message":"no such container"}`},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: registryTestNodeID}
	policy := func(appName, service string) *app.ServiceHealthcheck {
		return healthcheckSpec()
	}

	got, err := m.RegistryServiceEndpoints(
		context.Background(), "127.0.0.1", policy)
	if err == nil {
		t.Fatal("RegistryServiceEndpoints succeeded, want the inspect error " +
			"reported alongside the verified batch")
	}
	if !strings.Contains(err.Error(), "inspect container c-broken") {
		t.Fatalf("error %q must identify the unreadable container", err)
	}
	if strings.Contains(err.Error(), "c-gone") {
		t.Fatalf("error %q must not report a vanished container: a not-found "+
			"inspect is an ordinary omission", err)
	}
	if len(got) != 1 || got[0].ContainerID != "c-ok" ||
		got[0].HostPort != 49301 {
		t.Fatalf("endpoints = %+v, want the one verified replica c-ok", got)
	}
}

// Given marker volumes for one node, when the records are reduced, then only
// the newest committed record per replica slot survives: preparation-family
// kinds, foreign-node records, slots with no committed container, and invalid
// replicas are all excluded.
func TestCommittedServiceReplicasSelectsNewestCommittedRecord(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	states := []ServiceConvergenceState{
		{App: "alpha", Service: "web", NodeID: "n1", Replica: 0,
			CommittedContainerID: "stale", Generation: "g-stale", UpdatedAt: now},
		{App: "alpha", Service: "web", NodeID: "n1", Replica: 0,
			CommittedContainerID: "fresh", Generation: "g-fresh",
			UpdatedAt: now.Add(time.Second)},
		// Excluded families below.
		{Kind: ServiceStateKindPreparation, App: "alpha", Service: "prep",
			NodeID: "n1", Replica: 1, CommittedContainerID: "prep",
			Generation: "g-prep", UpdatedAt: now},
		{App: "alpha", Service: "web", NodeID: "other-node", Replica: 2,
			CommittedContainerID: "foreign", Generation: "g-foreign",
			UpdatedAt: now},
		{App: "alpha", Service: "web", NodeID: "n1", Replica: 3,
			CommittedContainerID: "", Generation: "g-orphan", UpdatedAt: now},
		{App: "alpha", Service: "web", NodeID: "n1", Replica: -1,
			CommittedContainerID: "invalid", Generation: "g-invalid",
			UpdatedAt: now},
	}

	got := committedServiceReplicas(states, "n1")
	if len(got) != 1 {
		t.Fatalf("committed slots = %d, want exactly 1", len(got))
	}
	record, ok := got[serviceRegistrySlot{
		app: "alpha", service: "web", replica: 0}]
	if !ok {
		t.Fatal("alpha/web/0 slot missing from the reduction")
	}
	if record.CommittedContainerID != "fresh" || record.Generation != "g-fresh" {
		t.Fatalf("record = %+v, want the NEWEST committed container and generation",
			record)
	}
}

// The committed-generation publication contract (audit F-3). The collector
// reads ONLY this node's containers, the Docker-owned committed markers, the
// caller's CURRENT effective probe policy, and the verified host binding —
// never desired state — so across the window where a newer desired
// configuration has started a replacement whose candidate has not committed
// yet:
//
//	(a) a previously committed replica whose probe identity still matches the
//	    current effective policy keeps being advertised under its COMMITTED
//	    generation until the candidate's marker write lands: serving the last
//	    committed generation throughout a replacement is the documented
//	    availability contract ("the previous generation keeps serving";
//	    "a replacement is not advertised before Relay commits it");
//	(b) nothing here can report an obsolete DESIRED generation as active:
//	    endpoint.Generation is exactly the Docker-owned committed identity,
//	    and deployment activation is per-app progress owned outside this
//	    collector (internal/deployment plus the reconciler's progress seam);
//	(c) an uncommitted candidate — even healthy, running, correctly bound,
//	    and probe-matching — is never advertised: the committed marker must
//	    name it first;
//	(d) a committed replica violating the CURRENT effective probe policy is
//	    not advertised: after a probe edit the previous replica's readiness
//	    was proven under a different identity, so publication withholds it
//	    until the new candidate commits with the new identity; unhealthy and
//	    not-running committed replicas are withheld for readiness;
//	(e) restoring obsolete desired-state authority is structurally out of
//	    this collector's scope (it has no desired-state input); that fence is
//	    the service coordinator's operation fence, pinned by its own
//	    authority tests in internal/reconciler.
//
// The test below pins (a)–(d) across the marker-write boundary itself: the
// dynamic /volumes route flips the committed marker between two collections,
// and advertisement must switch atomically with that write — no dual
// old+new advertisement, no candidate published early, no probe-violating
// holdover.
func TestRegistryServiceEndpointsCommittedGenerationPublicationContract(t *testing.T) {
	base := healthcheckSpec()
	baseLabel := ServiceHealthcheckLabel(base)
	// The newer desired config changed ONLY probeedit's healthcheck: the live
	// template's effective policy is now a different probe identity, while
	// replace/sick/stopped/fresh kept theirs (image or unrelated edits).
	edited := healthcheckSpec()
	edited.Interval = 5 * time.Second
	editedLabel := ServiceHealthcheckLabel(edited)
	if editedLabel == baseLabel {
		t.Fatal("fixture: the probe edit must change the probe identity")
	}

	// Before the marker write: every slot is still committed to its previous
	// replica; the replacement's candidate exists but is not yet named.
	markersBefore := []scriptedVolume{
		committedMarkerVolume("alpha", "replace", registryTestNodeID, 0,
			"c-serving", "gen-prev"),
		committedMarkerVolume("alpha", "probeedit", registryTestNodeID, 0,
			"c-probe-old", "gen-probe-old"),
		committedMarkerVolume("alpha", "sick", registryTestNodeID, 0,
			"c-unhealthy", "gen-sick"),
		committedMarkerVolume("alpha", "stopped", registryTestNodeID, 0,
			"c-stopped", "gen-stopped"),
		// "fresh"'s slot carries NO marker: it was never committed.
	}
	// After the marker write: replace/0 now commits to the candidate with the
	// NEW generation; the previous replica is still running (start-before-stop
	// has not stopped it yet) but must no longer be advertised.
	markersAfter := []scriptedVolume{
		committedMarkerVolume("alpha", "replace", registryTestNodeID, 0,
			"c-candidate", "gen-next"),
		committedMarkerVolume("alpha", "probeedit", registryTestNodeID, 0,
			"c-probe-old", "gen-probe-old"),
		committedMarkerVolume("alpha", "sick", registryTestNodeID, 0,
			"c-unhealthy", "gen-sick"),
		committedMarkerVolume("alpha", "stopped", registryTestNodeID, 0,
			"c-stopped", "gen-stopped"),
	}
	phase := 0 // 0 = marker write pending; 1 = marker write landed

	listed := serviceListJSON(
		// replace/0 during the replacement window: the committed replica of
		// the previous image generation, still healthy under the unchanged
		// probe policy...
		listedServiceJSON(t, listedService{ID: "c-serving", App: "alpha",
			Service: "replace", Replica: 0, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: baseLabel, Health: "healthy"}),
		// ...and the newer desired image generation's candidate for the SAME
		// slot: healthy, running, bound, probe-matching, not yet committed.
		listedServiceJSON(t, listedService{ID: "c-candidate", App: "alpha",
			Service: "replace", Replica: 0, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: baseLabel, Health: "healthy"}),
		// Committed, healthy, bound — but its probe identity belongs to the
		// policy BEFORE the newer desired healthcheck edit.
		listedServiceJSON(t, listedService{ID: "c-probe-old", App: "alpha",
			Service: "probeedit", Replica: 0, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: baseLabel, Health: "healthy"}),
		// Committed and bound, but Docker reports the probe unhealthy.
		listedServiceJSON(t, listedService{ID: "c-unhealthy", App: "alpha",
			Service: "sick", Replica: 0, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: baseLabel, Health: "unhealthy"}),
		// Committed but no longer running.
		listedServiceJSON(t, listedService{ID: "c-stopped", App: "alpha",
			Service: "stopped", Replica: 0, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: baseLabel, State: "exited"}),
		// Healthy, running, bound, probe-matching — but its slot was never
		// committed to it (no marker at all).
		listedServiceJSON(t, listedService{ID: "c-fresh", App: "alpha",
			Service: "fresh", Replica: 0, NodeID: registryTestNodeID,
			BindAddr: "127.0.0.1", HC: baseLabel, Health: "healthy"}),
	)

	// Inspect routes exist for every container so a gate regression surfaces
	// as a wrong endpoint list below, not as an unhandled scripted request.
	routes := []dockerRoute{
		{method: http.MethodGet, path: "/containers/json", body: listed},
		{method: http.MethodGet, path: "/volumes",
			serve: func(*http.Request) (int, string) {
				if phase == 0 {
					return http.StatusOK, volumeListJSON(t, markersBefore)
				}
				return http.StatusOK, volumeListJSON(t, markersAfter)
			}},
		{method: http.MethodGet, path: "/containers/c-serving/json",
			body: registryInspectJSON(
				t, "c-serving", "running", "healthy", 8080, "127.0.0.1", "49401")},
		{method: http.MethodGet, path: "/containers/c-candidate/json",
			body: registryInspectJSON(
				t, "c-candidate", "running", "healthy", 8080, "127.0.0.1", "49402")},
		{method: http.MethodGet, path: "/containers/c-probe-old/json",
			body: registryInspectJSON(
				t, "c-probe-old", "running", "healthy", 8080, "127.0.0.1", "49403")},
		{method: http.MethodGet, path: "/containers/c-unhealthy/json",
			body: registryInspectJSON(
				t, "c-unhealthy", "running", "unhealthy", 8080, "127.0.0.1", "49404")},
		{method: http.MethodGet, path: "/containers/c-stopped/json",
			body: registryInspectJSON(
				t, "c-stopped", "exited", "", 8080, "127.0.0.1", "49405")},
		{method: http.MethodGet, path: "/containers/c-fresh/json",
			body: registryInspectJSON(
				t, "c-fresh", "running", "healthy", 8080, "127.0.0.1", "49406")},
	}
	m := &Manager{
		cli:    newScriptedDockerClient(t, routes...),
		log:    testutil.DiscardLogger(),
		nodeID: registryTestNodeID,
	}
	policy := func(appName, service string) *app.ServiceHealthcheck {
		if appName != "alpha" {
			return nil
		}
		if service == "probeedit" {
			return edited
		}
		return base
	}
	endpointIDs := func(endpoints []RegistryServiceEndpoint) []string {
		ids := make([]string, 0, len(endpoints))
		for _, endpoint := range endpoints {
			ids = append(ids, endpoint.ContainerID)
		}
		return ids
	}

	// Before the candidate's marker write: the previous committed generation
	// keeps serving (a), advertised under its OWN committed identity (b);
	// the healthy candidate is not published (c); the probe-violating,
	// unhealthy, never-committed, and stopped replicas are all withheld (c, d).
	got, err := m.RegistryServiceEndpoints(
		context.Background(), "127.0.0.1", policy)
	if err != nil {
		t.Fatalf("RegistryServiceEndpoints before the marker write: %v", err)
	}
	if ids := endpointIDs(got); !slices.Equal(ids, []string{"c-serving"}) {
		t.Fatalf("endpoints before the marker write = %v, want [c-serving] "+
			"(the previous committed generation serves; its healthy "+
			"uncommitted candidate, the stale-probe replica, the unhealthy, "+
			"stopped, and never-committed replicas all stay unpublished)",
			ids)
	}
	if serving := got[0]; serving.Generation != "gen-prev" ||
		serving.HostIP != "127.0.0.1" || serving.HostPort != 49401 ||
		serving.Replica != 0 {
		t.Fatalf("serving endpoint = %+v, want the PREVIOUS committed "+
			"generation gen-prev with its verified binding", serving)
	}

	// After the marker write lands: publication switches atomically with the
	// committed marker — the new generation publishes, and the previous
	// replica (still running under start-before-stop) stops being advertised
	// even though every one of its own gates still holds.
	phase = 1
	got, err = m.RegistryServiceEndpoints(
		context.Background(), "127.0.0.1", policy)
	if err != nil {
		t.Fatalf("RegistryServiceEndpoints after the marker write: %v", err)
	}
	if ids := endpointIDs(got); !slices.Equal(ids, []string{"c-candidate"}) {
		t.Fatalf("endpoints after the marker write = %v, want "+
			"[c-candidate] (advertisement follows the committed marker "+
			"exactly: never old+new dual, never early)", ids)
	}
	if next := got[0]; next.Generation != "gen-next" ||
		next.HostPort != 49402 {
		t.Fatalf("committed endpoint = %+v, want the new committed "+
			"generation gen-next with its verified binding", next)
	}
}
