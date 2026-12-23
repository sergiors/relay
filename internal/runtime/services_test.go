//go:build !integration && !e2e

package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"

	"relay/internal/app"
	"relay/internal/testutil"
)

func TestServiceLabelsCarriesServiceIdentityAndOwnership(t *testing.T) {
	got := serviceLabels(ServiceSpec{
		App:       "user-events",
		Name:      "api",
		SourceRef: "service.js",
		Port:      3000,
		Image:     "relay-app-user-events:632aca75fa306911",
	}, "worker-1", 2)

	want := map[string]string{
		labelType:     ContainerTypeService,
		labelApp:      "user-events",
		labelService:  "api",
		labelIdentity: "service.js",
		labelImage:    "relay-app-user-events:632aca75fa306911",
		labelNodeID:   "worker-1",
		labelPort:     "3000",
		labelReplica:  "2",
		// No spec.Env -> the fingerprint of an empty env slice (a container created
		// with no effective env still carries its environment identity so discovery can
		// compare it).
		labelEnvironment: EnvironmentFingerprint(nil),
		// No spec.Resources -> the default limits' fingerprint (a container
		// created without explicit resources still carries the effective
		// default config's hash so discovery can compare it).
		labelResources: app.DefaultResourceLimits().Fingerprint(),
	}
	if len(got) != len(want) {
		t.Fatalf("label count = %d, want %d (%v)", len(got), len(want), got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("label %q = %q, want %q", k, got[k], v)
		}
	}
	for k := range got {
		if k == labelType && got[k] != ContainerTypeService {
			t.Errorf("relay.type must be %q, got %q", ContainerTypeService, got[k])
		}
	}
	// Service containers carry relay.service (their stable name) and
	// relay.identity (their source descriptor), and NO relay.handler.
	if _, ok := got[labelHandler]; ok {
		t.Errorf("service labels must NOT carry relay.handler, got %v", got)
	}
	if got[labelService] != "api" {
		t.Errorf("service labels must carry relay.service = the service name, got %v", got)
	}
}

// TestServiceLabelsEnvironmentPinsEffectiveEnv: the relay.environment label
// identifies the exact effective env slice, so discovery can detect changes.
// It also pins order sensitivity: the same entries in a different order are a
// different effective env.
func TestServiceLabelsEnvironmentPinsEffectiveEnv(t *testing.T) {
	spec := func(env []string) ServiceSpec {
		return ServiceSpec{App: "fn", Name: "svc", SourceRef: "svc.js", Port: 80, Image: "img", Env: env}
	}
	base := serviceLabels(spec([]string{"A=1", "B=2"}), "h", 0)
	if base[labelEnvironment] != EnvironmentFingerprint([]string{"A=1", "B=2"}) {
		t.Errorf("environment fingerprint = %q, want the identity of the effective env", base[labelEnvironment])
	}
	if base[labelEnvironment] == EnvironmentFingerprint([]string{"A=1", "B=3"}) {
		t.Error("a changed env value must change the environment fingerprint")
	}
	if base[labelEnvironment] == EnvironmentFingerprint([]string{"B=2", "A=1"}) {
		t.Error("a different env order must change the environment fingerprint (order-sensitive)")
	}
	if serviceLabels(spec([]string{"A=1", "B=2"}), "h", 0)[labelEnvironment] != base[labelEnvironment] {
		t.Error("the same env must reproduce the same fingerprint")
	}
}

// TestEnvironmentFingerprintEmptyIsStableAndFixedLength pins the empty-input
// behavior and the fingerprint's fixed output length.
func TestEnvironmentFingerprintEmptyIsStableAndFixedLength(t *testing.T) {
	if EnvironmentFingerprint(nil) != EnvironmentFingerprint([]string{}) {
		t.Error("nil and empty env must have the same fingerprint")
	}
	got := EnvironmentFingerprint([]string{"TOKEN=secret-value"})
	if len(got) != serviceIdentityHashLen {
		t.Fatalf("environment fingerprint length = %d, want %d", len(got), serviceIdentityHashLen)
	}
}

// TestEnvironmentFingerprintDeterministicAcrossProcesses pins the stable output
// used by service reconciliation across worker restarts.
func TestEnvironmentFingerprintDeterministicAcrossProcesses(t *testing.T) {
	env := []string{"A=1", "TOKEN=secret-value", "PORT=8080"}
	first := EnvironmentFingerprint(env)
	second := EnvironmentFingerprint(append([]string(nil), env...))
	if first != second {
		t.Fatalf("EnvironmentFingerprint is not deterministic: %q vs %q", first, second)
	}
	// The exact digest pins the SHA-256 construction across builds.
	const want = "f913ec6c9980f339"
	if first != want {
		t.Fatalf("EnvironmentFingerprint = %q, want %q", first, want)
	}
}

func TestServiceContainerNameSanitizesAndCaps(t *testing.T) {
	for _, tc := range []struct {
		name        string
		appName     string
		serviceName string
		replica     int
		wantPrefix  string
	}{
		{"plain", "user-events", "api", 0, "relay-svc-user-events-api-"},
		{"nested", "fn", "app-service", 0, "relay-svc-fn-app-service-"},
		{"sanitize name", "fn", "my service@v1", 1, "relay-svc-fn-my-service-v1-"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := serviceContainerName(tc.appName, tc.serviceName, tc.replica)
			if len(got) > serviceContainerNameLenCap {
				t.Fatalf("name length %d exceeds cap %d", len(got), serviceContainerNameLenCap)
			}
			if !strings.HasPrefix(got, tc.wantPrefix) {
				t.Errorf("name = %q, want prefix %q", got, tc.wantPrefix)
			}
			if !strings.HasSuffix(got, "-"+strconv.Itoa(tc.replica)) {
				t.Errorf("name = %q, want the -%d replica suffix", got, tc.replica)
			}
			if !strings.Contains(got, serviceNameHash(tc.appName, tc.serviceName)) {
				t.Errorf("name = %q, want the name hash %q", got, serviceNameHash(tc.appName, tc.serviceName))
			}
		})
	}
	// A long name still yields a name within the cap, keeps the replica
	// suffix, and retains the name hash.
	got := serviceContainerName("averylongfunctionname", strings.Repeat("x", 200), 99)
	if len(got) > serviceContainerNameLenCap {
		t.Fatalf("long name length %d exceeds cap %d", len(got), serviceContainerNameLenCap)
	}
	if !strings.HasSuffix(got, "-99") {
		t.Fatalf("long name = %q, want the -99 replica suffix preserved", got)
	}
	if !strings.Contains(got, serviceNameHash("averylongfunctionname", strings.Repeat("x", 200))) {
		t.Fatalf("long name = %q lost the name hash", got)
	}
}

// TestServiceContainerNameCollisionResistant pins the collision contract for the
// generated container name: distinct service names that sanitize to the same
// readable base (or that truncate to the same prefix) must still get distinct
// names.
func TestServiceContainerNameCollisionResistant(t *testing.T) {
	a := serviceContainerName("fn", "api/v1", 0)
	b := serviceContainerName("fn", "api-v1", 0)
	if a == b {
		t.Fatalf("distinct names collided in the container name: %q", a)
	}
	if !strings.Contains(a, serviceNameHash("fn", "api/v1")) ||
		!strings.Contains(b, serviceNameHash("fn", "api-v1")) {
		t.Fatalf("container names lack the full-name hash: %q / %q", a, b)
	}
	// Long names truncated to the same readable prefix stay distinct.
	long := strings.Repeat("deep.nested.path.", 15)
	x := serviceContainerName("fn", long+"one", 0)
	y := serviceContainerName("fn", long+"two", 0)
	if x == y {
		t.Fatalf("truncated names collided in the container name: %q", x)
	}
	if len(x) > serviceContainerNameLenCap || len(y) > serviceContainerNameLenCap {
		t.Fatalf("names exceed the cap: %d / %d", len(x), len(y))
	}
}

func TestServiceContainerNameDeterministic(t *testing.T) {
	a := serviceContainerName("fn", "api", 3)
	b := serviceContainerName("fn", "api", 3)
	if a != b {
		t.Fatalf("name not deterministic: %q vs %q", a, b)
	}
}

// TestServiceContainerNameForStartUniqueAndBounded pins the physical-name
// contract the zero-downtime replacement relies on: the logical name stays
// deterministic (serviceContainerName), while the per-start physical name keeps
// that logical name as a greppable prefix and appends a token, so two starts for
// the SAME logical slot can coexist (Docker rejects duplicate names). The
// physical name always stays under the Docker-safe cap.
func TestServiceContainerNameForStartUniqueAndBounded(t *testing.T) {
	logical := serviceContainerName("fn", "api", 0)
	first := serviceContainerNameForStart("fn", "api", 0)
	second := serviceContainerNameForStart("fn", "api", 0)
	if first == second {
		t.Fatalf("two starts for one slot produced the same physical name %q; a replacement could not coexist", first)
	}
	if !strings.HasPrefix(first, logical+"-") || !strings.HasPrefix(second, logical+"-") {
		t.Fatalf("physical names %q/%q must keep the logical prefix %q", first, second, logical)
	}
	for _, n := range []string{first, second} {
		if len(n) > serviceContainerNamePhysicalLenCap {
			t.Fatalf("physical name %q length %d exceeds cap %d", n, len(n), serviceContainerNamePhysicalLenCap)
		}
	}
	// A long name stays bounded for the physical name too.
	long := serviceContainerNameForStart("fn", strings.Repeat("x", 300), 7)
	if len(long) > serviceContainerNamePhysicalLenCap {
		t.Fatalf("long physical name length %d exceeds cap %d", len(long), serviceContainerNamePhysicalLenCap)
	}
}

// TestStartServiceConfirmsRunningBeforeReturn pins the running gate: StartService
// inspects the started container and only returns success when Docker reports it
// running.
func TestStartServiceConfirmsRunningBeforeReturn(t *testing.T) {
	inspected := 0
	cli := newScriptedDockerClient(t,
		imageWithoutDeclaredVolumesRoute("img"),
		dockerRoute{method: http.MethodPost, path: "/containers/create", body: `{"Id":"cid-1"}`,
			onBody: func([]byte) {}},
		dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
		dockerRoute{method: http.MethodGet, path: "/containers/cid-1/json",
			body:    `{"Id":"cid-1","State":{"Running":true}}`,
			onMatch: func() { inspected++ }},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h"}
	id, err := m.StartService(context.Background(), ServiceSpec{
		App:       "fn",
		Name:      "svc",
		SourceRef: "service.js", Port: 80, Image: "img", Env: []string{"PORT=80"},
	}, 0)
	if err != nil {
		t.Fatalf("StartService: %v", err)
	}
	if id != "cid-1" {
		t.Fatalf("id = %q, want cid-1", id)
	}
	if inspected != 1 {
		t.Fatalf("inspect calls = %d, want exactly 1 (no polling/sleep)", inspected)
	}
}

// TestStartServiceNonRunningInspectDiscardsAndFails pins the failure side of the
// running gate: a container that started but inspects as not running is removed
// (best-effort) and StartService errors, so the caller never stops the old
// generation for a dead replacement.
func TestStartServiceNonRunningInspectDiscardsAndFails(t *testing.T) {
	removed := 0
	cli := newScriptedDockerClient(t,
		imageWithoutDeclaredVolumesRoute("img"),
		dockerRoute{method: http.MethodPost, path: "/containers/create", body: `{"Id":"cid-1"}`},
		dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
		dockerRoute{method: http.MethodGet, path: "/containers/cid-1/json",
			body: `{"Id":"cid-1","State":{"Running":false,"Status":"exited"}}`},
		dockerRoute{method: http.MethodDelete, path: "/containers/cid-1", body: `{}`,
			onMatch: func() { removed++ }},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h"}
	id, err := m.StartService(context.Background(), ServiceSpec{
		App:       "fn",
		Name:      "svc",
		SourceRef: "service.js", Port: 80, Image: "img", Env: []string{"PORT=80"},
	}, 0)
	if err == nil {
		t.Fatal("a non-running started container must fail StartService")
	}
	if id != "" {
		t.Fatalf("id = %q, want empty on failure", id)
	}
	if !strings.Contains(err.Error(), "not running") {
		t.Fatalf("error = %v, want it to mention the running gate", err)
	}
	if removed != 1 {
		t.Fatalf("discard removals = %d, want 1", removed)
	}
}

// TestStartServiceInspectErrorDiscardsAndFails pins that an inspect failure
// (daemon blip) is also fatal to the start: the container is discarded rather
// than reported as a viable replacement.
func TestStartServiceInspectErrorDiscardsAndFails(t *testing.T) {
	removed := 0
	cli := newScriptedDockerClient(t,
		imageWithoutDeclaredVolumesRoute("img"),
		dockerRoute{method: http.MethodPost, path: "/containers/create", body: `{"Id":"cid-1"}`},
		dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
		dockerRoute{method: http.MethodGet, path: "/containers/cid-1/json",
			status: http.StatusInternalServerError, body: `{"message":"daemon blip"}`},
		dockerRoute{method: http.MethodDelete, path: "/containers/cid-1", body: `{}`,
			onMatch: func() { removed++ }},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h"}
	if _, err := m.StartService(context.Background(), ServiceSpec{
		App:       "fn",
		Name:      "svc",
		SourceRef: "service.js", Port: 80, Image: "img", Env: []string{"PORT=80"},
	}, 0); err == nil {
		t.Fatal("an inspect failure must fail StartService")
	}
	if removed != 1 {
		t.Fatalf("discard removals = %d, want 1", removed)
	}
}

func TestStartServiceDiscardCancellationIsDebugOnly(t *testing.T) {
	t.Run("caller cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cli := newScriptedDockerClient(t,
			imageWithoutDeclaredVolumesRoute("img"),
			dockerRoute{method: http.MethodPost, path: "/containers/create", body: `{"Id":"cid-1"}`},
			dockerRoute{method: http.MethodPost, path: "/start",
				onRequest: func(*http.Request) { cancel() },
				fail:      func(req *http.Request) error { return req.Context().Err() }},
			dockerRoute{method: http.MethodDelete, path: "/containers/cid-1",
				fail: func(req *http.Request) error { return req.Context().Err() }},
		)
		var logs bytes.Buffer
		m := &Manager{
			cli:    cli,
			log:    slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			nodeID: "h",
		}
		_, err := m.StartService(ctx, ServiceSpec{
			App: "fn", Name: "svc", SourceRef: "service.js", Port: 80,
			Image: "img", Env: []string{"PORT=80"},
		}, 0)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("StartService error = %v, want context.Canceled", err)
		}
		var discard map[string]any
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("invalid log line %q: %v", line, err)
			}
			if record["msg"] == "Service: discard failed container" {
				discard = record
			}
		}
		if discard == nil || discard["level"] != "DEBUG" || discard["outcome"] != "cancelled" {
			t.Fatalf("discard cancellation record = %+v, want DEBUG outcome=cancelled", discard)
		}
	})

	t.Run("genuine cleanup failure remains warning", func(t *testing.T) {
		cli := newScriptedDockerClient(t,
			imageWithoutDeclaredVolumesRoute("img"),
			dockerRoute{method: http.MethodPost, path: "/containers/create", body: `{"Id":"cid-1"}`},
			dockerRoute{method: http.MethodPost, path: "/start",
				status: http.StatusInternalServerError, body: `{"message":"start failed"}`},
			dockerRoute{method: http.MethodDelete, path: "/containers/cid-1",
				status: http.StatusInternalServerError, body: `{"message":"cleanup failed"}`},
		)
		var logs bytes.Buffer
		m := &Manager{
			cli:    cli,
			log:    slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			nodeID: "h",
		}
		if _, err := m.StartService(context.Background(), ServiceSpec{
			App: "fn", Name: "svc", SourceRef: "service.js", Port: 80,
			Image: "img", Env: []string{"PORT=80"},
		}, 0); err == nil {
			t.Fatal("StartService unexpectedly succeeded")
		}
		var discard map[string]any
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("invalid log line %q: %v", line, err)
			}
			if record["msg"] == "Service: discard failed container" {
				discard = record
			}
		}
		if discard == nil || discard["level"] != "WARN" {
			t.Fatalf("genuine discard failure record = %+v, want WARN", discard)
		}
	})
}

// TestStartServiceCreateSendsUniquePhysicalName pins that the name sent to
// /containers/create is the unique physical name (logical name + token), so two
// starts never collide. The container name travels as the create request's
// `name` query parameter, not in the body.
func TestStartServiceCreateSendsUniquePhysicalName(t *testing.T) {
	var names []string
	route := dockerRoute{method: http.MethodPost, path: "/containers/create", body: `{"Id":"cid-1"}`,
		onRequest: func(req *http.Request) {
			names = append(names, req.URL.Query().Get("name"))
		}}
	cli := newScriptedDockerClient(t,
		imageWithoutDeclaredVolumesRoute("img"),
		route,
		dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
		dockerRoute{method: http.MethodGet, path: "/containers/cid-1/json", body: `{"Id":"cid-1","State":{"Running":true}}`},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h"}
	for i := 0; i < 2; i++ {
		if _, err := m.StartService(context.Background(), ServiceSpec{
			App:       "fn",
			Name:      "svc",
			SourceRef: "service.js", Port: 80, Image: "img", Env: []string{"PORT=80"},
		}, 0); err != nil {
			t.Fatalf("StartService %d: %v", i, err)
		}
	}
	if len(names) != 2 {
		t.Fatalf("captured %d create names, want 2", len(names))
	}
	if names[0] == names[1] {
		t.Fatalf("both creates used the same name %q; a replacement could not coexist", names[0])
	}
	logical := serviceContainerName("fn", "svc", 0)
	for _, n := range names {
		if !strings.HasPrefix(n, logical+"-") {
			t.Fatalf("create name %q does not keep the logical prefix %q", n, logical)
		}
	}
}

func TestValidateServiceEntrypoint(t *testing.T) {
	for _, tc := range []struct {
		entrypoint string
		wantErr    string
	}{
		{"service.js", ""},
		{"api.js", ""},
		{"app/service.js", ""},
		{"app/main.py", ""},
		{"a/b/c.js", ""},
		{"", "empty"},
		{"a b.js", "whitespace"},
		{"app service.js", "whitespace"},
		{"/etc/passwd", "relative path"},
		{"../escape.js", "must not contain"},
		{"..hidden.js", "path elements must not"},
		{".hidden.js", "path elements must not"},
		{"a//b.js", "empty path elements"},
		{"a/./b.js", "path elements must not"},
		{"back\\slash.js", "backslashes"},
		{"a/..hidden/b.js", "path elements must not"},
	} {
		t.Run(fmt.Sprintf("%q", tc.entrypoint), func(t *testing.T) {
			err := validateServiceEntrypoint(tc.entrypoint)
			if tc.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != "" && err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not mention %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestServiceEntryTranslatesPerRuntime(t *testing.T) {
	for _, tc := range []struct {
		runtime    string
		entrypoint string
		want       []string
		wantErr    string // substring; empty means success
	}{
		{"nodejs24.x", "service.js", []string{"node", "/app/service.js"}, ""},
		{"nodejs26.x", "service.js", []string{"node", "/app/service.js"}, ""},
		{"python3.14", "service.py", []string{"python", "-m", "service"}, ""},
		{"python3.15", "service.py", []string{"python", "-m", "service"}, ""},
		{"nodejs24.x", "app/service.js", []string{"node", "/app/app/service.js"}, ""},
		{"python3.14", "app/main.py", []string{"python", "-m", "app.main"}, ""},
		{"python3.14", "app/http/server.py", []string{"python", "-m", "app.http.server"}, ""},
		{"nodejs24.x", "a/b/c.js", []string{"node", "/app/a/b/c.js"}, ""},
		// Python entrypoints that are valid files but not importable modules fail
		// with a python-specific error (the conversion runs after validation).
		{"python3.14", "app/main.js", nil, "require a .py module file"},
		{"python3.14", "app/my-file.py", nil, "not a valid Python module name"},
		{"unknown", "service.js", nil, "unsupported runtime"},
		// The generic path rules reject these for BOTH runtimes, before any
		// runtime-specific translation.
		{"nodejs24.x", "../../etc/passwd", nil, "must not contain"},
		{"python3.14", "../main.py", nil, "must not contain"},
		{"python3.14", "/app/main.py", nil, "relative"},
		{"python3.14", "a//b.py", nil, "empty path elements"},
		{"python3.14", ".hidden.py", nil, "path elements must not"},
	} {
		t.Run(tc.runtime+"/"+tc.entrypoint, func(t *testing.T) {
			got, err := ServiceEntry(tc.runtime, tc.entrypoint)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got %v", tc.wantErr, got)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error %q does not mention %q", err.Error(), tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("entry = %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("entry[%d] = %q, want %q", i, got[i], tc.want[i])
				}
			}
		})
	}
}

// TestSweepSkipsServiceContainers verifies sweepSkips (the decision helper
// SweepOrphanContainers uses for every container) excludes service containers
// even though they carry relay.app + relay.node_id and would otherwise be
// Relay-owned — a service must never be swept as an orphan.
func TestSweepSkipsServiceContainers(t *testing.T) {
	svc := serviceLabels(ServiceSpec{App: "f", Name: "svc", SourceRef: "svc", Image: "img"}, "test-host", 0)
	if !sweepSkips(svc) {
		t.Error("sweepSkips(service labels) = false, want true (services are persistent, reconciler-owned)")
	}
	// A typed invocation container (relay.type=event) must NOT be skipped.
	exec := runLabels(RunMeta{Type: ContainerTypeEvent, App: "f", NodeID: "test-host"})
	if sweepSkips(exec) {
		t.Error("sweepSkips(event invocation labels) = true, want false")
	}
	// A non-Relay container (no known relay.type, no relay.app) is skipped.
	if !sweepSkips(map[string]string{"app": "x"}) {
		t.Error("sweepSkips(non-relay) = false, want true")
	}
	// A container carrying relay.app but NO relay.type is strictly NOT
	// Relay-owned under the new model and must be skipped (backward compat is
	// not required).
	if !sweepSkips(map[string]string{labelApp: "f", labelNodeID: "h"}) {
		t.Error("sweepSkips(relay.app but no relay.type) = false, want true")
	}
}

// TestServiceContainerListParsing verifies the discovery mapping over a scripted
// daemon: only relay.type=service containers are returned, replica and port are
// parsed from their labels, a missing/non-numeric replica defaults to -1, and a
// non-service container (including one with no labels at all) is excluded safely.
// The client-call path is exercised without a real Docker daemon.
func TestServiceContainerListParsing(t *testing.T) {
	c1Labels := `{"relay.type":"service","relay.app":"fn-a","relay.service":"svcname","relay.identity":"svc.js",` +
		`"relay.image":"img-a","relay.node_id":"h1","relay.port":"3000","relay.replica":"2",` +
		`"relay.environment":"0123456789abcdef"}`
	c2Labels := `{"relay.type":"service","relay.app":"fn-a","relay.service":"svcname","relay.identity":"svc.js",` +
		`"relay.image":"img-a","relay.node_id":"h1","relay.port":"notaport"}`
	body := `[{"Id":"c1","Labels":` + c1Labels + `},` +
		`{"Id":"c2","Labels":` + c2Labels + `},` +
		`{"Id":"c3","Labels":{"relay.type":"event","relay.app":"fn-a"}},` +
		`{"Id":"c4"}]`
	cli := newScriptedDockerClient(t, dockerRoute{method: http.MethodGet, path: "/containers/json", body: body})
	m := &Manager{cli: cli, log: testutil.DiscardLogger()}

	list, err := m.ServiceContainerList(context.Background())
	if err != nil {
		t.Fatalf("ServiceContainerList: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("list = %+v, want the two service containers (event excluded)", list)
	}
	byID := map[string]ServiceContainer{}
	for _, c := range list {
		byID[c.ID] = c
	}

	c1 := byID["c1"]
	if c1.App != "fn-a" || c1.Name != "svcname" || c1.SourceRef != "svc.js" || c1.Image != "img-a" || c1.NodeID != "h1" {
		t.Errorf("c1 identity = %+v, want the label-derived name + source", c1)
	}
	if c1.Replica != 2 {
		t.Errorf("c1 replica = %d, want the parsed 2", c1.Replica)
	}
	if c1.Port != 3000 {
		t.Errorf("c1 port = %d, want the parsed 3000", c1.Port)
	}
	if c1.EnvironmentFingerprint != "0123456789abcdef" {
		t.Errorf("c1 environment fingerprint = %q, want the parsed relay.environment", c1.EnvironmentFingerprint)
	}

	// c2 has no relay.replica and a non-numeric relay.port: replica defaults to
	// -1 (always-stale to Reconcile) and port to 0. Its environment fingerprint
	// is empty (missing label) — a legacy/unlabeled container that never matches a
	// desired fingerprint, so it is replaced once.
	c2 := byID["c2"]
	if c2.Replica != -1 {
		t.Errorf("c2 replica = %d, want -1 default for a missing label", c2.Replica)
	}
	if c2.Port != 0 {
		t.Errorf("c2 port = %d, want 0 default for a non-numeric label", c2.Port)
	}
	if c2.EnvironmentFingerprint != "" {
		t.Errorf("c2 environment fingerprint = %q, want empty for a missing label", c2.EnvironmentFingerprint)
	}

	// The full label set is copied, so the reconciler can compare foreign labels.
	if c1.Labels["relay.port"] != "3000" {
		t.Errorf("c1 labels copy = %v, want the full label set", c1.Labels)
	}
}

// TestServiceLabelsSpecMergedOwnershipWins pins that serviceLabels merges the
// spec's extra labels onto the relay ownership set, and that Relay ownership
// ALWAYS wins: a spec label colliding with a relay.* key is overwritten by the
// authoritative relay value.
func TestServiceLabelsSpecMergedOwnershipWins(t *testing.T) {
	spec := ServiceSpec{
		App:  "user-events",
		Name: "svc", SourceRef: "service.js",
		Port:  3000,
		Image: "relay-app-user-events:deadbeef",
		Labels: map[string]string{
			"custom.routing": "true",
			// Attempted spoof of Relay ownership keys.
			labelType:        ContainerTypeEvent,
			labelApp:         "spoofed",
			labelPort:        "9999",
			labelEnvironment: "spoofedhash",
			labelEphemeral:   "/run/spoofed",
			"custom.key":     "custom-value",
		},
	}
	got := serviceLabels(spec, "worker-1", 0)

	if got[labelType] != ContainerTypeService {
		t.Fatalf("relay.type = %q, want %q (ownership must win)", got[labelType], ContainerTypeService)
	}
	if got[labelApp] != "user-events" {
		t.Fatalf("relay.app = %q, want user-events (ownership must win)", got[labelApp])
	}
	if got[labelPort] != "3000" {
		t.Fatalf("relay.port = %q, want 3000 (ownership must win)", got[labelPort])
	}
	if got[labelEnvironment] != EnvironmentFingerprint(nil) {
		t.Fatalf("relay.environment = %q, want the authoritative environment fingerprint (ownership must win)", got[labelEnvironment])
	}
	if value, ok := got[labelEphemeral]; ok {
		t.Fatalf("relay.ephemeral = %q, want the label absent for a service "+
			"declaring no ephemeral destinations (spoofed value must be cleared)", value)
	}
	if got["custom.routing"] != "true" {
		t.Fatalf("caller-supplied extra label missing: %v", got)
	}
	if got["custom.key"] != "custom-value" {
		t.Fatalf("custom label missing: %v", got)
	}
	if got[labelIdentity] != "service.js" || got[labelNodeID] != "worker-1" || got[labelReplica] != "0" {
		t.Fatalf("ownership labels corrupted: %v", got)
	}
}

// TestStartServiceAppliesResourceLimitsForAllSources pins that BOTH source kinds
// (entrypoint and external image) map the spec's effective resource limits onto
// the Docker HostConfig, and stamp the same limits' fingerprint as
// relay.resources so the reconciler can detect a resource-only change. It drives
// the real StartService client path against the scripted daemon.
func TestStartServiceAppliesResourceLimitsForAllSources(t *testing.T) {
	limits := app.ResourceLimits{MemoryBytes: 512 << 20, NanoCPUs: 250_000_000, PidsLimit: 48}
	for _, tc := range []struct {
		name string
		spec ServiceSpec
	}{
		{
			name: "entrypoint",
			spec: ServiceSpec{
				App:       "fn",
				Name:      "svc",
				SourceRef: "service.js", Port: 3000, Image: "relay-app-fn:tag",
				Entry: []string{"node", "/app/service.js"}, Env: []string{"PORT=3000"}, Resources: limits,
			},
		},
		{
			name: "image",
			spec: ServiceSpec{
				App:       "fn",
				Name:      "svc",
				SourceRef: "ghcr.io/acme/api:1.2", Port: 3000,
				Image: "ghcr.io/acme/api:1.2", ImageID: "sha256:cafe", Env: []string{"PORT=3000"}, Resources: limits,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := decodeCreateRequest(t, captureServiceCreate(t, tc.spec))
			hc := req.HostConfig
			if hc == nil {
				t.Fatal("create request has no HostConfig")
			}
			if hc.Memory != limits.MemoryBytes || hc.NanoCPUs != limits.NanoCPUs ||
				hc.PidsLimit == nil || *hc.PidsLimit != limits.PidsLimit {
				t.Fatalf("HostConfig resources = mem %d nano %d pids %v; want %+v",
					hc.Memory, hc.NanoCPUs, hc.PidsLimit, limits)
			}
			// Hardening baseline preserved.
			if !hc.ReadonlyRootfs || len(hc.CapDrop) != 1 || hc.CapDrop[0] != "ALL" {
				t.Fatalf("hardening baseline lost: %+v", hc)
			}
			if hc.AutoRemove {
				t.Fatal("service container must not AutoRemove")
			}
			if req.Config.Labels[labelResources] != limits.Fingerprint() {
				t.Fatalf("relay.resources = %q, want %q", req.Config.Labels[labelResources], limits.Fingerprint())
			}
		})
	}
}

func TestStartServiceCreatesFromResolvedImageID(t *testing.T) {
	const ref, id = "ghcr.io/acme/api:latest", "sha256:resolved"
	spec := ServiceSpec{
		App: "fn", Name: "external", SourceRef: ref, Image: ref, ImageID: id, Port: 8080,
	}
	req := decodeCreateRequest(t, captureServiceCreate(t, spec))
	if req.Config.Image != id {
		t.Fatalf("Config.Image = %q, want immutable resolved ID %q", req.Config.Image, id)
	}
	if req.Config.Labels[labelImage] != ref || req.Config.Labels[labelImageID] != id {
		t.Fatalf("image labels = %v, want configured reference %q and resolved ID %q", req.Config.Labels, ref, id)
	}
}

// TestServiceLabelsResourcesFingerprint pins the relay.resources label's
// contract: it is value-free (fixed hex length, no raw byte/cpu numbers), it
// changes when any resource field changes, and a zero value fingerprints as the
// defaults so a legacy/unlabeled container is replaced once.
func TestServiceLabelsResourcesFingerprint(t *testing.T) {
	spec := func(r app.ResourceLimits) ServiceSpec {
		return ServiceSpec{App: "fn", Name: "svc", SourceRef: "svc", Image: "img", Port: 80, Resources: r}
	}
	a := serviceLabels(spec(app.DefaultResourceLimits()), "h", 0)[labelResources]
	b := serviceLabels(spec(app.ResourceLimits{MemoryBytes: 64 << 20, NanoCPUs: 1_000_000_000, PidsLimit: 128}), "h", 0)[labelResources]
	if a == "" || len(a) != serviceIdentityHashLen {
		t.Fatalf("relay.resources = %q, want %d hex chars", a, serviceIdentityHashLen)
	}
	if a == b {
		t.Fatal("a changed memory limit must change relay.resources")
	}
	if serviceLabels(spec(app.ResourceLimits{}), "h", 0)[labelResources] != a {
		t.Fatal("a zero value must fingerprint as the defaults")
	}
}

// captureServiceCreate drives the real StartService client path against the
// scripted daemon and returns the JSON body of the /containers/create request,
// so a test can assert the container's Docker Config.Env and labels without a
// daemon. Create, start, and the post-start running INSPECT are scripted so the
// full create+start+confirm sequence completes.
func captureServiceCreate(t *testing.T, spec ServiceSpec) []byte {
	t.Helper()
	var createBody []byte
	inspectImage := spec.Image
	if spec.ImageID != "" {
		inspectImage = spec.ImageID
	}
	// The running gate inspects the started container and requires Running. A
	// published service additionally needs Docker's actual host binding in that
	// same inspect, so the scripted daemon reports one on the configured address.
	inspectBody := `{"Id":"cid-1","State":{"Running":true}}`
	if spec.BindAddr != "" {
		bind := netip.MustParseAddr(spec.BindAddr)
		inspectBody = fmt.Sprintf(
			`{"Id":"cid-1","State":{"Running":true},`+
				`"Config":{"ExposedPorts":{"%d/tcp":{}}},`+
				`"NetworkSettings":{"Ports":{"%d/tcp":[{"HostIp":%q,"HostPort":"49152"}]}}}`,
			spec.Port, spec.Port, bind.String())
	}
	cli := newScriptedDockerClient(t,
		imageWithoutDeclaredVolumesRoute(inspectImage),
		// Pre-create validation inspects every selected network. The scripted
		// daemon reports ordinary networks (no execution-control role label).
		dockerRoute{method: http.MethodGet, path: "/networks/", body: `{"Name":"network","Labels":{}}`},
		dockerRoute{
			method: http.MethodPost, path: "/containers/create",
			body:   `{"Id":"cid-1"}`,
			onBody: func(b []byte) { createBody = append([]byte(nil), b...) },
		},
		dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
		dockerRoute{method: http.MethodGet, path: "/containers/cid-1/json", body: inspectBody},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}
	if _, err := m.StartService(context.Background(), spec, 0); err != nil {
		t.Fatalf("StartService: %v", err)
	}
	if len(createBody) == 0 {
		t.Fatal("no /containers/create body captured")
	}
	return createBody
}

// decodeCreateConfig decodes the captured create request body into its Config,
// so a test can assert the exact Docker Config.Env/Labels StartService sends.
func decodeCreateConfig(t *testing.T, body []byte) *container.Config {
	t.Helper()
	return decodeCreateRequest(t, body).Config
}

// decodeCreateRequest decodes the full create request body, so a test can assert
// its NetworkingConfig in addition to Config/HostConfig.
func decodeCreateRequest(t *testing.T, body []byte) *container.CreateRequest {
	t.Helper()
	var req container.CreateRequest
	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatalf("decode create request: %v\n%s", err, body)
	}
	if req.Config == nil {
		t.Fatalf("create request has no Config:\n%s", body)
	}
	return &req
}

// TestStartServiceWritesEffectiveEnvToConfigEnvForAllSources pins the invariant
// that BOTH source kinds write the caller-assembled effective environment
// verbatim into Docker Config.Env — entrypoint (with an entry override) and
// image (preserving the image ENTRYPOINT). The env slice is exactly what the
// reconciler's BuildEnv produced (prepared env + template env + resolved secrets
// + PORT), so a service actually receives its configured env/secrets. The
// relay.environment label is the fingerprint of that same slice.
func TestStartServiceWritesEffectiveEnvToConfigEnvForAllSources(t *testing.T) {
	env := []string{"PREPARED=1", "GREETING=hello", "SECRET=s3cr3t", "PORT=3000"}
	for _, tc := range []struct {
		name string
		spec ServiceSpec
	}{
		{
			name: "entrypoint",
			spec: ServiceSpec{
				App:       "fn",
				Name:      "svc",
				SourceRef: "service.js", Port: 3000,
				Image: "relay-app-fn:tag", Entry: []string{"node", "/app/service.js"}, Env: env,
			},
		},
		{
			name: "image",
			spec: ServiceSpec{
				App:       "fn",
				Name:      "svc",
				SourceRef: "ghcr.io/acme/api:1.2", Port: 3000,
				Image: "ghcr.io/acme/api:1.2", ImageID: "sha256:cafe", Env: env,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := decodeCreateConfig(t, captureServiceCreate(t, tc.spec))
			if len(cfg.Env) != len(env) {
				t.Fatalf("Config.Env = %v, want the effective env %v", cfg.Env, env)
			}
			for i := range env {
				if cfg.Env[i] != env[i] {
					t.Fatalf("Config.Env[%d] = %q, want %q (full: %v)", i, cfg.Env[i], env[i], cfg.Env)
				}
			}
			if cfg.Labels[labelEnvironment] != EnvironmentFingerprint(env) {
				t.Fatalf("relay.environment = %q, want the effective environment fingerprint %q", cfg.Labels[labelEnvironment], EnvironmentFingerprint(env))
			}
		})
	}
}

// TestStartServiceEntryOnlyForEntrypointSource pins that the entry override
// reaches Config.Entrypoint only for an entrypoint source; an image source
// leaves it empty so the image's own ENTRYPOINT/CMD is preserved.
func TestStartServiceEntryOnlyForEntrypointSource(t *testing.T) {
	entry := decodeCreateConfig(t, captureServiceCreate(t, ServiceSpec{
		App:       "fn",
		Name:      "svc",
		SourceRef: "service.js", Port: 3000,
		Image: "img", Entry: []string{"node", "/app/service.js"}, Env: []string{"PORT=3000"},
	}))
	if len(entry.Entrypoint) != 2 || entry.Entrypoint[0] != "node" || entry.Entrypoint[1] != "/app/service.js" {
		t.Fatalf("entrypoint-source Entrypoint = %v, want [node /app/service.js]", entry.Entrypoint)
	}

	image := decodeCreateConfig(t, captureServiceCreate(t, ServiceSpec{
		App:       "fn",
		Name:      "svc",
		SourceRef: "ghcr.io/acme/api:1.2", Port: 3000, Image: "ghcr.io/acme/api:1.2", Env: []string{"PORT=3000"},
	}))
	if len(image.Entrypoint) != 0 {
		t.Fatalf("image-source Entrypoint = %v, want none (preserve image ENTRYPOINT)", image.Entrypoint)
	}
	if image.Labels[labelNodeID] != "test-host" {
		t.Fatalf("relay.node_id = %q, want test-host", image.Labels[labelNodeID])
	}
}

// TestStartServiceNetworkingConfig drives the real StartService client path
// against the scripted daemon and inspects the ACTUAL serialized
// /containers/create request (via captureServiceCreate + decodeCreateRequest),
// so the service's final network set is proven to reach Docker's
// NetworkingConfig.EndpointsConfig exactly as the service reconciler intends.
//
// The reconciler normalizes the worker-global NETWORKS set — de-duplicated and
// sorted — and passes that FINAL set as spec.Networks. These cases assert that
// final set as the Docker request layer sees it: the exact endpoint key set
// (order-independent; EndpointsConfig is a map) and the canonical relay.networks
// label the reconciler later compares to decide whether a container is stale.
func TestStartServiceNetworkingConfig(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec []string // spec.Networks: the reconciler's final desired set
		want []string // exact expected endpoints / relay.networks members
	}{
		{
			// Exactly the worker-global backend + observability set, each
			// network joined once.
			name: "global backend and observability",
			spec: []string{"backend", "observability"},
			want: []string{"backend", "observability"},
		},
		{
			// An additional selected network joins the same set, each network
			// joined exactly once.
			name: "global backend observability and proxy",
			spec: []string{"backend", "observability", "proxy"},
			want: []string{"backend", "observability", "proxy"},
		},
		{
			// Two selected networks reach the request as exactly those
			// endpoints.
			name: "global backend and proxy",
			spec: []string{"backend", "proxy"},
			want: []string{"backend", "proxy"},
		},
		{
			// A single global network is applied exactly once.
			name: "single global backend",
			spec: []string{"backend"},
			want: []string{"backend"},
		},
		{
			// Repeated global values collapse to the distinct set (and the
			// canonical label), never a duplicated endpoint.
			name: "repeated global values deduped",
			spec: []string{"backend", "backend", "observability", "observability"},
			want: []string{"backend", "observability"},
		},
		{
			// A service with no networks sends no NetworkingConfig at all
			// (default bridge/network behavior) and omits relay.networks.
			name: "no network sends no NetworkingConfig",
			spec: nil,
			want: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := decodeCreateRequest(t, captureServiceCreate(t, ServiceSpec{
				App:       "fn",
				Name:      "svc",
				SourceRef: "service.js", Port: 3000, Image: "img",
				Env: []string{"PORT=3000"}, Networks: tc.spec,
			}))
			assertServiceEndpoints(t, req, tc.want...)
		})
	}
}

// assertServiceEndpoints asserts a decoded create request's ACTUAL
// NetworkingConfig.EndpointsConfig is exactly the expected network set — same
// count and same keys, order-independent because EndpointsConfig is a map — and
// that the canonical relay.networks label matches that same canonical set. An
// empty want asserts no NetworkingConfig and no relay.networks label at all.
func assertServiceEndpoints(t *testing.T, req *container.CreateRequest, want ...string) {
	t.Helper()
	wantSet := NetworkSet(want)
	if len(wantSet) == 0 {
		if req.NetworkingConfig != nil {
			t.Fatalf("expected no NetworkingConfig, got %v", req.NetworkingConfig)
		}
		if _, ok := req.Config.Labels[labelNetworks]; ok {
			t.Fatalf("relay.networks must be omitted, got %q", req.Config.Labels[labelNetworks])
		}
		return
	}
	if req.NetworkingConfig == nil {
		t.Fatalf("expected a NetworkingConfig with %v", wantSet)
	}
	got := req.NetworkingConfig.EndpointsConfig
	if len(got) != len(wantSet) {
		t.Fatalf("endpoint count = %d (%v), want %d (%v)", len(got), endpointKeys(got), len(wantSet), wantSet)
	}
	for _, name := range wantSet {
		if _, ok := got[name]; !ok {
			t.Fatalf("missing %q endpoint: %v", name, endpointKeys(got))
		}
	}
	wantLabel := strings.Join(wantSet, ",")
	if gotLabel := req.Config.Labels[labelNetworks]; gotLabel != wantLabel {
		t.Fatalf("relay.networks = %q, want the canonical %q", gotLabel, wantLabel)
	}
}

// endpointKeys returns the sorted network names of an EndpointsConfig, so a
// failure message is deterministic regardless of map iteration order.
func endpointKeys(endpoints map[string]*network.EndpointSettings) []string {
	keys := make([]string, 0, len(endpoints))
	for name := range endpoints {
		keys = append(keys, name)
	}
	sort.Strings(keys)
	return keys
}

// TestStartServiceDeletedNetworkCreateFailure pins the post-start network-deleted
// behavior for services: a network that vanished after startup verification
// surfaces as a container-create error, and Relay NEVER issues a network create
// to fix it. The scripted daemon fails the test on any unhandled route, so a
// /networks/create would surface structurally as well as via the counter.
func TestStartServiceDeletedNetworkCreateFailure(t *testing.T) {
	networkCreates := 0
	cli := newScriptedDockerClient(t,
		imageWithoutDeclaredVolumesRoute("img"),
		dockerRoute{
			method: http.MethodGet, path: "/networks/",
			body: `{"Name":"backend","Labels":{}}`,
		},
		dockerRoute{
			method: http.MethodPost, path: "/containers/create",
			status: http.StatusNotFound,
			body:   `{"message":"network backend not found"}`,
		},
		dockerRoute{
			method: http.MethodPost, path: "/networks/create", body: `{"Id":"nid"}`,
			onMatch: func() { networkCreates++ },
		},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}

	_, err := m.StartService(context.Background(), ServiceSpec{
		App:       "fn",
		Name:      "svc",
		SourceRef: "service.js", Port: 3000, Image: "img",
		Env: []string{"PORT=3000"}, Networks: []string{"backend"},
	}, 0)
	if err == nil {
		t.Fatal("a missing network must surface as a service container create error")
	}
	if networkCreates != 0 {
		t.Fatalf("Relay issued %d network create(s); it must never create networks", networkCreates)
	}
}

// TestStartServiceRejectsControlNetworkBeforeCreate proves the control-plane
// guard is enforced by Relay before Docker ContainerCreate: a selected network
// carrying ONLY relay.network.role=execution-control (no managed/node
// ownership labels) fails the start and no create request is issued — both for
// a lone selected network and for one member of a multi-network set; every
// network in spec.Networks is checked the same way.
func TestStartServiceRejectsControlNetworkBeforeCreate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		networks []string
	}{
		{
			name:     "service network carrying only the execution-control role",
			networks: []string{"control"},
		},
		{
			// A multi-network set with a control-role member is refused the
			// same way.
			name:     "multi-network set with a member carrying only the execution-control role",
			networks: []string{"backend", "proxy"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			creates := 0
			cli := newScriptedDockerClient(t,
				dockerRoute{
					method: http.MethodGet, path: "/networks/control",
					body: `{"Name":"control","Labels":{"relay.network.role":"execution-control"}}`,
				},
				dockerRoute{
					method: http.MethodGet, path: "/networks/proxy",
					body: `{"Name":"proxy","Labels":{"relay.network.role":"execution-control"}}`,
				},
				dockerRoute{
					method: http.MethodGet, path: "/networks/backend",
					body: `{"Name":"backend","Labels":{}}`,
				},
				dockerRoute{
					method: http.MethodPost, path: "/containers/create",
					body: `{"Id":"cid-1"}`,
					onMatch: func() {
						creates++
					},
				},
			)
			m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "test-host"}

			_, err := m.StartService(context.Background(), ServiceSpec{
				App:       "fn",
				Name:      "svc",
				SourceRef: "service.js", Port: 3000, Image: "img",
				Env: []string{"PORT=3000"}, Networks: tc.networks,
			}, 0)
			if err == nil || !strings.Contains(err.Error(), "control network") {
				t.Fatalf("error = %v, want the control-network policy rejection", err)
			}
			if creates != 0 {
				t.Fatalf("Docker ContainerCreate was issued %d time(s) despite the control-network rejection", creates)
			}
		})
	}
}

// TestServiceLabelsNetworks pins the canonical relay.networks label: sorted,
// deduped, and omitted when empty. It also pins that a caller-supplied label can
// never spoof it.
func TestServiceLabelsNetworks(t *testing.T) {
	base := serviceLabels(ServiceSpec{App: "fn", Name: "svc", SourceRef: "svc", Image: "img"}, "h", 0)
	if _, ok := base[labelNetworks]; ok {
		t.Fatalf("no networks must omit relay.networks, got %q", base[labelNetworks])
	}

	got := serviceLabels(ServiceSpec{
		App:       "fn",
		Name:      "svc",
		SourceRef: "svc", Image: "img", Networks: []string{"proxy"},
	}, "h", 0)
	if got[labelNetworks] != "proxy" {
		t.Fatalf("relay.networks = %q, want proxy", got[labelNetworks])
	}

	spoof := serviceLabels(ServiceSpec{
		App:       "fn",
		Name:      "svc",
		SourceRef: "svc", Image: "img", Networks: []string{"real"},
		Labels: map[string]string{labelNetworks: "spoofed"},
	}, "h", 0)
	if spoof[labelNetworks] != "real" {
		t.Fatalf("relay.networks = %q; caller must not spoof it", spoof[labelNetworks])
	}
}

// TestNetworksLabelCanonical pins the exported canonical helper used by the
// reconciler to compare a desired network set to a discovered label.
func TestNetworksLabelCanonical(t *testing.T) {
	if got := NetworksLabel(); got != "" {
		t.Fatalf("empty = %q, want empty", got)
	}
	if got := NetworksLabel(""); got != "" {
		t.Fatalf("empty name = %q, want empty", got)
	}
	if got := NetworksLabel("proxy"); got != "proxy" {
		t.Fatalf("routing only = %q, want proxy", got)
	}
	if got := NetworksLabel("b", "a", "proxy", ""); got != "a,b,proxy" {
		t.Fatalf("union = %q, want a,b,proxy", got)
	}
	if got := NetworksLabel("b", "a", "b", "proxy"); got != "a,b,proxy" {
		t.Fatalf("union with duplicates = %q, want a,b,proxy", got)
	}
}

// TestNetworkSet pins the shared normalization used by both the Docker
// NetworkingConfig and the relay.networks label: non-empty entries, de-duped,
// sorted; nil for empty/all-empty.
func TestNetworkSet(t *testing.T) {
	if got := NetworkSet(nil); got != nil {
		t.Fatalf("NetworkSet(nil) = %v, want nil", got)
	}
	if got := NetworkSet([]string{"", ""}); got != nil {
		t.Fatalf("NetworkSet(empties) = %v, want nil", got)
	}
	got := NetworkSet([]string{"proxy", "backend", "proxy", "frontend"})
	want := []string{"backend", "frontend", "proxy"}
	if len(got) != len(want) {
		t.Fatalf("NetworkSet = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("NetworkSet[%d] = %q, want %q (full %v)", i, got[i], want[i], got)
		}
	}
}

func TestServicePublishedBinding(t *testing.T) {
	makeInspect := func(
		bindings network.PortMap,
		exposed ...string,
	) container.InspectResponse {
		ports := network.PortSet{}
		for _, p := range exposed {
			ports[network.MustParsePort(p)] = struct{}{}
		}
		return container.InspectResponse{
			Config:          &container.Config{ExposedPorts: ports},
			NetworkSettings: &container.NetworkSettings{Ports: bindings},
		}
	}
	port8080 := network.MustParsePort("8080/tcp")
	port8443 := network.MustParsePort("8443/tcp")
	port9090 := network.MustParsePort("9090/tcp")
	valid := network.PortMap{
		port8080: {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "49152"}},
	}
	tests := []struct {
		name     string
		insp     container.InspectResponse
		port     int
		expected string
		wantIP   string
		wantPort int
		wantOK   bool
	}{
		{
			name: "valid ipv4", insp: makeInspect(valid, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
			wantIP: "127.0.0.1", wantPort: 49152, wantOK: true,
		},
		{
			// Some daemons report an IPv4 binding in mapped form; the endpoint
			// must still match and be returned unmapped.
			name: "ipv4-mapped binding unmapped",
			insp: makeInspect(network.PortMap{
				port8080: {{HostIP: netip.MustParseAddr("::ffff:127.0.0.1"), HostPort: "49152"}},
			}, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
			wantIP: "127.0.0.1", wantPort: 49152, wantOK: true,
		},
		{
			name: "valid ipv6",
			insp: makeInspect(network.PortMap{
				port8443: {{HostIP: netip.MustParseAddr("2001:db8::1"), HostPort: "32768"}},
			}, "8443/tcp"),
			port: 8443, expected: "2001:db8::1",
			wantIP: "2001:db8::1", wantPort: 32768, wantOK: true,
		},
		{
			name: "absent binding", insp: makeInspect(nil, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "multiple bindings",
			insp: makeInspect(network.PortMap{
				port8080: {
					{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "49152"},
					{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "49153"},
				},
			}, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "unexpected bind ip", insp: makeInspect(valid, "8080/tcp"),
			port: 8080, expected: "127.0.0.2",
		},
		{
			name: "wildcard actual binding",
			insp: makeInspect(network.PortMap{
				port8080: {{HostPort: "49152"}},
			}, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "explicit 0.0.0.0 binding",
			insp: makeInspect(network.PortMap{
				port8080: {{HostIP: netip.MustParseAddr("0.0.0.0"), HostPort: "49152"}},
			}, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "multicast binding",
			insp: makeInspect(network.PortMap{
				port8080: {{HostIP: netip.MustParseAddr("224.0.0.1"), HostPort: "49152"}},
			}, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "extra published port",
			insp: makeInspect(network.PortMap{
				port8080: {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "49152"}},
				port9090: {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "49153"}},
			}, "8080/tcp", "9090/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "malformed host port",
			insp: makeInspect(network.PortMap{
				port8080: {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "notaport"}},
			}, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "host port out of range",
			insp: makeInspect(network.PortMap{
				port8080: {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "70000"}},
			}, "8080/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "invalid service port", insp: makeInspect(valid, "8080/tcp"),
			port: 0, expected: "127.0.0.1",
		},
		{
			name: "service port not exposed", insp: makeInspect(valid, "9090/tcp"),
			port: 8080, expected: "127.0.0.1",
		},
		{
			name: "no expected address", insp: makeInspect(valid, "8080/tcp"),
			port: 8080,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			expected := netip.Addr{}
			if tc.expected != "" {
				expected = netip.MustParseAddr(tc.expected)
			}
			ip, port, ok := servicePublishedBinding(tc.insp, tc.port, expected)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (ip=%q port=%d)", ok, tc.wantOK, ip, port)
			}
			if ip != tc.wantIP || port != tc.wantPort {
				t.Fatalf("binding = %q/%d, want %q/%d", ip, port, tc.wantIP, tc.wantPort)
			}
		})
	}
}

func TestServiceEndpointsReadsInspectedBinding(t *testing.T) {
	labels := `{"relay.type":"service","relay.app":"fn","relay.service":"web",` +
		`"relay.identity":"svc.js","relay.port":"8080","relay.replica":"0",` +
		`"relay.node_id":"h1","relay.bind_addr":"127.0.0.1"}`
	list := `[{"Id":"c1","Labels":` + labels + `,` +
		`"Ports":[{"PrivatePort":8080,"PublicPort":9999,"Type":"tcp","IP":"10.0.0.9"}]}]`
	inspect := `{"Id":"c1","State":{"Status":"running","Running":true,` +
		`"Health":{"Status":"healthy"}},` +
		`"Config":{"ExposedPorts":{"8080/tcp":{}},"Labels":` + labels + `},` +
		`"NetworkSettings":{"Ports":{"8080/tcp":[{"HostIp":"127.0.0.1","HostPort":"49152"}]}}}`
	cli := newScriptedDockerClient(t,
		dockerRoute{method: http.MethodGet, path: "/containers/json", body: list},
		dockerRoute{method: http.MethodGet, path: "/containers/c1/json", body: inspect},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h1"}

	endpoints, err := m.ServiceEndpoints(context.Background(), "fn", "127.0.0.1")
	if err != nil {
		t.Fatalf("ServiceEndpoints: %v", err)
	}
	if len(endpoints) != 1 {
		t.Fatalf("endpoints = %+v, want one", endpoints)
	}
	got := endpoints[0]
	if got.Service != "web" || got.Replica != 0 || got.Port != 8080 {
		t.Fatalf("identity = %+v, want web[0] port 8080", got)
	}
	if got.State != container.StateRunning || got.Health != container.Healthy {
		t.Fatalf("state/health = %q/%q, want running/healthy", got.State, got.Health)
	}
	if got.HostIP != "127.0.0.1" || got.HostPort != 49152 {
		t.Fatalf("binding = %q/%d, want the inspected 127.0.0.1/49152 (never the list summary)",
			got.HostIP, got.HostPort)
	}
}

func TestServiceEndpointsReportsStoppedAndMissingContainers(t *testing.T) {
	labelsFor := func(replica string) string {
		return `{"relay.type":"service","relay.app":"fn","relay.service":"web",` +
			`"relay.identity":"svc.js","relay.port":"8080","relay.replica":"` + replica + `",` +
			`"relay.node_id":"h1","relay.bind_addr":"127.0.0.1"}`
	}
	unrouted := `{"relay.type":"service","relay.app":"fn","relay.service":"worker",` +
		`"relay.identity":"svc.js","relay.port":"9000","relay.replica":"0",` +
		`"relay.node_id":"h1"}`
	list := `[{"Id":"c1","Labels":` + labelsFor("0") + `},` +
		`{"Id":"c2","Labels":` + labelsFor("1") + `},` +
		`{"Id":"c3","Labels":` + unrouted + `}]`
	stopped := `{"Id":"c1","State":{"Status":"exited","Running":false},` +
		`"Config":{"ExposedPorts":{"8080/tcp":{}},"Labels":` + labelsFor("0") + `},` +
		`"NetworkSettings":{"Ports":{}}}`
	cli := newScriptedDockerClient(t,
		dockerRoute{method: http.MethodGet, path: "/containers/json", body: list},
		dockerRoute{method: http.MethodGet, path: "/containers/c1/json", body: stopped},
		dockerRoute{
			method: http.MethodGet, path: "/containers/c2/json",
			status: http.StatusNotFound, body: `{"message":"no such container"}`,
		},
		// c3 is unrouted and must never be inspected.
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h1"}

	endpoints, err := m.ServiceEndpoints(context.Background(), "fn", "127.0.0.1")
	if err != nil {
		t.Fatalf("ServiceEndpoints: %v", err)
	}
	if len(endpoints) != 2 {
		t.Fatalf("endpoints = %+v, want stopped + missing (unrouted omitted)", endpoints)
	}
	if endpoints[0].Replica != 0 || endpoints[0].State != container.StateExited {
		t.Fatalf("stopped endpoint = %+v, want replica 0 exited", endpoints[0])
	}
	if endpoints[0].HostPort != 0 || endpoints[0].HostIP != "" {
		t.Fatalf("stopped endpoint binding = %q/%d, want not published",
			endpoints[0].HostIP, endpoints[0].HostPort)
	}
	if !endpoints[1].Missing {
		t.Fatalf("missing endpoint = %+v, want Missing", endpoints[1])
	}
}

func TestServiceEndpointsInspectionFailureIsAnError(t *testing.T) {
	labels := `{"relay.type":"service","relay.app":"fn","relay.service":"web",` +
		`"relay.identity":"svc.js","relay.port":"8080","relay.replica":"0",` +
		`"relay.node_id":"h1","relay.bind_addr":"127.0.0.1"}`
	list := `[{"Id":"c1","Labels":` + labels + `}]`
	cli := newScriptedDockerClient(t,
		dockerRoute{method: http.MethodGet, path: "/containers/json", body: list},
		dockerRoute{
			method: http.MethodGet, path: "/containers/c1/json",
			status: http.StatusInternalServerError, body: `{"message":"boom"}`,
		},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h1"}

	if _, err := m.ServiceEndpoints(context.Background(), "fn", "127.0.0.1"); err == nil {
		t.Fatal("ServiceEndpoints returned nil error for a failed inspect; want unavailable")
	}
}

func TestStartServicePublishesPortOnlyWhenBindConfigured(t *testing.T) {
	spec := ServiceSpec{
		App: "fn", Name: "web", SourceRef: "svc.js", Port: 8080, Image: "img",
		Networks: []string{"backend"},
	}
	without := decodeCreateRequest(t, captureServiceCreate(t, spec))
	if len(without.HostConfig.PortBindings) != 0 {
		t.Fatalf("PortBindings = %v without a bind address, want none", without.HostConfig.PortBindings)
	}
	if _, ok := without.Config.Labels[labelBindAddr]; ok {
		t.Fatalf("relay.bind_addr must be absent without publication, got %q",
			without.Config.Labels[labelBindAddr])
	}

	spec.BindAddr = "2001:0db8::1"
	with := decodeCreateRequest(t, captureServiceCreate(t, spec))
	bindings := with.HostConfig.PortBindings[network.MustParsePort("8080/tcp")]
	if len(bindings) != 1 {
		t.Fatalf("PortBindings = %v, want exactly one", with.HostConfig.PortBindings)
	}
	if bindings[0].HostIP != netip.MustParseAddr("2001:db8::1") {
		t.Fatalf("HostIP = %v, want the canonical IPv6 bind", bindings[0].HostIP)
	}
	if bindings[0].HostPort != "" {
		t.Fatalf("HostPort = %q, want Docker-allocated (empty)", bindings[0].HostPort)
	}
	if got := with.Config.Labels[labelBindAddr]; got != "2001:db8::1" {
		t.Fatalf("relay.bind_addr = %q, want canonical bind", got)
	}
}

func TestStartServiceRejectsUnusableDirectBindAddresses(t *testing.T) {
	for _, bind := range []string{
		"0.0.0.0", "::", "224.0.0.1", "255.255.255.255",
		"::ffff:127.0.0.1", "fe80::1%eth0", "relay.example.com",
	} {
		t.Run(bind, func(t *testing.T) {
			cli := newScriptedDockerClient(t)
			m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h1"}
			_, err := m.StartService(context.Background(), ServiceSpec{
				App: "fn", Name: "web", SourceRef: "svc.js", Port: 8080,
				Image: "img", BindAddr: bind,
			}, 0)
			if err == nil {
				t.Fatalf("StartService accepted unusable bind address %q", bind)
			}
		})
	}
}

// The endpoint view is scoped to THIS node's containers of the queried app:
// another app's published service and another node's replica of the same app
// are never inspected or reported.
func TestServiceEndpointsScopesToAppAndNode(t *testing.T) {
	labels := func(app, node string) string {
		return `{"relay.type":"service","relay.app":"` + app +
			`","relay.service":"web","relay.identity":"svc.js","relay.port":"8080",` +
			`"relay.replica":"0","relay.node_id":"` + node +
			`","relay.bind_addr":"127.0.0.1"}`
	}
	list := `[{"Id":"c1","Labels":` + labels("fn", "h1") + `},` +
		`{"Id":"c2","Labels":` + labels("other", "h1") + `},` +
		`{"Id":"c3","Labels":` + labels("fn", "h2") + `}]`
	inspect := `{"Id":"c1","State":{"Status":"running","Running":true},` +
		`"Config":{"ExposedPorts":{"8080/tcp":{}},"Labels":` + labels("fn", "h1") + `},` +
		`"NetworkSettings":{"Ports":{"8080/tcp":[{"HostIp":"127.0.0.1","HostPort":"49152"}]}}}`
	// Only c1 has an inspect route: inspecting c2 or c3 fails the scripted
	// daemon loudly instead of passing unnoticed.
	cli := newScriptedDockerClient(t,
		dockerRoute{method: http.MethodGet, path: "/containers/json", body: list},
		dockerRoute{method: http.MethodGet, path: "/containers/c1/json", body: inspect},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h1"}

	endpoints, err := m.ServiceEndpoints(context.Background(), "fn", "127.0.0.1")
	if err != nil {
		t.Fatalf("ServiceEndpoints: %v", err)
	}
	if len(endpoints) != 1 || endpoints[0].ContainerID != "c1" {
		t.Fatalf("endpoints = %+v, want only this node's container of this app", endpoints)
	}
}

// An unusable expected bind address is refused before any Docker call: the
// query must never report endpoints against a wildcard, hostname, or
// zone-scoped address that would misrepresent the actual publication.
func TestServiceEndpointsRejectsUnusableExpectedBind(t *testing.T) {
	cli := newScriptedDockerClient(t)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h1"}

	for _, expected := range []string{"0.0.0.0", "::", "relay.example.com", "fe80::1%eth0"} {
		t.Run(expected, func(t *testing.T) {
			_, err := m.ServiceEndpoints(context.Background(), "fn", expected)
			if err == nil || !strings.Contains(err.Error(), "invalid bind address") {
				t.Fatalf("ServiceEndpoints(%q) error = %v, want an invalid bind address error",
					expected, err)
			}
		})
	}
}

// Equivalent spellings of the configured address still match Docker's
// canonical binding: configuration is canonicalized, and the inspection path
// compares parsed addresses, never raw strings.
func TestServiceEndpointsMatchesCanonicalBindSpelling(t *testing.T) {
	labels := `{"relay.type":"service","relay.app":"fn","relay.service":"web",` +
		`"relay.identity":"svc.js","relay.port":"8443","relay.replica":"0",` +
		`"relay.node_id":"h1","relay.bind_addr":"2001:db8::1"}`
	list := `[{"Id":"c1","Labels":` + labels + `}]`
	inspect := `{"Id":"c1","State":{"Status":"running","Running":true},` +
		`"Config":{"ExposedPorts":{"8443/tcp":{}},"Labels":` + labels + `},` +
		`"NetworkSettings":{"Ports":{"8443/tcp":[{"HostIp":"2001:db8::1","HostPort":"32768"}]}}}`
	cli := newScriptedDockerClient(t,
		dockerRoute{method: http.MethodGet, path: "/containers/json", body: list},
		dockerRoute{method: http.MethodGet, path: "/containers/c1/json", body: inspect},
	)
	m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h1"}

	endpoints, err := m.ServiceEndpoints(context.Background(), "fn", "2001:0db8::1")
	if err != nil {
		t.Fatalf("ServiceEndpoints: %v", err)
	}
	if len(endpoints) != 1 || endpoints[0].HostIP != "2001:db8::1" ||
		endpoints[0].HostPort != 32768 {
		t.Fatalf("endpoints = %+v, want the canonical IPv6 binding matched and reported",
			endpoints)
	}
}

// A published service is handed back only when the post-start inspect proves
// the requested mapping. Each case below leaves the container RUNNING yet
// unverifiable: StartService must fail with the actionable verification
// message and discard the container — never report success (the caller would
// stop the still-serving generation for an endpoint that was never published)
// and never report pending (there is no probe to observe).
func TestStartServiceUnverifiedBindingDiscardsAndFails(t *testing.T) {
	const valid = `{"HostIp":"127.0.0.1","HostPort":"49152"}`
	cases := []struct{ name, ports string }{
		{"missing mapping", `"Ports":{}`},
		{"malformed host port",
			`"Ports":{"8080/tcp":[{"HostIp":"127.0.0.1","HostPort":"notaport"}]}`},
		{"multiple bindings",
			`"Ports":{"8080/tcp":[` + valid +
				`,{"HostIp":"127.0.0.1","HostPort":"49153"}]}`},
		{"extra published port",
			`"Ports":{"8080/tcp":[` + valid +
				`],"9090/tcp":[{"HostIp":"127.0.0.1","HostPort":"49153"}]}`},
		{"mismatched bind address",
			`"Ports":{"8080/tcp":[{"HostIp":"127.0.0.2","HostPort":"49152"}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			removed := 0
			inspect := `{"Id":"cid-1","State":{"Running":true},` +
				`"Config":{"ExposedPorts":{"8080/tcp":{}}},` +
				`"NetworkSettings":{` + tc.ports + `}}`
			cli := newScriptedDockerClient(t,
				imageWithoutDeclaredVolumesRoute("img"),
				dockerRoute{method: http.MethodPost, path: "/containers/create",
					body: `{"Id":"cid-1"}`},
				dockerRoute{method: http.MethodPost, path: "/start", body: `{}`},
				dockerRoute{method: http.MethodGet, path: "/containers/cid-1/json",
					body: inspect},
				dockerRoute{method: http.MethodDelete, path: "/containers/cid-1",
					body: `{}`, onMatch: func() { removed++ }},
			)
			m := &Manager{cli: cli, log: testutil.DiscardLogger(), nodeID: "h"}
			id, err := m.StartService(context.Background(), ServiceSpec{
				App: "fn", Name: "svc", SourceRef: "service.js", Port: 8080,
				Image: "img", Env: []string{"PORT=8080"}, BindAddr: "127.0.0.1",
			}, 0)
			if err == nil {
				t.Fatal("an unverified mapping must fail StartService")
			}
			if !strings.Contains(err.Error(),
				"did not report exactly one 8080/tcp host binding on 127.0.0.1") {
				t.Fatalf("error = %v, want the actionable mapping-verification message", err)
			}
			if errors.Is(err, ErrServicePending) {
				t.Fatalf("error = %v, want a hard failure, not a pending candidate", err)
			}
			if id != "" {
				t.Fatalf("id = %q, want empty on failure", id)
			}
			if removed != 1 {
				t.Fatalf("discard removals = %d, want 1 (the unverified container must not survive)",
					removed)
			}
		})
	}
}
