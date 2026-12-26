//go:build e2e

package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

func TestE2EHandleOverlapsRealPythonAndNodeHandlers(t *testing.T) {
	dcli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	// Unique per-run node ID: its execution-control network is this test's
	// own, removed through CleanupControlNetwork below instead of being left
	// behind in the shared daemon.
	nodeID := testutil.UniqueName(t, "runner-overlap")
	manager, err := runtime.NewManager(slog.Default(), nil, nodeID)
	if err != nil {
		t.Fatal(err)
	}
	// Registered BEFORE EnsureControlNetwork so a partial provisioning failure
	// after network creation still removes the exact network, and BEFORE the
	// manager-close cleanup so LIFO runs it after the manager has torn down its
	// execution containers: only this test's exact relay-control-<nodeID>
	// network is inspected, ownership-checked, and removed — never a sweep.
	testutil.CleanupControlNetwork(t, dcli, nodeID)
	t.Cleanup(func() { _ = manager.Close() })
	if err := manager.EnsureControlNetwork(ctx); err != nil {
		t.Fatal(err)
	}
	endpoint := newRunnerBarrierEndpoint(t, dcli, nodeID)

	pythonApp := buildRunnerOverlapApp(t, ctx, manager, "python", "python3.14", endpoint.url, `
import json
import urllib.request
def first(event, context): report("python-first", event)
def second(event, context): report("python-second", event)
def report(handler, event):
    request = urllib.request.Request(ENDPOINT, data=json.dumps({"handler":handler,"event_id":event["event_id"]}).encode(), headers={"Content-Type":"application/json"})
    urllib.request.urlopen(request, timeout=90).read()
`, "ENDPOINT = %q\n")
	nodeApp := buildRunnerOverlapApp(t, ctx, manager, "node", "nodejs24.x", endpoint.url, `
import http from "node:http";
function report(handler, event) {
  const body = JSON.stringify({handler, event_id:event.event_id});
  return new Promise((resolve, reject) => {
    const request = http.request(ENDPOINT, {method:"POST", headers:{"content-type":"application/json","content-length":Buffer.byteLength(body)}}, response => { response.resume(); response.on("end", resolve); });
    request.on("error", reject); request.end(body);
  });
}
export async function first(event) { await report("node-first", event); }
export async function second(event) { await report("node-second", event); }
`, "const ENDPOINT = %q;\n")
	pythonOtherApp := buildRunnerOverlapApp(t, ctx, manager, "python-two", "python3.14", endpoint.url, `
import json
import urllib.request
def first(event, context): report("python-two-first", event)
def second(event, context): report("python-two-second", event)
def report(handler, event):
    request = urllib.request.Request(ENDPOINT, data=json.dumps({"handler":handler,"event_id":event["event_id"]}).encode(), headers={"Content-Type":"application/json"})
    urllib.request.urlopen(request, timeout=90).read()
`, "ENDPOINT = %q\n")
	nodeOtherApp := buildRunnerOverlapApp(t, ctx, manager, "node-two", "nodejs24.x", endpoint.url, `
import http from "node:http";
function report(handler, event) {
  const body = JSON.stringify({handler, event_id:event.event_id});
  return new Promise((resolve, reject) => {
    const request = http.request(ENDPOINT, {method:"POST", headers:{"content-type":"application/json","content-length":Buffer.byteLength(body)}}, response => { response.resume(); response.on("end", resolve); });
    request.on("error", reject); request.end(body);
  });
}
export async function first(event) { await report("node-two-first", event); }
export async function second(event) { await report("node-two-second", event); }
`, "const ENDPOINT = %q;\n")

	tests := []struct {
		name        string
		apps        []*PreparedApp
		want        []string
		globalLimit int
		serialized  bool
	}{
		{name: "python siblings", apps: []*PreparedApp{pythonApp}, want: []string{"python-first", "python-second"}},
		{name: "node siblings", apps: []*PreparedApp{nodeApp}, want: []string{"node-first", "node-second"}},
		{name: "distinct python apps", apps: []*PreparedApp{pythonApp, pythonOtherApp}, want: []string{"python-first", "python-second", "python-two-first", "python-two-second"}},
		{name: "distinct node apps", apps: []*PreparedApp{nodeApp, nodeOtherApp}, want: []string{"node-first", "node-second", "node-two-first", "node-two-second"}},
		{name: "mixed apps", apps: []*PreparedApp{pythonApp, nodeApp}, want: []string{"python-first", "python-second", "node-first", "node-second"}},
		{name: "python concurrency one", apps: []*PreparedApp{withAppConcurrency(pythonApp, 1)}, want: []string{"python-first", "python-second"}, serialized: true},
		{name: "node concurrency one", apps: []*PreparedApp{withAppConcurrency(nodeApp, 1)}, want: []string{"node-first", "node-second"}, serialized: true},
		{name: "global concurrency one", apps: []*PreparedApp{pythonApp, nodeApp}, want: []string{"python-first", "python-second", "node-first", "node-second"}, globalLimit: 1, serialized: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			endpoint.reset(tt.want)
			runCtx, cancelRun := context.WithCancel(ctx)
			t.Cleanup(cancelRun)
			t.Cleanup(endpoint.release)
			r := New(tt.apps, slog.Default())
			if tt.globalLimit > 0 {
				r.SetMaxConcurrentInvocations(tt.globalLimit)
			}
			state := newFakeInvocationState()
			runCtx = brokerredis.WithInvocationState(runCtx, state)
			done := make(chan error, 1)
			go func() {
				done <- r.Handle(runCtx, "e2e-message", map[string]any{
					"event_id": "runner-overlap-event",
					"status":   "GO",
				})
			}()
			if tt.serialized {
				select {
				case <-endpoint.firstEntered:
					if got := endpoint.peakActive(); got != 1 {
						t.Fatalf("concurrent HTTP callbacks before release = %d, want 1", got)
					}
					endpoint.release()
				case err := <-done:
					endpoint.release()
					if err != nil {
						t.Fatalf("Handle returned before any real handler entered the HTTP barrier: %v", err)
					}
					t.Fatal("Handle returned without any real handler entering the HTTP barrier")
				case <-runCtx.Done():
					endpoint.release()
					t.Fatal("no real handler entered the HTTP barrier")
				}
			} else {
				select {
				case <-endpoint.allEntered:
					endpoint.release()
				case err := <-done:
					endpoint.release()
					if err != nil {
						t.Fatalf("Handle returned before expected real handlers entered the HTTP barrier: %v", err)
					}
					t.Fatal("Handle returned without expected real handlers entering the HTTP barrier")
				case <-runCtx.Done():
					endpoint.release()
					t.Fatal("expected real handlers did not concurrently enter the HTTP barrier")
				}
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("Handle: %v", err)
				}
			case <-runCtx.Done():
				t.Fatal("Handle did not reach a terminal outcome")
			}
			if got := endpoint.reported(); !sameStrings(got, tt.want) {
				t.Fatalf("handler reports = %v, want %v", got, tt.want)
			}
			if tt.serialized && endpoint.peakActive() != 1 {
				t.Errorf("peak concurrent HTTP callbacks = %d, want 1", endpoint.peakActive())
			}
			invocations := map[string]string{
				"python-first":      "python/handler.first",
				"python-second":     "python/handler.second",
				"node-first":        "node/index.first",
				"node-second":       "node/index.second",
				"python-two-first":  "python-two/handler.first",
				"python-two-second": "python-two/handler.second",
				"node-two-first":    "node-two/index.first",
				"node-two-second":   "node-two/index.second",
			}
			for _, reportID := range tt.want {
				invocation := invocations[reportID]
				if !state.IsComplete(invocation) {
					t.Errorf("invocation %s was not marked complete", invocation)
				}
			}
		})
	}
}

func buildRunnerOverlapApp(
	t *testing.T, ctx context.Context, manager *runtime.Manager,
	name, language, endpoint string, source, endpointDecl string,
) *PreparedApp {
	t.Helper()
	dir := t.TempDir()
	data := []byte(fmt.Sprintf("runtime: %s\nconcurrency: 2\nevents:\n  - handler: %s.first\n    pattern:\n      status: [GO]\n  - handler: %s.second\n    pattern:\n      status: [GO]\n", language, map[bool]string{true: "handler", false: "index"}[language == "python3.14"], map[bool]string{true: "handler", false: "index"}[language == "python3.14"]))
	tmpl, err := app.ParseTemplate(data)
	if err != nil {
		t.Fatal(err)
	}
	fn := app.App{Name: name, Dir: dir, Template: tmpl}
	entry := "index.js"
	if language == "python3.14" {
		entry = "handler.py"
	}
	// source is a literal handler body: never format it, or fmt appends its
	// %!(EXTRA ...) diagnostic when there is no verb. Only endpointDecl carries
	// the %q placeholder for the endpoint value.
	if endpointDecl != "" {
		source = fmt.Sprintf(endpointDecl, endpoint) + source
	}
	if err := os.WriteFile(filepath.Join(dir, entry), []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	prepared, err := manager.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare %s: %v", name, err)
	}
	return NewPrepared(fn, prepared, manager)
}

func withAppConcurrency(prepared *PreparedApp, concurrency int) *PreparedApp {
	appCopy := *prepared
	templateCopy := *prepared.fn.Template
	templateCopy.Concurrency = concurrency
	appCopy.fn.Template = &templateCopy
	return &appCopy
}

type runnerBarrierEndpoint struct {
	url          string
	mu           sync.Mutex
	want         map[string]bool
	reports      []string
	active       int
	peak         int
	firstEntered chan struct{}
	allEntered   chan struct{}
	releaseCh    chan struct{}
}

func newRunnerBarrierEndpoint(
	t *testing.T, cli *client.Client, nodeID string,
) *runnerBarrierEndpoint {
	t.Helper()
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	host := containerReachableHost(t, cli, nodeID)
	e := &runnerBarrierEndpoint{url: fmt.Sprintf("http://%s:%d/", host, listener.Addr().(*net.TCPAddr).Port)}
	server := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report struct {
			Handler string `json:"handler"`
			EventID string `json:"event_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil || report.EventID != "runner-overlap-event" {
			http.Error(w, "bad report", http.StatusBadRequest)
			return
		}
		e.mu.Lock()
		if !e.want[report.Handler] {
			e.mu.Unlock()
			http.Error(w, "unexpected handler", http.StatusBadRequest)
			return
		}
		e.active++
		if e.active > e.peak {
			e.peak = e.active
		}
		if len(e.reports) == 0 {
			close(e.firstEntered)
		}
		e.reports = append(e.reports, report.Handler)
		if len(e.reports) == len(e.want) {
			close(e.allEntered)
		}
		release := e.releaseCh
		e.mu.Unlock()
		select {
		case <-release:
			_, _ = fmt.Fprint(w, "ok")
		case <-r.Context().Done():
		}
		e.mu.Lock()
		e.active--
		e.mu.Unlock()
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
		}
	})
	return e
}

func (e *runnerBarrierEndpoint) reset(want []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.want = make(map[string]bool, len(want))
	for _, handler := range want {
		e.want[handler] = true
	}
	e.reports = nil
	e.active = 0
	e.peak = 0
	e.firstEntered = make(chan struct{})
	e.allEntered = make(chan struct{})
	e.releaseCh = make(chan struct{})
}

func (e *runnerBarrierEndpoint) release() {
	e.mu.Lock()
	defer e.mu.Unlock()
	select {
	case <-e.releaseCh:
	default:
		close(e.releaseCh)
	}
}

func (e *runnerBarrierEndpoint) reported() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.reports...)
}

func (e *runnerBarrierEndpoint) peakActive() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.peak
}

// containerReachableHost returns an IPv4 address the handler execution
// containers can dial back to this test process. The execution containers join
// this test's control network, so prefer this process's local address inside
// that network's subnet: in an in-container run that is the self endpoint
// production attached, not an unrelated default-bridge interface. It falls
// back to the first non-loopback IPv4 interface only when the control network's
// IPAM configuration exposes no valid subnet.
func containerReachableHost(
	t *testing.T, cli *client.Client, nodeID string,
) string {
	t.Helper()
	if host, ok := controlNetworkLocalIPv4(t, cli, nodeID); ok {
		return host
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatalf("list interface addresses: %v", err)
	}
	for _, addr := range addrs {
		ipnet, ok := addr.(*net.IPNet)
		if !ok || ipnet.IP.IsLoopback() {
			continue
		}
		if ip4 := ipnet.IP.To4(); ip4 != nil {
			return ip4.String()
		}
	}
	t.Fatal("no non-loopback IPv4 interface is available for the handler callback")
	return ""
}

// controlNetworkLocalIPv4 finds this process's IPv4 address on the exact
// per-node control network the test's manager provisioned. The address can
// appear asynchronously after in-container attachment, so it is polled within
// a bounded window; missing subnets fall back to the host-run selection.
func controlNetworkLocalIPv4(
	t *testing.T, cli *client.Client, nodeID string,
) (string, bool) {
	t.Helper()
	name := testutil.ControlNetworkName(nodeID)
	inspectCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	insp, err := cli.NetworkInspect(inspectCtx, name, client.NetworkInspectOptions{})
	if err != nil {
		t.Fatalf("inspect control network %s for handler callback host: %v", name, err)
	}
	subnets := make([]netip.Prefix, 0, len(insp.Network.IPAM.Config))
	for _, cfg := range insp.Network.IPAM.Config {
		if cfg.Subnet.IsValid() {
			subnets = append(subnets, cfg.Subnet)
		}
	}
	if len(subnets) == 0 {
		return "", false
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		addrs, err := net.InterfaceAddrs()
		if err != nil {
			t.Fatalf("list local interface addresses: %v", err)
		}
		for _, addr := range addrs {
			ipnet, ok := addr.(*net.IPNet)
			if !ok || ipnet.IP.IsLoopback() {
				continue
			}
			ip4 := ipnet.IP.To4()
			if ip4 == nil {
				continue
			}
			ip, ok := netip.AddrFromSlice(ip4)
			if !ok {
				continue
			}
			for _, subnet := range subnets {
				if subnet.Contains(ip) {
					return ip.String(), true
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no local IPv4 interface lies in control network %s subnet(s) %v for the handler callback",
				name, subnets)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]int, len(a))
	for _, value := range a {
		seen[value]++
	}
	for _, value := range b {
		seen[value]--
	}
	for _, count := range seen {
		if count != 0 {
			return false
		}
	}
	return true
}
