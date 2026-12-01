//go:build integration

// This file exercises Relay's Docker-native service HEALTHCHECK against a real
// Docker daemon: StartService must install the exec-form node/python probe on
// actual managed service containers for both engines, Docker must run it on the
// configured cadence, and the container's Docker health log must expose exactly
// the probe's bounded diagnostics. Each scenario runs a real HTTP service
// inside the container; every observation is bounded polling over inspect/logs,
// never a fixed sleep, and each engine builds its fixture image exactly once
// for the whole scenario set.
package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/testutil"

	relayruntime "relay/internal/runtime"
)

const (
	// hcInterval/hcTimeout are the fastest probe cadence the template policy
	// accepts; two seconds leaves comfortable margin over a cold interpreter
	// boot inside the container while keeping every scenario's health
	// transition within a few probe rounds.
	hcInterval = 2 * time.Second
	hcTimeout  = 2 * time.Second
	hcRetries  = 1

	// hcExpectedHost is an RFC 2606 reserved name that can never resolve: the
	// probe must still reach the service, because it dials 127.0.0.1 and the
	// configured Host only changes the request header, never the destination.
	hcExpectedHost = "unresolvable.invalid"
	// hcExpectedToken is the custom header value the fixture service requires.
	hcExpectedToken = "hc-token-canary-9d2e"
	// hcProbeHeaderCanary is a configured probe header value that must never
	// surface in any health log diagnostic.
	hcProbeHeaderCanary = "Bearer hc-probe-header-canary"
	// hcRejectedBody/hcUnhealthyBody are the fixture service's response-body
	// canaries for the 400 and 503 verdicts; the probe must never echo them.
	hcRejectedBody  = "missing-expected-headers-body-canary"
	hcUnhealthyBody = "unhealthy-503-body-canary"
	// hcFollowedMarker is printed by the fixture service only when a client
	// actually requests the redirect target.
	hcFollowedMarker = "redirect-target-hit"

	// hcServicePort is the probed service port in every scenario (never
	// published on the host). hcRefusedPort is where the refused scenario's
	// service listens instead, so nothing ever accepts on the probed port.
	hcServicePort = 8500
	hcRefusedPort = 8501
)

// hcProbe builds the probe configuration every scenario shares, with only the
// path and headers varying.
func hcProbe(path string, headers map[string]string) *app.ServiceHealthcheck {
	return &app.ServiceHealthcheck{
		Path:     path,
		Interval: hcInterval,
		Timeout:  hcTimeout,
		Retries:  hcRetries,
		Headers:  headers,
	}
}

// hcPythonService is the python fixture: a real HTTP service whose /health
// endpoint rejects any request lacking the expected Host AND custom header
// with a 400 carrying a body canary, plus redirect and fixed-503 endpoints.
// The three %q verbs bake in the body/marker canaries the assertions scan for.
const hcPythonService = `
import http.server
import os
import signal

EXPECTED_HOST = os.environ["EXPECTED_HOST"]
EXPECTED_TOKEN = os.environ["EXPECTED_TOKEN"]


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            if (
                self.headers.get("Host", "") == EXPECTED_HOST
                and self.headers.get("X-Health-Token", "") == EXPECTED_TOKEN
            ):
                self._reply(200, "ok")
            else:
                self._reply(400, %[1]q)
        elif self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "/redirect-followed")
            self.end_headers()
        elif self.path == "/redirect-followed":
            print(%[2]q, flush=True)
            self._reply(200, "followed")
        elif self.path == "/always-503":
            self._reply(503, %[3]q)
        else:
            self._reply(404, "not found")

    def _reply(self, status, body):
        payload = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, message_format, *args):
        pass


def _on_sigterm(signum, frame):
    raise SystemExit(0)


signal.signal(signal.SIGTERM, _on_sigterm)

server = http.server.HTTPServer(("127.0.0.1", int(os.environ["PORT"])), Handler)
print("listening", flush=True)
server.serve_forever()
`

// hcNodeService mirrors hcPythonService for the node engine.
const hcNodeService = `
import http from "node:http";

const rejectedBody = %[1]q;
const followedMarker = %[2]q;
const unhealthyBody = %[3]q;

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    if (
      req.headers.host === process.env.EXPECTED_HOST &&
      (req.headers["x-health-token"] || "") === process.env.EXPECTED_TOKEN
    ) {
      res.writeHead(200, {"Content-Type": "text/plain"});
      res.end("ok");
    } else {
      res.writeHead(400, {"Content-Type": "text/plain"});
      res.end(rejectedBody);
    }
    return;
  }
  if (req.url === "/redirect") {
    res.writeHead(302, {Location: "/redirect-followed"});
    res.end();
    return;
  }
  if (req.url === "/redirect-followed") {
    console.log(followedMarker);
    res.writeHead(200, {"Content-Type": "text/plain"});
    res.end("followed");
    return;
  }
  if (req.url === "/always-503") {
    res.writeHead(503, {"Content-Type": "text/plain"});
    res.end(unhealthyBody);
    return;
  }
  res.writeHead(404, {"Content-Type": "text/plain"});
  res.end("not found");
});

server.listen(Number(process.env.PORT), "127.0.0.1", () => {
  console.log("listening");
});

process.on("SIGTERM", () => process.exit(0));
`

// TestIntegrationServiceHealthcheckDockerNative starts REAL managed service
// containers for both runtime engines and observes Docker's native HEALTHCHECK
// end to end:
//
//	Given a service that rejects requests missing the expected Host/custom
//	header with HTTP 400, when the probe runs without those headers, then the
//	Docker health log exposes the bounded numeric 400 diagnostic — never the
//	configured header values, the response body, or the reason phrase — and the
//	container reports unhealthy.
//	When the probe is configured with the matching Host (an unresolvable name)
//	and custom header, then the probe still reaches the local service and the
//	container reports healthy with completely silent successful probe output.
//
// Additional containers cover the remaining verdicts the harness supports
// cheaply off the same per-engine image: a 302 redirect is healthy and its
// target is never contacted, a fixed 503 is unhealthy with the bounded
// diagnostic, and a probed port with no listener reports connection refused.
func TestIntegrationServiceHealthcheckDockerNative(t *testing.T) {
	cli := testutil.RequireDocker(t)
	m, _ := newManager(t)

	forbiddenHealthOutput := []string{
		hcRejectedBody,
		hcUnhealthyBody,
		"Bad Request",
		"Service Unavailable",
		hcProbeHeaderCanary,
		hcExpectedToken,
		hcExpectedHost,
	}

	engines := []struct {
		name        string
		runtimeName string
		appName     string
		indexFile   string
		indexBody   string
		serviceFile string
		serviceBody string
		probeExec   string
		probeFlag   string
		hitRedirect []string
	}{
		{
			name:        "python",
			runtimeName: "python3.14",
			appName:     "svc-hc-python",
			indexFile:   "index.py",
			indexBody:   "def hi(e, context): return 'hi'\n",
			serviceFile: "service.py",
			serviceBody: fmt.Sprintf(hcPythonService,
				hcRejectedBody, hcFollowedMarker, hcUnhealthyBody),
			probeExec: "python",
			probeFlag: "-c",
			hitRedirect: []string{"python", "-c", fmt.Sprintf(
				`import urllib.request; urllib.request.urlopen("http://127.0.0.1:%d/redirect-followed").read()`,
				hcServicePort)},
		},
		{
			name:        "node",
			runtimeName: "nodejs24.x",
			appName:     "svc-hc-node",
			indexFile:   "index.js",
			indexBody:   "export function hi(e, context){}\n",
			serviceFile: "service.js",
			serviceBody: fmt.Sprintf(hcNodeService,
				hcRejectedBody, hcFollowedMarker, hcUnhealthyBody),
			probeExec: "node",
			probeFlag: "-e",
			hitRedirect: []string{"node", "-e", fmt.Sprintf(
				`import("node:http").then(http=>{`+
					`http.get({host:"127.0.0.1",port:%d,path:"/redirect-followed"},`+
					`res=>{res.resume();res.on("end",()=>process.exit(0));})`+
					`.on("error",()=>process.exit(1));}).catch(()=>process.exit(1));`,
				hcServicePort)},
		},
	}

	for _, engine := range engines {
		engine := engine
		t.Run(engine.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()

			t.Cleanup(func() {
				cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer ccancel()
				_, _ = m.RemoveAppServiceContainers(cc, engine.appName)
				cleanupImagePrefixes(cli, "relay-app-"+engine.appName+":")()
			})

			// One fixture image serves every scenario for this engine; only the
			// per-container healthcheck configuration differs.
			dir := t.TempDir()
			writeFile(t, dir, "template.yaml", fmt.Sprintf(`
runtime: %s
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`, engine.runtimeName))
			writeFile(t, dir, engine.indexFile, engine.indexBody)
			writeFile(t, dir, engine.serviceFile, engine.serviceBody)
			fn := app.App{
				Name:     engine.appName,
				Dir:      dir,
				Template: &app.Template{Runtime: engine.runtimeName},
			}
			prepared, err := plainPrepare(ctx, t, fn)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			entry, err := ServiceEntry(engine.runtimeName, engine.serviceFile)
			if err != nil {
				t.Fatalf("service entry: %v", err)
			}

			envFor := func(port int) []string {
				return []string{
					"PORT=" + strconv.Itoa(port),
					"EXPECTED_HOST=" + hcExpectedHost,
					"EXPECTED_TOKEN=" + hcExpectedToken,
				}
			}
			specFor := func(hc *app.ServiceHealthcheck, replicaPort int) ServiceSpec {
				return ServiceSpec{
					App:         engine.appName,
					Name:        "svc",
					SourceRef:   engine.serviceFile,
					Port:        replicaPort,
					Image:       prepared.Image,
					Entry:       entry,
					Runtime:     engine.runtimeName,
					Env:         envFor(replicaPort),
					Healthcheck: hc,
				}
			}

			// The healthcheck identity of the missing-headers container, kept
			// to prove a header-only probe change re-identifies the container.
			var rejectedIdentity string

			t.Run("missing-expected-headers-rejects-400", func(t *testing.T) {
				// The probe sends only an unrelated configured header, so the
				// request lacks both the expected Host and custom header and
				// the service answers 400.
				spec := specFor(hcProbe("/health", map[string]string{
					"Authorization": hcProbeHeaderCanary,
				}), hcServicePort)
				id := startHealthcheckedService(t, ctx, m, spec, 0)

				health := waitForServiceHealth(
					t, ctx, cli, id, container.Unhealthy,
					healthLine("unhealthy status 400"))
				// Every recorded probe must be the bounded 400 verdict; the
				// only tolerated race is a first probe beating the listener's
				// bind and seeing connection refused.
				assertProbeEntries(t, health,
					healthLine("unhealthy status 400"),
					healthLine("connection refused"))
				assertNoHealthOutputLeak(t, health, forbiddenHealthOutput...)
				assertServiceListHealth(
					t, ctx, m, id, container.Unhealthy, false)

				cfg := mustInspectContainerConfig(t, ctx, cli, id)
				rejectedIdentity = cfg.Labels[labelHealthcheck]
				if rejectedIdentity == "" {
					t.Fatal("rejected container carries no relay.healthcheck identity label")
				}
			})

			t.Run("matching-host-and-custom-header-reaches-healthy", func(t *testing.T) {
				// The configured Host can never resolve, yet the probe must
				// reach the local service: it dials 127.0.0.1 and only the
				// request header carries the Host. The service answers 200 only
				// when BOTH the expected Host and custom header arrive, so the
				// healthy verdict proves them verbatim end to end.
				spec := specFor(hcProbe("/health", map[string]string{
					"Host":           hcExpectedHost,
					"X-Health-Token": hcExpectedToken,
				}), hcServicePort)
				id := startHealthcheckedService(t, ctx, m, spec, 1)

				health := waitForServiceHealth(
					t, ctx, cli, id, container.Healthy, "")
				assertHealthyProbeEntries(t, health)
				assertNoHealthOutputLeak(t, health, forbiddenHealthOutput...)
				assertServiceListHealth(
					t, ctx, m, id, container.Healthy, true)

				cfg := mustInspectContainerConfig(t, ctx, cli, id)
				hc := cfg.Healthcheck
				if hc == nil {
					t.Fatal("container carries no Docker HEALTHCHECK configuration")
				}
				if hc.Interval != hcInterval || hc.Timeout != hcTimeout ||
					hc.Retries != hcRetries || hc.StartPeriod != 0 {
					t.Errorf("Docker healthcheck timing = (interval %s, timeout %s, retries %d, start period %s), want (interval %s, timeout %s, retries %d, start period 0)",
						hc.Interval, hc.Timeout, hc.Retries, hc.StartPeriod,
						hcInterval, hcTimeout, hcRetries)
				}
				if len(hc.Test) < 4 || hc.Test[0] != "CMD" ||
					hc.Test[1] != engine.probeExec || hc.Test[2] != engine.probeFlag {
					t.Fatalf("healthcheck test = %q, want an exec-form %s %s probe",
						hc.Test, engine.probeExec, engine.probeFlag)
				}
				joined := strings.Join(hc.Test, "\x00")
				if !strings.Contains(joined, hcExpectedHost) ||
					!strings.Contains(joined, "x-health-token") {
					t.Fatalf("healthcheck test %q does not carry the configured probe headers", hc.Test)
				}
				if cfg.Labels[labelHealthcheckAttempt] != "1" {
					t.Errorf("label %s = %q, want %q (first attempt)",
						labelHealthcheckAttempt, cfg.Labels[labelHealthcheckAttempt], "1")
				}
				if cfg.Labels[labelHealthcheck] == "" {
					t.Fatal("container carries no relay.healthcheck identity label")
				}
				if cfg.Labels[labelHealthcheck] == rejectedIdentity {
					t.Fatal("a header-only probe change must change the healthcheck identity")
				}
			})

			t.Run("redirect-is-healthy-and-never-followed", func(t *testing.T) {
				spec := specFor(hcProbe("/redirect", nil), hcServicePort)
				id := startHealthcheckedService(t, ctx, m, spec, 2)

				health := waitForServiceHealth(t, ctx, cli, id, container.Healthy, "")
				assertHealthyProbeEntries(t, health)
				assertNoHealthOutputLeak(t, health, forbiddenHealthOutput...)

				stdout, stderr, err := fetchAppLogs(ctx, cli, id)
				if err != nil {
					t.Fatalf("logs: %v", err)
				}
				if combined := stdout + stderr; strings.Contains(combined, hcFollowedMarker) {
					t.Fatalf("probe followed the redirect: the service logged %q from %q",
						hcFollowedMarker, combined)
				}
				// Positive control: requesting the redirect target ourselves
				// must produce the marker, so its absence above proves the
				// probe never contacted the target rather than a silent fixture.
				if out, code := execInContainer(t, ctx, cli, id, engine.hitRedirect...); code != 0 {
					t.Fatalf("redirect-target request exited %d: %s", code, out)
				}
				awaitAppLogsFor(t, ctx, cli, engine.appName, hcFollowedMarker)
			})

			t.Run("fixed-503-rejects-with-bounded-diagnostic", func(t *testing.T) {
				spec := specFor(hcProbe("/always-503", nil), hcServicePort)
				id := startHealthcheckedService(t, ctx, m, spec, 3)

				health := waitForServiceHealth(
					t, ctx, cli, id, container.Unhealthy,
					healthLine("unhealthy status 503"))
				assertProbeEntries(t, health,
					healthLine("unhealthy status 503"),
					healthLine("connection refused"))
				assertNoHealthOutputLeak(t, health, forbiddenHealthOutput...)
			})

			t.Run("refused-port-reports-connection-refused", func(t *testing.T) {
				// The service listens on hcRefusedPort while the probe targets
				// hcServicePort, so the probed port deterministically refuses
				// every connection for the container's whole lifetime.
				spec := specFor(hcProbe("/health", map[string]string{
					"Authorization": hcProbeHeaderCanary,
				}), hcServicePort)
				spec.Env = envFor(hcRefusedPort)
				id := startHealthcheckedService(t, ctx, m, spec, 4)

				health := waitForServiceHealth(
					t, ctx, cli, id, container.Unhealthy,
					healthLine("connection refused"))
				assertProbeEntries(t, health, healthLine("connection refused"))
				assertNoHealthOutputLeak(t, health, forbiddenHealthOutput...)
			})
		})
	}
}

// healthLine is the probe's one bounded diagnostic line for a reason.
func healthLine(reason string) string {
	return "relay healthcheck: " + reason + "\n"
}

// startHealthcheckedService starts one probe-carrying service replica and
// tolerates the documented pending result: a running container Docker does not
// yet report healthy returns (id, ErrServicePending), while any other error is
// a real failure.
func startHealthcheckedService(
	t *testing.T, ctx context.Context, m *Manager,
	spec ServiceSpec, replica int,
) string {
	t.Helper()
	id, err := m.StartService(ctx, spec, replica)
	if err != nil && !errors.Is(err, relayruntime.ErrServicePending) {
		t.Fatalf("start service %s replica %d: %v", spec.App, replica, err)
	}
	if id == "" {
		t.Fatalf("start service %s replica %d: no container id (err = %v)",
			spec.App, replica, err)
	}
	return id
}

// waitForServiceHealth polls the real daemon (bounded, no fixed sleeps) until
// the container reaches want health and, when requireOutput is non-empty, the
// Docker health log contains that exact probe output — so an early probe that
// races the listener's bind cannot satisfy the wait by itself.
func waitForServiceHealth(
	t *testing.T, ctx context.Context, cli *client.Client,
	id string, want container.HealthStatus, requireOutput string,
) *container.Health {
	t.Helper()
	var (
		health *container.Health
		state  string
	)
	if !pollUntil(ctx, 60*time.Second, func() bool {
		insp, err := cli.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
		if err != nil || insp.Container.State == nil ||
			insp.Container.State.Health == nil {
			return false
		}
		state = string(insp.Container.State.Status)
		health = insp.Container.State.Health
		if health.Status != want {
			return false
		}
		if requireOutput == "" {
			return true
		}
		for _, entry := range health.Log {
			if entry.Output == requireOutput {
				return true
			}
		}
		return false
	}) {
		required := ""
		if requireOutput != "" {
			required = fmt.Sprintf(" with health log output %q", requireOutput)
		}
		t.Fatalf("container %s never reached health %q%s; state=%s health=%s%s",
			id, want, required, state, describeHealth(health),
			containerLogDiagnostic(cli, id))
	}
	return health
}

// describeHealth renders the observed Docker health summary for diagnostics.
func describeHealth(health *container.Health) string {
	if health == nil {
		return "<no health summary>"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "status=%s failingStreak=%d entries=[",
		health.Status, health.FailingStreak)
	for i, entry := range health.Log {
		if i > 0 {
			b.WriteString(" ")
		}
		fmt.Fprintf(&b, "{exit:%d out:%q}", entry.ExitCode, entry.Output)
	}
	b.WriteString("]")
	return b.String()
}

// containerLogDiagnostic fetches the container's own logs with a fresh bounded
// context (the caller's may already be expired) so a health-wait failure shows
// any fixture crash output.
func containerLogDiagnostic(cli *client.Client, id string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stdout, stderr, err := fetchAppLogs(ctx, cli, id)
	if err != nil {
		return fmt.Sprintf(" (container logs unavailable: %v)", err)
	}
	return fmt.Sprintf(" (container logs: stdout=%q stderr=%q)", stdout, stderr)
}

// assertProbeEntries requires every recorded Docker health result to be one of
// the allowed exact diagnostics with the probe's unhealthy exit code 1; any
// other output (a leaked body, reason phrase, header value, or crash text)
// fails the test.
func assertProbeEntries(t *testing.T, health *container.Health, allowed ...string) {
	t.Helper()
	if len(health.Log) == 0 {
		t.Fatal("Docker recorded no health probe results")
	}
	for i, entry := range health.Log {
		if entry.ExitCode != 1 {
			t.Fatalf("health result %d exit = %d, want 1 (the probe's unhealthy verdict)",
				i, entry.ExitCode)
		}
		if !slices.Contains(allowed, entry.Output) {
			t.Fatalf("health result %d output = %q, want one of %q",
				i, entry.Output, allowed)
		}
	}
}

// assertHealthyProbeEntries requires successful probes to be completely silent
// and tolerates only an early connection refusal (a probe racing the
// listener's bind) among recorded failures. Any other failure line — including
// a 400 from a probe that lost the configured headers — fails the test, and
// the latest result must be the silent success that produced the healthy
// verdict.
func assertHealthyProbeEntries(t *testing.T, health *container.Health) {
	t.Helper()
	if len(health.Log) == 0 {
		t.Fatal("Docker recorded no health probe results")
	}
	for i, entry := range health.Log {
		switch {
		case entry.ExitCode == 0 && entry.Output == "":
		case entry.ExitCode == 1 && entry.Output == healthLine("connection refused"):
		default:
			t.Fatalf("health result %d = {exit:%d out:%q}, want a silent success or an early connection refusal",
				i, entry.ExitCode, entry.Output)
		}
	}
	last := health.Log[len(health.Log)-1]
	if last.ExitCode != 0 || last.Output != "" {
		t.Fatalf("latest health result = {exit:%d out:%q}, want a silent success",
			last.ExitCode, last.Output)
	}
}

// assertNoHealthOutputLeak fails when any recorded probe output carries text
// the bounded-diagnostic contract forbids: response bodies, reason phrases, or
// configured header values.
func assertNoHealthOutputLeak(
	t *testing.T, health *container.Health, forbidden ...string,
) {
	t.Helper()
	for i, entry := range health.Log {
		for _, needle := range forbidden {
			if strings.Contains(entry.Output, needle) {
				t.Fatalf("health result %d output %q leaked %q",
					i, entry.Output, needle)
			}
		}
	}
}

// assertServiceListHealth verifies the reconciler-facing view: the container
// appears in ServiceContainerList with Docker's health summary reflected in
// Health/Ready and a stamped healthcheck identity.
func assertServiceListHealth(
	t *testing.T, ctx context.Context, m *Manager, id string,
	want container.HealthStatus, wantReady bool,
) {
	t.Helper()
	list, err := m.ServiceContainerList(ctx)
	if err != nil {
		t.Fatalf("list service containers: %v", err)
	}
	for _, c := range list {
		if !strings.HasPrefix(c.ID, id) && !strings.HasPrefix(id, c.ID) {
			continue
		}
		if c.Health != want {
			t.Errorf("ServiceContainerList health = %q, want %q", c.Health, want)
		}
		if c.Ready == nil || *c.Ready != wantReady {
			t.Errorf("ServiceContainerList ready = %v, want %v", c.Ready, wantReady)
		}
		if c.Healthcheck == "" {
			t.Error("ServiceContainerList healthcheck identity is empty")
		}
		return
	}
	t.Fatalf("container %s missing from ServiceContainerList", id)
}

// mustInspectContainerConfig returns the container's Config or fails the test.
func mustInspectContainerConfig(
	t *testing.T, ctx context.Context, cli *client.Client, id string,
) *container.Config {
	t.Helper()
	insp, err := cli.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect %s: %v", id, err)
	}
	if insp.Container.Config == nil {
		t.Fatalf("inspect %s: nil Config", id)
	}
	return insp.Container.Config
}
