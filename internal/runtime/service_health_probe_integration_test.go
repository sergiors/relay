//go:build integration

package runtime

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
)

// The embedded node/python probe scripts are executed exactly the way Docker
// runs the HEALTHCHECK command built by serviceHealthConfig, against local
// loopback servers. These suites need a node and a python interpreter on PATH
// (the CI images ship both) and fail rather than skip when one is missing.

// probeEngines lists the runtime engines whose probe script is under test.
func probeEngines() []struct{ name, runtimeName string } {
	return []struct{ name, runtimeName string }{
		{"node", "nodejs24.x"},
		{"python", "python3.14"},
	}
}

// probeSpec is a resolved probe in the shape the template parser guarantees
// before a spec reaches StartService (the unit-test fixture lives in a
// build-tagged file that an integration build does not compile).
func probeSpec() *app.ServiceHealthcheck {
	return &app.ServiceHealthcheck{
		Path:        "/health",
		Interval:    10 * time.Second,
		Timeout:     3 * time.Second,
		Retries:     3,
		StartPeriod: 10 * time.Second,
	}
}

// probeInterpreter resolves the local executable the Docker healthcheck command
// names. The runtime images ship "node" and "python"; a host may expose only
// python3, so that spelling is accepted as the same engine.
func probeInterpreter(t *testing.T, executable string) string {
	t.Helper()
	candidates := []string{executable}
	if executable == "python" {
		candidates = append(candidates, "python3")
	}
	for _, candidate := range candidates {
		if path, err := exec.LookPath(candidate); err == nil {
			return path
		}
	}
	t.Fatalf("probe interpreter not found on PATH (tried %s)",
		strings.Join(candidates, ", "))
	return ""
}

// runProbeCommand executes an exec-form healthcheck command (flag, script,
// probe arguments) with the local interpreter and returns stdout, stderr, and
// the process exit code. The context bounds a hung probe so the suite cannot
// stall a run.
func runProbeCommand(
	t *testing.T, executable string, command []string,
) (string, string, int) {
	t.Helper()
	if len(command) < 3 {
		t.Fatalf("healthcheck command = %q, want a flag, script, and arguments",
			command)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, probeInterpreter(t, executable), command...)
	var stdout, stderr strings.Builder
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("run probe: %v", err)
		}
		code = exitErr.ExitCode()
	}
	return stdout.String(), stderr.String(), code
}

// runProbe builds the production HEALTHCHECK command for hc and runs it
// against 127.0.0.1:port.
func runProbe(
	t *testing.T, runtimeName string, port int, hc *app.ServiceHealthcheck,
) (string, string, int) {
	t.Helper()
	cfg, err := serviceHealthConfig(runtimeName, port, hc)
	if err != nil {
		t.Fatalf("serviceHealthConfig: %v", err)
	}
	if cfg == nil || cfg.Test[0] != "CMD" || len(cfg.Test) < 4 {
		t.Fatalf("healthcheck command = %+v, want an exec-form CMD", cfg)
	}
	return runProbeCommand(t, cfg.Test[1], cfg.Test[2:])
}

// serverPort returns the loopback port an httptest server listens on.
func serverPort(t *testing.T, srv *httptest.Server) int {
	t.Helper()
	addr, ok := srv.Listener.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("server address = %v, want a TCP address", srv.Listener.Addr())
	}
	return addr.Port
}

// assertBoundedDiagnostic checks the documented failure output: one fixed
// message line, no stdout, and no leaked header or response text.
func assertBoundedDiagnostic(
	t *testing.T, stdout, stderr string, allowedReasons ...string,
) {
	t.Helper()
	if stdout != "" {
		t.Fatalf("stdout = %q, want silence", stdout)
	}
	line, found := strings.CutSuffix(stderr, "\n")
	if !found || strings.Contains(line, "\n") ||
		!strings.HasPrefix(line, "relay healthcheck: ") {
		t.Fatalf("stderr = %q, want one bounded diagnostic line", stderr)
	}
	reason := strings.TrimPrefix(line, "relay healthcheck: ")
	if !slices.Contains(allowedReasons, reason) {
		t.Fatalf("diagnostic reason = %q, want one of %q",
			reason, allowedReasons)
	}
}

// fixedFailureReasons are the documented probe diagnostics: a failure never
// reports arbitrary exception text, a response body, or a reason phrase.
var fixedFailureReasons = []string{
	"request failed",
	"connection refused",
	"request timed out",
	"unhealthy status",
	"invalid probe arguments",
}

// Given a probe configured with a custom Host and request headers, when either
// engine runs it against a loopback server, then the connection still targets
// 127.0.0.1: an unresolvable Host changes the request, never the destination.
// The server observes the configured Host and values verbatim, and a healthy
// verdict is completely silent.
func TestProbeSendsConfiguredHeadersOverLoopback(t *testing.T) {
	const authCanary = "Bearer super-secret-canary"
	for _, engine := range probeEngines() {
		t.Run(engine.name, func(t *testing.T) {
			type observed struct {
				host, path, trace, auth string
			}
			requests := make(chan observed, 1)
			srv := httptest.NewServer(http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {
					requests <- observed{
						host:  r.Host,
						path:  r.URL.Path,
						trace: r.Header.Get("X-Trace-Id"),
						auth:  r.Header.Get("Authorization"),
					}
					_, _ = w.Write([]byte("ok"))
				}))
			defer srv.Close()

			hc := probeSpec()
			hc.Headers = map[string]string{
				"Host":          "unresolvable.invalid",
				"X-Trace-Id":    "trace-42",
				"Authorization": authCanary,
			}
			stdout, stderr, code := runProbe(
				t, engine.runtimeName, serverPort(t, srv), hc)

			if code != 0 {
				t.Fatalf("exit = %d (stderr = %q), want a healthy 0",
					code, stderr)
			}
			if stdout != "" || stderr != "" {
				t.Fatalf("successful probe output = (%q, %q), want silence",
					stdout, stderr)
			}
			select {
			case got := <-requests:
				if got.host != "unresolvable.invalid" {
					t.Errorf("Host = %q, want the configured value while the "+
						"destination stays loopback", got.host)
				}
				if got.path != "/health" {
					t.Errorf("path = %q, want /health", got.path)
				}
				if got.trace != "trace-42" {
					t.Errorf("X-Trace-Id = %q, want the configured value", got.trace)
				}
				if got.auth != authCanary {
					t.Errorf("Authorization = %q, want the configured value",
						got.auth)
				}
			default:
				t.Fatal("the probe never reached the loopback server")
			}
		})
	}
}

// Given each status class, when either engine probes, then 2xx and 3xx are
// healthy and silent while 4xx/5xx fail with the bounded fixed diagnostic —
// never the response body — and a redirect is only a verdict: its Location
// target is never contacted.
func TestProbeStatusVerdictsAndRedirectHandling(t *testing.T) {
	redirects := make(chan string, 8)
	redirectSrv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			redirects <- r.URL.Path
			_, _ = w.Write([]byte("followed"))
		}))
	defer redirectSrv.Close()

	cases := []struct {
		name     string
		status   int
		wantCode int
	}{
		{"ok", http.StatusOK, 0},
		{"no content", http.StatusNoContent, 0},
		{"redirect", http.StatusFound, 0},
		{"not found", http.StatusNotFound, 1},
		{"server error", http.StatusInternalServerError, 1},
	}
	for _, tc := range cases {
		for _, engine := range probeEngines() {
			t.Run(engine.name+"/"+tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(
					func(w http.ResponseWriter, r *http.Request) {
						if tc.status == http.StatusFound {
							w.Header().Set("Location",
								redirectSrv.URL+"/followed")
						}
						w.WriteHeader(tc.status)
						if tc.status >= 400 {
							_, _ = w.Write([]byte("response-body-canary"))
						}
					}))
				defer srv.Close()

				stdout, stderr, code := runProbe(
					t, engine.runtimeName, serverPort(t, srv), probeSpec())
				if code != tc.wantCode {
					t.Fatalf("exit = %d, want %d (stderr = %q)",
						code, tc.wantCode, stderr)
				}
				if tc.wantCode == 0 {
					if stdout != "" || stderr != "" {
						t.Fatalf("healthy probe output = (%q, %q), want silence",
							stdout, stderr)
					}
					return
				}
				want := "relay healthcheck: unhealthy status " +
					strconv.Itoa(tc.status) + "\n"
				if stderr != want {
					t.Fatalf("stderr = %q, want the bounded diagnostic %q",
						stderr, want)
				}
				if stdout != "" {
					t.Fatalf("stdout = %q, want silence", stdout)
				}
				if strings.Contains(stderr, "response-body-canary") {
					t.Fatal("the diagnostic leaked the response body")
				}
			})
		}
	}

	select {
	case hit := <-redirects:
		t.Fatalf("redirect target received %q: the probe must not follow "+
			"redirects", hit)
	default:
	}
}

// Given a probe aimed at a closed loopback port, when either engine runs it,
// then it fails with the bounded connection-refused diagnostic and leaks no
// configured header value.
func TestProbeReportsConnectionRefused(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	const authCanary = "Bearer super-secret-canary"
	for _, engine := range probeEngines() {
		t.Run(engine.name, func(t *testing.T) {
			hc := probeSpec()
			hc.Headers = map[string]string{"Authorization": authCanary}
			stdout, stderr, code := runProbe(t, engine.runtimeName, port, hc)

			if code != 1 {
				t.Fatalf("exit = %d (stderr = %q), want 1", code, stderr)
			}
			if want := "relay healthcheck: connection refused\n"; stderr != want {
				t.Fatalf("stderr = %q, want %q", stderr, want)
			}
			if stdout != "" {
				t.Fatalf("stdout = %q, want silence", stdout)
			}
			if strings.Contains(stderr, authCanary) {
				t.Fatalf("diagnostic leaked a header value: %q", stderr)
			}
		})
	}
}

// startAbortedResponseServer accepts one connection, reads the request head,
// then writes the scripted response bytes (possibly incomplete) and closes the
// socket, so the client observes a response aborted mid-stream.
func startAbortedResponseServer(t *testing.T, response string) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
		reader := bufio.NewReader(conn)
		for {
			line, err := reader.ReadString('\n')
			if err != nil || line == "\r\n" || line == "\n" {
				break
			}
		}
		if response != "" {
			_, _ = io.WriteString(conn, response)
		}
	}()
	return listener.Addr().(*net.TCPAddr).Port
}

// Given a response aborted mid-stream — a 2xx announcing more bytes than it
// sends, or a connection closed before any response — when either engine
// probes, then the truncated 2xx is NEVER reported healthy: the probe fails
// with a bounded fixed diagnostic that carries neither the header values nor
// the partial body.
func TestProbeFailsOnAbortedIncompleteResponse(t *testing.T) {
	const authCanary = "Bearer super-secret-canary"
	cases := []struct {
		name     string
		response string
	}{
		{"truncated body after 200",
			"HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\npartial"},
		{"closed before any response", ""},
	}
	for _, tc := range cases {
		for _, engine := range probeEngines() {
			t.Run(engine.name+"/"+tc.name, func(t *testing.T) {
				port := startAbortedResponseServer(t, tc.response)
				hc := probeSpec()
				hc.Headers = map[string]string{"Authorization": authCanary}
				stdout, stderr, code := runProbe(t, engine.runtimeName, port, hc)

				if code != 1 {
					t.Fatalf("exit = %d (stderr = %q), want 1: an aborted "+
						"response is never healthy", code, stderr)
				}
				assertBoundedDiagnostic(t, stdout, stderr, fixedFailureReasons...)
				if strings.Contains(stderr, authCanary) ||
					strings.Contains(stderr, "partial") {
					t.Fatalf("diagnostic leaked header or body text: %q", stderr)
				}
			})
		}
	}
}

// Given a malformed headers argument (a shape Relay never produces), when
// either engine runs, then the probe reports the fixed argument diagnostic
// instead of a traceback, a crash, or a healthy verdict.
func TestProbeRejectsMalformedHeadersArgument(t *testing.T) {
	for _, engine := range probeEngines() {
		t.Run(engine.name, func(t *testing.T) {
			cfg, err := serviceHealthConfig(
				engine.runtimeName, 8080, probeSpec())
			if err != nil {
				t.Fatalf("serviceHealthConfig: %v", err)
			}
			args := append(append([]string{}, cfg.Test[2:]...), "{not-json")
			stdout, stderr, code := runProbeCommand(t, cfg.Test[1], args)

			if code != 1 {
				t.Fatalf("exit = %d (stderr = %q), want 1", code, stderr)
			}
			if want := "relay healthcheck: invalid probe arguments\n"; stderr != want {
				t.Fatalf("stderr = %q, want %q", stderr, want)
			}
			if stdout != "" {
				t.Fatalf("stdout = %q, want silence", stdout)
			}
		})
	}
}
