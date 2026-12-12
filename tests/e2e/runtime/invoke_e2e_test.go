//go:build e2e && !relayincontainer

// Manual-invocation E2E: `relay app invoke` across the whole stack for BOTH
// language apps — real image builds, real execution containers, the real
// bootstraps' result capture, the real worker query socket, and the real CLI
// writer. Each handler returns an object, null, or a falsy number selected by
// the event, and stdout must be EXACTLY the captured JSON line with nothing on
// stderr. The failure suite drives a handler exception and a result-capture
// serialization failure: each must exit nonzero with empty stdout and run every
// matching handler exactly once. The aggregate suite drives nine individually
// valid large captures through the same live path and requires a complete
// ordered array beyond the former 8 MiB aggregate ceiling.
package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/cli"
	"relay/internal/observability/metrics"
	"relay/internal/runner"
	"relay/internal/state"
	"relay/internal/testutil"
	"relay/internal/worker"
)

// invokeAppTemplate is the single always-matching rule both fixture apps use,
// so every event is a single-match manual invocation whose stdout is one raw
// captured result.
const invokeAppTemplate = `
runtime: %s
events:
  - handler: %s
    pattern: {}
`

// writeInvokePythonApp installs a python3.14 app whose echo handler branches
// on event.kind: an object echo, None for null, and 0 for falsy.
func writeInvokePythonApp(t *testing.T) app.App {
	t.Helper()
	dir := t.TempDir()
	template := strings.TrimPrefix(
		fmt.Sprintf(invokeAppTemplate, "python3.14", "handler.echo"), "\n")
	writeFile(t, dir, "template.yaml", template)
	writeFile(t, dir, "handler.py", `
def echo(event, context):
    kind = event.get("kind")
    if kind == "null":
        return None
    if kind == "falsy":
        return 0
    return {"kind": kind, "value": event.get("value")}
`)
	tmpl, err := app.ParseTemplate([]byte(template))
	if err != nil {
		t.Fatalf("parse python template: %v", err)
	}
	return app.App{Name: "invoke-py", Dir: dir, Template: tmpl}
}

// writeInvokeNodeApp installs a nodejs24.x app whose echo handler branches on
// event.kind the same way as the Python fixture.
func writeInvokeNodeApp(t *testing.T) app.App {
	t.Helper()
	dir := t.TempDir()
	template := strings.TrimPrefix(
		fmt.Sprintf(invokeAppTemplate, "nodejs24.x", "index.echo"), "\n")
	writeFile(t, dir, "template.yaml", template)
	writeFile(t, dir, "index.js", `
export function echo(event, context) {
  if (event.kind === "null") return null;
  if (event.kind === "falsy") return 0;
  return { kind: event.kind, value: event.value };
}
`)
	tmpl, err := app.ParseTemplate([]byte(template))
	if err != nil {
		t.Fatalf("parse node template: %v", err)
	}
	return app.App{Name: "invoke-node", Dir: dir, Template: tmpl}
}

// runInvokeCLI runs `relay app invoke NAME EVENT` through the public command
// surface against the injected socket dependencies and returns both streams.
func runInvokeCLI(
	t *testing.T, ctx context.Context, deps cli.Dependencies, appName, event string,
) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	cmd := cli.New(slog.New(slog.NewTextHandler(io.Discard, nil)), &out, deps)
	cmd.Reader = strings.NewReader("")
	cmd.ErrWriter = &errOut
	err = cmd.Run(ctx, []string{"relay", "app", "invoke", appName, event})
	return out.String(), errOut.String(), err
}

// TestAppInvokeCapturedResultsEndToEnd builds both language apps against the
// real Docker daemon, wires the real runner behind the real worker query
// socket, and drives `relay app invoke` through the public CLI: an object
// result, a captured JSON null, and a falsy number must each arrive on stdout
// as the exact raw JSON line, with an empty stderr.
func TestAppInvokeCapturedResultsEndToEnd(t *testing.T) {
	testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	pyFn := writeInvokePythonApp(t)
	nodeFn := writeInvokeNodeApp(t)

	m, _ := newManager(t)
	pyPrepared, err := m.Prepare(ctx, pyFn)
	if err != nil {
		t.Fatalf("prepare python app: %v", err)
	}
	nodePrepared, err := m.Prepare(ctx, nodeFn)
	if err != nil {
		t.Fatalf("prepare node app: %v", err)
	}

	run := runner.New([]*runner.PreparedApp{
		runner.NewPrepared(pyFn, pyPrepared, m),
		runner.NewPrepared(nodeFn, nodePrepared, m),
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	// The socket lives under /tmp to stay inside the Unix sun_path limit.
	sockDir, err := os.MkdirTemp("", "relay-e2e-invoke-")
	if err != nil {
		t.Fatalf("socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	socketPath := filepath.Join(sockDir, "relay.sock")
	server, err := worker.NewSocketServer(
		socketPath, m, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	server.SetInvoker(run)
	t.Cleanup(func() { _ = server.Close() })

	deps := cli.Dependencies{
		SocketPath: socketPath,
		OpenState: func(context.Context) (*state.State, func(), error) {
			return nil, nil, errors.New("app invoke must not open the state DB")
		},
	}

	cases := []struct {
		name  string
		app   string
		event string
		want  string
	}{
		{"python object", "invoke-py", `{"kind":"object","value":7}`, `{"kind":"object","value":7}` + "\n"},
		{"python null", "invoke-py", `{"kind":"null"}`, "null\n"},
		{"python falsy", "invoke-py", `{"kind":"falsy"}`, "0\n"},
		{"node object", "invoke-node", `{"kind":"object","value":7}`, `{"kind":"object","value":7}` + "\n"},
		{"node null", "invoke-node", `{"kind":"null"}`, "null\n"},
		{"node falsy", "invoke-node", `{"kind":"falsy"}`, "0\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, errOut, err := runInvokeCLI(t, ctx, deps, tc.app, tc.event)
			if err != nil {
				t.Fatalf("app invoke: %v (stderr %q)", err, errOut)
			}
			if errOut != "" {
				t.Fatalf("stderr = %q, want empty on success", errOut)
			}
			if out != tc.want {
				t.Fatalf("stdout = %q, want exactly %q", out, tc.want)
			}
			if !json.Valid([]byte(strings.TrimSpace(out))) {
				t.Fatalf("stdout = %q, want clean JSON", out)
			}
		})
	}
}

// The aggregate fixture's sizing contract: each big handler captures a JSON
// string comfortably under the runtime's 1 MiB result-frame cap, while
// invokeBigHandlers of them together exceed the former 8 MiB aggregate
// ceiling — individually valid captures that must stream as one array.
const (
	invokeBigResultChars = 930 * 1024
	invokeBigHandlers    = 9
)

// writeInvokeFailurePythonApp installs a python3.14 app with two rule groups
// selected by event.kind: kind:[raise] runs handler.boom, which raises, and
// kind:[big] runs the invokeBigHandlers distinct bigN handlers, each returning
// the same oversized-but-frame-valid payload.
func writeInvokeFailurePythonApp(t *testing.T) app.App {
	t.Helper()
	dir := t.TempDir()
	rules := `runtime: python3.14
events:
  - handler: handler.boom
    pattern:
      kind: [raise]
`
	module := fmt.Sprintf(`
def boom(event, context):
    raise ValueError("e2e handler boom")

def _payload():
    return "x" * %d
`, invokeBigResultChars)
	for i := range invokeBigHandlers {
		rules += fmt.Sprintf(
			"  - handler: handler.big%d\n    pattern:\n      kind: [big]\n", i)
		module += fmt.Sprintf(`
def big%d(event, context):
    return _payload()
`, i)
	}
	writeFile(t, dir, "template.yaml", rules)
	writeFile(t, dir, "handler.py", module)
	tmpl, err := app.ParseTemplate([]byte(rules))
	if err != nil {
		t.Fatalf("parse python template: %v", err)
	}
	return app.App{Name: "invoke-fail-py", Dir: dir, Template: tmpl}
}

// writeInvokeCaptureNodeApp installs a nodejs24.x app whose capture handler
// returns a Map — a value the result-capture contract cannot serialize — so the
// invocation fails as a post-handler capture error, not a handler exception.
func writeInvokeCaptureNodeApp(t *testing.T) app.App {
	t.Helper()
	dir := t.TempDir()
	template := `runtime: nodejs24.x
events:
  - handler: index.capture
    pattern:
      kind: [capture]
`
	writeFile(t, dir, "template.yaml", template)
	writeFile(t, dir, "index.js", `
export function capture(event, context) {
  return new Map([["unsupported", "value"]]);
}
`)
	tmpl, err := app.ParseTemplate([]byte(template))
	if err != nil {
		t.Fatalf("parse node template: %v", err)
	}
	return app.App{Name: "invoke-fail-node", Dir: dir, Template: tmpl}
}

// invokeHandlerAttempts reads the runner's per-attempt invocation counter for
// one app/handler from the registry the test wired into the runner. Manual
// invocations record exactly one attempt per execution (an attempt that would
// retry is counted too), so a count above one proves the handler ran again.
func invokeHandlerAttempts(
	reg *metrics.Registry, outcome, appName, handler string,
) int64 {
	return reg.CounterLabels(metrics.MetricHandlerInvocations, []metrics.Label{
		{Name: "outcome", Value: outcome},
		{Name: "app", Value: appName},
		{Name: "handler", Value: handler},
	})
}

// requireInvokeFailure pins the shared failure contract of `relay app invoke`
// through the live stack: the command returns an error that cmd/main.go maps
// to a nonzero exit status, the worker classifies it as a failed invocation,
// stdout stays empty (a failure never emits result JSON), and the error names
// every expected cause fragment.
func requireInvokeFailure(t *testing.T, err error, stdout string, wants ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("app invoke succeeded; want a nonzero exit (stdout %q)", stdout)
	}
	var exitCoder interface{ ExitCode() int }
	if errors.As(err, &exitCoder) && exitCoder.ExitCode() == 0 {
		t.Fatalf("app invoke err = %v, want a nonzero exit status", err)
	}
	if !errors.Is(err, worker.ErrInvokeFailed) {
		t.Fatalf("app invoke err = %v, want worker.ErrInvokeFailed", err)
	}
	if stdout != "" {
		t.Fatalf("stdout = %q, want empty on failure", stdout)
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("app invoke err = %v, want it to mention %q", err, want)
		}
	}
}

// TestAppInvokeFailuresEndToEnd drives `relay app invoke` through the whole
// live stack — real image builds, real execution containers, the real
// bootstraps, the real worker query socket, and the real CLI: a Python handler
// exception and a Node result-capture serialization failure must exit nonzero
// with empty stdout, while nine individually frame-valid large captures must
// stream as one complete ordered array beyond the former aggregate ceiling. The
// per-attempt counters prove every matching handler ran exactly once — manual
// invocations never retry.
func TestAppInvokeFailuresEndToEnd(t *testing.T) {
	testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	pyFn := writeInvokeFailurePythonApp(t)
	nodeFn := writeInvokeCaptureNodeApp(t)

	m, _ := newManager(t)
	pyPrepared, err := m.Prepare(ctx, pyFn)
	if err != nil {
		t.Fatalf("prepare python app: %v", err)
	}
	nodePrepared, err := m.Prepare(ctx, nodeFn)
	if err != nil {
		t.Fatalf("prepare node app: %v", err)
	}

	attempts := metrics.New()
	run := runner.NewWithMetrics([]*runner.PreparedApp{
		runner.NewPrepared(pyFn, pyPrepared, m),
		runner.NewPrepared(nodeFn, nodePrepared, m),
	}, slog.New(slog.NewTextHandler(io.Discard, nil)), attempts)

	// The socket lives under /tmp to stay inside the Unix sun_path limit.
	sockDir, err := os.MkdirTemp("", "relay-e2e-invoke-fail-")
	if err != nil {
		t.Fatalf("socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	socketPath := filepath.Join(sockDir, "relay.sock")
	server, err := worker.NewSocketServer(
		socketPath, m, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	server.SetInvoker(run)
	t.Cleanup(func() { _ = server.Close() })

	deps := cli.Dependencies{
		SocketPath: socketPath,
		OpenState: func(context.Context) (*state.State, func(), error) {
			return nil, nil, errors.New("app invoke must not open the state DB")
		},
	}

	t.Run("python handler exception", func(t *testing.T) {
		out, _, err := runInvokeCLI(t, ctx, deps, "invoke-fail-py", `{"kind":"raise"}`)
		requireInvokeFailure(t, err, out,
			"invoke-fail-py", "handler.boom", "e2e handler boom")
		if n := invokeHandlerAttempts(
			attempts, "failure", "invoke-fail-py", "handler.boom"); n != 1 {
			t.Fatalf("failed attempts = %d, want exactly 1 (no automatic retry)", n)
		}
		if n := invokeHandlerAttempts(
			attempts, "success", "invoke-fail-py", "handler.boom"); n != 0 {
			t.Fatalf("successful attempts = %d, want 0", n)
		}
	})

	t.Run("node result-capture serialization failure", func(t *testing.T) {
		out, _, err := runInvokeCLI(t, ctx, deps, "invoke-fail-node", `{"kind":"capture"}`)
		requireInvokeFailure(t, err, out,
			"index.capture", "result capture failed", "unsupported captured result")
		if n := invokeHandlerAttempts(
			attempts, "failure", "invoke-fail-node", "index.capture"); n != 1 {
			t.Fatalf("failed attempts = %d, want exactly 1 (no automatic retry)", n)
		}
		if n := invokeHandlerAttempts(
			attempts, "success", "invoke-fail-node", "index.capture"); n != 0 {
			t.Fatalf("successful attempts = %d, want 0", n)
		}
	})

	// Aggregate size is no longer a failure: nine individually valid ~930 KiB
	// captures exceed the former 8 MiB aggregate ceiling but must stream through
	// the real socket and CLI as one complete ordered array.
	t.Run("aggregate beyond the former limit", func(t *testing.T) {
		out, errOut, err := runInvokeCLI(t, ctx, deps, "invoke-fail-py", `{"kind":"big"}`)
		if err != nil {
			t.Fatalf("aggregate invoke: %v (stderr %q)", err, errOut)
		}
		if errOut != "" {
			t.Fatalf("stderr = %q, want empty on success", errOut)
		}
		if len(out) <= 8<<20 {
			t.Fatalf("stdout = %d bytes, want the aggregate to exceed the former 8 MiB ceiling", len(out))
		}
		var decoded []struct {
			Handler string `json:"handler"`
			Result  string `json:"result"`
		}
		if err := json.Unmarshal([]byte(out), &decoded); err != nil {
			t.Fatalf("stdout is not a complete JSON array: %v", err)
		}
		if len(decoded) != invokeBigHandlers {
			t.Fatalf("decoded results = %d, want %d", len(decoded), invokeBigHandlers)
		}
		for i := range decoded {
			wantHandler := fmt.Sprintf("handler.big%d", i)
			if decoded[i].Handler != wantHandler {
				t.Fatalf("decoded[%d].Handler = %q, want %q (declaration order)", i, decoded[i].Handler, wantHandler)
			}
			if len(decoded[i].Result) != invokeBigResultChars {
				t.Fatalf("decoded[%d].Result = %d chars, want %d", i, len(decoded[i].Result), invokeBigResultChars)
			}
		}
		for i := range invokeBigHandlers {
			handler := fmt.Sprintf("handler.big%d", i)
			if n := invokeHandlerAttempts(
				attempts, "success", "invoke-fail-py", handler); n != 1 {
				t.Fatalf("%s successful attempts = %d, want exactly 1 "+
					"(streaming never re-runs a handler)", handler, n)
			}
			if n := invokeHandlerAttempts(
				attempts, "failure", "invoke-fail-py", handler); n != 0 {
				t.Fatalf("%s failed attempts = %d, want 0", handler, n)
			}
		}
	})
}
