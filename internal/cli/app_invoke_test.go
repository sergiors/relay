//go:build !integration && !e2e

package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"relay/internal/app"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/worker"
)

// fakeInvoker records manual-invocation calls for CLI tests, so `relay app
// invoke` can be exercised end to end through the real worker socket without
// Docker or a live runtime pool. It returns the captured handler results the
// worker forwards to the command's stdout.
type fakeInvoker struct {
	mu      sync.Mutex
	calls   int
	name    string
	event   map[string]any
	invoked int
	results []runner.ManualHandlerResult
	err     error
}

func (f *fakeInvoker) InvokeAppStream(
	_ context.Context, name string, event map[string]any,
	onBegin func(invoked int) error,
	onResult func(runner.ManualHandlerResult) error,
) (int, error) {
	f.mu.Lock()
	f.calls++
	f.name = name
	f.event = event
	invoked, results, err := f.invoked, f.results, f.err
	f.mu.Unlock()
	if err != nil {
		return 0, err
	}
	if onBegin != nil {
		if err := onBegin(invoked); err != nil {
			return 0, err
		}
	}
	for _, result := range results {
		if onResult == nil {
			continue
		}
		if err := onResult(result); err != nil {
			return 0, err
		}
	}
	return invoked, nil
}

func (f *fakeInvoker) snapshot() (calls int, name string, event map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.name, f.event
}

// capturedHandler builds one conforming manual-invocation result: the manual
// path always requests capture, so a successful handler carries raw result
// JSON.
func capturedHandler(handler, raw string) runner.ManualHandlerResult {
	return runner.ManualHandlerResult{
		Handler: handler,
		Result: runtime.ExecutionResult{
			Result:    json.RawMessage(raw),
			HasResult: true,
		},
	}
}

// invokeDeps returns the minimal dependencies for `app invoke`, whose only
// seam is the worker socket. The state opener fails loudly with an
// invoke-specific message so an accidental database dependency is caught, and
// the socket lives under /tmp to stay inside the Unix sun_path limit. Like the
// default testDeps, it never needs PostgreSQL, so the focused invoke tests
// always run.
func invokeDeps(t *testing.T) Dependencies {
	t.Helper()
	sockDir, err := os.MkdirTemp("/tmp", "relay-cli-sock-")
	if err != nil {
		t.Fatalf("short temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	return Dependencies{
		SocketPath: filepath.Join(sockDir, "relay.sock"),
		OpenState: func(context.Context) (*state.State, func(), error) {
			return nil, nil, errors.New("app invoke must not open the state DB")
		},
	}
}

// trackingReader records reads so a test can prove stdin was never touched.
// A read must never be needed to prove absence of an implicit source.
type trackingReader struct {
	reads int
}

func (r *trackingReader) Read([]byte) (int, error) {
	r.reads++
	return 0, io.EOF
}

// TestAppInvokeInlineJSON verifies the positional JSON form: the event object
// reaches the worker's invoker and the captured handler result is written
// verbatim to stdout as raw JSON.
func TestAppInvokeInlineJSON(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{
		invoked: 1,
		results: []runner.ManualHandlerResult{
			capturedHandler("index.run", `{"status":"ok"}`),
		},
	}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	out, stderr, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{"event_name":"INSERT"}`)
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if out != "{\"status\":\"ok\"}\n" {
		t.Fatalf("stdout = %q, want the raw captured result JSON", out)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
	calls, name, event := inv.snapshot()
	if calls != 1 || name != "fn" {
		t.Fatalf("invoker calls/name = %d/%q, want 1/fn", calls, name)
	}
	if event["event_name"] != "INSERT" {
		t.Fatalf("invoker event = %#v", event)
	}
}

// TestAppInvokeMultipleMatchesOrderedArray verifies several matching handlers
// answer stdout as an ordered JSON array of {"handler","result"} objects,
// preserving the runner's declaration order.
func TestAppInvokeMultipleMatchesOrderedArray(t *testing.T) {
	deps := invokeDeps(t)
	startTestSocketWithInvoker(t, deps.SocketPath, &fakeInvoker{
		invoked: 3,
		results: []runner.ManualHandlerResult{
			capturedHandler("a.one", `{"n":1}`),
			capturedHandler("b.two", `{"n":2}`),
			capturedHandler("c.three", `null`),
		},
	})

	out, stderr, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	want := `[{"handler":"a.one","result":{"n":1}},{"handler":"b.two","result":{"n":2}},{"handler":"c.three","result":null}]` + "\n"
	if out != want {
		t.Fatalf("stdout = %q, want %q", out, want)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
}

// TestAppInvokeNoMatch verifies a zero-handler invocation keeps stdout free of
// non-JSON output: the diagnostic goes to stderr.
func TestAppInvokeNoMatch(t *testing.T) {
	deps := invokeDeps(t)
	startTestSocketWithInvoker(t, deps.SocketPath, &fakeInvoker{invoked: 0})

	out, stderr, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if out != "" {
		t.Fatalf("stdout = %q, want empty (stdout carries only JSON results)", out)
	}
	if stderr != "No matching handlers\n" {
		t.Fatalf("stderr = %q, want the no-match line", stderr)
	}
}

// TestAppInvokeInvokedWithoutCapture verifies a worker response that reports
// handlers without their captured results is a hard failure: nonzero exit,
// empty stdout — a missing result set is never presented as success.
func TestAppInvokeInvokedWithoutCapture(t *testing.T) {
	deps := invokeDeps(t)
	startTestSocketWithInvoker(t, deps.SocketPath, &fakeInvoker{invoked: 1})

	out, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err == nil || !strings.Contains(err.Error(), "app invoke") {
		t.Fatalf("err = %v, want an app invoke error", err)
	}
	if !strings.Contains(err.Error(), "the handlers may have executed") {
		t.Fatalf("err = %v, want the may-have-executed guidance", err)
	}
	if out != "" {
		t.Fatalf("stdout = %q, want empty (no partial or invalid JSON on failure)", out)
	}
}

// TestAppInvokePartialResultSetRejected verifies a partial captured-result set
// (fewer results than invoked handlers) exits nonzero and never emits a
// completed JSON array: the opened array is left unterminated.
func TestAppInvokePartialResultSetRejected(t *testing.T) {
	deps := invokeDeps(t)
	startTestSocketWithInvoker(t, deps.SocketPath, &fakeInvoker{
		invoked: 3,
		results: []runner.ManualHandlerResult{
			capturedHandler("a.one", `{"n":1}`),
			capturedHandler("b.two", `{"n":2}`),
		},
	})

	out, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err == nil || !strings.Contains(err.Error(), "app invoke") {
		t.Fatalf("err = %v, want an app invoke error", err)
	}
	if !strings.Contains(err.Error(), "3 handler(s) but 2 result(s)") {
		t.Fatalf("err = %v, want the result-count diagnostic", err)
	}
	if json.Valid([]byte(out)) {
		t.Fatalf("stdout = %q, want incomplete JSON on a failed partial stream", out)
	}
}

// TestAppInvokeEmptyCapturedResultRejected verifies HasResult=true with nil or
// empty raw bytes is not interpreted as a captured null: the command exits
// nonzero with empty stdout, while the literal null member stays valid
// (TestAppInvokeMultipleMatchesOrderedArray).
func TestAppInvokeEmptyCapturedResultRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  json.RawMessage
	}{
		{"nil raw", nil},
		{"empty raw", json.RawMessage{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deps := invokeDeps(t)
			startTestSocketWithInvoker(t, deps.SocketPath, &fakeInvoker{
				invoked: 1,
				results: []runner.ManualHandlerResult{
					{Handler: "a.one", Result: runtime.ExecutionResult{HasResult: true, Result: tc.raw}},
				},
			})

			out, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
			if err == nil || !strings.Contains(err.Error(), "app invoke") {
				t.Fatalf("err = %v, want an app invoke error", err)
			}
			if out != "" {
				t.Fatalf("stdout = %q, want empty (an empty capture is never null)", out)
			}
		})
	}
}

// TestAppInvokeRejectsUnvalidatedMismatchedResponse pins the CLI's local
// guard: even a worker stream that bypasses the socket server's own validation —
// a begin count with fewer result frames — exits nonzero and never emits a
// completed JSON array.
func TestAppInvokeRejectsUnvalidatedMismatchedResponse(t *testing.T) {
	deps := invokeDeps(t)
	ln, err := net.Listen("unix", deps.SocketPath)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		if _, readErr := bufio.NewReader(conn).ReadBytes('\n'); readErr != nil {
			return
		}
		// Deliberately inconsistent: 2 handlers reported, 1 result then end.
		_, _ = io.WriteString(conn,
			`{"type":"begin","invoked":2}`+"\n"+
				`{"type":"result","index":0,"handler":"a.one","result":{"n":1}}`+"\n"+
				`{"type":"end"}`+"\n")
	}()

	out, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err == nil || !strings.Contains(err.Error(), "app invoke") {
		t.Fatalf("err = %v, want an app invoke error", err)
	}
	if json.Valid([]byte(out)) && out != "" {
		t.Fatalf("stdout = %q, want incomplete/empty output, never a completed JSON array", out)
	}
}

// serveRawInvokeResponse accepts one invoke request and writes raw as the whole
// response stream, then closes. It lets CLI tests model a transport that dies
// before the terminal end frame.
func serveRawInvokeResponse(t *testing.T, path, raw string) {
	t.Helper()
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		if _, readErr := bufio.NewReader(conn).ReadBytes('\n'); readErr != nil {
			return
		}
		_, _ = io.WriteString(conn, raw)
	}()
}

// TestAppInvokeTruncatedSingleResultLeavesEmptyStdout verifies the single-result
// atomicity strategy: the one bounded result is buffered until the end frame, so
// a transport failure leaves stdout empty and the command nonzero.
func TestAppInvokeTruncatedSingleResultLeavesEmptyStdout(t *testing.T) {
	deps := invokeDeps(t)
	serveRawInvokeResponse(t, deps.SocketPath,
		`{"type":"begin","invoked":1}`+"\n"+
			`{"type":"result","index":0,"handler":"a.one","result":{"n":1}}`+"\n")

	out, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err == nil || !strings.Contains(err.Error(), "app invoke") {
		t.Fatalf("err = %v, want an app invoke error", err)
	}
	if out != "" {
		t.Fatalf("stdout = %q, want empty (a single result is not written before end)", out)
	}
}

// TestAppInvokeTruncatedMultiResultLeavesIncompleteJSON verifies the multi-result
// strategy: results stream into an array, but the closing bracket is withheld
// until the end frame, so a transport failure can only leave invalid JSON.
func TestAppInvokeTruncatedMultiResultLeavesIncompleteJSON(t *testing.T) {
	deps := invokeDeps(t)
	serveRawInvokeResponse(t, deps.SocketPath,
		`{"type":"begin","invoked":2}`+"\n"+
			`{"type":"result","index":0,"handler":"a.one","result":{"n":1}}`+"\n"+
			`{"type":"result","index":1,"handler":"b.two","result":{"n":2}}`+"\n")

	out, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err == nil || !strings.Contains(err.Error(), "app invoke") {
		t.Fatalf("err = %v, want an app invoke error", err)
	}
	if json.Valid([]byte(out)) {
		t.Fatalf("stdout = %q, want incomplete JSON after a truncated stream", out)
	}
	if !strings.Contains(out, `"a.one"`) || !strings.Contains(out, `"b.two"`) {
		t.Fatalf("stdout = %q, want the streamed entries preserved before failure", out)
	}
}

// TestAppInvokeAggregateBeyondOldLimit drives the real worker socket and real CLI
// writer with nine individually valid ~1 MiB results. The aggregate output
// exceeds the former 8 MiB ceiling and must still be one complete ordered JSON
// array.
func TestAppInvokeAggregateBeyondOldLimit(t *testing.T) {
	deps := invokeDeps(t)
	const count = 9
	payload := `"` + strings.Repeat("x", (1<<20)-2) + `"`
	results := make([]runner.ManualHandlerResult, count)
	for i := range results {
		results[i] = capturedHandler(fmt.Sprintf("handler.h%d", i), payload)
	}
	startTestSocketWithInvoker(t, deps.SocketPath, &fakeInvoker{
		invoked: count,
		results: results,
	})

	out, stderr, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err != nil {
		t.Fatalf("app invoke: %v (stderr %q)", err, stderr)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
	if len(out) <= 8<<20 {
		t.Fatalf("stdout = %d bytes, want the aggregate to exceed the former 8 MiB ceiling", len(out))
	}
	var decoded []struct {
		Handler string          `json:"handler"`
		Result  json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatalf("stdout is not a complete JSON array: %v", err)
	}
	if len(decoded) != count {
		t.Fatalf("decoded results = %d, want %d", len(decoded), count)
	}
	for i := range decoded {
		if decoded[i].Handler != fmt.Sprintf("handler.h%d", i) {
			t.Fatalf("decoded[%d].Handler = %q, want declaration order", i, decoded[i].Handler)
		}
		if string(decoded[i].Result) != payload {
			t.Fatalf("decoded[%d] payload changed", i)
		}
	}
}

// TestAppInvokeStdinMarker verifies `NAME -` explicitly selects stdin, the
// payload is forwarded to the worker, and the captured result reaches stdout.
func TestAppInvokeStdinMarker(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{
		invoked: 1,
		results: []runner.ManualHandlerResult{
			capturedHandler("index.run", `{"via":"stdin"}`),
		},
	}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	out, stderr, err := runCLIWithDeps(t, deps, `{"event_name":"INSERT"}`, "app", "invoke", "fn", "-")
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if out != "{\"via\":\"stdin\"}\n" {
		t.Fatalf("stdout = %q, want the raw captured result JSON", out)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
	if _, _, event := inv.snapshot(); event["event_name"] != "INSERT" {
		t.Fatalf("invoker event = %#v", event)
	}
}

// TestAppInvokeStdinMultiline verifies a pretty-printed, multiline JSON object
// on stdin is read whole, decoded by the worker's invoker, and answered with
// the captured result on stdout.
func TestAppInvokeStdinMultiline(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{
		invoked: 1,
		results: []runner.ManualHandlerResult{
			capturedHandler("index.run", `{"nested":{"id":9}}`),
		},
	}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	stdin := "{\n  \"event_name\": \"INSERT\",\n  \"nested\": {\"id\": 9}\n}\n"
	out, _, err := runCLIWithDeps(t, deps, stdin, "app", "invoke", "fn", "-")
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if out != "{\"nested\":{\"id\":9}}\n" {
		t.Fatalf("stdout = %q, want the raw captured result JSON", out)
	}
	_, _, event := inv.snapshot()
	if event["event_name"] != "INSERT" {
		t.Fatalf("invoker event = %#v", event)
	}
	nested, ok := event["nested"].(map[string]any)
	if !ok || nested["id"] != float64(9) {
		t.Fatalf("invoker nested = %#v, want map with id 9", event["nested"])
	}
}

// TestAppInvokeInvalidStdinJSON verifies malformed JSON from stdin is reported
// locally as an invalid-event error and never dials the worker.
func TestAppInvokeInvalidStdinJSON(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, `{"event_name":`, "app", "invoke", "fn", "-")
	if err == nil || !strings.Contains(err.Error(), "app invoke: invalid event JSON") {
		t.Fatalf("err = %v, want invalid event JSON error", err)
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeInlineIgnoresNonemptyStdin verifies inline JSON is authoritative:
// it succeeds and is used even when stdin carries a different payload, because
// only `-` selects stdin.
func TestAppInvokeInlineIgnoresNonemptyStdin(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{
		invoked: 1,
		results: []runner.ManualHandlerResult{
			capturedHandler("index.run", `{"from":"argument"}`),
		},
	}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	out, _, err := runCLIWithDeps(t, deps, `{"from":"stdin"}`,
		"app", "invoke", "fn", `{"from":"argument"}`)
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if out != "{\"from\":\"argument\"}\n" {
		t.Fatalf("stdout = %q, want the raw captured result JSON", out)
	}
	calls, name, event := inv.snapshot()
	if calls != 1 || name != "fn" {
		t.Fatalf("invoker calls/name = %d/%q, want 1/fn", calls, name)
	}
	if event["from"] != "argument" {
		t.Fatalf("invoker event = %#v, want the positional payload", event)
	}
}

// TestResolveInvokeEventInlineDoesNotReadStdin verifies an inline positional
// event never touches the injected reader.
func TestResolveInvokeEventInlineDoesNotReadStdin(t *testing.T) {
	stdin := &trackingReader{}
	raw, err := resolveInvokeEvent([]string{`{"from":"argument"}`}, stdin)
	if err != nil {
		t.Fatalf("resolveInvokeEvent: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil || got["from"] != "argument" {
		t.Fatalf("raw = %q, decode err = %v (got %#v)", raw, err, got)
	}
	if stdin.reads != 0 {
		t.Fatalf("stdin reads = %d, want 0 for an inline event", stdin.reads)
	}
}

// TestAppInvokeInlineWithBlankStdin verifies whitespace-only piped stdin is not
// a competing source: the positional event is used.
func TestAppInvokeInlineWithBlankStdin(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{
		invoked: 1,
		results: []runner.ManualHandlerResult{
			capturedHandler("index.run", `{"from":"argument"}`),
		},
	}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	out, _, err := runCLIWithDeps(t, deps, "  \n", "app", "invoke", "fn", `{"from":"argument"}`)
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if out != "{\"from\":\"argument\"}\n" {
		t.Fatalf("stdout = %q, want the raw captured result JSON", out)
	}
	if _, _, event := inv.snapshot(); event["from"] != "argument" {
		t.Fatalf("invoker event = %#v, want the positional payload", event)
	}
}

// TestAppInvokeEmptyInlineNoFallback verifies an explicitly empty positional
// event is a usage error even when stdin carries a valid payload: stdin is
// never an implicit fallback.
func TestAppInvokeEmptyInlineNoFallback(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, `{"a":1}`, "app", "invoke", "fn", "")
	if err == nil || !strings.Contains(err.Error(), "no event provided") {
		t.Fatalf("err = %v, want no-event error", err)
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeEventFlagRemoved verifies the removed --event flag is rejected
// as an unknown flag when it appears before NAME, and no legacy event path is
// honored.
func TestAppInvokeEventFlagRemoved(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "--event", `{"a":1}`, "fn")
	if err == nil || !strings.Contains(err.Error(), "flag provided but not defined") ||
		!strings.Contains(err.Error(), "event") {
		t.Fatalf("err = %v, want an unknown --event flag error", err)
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeEventFlagAfterNameRejected verifies a trailing --event is not
// silently swallowed after NAME: parsing stops at the first positional, so the
// flag text and its value are extra arguments.
func TestAppInvokeEventFlagAfterNameRejected(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", "--event", `{"a":1}`)
	if err == nil || !strings.Contains(err.Error(), "app invoke: too many arguments") {
		t.Fatalf("err = %v, want too-many-arguments", err)
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeFileFlagUnknown verifies the removed --file flag is rejected as
// an unknown flag and no legacy file path is honored.
func TestAppInvokeFileFlagUnknown(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "--file", "event.json", "fn")
	if err == nil || !strings.Contains(err.Error(), "flag provided but not defined") ||
		!strings.Contains(err.Error(), "file") {
		t.Fatalf("err = %v, want an unknown --file flag error", err)
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeInvalidJSON verifies malformed inline JSON is rejected locally
// with a clear error and never dials the worker.
func TestAppInvokeInvalidJSON(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{not json`)
	if err == nil || !strings.Contains(err.Error(), "app invoke: invalid event JSON") {
		t.Fatalf("err = %v, want invalid event JSON error", err)
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeNonObjectJSONRejected verifies arrays, scalars, and null are
// rejected identically from the inline argument and stdin: the matcher is
// defined over a JSON object. Null has a specific message so it is
// distinguishable from a mere syntax error.
func TestAppInvokeNonObjectJSONRejected(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	payloads := []struct {
		name    string
		payload string
		want    string
	}{
		{"array", `[1,2]`, "must be a JSON object"},
		{"string", `"str"`, "must be a JSON object"},
		{"number", `42`, "must be a JSON object"},
		{"bool", `true`, "must be a JSON object"},
		{"null", `null`, "must be a JSON object, not null"},
	}
	for _, p := range payloads {
		for _, source := range []string{"inline", "stdin"} {
			t.Run(p.name+"/"+source, func(t *testing.T) {
				args := []string{"app", "invoke", "fn"}
				stdin := ""
				if source == "inline" {
					args = append(args, p.payload)
				} else {
					args = append(args, "-")
					stdin = p.payload
				}
				_, _, err := runCLIWithDeps(t, deps, stdin, args...)
				if err == nil || !strings.Contains(err.Error(), p.want) {
					t.Fatalf("payload %q via %s: err = %v, want %q", p.payload, source, err, p.want)
				}
			})
		}
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeBareNameIgnoresPipedStdin verifies a bare NAME never reads
// stdin: even a valid piped payload is ignored and the command is a usage
// error naming both accepted forms.
func TestAppInvokeBareNameIgnoresPipedStdin(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, `{"a":1}`, "app", "invoke", "fn")
	if err == nil || !strings.Contains(err.Error(), "no event provided") {
		t.Fatalf("err = %v, want no-event error", err)
	}
	for _, want := range []string{"JSON object", "-"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v, want guidance mentioning %q", err, want)
		}
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestResolveInvokeEventBareNameDoesNotReadStdin verifies the bare-name path
// never dereferences the reader: a tracked reader must record zero reads.
func TestResolveInvokeEventBareNameDoesNotReadStdin(t *testing.T) {
	for _, args := range [][]string{nil, {}} {
		stdin := &trackingReader{}
		_, err := resolveInvokeEvent(args, stdin)
		if err == nil || !strings.Contains(err.Error(), "no event provided") {
			t.Fatalf("args %v: err = %v, want no-event error", args, err)
		}
		if stdin.reads != 0 {
			t.Fatalf("args %v: stdin reads = %d, want 0", args, stdin.reads)
		}
	}
}

// TestResolveInvokeEventStdinMarker verifies `-` reads the raw object from the
// supplied reader.
func TestResolveInvokeEventStdinMarker(t *testing.T) {
	raw, err := resolveInvokeEvent([]string{"-"}, strings.NewReader(`{"a":1}`))
	if err != nil {
		t.Fatalf("resolveInvokeEvent: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil || got["a"] != float64(1) {
		t.Fatalf("raw = %q, decode err = %v (got %#v)", raw, err, got)
	}
}

// TestResolveInvokeEventStdinMarkerNoReader verifies `-` with no available
// reader is the no-payload usage error rather than a panic.
func TestResolveInvokeEventStdinMarkerNoReader(t *testing.T) {
	_, err := resolveInvokeEvent([]string{"-"}, nil)
	if err == nil || !strings.Contains(err.Error(), "no event provided") {
		t.Fatalf("err = %v, want no-event error", err)
	}
}

// TestResolveInvokeEventStdinMarkerEmpty verifies an empty or whitespace-only
// stdin payload is the no-payload usage error.
func TestResolveInvokeEventStdinMarkerEmpty(t *testing.T) {
	for _, stdin := range []string{"", "   \n\t"} {
		_, err := resolveInvokeEvent([]string{"-"}, strings.NewReader(stdin))
		if err == nil || !strings.Contains(err.Error(), "no event provided") {
			t.Fatalf("stdin %q: err = %v, want no-event error", stdin, err)
		}
	}
}

// TestResolveInvokeEventStdinMarkerReadError verifies a stdin read failure is
// reported as a wrapped read error and never parsed.
func TestResolveInvokeEventStdinMarkerReadError(t *testing.T) {
	_, err := resolveInvokeEvent([]string{"-"}, errReader{data: `{"a":1}`})
	if err == nil || !strings.Contains(err.Error(), "app invoke: read stdin") {
		t.Fatalf("err = %v, want a stdin read error", err)
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err = %v, want the underlying read error", err)
	}
}

// TestAppInvokeStdinMarkerEmptyPayload verifies `NAME -` with no payload on
// stdin is a usage error, not a silent success.
func TestAppInvokeStdinMarkerEmptyPayload(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, "   \n", "app", "invoke", "fn", "-")
	if err == nil || !strings.Contains(err.Error(), "no event provided") {
		t.Fatalf("err = %v, want no-event error", err)
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeWhitespaceInline verifies a whitespace-only inline argument is
// the no-payload usage error.
func TestAppInvokeWhitespaceInline(t *testing.T) {
	stdin := &trackingReader{}
	_, err := resolveInvokeEvent([]string{"  \n"}, stdin)
	if err == nil || !strings.Contains(err.Error(), "no event provided") {
		t.Fatalf("err = %v, want no-event error", err)
	}
	if stdin.reads != 0 {
		t.Fatalf("stdin reads = %d, want 0", stdin.reads)
	}
}

// TestAppInvokeStdinMarkerReadError verifies a failing stdin read through the
// full command path is reported as a read error and never dials the worker.
func TestAppInvokeStdinMarkerReadError(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{invoked: 1}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	var out, errOut bytes.Buffer
	cmd := New(slog.New(slog.NewTextHandler(io.Discard, nil)), &out, deps)
	cmd.Reader = errReader{data: `{"a":1}`}
	cmd.ErrWriter = &errOut
	err := cmd.Run(t.Context(), []string{"relay", "app", "invoke", "fn", "-"})
	if err == nil || !strings.Contains(err.Error(), "app invoke: read stdin") {
		t.Fatalf("err = %v, want a stdin read error", err)
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err = %v, want the underlying read error", err)
	}
	if out.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", out.String())
	}
	if calls, _, _ := inv.snapshot(); calls != 0 {
		t.Fatalf("invoker calls = %d, want 0", calls)
	}
}

// TestAppInvokeUnknownApp verifies the worker's unknown-app answer is surfaced
// as an error naming the app, so the operator sees the real cause.
func TestAppInvokeUnknownApp(t *testing.T) {
	deps := invokeDeps(t)
	inv := &fakeInvoker{err: fmt.Errorf("%w: %q", runner.ErrAppNotFound, "ghost")}
	startTestSocketWithInvoker(t, deps.SocketPath, inv)

	_, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "ghost", `{}`)
	if err == nil || !strings.Contains(err.Error(), "app invoke") {
		t.Fatalf("err = %v, want an app invoke error", err)
	}
	if !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("err = %v, want it to name the unknown app", err)
	}
}

// TestAppInvokeWorkerUnavailable verifies a missing worker socket is a hard
// error (there is no offline fallback for a manual invocation) and the error is
// clear.
func TestAppInvokeWorkerUnavailable(t *testing.T) {
	deps := invokeDeps(t)
	// No socket server started at deps.SocketPath.

	_, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err == nil || !strings.Contains(err.Error(), "app invoke") {
		t.Fatalf("err = %v, want an app invoke error", err)
	}
}

// TestAppInvokeTooManyArgs verifies extra positional arguments are a usage
// error. Parsing stops at NAME, so trailing tokens are never mistaken for
// flags.
func TestAppInvokeTooManyArgs(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"inline plus extra", []string{"fn", `{}`, "extra"}},
		{"stdin marker plus extra", []string{"fn", "-", "extra"}},
		{"trailing legacy flag", []string{"fn", "--event", `{}`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			deps := invokeDeps(t)
			inv := &fakeInvoker{invoked: 1}
			startTestSocketWithInvoker(t, deps.SocketPath, inv)

			args := append([]string{"app", "invoke"}, tc.args...)
			_, _, err := runCLIWithDeps(t, deps, `{"a":1}`, args...)
			if err == nil || !strings.Contains(err.Error(), "app invoke: too many arguments") {
				t.Fatalf("err = %v, want too-many-arguments", err)
			}
			if calls, _, _ := inv.snapshot(); calls != 0 {
				t.Fatalf("invoker calls = %d, want 0", calls)
			}
		})
	}
}

// TestAppInvokeMissingName verifies the required NAME argument is enforced.
func TestAppInvokeMissingName(t *testing.T) {
	deps := invokeDeps(t)
	_, _, err := runCLIWithDeps(t, deps, "", "app", "invoke")
	if err == nil || !strings.Contains(err.Error(), "name") {
		t.Fatalf("err = %v, want a missing-NAME error", err)
	}
}

// TestAppInvokeHelp verifies `relay app invoke --help` renders the required
// event syntax and the user-facing contracts: a JSON-object event, explicit-
// only stdin, the live-worker requirement, and that manual invocations bypass
// retries and the dead-letter queue. It advertises neither the removed --event
// nor --file flags. Phrase assertions run on whitespace-flattened output so
// line wrapping cannot break them.
func TestAppInvokeHelp(t *testing.T) {
	out, _, err := runCLIWithDeps(t, invokeDeps(t), "", "app", "invoke", "--help")
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	flat := flattened(out)
	for _, want := range []string{
		"relay app invoke NAME JSON|-",
		"JSON object",
		"stdin is never read implicitly",
		"Requires a running worker",
		"bypass retries and the dead-letter queue",
		"result JSON is written to stdout",
	} {
		if !strings.Contains(flat, want) {
			t.Fatalf("help missing %q:\n%s", want, out)
		}
	}
	for _, removed := range []string{"--event", "--file"} {
		if strings.Contains(out, removed) {
			t.Fatalf("help still advertises the removed %s flag:\n%s", removed, out)
		}
	}
}

// TestAppHelpListsInvoke verifies the invoke subcommand is listed in the app
// help (and therefore the command is registered in the family).
func TestAppHelpListsInvoke(t *testing.T) {
	out, _, err := runCLIWithDeps(t, invokeDeps(t), "", "app", "--help")
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if !strings.Contains(out, "invoke") {
		t.Fatalf("function help must list invoke:\n%s", out)
	}
}

// TestAppInvokeDoesNotTouchStateDB verifies invoke never opens the state
// database: the injected opener fails loudly, yet the command succeeds through
// the socket.
func TestAppInvokeDoesNotTouchStateDB(t *testing.T) {
	deps := invokeDeps(t)
	startTestSocketWithInvoker(t, deps.SocketPath, &fakeInvoker{
		invoked: 1,
		results: []runner.ManualHandlerResult{
			capturedHandler("index.run", `{"ok":true}`),
		},
	})

	out, _, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err != nil {
		t.Fatalf("err = %v, want nil (invoke must not open the state DB)", err)
	}
	if out != "{\"ok\":true}\n" {
		t.Fatalf("stdout = %q, want the raw captured result JSON", out)
	}
}

// TestAppInvokeNoLogOnWriter verifies the command writer carries only the
// captured result JSON: no internal details or log output.
func TestAppInvokeNoLogOnWriter(t *testing.T) {
	deps := invokeDeps(t)
	startTestSocketWithInvoker(t, deps.SocketPath, &fakeInvoker{
		invoked: 1,
		results: []runner.ManualHandlerResult{
			capturedHandler("index.run", `{"status":"ok"}`),
		},
	})

	out, stderr, err := runCLIWithDeps(t, deps, "", "app", "invoke", "fn", `{}`)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if out != "{\"status\":\"ok\"}\n" {
		t.Fatalf("stdout = %q, want exactly the result JSON", out)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
}

// TestInvokerSatisfiesWorkerInterface is a compile-time-style assertion that the
// CLI test fake matches the worker's seam, so the socket wiring stays honest.
var _ worker.AppInvoker = (*fakeInvoker)(nil)

// cliTestExecutor is a minimal runner.Executor for the full-stack CLI test. It
// conforms to the capture contract: when capture is requested it returns raw
// result JSON echoing the handler, otherwise it omits the result member.
type cliTestExecutor struct {
	mu       sync.Mutex
	handlers []string
	captures []bool
}

func (e *cliTestExecutor) Execute(_ context.Context, _ *runtime.Prepared, handler string, _ []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.handlers = append(e.handlers, handler)
	e.captures = append(e.captures, captureResult)
	if !captureResult {
		return runtime.ExecutionResult{}, nil
	}
	return runtime.ExecutionResult{
		Result:    json.RawMessage(`{"handler":"` + handler + `"}`),
		HasResult: true,
	}, nil
}

func (e *cliTestExecutor) got() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.handlers...)
}

func (e *cliTestExecutor) gotCaptures() []bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]bool(nil), e.captures...)
}

// TestAppInvokeFullStack drives the real runner through the real worker socket
// via the CLI command, proving the whole stack end to end without Docker: a
// singly matching event prints the handler's raw captured JSON (and proves the
// manual path requested capture), a doubly matching event prints the ordered
// {"handler","result"} array, stdin works identically, a non-matching event
// reports on stderr with an empty stdout, and an unknown app surfaces the
// worker's error.
func TestAppInvokeFullStack(t *testing.T) {
	deps := invokeDeps(t)
	exec := &cliTestExecutor{}
	tmpl, err := app.ParseTemplate([]byte(`runtime: nodejs24.x
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
  - handler: events.audit.handler
    pattern:
      event_name: [INSERT]
`))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	prepared := runner.NewPrepared(
		app.App{Name: "user-events", Template: tmpl},
		&runtime.Prepared{Name: "user-events", Image: "x"},
		exec,
	)
	run := runner.New([]*runner.PreparedApp{prepared}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	startTestSocketWithInvoker(t, deps.SocketPath, run)

	out, stderr, err := runCLIWithDeps(t, deps, "",
		"app", "invoke", "user-events", `{"event_name":"INSERT"}`)
	if err != nil {
		t.Fatalf("matching inline invoke: %v", err)
	}
	want := `[{"handler":"events.created.handler","result":{"handler":"events.created.handler"}},{"handler":"events.audit.handler","result":{"handler":"events.audit.handler"}}]` + "\n"
	if out != want {
		t.Fatalf("stdout = %q, want the ordered result array %q", out, want)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
	if got := exec.got(); len(got) != 2 ||
		got[0] != "events.created.handler" || got[1] != "events.audit.handler" {
		t.Fatalf("executed handlers = %v, want declaration order", got)
	}
	for i, captured := range exec.gotCaptures() {
		if !captured {
			t.Fatalf("handler %d ran without result capture; manual invocations must capture", i)
		}
	}

	// The explicit stdin form must reach the same runner through the socket.
	out, _, err = runCLIWithDeps(t, deps, "{\n  \"event_name\": \"INSERT\"\n}\n",
		"app", "invoke", "user-events", "-")
	if err != nil {
		t.Fatalf("stdin matching invoke: %v", err)
	}
	if out != want {
		t.Fatalf("stdout = %q, want the same ordered result array", out)
	}
	if got := exec.got(); len(got) != 4 {
		t.Fatalf("executed handlers = %v, want the handlers to run again via stdin", got)
	}

	out, stderr, err = runCLIWithDeps(t, deps, "",
		"app", "invoke", "user-events", `{"event_name":"MODIFY"}`)
	if err != nil {
		t.Fatalf("non-matching invoke: %v", err)
	}
	if out != "" {
		t.Fatalf("stdout = %q, want empty for no match", out)
	}
	if stderr != "No matching handlers\n" {
		t.Fatalf("stderr = %q, want the no-match line", stderr)
	}

	_, _, err = runCLIWithDeps(t, deps, "", "app", "invoke", "ghost", `{}`)
	if err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("unknown function err = %v, want it to name ghost", err)
	}
}
