//go:build e2e

// DLQ replay fixtures for the black-box CLI E2E suite: the real worker query
// socket wired to a runner over a test executor, plus the recording executors
// the replay tests hold mid-flight. The production PostgreSQL DLQ opener is
// taken from cli.DefaultDependencies (the same function the real process
// wires), so no private seam is reachable from here.
package cli_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/cli"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/worker"
)

// dlqReplayRunnerOn wires the caller-built dependencies (deeper tests override
// deps.OpenDLQ afterwards) with the real runner over exec at deps.SocketPath.
// Two matching event rules: a replay must run only the recorded handler, not
// every matching rule.
func dlqReplayRunnerOn(t *testing.T, deps cli.Dependencies, exec runner.Executor) cli.Dependencies {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(`runtime: nodejs24.x
events:
  - handler: events.created.handler
    pattern: {}
  - handler: events.other.handler
    pattern: {}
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
	startTestSocketWithReplayer(t, deps.SocketPath, run)
	return deps
}

// startTestSocketWithReplayer starts a real worker query socket at path with the
// given DLQ replayer wired, so `relay dlq replay` can be exercised end to end
// against the live runner seam.
func startTestSocketWithReplayer(t *testing.T, path string, replayer worker.HandlerReplayer) {
	t.Helper()
	s, err := worker.NewSocketServer(
		path,
		fakePoolSnapshotter{pools: nil},
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewSocketServer: %v", err)
	}
	s.SetReplayer(replayer)
	t.Cleanup(func() { _ = s.Close() })
}

// blockingReplayExecutor is a runner.Executor that records the handler it ran
// and blocks inside Execute until Release is called, so a test can hold one
// CLI's replay mid-execution while another operation races the held claim. The
// executor deliberately ignores its context: the worker does not cancel an
// executing replay when the CLI disconnects, so the block is broken only by the
// test's release, never by cancellation.
type blockingReplayExecutor struct {
	mu          sync.Mutex
	handlers    []string
	completed   bool
	entered     chan struct{}
	release     chan struct{}
	onceEnter   sync.Once
	onceRelease sync.Once
}

func newBlockingReplayExecutor() *blockingReplayExecutor {
	return &blockingReplayExecutor{entered: make(chan struct{}), release: make(chan struct{})}
}

func (e *blockingReplayExecutor) Execute(
	_ context.Context, _ *runtime.Prepared, handler string, _ []byte, _ []string,
	captureResult bool) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	e.handlers = append(e.handlers, handler)
	e.mu.Unlock()
	e.onceEnter.Do(func() { close(e.entered) })
	<-e.release
	e.mu.Lock()
	e.completed = true
	e.mu.Unlock()
	return runtime.ExecutionResult{}, nil
}

// Release unblocks the executing handler (idempotent: every caller shares one
// close, so double cleanup is safe).
func (e *blockingReplayExecutor) Release() { e.onceRelease.Do(func() { close(e.release) }) }

func (e *blockingReplayExecutor) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-e.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the replay handler was never entered; nothing is executing")
	}
}

func (e *blockingReplayExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.handlers)
}

func (e *blockingReplayExecutor) hasCompleted() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.completed
}

// dlqReplayExecutor records the exact handlers it executed, so the full-stack
// replay test proves only the recorded handler ran.
type dlqReplayExecutor struct {
	mu       sync.Mutex
	handlers []string
	payloads [][]byte
	fail     bool
}

func (e *dlqReplayExecutor) Execute(_ context.Context, _ *runtime.Prepared, handler string, eventJSON []byte, _ []string, captureResult bool) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.handlers = append(e.handlers, handler)
	e.payloads = append(e.payloads, append([]byte(nil), eventJSON...))
	if e.fail {
		return runtime.ExecutionResult{}, fmt.Errorf("handler boom")
	}
	return runtime.ExecutionResult{}, nil
}

func (e *dlqReplayExecutor) got() ([]string, [][]byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.handlers...), append([][]byte(nil), e.payloads...)
}
