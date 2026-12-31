//go:build !integration && !e2e

package worker

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	invstate "relay/internal/invocation"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// stubInvocationState is a minimal invocation.State for worker tests: the
// first claim starts an invocation and MarkComplete resolves it, so a
// with-state Handle drives the production runner scheduler without Redis.
// The schedule-admission methods are never reached from the event path and
// answer with their inert zero values.
type stubInvocationState struct {
	mu       sync.Mutex
	attempts map[string]int
	complete map[string]bool
}

func newStubInvocationState() *stubInvocationState {
	return &stubInvocationState{
		attempts: map[string]int{},
		complete: map[string]bool{},
	}
}

func (s *stubInvocationState) IsComplete(invocation string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.complete[invocation]
}

func (s *stubInvocationState) MarkComplete(invocation string, _ invstate.Claim) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.complete[invocation] = true
	return true
}

func (s *stubInvocationState) TryStart(
	invocation string, _ time.Duration,
) (bool, invstate.Claim, time.Duration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.complete[invocation] {
		return false, invstate.Claim{}, 0, nil
	}
	s.attempts[invocation]++
	return true, invstate.Claim{
		Attempt: s.attempts[invocation],
		Token:   "tok-1",
	}, 0, nil
}

func (s *stubInvocationState) ScheduleDescriptor() (invstate.ScheduleDescriptor, bool) {
	return invstate.ScheduleDescriptor{}, false
}

func (s *stubInvocationState) TryStartScheduled(
	invstate.ScheduleDescriptor, time.Duration, invstate.ScheduleRejection,
	func(invstate.ScheduleDescriptor) string,
) (invstate.ScheduleAdmission, error) {
	return invstate.ScheduleAdmission{}, nil
}

func (s *stubInvocationState) ReserveScheduleRejection(
	invstate.ScheduleRejection,
) (invstate.ScheduleAdmission, error) {
	return invstate.ScheduleAdmission{}, nil
}

func (s *stubInvocationState) RecordFailure(
	string, invstate.Claim, time.Duration,
) bool {
	return true
}

func (s *stubInvocationState) MarkExhausted(string, invstate.Claim) bool { return false }

func (s *stubInvocationState) IsTerminal(invocation string) bool {
	return s.IsComplete(invocation)
}

func (s *stubInvocationState) ClaimClassification() (bool, error) { return true, nil }

func (s *stubInvocationState) TraceReference(string) string { return "" }

func (s *stubInvocationState) RecordTrace(string, string) {}

func (s *stubInvocationState) attemptsFor(invocation string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts[invocation]
}

// gatedExecutor runs exactly one invocation, reports its entry, and blocks
// until released — the in-flight invocation the runner shutdown barrier must
// strictly join.
type gatedExecutor struct {
	mu      sync.Mutex
	calls   int
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (e *gatedExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.mu.Lock()
	e.calls++
	e.mu.Unlock()
	e.once.Do(func() { close(e.entered) })
	<-e.release
	return nil
}

// newBarrierRunner builds a Runner with one always-matching app whose
// executor gates execution, for shutdown-barrier tests.
func newBarrierRunner(exec *gatedExecutor) *runner.Runner {
	pf := runner.NewPrepared(
		app.App{
			Name: "fn",
			Template: &app.Template{
				Runtime: "nodejs24.x",
				Events: []app.EventRule{{
					Handler: "index.run",
					Pattern: app.Pattern{},
					Timeout: 30 * time.Second,
					Retries: 1,
				}},
			},
		},
		&runtime.Prepared{Name: "fn", Image: "img-fn"},
		exec,
	)
	return runner.NewWithMetrics(
		[]*runner.PreparedApp{pf}, testutil.DiscardLogger(), nil)
}

// Given a fresh Runner, when the production runner shutdown step is built
// and registered, then it is a barrier named "runner" with its documented
// bound, it appears exactly once in the shutdown order BEFORE the runtime
// manager, state DB, and broker teardown, and running the registry executes
// it strictly before those later steps.
func TestRunnerShutdownStepOrderedBeforeSharedDependencyTeardown(t *testing.T) {
	runWorker := runner.NewWithMetrics(nil, testutil.DiscardLogger(), nil)

	step := runnerShutdownStep(runWorker)
	if step.name != shutdownStepRunner {
		t.Errorf("step name = %q, want %q", step.name, shutdownStepRunner)
	}
	if !step.barrier {
		t.Errorf("%s step is not marked barrier; scheduler work could overlap "+
			"manager/state/broker teardown", shutdownStepRunner)
	}
	if step.timeout != 30*time.Second {
		t.Errorf("step timeout = %v, want 30s", step.timeout)
	}

	occurrences := 0
	for _, name := range shutdownStepOrder {
		if name == shutdownStepRunner {
			occurrences++
		}
	}
	if occurrences != 1 {
		t.Fatalf("shutdownStepOrder contains %q %d times, want exactly 1",
			shutdownStepRunner, occurrences)
	}
	runnerIdx := indexOfStep(shutdownStepRunner)
	for _, later := range []string{
		shutdownStepManager, shutdownStepState, shutdownStepBroker,
	} {
		if idx := indexOfStep(later); idx <= runnerIdx {
			t.Errorf("shutdownStepOrder: %q at %d must follow the runner "+
				"barrier at %d (runner joins admitted invocations before "+
				"shared dependencies close)", later, idx, runnerIdx)
		}
	}

	var mu sync.Mutex
	var order []string
	record := func(name string) {
		mu.Lock()
		order = append(order, name)
		mu.Unlock()
	}
	// Wrap the production run so the recorded order proves THIS step's
	// execution timing: record the runner step's invocation BEFORE
	// delegating to the real CloseContext barrier.
	productionRun := step.run
	step.run = func(ctx context.Context) error {
		record(shutdownStepRunner)
		return productionRun(ctx)
	}
	reg := &shutdownRegistry{}
	reg.register(step)
	reg.register(shutdownStep{
		name:    shutdownStepManager,
		timeout: time.Second,
		run: func(context.Context) error {
			record(shutdownStepManager)
			return nil
		},
	})
	reg.register(shutdownStep{
		name:    shutdownStepState,
		timeout: time.Second,
		run: func(context.Context) error {
			record(shutdownStepState)
			return nil
		},
	})
	reg.run(slog.New(slog.NewTextHandler(io.Discard, nil)))

	mu.Lock()
	got := append([]string(nil), order...)
	mu.Unlock()
	want := []string{shutdownStepRunner, shutdownStepManager, shutdownStepState}
	if len(got) != len(want) {
		t.Fatalf("executed order = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("executed order = %v, want %v", got, want)
		}
	}
}

// Given an invocation in flight inside the runner's shared scheduler, when
// the production runner shutdown step runs under an already-expired bound,
// then the step does NOT return while that invocation is still executing —
// the barrier strictly joins CloseContext's real join — and only afterwards
// reports its expired bound; the joined delivery completes normally.
func TestRunnerShutdownStepStrictlyJoinsInFlightSchedulerWork(t *testing.T) {
	exec := &gatedExecutor{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	runWorker := newBarrierRunner(exec)
	state := newStubInvocationState()
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWorker.Handle(
			brokerredis.WithInvocationState(context.Background(), state),
			"m-1", map[string]any{"status": "ok"},
		)
	}()
	select {
	case <-exec.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight invocation never entered the executor")
	}

	step := runnerShutdownStep(runWorker)
	assertBarrierRunBlocksPastCancelledContext(t, step, func() {
		close(exec.release)
	}, exec.entered)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Handle = %v, want nil (the joined invocation completed)", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Handle did not return after the runner barrier joined")
	}
	if got := state.attemptsFor("fn/index.run"); got != 1 {
		t.Fatalf("handler attempts = %d, want exactly 1", got)
	}
	if !state.IsComplete("fn/index.run") {
		t.Fatal("joined invocation not marked complete")
	}
	if got := exec.calls; got != 1 {
		t.Fatalf("executor calls = %d, want exactly 1", got)
	}
	if err := runWorker.CloseContext(context.Background()); err != nil {
		t.Fatalf("CloseContext after the joined barrier = %v, want nil", err)
	}
}
