//go:build !integration && !e2e

package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

const warmCascadeGuard = 10 * time.Second

type warmCascadeInvocationState struct {
	mu         sync.Mutex
	done       map[string]bool
	running    map[string]time.Time
	nextAt     map[string]time.Time
	exhausted  map[string]int
	attempts   map[string]int
	failures   map[string]int
	tokens     map[string]string
	tokenSeq   int
	classified bool
	traces     map[string]string
}

func newWarmCascadeInvocationState() *warmCascadeInvocationState {
	return &warmCascadeInvocationState{
		done:      map[string]bool{},
		running:   map[string]time.Time{},
		nextAt:    map[string]time.Time{},
		exhausted: map[string]int{},
		attempts:  map[string]int{},
		failures:  map[string]int{},
		tokens:    map[string]string{},
		traces:    map[string]string{},
	}
}

func (s *warmCascadeInvocationState) footprint(
	inv string,
) (attempts, failures, exhausted int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts[inv], s.failures[inv], s.exhausted[inv]
}

func (s *warmCascadeInvocationState) IsComplete(inv string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.done[inv]
}

func (s *warmCascadeInvocationState) MarkComplete(
	inv string, claim invocation.Claim,
) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.exhausted[inv] > 0 {
		return false
	}
	if s.done[inv] {
		return true
	}
	if s.tokens[inv] != claim.Token {
		return false
	}
	s.done[inv] = true
	delete(s.running, inv)
	delete(s.nextAt, inv)
	delete(s.tokens, inv)
	return true
}

func (s *warmCascadeInvocationState) TryStart(
	inv string, protectionHorizon time.Duration,
) (bool, invocation.Claim, time.Duration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.done[inv] {
		return false, invocation.Claim{}, 0, nil
	}
	if n := s.exhausted[inv]; n > 0 {
		return false, invocation.Claim{Attempt: n}, 0, nil
	}
	if deadline, ok := s.running[inv]; ok && now.Before(deadline) {
		return false, invocation.Claim{Attempt: s.attempts[inv]},
			deadline.Sub(now), nil
	}
	if deadline, ok := s.nextAt[inv]; ok && now.Before(deadline) {
		return false, invocation.Claim{Attempt: s.attempts[inv]},
			deadline.Sub(now), nil
	}
	attempt := s.attempts[inv] + 1
	s.attempts[inv] = attempt
	s.tokenSeq++
	token := fmt.Sprintf("warm-cascade-%d", s.tokenSeq)
	s.tokens[inv] = token
	s.running[inv] = now.Add(protectionHorizon)
	return true, invocation.Claim{Attempt: attempt, Token: token}, 0, nil
}

func (s *warmCascadeInvocationState) ScheduleDescriptor() (
	invocation.ScheduleDescriptor, bool,
) {
	return invocation.ScheduleDescriptor{}, false
}

func (s *warmCascadeInvocationState) ScheduleRejection() (
	invocation.ScheduleRejection, error,
) {
	return invocation.ScheduleRejectionNone, nil
}

func (s *warmCascadeInvocationState) TryStartScheduled(
	invocation.ScheduleDescriptor, time.Duration,
	invocation.ScheduleRejection, func(invocation.ScheduleDescriptor) string,
) (invocation.ScheduleAdmission, error) {
	return invocation.ScheduleAdmission{}, errors.New(
		"unexpected schedule admission on event path")
}

func (s *warmCascadeInvocationState) ReserveScheduleRejection(
	invocation.ScheduleRejection,
) (invocation.ScheduleAdmission, error) {
	return invocation.ScheduleAdmission{}, errors.New(
		"unexpected schedule rejection on event path")
}

func (s *warmCascadeInvocationState) RecordFailure(
	inv string, claim invocation.Claim, backoff time.Duration,
) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done[inv] || s.exhausted[inv] > 0 {
		return false
	}
	if s.tokens[inv] != claim.Token {
		return false
	}
	s.failures[inv]++
	delete(s.running, inv)
	s.nextAt[inv] = time.Now().Add(backoff)
	return true
}

func (s *warmCascadeInvocationState) MarkExhausted(
	inv string, claim invocation.Claim,
) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done[inv] || s.exhausted[inv] > 0 {
		return false
	}
	if s.tokens[inv] != claim.Token {
		return false
	}
	delete(s.running, inv)
	delete(s.nextAt, inv)
	delete(s.tokens, inv)
	s.exhausted[inv] = claim.Attempt
	return true
}

func (s *warmCascadeInvocationState) IsTerminal(inv string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.done[inv] || s.exhausted[inv] > 0
}

func (s *warmCascadeInvocationState) ClaimClassification() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.classified {
		return false, nil
	}
	s.classified = true
	return true, nil
}

func (s *warmCascadeInvocationState) TraceReference(inv string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.traces[inv]
}

func (s *warmCascadeInvocationState) RecordTrace(inv, lineage string) {
	if lineage == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.traces[inv] = lineage
}

func warmCascadePrepared(name, image string) *runtime.Prepared {
	return &runtime.Prepared{
		Name:        name,
		Image:       image,
		Fingerprint: "fp-" + name,
		Concurrency: 2,
	}
}

func warmCascadePreparedApp(
	name, kind string, prepared *runtime.Prepared, exec runner.Executor,
) *runner.PreparedApp {
	lit := &app.Literal{Value: kind}
	return runner.NewPrepared(
		app.App{
			Name: name,
			Template: &app.Template{
				Runtime:     "nodejs24.x",
				Concurrency: 2,
				Events: []app.EventRule{{
					Handler: "index.run",
					Pattern: app.Pattern{
						"kind": {Alternatives: []app.Alternative{{Literal: lit}}},
					},
					Timeout: 30 * time.Second,
					Retries: app.DefaultRetries,
				}},
			},
		},
		prepared,
		exec,
	)
}

type warmCascadeScenario struct {
	harness *runtime.WarmRunnerHarness
	runner  *runner.Runner
	prepA   *runtime.Prepared
	prepB   *runtime.Prepared
	prepC   *runtime.Prepared
	a1      *runtime.WarmTestContainer
	b1      *runtime.WarmTestContainer
	c1      *runtime.WarmTestContainer

	gateArmed   atomic.Bool
	gateEnter   chan struct{}
	gateRelease chan struct{}
	gateOnce    sync.Once
	releaseOnce sync.Once
}

func (s *warmCascadeScenario) releaseGate() {
	s.releaseOnce.Do(func() { close(s.gateRelease) })
}

func newWarmCascadeScenario(t *testing.T) *warmCascadeScenario {
	t.Helper()
	reg := metrics.New()
	h := runtime.NewWarmRunnerHarness(testutil.DiscardLogger(), reg, 8, 3)
	a1 := runtime.NewBlockingWarmTestContainer(1)
	h.SetContainerBuilder(func(appName string, createIndex int) *runtime.WarmTestContainer {
		if appName == "app-a" && createIndex == 0 {
			return a1
		}
		return runtime.NewWarmTestContainer()
	})
	s := &warmCascadeScenario{
		harness:     h,
		prepA:       warmCascadePrepared("app-a", "img-a"),
		prepB:       warmCascadePrepared("app-b", "img-b"),
		prepC:       warmCascadePrepared("app-c", "img-c"),
		a1:          a1,
		gateEnter:   make(chan struct{}),
		gateRelease: make(chan struct{}),
	}
	h.SetImageResolver(func(ctx context.Context, ref string) error {
		if ref == "img-a" && s.gateArmed.Load() {
			s.gateOnce.Do(func() { close(s.gateEnter) })
			select {
			case <-s.gateRelease:
				return fmt.Errorf(
					"image preflight timeout: %w", context.DeadlineExceeded)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	t.Cleanup(func() { _ = h.Manager().Close() })
	t.Cleanup(func() {
		s.releaseGate()
		a1.Release()
	})

	// Seed B1 and C1 through the production Manager.Execute path so the cache
	// owns two warm slots before Runner.Handle drives the cascade.
	for _, prep := range []*runtime.Prepared{s.prepB, s.prepC} {
		if err := h.Manager().Execute(
			context.Background(), prep, "index.run", []byte(`{}`), nil,
		); err != nil {
			t.Fatalf("seed %s: %v", prep.Name, err)
		}
	}
	bContainers := h.Containers("app-b")
	cContainers := h.Containers("app-c")
	if len(bContainers) != 1 || len(cContainers) != 1 {
		t.Fatalf("seeded containers B=%d C=%d, want 1 each",
			len(bContainers), len(cContainers))
	}
	s.b1, s.c1 = bContainers[0], cContainers[0]

	exec := h.Manager()
	s.runner = runner.NewWithMetrics([]*runner.PreparedApp{
		warmCascadePreparedApp("app-a", "alpha", s.prepA, exec),
		warmCascadePreparedApp("app-b", "beta", s.prepB, exec),
		warmCascadePreparedApp("app-c", "gamma", s.prepC, exec),
	}, testutil.DiscardLogger(), reg)
	s.runner.SetMaxConcurrentInvocations(8)
	return s
}

func waitWarmCascadeSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(warmCascadeGuard):
		t.Fatalf("deadlock guard: timed out waiting for %s", what)
	}
}

func waitWarmCascadeHandle(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(warmCascadeGuard):
		t.Fatalf("deadlock guard: timed out waiting for Handle")
		return nil
	}
}

func requireWarmCascadePool(
	t *testing.T, h *runtime.WarmRunnerHarness, appName string,
	idle, busy int,
) runtime.PoolSnapshot {
	t.Helper()
	snap, ok := h.Manager().PoolSnapshot(appName)
	if !ok {
		t.Fatalf("pool %s missing", appName)
	}
	if snap.Idle != idle || snap.Busy != busy {
		t.Fatalf("%s pool idle=%d busy=%d, want idle=%d busy=%d",
			appName, snap.Idle, snap.Busy, idle, busy)
	}
	if snap.Containers != idle+busy {
		t.Fatalf("%s pool containers=%d, want %d",
			appName, snap.Containers, idle+busy)
	}
	return snap
}

func requireWarmCascadeDemandClear(
	t *testing.T, h *runtime.WarmRunnerHarness, appNames ...string,
) {
	t.Helper()
	for _, appName := range appNames {
		pending, granted := h.Demand(appName)
		if pending != 0 || granted != 0 {
			t.Fatalf("%s demand pending=%d granted=%d, want none",
				appName, pending, granted)
		}
	}
}

func startWarmCascadeHandle(
	t *testing.T, r *runner.Runner, kind, msgID string,
) (<-chan error, *warmCascadeInvocationState) {
	t.Helper()
	state := newWarmCascadeInvocationState()
	ctx := invocation.WithState(context.Background(), state)
	done := make(chan error, 1)
	go func() {
		done <- r.Handle(ctx, msgID, map[string]any{"kind": kind})
	}()
	return done, state
}

// TestRunnerHandleCascadeUsesRealManagerAndCache exercises the cascade through the
// production Runner.Handle -> coordinated resource admission -> real
// runtime.Manager -> containerCache path with fake containers and controlled
// image resolution: budget three, B1/C1 seeded, A1 creates the third container
// and stays busy, A2 blocks in image preflight, B2 reuses B1, A2's preflight
// times out without a speculative donor or durable attempt, and A1 releases to
// reconcile the final accounting.
func TestRunnerHandleCascadeUsesRealManagerAndCache(t *testing.T) {
	s := newWarmCascadeScenario(t)
	h := s.harness

	a1Done, stateA1 := startWarmCascadeHandle(t, s.runner, "alpha", "msg-a1")
	waitWarmCascadeSignal(t, s.a1.Entered(), "A1 execution to enter")

	if got := h.Creations(); got != 3 {
		t.Fatalf("creations after A1 = %d, want 3 (seeded B1/C1 plus A1)", got)
	}
	if got := h.WarmUsage(); got != 3 {
		t.Fatalf("warm usage after A1 = %d, want 3", got)
	}
	if got := h.Resolves("img-a"); got != 1 {
		t.Fatalf("app-a image resolutions after A1 = %d, want 1", got)
	}
	if attempts, failures, exhausted := stateA1.footprint("app-a/index.run"); attempts != 1 || failures != 0 || exhausted != 0 {
		t.Fatalf("A1 durable footprint = attempts %d failures %d exhausted %d, want 1/0/0",
			attempts, failures, exhausted)
	}
	if got := len(h.Containers("app-a")); got != 1 || h.Containers("app-a")[0] != s.a1 {
		t.Fatalf("app-a containers = %d, want the single A1 container", got)
	}
	if got := s.a1.Calls(); got != 1 {
		t.Fatalf("A1 calls while busy = %d, want 1", got)
	}
	requireWarmCascadePool(t, h, "app-a", 0, 1)
	requireWarmCascadePool(t, h, "app-b", 1, 0)
	requireWarmCascadePool(t, h, "app-c", 1, 0)
	requireWarmCascadeDemandClear(t, h, "app-a", "app-b", "app-c")

	s.gateArmed.Store(true)
	a2Done, stateA2 := startWarmCascadeHandle(t, s.runner, "alpha", "msg-a2")
	waitWarmCascadeSignal(t, s.gateEnter, "A2 image preflight to start")

	if attempts, failures, exhausted := stateA2.footprint("app-a/index.run"); attempts != 0 || failures != 0 || exhausted != 0 {
		t.Fatalf("A2 durable footprint during preflight = attempts %d failures %d exhausted %d, want none",
			attempts, failures, exhausted)
	}
	if stateA2.IsComplete("app-a/index.run") {
		t.Fatal("A2 marked complete while preflighting")
	}
	if got := h.Resolves("img-a"); got != 2 {
		t.Fatalf("app-a image resolutions during A2 preflight = %d, want 2", got)
	}
	if got := h.Creations(); got != 3 {
		t.Fatalf("creations during A2 preflight = %d, want 3", got)
	}
	if got := h.WarmUsage(); got != 3 {
		t.Fatalf("warm usage during A2 preflight = %d, want 3", got)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Fatalf("reserved idle candidates during A2 preflight = %d, want 0 "+
			"(A2 must hold no speculative donor)", got)
	}
	requireWarmCascadeDemandClear(t, h, "app-a", "app-b", "app-c")
	requireWarmCascadePool(t, h, "app-b", 1, 0)
	requireWarmCascadePool(t, h, "app-c", 1, 0)
	if got := s.b1.Calls(); got != 1 {
		t.Fatalf("B1 calls during A2 preflight = %d, want 1 (seed only)", got)
	}
	if got := s.c1.Calls(); got != 1 {
		t.Fatalf("C1 calls during A2 preflight = %d, want 1 (seed only)", got)
	}

	// B2 arrives while A2 is still blocked in preflight.
	b2State := newWarmCascadeInvocationState()
	b2Ctx := invocation.WithState(context.Background(), b2State)
	if err := s.runner.Handle(
		b2Ctx, "msg-b2", map[string]any{"kind": "beta"},
	); err != nil {
		t.Fatalf("B2 Handle while A2 preflights = %v, want nil", err)
	}
	if attempts, failures, exhausted := b2State.footprint("app-b/index.run"); attempts != 1 || failures != 0 || exhausted != 0 {
		t.Fatalf("B2 durable footprint = attempts %d failures %d exhausted %d, want 1/0/0",
			attempts, failures, exhausted)
	}
	if !b2State.IsComplete("app-b/index.run") {
		t.Fatal("B2 invocation was not marked complete")
	}
	if got := s.b1.Calls(); got != 2 {
		t.Fatalf("B1 calls after B2 = %d, want 2 (seed plus reused B2)", got)
	}
	if got := h.Creations(); got != 3 {
		t.Fatalf("creations after B2 = %d, want 3 (no replacement)", got)
	}
	if got := h.WarmUsage(); got != 3 {
		t.Fatalf("warm usage after B2 = %d, want 3", got)
	}
	if got := h.Resolves("img-b"); got != 2 {
		t.Fatalf("app-b image resolutions after B2 = %d, want 2 "+
			"(seed plus one preflight; Execute reused the resolution)", got)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Fatalf("reservations after B2 completed = %d, want 0", got)
	}
	if got := len(s.c1.DiscardReasons()); got != 0 {
		t.Fatalf("C1 discard reasons after B2 = %v, want none", s.c1.DiscardReasons())
	}
	requireWarmCascadePool(t, h, "app-b", 1, 0)
	requireWarmCascadePool(t, h, "app-c", 1, 0)
	requireWarmCascadeDemandClear(t, h, "app-a", "app-b", "app-c")

	// A2's preflight times out: pending, no attempt, no donor, no creation.
	s.releaseGate()
	if err := waitWarmCascadeHandle(t, a2Done); !errors.Is(err, invocation.ErrInvocationNotEligible) {
		t.Fatalf("A2 Handle after preflight timeout = %v, want ErrInvocationNotEligible",
			err)
	}
	if attempts, failures, exhausted := stateA2.footprint("app-a/index.run"); attempts != 0 || failures != 0 || exhausted != 0 {
		t.Fatalf("A2 durable footprint after timeout = attempts %d failures %d exhausted %d, want none",
			attempts, failures, exhausted)
	}
	if stateA2.IsComplete("app-a/index.run") {
		t.Fatal("A2 marked complete without executing")
	}
	if got := h.Resolves("img-a"); got != 2 {
		t.Fatalf("app-a image resolutions after A2 timeout = %d, want 2", got)
	}
	if got := h.Creations(); got != 3 {
		t.Fatalf("creations after A2 timeout = %d, want 3", got)
	}
	if got := h.WarmUsage(); got != 3 {
		t.Fatalf("warm usage after A2 timeout = %d, want 3", got)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Fatalf("reservations after A2 timeout = %d, want 0", got)
	}
	requireWarmCascadeDemandClear(t, h, "app-a", "app-b", "app-c")

	// A1 finishes and the final accounting reconciles.
	s.a1.Release()
	if err := waitWarmCascadeHandle(t, a1Done); err != nil {
		t.Fatalf("A1 Handle = %v, want nil", err)
	}
	if attempts, failures, exhausted := stateA1.footprint("app-a/index.run"); attempts != 1 || failures != 0 || exhausted != 0 {
		t.Fatalf("A1 final durable footprint = attempts %d failures %d exhausted %d, want 1/0/0",
			attempts, failures, exhausted)
	}
	if !stateA1.IsComplete("app-a/index.run") {
		t.Fatal("A1 invocation was not marked complete")
	}
	if got := h.Creations(); got != 3 {
		t.Errorf("final creations = %d, want 3 (only seeded B1/C1 and A1)", got)
	}
	if got := h.WarmUsage(); got != 3 {
		t.Errorf("final warm usage = %d, want 3", got)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Errorf("final reservations = %d, want 0", got)
	}
	requireWarmCascadeDemandClear(t, h, "app-a", "app-b", "app-c")
	for _, appName := range []string{"app-a", "app-b", "app-c"} {
		snap := requireWarmCascadePool(t, h, appName, 1, 0)
		if snap.ColdStarts != 1 {
			t.Errorf("%s cold starts = %d, want 1", appName, snap.ColdStarts)
		}
		if snap.Discarded != 0 {
			t.Errorf("%s discards = %d, want 0", appName, snap.Discarded)
		}
	}
	if got := h.Containers("app-a"); len(got) != 1 || got[0] != s.a1 {
		t.Errorf("app-a containers = %d, want only A1", len(got))
	}
	if got := h.Containers("app-b"); len(got) != 1 || got[0] != s.b1 {
		t.Errorf("app-b containers = %d, want only B1", len(got))
	}
	if got := h.Containers("app-c"); len(got) != 1 || got[0] != s.c1 {
		t.Errorf("app-c containers = %d, want only C1", len(got))
	}
	for _, container := range []*runtime.WarmTestContainer{s.a1, s.b1, s.c1} {
		if container.Dead() {
			t.Error("a seeded or executing container was discarded")
		}
		if reasons := container.DiscardReasons(); len(reasons) != 0 {
			t.Errorf("discard reasons = %v, want none", reasons)
		}
	}
	if got := s.a1.Calls(); got != 1 {
		t.Errorf("A1 calls = %d, want 1", got)
	}
	if got := s.b1.Calls(); got != 2 {
		t.Errorf("B1 calls = %d, want 2 (seed plus reused B2)", got)
	}
	if got := s.c1.Calls(); got != 1 {
		t.Errorf("C1 calls = %d, want 1 (seed only)", got)
	}
	if snap := requireWarmCascadePool(t, h, "app-b", 1, 0); snap.WarmAcquires != 1 {
		t.Errorf("app-b warm acquires = %d, want 1 (B2 reused B1)", snap.WarmAcquires)
	}
	if got := h.Resolves("img-a"); got != 2 {
		t.Errorf("final app-a image resolutions = %d, want 2", got)
	}
	if got := h.Resolves("img-b"); got != 2 {
		t.Errorf("final app-b image resolutions = %d, want 2", got)
	}
	if got := h.Resolves("img-c"); got != 1 {
		t.Errorf("final app-c image resolutions = %d, want 1", got)
	}
}

// TestRunnerHandleCascadeReleaseBeforePreflightTimeoutUsesRealManagerAndCache
// is the release-order control for the cascade: A1 releases its counted third slot while
// A2 is still blocked in image preflight. Freed capacity must not become an A2
// admission probe, reservation, creation, or durable attempt; A2 still times
// out pending and the accounting reconciles to three idle replicas.
func TestRunnerHandleCascadeReleaseBeforePreflightTimeoutUsesRealManagerAndCache(t *testing.T) {
	s := newWarmCascadeScenario(t)
	h := s.harness

	a1Done, stateA1 := startWarmCascadeHandle(t, s.runner, "alpha", "msg-a1")
	waitWarmCascadeSignal(t, s.a1.Entered(), "A1 execution to enter")

	s.gateArmed.Store(true)
	a2Done, stateA2 := startWarmCascadeHandle(t, s.runner, "alpha", "msg-a2")
	waitWarmCascadeSignal(t, s.gateEnter, "A2 image preflight to start")

	// A1 releases before A2's preflight finishes.
	s.a1.Release()
	if err := waitWarmCascadeHandle(t, a1Done); err != nil {
		t.Fatalf("A1 Handle = %v, want nil", err)
	}

	if attempts, failures, exhausted := stateA1.footprint("app-a/index.run"); attempts != 1 || failures != 0 || exhausted != 0 {
		t.Fatalf("A1 durable footprint = attempts %d failures %d exhausted %d, want 1/0/0",
			attempts, failures, exhausted)
	}
	if !stateA1.IsComplete("app-a/index.run") {
		t.Fatal("A1 invocation was not marked complete")
	}
	if got := h.Resolves("img-a"); got != 2 {
		t.Fatalf("app-a image resolutions after A1 release = %d, want 2", got)
	}
	if got := h.Creations(); got != 3 {
		t.Fatalf("creations after A1 release = %d, want 3", got)
	}
	if got := h.WarmUsage(); got != 3 {
		t.Fatalf("warm usage after A1 release = %d, want 3", got)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Fatalf("reservations after A1 release = %d, want 0", got)
	}
	if attempts, failures, exhausted := stateA2.footprint("app-a/index.run"); attempts != 0 || failures != 0 || exhausted != 0 {
		t.Fatalf("A2 durable footprint after A1 release = attempts %d failures %d exhausted %d, want none",
			attempts, failures, exhausted)
	}
	requireWarmCascadeDemandClear(t, h, "app-a", "app-b", "app-c")
	requireWarmCascadePool(t, h, "app-a", 1, 0)
	requireWarmCascadePool(t, h, "app-b", 1, 0)
	requireWarmCascadePool(t, h, "app-c", 1, 0)

	// A2's preflight then times out.
	s.releaseGate()
	if err := waitWarmCascadeHandle(t, a2Done); !errors.Is(err, invocation.ErrInvocationNotEligible) {
		t.Fatalf("A2 Handle after preflight timeout = %v, want ErrInvocationNotEligible",
			err)
	}
	if attempts, failures, exhausted := stateA2.footprint("app-a/index.run"); attempts != 0 || failures != 0 || exhausted != 0 {
		t.Fatalf("A2 durable footprint after timeout = attempts %d failures %d exhausted %d, want none",
			attempts, failures, exhausted)
	}
	if stateA2.IsComplete("app-a/index.run") {
		t.Fatal("A2 marked complete without executing")
	}
	if got := h.Creations(); got != 3 {
		t.Errorf("final creations = %d, want 3", got)
	}
	if got := h.WarmUsage(); got != 3 {
		t.Errorf("final warm usage = %d, want 3", got)
	}
	if got := h.ReservedIdleCandidates(); got != 0 {
		t.Errorf("final reservations = %d, want 0", got)
	}
	requireWarmCascadeDemandClear(t, h, "app-a", "app-b", "app-c")
	for _, appName := range []string{"app-a", "app-b", "app-c"} {
		snap := requireWarmCascadePool(t, h, appName, 1, 0)
		if snap.ColdStarts != 1 {
			t.Errorf("%s cold starts = %d, want 1", appName, snap.ColdStarts)
		}
		if snap.Discarded != 0 {
			t.Errorf("%s discards = %d, want 0", appName, snap.Discarded)
		}
	}
	if got := h.Resolves("img-a"); got != 2 {
		t.Errorf("final app-a image resolutions = %d, want 2", got)
	}
	if got := h.Resolves("img-b"); got != 1 {
		t.Errorf("final app-b image resolutions = %d, want 1", got)
	}
	if got := h.Resolves("img-c"); got != 1 {
		t.Errorf("final app-c image resolutions = %d, want 1", got)
	}
}
