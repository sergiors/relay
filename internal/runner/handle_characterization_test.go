//go:build !integration && !e2e

package runner

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// Characterization coverage for Handle's contract, pinning the observable
// behavior a behavior-preserving extraction of event preparation,
// single-handler execution, and deterministic aggregation must keep:
// sequential deterministic execution, the no-state fail-fast tail, the
// aggregated error precedence with per-invocation preparation failures
// charged per invocation, per-rule resource release, superseded-claim
// transitions, execution-only tracing, and the settlement snapshot
// recorded before execution.

// sequenceTrackingExecutor records every executed invocation in call
// order, tracks the peak number of concurrent executions, and returns a
// per-invocation canned error (nil for unlisted invocations).
type sequenceTrackingExecutor struct {
	mu      sync.Mutex
	order   []string
	running int
	peak    int
	hold    time.Duration
	errs    map[string]error
}

func (e *sequenceTrackingExecutor) Execute(_ context.Context, prepared *runtime.Prepared, handler string, _ []byte, _ []string) error {
	invocation := prepared.Name + "/" + handler
	e.mu.Lock()
	e.order = append(e.order, invocation)
	e.running++
	if e.running > e.peak {
		e.peak = e.running
	}
	hold := e.hold
	err := e.errs[invocation]
	e.mu.Unlock()

	if hold > 0 {
		time.Sleep(hold)
	}
	e.mu.Lock()
	e.running--
	e.mu.Unlock()
	return err
}

func (e *sequenceTrackingExecutor) gotOrder() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.order...)
}

func (e *sequenceTrackingExecutor) peakConcurrency() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.peak
}

// perInvocationRefusalState wraps the fake invocation state to fail the
// claim of one named invocation and/or refuse one lifecycle transition
// for one named invocation, modelling an ambiguous claim store error
// and stale-claim (superseded) transition refusals.
type perInvocationRefusalState struct {
	*fakeInvocationState
	claimErrFor       string
	claimErr          error
	refuseCompleteFor string
	refuseFailureFor  string
	refuseExhaustFor  string
}

func (s *perInvocationRefusalState) TryStart(invocation string, horizon time.Duration) (bool, brokerredis.InvocationClaim, time.Duration, error) {
	if invocation == s.claimErrFor && s.claimErr != nil {
		return false, brokerredis.InvocationClaim{}, 0, s.claimErr
	}
	return s.fakeInvocationState.TryStart(invocation, horizon)
}

func (s *perInvocationRefusalState) MarkComplete(invocation string, claim brokerredis.InvocationClaim) bool {
	if invocation == s.refuseCompleteFor {
		return false
	}
	return s.fakeInvocationState.MarkComplete(invocation, claim)
}

func (s *perInvocationRefusalState) RecordFailure(invocation string, claim brokerredis.InvocationClaim, backoff time.Duration) bool {
	if invocation == s.refuseFailureFor {
		return false
	}
	return s.fakeInvocationState.RecordFailure(invocation, claim, backoff)
}

func (s *perInvocationRefusalState) MarkExhausted(invocation string, claim brokerredis.InvocationClaim) bool {
	if invocation == s.refuseExhaustFor {
		return false
	}
	return s.fakeInvocationState.MarkExhausted(invocation, claim)
}

// statsByApp indexes the registry's per-app stats snapshot by app name.
func statsByApp(m *metrics.Registry) map[string]metrics.AppStat {
	byName := map[string]metrics.AppStat{}
	for _, stat := range m.AppStatsSnapshot() {
		byName[stat.App] = stat
	}
	return byName
}

// TestHandleWithoutStateFailFastReturnsFirstErrorImmediately pins the
// direct-caller contract: without invocation state the first failure
// (in deterministic execution order) is returned immediately as its
// plain error and later matching handlers do not run at all. The early
// return must still release every slot and image reference.
func TestHandleWithoutStateFailFastReturnsFirstErrorImmediately(t *testing.T) {
	// Given three matching apps whose executors return distinct
	// sentinel errors, registered out of order.
	errAlpha := errors.New("alpha boom")
	errGamma := errors.New("gamma boom")
	exec := &sequenceTrackingExecutor{errs: map[string]error{
		"alpha/index.run": errAlpha,
		"gamma/index.run": errGamma,
	}}
	m := metrics.New()
	rule := []app.EventRule{alwaysMatchRule(time.Second)}
	r := NewWithMetrics([]*PreparedApp{
		buildFn(fnSpec{name: "gamma", image: "img-gamma", rules: rule}, exec),
		buildFn(fnSpec{name: "beta", image: "img-beta", rules: rule}, exec),
		buildFn(fnSpec{name: "alpha", image: "img-alpha", rules: rule}, exec),
	}, testutil.DiscardLogger(), m)

	// When a direct caller drives Handle with no invocation state.
	err := r.Handle(context.Background(), "m-1", map[string]any{"status": "ok"})

	// Then alpha's plain error wins and nothing after it ran.
	if !errors.Is(err, errAlpha) {
		t.Fatalf("Handle error = %v, want alpha's sentinel", err)
	}
	if errors.Is(err, errGamma) {
		t.Fatalf("Handle error = %v, must not reach gamma's sentinel", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) ||
		errors.Is(err, brokerredis.ErrInvocationExhausted) ||
		errors.Is(err, ErrAppUnavailable) {
		t.Fatalf("Handle error = %v, want the plain sentinel, unwrapped", err)
	}
	if got := exec.gotOrder(); !slices.Equal(got, []string{"alpha/index.run"}) {
		t.Fatalf("executed = %v, want only [alpha/index.run] (fail-fast)", got)
	}
	stats := statsByApp(m)
	if stats["alpha"].HandlerFailureTotal != 1 || stats["alpha"].RetriesTotal != 1 {
		t.Fatalf("alpha stats = %+v, want failure 1, retries 1", stats["alpha"])
	}
	for _, app := range []string{"beta", "gamma"} {
		if stats[app].HandlerFailureTotal != 0 || stats[app].RetriesTotal != 0 {
			t.Fatalf("%s stats = %+v, want no execution accounting", app, stats[app])
		}
	}
	assertNoRunnerLeak(t, r)
	if r.ImageInUse("img-alpha") {
		t.Fatal("alpha image still in use after the fail-fast return")
	}
}

// TestHandleWithoutStateUnavailableMatchOverridesExecutedSuccess pins
// the no-state tail ordering: a matched-but-unavailable invocation is
// reported even when another invocation executed successfully, so the
// caller never treats the delivery as complete.
func TestHandleWithoutStateUnavailableMatchOverridesExecutedSuccess(t *testing.T) {
	// Given an available app that sorts before an unavailable one.
	alpha := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "alpha", alpha),
		unavailableMatchFn(t, "broken"),
	}, testutil.DiscardLogger(), nil)

	// When Handle runs with no invocation state.
	err := r.Handle(context.Background(), "m-1", map[string]any{"status": "ok"})

	// Then the available handler ran, yet the unavailable match wins.
	if !errors.Is(err, ErrAppUnavailable) {
		t.Fatalf("Handle error = %v, want ErrAppUnavailable", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle error = %v, must not be ErrInvocationNotEligible", err)
	}
	if alpha.count() != 1 {
		t.Fatalf("alpha calls = %d, want 1 (executed before the tail)", alpha.count())
	}
}

// TestHandleWithoutStateExecutedSuccessOutweighsSlotTimeout pins the
// no-state tail for capacity skips: when something executed, a sibling
// rejected for a concurrency slot does not change the nil result (in
// contrast to the state-carrying aggregate, which stays pending).
func TestHandleWithoutStateExecutedSuccessOutweighsSlotTimeout(t *testing.T) {
	// Given two apps with beta's per-app slots held by the test.
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "alpha", alpha),
		alwaysMatchFn(t, "beta", beta),
	}, testutil.DiscardLogger(), nil)
	r.slotWait = 50 * time.Millisecond
	_, betaSem := r.concurrencySems("beta", 0)
	for i := 0; i < cap(betaSem.slots); i++ {
		betaSem.slots <- struct{}{}
	}

	// When Handle runs with no invocation state.
	err := r.Handle(context.Background(), "m-1", map[string]any{"status": "ok"})
	for i := 0; i < cap(betaSem.slots); i++ {
		<-betaSem.slots
	}

	// Then alpha executed and the slot-timeout skip is absorbed.
	if err != nil {
		t.Fatalf("Handle error = %v, want nil (something executed)", err)
	}
	if alpha.count() != 1 || beta.count() != 0 {
		t.Fatalf("calls: alpha=%d beta=%d, want 1/0", alpha.count(), beta.count())
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleReturnsFirstRetryableErrorInMatchOrder pins the
// aggregated retryable contract: every matched invocation gets its own
// attempt, and the error returned is the first retryable failure in
// original match order, carrying that invocation's sentinel regardless
// of concurrent completion order.
func TestHandleReturnsFirstRetryableErrorInMatchOrder(t *testing.T) {
	// Given alpha and beta failing with distinct sentinels and gamma
	// succeeding, registered out of order.
	errAlpha := errors.New("alpha boom")
	errBeta := errors.New("beta boom")
	exec := &sequenceTrackingExecutor{errs: map[string]error{
		"alpha/index.run": errAlpha,
		"beta/index.run":  errBeta,
	}}
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "gamma", exec),
		alwaysMatchFn(t, "alpha", exec),
		alwaysMatchFn(t, "beta", exec),
	}, testutil.DiscardLogger(), m)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled with invocation state.
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

	// Then all three ran and alpha's failure is the returned error.
	if !errors.Is(err, errAlpha) {
		t.Fatalf("Handle error = %v, want alpha's sentinel (first failure)", err)
	}
	if errors.Is(err, errBeta) {
		t.Fatalf("Handle error = %v, must not carry beta's later sentinel", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) ||
		errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, want a plain retryable error", err)
	}
	gotOrder := exec.gotOrder()
	slices.Sort(gotOrder)
	wantOrder := []string{"alpha/index.run", "beta/index.run", "gamma/index.run"}
	if !slices.Equal(gotOrder, wantOrder) {
		t.Fatalf("executed = %v, want all of %v", gotOrder, wantOrder)
	}
	if len(prog.failures) != 2 {
		t.Fatalf("failures = %v, want one RecordFailure per failure", prog.failures)
	}
	if !prog.IsComplete("gamma/index.run") {
		t.Fatal("gamma should be marked complete")
	}
	stats := statsByApp(m)
	for _, app := range []string{"alpha", "beta"} {
		if stats[app].HandlerFailureTotal != 1 || stats[app].RetriesTotal != 1 ||
			stats[app].HandlerSuccessTotal != 0 || stats[app].DLQTotal != 0 {
			t.Fatalf("%s stats = %+v, want failure 1, retries 1", app, stats[app])
		}
	}
	if stats["gamma"].HandlerSuccessTotal != 1 || stats["gamma"].HandlerFailureTotal != 0 {
		t.Fatalf("gamma stats = %+v, want success 1", stats["gamma"])
	}
}

// TestHandleRunsHandlersConcurrentlyAndRetainsMatchOrderAggregation pins the
// durable-state dispatch contract: matched rules execute through the bounded
// concurrent dispatcher (app then rule match order still governs aggregation),
// every sibling runs despite a failure, and concurrency stays within the
// worker-global invocation cap.
func TestHandleRunsHandlersConcurrentlyAndRetainsMatchOrderAggregation(t *testing.T) {
	// Given alpha with two matching rules (the first failing), beta,
	// and gamma, registered out of order and sharing one executor.
	errAlpha := errors.New("alpha boom")
	exec := &sequenceTrackingExecutor{
		errs: map[string]error{"alpha/a.run": errAlpha},
	}
	ruleA := alwaysMatchRule(time.Second)
	ruleA.Handler = "a.run"
	ruleB := alwaysMatchRule(time.Second)
	ruleB.Handler = "b.run"
	alpha := buildFn(fnSpec{name: "alpha", rules: []app.EventRule{ruleA, ruleB}}, exec)
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "gamma", exec),
		alwaysMatchFn(t, "beta", exec),
		alpha,
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled.
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

	// Then alpha's sentinel is returned by match-order aggregation, all four
	// matched handlers ran, and concurrent execution stayed bounded.
	if !errors.Is(err, errAlpha) {
		t.Fatalf("Handle error = %v, want alpha's sentinel", err)
	}
	gotOrder := exec.gotOrder()
	slices.Sort(gotOrder)
	want := []string{
		"alpha/a.run", "alpha/b.run", "beta/index.run", "gamma/index.run",
	}
	if !slices.Equal(gotOrder, want) {
		t.Fatalf("executed = %v, want all of %v", gotOrder, want)
	}
	if got := exec.peakConcurrency(); got < 1 || got > DefaultMaxConcurrentInvocations {
		t.Fatalf("peak concurrent executions = %d, want 1..%d", got, DefaultMaxConcurrentInvocations)
	}
	for _, inv := range []string{"alpha/b.run", "beta/index.run", "gamma/index.run"} {
		if !prog.IsComplete(inv) {
			t.Fatalf("%s should be marked complete despite alpha's failure", inv)
		}
	}
	if prog.IsComplete("alpha/a.run") {
		t.Fatal("alpha/a.run must not be marked after its failure")
	}
}

// TestHandleClaimUnconfirmedTakesPrecedenceOverOtherOutcomes pins the
// top of the aggregate precedence: an ambiguous claim for any matched
// invocation is surfaced (wrapping both sentinels and the store cause)
// ahead of a sibling's retryable failure and ahead of a sibling's
// exhaustion, without executing the claim-failed handler or charging
// it any attempt or metric. The settlement snapshot is still recorded.
func TestHandleClaimUnconfirmedTakesPrecedenceOverOtherOutcomes(t *testing.T) {
	storeErr := errors.New("claim store unavailable")
	cases := []struct {
		name     string
		claimApp string
		retryApp string
	}{
		{name: "claim failure sorts first", claimApp: "alpha", retryApp: "beta"},
		{name: "claim failure sorts after retryable failure", claimApp: "beta", retryApp: "alpha"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Given one claim-failed, one retryable-failing, and one
			// exhausting (retries: 0) invocation.
			claimExec := &countingExecutor{}
			retryExec := &countingExecutor{fail: true}
			exhaustExec := &countingExecutor{fail: true}
			mk := func(name string) *PreparedApp {
				switch name {
				case tc.claimApp:
					return alwaysMatchFn(t, name, claimExec)
				case tc.retryApp:
					return alwaysMatchFn(t, name, retryExec)
				default:
					return fnWithRetries(t, name, 0, exhaustExec)
				}
			}
			m := metrics.New()
			r := NewWithMetrics([]*PreparedApp{
				mk("gamma"), mk("beta"), mk("alpha"),
			}, testutil.DiscardLogger(), m)
			prog := newFakeInvocationState()
			state := &perInvocationRefusalState{
				fakeInvocationState: prog,
				claimErrFor:         tc.claimApp + "/index.run",
				claimErr:            storeErr,
			}
			ctx := invocation.WithMatchingScope(
				brokerredis.WithInvocationState(context.Background(), state))

			// When the delivery is handled.
			err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

			// Then the claim failure dominates the aggregate.
			if !errors.Is(err, brokerredis.ErrInvocationClaimUnconfirmed) {
				t.Fatalf("Handle error = %v, want ErrInvocationClaimUnconfirmed", err)
			}
			if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
				t.Fatalf("Handle error = %v, want ErrInvocationNotEligible", err)
			}
			if !errors.Is(err, storeErr) {
				t.Fatalf("Handle error = %v, want the store cause preserved", err)
			}
			if errors.Is(err, brokerredis.ErrInvocationExhausted) {
				t.Fatalf("Handle error = %v, must not route to the DLQ", err)
			}
			var exhausted *brokerredis.HandlerExhaustedError
			if errors.As(err, &exhausted) {
				t.Fatalf("Handle error = %v, must not be a typed exhaustion", err)
			}
			// The claim-failed handler never ran and spent no attempt;
			// both siblings still got their own attempt.
			if claimExec.count() != 0 {
				t.Fatalf("claim-failed executor calls = %d, want 0", claimExec.count())
			}
			if got := prog.attempts[tc.claimApp+"/index.run"]; got != 0 {
				t.Fatalf("claim-failed attempts = %d, want 0", got)
			}
			if retryExec.count() != 1 || exhaustExec.count() != 1 {
				t.Fatalf("sibling calls: retry=%d exhaust=%d, want 1/1",
					retryExec.count(), exhaustExec.count())
			}
			if len(prog.failures) != 1 {
				t.Fatalf("failures = %v, want only the retryable sibling's", prog.failures)
			}
			if got := prog.exhausted["gamma/index.run"]; got != 1 {
				t.Fatalf("gamma exhausted attempt = %d, want 1 (persisted)", got)
			}
			// Metrics: only the two executed failures count; the
			// claim failure is telemetry-free, while the exhaustion
			// commit already stamped its DLQ counter.
			if got := m.Counter(metrics.MetricHandlerFailure); got != 2 {
				t.Fatalf("handler_failure_total = %d, want 2", got)
			}
			if got := m.CounterLabels(metrics.MetricHandlerInvocations, []metrics.Label{
				{Name: "outcome", Value: "failure"},
				{Name: "app", Value: tc.claimApp},
				{Name: "handler", Value: "index.run"},
			}); got != 0 {
				t.Fatalf("claim-failed failure invocations = %d, want 0", got)
			}
			stats := statsByApp(m)
			if stats["gamma"].DLQTotal != 1 {
				t.Fatalf("gamma DLQ total = %d, want 1 (exhaustion commit)", stats["gamma"].DLQTotal)
			}
			if stats[tc.retryApp].RetriesTotal != 1 {
				t.Fatalf("retry sibling retries = %d, want 1", stats[tc.retryApp].RetriesTotal)
			}
			// The settlement snapshot is recorded before execution,
			// so it is present and complete even on this error.
			snapshot, ok := invocation.MatchingEligibilityFrom(ctx)
			if !ok || !snapshot.Complete {
				t.Fatalf("snapshot = %+v (ok=%v), want a complete snapshot", snapshot, ok)
			}
			wantMatched := []string{"alpha/index.run", "beta/index.run", "gamma/index.run"}
			if !slices.Equal(snapshot.Matched, wantMatched) {
				t.Fatalf("snapshot matched = %v, want %v", snapshot.Matched, wantMatched)
			}
		})
	}
}

// TestHandleRetryableFailurePrecedesUnavailableMatch pins that a
// retryable failure this delivery is returned ahead of an outstanding
// unavailable match: the plain retryable error, not ErrAppUnavailable.
// The settlement snapshot still records both matched invocations.
func TestHandleRetryableFailurePrecedesUnavailableMatch(t *testing.T) {
	// Given a retryable available app and an unavailable app.
	errAlpha := errors.New("alpha boom")
	exec := &sequenceTrackingExecutor{errs: map[string]error{
		"alpha/index.run": errAlpha,
	}}
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "alpha", exec),
		unavailableMatchFn(t, "beta"),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := invocation.WithMatchingScope(
		brokerredis.WithInvocationState(context.Background(), prog))

	// When the delivery is handled.
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

	// Then the retryable error wins over ErrAppUnavailable.
	if !errors.Is(err, errAlpha) {
		t.Fatalf("Handle error = %v, want alpha's retryable sentinel", err)
	}
	if errors.Is(err, ErrAppUnavailable) {
		t.Fatalf("Handle error = %v, must not be ErrAppUnavailable", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) ||
		errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, want a plain retryable error", err)
	}
	if got := prog.attempts["alpha/index.run"]; got != 1 {
		t.Fatalf("alpha attempts = %d, want 1", got)
	}
	if got := prog.attempts["beta/index.run"]; got != 0 {
		t.Fatalf("beta attempts = %d, want 0 (unavailable claims nothing)", got)
	}
	snapshot, ok := invocation.MatchingEligibilityFrom(ctx)
	if !ok || !snapshot.Complete {
		t.Fatalf("snapshot = %+v (ok=%v), want a complete snapshot", snapshot, ok)
	}
	wantMatched := []string{"alpha/index.run", "beta/index.run"}
	if !slices.Equal(snapshot.Matched, wantMatched) {
		t.Fatalf("snapshot matched = %v, want %v", snapshot.Matched, wantMatched)
	}
}

// TestHandleMarshalFailureChargesEveryMatchedInvocation pins that
// event marshaling is per-invocation preparation after the claim:
// every matched invocation claims its own attempt and records its own
// failed attempt, no handler executes, the first invocation's marshal
// error is returned, and no invocation span is emitted.
func TestHandleMarshalFailureChargesEveryMatchedInvocation(t *testing.T) {
	// Given two matching apps and an event encoding as a channel.
	rec := withSpanRecorder(t)
	alphaExec := &countingExecutor{}
	betaExec := &countingExecutor{}
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "alpha", alphaExec),
		alwaysMatchFn(t, "beta", betaExec),
	}, testutil.DiscardLogger(), m)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled.
	err := r.Handle(ctx, "m-1", map[string]any{"bad": make(chan int)})

	// Then both invocations charged a failed attempt, neither ran.
	if err == nil {
		t.Fatal("Handle error = nil, want the marshal failure")
	}
	var ute *json.UnsupportedTypeError
	if !errors.As(err, &ute) {
		t.Fatalf("Handle error = %v, want *json.UnsupportedTypeError", err)
	}
	if !strings.Contains(err.Error(), `"alpha"`) || strings.Contains(err.Error(), `"beta"`) {
		t.Fatalf("Handle error = %v, want alpha's (first) failure only", err)
	}
	if alphaExec.count() != 0 || betaExec.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0",
			alphaExec.count(), betaExec.count())
	}
	for _, inv := range []string{"alpha/index.run", "beta/index.run"} {
		if got := prog.attempts[inv]; got != 1 {
			t.Fatalf("%s attempts = %d, want 1 (claimed before marshal)", inv, got)
		}
	}
	if len(prog.failures) != 2 {
		t.Fatalf("failures = %v, want one RecordFailure per invocation", prog.failures)
	}
	if got := m.Counter(metrics.MetricHandlerFailure); got != 2 {
		t.Fatalf("handler_failure_total = %d, want 2", got)
	}
	if spans := invokeSpans(t, rec); len(spans) != 0 {
		t.Fatalf("function.invoke spans = %d, want 0 (nothing executed)", len(spans))
	}
}

// TestHandleSecretFailureDoesNotPreventSiblingExecution pins that
// secret resolution is per-invocation preparation: one app's failed
// resolution charges only its own attempt and emits no span, while a
// sibling handler still executes, completes, and is traced.
func TestHandleSecretFailureDoesNotPreventSiblingExecution(t *testing.T) {
	// Given alpha requiring an unresolvable secret and beta plain.
	rec := withSpanRecorder(t)
	alphaExec := &countingExecutor{}
	betaExec := &countingExecutor{}
	alpha := fnWithEnv(t, "alpha", alphaExec, nil,
		map[string]app.SecretRef{"DATABASE_URL": "db-url"})
	r := NewWithMetrics([]*PreparedApp{
		alpha,
		alwaysMatchFn(t, "beta", betaExec),
	}, testutil.DiscardLogger(), nil)
	r.SetSecretProvider(&fakeProvider{err: errors.New(`secret "db-url" not found`)})
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled.
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

	// Then alpha charged its attempt and beta still completed.
	if err == nil || !strings.Contains(err.Error(), "db-url") {
		t.Fatalf("Handle error = %v, want the secret resolution failure", err)
	}
	if !strings.Contains(err.Error(), `"alpha"`) {
		t.Fatalf("Handle error = %v, want alpha's failure attributed", err)
	}
	if alphaExec.count() != 0 {
		t.Fatalf("alpha executor calls = %d, want 0 (resolution failed)", alphaExec.count())
	}
	if betaExec.count() != 1 {
		t.Fatalf("beta executor calls = %d, want 1 (sibling still ran)", betaExec.count())
	}
	if got := prog.attempts["alpha/index.run"]; got != 1 {
		t.Fatalf("alpha attempts = %d, want 1 (claimed before resolution)", got)
	}
	if len(prog.failures) != 1 {
		t.Fatalf("failures = %v, want only alpha's RecordFailure", prog.failures)
	}
	if !prog.IsComplete("beta/index.run") {
		t.Fatal("beta should be marked complete")
	}
	spans := invokeSpans(t, rec)
	if len(spans) != 1 {
		t.Fatalf("function.invoke spans = %d, want 1 (beta only)", len(spans))
	}
	if got := attrString(spans[0], "relay.app.name"); got != "beta" {
		t.Fatalf("span app = %q, want beta", got)
	}
}

// TestHandleReleasesConcurrencySlotBetweenRulesOfSameApp pins the
// per-rule defer scope: with a per-app concurrency of one, a second
// rule of the same app runs immediately after the first because the
// first rule's slot was released when its execution returned.
func TestHandleReleasesConcurrencySlotBetweenRulesOfSameApp(t *testing.T) {
	// Given one app with concurrency 1 and two matching rules.
	exec := &countingExecutor{}
	ruleA := alwaysMatchRule(time.Second)
	ruleA.Handler = "a.run"
	ruleB := alwaysMatchRule(time.Second)
	ruleB.Handler = "b.run"
	pf := buildFn(fnSpec{
		name:        "multi",
		concurrency: 1,
		rules:       []app.EventRule{ruleA, ruleB},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)
	r.slotWait = 2 * time.Second
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled.
	start := time.Now()
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})
	elapsed := time.Since(start)

	// Then both rules ran promptly and completed.
	if err != nil {
		t.Fatalf("Handle error = %v, want nil", err)
	}
	if exec.count() != 2 {
		t.Fatalf("executor calls = %d, want 2", exec.count())
	}
	if elapsed > time.Second {
		t.Fatalf("Handle took %v, want prompt per-rule slot release", elapsed)
	}
	for _, inv := range []string{"multi/a.run", "multi/b.run"} {
		if !prog.IsComplete(inv) {
			t.Fatalf("%s should be marked complete", inv)
		}
	}
	assertNoRunnerLeak(t, r)
}

// TestHandleSupersededCompletionLeavesMessagePending pins the
// completion CAS refusal: a successful execution whose completion is
// superseded by a newer claim leaves the message pending (never ACKed
// on the stale claim) and charges no success metric, while a sibling
// completion still counts.
func TestHandleSupersededCompletionLeavesMessagePending(t *testing.T) {
	// Given alpha's MarkComplete will be refused as superseded.
	alphaExec := &countingExecutor{}
	betaExec := &countingExecutor{}
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "alpha", alphaExec),
		alwaysMatchFn(t, "beta", betaExec),
	}, testutil.DiscardLogger(), m)
	prog := newFakeInvocationState()
	state := &perInvocationRefusalState{
		fakeInvocationState: prog,
		refuseCompleteFor:   "alpha/index.run",
	}
	ctx := brokerredis.WithInvocationState(context.Background(), state)

	// When both handlers execute successfully.
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

	// Then the message stays pending and alpha counts no success.
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle error = %v, want ErrInvocationNotEligible", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationClaimUnconfirmed) ||
		errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle error = %v, want a plain not-eligible pending", err)
	}
	if alphaExec.count() != 1 || betaExec.count() != 1 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 1/1",
			alphaExec.count(), betaExec.count())
	}
	if prog.IsComplete("alpha/index.run") {
		t.Fatal("alpha must not be marked complete (superseded)")
	}
	if !prog.IsComplete("beta/index.run") {
		t.Fatal("beta should be marked complete")
	}
	if got := m.Counter(metrics.MetricHandlerSuccess); got != 1 {
		t.Fatalf("handler_success_total = %d, want 1 (beta only)", got)
	}
	if got := m.CounterLabels(metrics.MetricHandlerInvocations, []metrics.Label{
		{Name: "outcome", Value: "success"},
		{Name: "app", Value: "alpha"},
		{Name: "handler", Value: "index.run"},
	}); got != 0 {
		t.Fatalf("alpha success invocations = %d, want 0", got)
	}
}

// TestHandleSupersededFailureTransitionsLeaveMessagePending pins both
// failure-path CAS refusals: a retry or exhaustion transition refused
// as superseded leaves the message pending with no retry or DLQ
// accounting, even though the execution failure telemetry was counted.
func TestHandleSupersededFailureTransitionsLeaveMessagePending(t *testing.T) {
	t.Run("superseded retry", func(t *testing.T) {
		// Given alpha's RecordFailure will be refused as superseded.
		errAlpha := errors.New("alpha boom")
		alphaExec := &sequenceTrackingExecutor{errs: map[string]error{
			"alpha/index.run": errAlpha,
		}}
		betaExec := &countingExecutor{}
		m := metrics.New()
		r := NewWithMetrics([]*PreparedApp{
			alwaysMatchFn(t, "alpha", alphaExec),
			alwaysMatchFn(t, "beta", betaExec),
		}, testutil.DiscardLogger(), m)
		prog := newFakeInvocationState()
		state := &perInvocationRefusalState{
			fakeInvocationState: prog,
			refuseFailureFor:    "alpha/index.run",
		}
		ctx := brokerredis.WithInvocationState(context.Background(), state)

		// When alpha fails and beta succeeds.
		err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

		// Then the delivery stays pending with no retry accounting.
		if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("Handle error = %v, want ErrInvocationNotEligible", err)
		}
		if errors.Is(err, errAlpha) {
			t.Fatalf("Handle error = %v, must not surface the stale failure", err)
		}
		if len(prog.failures) != 0 {
			t.Fatalf("failures = %v, want none (refused transition)", prog.failures)
		}
		if prog.IsTerminal("alpha/index.run") {
			t.Fatal("alpha must not be terminal")
		}
		if !prog.IsComplete("beta/index.run") {
			t.Fatal("beta should be marked complete")
		}
		stats := statsByApp(m)
		if stats["alpha"].HandlerFailureTotal != 1 {
			t.Fatalf("alpha failures = %d, want 1 (telemetry counted)", stats["alpha"].HandlerFailureTotal)
		}
		if stats["alpha"].RetriesTotal != 0 {
			t.Fatalf("alpha retries = %d, want 0 (no retry transition)", stats["alpha"].RetriesTotal)
		}
	})

	t.Run("superseded exhaustion", func(t *testing.T) {
		// Given alpha's MarkExhausted will be refused as superseded.
		alphaExec := &countingExecutor{fail: true}
		betaExec := &countingExecutor{}
		m := metrics.New()
		r := NewWithMetrics([]*PreparedApp{
			fnWithRetries(t, "alpha", 0, alphaExec),
			alwaysMatchFn(t, "beta", betaExec),
		}, testutil.DiscardLogger(), m)
		prog := newFakeInvocationState()
		state := &perInvocationRefusalState{
			fakeInvocationState: prog,
			refuseExhaustFor:    "alpha/index.run",
		}
		ctx := brokerredis.WithInvocationState(context.Background(), state)

		// When alpha fails its only attempt and beta succeeds.
		err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

		// Then the delivery stays pending with no DLQ accounting.
		if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
			t.Fatalf("Handle error = %v, want ErrInvocationNotEligible", err)
		}
		if errors.Is(err, brokerredis.ErrInvocationExhausted) {
			t.Fatalf("Handle error = %v, must not route to the DLQ", err)
		}
		if len(prog.exhausted) != 0 {
			t.Fatalf("exhausted = %v, want none (refused transition)", prog.exhausted)
		}
		stats := statsByApp(m)
		if stats["alpha"].HandlerFailureTotal != 1 {
			t.Fatalf("alpha failures = %d, want 1 (telemetry counted)", stats["alpha"].HandlerFailureTotal)
		}
		if stats["alpha"].DLQTotal != 0 || stats["alpha"].RetriesTotal != 0 {
			t.Fatalf("alpha stats = %+v, want no DLQ or retry accounting", stats["alpha"])
		}
		if !prog.IsComplete("beta/index.run") {
			t.Fatal("beta should be marked complete")
		}
	})
}

// TestHandleExhaustedInvocationsFollowExecutionOrder pins the
// deterministic aggregate order: when every matched invocation
// exhausts in one delivery, the typed error lists them in execution
// (registry) order, one entry per invocation.
func TestHandleExhaustedInvocationsFollowExecutionOrder(t *testing.T) {
	// Given three exhausting apps, registered out of order.
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "gamma", 0, &countingExecutor{fail: true}),
		fnWithRetries(t, "alpha", 0, &countingExecutor{fail: true}),
		fnWithRetries(t, "beta", 0, &countingExecutor{fail: true}),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery exhausts all three invocations.
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

	// Then the aggregate lists them in execution order.
	var exhausted *brokerredis.HandlerExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("Handle error = %v (%T), want *HandlerExhaustedError", err, err)
	}
	wantApps := []string{"alpha", "beta", "gamma"}
	if len(exhausted.Invocations) != len(wantApps) {
		t.Fatalf("exhausted invocations = %+v, want %d entries", exhausted.Invocations, len(wantApps))
	}
	for i, want := range wantApps {
		got := exhausted.Invocations[i]
		if got.App != want || got.Handler != "index.run" || got.Attempts != 1 {
			t.Fatalf("invocation %d = %+v, want %s/index.run attempt 1", i, got, want)
		}
	}
}

// TestHandleEmitsInvocationSpanOnlyForExecutedHandlers pins the
// tracing boundary: only an invocation that actually executes emits a
// function.invoke span. A protected skip and an unavailable match emit
// none, and the unavailable match still dominates the return value.
func TestHandleEmitsInvocationSpanOnlyForExecutedHandlers(t *testing.T) {
	// Given an executable app, a protected app, and an unavailable app.
	rec := withSpanRecorder(t)
	alphaExec := &countingExecutor{}
	betaExec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		alwaysMatchFn(t, "alpha", alphaExec),
		alwaysMatchFn(t, "beta", betaExec),
		unavailableMatchFn(t, "gamma"),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	now := time.Now()
	prog.setClock(func() time.Time { return now })
	prog.nextAt["beta/index.run"] = now.Add(time.Hour)
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// When the delivery is handled.
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

	// Then only alpha was traced, and unavailable wins the return.
	if !errors.Is(err, ErrAppUnavailable) {
		t.Fatalf("Handle error = %v, want ErrAppUnavailable", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle error = %v, must not be ErrInvocationNotEligible", err)
	}
	if alphaExec.count() != 1 || betaExec.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 1/0",
			alphaExec.count(), betaExec.count())
	}
	spans := invokeSpans(t, rec)
	if len(spans) != 1 {
		t.Fatalf("function.invoke spans = %d, want 1 (executed only)", len(spans))
	}
	if got := attrString(spans[0], "relay.app.name"); got != "alpha" {
		t.Fatalf("span app = %q, want alpha", got)
	}
	if got := attrString(spans[0], "function.result"); got != "success" {
		t.Fatalf("span result = %q, want success", got)
	}
}

// TestHandlePanicInvocationSpanRecordsError pins the panic boundary
// for tracing and settlement preparation: a panicking handler emits a
// failed function.invoke span, its sibling still executes, and the
// matching snapshot is recorded despite the panic delivery.
func TestHandlePanicInvocationSpanRecordsError(t *testing.T) {
	// Given a panicking app sorted before a succeeding app.
	rec := withSpanRecorder(t)
	betaExec := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", app.DefaultRetries, panicExecutor{}),
		alwaysMatchFn(t, "beta", betaExec),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := invocation.WithMatchingScope(
		brokerredis.WithInvocationState(context.Background(), prog))

	// When the delivery is handled.
	err := r.Handle(ctx, "m-1", map[string]any{"status": "ok"})

	// Then the panic is a failed attempt and beta still completed.
	if err == nil || !strings.Contains(err.Error(), "executor panic") {
		t.Fatalf("Handle error = %v, want the executor panic failure", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) ||
		errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle error = %v, want a plain retryable error", err)
	}
	if len(prog.failures) != 1 {
		t.Fatalf("failures = %v, want alpha's one retry backoff", prog.failures)
	}
	if !prog.IsComplete("beta/index.run") || betaExec.count() != 1 {
		t.Fatal("beta should have executed and completed")
	}
	spans := invokeSpans(t, rec)
	if len(spans) != 2 {
		t.Fatalf("function.invoke spans = %d, want 2 (panic + success)", len(spans))
	}
	panicIdx := -1
	for i := range spans {
		if attrString(spans[i], "relay.app.name") == "alpha" {
			panicIdx = i
		}
	}
	if panicIdx < 0 {
		t.Fatal("no span recorded for the panicking invocation")
	}
	if got := attrString(spans[panicIdx], "function.result"); got != "failure" {
		t.Fatalf("panic span result = %q, want failure", got)
	}
	if spans[panicIdx].Status.Code != codes.Error {
		t.Fatalf("panic span status = %v, want codes.Error", spans[panicIdx].Status.Code)
	}
	snapshot, ok := invocation.MatchingEligibilityFrom(ctx)
	if !ok || !snapshot.Complete {
		t.Fatalf("snapshot = %+v (ok=%v), want a complete snapshot", snapshot, ok)
	}
	wantMatched := []string{"alpha/index.run", "beta/index.run"}
	if !slices.Equal(snapshot.Matched, wantMatched) {
		t.Fatalf("snapshot matched = %v, want %v", snapshot.Matched, wantMatched)
	}
}
