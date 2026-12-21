//go:build !integration && !e2e

package runner_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"relay/internal/app"
	brokerredis "relay/internal/broker/redis"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// externalExecutor records the execution identity the shared attempt boundary
// stamps, so this package can assert the exported inputs reach the executor.
type externalExecutor struct {
	calls      int
	handler    string
	payload    string
	meta       runtime.RunMeta
	handlerCtx runtime.HandlerContext
	err        error
}

func (e *externalExecutor) Execute(
	ctx context.Context, _ *runtime.Prepared, handler string, payload []byte,
	_ []string,
	captureResult bool) (runtime.ExecutionResult, error) {
	e.calls++
	e.handler = handler
	e.payload = string(payload)
	e.meta = runtime.RunMetaFrom(ctx)
	e.handlerCtx = runtime.HandlerContextFrom(ctx)
	return runtime.ExecutionResult{}, e.err
}

// unclaimedBrokerState embeds a nil InvocationState. ExecuteAttempt must never
// call into the broker state carried on ctx: an external caller can only make a
// state-free attempt. Any promoted method call would panic.
type unclaimedBrokerState struct{ brokerredis.InvocationState }

// TestExecuteAttemptExternalReuseIsStateFree pins the exported execution reuse
// boundary. A package outside runner can acquire an admitted app and its image
// pin from the registry and execute one attempt, but AttemptRequest exposes no
// claim, trace lineage, or settlement hook, so an external caller cannot run a
// fenced broker invocation or resolve broker state. The nil-backed invocation
// state on ctx makes any broker-state call panic, proving it settles nothing.
func TestExecuteAttemptExternalReuseIsStateFree(t *testing.T) {
	exec := &externalExecutor{}
	pf := runner.NewPrepared(
		app.App{Name: "fn", Template: &app.Template{Runtime: "nodejs24.x"}},
		&runtime.Prepared{Name: "fn", Image: "relay-app-fn:v1"},
		exec,
	)
	r := runner.New([]*runner.PreparedApp{pf}, testutil.DiscardLogger())

	acquired, lease := r.Registry().Acquire("fn")
	if acquired == nil {
		t.Fatal("Acquire returned no app for a registered name")
	}
	defer lease.Release()

	admission, admitted, _ := r.Reserve(context.Background(), acquired)
	if !admitted {
		t.Fatal("Reserve failed")
	}
	defer admission.Release()
	ctx := brokerredis.WithInvocationState(admission.Context(), unclaimedBrokerState{})
	res := r.ExecuteAttempt(ctx, runner.AttemptRequest{
		App:     acquired,
		Handler: "index.run",
		Payload: []byte(`{"status":"ok"}`),
		RunMeta: runtime.RunMeta{
			Type:    runtime.ContainerTypeEvent,
			App:     "fn",
			Handler: "index.run",
		},
		HandlerContext: runtime.HandlerContext{
			RequestID: "req-1", App: "fn", Handler: "index.run",
			Attempt: 2, MaxAttempts: 5,
		},
	})

	if res.Outcome != runner.AttemptSucceeded || res.Err != nil {
		t.Fatalf("result = %+v, want a clean state-free success", res)
	}
	if exec.calls != 1 || exec.handler != "index.run" ||
		exec.payload != `{"status":"ok"}` {
		t.Fatalf("executor calls = %d, handler = %q, payload = %q",
			exec.calls, exec.handler, exec.payload)
	}
	if exec.meta.Type != runtime.ContainerTypeEvent ||
		exec.meta.App != "fn" || exec.meta.Handler != "index.run" {
		t.Fatalf("RunMeta = %+v, want the caller's execution identity", exec.meta)
	}
	if exec.handlerCtx.RequestID != "req-1" ||
		exec.handlerCtx.MaxAttempts != 5 {
		t.Fatalf("HandlerContext = %+v, want the caller's attempt identity",
			exec.handlerCtx)
	}

	// A failed attempt is where broker settlement would occur. The nil state on
	// ctx must stay untouched here too: ExecuteAttempt reports the failure to
	// its caller and never records a retry or exhaustion transition.
	exec.err = errors.New("boom")
	failedAdmission, admitted, _ := r.Reserve(context.Background(), acquired)
	if !admitted {
		t.Fatal("Reserve failed for second attempt")
	}
	defer failedAdmission.Release()
	failed := r.ExecuteAttempt(
		brokerredis.WithInvocationState(failedAdmission.Context(), unclaimedBrokerState{}),
		runner.AttemptRequest{App: acquired, Handler: "index.run"},
	)
	if failed.Outcome != runner.AttemptAmbiguous || failed.Err == nil {
		t.Fatalf("result = %+v, want a failed attempt", failed)
	}
	if exec.calls != 2 {
		t.Fatalf("executor calls = %d, want 2", exec.calls)
	}

	if missing, missingLease := r.Registry().Acquire("missing"); missing != nil {
		t.Fatalf("Acquire(missing) = %+v, want nil app", missing)
	} else if missingLease != nil {
		t.Fatalf("Acquire(missing) lease = %+v, want nil", missingLease)
	}
}

// TestExternalAdmissionRejectsCanceledContextAndReleasesSlots pins the
// exported admission's cancellation and release behavior from outside the
// package: Reserve rejects a canceled context, the held admission's Release is
// idempotent, and releasing it returns capacity so a later Reserve succeeds.
// It deliberately makes no capacity claim — a canceled context is rejected
// before any slot wait — because actual per-app/global capacity rejection is
// covered in-package by reserve_test.go.
func TestExternalAdmissionRejectsCanceledContextAndReleasesSlots(t *testing.T) {
	pf := runner.NewPrepared(
		app.App{Name: "fn", Template: &app.Template{Runtime: "nodejs24.x", Concurrency: 1}},
		&runtime.Prepared{Name: "fn", Image: "relay-app-fn:v1"},
		&externalExecutor{},
	)
	r := runner.New([]*runner.PreparedApp{pf}, testutil.DiscardLogger())
	first, ok, _ := r.Reserve(context.Background(), pf)
	if !ok {
		t.Fatal("first Reserve failed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if second, admitted, _ := r.Reserve(ctx, pf); admitted {
		second.Release()
		t.Fatal("second Reserve admitted despite a canceled context")
	}
	first.Release()
	first.Release()
	third, admitted, _ := r.Reserve(context.Background(), pf)
	if !admitted {
		t.Fatal("capacity remained held after Release")
	}
	third.Release()
}

func TestExternalAdmissionRejectionPreventsClaimAndExecution(t *testing.T) {
	exec := &externalExecutor{}
	pf := runner.NewPrepared(
		app.App{Name: "fn", Template: &app.Template{Runtime: "nodejs24.x"}},
		&runtime.Prepared{Name: "fn", Image: "relay-app-fn:v1"},
		exec,
	)
	r := runner.New([]*runner.PreparedApp{pf}, testutil.DiscardLogger())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	admission, admitted, _ := r.Reserve(ctx, pf)
	if admitted || admission != nil {
		t.Fatal("Reserve succeeded with a canceled context")
	}

	claims := 0
	if admitted {
		claims++
		r.ExecuteAttempt(admission.Context(), runner.AttemptRequest{
			App: pf, Handler: "index.run",
		})
	}
	if claims != 0 || exec.calls != 0 {
		t.Fatalf("claims = %d, execution calls = %d after admission rejection", claims, exec.calls)
	}
}

func TestExecuteAttemptRequiresLiveSingleUseAdmission(t *testing.T) {
	exec := &externalExecutor{}
	pf := runner.NewPrepared(
		app.App{Name: "fn", Template: &app.Template{Runtime: "nodejs24.x"}},
		&runtime.Prepared{Name: "fn", Image: "relay-app-fn:v1"},
		exec,
	)
	r := runner.New([]*runner.PreparedApp{pf}, testutil.DiscardLogger())
	req := runner.AttemptRequest{App: pf, Handler: "index.run"}

	if result := r.ExecuteAttempt(context.Background(), req); result.Err == nil ||
		!strings.Contains(result.Err.Error(), "live, unused admission") {
		t.Fatalf("unreserved ExecuteAttempt = %+v, want explicit admission rejection", result)
	}
	if exec.calls != 0 {
		t.Fatalf("unreserved ExecuteAttempt dispatched %d times", exec.calls)
	}

	released, ok, _ := r.Reserve(context.Background(), pf)
	if !ok {
		t.Fatal("Reserve failed")
	}
	ctx := released.Context()
	released.Release()
	released.Release()
	if result := r.ExecuteAttempt(ctx, req); result.Err == nil {
		t.Fatalf("ExecuteAttempt with released admission = %+v, want rejection", result)
	}
	if exec.calls != 0 {
		t.Fatalf("released admission dispatched %d times", exec.calls)
	}

	admission, ok, _ := r.Reserve(context.Background(), pf)
	if !ok {
		t.Fatal("Reserve failed after release")
	}
	defer admission.Release()
	if result := r.ExecuteAttempt(admission.Context(), req); result.Outcome != runner.AttemptSucceeded {
		t.Fatalf("first use of admission = %+v, want success", result)
	}
	if result := r.ExecuteAttempt(admission.Context(), req); result.Err == nil {
		t.Fatalf("reused admission = %+v, want rejection", result)
	}
	if exec.calls != 1 {
		t.Fatalf("executor calls = %d, want one dispatch", exec.calls)
	}
}
