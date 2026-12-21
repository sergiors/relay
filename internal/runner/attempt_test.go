//go:build !integration && !e2e

package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// staticErrExecutor always returns err, so ExecuteAttempt's outcome
// classification can be exercised without a Docker daemon.
type staticErrExecutor struct {
	err error
}

func (e staticErrExecutor) Execute(_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string, _ bool) (runtime.ExecutionResult, error) {
	return runtime.ExecutionResult{}, e.err
}

func admittedContext(t *testing.T, r *Runner, pf *PreparedApp) context.Context {
	t.Helper()
	a, ok, _ := r.Reserve(context.Background(), pf)
	if !ok {
		t.Fatal("Reserve failed")
	}
	t.Cleanup(a.Release)
	return a.Context()
}

// TestExecuteAttemptClassifiesAttemptOutcomes pins the shared classification
// table ExecuteAttempt returns to the event, schedule, and manual callers: a
// clean dispatch succeeds, an executor error fails, the warm-budget sentinel
// classifies as backpressure (never a handler failure), a panic is recovered
// into a failed attempt, and a preparation failure never dispatches and carries
// a zero duration. The result stays settlement-free: no claim or invocation
// state is touched here.
func TestExecuteAttemptClassifiesAttemptOutcomes(t *testing.T) {
	t.Run("success stamps workload identity and reports success", func(t *testing.T) {
		exec := &captureExecutor{}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, exec)

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:     pf,
			Handler: "index.run",
			Payload: []byte(`{"status":"ok"}`),
			RunMeta: runtime.RunMeta{
				Type:    runtime.ContainerTypeEvent,
				App:     "fn",
				Handler: "index.run",
			},
			HandlerContext: newHandlerContext("req-1", "fn", "index.run", "", 2, 5),
		})

		if res.Outcome != AttemptSucceeded || res.Err != nil || res.Panicked || res.Preparation {
			t.Fatalf("result = %+v, want a clean success", res)
		}
		if exec.count() != 1 {
			t.Fatalf("executor calls = %d, want 1", exec.count())
		}
		meta := exec.gotMeta()
		if meta.Type != runtime.ContainerTypeEvent || meta.App != "fn" || meta.Handler != "index.run" {
			t.Fatalf("RunMeta = %+v, want the stamped workload identity", meta)
		}
		hctx := exec.gotHandlerContext()
		if hctx.RequestID != "req-1" || hctx.Attempt != 2 || hctx.MaxAttempts != 5 {
			t.Fatalf("HandlerContext = %+v, want the stamped attempt identity", hctx)
		}
	})

	t.Run("unclassified executor error is ambiguous", func(t *testing.T) {
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, staticErrExecutor{err: errors.New("boom")})

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:     pf,
			Handler: "index.run",
		})

		if res.Outcome != AttemptAmbiguous || res.Err == nil {
			t.Fatalf("result = %+v, want AttemptAmbiguous carrying the executor error", res)
		}
		if res.Preparation || res.Panicked || res.Outcome == AttemptBackpressured {
			t.Fatalf("result = %+v, want a plain dispatch failure", res)
		}
		if !strings.Contains(res.Err.Error(), "boom") {
			t.Fatalf("err = %v, want the executor error", res.Err)
		}
	})

	t.Run("explicit handler result is a failed attempt", func(t *testing.T) {
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name: "fn", rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, staticErrExecutor{err: &runtime.HandlerError{Handler: "index.run", Message: "boom"}})
		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App: pf, Handler: "index.run",
		})
		if res.Outcome != AttemptFailed || res.Err == nil {
			t.Fatalf("result = %+v, want explicit handler failure", res)
		}
	})

	t.Run("warm-budget sentinel classifies as backpressure", func(t *testing.T) {
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, staticErrExecutor{err: runtime.ErrWarmBudgetSaturated})

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:     pf,
			Handler: "index.run",
		})

		if res.Outcome != AttemptBackpressured {
			t.Fatalf("result = %+v, want AttemptBackpressured", res)
		}
		if res.Preparation {
			t.Fatal("create-time warm saturation is a dispatch failure, not preparation")
		}
		if !errors.Is(res.Err, runtime.ErrWarmBudgetSaturated) {
			t.Fatalf("err = %v, want the warm-budget sentinel preserved", res.Err)
		}
	})

	t.Run("executor panic is recovered into a failed attempt", func(t *testing.T) {
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, panicExecutor{})

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:     pf,
			Handler: "index.run",
		})

		if !res.Panicked || res.PanicValue != "executor boom" {
			t.Fatalf("result = %+v, want the recovered panic value", res)
		}
		if res.Outcome != AttemptAmbiguous || res.Err == nil ||
			!strings.Contains(res.Err.Error(), "executor panic") {
			t.Fatalf("result = %+v, want a failed attempt wrapping the panic", res)
		}
		if res.Outcome == AttemptBackpressured || res.Preparation {
			t.Fatalf("result = %+v, want neither backpressure nor preparation", res)
		}
	})

	t.Run("preparation failure never dispatches with zero duration", func(t *testing.T) {
		exec := &countingExecutor{}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := fnWithEnv(t, "fn", exec, nil, map[string]app.SecretRef{"TOKEN": "tok"})

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:     pf,
			Handler: "index.run",
		})

		if res.Outcome != AttemptFailed || !res.Preparation {
			t.Fatalf("result = %+v, want a preparation failure", res)
		}
		if res.Duration != 0 {
			t.Fatalf("duration = %s, want 0 (nothing was dispatched)", res.Duration)
		}
		if res.Outcome == AttemptBackpressured || res.Panicked {
			t.Fatalf("result = %+v, want neither backpressure nor panic", res)
		}
		if exec.count() != 0 {
			t.Fatalf("executor calls = %d, want 0 (preparation failed before dispatch)", exec.count())
		}
		if res.Err == nil || !strings.Contains(res.Err.Error(), `secret "tok"`) {
			t.Fatalf("err = %v, want it to name the secret reference", res.Err)
		}
	})
}

// captureFailExecutor returns a NON-EMPTY captured result alongside its canned
// error, so a test can prove a failed attempt clears the result member rather
// than merely observing a naturally empty value. It also records the capture
// flag the attempt dispatched with.
type captureFailExecutor struct {
	err     error
	capture bool
}

func (e *captureFailExecutor) Execute(
	_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string,
	captureResult bool,
) (runtime.ExecutionResult, error) {
	e.capture = captureResult
	return runtime.ExecutionResult{
		Result:    json.RawMessage(`{"n":1}`),
		HasResult: true,
	}, e.err
}

// TestExecuteAttemptPassesPayloadBytesThrough pins the raw payload boundary:
// ExecuteAttempt hands AttemptRequest.Payload to the executor byte-for-byte
// for every JSON value shape. Nothing between the caller and the dispatch may
// parse, re-encode, or normalize the bytes — whitespace and non-ASCII UTF-8
// must survive untouched, and an explicit null is a payload, not an absence.
func TestExecuteAttemptPassesPayloadBytesThrough(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{name: "object", payload: []byte(`{"status":"ok"}`)},
		{name: "array", payload: []byte(`[1,2]`)},
		{name: "string", payload: []byte(`"hello"`)},
		{name: "number", payload: []byte(`42`)},
		{name: "true", payload: []byte(`true`)},
		{name: "false", payload: []byte(`false`)},
		{name: "null", payload: []byte(`null`)},
		{name: "zero", payload: []byte(`0`)},
		{name: "empty string", payload: []byte(`""`)},
		{name: "empty array", payload: []byte(`[]`)},
		{name: "empty object", payload: []byte(`{}`)},
		{name: "unnormalized whitespace and unicode",
			payload: []byte(`{ "k" : "héllo🙂" }`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &captureExecutor{}
			r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
			pf := buildFn(fnSpec{
				name:  "fn",
				rules: []app.EventRule{alwaysMatchRule(time.Second)},
			}, exec)

			res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
				App:     pf,
				Handler: "index.run",
				Payload: tc.payload,
			})

			if res.Outcome != AttemptSucceeded || res.Err != nil {
				t.Fatalf("result = %+v, want a clean success", res)
			}
			if exec.count() != 1 {
				t.Fatalf("executor calls = %d, want 1", exec.count())
			}
			_, got := exec.got()
			if !bytes.Equal(got, tc.payload) {
				t.Errorf(
					"payload = %q, want the request bytes verbatim %q",
					got, tc.payload,
				)
			}
		})
	}
}

// TestExecuteAttemptCarriesCapturedRawResultIntoSecondAttempt pins raw
// result fidelity across attempts: the bytes ExecuteAttempt reports from a
// captured execution are the executor's exact bytes for every JSON value
// shape, and handing those captured bytes directly to a second
// ExecuteAttempt as its payload reaches the executor unchanged — the runner
// never decodes or re-encodes result or payload bytes on either hop.
func TestExecuteAttemptCarriesCapturedRawResultIntoSecondAttempt(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{name: "object", raw: `{"k":"v"}`},
		{name: "array", raw: `[1,2]`},
		{name: "string", raw: `"s"`},
		{name: "number", raw: `42`},
		{name: "true", raw: `true`},
		{name: "false", raw: `false`},
		{name: "null", raw: `null`},
		{name: "zero", raw: `0`},
		{name: "empty string", raw: `""`},
		{name: "empty array", raw: `[]`},
		{name: "empty object", raw: `{}`},
		{name: "unicode", raw: `"héllo🙂"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &captureExecutor{}
			exec.setResult("index.run", tc.raw)
			r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
			pf := buildFn(fnSpec{
				name:  "fn",
				rules: []app.EventRule{alwaysMatchRule(time.Second)},
			}, exec)

			first := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
				App:           pf,
				Handler:       "index.run",
				Payload:       []byte(`{"seed":1}`),
				CaptureResult: true,
			})
			if first.Outcome != AttemptSucceeded || first.Err != nil {
				t.Fatalf("first = %+v, want a clean captured success", first)
			}
			if !first.Result.HasResult ||
				!bytes.Equal(first.Result.Result, []byte(tc.raw)) {
				t.Fatalf(
					"captured result = %s (HasResult=%t), want the executor's raw bytes %s",
					first.Result.Result, first.Result.HasResult, tc.raw,
				)
			}

			second := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
				App:     pf,
				Handler: "index.run",
				Payload: first.Result.Result,
			})
			if second.Outcome != AttemptSucceeded || second.Err != nil {
				t.Fatalf("second = %+v, want a clean success", second)
			}
			_, got := exec.got()
			if !bytes.Equal(got, []byte(tc.raw)) {
				t.Errorf(
					"second-attempt payload = %q, want the captured bytes verbatim %q",
					got, tc.raw,
				)
			}
		})
	}
}

// TestExecuteAttemptClassifiesDefinitiveRuntimeFailures pins the two typed
// definitive-failure classes that must never read as ambiguous: a completed
// handler whose requested result could not be captured (ResultCaptureError
// after the executor was called with CaptureResult=true) and a request that
// never reached the bootstrap (NotDispatchedError). Both classify
// AttemptFailed, keep their concrete type reachable through errors.As, and
// expose no captured result.
func TestExecuteAttemptClassifiesDefinitiveRuntimeFailures(t *testing.T) {
	t.Run("result capture failure is a definitive failed attempt", func(t *testing.T) {
		exec := &captureFailExecutor{err: &runtime.ResultCaptureError{
			Handler: "index.run", Message: "unsupported captured result",
		}}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, exec)

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:           pf,
			Handler:       "index.run",
			Payload:       []byte(`{"status":"ok"}`),
			CaptureResult: true,
		})

		if res.Outcome != AttemptFailed {
			t.Fatalf("outcome = %v, want AttemptFailed (a capture failure is definitive)", res.Outcome)
		}
		if !exec.capture {
			t.Fatal("executor was not called with CaptureResult=true")
		}
		var captureErr *runtime.ResultCaptureError
		if !errors.As(res.Err, &captureErr) {
			t.Fatalf("err = %v, want the typed ResultCaptureError preserved", res.Err)
		}
		if captureErr.Handler != "index.run" ||
			captureErr.Message != "unsupported captured result" {
			t.Fatalf("capture error = %+v, want the handler and reason preserved", captureErr)
		}
		if res.Result.HasResult || res.Result.Result != nil {
			t.Fatalf("result = %+v, want it cleared on failure", res.Result)
		}
		if res.Preparation || res.Panicked || res.Outcome == AttemptBackpressured {
			t.Fatalf("result = %+v, want neither preparation, panic, nor backpressure", res)
		}
	})

	t.Run("not-dispatched failure is a definitive failed attempt", func(t *testing.T) {
		underlying := errors.New("request frame exceeds the limit")
		exec := &captureFailExecutor{err: &runtime.NotDispatchedError{Err: underlying}}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, exec)

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:     pf,
			Handler: "index.run",
			Payload: []byte(`{"status":"ok"}`),
		})

		if res.Outcome != AttemptFailed {
			t.Fatalf("outcome = %v, want AttemptFailed (the handler never ran)", res.Outcome)
		}
		var notDispatched *runtime.NotDispatchedError
		if !errors.As(res.Err, &notDispatched) {
			t.Fatalf("err = %v, want the typed NotDispatchedError preserved", res.Err)
		}
		if !errors.Is(res.Err, underlying) {
			t.Fatalf("err = %v, want the wrapped cause preserved", res.Err)
		}
		if res.Result.HasResult || res.Result.Result != nil {
			t.Fatalf("result = %+v, want it cleared on failure", res.Result)
		}
		if res.Preparation || res.Panicked || res.Outcome == AttemptBackpressured {
			t.Fatalf("result = %+v, want neither preparation, panic, nor backpressure", res)
		}
	})
}

// TestExecuteAttemptEnforcesAdmissionInputs pins the admission guard at the
// shared execution boundary: an attempt request without an admitted app, an
// unavailable app, or a missing handler is rejected as a preparation failure
// before any dispatch, and an app that still owns a publication lease requires
// the caller's pinned share so an execution can never run against an image its
// caller does not hold.
func TestExecuteAttemptEnforcesAdmissionInputs(t *testing.T) {
	t.Run("nil app", func(t *testing.T) {
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{name: "admission", rules: []app.EventRule{alwaysMatchRule(time.Second)}}, &countingExecutor{})

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{Handler: "index.run"})

		if res.Outcome != AttemptFailed || !res.Preparation || res.Err == nil {
			t.Fatalf("result = %+v, want a preparation failure", res)
		}
		if !strings.Contains(res.Err.Error(), "requires an admitted app") {
			t.Fatalf("err = %v, want the admitted-app rejection", res.Err)
		}
		if res.Duration != 0 {
			t.Fatalf("duration = %s, want 0 (rejected before dispatch)", res.Duration)
		}
	})

	t.Run("unavailable app", func(t *testing.T) {
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := NewUnavailable(app.App{Name: "ghost", Template: &app.Template{Runtime: "nodejs24.x"}})
		admissionPF := buildFn(fnSpec{name: "admission", rules: []app.EventRule{alwaysMatchRule(time.Second)}}, &countingExecutor{})

		res := r.ExecuteAttempt(admittedContext(t, r, admissionPF), AttemptRequest{
			App:     pf,
			Handler: "index.run",
		})

		if res.Outcome != AttemptFailed || !res.Preparation || res.Err == nil {
			t.Fatalf("result = %+v, want a preparation failure", res)
		}
		if !strings.Contains(res.Err.Error(), `app "ghost" is unavailable`) {
			t.Fatalf("err = %v, want the unavailability rejection", res.Err)
		}
	})

	t.Run("app without template", func(t *testing.T) {
		exec := &countingExecutor{}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := NewPrepared(
			app.App{Name: "fn"},
			&runtime.Prepared{Name: "fn", Image: "relay-app-fn:v1"}, exec,
		)

		if admission, ok, _ := r.Reserve(context.Background(), pf); ok || admission != nil {
			t.Fatal("Reserve admitted an app without a template")
		}
		if exec.count() != 0 {
			t.Fatalf("executor calls = %d, want 0 (rejected before dispatch)", exec.count())
		}
	})

	t.Run("app without prepared image", func(t *testing.T) {
		exec := &countingExecutor{}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := NewPrepared(
			app.App{Name: "fn", Template: &app.Template{Runtime: "nodejs24.x"}},
			nil, exec,
		)

		if admission, ok, _ := r.Reserve(context.Background(), pf); ok || admission != nil {
			t.Fatal("Reserve admitted an app without a prepared image")
		}
		if exec.count() != 0 {
			t.Fatalf("executor calls = %d, want 0 (rejected before dispatch)", exec.count())
		}
	})

	t.Run("app without executor", func(t *testing.T) {
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := NewPrepared(
			app.App{Name: "fn", Template: &app.Template{Runtime: "nodejs24.x"}},
			&runtime.Prepared{Name: "fn", Image: "relay-app-fn:v1"}, nil,
		)

		if admission, ok, _ := r.Reserve(context.Background(), pf); ok || admission != nil {
			t.Fatal("Reserve admitted an app without an executor")
		}
	})

	t.Run("empty handler", func(t *testing.T) {
		exec := &countingExecutor{}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, exec)

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{App: pf})

		if res.Outcome != AttemptFailed || !res.Preparation || res.Err == nil {
			t.Fatalf("result = %+v, want a preparation failure", res)
		}
		if !strings.Contains(res.Err.Error(), "requires a handler") {
			t.Fatalf("err = %v, want the handler rejection", res.Err)
		}
		if exec.count() != 0 {
			t.Fatalf("executor calls = %d, want 0 (rejected before dispatch)", exec.count())
		}
	})

	t.Run("missing pinned lease", func(t *testing.T) {
		mgr := &runtime.Manager{}
		lease, err := mgr.AcquireImageLease("relay-app-a:v1")
		if err != nil {
			t.Fatalf("acquire lease: %v", err)
		}
		defer lease.Release()
		exec := &countingExecutor{}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, exec)
		pf.lease = lease

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:     pf,
			Handler: "index.run",
		})

		if res.Outcome != AttemptFailed || !res.Preparation || res.Err == nil {
			t.Fatalf("result = %+v, want a preparation failure", res)
		}
		if !strings.Contains(res.Err.Error(), "requires a pinned image lease") {
			t.Fatalf("err = %v, want the lease rejection", res.Err)
		}
		if exec.count() != 0 {
			t.Fatalf("executor calls = %d, want 0 (rejected before dispatch)", exec.count())
		}
	})

	t.Run("caller-pinned lease admits the attempt", func(t *testing.T) {
		mgr := &runtime.Manager{}
		lease, err := mgr.AcquireImageLease("relay-app-a:v1")
		if err != nil {
			t.Fatalf("acquire lease: %v", err)
		}
		defer lease.Release()
		exec := &captureExecutor{}
		r := NewWithMetrics(nil, testutil.DiscardLogger(), nil)
		pf := buildFn(fnSpec{
			name:  "fn",
			rules: []app.EventRule{alwaysMatchRule(time.Second)},
		}, exec)
		pf.lease = lease
		share := lease.Share()
		defer share.Release()

		res := r.ExecuteAttempt(admittedContext(t, r, pf), AttemptRequest{
			App:     pf,
			Handler: "index.run",
			Lease:   share,
		})

		if res.Outcome != AttemptSucceeded || res.Err != nil {
			t.Fatalf("result = %+v, want a clean success with the pinned lease", res)
		}
		if exec.count() != 1 {
			t.Fatalf("executor calls = %d, want 1", exec.count())
		}
	})
}

// TestInvokeHandlerSecretResolutionFailureIsPreparation pins the schedule
// path's preparation-failure contract after the shared execution extraction:
// an unresolvable secret reference fails before dispatch (zero duration, no
// executor call), is reported with the schedule invocation prefix, and charges
// exactly one failure observation with no retry or DLQ attribution (the
// state-free path confirms no claim).
func TestInvokeHandlerSecretResolutionFailureIsPreparation(t *testing.T) {
	// given an app whose template references a secret with no provider configured
	exec := &countingExecutor{}
	m := metrics.New()
	pf := buildFn(fnSpec{
		name:  "fn",
		rules: []app.EventRule{alwaysMatchRule(time.Second)},
		schedules: []app.Schedule{{
			Name:     "sched",
			Handler:  "index.run",
			Cron:     "0 3 * * *",
			Location: time.UTC,
			Timeout:  time.Second,
		}},
		secrets: map[string]app.SecretRef{"TOKEN": "tok"},
	}, exec)
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), m)

	// when the state-free schedule path executes the handler
	err := r.InvokeHandler(context.Background(), "1-0", "fn", "sched", "index.run", []byte(`{}`))

	// then the preparation failure is reported without dispatch or broker
	// attribution
	if err == nil {
		t.Fatal("InvokeHandler succeeded despite an unresolvable secret reference")
	}
	for _, want := range []string{
		"schedule invocation:", `app "fn" handler "index.run"`, "no secret provider", "tok",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v, want it to contain %q", err, want)
		}
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (preparation failed before dispatch)", exec.count())
	}
	if got := m.Counter(metrics.MetricHandlerFailure); got != 1 {
		t.Fatalf("handler_failure_total = %d, want 1", got)
	}
	if count, sum := m.HistogramLabels(metrics.MetricHandlerDuration, []metrics.Label{
		{Name: "app", Value: "fn"},
		{Name: "handler", Value: "index.run"},
	}); count != 1 || sum != 0 {
		t.Fatalf("handler_duration_seconds = (%d observations, sum %v), want one zero-duration observation",
			count, sum)
	}
	if got := m.Counter(metrics.MetricFunctionRetries); got != 0 {
		t.Fatalf("retries_total = %d, want 0 (the state-free path never claims an attempt)", got)
	}
	if got := m.Counter(metrics.MetricFunctionDLQ); got != 0 {
		t.Fatalf("dlq_total = %d, want 0 (no broker lifecycle on this path)", got)
	}
}

// TestInvokeAppSecretResolutionFailureIsPreparation pins the manual path's
// preparation-failure contract after the shared execution extraction: the
// matching handler counts as attempted but never dispatches, the error names
// the app, handler, and secret reference, and exactly one zero-duration
// failure is charged with no retry or DLQ attribution.
func TestInvokeAppSecretResolutionFailureIsPreparation(t *testing.T) {
	// given an app whose template references a secret with no provider configured
	exec := &countingExecutor{}
	m := metrics.New()
	r := NewWithMetrics([]*PreparedApp{
		fnWithEnv(t, "fn", exec, nil, map[string]app.SecretRef{"TOKEN": "tok"}),
	}, testutil.DiscardLogger(), m)

	// when an operator invokes the matching handler manually
	invoked, _, err := r.InvokeApp(context.Background(), "fn", map[string]any{"status": "ok"})

	// then the preparation failure is reported without dispatch or broker
	// attribution
	if err == nil {
		t.Fatal("InvokeApp succeeded despite an unresolvable secret reference")
	}
	if invoked != 1 {
		t.Fatalf("invoked = %d, want 1 (the matching handler was attempted)", invoked)
	}
	for _, want := range []string{`app "fn" handler "index.run"`, "no secret provider", "tok"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v, want it to contain %q", err, want)
		}
	}
	if exec.count() != 0 {
		t.Fatalf("executor calls = %d, want 0 (preparation failed before dispatch)", exec.count())
	}
	if got := m.Counter(metrics.MetricHandlerFailure); got != 1 {
		t.Fatalf("handler_failure_total = %d, want 1", got)
	}
	if count, sum := m.HistogramLabels(metrics.MetricHandlerDuration, []metrics.Label{
		{Name: "app", Value: "fn"},
		{Name: "handler", Value: "index.run"},
	}); count != 1 || sum != 0 {
		t.Fatalf("handler_duration_seconds = (%d observations, sum %v), want one zero-duration observation",
			count, sum)
	}
	if got := m.Counter(metrics.MetricFunctionRetries); got != 0 {
		t.Fatalf("retries_total = %d, want 0 (manual invocation writes no broker state)", got)
	}
	if got := m.Counter(metrics.MetricFunctionDLQ); got != 0 {
		t.Fatalf("dlq_total = %d, want 0 (manual invocation writes no broker state)", got)
	}
}

// wallScopeProbeExecutor records the context it was executed with, so a test
// can observe the invocation wall scope's lifecycle after an entry path
// returns.
type wallScopeProbeExecutor struct {
	mu  sync.Mutex
	ctx context.Context
}

func (e *wallScopeProbeExecutor) Execute(
	ctx context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string,
	captureResult bool) (runtime.ExecutionResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ctx = ctx
	return conformingCapture(captureResult), nil
}

func (e *wallScopeProbeExecutor) executedCtx() context.Context {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ctx
}

func assertWallScopeCanceled(t *testing.T, exec *wallScopeProbeExecutor) {
	t.Helper()
	ctx := exec.executedCtx()
	if ctx == nil {
		t.Fatal("executor was never invoked")
	}
	if err := ctx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("wall scope err = %v, want context.Canceled after the entry path returned", err)
	}
}

// TestInvocationWallScopeCanceledWhenEntryPathReturns pins the caller-owned
// cancel contract of the shared execution path: runInvocation no longer
// cancels the invocation wall scope, so each entry path (event Handle, manual
// InvokeApp, schedule InvokeHandler) must release it before returning. A
// dropped cancel would leave the invocation context alive until its wall
// deadline instead.
func TestInvocationWallScopeCanceledWhenEntryPathReturns(t *testing.T) {
	t.Run("event path", func(t *testing.T) {
		exec := &wallScopeProbeExecutor{}
		r := New([]*PreparedApp{alwaysMatchFn(t, "fn", exec)}, testutil.DiscardLogger())

		if err := r.Handle(context.Background(), "m-0", map[string]any{"status": "ok"}); err != nil {
			t.Fatalf("Handle: %v", err)
		}
		assertWallScopeCanceled(t, exec)
	})

	t.Run("manual path", func(t *testing.T) {
		exec := &wallScopeProbeExecutor{}
		r := New([]*PreparedApp{alwaysMatchFn(t, "fn", exec)}, testutil.DiscardLogger())

		if _, _, err := r.InvokeApp(context.Background(), "fn", map[string]any{"status": "ok"}); err != nil {
			t.Fatalf("InvokeApp: %v", err)
		}
		assertWallScopeCanceled(t, exec)
	})

	t.Run("schedule path", func(t *testing.T) {
		exec := &wallScopeProbeExecutor{}
		r := New([]*PreparedApp{schedFn(t, "fn", exec, time.Second)}, testutil.DiscardLogger())

		if err := r.InvokeHandler(
			context.Background(), "1-0", "fn", "sched", "index.run", []byte(`{}`),
		); err != nil {
			t.Fatalf("InvokeHandler: %v", err)
		}
		assertWallScopeCanceled(t, exec)
	})
}
