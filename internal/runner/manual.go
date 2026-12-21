package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"time"

	"relay/internal/app"
	eventmatch "relay/internal/event"
	invstate "relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/retry"
	"relay/internal/runtime"
)

// ManualHandlerResult is one successful matching handler's captured outcome
// from a manual invocation. Result carries the raw JSON result member and is
// meaningful only when Result.HasResult is true (the manual path always requests
// capture, so every successful handler carries one).
type ManualHandlerResult struct {
	Handler string
	Result  runtime.ExecutionResult
}

// ValidCapturedResult reports whether result is explicit, syntactically valid
// JSON. An explicit JSON null is valid; absent (empty) bytes are not, because a
// captured result must be encodable as the response's result member.
func ValidCapturedResult(result json.RawMessage) bool {
	return len(result) > 0 && json.Valid(result)
}

// InvokeApp executes every event rule of the named app whose pattern
// matches event, in declaration order, and returns the number of handlers
// invoked, each successful handler's captured result in the same order, and a
// concise error describing any failures. It is the synchronous
// manual-invocation primitive behind `relay app invoke`, driven by the worker
// over its query socket against the LIVE runner/runtime pool.
//
// Manual invocations request result capture: their handler results are the
// command's output, unlike broker-backed event/schedule executions which run
// uncaptured. A no-match invocation returns (0, nil, nil). A successful
// execution that lacks the requested captured result is a failure: the handler
// may already have run, so it is reported as such instead of as a success.
// Because a failure is reported through the error, the caller must ignore
// partial results on error.
//
// It deliberately reuses the event execution path: the current registry
// snapshot, the worker-global + per-app concurrency slots, the rule
// timeout (capped at the configured maximum exactly like Handle), per-invocation
// env/secret resolution, the image in-flight reference, the panic boundary, the
// normal runtime executor (Manager.Execute), and the handler success/failure
// execution metrics. It deliberately does NOT reuse the broker lifecycle: it
// never consults invstate.State, never claims or counts the event
// classification counters (events_received/matched/unmatched, and not
// app_events_matched_total), never schedules a retry, and never
// dead-letters. A manual invocation is an operator action, not a stream
// delivery, so no broker state is written.
//
// Failure semantics mirror Handle's aggregate behavior where it is sensible: a
// failure in one matching handler does NOT prevent the later matching handlers
// from running, and the returned error is the first failure after every matching
// handler has been attempted. Matching zero rules is not an error: it returns
// (0, nil) so the caller renders "no matching handlers".
//
// An app absent from the current registry returns ErrAppNotFound; a
// registered but unrunnable app (its image could not be built) returns
// ErrAppUnavailable. Both are wrapped with the app name so the socket
// can map them onto stable wire codes.
//
// Tracing: the worker-side root operation span is opened BEFORE registry and
// match validation, so an invalid app, an unavailable app, or a
// no-match invocation is still traced (with its error recorded) without changing
// any return semantics.
//
// InvokeApp is the collecting convenience form. InvokeAppStream is the
// production path: it emits each successful captured result as it completes so
// a caller can bound memory per result instead of retaining the whole set.
func (r *Runner) InvokeApp(
	ctx context.Context, name string, event map[string]any,
) (count int, results []ManualHandlerResult, err error) {
	count, err = r.InvokeAppStream(ctx, name, event, nil, func(result ManualHandlerResult) error {
		results = append(results, result)
		return nil
	})
	if err != nil {
		return count, nil, err
	}
	return count, results, nil
}

// InvokeAppStream executes every event rule of the named app whose pattern
// matches event, in declaration order, streaming each successful handler's
// captured result to onResult as it completes.
//
// onBegin, when non-nil, receives the number of matching rules before any
// handler runs. It lets a transport write its begin frame and correlate the
// stream without knowing future results. An onBegin error aborts before any
// handler executes.
//
// onResult is called once per successful handler in declaration order. It may
// be nil. An onResult error aborts immediately and is returned as-is: callers
// use it to stop work when the consumer (for example, a control-socket peer)
// can no longer receive results. Handler failures do NOT abort the invocation:
// every matching handler is still attempted, and the first failure is returned
// after the loop. A caller must therefore treat a non-nil error as a failed
// invocation and must not present already-streamed results as a success.
//
// A no-match invocation calls onBegin(0) and returns (0, nil). Manual
// invocations request result capture; a successful execution that lacks a
// valid captured result is a failure, so it is never streamed as a success.
//
// The return value is the number of handlers whose execution was attempted
// (not including pre-claim slot/warm-budget refusals). It is only a success
// count when err is nil.
func (r *Runner) InvokeAppStream(
	ctx context.Context, name string, event map[string]any,
	onBegin func(invoked int) error,
	onResult func(ManualHandlerResult) error,
) (count int, err error) {
	// A worker-side root operation span around the whole manual invocation, so
	// an operator `relay app invoke` is traced on the worker without the
	// CLI carrying any trace context. It is a NEW root regardless of the
	// caller's context; every matching rule's function.invoke runs as its child
	// (the root span's context is the base for each rule's invokeCtx). It is
	// opened before validation and finalized by the deferred finalizer on every
	// return path (success, validation error, or handler failure).
	opCtx, opSpan := startManualInvokeSpan(ctx, name)
	ctx = opCtx
	defer func() { finishOperationSpan(opSpan, err) }()

	pf, pin := r.reg.getByNamePinned(name)
	if pin != nil {
		defer pin.Release()
	}
	if pf == nil {
		return 0, fmt.Errorf("%w: %q", ErrAppNotFound, name)
	}
	if pf.Prepared() == nil {
		return 0, fmt.Errorf("%w: %q", ErrAppUnavailable, name)
	}

	// Matching is pure and in declaration order. An app with no matching
	// rule is a successful no-op.
	rules := eventmatch.MatchingEventRules(pf.fn.Template.Events, event)
	if len(rules) == 0 {
		if onBegin != nil {
			if err := onBegin(0); err != nil {
				return 0, err
			}
		}
		return 0, nil
	}

	// Marshal the supplied event once for every matching rule. A marshal
	// failure is a programming error in the caller's decoded value; report it
	// rather than executing a handler with a corrupt payload.
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return 0, fmt.Errorf("app %q: marshal event: %w", name, err)
	}
	eventID, eventName := eventFields(event)

	if onBegin != nil {
		if err := onBegin(len(rules)); err != nil {
			return 0, err
		}
	}

	var firstErr error
	for _, rule := range rules {
		// Workflow destinations are not executable yet. Fail closed: never
		// dispatch the workflow name as a handler, and report the unsupported
		// destination instead of silently treating it as a success.
		if rule.IsWorkflow() {
			if firstErr == nil {
				firstErr = fmt.Errorf(
					"app %q workflow %q: workflow execution is not available",
					name, rule.Workflow)
			}
			continue
		}
		// Cap the rule timeout at the configured maximum (defense in depth;
		// template validation enforces the cap at load), exactly like Handle.
		timeout := rule.Timeout
		if cap := time.Duration(r.maxHandlerTimeout.Load()); cap > 0 && timeout > cap {
			timeout = cap
		}

		// Reserve the worker-global and per-app concurrency slots, exactly
		// like the event path. A slot timeout is not an execution: record the
		// first such error and keep trying the later rules (which may themselves
		// be blocked, in which case they are reported the same way).
		releaseSlots, _ := r.reserveSlots(ctx, name, pf.fn.Template.Concurrency)
		if releaseSlots == nil {
			r.log.Warn("App invoke: concurrency slot wait timed out",
				"app", name,
				"handler", rule.Handler,
			)
			if firstErr == nil {
				firstErr = fmt.Errorf(
					"app %q handler %q: concurrency slot wait timed out", name, rule.Handler,
				)
			}
			continue
		}

		// Pre-admit the worker-global warm-container budget before claiming an
		// attempt. A manual invocation is an operator action, not a stream
		// delivery, so a saturated budget is reported as an error (no pending
		// semantics) and the later rules are still tried.
		warmCtx, warmOK := r.admitWarm(ctx)
		if !warmOK {
			releaseSlots()
			r.log.Warn("App invoke: warm-container budget saturated",
				"app", name,
				"handler", rule.Handler,
			)
			if firstErr == nil {
				firstErr = fmt.Errorf(
					"app %q handler %q: warm-container budget saturated", name, rule.Handler,
				)
			}
			continue
		}

		var captured runtime.ExecutionResult
		err := func() error {
			defer releaseSlots()
			defer runtime.WarmPermitFrom(warmCtx).Release()

			// The handler attempt is about to begin: this is the
			// last_execution_at attribution point, exactly as Handle's rule loop
			// and InvokeHandler stamp it. A slot timeout above never reaches here
			// (it is not an execution).
			r.metrics.SetAppTimestamp(name, metrics.AppTimestampExecution, time.Now().Unix())

			// Open the bounded wall scope before resolving secrets: a manual
			// invocation has no persisted claim, but it still must not let a
			// stalled provider run unbounded or consume the handler's timeout.
			invokeCtx, cancel := invocationExecutionContext(withAdmission(warmCtx), timeout)
			defer cancel()

			// A manual invocation is an operator action, never a broker
			// delivery: there is no source message identity to make the request
			// ID stable, so each matching handler execution gets a fresh ID. It
			// is still a well-defined state-free execution context: attempt 1,
			// with the rule's configured initial-plus-retries budget, and no
			// message ID.
			result := r.ExecuteAttempt(invokeCtx, AttemptRequest{
				App:     pf,
				Handler: rule.Handler,
				Payload: eventJSON,
				Lease:   pin,
				// Stamp the invocation's diagnostic metadata so the execution
				// container carries its owner and identity labels. The type is the
				// event one-shot type: a manual invocation runs an event rule
				// against an operator-supplied event, so it belongs to the same
				// execution population (and is swept by node identity if the
				// worker dies mid-call). MessageID is empty: there is no stream
				// message.
				RunMeta: runtime.RunMeta{
					Type:      runtime.ContainerTypeEvent,
					App:       name,
					Handler:   rule.Handler,
					EventID:   eventID,
					EventName: eventName,
					NodeID:    r.nodeID,
					Image:     toImage(pf),
				},
				HandlerContext: newHandlerContext(
					stateFreeRequestID(), name, rule.Handler, "", 1,
					retry.MaxAttempts(rule.Retries),
				),
				CaptureResult: true,
				trace:         invocationTrace{},
			})
			if result.Panicked {
				r.log.Error("App invoke: handler PANICKED",
					"app", name,
					"handler", rule.Handler,
					"panic_value", fmt.Sprintf("%v", result.PanicValue),
					"stack", string(debug.Stack()),
				)
			}
			if result.Outcome == AttemptBackpressured {
				// Backpressure, not a handler failure: a manual invocation is
				// synchronous, so report it without counting a handler failure.
				r.log.Warn("App invoke: warm-container budget saturated",
					"app", name,
					"handler", rule.Handler,
				)
				return fmt.Errorf(
					"app %q handler %q: warm-container budget saturated", name, rule.Handler,
				)
			}
			if result.Err != nil {
				r.recordHandlerFailure(name, rule.Handler, result.Duration)
				r.log.Warn("App invoke: handler execution failed",
					"app", name,
					"handler", rule.Handler,
					"duration", result.Duration,
					"reason", result.Err,
				)
				return fmt.Errorf("app %q handler %q: %w", name, rule.Handler, result.Err)
			}
			if !result.Result.HasResult {
				// Capture is requested for every manual handler, so a
				// successful execution without it cannot produce the command's
				// output. The handler may already have run: report a failure and
				// let the remaining matching handlers run like any other failure.
				r.recordHandlerFailure(name, rule.Handler, result.Duration)
				r.log.Warn("App invoke: handler returned no captured result",
					"app", name,
					"handler", rule.Handler,
					"duration", result.Duration,
				)
				return fmt.Errorf(
					"app %q handler %q: successful execution returned no captured "+
						"result; the handler may have executed",
					name, rule.Handler)
			}
			if !ValidCapturedResult(result.Result.Result) {
				// HasResult=true must carry explicit, valid JSON. Absent or
				// malformed bytes cannot be emitted as the result member, so
				// treat them as a failed execution rather than a success whose
				// output cannot be returned.
				r.recordHandlerFailure(name, rule.Handler, result.Duration)
				r.log.Warn("App invoke: handler returned an invalid captured result",
					"app", name,
					"handler", rule.Handler,
					"duration", result.Duration,
				)
				return fmt.Errorf(
					"app %q handler %q: successful execution returned an invalid "+
						"captured result; the handler may have executed",
					name, rule.Handler)
			}
			r.recordHandlerSuccess(name, rule.Handler, result.Duration)
			captured = result.Result
			r.log.Info("App invoke: handler executed",
				"app", name,
				"handler", rule.Handler,
				"duration", result.Duration,
			)
			return nil
		}()
		// Count every handler whose execution was attempted, including a failed
		// attempt: the count answers "how many handlers ran", and the caller
		// only prints it when there is no error anyway.
		count++
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if err == nil {
			if onResult != nil {
				if callbackErr := onResult(ManualHandlerResult{
					Handler: rule.Handler,
					Result:  captured,
				}); callbackErr != nil {
					return count, callbackErr
				}
			}
		}
	}

	if firstErr != nil {
		return count, firstErr
	}
	return count, nil
}

// ReplayDLQ re-executes the exact app/handler recorded by one DLQ entry
// against the CURRENT registry, for the `relay dlq replay` command. It is the
// DLQ counterpart of InvokeApp: an operator action against the LIVE runner,
// never a stream delivery.
//
// It validates the current configuration and then delegates to InvokeHandler:
//
//   - an app absent from the current registry returns ErrAppNotFound;
//   - a registered but unrunnable app (image build failed) returns
//     ErrAppUnavailable;
//   - a handler no longer present in the app's current template (its event
//     rules or schedules) returns ErrHandlerNotFound — the entry is retained and
//     the operator sees that the configuration changed.
//
// The delegation runs with a context carrying NO invstate.State (an
// explicit opt-out, so it holds even if the caller's context came from the stream
// delivery path), so InvokeHandler takes its state-free single-attempt path:
// exactly one synchronous execution of the named handler (never event matching,
// so no other rule can run), against the app's current runtime, env/secrets
// resolution, concurrency slots, and timeout resolution. It writes NO broker
// state — no invocation-state hash, no event classification counters, and no
// retry/DLQ counters (recordFailure is only reached on the state-carrying path).
// It DOES record the normal handler success/failure execution metrics, exactly as
// a manual invocation does, because those are execution outcomes rather than
// broker state.
//
// sourceMessageID is retained as handler-visible provenance only. The replay
// still has a fresh request ID and no broker invocation state.
//
// The handler timeout follows InvokeHandler's current resolution: the matching
// schedule entry's timeout when the handler has one, otherwise the CURRENT event
// rule's timeout for that exact handler, otherwise the app default — always
// capped by the configured maximum. Resolving the event rule is by exact handler
// string, never event matching, so the replay still runs exactly one handler.
// When the entry carries a named event rule's persisted InvocationKey, the exact
// rule is resolved by identity instead, so its current handler, timeout, and
// retry budget apply and a removed named rule is ErrHandlerNotFound even when
// another rule shares the recorded handler. Legacy entries (empty InvocationKey
// or the historical "<app>/<handler>" key) keep the schedule-first handler
// resolution above.
// event is the entry's original payload, replayed verbatim.
// sourceMessageID is optional origin metadata from the entry; it is exposed to
// the handler but does not participate in request identity or broker state.
//
// Tracing: a `dlq.replay` span wraps the whole replay as a NEW ROOT worker
// operation (independent of the caller's context), carrying a span link to the
// original failed invocation when lineage is supplied (the DLQ entry's optional
// compact trace reference, forwarded by the control path — never embedded in the
// event JSON). The replayed `function.invoke` runs as its child. An empty or
// malformed lineage simply omits the link; the replay still runs. The operation
// span is opened BEFORE registry/handler validation, so a removed app or
// handler is still traced (with its error recorded) without changing any return
// semantics.
func (r *Runner) ReplayDLQ(
	ctx context.Context, fnName, handler string, event []byte, lineage,
	sourceMessageID string,
) (err error) {
	return r.replayDLQ(ctx, fnName, handler, "", event, lineage, sourceMessageID)
}

// ReplayDLQWithInvocationKey is ReplayDLQ for a DLQ entry that carries a
// persisted per-message invocation key. A named event rule key resolves the
// exact rule identity (and therefore its current timeout and retry budget),
// while an empty or historical "<app>/<handler>" key preserves the legacy
// app/handler replay path used by schedules and pre-key entries.
func (r *Runner) ReplayDLQWithInvocationKey(
	ctx context.Context, fnName, handler, invocationKey string,
	event []byte, lineage, sourceMessageID string,
) (err error) {
	return r.replayDLQ(ctx, fnName, handler, invocationKey, event, lineage, sourceMessageID)
}

func (r *Runner) replayDLQ(
	ctx context.Context, fnName, handler, invocationKey string,
	event []byte, lineage, sourceMessageID string,
) (err error) {
	// The replay operation is a new root worker span; its child function.invoke
	// (started via InvokeHandler below) inherits this context. It is opened
	// before validation and records the terminal outcome through the deferred
	// finalizer on every return path.
	opCtx, opSpan := startReplaySpan(ctx, fnName, handler, lineage)
	defer func() { finishOperationSpan(opSpan, err) }()

	pf := r.reg.GetByName(fnName)
	if pf == nil {
		return fmt.Errorf("%w: %q", ErrAppNotFound, fnName)
	}
	if pf.Prepared() == nil {
		return fmt.Errorf("%w: %q", ErrAppUnavailable, fnName)
	}
	desc, found := resolveReplayDescriptor(pf.fn.Template, fnName, handler, invocationKey)
	if !found {
		if invocationKey == "" || invocationKey == fnName+"/"+handler {
			return fmt.Errorf("%w: app %q handler %q", ErrHandlerNotFound, fnName, handler)
		}
		return fmt.Errorf("%w: app %q handler %q invocation %q",
			ErrHandlerNotFound, fnName, handler, invocationKey)
	}
	// Strip any inherited invocation state and run the state-free path: no
	// TryStart/complete/retry/exhaustion, and no DLQ accounting. The opt-out
	// makes the guarantee explicit even when the caller's context came from the
	// stream delivery path.
	ctx = invstate.WithoutState(opCtx)
	return r.invokeHandler(ctx, "", fnName, "", handler, event, nil, sourceMessageID, &desc)
}

// resolveReplayDescriptor validates a DLQ replay target against the current
// template and returns the descriptor that governs it. Legacy entries (empty
// invocation key or the historical app/handler key) keep the existing
// handler-based validation and schedule-first resolution. A named event rule's
// full invocation key resolves that exact rule so rules sharing one handler keep
// their distinct timeout and retry budget and a removed named rule cannot replay
// through a sibling rule.
func resolveReplayDescriptor(
	tmpl *app.Template, fnName, handler, invocationKey string,
) (invstate.ScheduleDescriptor, bool) {
	if invocationKey == "" || invocationKey == fnName+"/"+handler {
		if !templateHasHandler(tmpl, handler) {
			return invstate.ScheduleDescriptor{}, false
		}
		return resolveScheduleDescriptor(tmpl, "", handler), true
	}
	if tmpl == nil {
		return invstate.ScheduleDescriptor{}, false
	}
	for _, rule := range tmpl.Events {
		if rule.IsWorkflow() || fnName+"/"+rule.InvocationIdentity() != invocationKey {
			continue
		}
		desc := invstate.ScheduleDescriptor{
			Handler: rule.Handler,
			Timeout: app.DefaultTimeout,
			Retries: retry.DefaultRetries,
		}
		if rule.Timeout > 0 {
			desc.Timeout = rule.Timeout
		}
		desc.Retries = rule.Retries
		return desc, true
	}
	return invstate.ScheduleDescriptor{}, false
}

// templateHasHandler reports whether handler is present in the template's
// current event rules or schedules. A DLQ entry attributes an exhausted
// invocation that came from one of those, so either counts as "still
// configured". A nil template has no handlers.
func templateHasHandler(tmpl *app.Template, handler string) bool {
	if tmpl == nil {
		return false
	}
	for _, rule := range tmpl.Events {
		if rule.Handler == handler {
			return true
		}
	}
	for _, sch := range tmpl.Schedules {
		if sch.Handler == handler {
			return true
		}
	}
	return false
}
