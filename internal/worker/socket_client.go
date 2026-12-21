package worker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"syscall"
	"time"
)

// This file is the CLI client side of the worker control socket: it dials the
// worker, performs one bounded request/response exchange per operation, and maps
// wire error codes back onto the shared sentinel errors.

const (
	// runtimeStateDialTimeout bounds the CLI's dial to the worker socket, so a
	// missing/unresponsive worker cannot stall `relay app inspect`.
	runtimeStateDialTimeout = 1 * time.Second

	// invokeOutcomeUnknown is attached to invocation failures that happen after
	// a request may have reached the worker. The client cannot prove whether a
	// handler started, so the operator must not assume a retry is safe.
	invokeOutcomeUnknown = "invocation outcome unknown; " +
		"handlers may already have run"
)

// QueryRuntimeState dials the live worker query socket at path and asks for
// app's live pool gauges. It is the CLI's whole client surface: callers
// treat ErrRuntimeStateUnavailable and ErrUnknownApp (detected with
// errors.Is) as "live fields unknown" and render the persisted counters.
//
// It is deliberately in internal/worker (which the CLI already imports for
// `relay start`) and returns only the wire value type, so there is no package
// cycle and the CLI never holds a worker or manager.
func QueryRuntimeState(path, name string) (RuntimeState, error) {
	dialer := net.Dialer{Timeout: runtimeStateDialTimeout}
	conn, err := dialer.Dial("unix", path)
	if err != nil {
		return RuntimeState{}, fmt.Errorf("%w: %v", ErrRuntimeStateUnavailable, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(runtimeStateRequestTimeout))

	if err := json.NewEncoder(conn).Encode(socketRequest{Command: cmdRuntimeState, App: name}); err != nil {
		return RuntimeState{}, fmt.Errorf("%w: %v", ErrRuntimeStateUnavailable, err)
	}
	var resp socketResponse
	if err := json.NewDecoder(io.LimitReader(conn, runtimeStateMaxResponse)).Decode(&resp); err != nil {
		return RuntimeState{}, fmt.Errorf("%w: %v", ErrRuntimeStateUnavailable, err)
	}
	if resp.Error != "" {
		if resp.Error == errCodeUnknownApp {
			return RuntimeState{}, fmt.Errorf("%w: %s", ErrUnknownApp, name)
		}
		return RuntimeState{}, fmt.Errorf("%w: %s", ErrRuntimeStateUnavailable, resp.Error)
	}
	if resp.RuntimeState == nil {
		return RuntimeState{}, fmt.Errorf("%w: empty response", ErrRuntimeStateUnavailable)
	}
	return *resp.RuntimeState, nil
}

// QueryServiceEndpoints dials the live worker query socket at path and asks for
// app's live locally published service endpoints. It is the CLI's
// `relay app inspect` client surface: the returned result carries the worker's
// effective bind/advertise addresses and Docker's current container/port facts.
// Any failure — no worker, a stale socket, a Docker query failure, or a worker
// without the capability — wraps ErrServiceEndpointsUnavailable so the caller
// renders the endpoints unavailable instead of substituting persisted state.
func QueryServiceEndpoints(path, name string) (ServiceEndpointsResult, error) {
	dialer := net.Dialer{Timeout: runtimeStateDialTimeout}
	conn, err := dialer.Dial("unix", path)
	if err != nil {
		return ServiceEndpointsResult{}, fmt.Errorf("%w: %v", ErrServiceEndpointsUnavailable, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(serviceEndpointsRequestTimeout))

	if err := json.NewEncoder(conn).Encode(socketRequest{Command: cmdServiceEndpoints, App: name}); err != nil {
		return ServiceEndpointsResult{}, fmt.Errorf("%w: %v", ErrServiceEndpointsUnavailable, err)
	}
	var resp socketResponse
	if err := json.NewDecoder(io.LimitReader(conn, serviceEndpointsMaxResponse)).Decode(&resp); err != nil {
		return ServiceEndpointsResult{}, fmt.Errorf("%w: %v", ErrServiceEndpointsUnavailable, err)
	}
	if resp.Error != "" {
		return ServiceEndpointsResult{}, fmt.Errorf(
			"%w: %s", ErrServiceEndpointsUnavailable, messageOr(resp.Message, resp.Error))
	}
	if resp.ServiceEndpointsResult == nil {
		return ServiceEndpointsResult{}, fmt.Errorf("%w: empty response", ErrServiceEndpointsUnavailable)
	}
	return *resp.ServiceEndpointsResult, nil
}

// ResetRuntimeStatsForNode asks the live worker at path to reset the selected
// node's accumulated Relay statistics through the socket's semantic "reset
// stats" command, so the worker's in-memory snapshot source and persisted stats
// both continue from zero without losing the flush race. expectedNodeID is the
// CLI-selected NODE_ID; the worker verifies it before resetting, so config drift
// cannot clear a different node's counters.
//
// Only a POSITIVELY absent worker permits the CLI's direct state-DB fallback:
// a refused dial (no socket / nothing listening) reports ErrRuntimeStatsNoWorker.
// Every ambiguous outcome — a dial timeout, a write failure, a missing or
// malformed response — reports ErrRuntimeStatsUnavailable, because a live
// worker may have reset or may do so after the CLI gives up, and the live
// worker must stay the authority; the CLI does not fall back on this error. A
// worker that answered but failed or rejected the reset (including a node
// mismatch) reports ErrRuntimeStatsFailed so the CLI surfaces it. The worker's
// Prometheus counters are deliberately left monotonic.
func ResetRuntimeStatsForNode(path, expectedNodeID string) error {
	return resetRuntimeStats(path, cmdResetStats, expectedNodeID)
}

// ResetAllRuntimeStats asks the live worker at path to reset EVERY node's
// accumulated Relay statistics through the socket's global reset command. Other
// workers detect the advanced shared epoch and rebase their in-memory baselines
// on their next flush. It has the same error classification as
// ResetRuntimeStatsForNode: only a positively absent worker permits the CLI's
// direct state-DB fallback, and every ambiguous or worker-reported failure is
// surfaced. The global command needs no expected node identity.
func ResetAllRuntimeStats(path string) error {
	return resetRuntimeStats(path, cmdResetAllStats, "")
}

func resetRuntimeStats(path, command, expectedNodeID string) error {
	dialer := net.Dialer{Timeout: runtimeStateDialTimeout}
	conn, err := dialer.Dial("unix", path)
	if err != nil {
		if socketPositivelyAbsent(err) {
			return fmt.Errorf("%w: %v", ErrRuntimeStatsNoWorker, err)
		}
		return fmt.Errorf("%w: %v", ErrRuntimeStatsUnavailable, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(runtimeStateRequestTimeout))

	if err := json.NewEncoder(conn).Encode(socketRequest{
		Command: command,
		NodeID:  expectedNodeID,
	}); err != nil {
		return fmt.Errorf("%w: %v", ErrRuntimeStatsUnavailable, err)
	}
	var resp socketResponse
	if err := json.NewDecoder(io.LimitReader(conn, runtimeStateMaxResponse)).Decode(&resp); err != nil {
		return fmt.Errorf("%w: %v", ErrRuntimeStatsUnavailable, err)
	}
	if resp.Error != "" {
		if resp.Error == errCodeStatsUnavailable {
			return fmt.Errorf("%w: %s", ErrRuntimeStatsUnavailable, resp.Error)
		}
		return fmt.Errorf("%w: %s", ErrRuntimeStatsFailed, messageOr(resp.Message, resp.Error))
	}
	if !resp.ResetStats {
		return fmt.Errorf("%w: empty response", ErrRuntimeStatsFailed)
	}
	return nil
}

// socketPositivelyAbsent reports whether a dial failed because there is
// definitively no worker listening, as opposed to an ambiguous failure.
// The unambiguous cases are:
//
//   - the socket file does not exist (a stopped worker removed it on shutdown),
//     reported as fs.ErrNotExist; or
//   - nothing is listening on an existing socket, reported as
//     syscall.ECONNREFUSED (a stale file left by a SIGKILLed worker).
//
// A timeout or any other error is NOT positively absent: a live worker may be
// slow to accept, so the caller must treat the outcome as unknown.
func socketPositivelyAbsent(dialErr error) bool {
	return errors.Is(dialErr, fs.ErrNotExist) || errors.Is(dialErr, syscall.ECONNREFUSED)
}

// InvokeApp asks the live worker at path to run the named app's
// matching event handlers synchronously against the live runtime pool, and
// returns the number of handlers executed together with each successful
// handler's captured result in declaration order. event must be a JSON object
// (the matcher is defined over a map); the CLI validates it before dialing and
// the worker validates it again on the wire. ctx bounds the CLI side (a
// cancelled ctx, e.g. Ctrl-C, closes the connection so the command aborts
// promptly rather than waiting out the invocation deadline).
//
// It is the collected convenience view for callers that do not need to consume
// results incrementally. InvokeAppStream is the streaming form the CLI uses to
// keep memory bounded regardless of how many individually valid results a
// manual invocation returns.
//
// There is no offline fallback (a manual invocation must run through the live
// runner/runtime pool, which only the worker owns). A failed dial or an
// explicit no-invoker answer reports both ErrInvokeUnavailable and
// ErrInvokeNotStarted because no request was sent or dispatched. A request
// write failure, response read failure, cancellation, or malformed/truncated
// success stream reports only ErrInvokeUnavailable and marks the outcome
// unknown, because a handler may already have run. The worker's unknown-app /
// app-unavailable / handler-failure answers report ErrInvokeFailed with the
// worker's message, so the CLI surfaces the real cause (including a failed
// handler's reason) rather than masking it.
func InvokeApp(
	ctx context.Context, path, name string, event json.RawMessage,
) (InvokeResult, error) {
	var result InvokeResult
	invoked, err := InvokeAppStream(ctx, path, name, event, nil,
		func(handlerResult InvokeHandlerResult) error {
			result.Results = append(result.Results, handlerResult)
			return nil
		})
	if err != nil {
		return InvokeResult{}, err
	}
	result.Invoked = invoked
	return result, nil
}

// InvokeAppStream asks the live worker at path to run the named app's
// matching handlers and streams each captured result to onResult in declaration
// order. onBegin, when non-nil, receives the total handler count before the
// first result so a caller can choose its output shape without buffering the
// set. Both callbacks run on the calling goroutine; a callback error aborts the
// exchange and is returned as-is (a local failure, not a worker classification).
//
// The worker answers with a begin frame, exactly Invoked result frames, and an
// end frame, or with one error frame before any result. Each result frame is
// bounded, so the aggregate response has no size ceiling. A malformed,
// out-of-order, or truncated stream is an ambiguous transport failure: handlers
// may have run, so it reports ErrInvokeUnavailable with unknown-outcome guidance.
func InvokeAppStream(
	ctx context.Context, path, name string, event json.RawMessage,
	onBegin func(invoked int) error,
	onResult func(InvokeHandlerResult) error,
) (int, error) {
	dialer := net.Dialer{Timeout: runtimeStateDialTimeout}
	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		// A failed dial means no connection exists, so no request byte was sent
		// and no handler can have started.
		return 0, fmt.Errorf(
			"%w: %w: %v", ErrInvokeUnavailable, ErrInvokeNotStarted, err)
	}
	defer conn.Close()
	// A manual invocation can spend its bounded pre-claim admission waits and
	// then legitimately run a handler up to the rule timeout (capped at
	// app.MaxTimeout), which can exceed the short query deadline. The CLI must
	// not cut off a live handler mid-flight, so the client deadline mirrors the
	// worker-side invocation bound plus the short exchange margin; the worker
	// enforces its own independent bound regardless.
	_ = conn.SetDeadline(time.Now().Add(invokeTimeout + runtimeStateRequestTimeout))
	// A cancelled ctx (Ctrl-C) closes the connection, unblocking the response
	// read so the command exits promptly instead of waiting out the deadline.
	// The stop clears the hook when the call finishes normally, so no callback
	// outlives this call.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	if err := json.NewEncoder(conn).Encode(socketRequest{
		Command: cmdInvokeApp,
		App:     name,
		Event:   event,
	}); err != nil {
		return 0, fmt.Errorf(
			"%w: %s: %v", ErrInvokeUnavailable, invokeOutcomeUnknown, err)
	}

	reader := bufio.NewReader(conn)
	first, err := readInvokeStreamFrame(reader)
	if err != nil {
		return 0, invokeStreamReadError(ctx, err)
	}
	switch first.Type {
	case invokeFrameError:
		return 0, classifyInvokeErrorFrame(first, false)
	case invokeFrameBegin:
	default:
		return 0, fmt.Errorf(
			"%w: %s: unexpected first invoke frame type %q",
			ErrInvokeUnavailable, invokeOutcomeUnknown, first.Type)
	}
	if first.Invoked < 0 {
		return 0, fmt.Errorf(
			"%w: %s: begin frame reported %d handlers",
			ErrInvokeUnavailable, invokeOutcomeUnknown, first.Invoked)
	}
	if onBegin != nil {
		if err := onBegin(first.Invoked); err != nil {
			return 0, fmt.Errorf("stream invocation begin: %w", err)
		}
	}
	for i := 0; i < first.Invoked; i++ {
		frame, err := readInvokeStreamFrame(reader)
		if err != nil {
			return 0, invokeStreamReadError(ctx, err)
		}
		switch frame.Type {
		case invokeFrameError:
			// The worker may report a handler failure after streaming earlier
			// results. The stream is not a completed success; surface the
			// worker's classification and let the caller discard/fail output.
			return 0, classifyInvokeErrorFrame(frame, true)
		case invokeFrameResult:
		default:
			return 0, fmt.Errorf(
				"%w: %s: result frame %d has type %q",
				ErrInvokeUnavailable, invokeOutcomeUnknown, i, frame.Type)
		}
		if frame.Index != i {
			return 0, fmt.Errorf(
				"%w: %s: result frame %d has index %d",
				ErrInvokeUnavailable, invokeOutcomeUnknown, i, frame.Index)
		}
		if frame.Handler == "" || frame.Result == nil || !json.Valid(frame.Result) {
			return 0, fmt.Errorf(
				"%w: %s: result frame %d is missing its handler or valid raw JSON",
				ErrInvokeUnavailable, invokeOutcomeUnknown, i)
		}
		if onResult == nil {
			continue
		}
		if err := onResult(InvokeHandlerResult{
			Handler: frame.Handler,
			Result:  frame.Result,
		}); err != nil {
			return 0, fmt.Errorf("stream invocation result: %w", err)
		}
	}
	end, err := readInvokeStreamFrame(reader)
	if err != nil {
		return 0, invokeStreamReadError(ctx, err)
	}
	switch end.Type {
	case invokeFrameEnd:
		return first.Invoked, nil
	case invokeFrameError:
		return 0, classifyInvokeErrorFrame(end, true)
	default:
		return 0, fmt.Errorf(
			"%w: %s: expected end frame, got %q",
			ErrInvokeUnavailable, invokeOutcomeUnknown, end.Type)
	}
}

// classifyInvokeErrorFrame maps the worker's explicit error frame onto the
// shared sentinel errors. Only an explicit no-invoker answer BEFORE any begin
// frame proves no handler started; every other worker-reported failure may have
// executed handlers, even when the code is invoke_unavailable.
func classifyInvokeErrorFrame(frame invokeWireFrame, began bool) error {
	if frame.Error == errCodeInvokeUnavailable && !began {
		return fmt.Errorf(
			"%w: %w: %s", ErrInvokeUnavailable, ErrInvokeNotStarted,
			messageOr(frame.Message, frame.Error),
		)
	}
	return fmt.Errorf(
		"%w: %s", ErrInvokeFailed, messageOr(frame.Message, frame.Error))
}

// invokeStreamReadError classifies a read/decode failure after the request may
// have reached the worker. Handlers may already have run, so it is always an
// unknown-outcome unavailable error, never a definitive no-start or a
// worker-reported failure.
func invokeStreamReadError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf(
			"%w: %s: %v", ErrInvokeUnavailable, invokeOutcomeUnknown, ctx.Err())
	}
	return fmt.Errorf(
		"%w: %s: %v", ErrInvokeUnavailable, invokeOutcomeUnknown, err)
}

// readInvokeStreamFrame reads exactly one bounded newline-JSON invoke frame. The
// per-frame limit matches the worker's per-result frame ceiling, so one
// individually valid result always fits while an oversized or unterminated
// frame cannot grow memory without bound.
func readInvokeStreamFrame(reader *bufio.Reader) (invokeWireFrame, error) {
	line, err := readLimitedLine(reader, invokeMaxResultFrame)
	if err != nil {
		return invokeWireFrame{}, err
	}
	var frame invokeWireFrame
	if err := json.Unmarshal(line, &frame); err != nil {
		return invokeWireFrame{}, err
	}
	return frame, nil
}

// readLimitedLine reads one newline-terminated frame without exceeding limit
// bytes, including the newline. It copies fragments out of bufio's internal
// buffer so a large-but-valid result frame is assembled once, at most limit
// bytes.
func readLimitedLine(reader *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(line)+len(fragment) > limit {
			return nil, fmt.Errorf(
				"control-socket frame exceeds the %d-byte limit", limit)
		}
		line = append(line, fragment...)
		switch {
		case err == nil:
			return line, nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		default:
			return nil, err
		}
	}
}

// ReplayDLQ asks the live worker at path to re-execute the exact app and
// handler recorded by a DLQ entry, with event as the replayed payload. It is the
// CLI's running-worker path for `relay dlq replay`; there is no offline fallback
// (a replay must run through the live runner/runtime pool, which only the worker
// owns). event must be the entry's payload bytes, replayed verbatim. trace is the
// entry's optional compact lineage, carried as control-path metadata (a sibling
// of event) so the worker's replay operation can link back to the original failed
// invocation; it is never part of the event payload. sourceMessageID is optional
// provenance from the DLQ entry and is exposed only as handler context metadata.
// An optional invocationKey (at most one) addresses the exact named rule that
// exhausted when several named rules share one handler.
//
// ctx bounds the CLI side (a cancelled ctx, e.g. Ctrl-C, closes the connection
// so the command aborts promptly). A missing/unresponsive worker, or a worker
// whose runner is not wired yet, reports ErrInvokeUnavailable; a failed dial or
// an explicit no-invoker answer also wraps ErrInvokeNotStarted. A request write
// failure, response read failure, or cancellation reports only
// ErrInvokeUnavailable because the handler may already have started. The
// worker's unknown-app / app-unavailable / handler-not-found / handler-failure
// answers report ErrInvokeFailed with the worker's message, so the CLI surfaces
// the real cause (including a failed handler's reason) rather than masking it.
func ReplayDLQ(
	ctx context.Context, path, name, handler string, event []byte,
	trace, sourceMessageID string, invocationKey ...string,
) error {
	key := firstInvocationKey(invocationKey)
	dialer := net.Dialer{Timeout: runtimeStateDialTimeout}
	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		// A failed dial means no connection exists, so no request byte was sent
		// and no handler can have started.
		return fmt.Errorf("%w: %w: %v", ErrInvokeUnavailable, ErrInvokeNotStarted, err)
	}
	defer conn.Close()
	return replayDLQConn(ctx, conn, name, handler, event, trace, sourceMessageID, key)
}

func firstInvocationKey(keys []string) string {
	for _, key := range keys {
		if key != "" {
			return key
		}
	}
	return ""
}

// replayDLQConn performs one replay exchange over an established connection. It
// is split from ReplayDLQ so the post-dial error classification is testable.
//
// Only a parsed worker response can prove that no handler started. Every I/O
// failure on this path is ambiguous: a write may have delivered a complete
// request before failing, and a read failure or cancellation may happen after
// execution began. Those errors therefore keep the plain ErrInvokeUnavailable
// classification so a caller holding a replay lease retains it until expiry.
func replayDLQConn(
	ctx context.Context, conn net.Conn, name, handler string, event []byte,
	trace, sourceMessageID string, invocationKey ...string,
) error {
	key := firstInvocationKey(invocationKey)
	// A replay can spend its bounded pre-claim admission waits and then run a
	// handler up to the rule timeout, which can exceed the short query deadline,
	// so the client deadline mirrors the worker-side invocation bound plus the
	// short exchange margin. The worker enforces its own bound regardless.
	_ = conn.SetDeadline(time.Now().Add(invokeTimeout + runtimeStateRequestTimeout))
	// A cancelled ctx (Ctrl-C) closes the connection, unblocking the response
	// read so the command exits promptly instead of waiting out the deadline.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	if err := json.NewEncoder(conn).Encode(socketRequest{
		Command:         cmdReplayDLQ,
		App:             name,
		Handler:         handler,
		InvocationKey:   key,
		Event:           event,
		Trace:           trace,
		SourceMessageID: sourceMessageID,
	}); err != nil {
		return fmt.Errorf("%w: %v", ErrInvokeUnavailable, err)
	}
	var resp socketResponse
	if err := json.NewDecoder(io.LimitReader(conn, runtimeStateMaxResponse)).Decode(&resp); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("%w: %v", ErrInvokeUnavailable, ctx.Err())
		}
		return fmt.Errorf("%w: %v", ErrInvokeUnavailable, err)
	}
	if resp.Error != "" {
		if resp.Error == errCodeInvokeUnavailable {
			// The server sends this only when it has no replayer, before any
			// handler dispatch.
			return fmt.Errorf(
				"%w: %w: %s", ErrInvokeUnavailable, ErrInvokeNotStarted,
				messageOr(resp.Message, resp.Error),
			)
		}
		return fmt.Errorf("%w: %s", ErrInvokeFailed, messageOr(resp.Message, resp.Error))
	}
	if !resp.Replayed {
		return fmt.Errorf("%w: empty response", ErrInvokeUnavailable)
	}
	return nil
}

// CheckReady dials the live worker at path and asks whether it is ready to
// consume. It is the CLI's `relay health` client surface. It returns
// (true, "", nil) for a ready worker; for a worker that answered not-ready
// (still starting, shutting down, or its live dependencies are currently
// failing) it returns (false, reason, err) with err wrapping ErrNotReady; and
// for a socket that cannot be reached or an exchange that fails it returns
// (false, "", err) with err wrapping ErrReadyUnavailable. The two error classes
// are distinct so a caller can tell "no worker answered" from "worker answered
// not-ready".
//
// ctx bounds the CLI side (a cancelled ctx, e.g. Ctrl-C, closes the connection
// so the command aborts promptly). The worker's own readiness probe is bounded
// independently, so a hung dependency can never hold the query open.
func CheckReady(ctx context.Context, path string) (bool, string, error) {
	dialer := net.Dialer{Timeout: runtimeStateDialTimeout}
	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		return false, "", fmt.Errorf("%w: %v", ErrReadyUnavailable, err)
	}
	defer conn.Close()
	// The worker's readiness probe is bounded by its own timeout; the client
	// deadline adds a short exchange margin so a wedged peer still cannot hold
	// the command open indefinitely.
	_ = conn.SetDeadline(time.Now().Add(readinessQueryTimeout()))
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	if err := json.NewEncoder(conn).Encode(socketRequest{Command: cmdReady}); err != nil {
		return false, "", fmt.Errorf("%w: %v", ErrReadyUnavailable, err)
	}
	var resp socketResponse
	if err := json.NewDecoder(io.LimitReader(conn, runtimeStateMaxResponse)).Decode(&resp); err != nil {
		if ctx.Err() != nil {
			return false, "", fmt.Errorf("%w: %v", ErrReadyUnavailable, ctx.Err())
		}
		return false, "", fmt.Errorf("%w: %v", ErrReadyUnavailable, err)
	}
	if resp.ReadyResult == nil {
		return false, "", fmt.Errorf("%w: empty response", ErrReadyUnavailable)
	}
	if !resp.ReadyResult.Ready {
		return false, resp.ReadyResult.Reason, fmt.Errorf("%w: %s", ErrNotReady, messageOr(resp.ReadyResult.Reason, "not ready"))
	}
	return true, "", nil
}

// readinessQueryTimeout is the client-side bound for one readiness exchange: the
// worker's own probe bound plus the short request margin, so the client always
// outlasts a slow-but-bounded worker probe rather than cutting it off.
func readinessQueryTimeout() time.Duration {
	return readinessProbeTimeout + runtimeStateRequestTimeout
}

// messageOr returns msg when it is non-empty, else fallback. It keeps the wire
// error code as the last-resort message when a worker (an older build, or a
// defensive path) sends no human-readable detail.
func messageOr(msg, fallback string) string {
	if msg != "" {
		return msg
	}
	return fallback
}
