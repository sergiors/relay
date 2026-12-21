package worker

import (
	"encoding/json"
	"errors"
	"time"

	"relay/internal/app"
	"relay/internal/processlock"
	"relay/internal/runner"
	"relay/internal/runtime"
)

// This file declares the worker control-socket wire protocol shared by the
// serving worker and the CLI client: the socket path, exchange timeouts, wire
// commands and error codes, request/response frames, result types, and the
// sentinel errors both sides classify on.

// SocketPath is the fixed live query socket `relay app inspect` dials for
// live runtime-pool gauges, `relay stats reset` dials to reset a running
// worker's statistics, `relay app invoke` dials to run an app's
// matching handlers synchronously against the live runtime, `relay dlq
// replay` dials to re-execute one dead-lettered handler, and `relay health`
// dials for worker health (readiness plus live dependency health). It lives
// beside the
// process lock in the ephemeral runtime directory
// (internal/processlock.DefaultDir), NOT under the persisted /var/lib/relay
// state volume: a socket is process state that can neither outlive the worker
// nor be meaningfully persisted.
const SocketPath = processlock.DefaultDir + "/relay.sock"

const (
	// runtimeStateRequestTimeout bounds one query end to end: it is set as the
	// connection deadline on BOTH sides (the CLI read and the worker read/write),
	// so a wedged peer can never hold a handler open indefinitely.
	runtimeStateRequestTimeout = 2 * time.Second
	// runtimeStateMaxRequest / runtimeStateMaxResponse bound the bytes a single
	// local query may carry, so a misbehaving peer cannot make either side
	// allocate unboundedly.
	runtimeStateMaxRequest  = 64 << 10
	runtimeStateMaxResponse = 64 << 10
	// invokeMaxResultFrame bounds ONE streamed manual-invocation result frame.
	// A manual invocation answers with a begin frame, one result frame per
	// matching handler, and an end frame, so the aggregate response may span any
	// number of results without an aggregate ceiling. The runtime already caps
	// each captured result below its 1 MiB result frame; the extra headroom
	// covers this frame's smaller envelope and the handler name.
	invokeMaxResultFrame = runtime.MaxExecutionResponseBytes + (64 << 10)
	// serviceEndpointsRequestTimeout bounds the live service-endpoint query.
	// It is longer than runtimeStateRequestTimeout because the worker inspects
	// every replica container (one Docker call each) rather than answering from
	// memory; the connection deadline still prevents an unbounded handler.
	serviceEndpointsRequestTimeout = 5 * time.Second
	// serviceEndpointsMaxResponse bounds the service-endpoint response, which
	// can carry one row per replica of every published service.
	serviceEndpointsMaxResponse = 256 << 10
)

// invokeTimeout bounds one manual invocation end to end on the WORKER side:
// it is the context deadline the runner's executor runs under, so a wedged
// container cannot hold the socket handler (and the CLI's dial) open
// indefinitely. It covers the bounded pre-claim admission waits (the two
// concurrency-slot waits plus warm admission) AND the largest invocation wall
// horizon (the handler timeout at app.MaxTimeout plus Relay's infrastructure
// preparation and teardown margin), so the socket itself never cuts a legitimate
// long-running handler short; the per-rule timeout still bounds the actual
// execution. This is the manual invocation deadline only, not a shutdown or idle
// bound.
var invokeTimeout = app.MaxTimeout + runtime.InvocationProtectionMargin() + runner.MaxManualAdmissionWait

// Wire error codes. They are stable strings (not prose) so the CLI can
// distinguish "the worker has no pool for this app" from any other
// failure without parsing a message.
const (
	errCodeMalformedRequest = "malformed_request"
	errCodeUnknownApp       = "unknown_app"
	errCodeStatsUnavailable = "stats_unavailable"
	errCodeStatsFailed      = "stats_reset_failed"
	// Manual-invocation wire codes. errCodeInvokeUnavailable reports that no
	// runner is wired (the worker is not serving invocations);
	// errCodeAppUnavailable reports a registered app whose image could
	// not be built; errCodeInvokeFailed reports that every matching handler was
	// attempted but at least one failed (or the invocation could not start).
	errCodeInvokeUnavailable = "invoke_unavailable"
	errCodeAppUnavailable    = "app_unavailable"
	errCodeInvokeFailed      = "invoke_failed"
	// DLQ-replay wire codes. errCodeHandlerNotFound reports that the app is
	// currently configured but the exact handler recorded in the DLQ entry is no
	// longer in its template (an intentional configuration change);
	// errCodeReplayFailed reports that the single replay attempt executed and
	// failed. The CLI keeps the DLQ entry in both cases.
	errCodeHandlerNotFound = "handler_not_found"
	errCodeReplayFailed    = "replay_failed"
	// errCodeServiceEndpointsUnavailable reports that the worker has no live
	// Docker service-endpoint source (a manager without the capability), so
	// `relay app inspect` renders the endpoints as unavailable instead of
	// guessing from persisted state.
	errCodeServiceEndpointsUnavailable = "service_endpoints_unavailable"
)

// Wire commands. Every request frame MUST name its command explicitly:
// cmdRuntimeState requests app's live pool gauges, cmdResetStats asks the
// worker to reset its own node's Relay statistics, cmdResetAllStats asks it to
// reset every node's through the shared epoch (the command names are
// operator-facing semantics, not DB operations — the socket never exposes
// storage details), and cmdInvokeApp asks the worker to run app's matching event
// handlers synchronously against the live runner. An absent or unknown command
// is malformed.
const (
	cmdRuntimeState  = "runtime_state"
	cmdResetStats    = "reset_stats"
	cmdResetAllStats = "reset_all_stats"
	cmdInvokeApp     = "invoke_app"
	cmdReplayDLQ     = "replay_dlq"
	cmdReady         = "ready"
	// cmdServiceEndpoints requests app's live locally published service
	// endpoints from this worker's Docker daemon. It carries no storage or
	// routing details: the worker reports its own container facts and the
	// configured bind/advertise addresses.
	cmdServiceEndpoints = "service_endpoints"
)

// ErrRuntimeStateUnavailable reports that the live worker query socket could not
// be reached or did not answer — no worker is running, the socket is stale, or
// the exchange failed. The CLI treats it as "render the live fields unknown".
var ErrRuntimeStateUnavailable = errors.New("runtime state unavailable")

// ErrUnknownApp reports that the worker answered but has no live pool for
// the requested app (it was never warmed, or was already removed).
var ErrUnknownApp = errors.New("unknown app")

// ErrRuntimeStatsNoWorker reports that the worker socket positively does not
// exist or is refusing connections, so no worker can have received the reset
// request. It is the ONLY reset outcome that permits the CLI's direct state-DB
// fallback: the absence is unambiguous (connection refused / no such file), so
// there is no live worker whose authority could be violated. A transient dial
// timeout is deliberately NOT this error (see ErrRuntimeStatsUnavailable).
var ErrRuntimeStatsNoWorker = errors.New("runtime stats: no running worker")

// ErrRuntimeStatsUnavailable reports that the worker socket exchange could not
// be completed and it is UNKNOWN whether a live worker received (or is still
// processing) the reset — a dial timeout, a request write failure, or a
// missing/malformed response. Because a live worker may have reset or may reset
// after the CLI gives up, the CLI must NOT fall back to a direct state-DB reset
// on this error; it surfaces it instead, preserving the live worker as the
// authority. It is also reported when a live worker answers that it has no
// stats source (stats_unavailable): the worker is authoritative and explicitly
// cannot reset, so a silent direct write would mask that.
var ErrRuntimeStatsUnavailable = errors.New("runtime stats unavailable")

// ErrRuntimeStatsFailed reports that a worker DID answer the reset command but
// could not complete it (e.g. its state handle is unavailable). The CLI surfaces
// it rather than silently falling back, so a failed worker reset is not masked.
var ErrRuntimeStatsFailed = errors.New("runtime stats reset failed")

// ErrInvokeUnavailable reports that the live worker query socket could not
// be reached — no worker is running, the socket is stale, or the exchange
// failed — or that the worker has no runner wired to serve manual
// invocations. The CLI surfaces it as an error (a manual invocation has no
// offline fallback: it must run through the live runtime pool). When the
// failure happens after a request may have reached the worker, the error
// also states that the invocation outcome is unknown because handlers may
// already have run.
var ErrInvokeUnavailable = errors.New("app invocation unavailable")

// ErrInvokeNotStarted reports that a control-socket invocation or DLQ replay
// definitively did not begin executing a handler: the dial failed (no
// connection exists, so no request was sent), or the worker explicitly
// answered that it has no invoker. It wraps ErrInvokeUnavailable, so existing
// callers keep their classification. A DLQ replay uses it to release its
// admission claim because no handler can have run.
//
// A request write/encode failure is deliberately NOT classified here. A
// net.Conn write can return an error after delivering some or even all
// request bytes, so the worker may have received a complete frame and started
// the handler; that outcome is ambiguous. The same applies to a response
// read/decode failure, client cancellation, or an empty success response, so
// all of those report only ErrInvokeUnavailable (and say the outcome is
// unknown) and the replay claim must be retained.
var ErrInvokeNotStarted = errors.New("app invocation did not start")

// ErrInvokeFailed reports that the worker attempted the manual invocation but at
// least one matching handler failed, or the invocation could not start (an
// unknown/unavailable app, or a concurrency slot timeout). The worker's
// error text is preserved (the CLI prints it) and no handler count is reported.
var ErrInvokeFailed = errors.New("app invocation failed")

// ErrNotReady reports that the worker answered the readiness query and is not
// ready to consume: it is still starting, is shutting down, or its live
// dependencies (Redis consumer, Docker daemon, or a configured NETWORKS network)
// are currently failing. `relay health` maps it to a non-zero exit. It is
// deliberately distinct from ErrRuntimeStateUnavailable: the worker IS running
// and answered; it is simply not ready.
var ErrNotReady = errors.New("worker not ready")

// ErrReadyUnavailable reports that the readiness query could not be completed
// because the worker socket could not be reached — no worker is running, the
// socket is stale, or the exchange failed. `relay health` treats it as not
// healthy (a running worker is required), but classifies it separately so an
// operator can tell "no worker" from "worker answered not-ready".
var ErrReadyUnavailable = errors.New("readiness unavailable")

// ErrServiceEndpointsUnavailable reports that the live service-endpoint query
// could not be answered: the worker socket is unreachable, the exchange failed,
// or the worker has no Docker service-endpoint source. `relay app inspect`
// renders the endpoints as unavailable rather than substituting persisted or
// guessed values.
var ErrServiceEndpointsUnavailable = errors.New("service endpoints unavailable")

// RuntimeState is the live, worker-local runtime-pool gauge view returned by the
// query socket. Every field is a valid zero for an app with an existing but
// empty pool, so callers must key "known" on the query succeeding, never on the
// values.
type RuntimeState struct {
	Capacity   int `json:"capacity"`
	Containers int `json:"containers"`
	Busy       int `json:"busy"`
	Idle       int `json:"idle"`
	Starting   int `json:"starting"`
}

// InvokeResult is the collected synchronous manual-invocation result returned by
// the query client: the number of matching handlers the runner executed and the
// captured result of each successful handler in declaration order. The wire
// protocol streams these as separate frames; this is the convenience view for
// callers that do not need to consume results incrementally. It is only
// meaningful on success; a failed invocation is reported through Error instead.
// A successful answer carries exactly one captured result per invoked handler.
type InvokeResult struct {
	Invoked int                   `json:"invoked"`
	Results []InvokeHandlerResult `json:"results,omitempty"`
}

// InvokeHandlerResult is one successful matching handler's captured result. A
// manual invocation always requests capture, so Result is present (and may be
// the JSON null value) for every entry. Handler is the exact template handler
// string, preserving the runner's declaration order.
type InvokeHandlerResult struct {
	Handler string          `json:"handler"`
	Result  json.RawMessage `json:"result"`
}

// Manual-invocation stream frame types. A successful invoke_app answer is a
// begin frame, exactly `invoked` result frames in declaration order, and an end
// frame. A failed answer is a terminal error frame; it may follow a begin and
// some result frames when a later matching handler fails or the stream is
// invalidated, so a client must treat any error frame as a failed invocation and
// must never treat the preceding prefix as a completed response. The begin/end
// pair correlates the stream with the one request on this connection; each
// result frame carries its declaration index, handler identity, and raw result.
const (
	invokeFrameBegin  = "begin"
	invokeFrameResult = "result"
	invokeFrameEnd    = "end"
	invokeFrameError  = "error"
)

// invokeWireFrame is one newline-JSON frame of the manual-invocation stream. It
// is deliberately separate from socketResponse: the invoke response is
// multi-frame, and keeping its shape explicit avoids overloading the
// single-object query response. Type selects the frame; Invoked is set on a
// begin frame, Handler/Result on a result frame, and Error/Message on an error
// frame. Result is present (and may be JSON null) on every result frame.
type invokeWireFrame struct {
	Type    string          `json:"type"`
	Invoked int             `json:"invoked,omitempty"`
	Index   int             `json:"index"`
	Handler string          `json:"handler,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   string          `json:"error,omitempty"`
	Message string          `json:"message,omitempty"`
}

// ReadyResult is the readiness answer returned by the query socket. Ready is
// always present for a readiness response (no omitempty) so a NOT-ready
// steady-state answer is explicitly representable; Reason carries a short fixed
// explanation when Ready is false and is empty when it is true. It never carries
// a dependency's raw error text.
type ReadyResult struct {
	Ready  bool   `json:"ready"`
	Reason string `json:"reason,omitempty"`
}

// ServiceEndpoint is one service replica returned by the query socket. State
// and Health are Docker's current observation; Port is the service's internal
// TCP port and HostIP/HostPort are the host binding Docker actually assigned.
// HostPort 0 means no valid published endpoint (absent, malformed, stopped, or
// not matching the configured bind address), not a guessed port. Missing
// reports a container that disappeared before inspection. ContainerID is
// diagnostic only and is not used as a metric label.
type ServiceEndpoint struct {
	Service     string `json:"service"`
	Replica     int    `json:"replica"`
	ContainerID string `json:"container_id,omitempty"`
	State       string `json:"state,omitempty"`
	Missing     bool   `json:"missing,omitempty"`
	Health      string `json:"health,omitempty"`
	Port        int    `json:"port,omitempty"`
	HostIP      string `json:"host_ip,omitempty"`
	HostPort    int    `json:"host_port,omitempty"`
}

// ServiceEndpointsResult is the live service-publication view returned by the
// query socket. BindAddr and AdvertiseAddr are the worker's effective
// configuration (advertise defaults to bind when unset or empty, so it is empty
// only when publication is disabled); Endpoints are the current local Docker
// facts for this worker's containers. It is never persisted.
type ServiceEndpointsResult struct {
	BindAddr      string            `json:"bind_addr,omitempty"`
	AdvertiseAddr string            `json:"advertise_addr,omitempty"`
	Endpoints     []ServiceEndpoint `json:"endpoints,omitempty"`
}

// socketRequest is the newline-JSON request frame. Command selects the
// operation: cmdRuntimeState requests app's live pool gauges (App is
// required); cmdResetStats asks the worker to reset its Relay statistics and
// carries the CLI-selected NodeID as the expected identity, so config drift
// cannot reset a different node; cmdInvokeApp asks the worker to run app's
// matching event handlers
// synchronously (App is required and Event carries the operator-supplied
// JSON event object); cmdReplayDLQ re-executes one DLQ entry's exact
// app/handler (App and Handler are required, InvocationKey optionally carries
// the persisted per-message invocation identity key for named rules sharing a
// handler, Event carries the replayed payload, Trace optionally carries the
// entry's compact lineage, and SourceMessageID optionally carries the original
// source delivery ID); cmdReady
// asks whether the worker is ready to consume. A frame carries
// exactly one command, and an absent or unknown command is malformed.
//
// Trace, SourceMessageID, and InvocationKey are control-path metadata, not part
// of Event. The lineage links the replay operation to its origin, the source ID
// is exposed as handler context metadata without making the replay a broker
// delivery, and the invocation key addresses the exact named rule that
// exhausted.
type socketRequest struct {
	Command         string          `json:"command,omitempty"`
	App             string          `json:"app,omitempty"`
	Handler         string          `json:"handler,omitempty"`
	InvocationKey   string          `json:"invocation_key,omitempty"`
	Event           json.RawMessage `json:"event,omitempty"`
	Trace           string          `json:"trace,omitempty"`
	SourceMessageID string          `json:"source_message_id,omitempty"`
	NodeID          string          `json:"node_id,omitempty"`
}

// socketResponse is the newline-JSON response frame for every single-object
// query. Exactly one of the embedded RuntimeState (success), Error (failure),
// ResetStats=true (reset success), *ReadyResult (readiness answer, ready or not),
// or *ServiceEndpointsResult (service endpoints) is present. Manual invocation
// uses the invokeWireFrame stream instead. Message optionally carries
// human-readable detail for an Error, so the CLI can surface a clear cause (e.g.
// a handler failure reason) while Error remains the stable machine code it
// classifies on.
type socketResponse struct {
	*RuntimeState
	*ReadyResult
	*ServiceEndpointsResult
	ResetStats bool   `json:"reset_stats,omitempty"`
	Replayed   bool   `json:"replayed,omitempty"`
	Error      string `json:"error,omitempty"`
	Message    string `json:"message,omitempty"`
}
