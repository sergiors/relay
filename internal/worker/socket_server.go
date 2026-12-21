package worker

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
	"sync"
	"time"

	"relay/internal/processlock"
	"relay/internal/runner"
	"relay/internal/runtime"
)

// This file implements the worker-owned LIVE runtime-pool query socket at
// /run/relay/relay.sock, alongside the process lock this worker runs under.
//
// It carries six semantic operations: the live warm-container pool gauges
// (capacity and container counts by lease state), the operator-facing local and
// global "reset stats" commands, the synchronous manual app invocation
// (`relay app invoke`), the synchronous DLQ replay
// (`relay dlq replay`), which re-executes one dead-lettered entry's exact
// recorded app/handler once against the live registry, and the worker
// readiness query (`relay health`), which answers whether the worker is ready to
// consume and, in steady state, reflects live Redis consumer health plus a
// bounded Docker ping and NETWORKS verification. The cumulative
// acquire/discard counters are
// PERSISTED per app under /var/lib/relay (state.AppStats) and read
// there by the standalone CLI; they are deliberately never sent over the
// socket, because the socket's whole purpose is the ephemeral worker-local view
// the persisted state cannot provide. Conversely the live gauges are never
// persisted, because a persisted gauge would go stale between flushes. The reset
// command carries no storage details: the worker resets its own in-memory source
// and persisted rows behind its StatsResetter, so the socket never learns about
// PostgreSQL. Manual invocation likewise carries no broker details: it dispatches to
// the live runner, which executes the app's matching handlers but never
// touches Redis streams, ACK/retry, invocation state, or the DLQ.
//
// Lifecycle ownership is the worker's: it creates the runtime directory,
// removes a STALE socket left by a SIGKILLed worker, binds, serves, stops
// serving, closes the listener, and removes the socket file on graceful
// shutdown. It additionally hardens the filesystem surface: the runtime
// directory is owner-only and the socket file is chmod 0600 after bind. Stale
// recovery is itself guarded — a non-socket path is never deleted and a Unix
// socket with a live listener is refused, not stolen — so the layer is safe
// even without the process lock; `relay start` still takes that lock
// (internal/processlock) before worker.Run so a second process never reaches
// socket setup in the first place.

const (
	// socketFilePerm is the mode of the bound control socket. It is owner-only, so
	// only the owning process (the worker, and the same user's CLI) can reach the
	// control surface; the wire protocol is unchanged.
	socketFilePerm = 0o600

	// socketProbeTimeout bounds the liveness probe of a pre-existing Unix socket
	// before it is treated as stale, so startup cannot hang on a wedged peer.
	socketProbeTimeout = 1 * time.Second
	// runtimeStateAcceptBackoff spaces retries of a transient accept failure so
	// the serve loop cannot spin.
	runtimeStateAcceptBackoff = 100 * time.Millisecond
)

// ensureSocketDir creates the socket's parent directory (the ephemeral runtime
// dir) with processlock.DirPerm (owner-only) and enforces that mode on an
// existing directory whose mode may have been widened by an earlier version or
// a container base image. It is called BEFORE binding so a fresh container
// without /run/relay can never fail the bind, and it is the socket file's own
// directory-creation helper so this file needs no shared path package.
func ensureSocketDir(path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, processlock.DirPerm); err != nil {
		return err
	}
	return os.Chmod(dir, processlock.DirPerm)
}

// PoolSnapshotter is the minimal manager view the runtime-state query needs.
// *runtime.Manager satisfies it via its live PoolSnapshot method, which keeps
// the socket decoupled from Docker and from the pool internals.
type PoolSnapshotter interface {
	PoolSnapshot(name string) (runtime.PoolSnapshot, bool)
}

// StatsResetter resets Relay's accumulated in-memory statistics so the persisted
// flush continues from zero. It is implemented by the worker's own stats source
// (the stats flusher): the implementation MUST perform the reset and capture the
// new worker-owned baseline under the SAME lock the flush holds, so a flush that
// already captured a pre-reset snapshot cannot write it after the reset. It
// deliberately carries no DB details: the socket only knows the semantic "reset
// stats" operation, never storage. A non-nil error means the worker could not
// complete the reset (e.g. its state handle is unavailable or a payload is
// corrupt), so the socket reports stats_reset_failed and the CLI surfaces it
// rather than falling back.
type StatsResetter interface {
	ResetStats() error
}

// NodeStatsResetter is the optional identity extension of StatsResetter. The
// socket requires it for a node-scoped reset so it can compare the CLI-selected
// NODE_ID with the resetter's actual node BEFORE resetting anything: a CLI
// environment inherited by the wrong node (or a stale local command) must fail
// instead of silently clearing another node's counters. A resetter without this
// extension answers stats_unavailable for a local reset; the global reset does
// not need it.
type NodeStatsResetter interface {
	StatsResetter
	NodeID() string
}

// GlobalStatsResetter is the optional extension of StatsResetter that serves
// the operator-facing `stats reset --all` command. It resets every node's
// persisted counters through the shared epoch; other workers observe that epoch
// on their next flush and rebase. A resetter that does not implement it answers
// stats_unavailable for a global reset rather than performing a node-local one,
// so the CLI never mistakes a local reset for a global one.
type GlobalStatsResetter interface {
	ResetAllStats() error
}

// AppInvoker is the minimal live-runner view the manual-invocation command
// needs. *runner.Runner satisfies it via InvokeAppStream, which selects one
// named app's matching event rules and executes them without touching the broker
// lifecycle, emitting each successful result as it completes. Keeping the
// interface local (and the event as a plain map) means the socket dispatches
// through a narrow seam rather than the runner's concrete type. The socket does
// import runner to classify the sentinel errors the runner returns
// (ErrAppNotFound / ErrAppUnavailable) onto stable wire codes and to name the
// streamed result type; that import is for the contract, not dispatch.
type AppInvoker interface {
	InvokeAppStream(
		ctx context.Context, name string, event map[string]any,
		onBegin func(invoked int) error,
		onResult func(runner.ManualHandlerResult) error,
	) (int, error)
}

// HandlerReplayer is the minimal live-runner view the DLQ-replay command needs.
// *runner.Runner satisfies it via its ReplayDLQ method, which validates the
// exact recorded app/handler against the CURRENT registry and executes
// exactly that one handler once, with no broker lifecycle. Keeping the interface
// local (and the event as raw bytes replayed verbatim) means the socket
// dispatches through a narrow seam rather than the runner's concrete type. The
// socket imports runner only to classify the sentinel errors ReplayDLQ returns
// (ErrAppNotFound / ErrAppUnavailable / ErrHandlerNotFound) onto stable
// wire codes; that import is for the error contract, not dispatch.
type HandlerReplayer interface {
	ReplayDLQ(ctx context.Context, name, handler string, event []byte, trace, sourceMessageID string) error
}

// InvocationKeyReplayer is an optional extension of HandlerReplayer for an
// entry that carries a persisted per-message invocation identity key. The
// socket uses it when available so replay addresses the exact named rule;
// otherwise it falls back to HandlerReplayer.ReplayDLQ, preserving the
// historical app/handler replay contract.
type InvocationKeyReplayer interface {
	ReplayDLQWithInvocationKey(
		ctx context.Context, name, handler, invocationKey string,
		event []byte, trace, sourceMessageID string,
	) error
}

// ReadinessChecker is the narrow worker-readiness view the health command
// needs: whether the worker is ready to consume, plus a short fixed reason when
// it is not. *readiness (internal/worker/readiness.go) satisfies it; the worker
// wires it via SetReadiness immediately after constructing the socket, so a
// query that beats the wiring answers not-ready rather than claiming readiness.
type ReadinessChecker interface {
	Ready(ctx context.Context) (bool, string)
}

// ServiceEndpointProvider is the optional live Docker view the service-endpoint
// query needs. *runtime.Manager satisfies it via ServiceEndpoints, which lists
// this node's service containers and inspects each to report Docker's actual
// host binding against the configured bind address. The socket type-asserts the
// manager it already holds, so a fake without the capability answers
// service_endpoints_unavailable instead of guessing.
type ServiceEndpointProvider interface {
	ServiceEndpoints(ctx context.Context, appName, bindAddr string) ([]runtime.ServiceEndpoint, error)
}

// SocketServer is the worker-owned live query socket. It accepts one request
// per connection, answers with a single newline-JSON frame, and is stopped as a
// unit: Close stops accepting, closes every in-flight connection (each already
// bounded by its own deadline), waits for handlers, and unlinks the socket file.
type SocketServer struct {
	path     string
	log      *slog.Logger
	manager  PoolSnapshotter
	resetter StatsResetter
	// invoker serves the synchronous manual-invocation command against the LIVE
	// runner. It is wired after the socket is created (see SetInvoker) because
	// the runner does not exist yet at socket construction; a nil invoker
	// answers invoke_unavailable. Both the setter and the handler read it under
	// s.mu, so a request that races the wiring sees either nil (unavailable) or
	// the fully built runner — never a torn value.
	invoker AppInvoker
	// replayer serves the synchronous DLQ-replay command against the LIVE
	// runner. It is the SAME runner instance SetInvoker wires, set via
	// SetReplayer; a nil replayer answers invoke_unavailable (there is no
	// offline fallback). Both the setter and the handler read it under s.mu.
	replayer HandlerReplayer
	// readiness answers the readiness query. It is wired via SetReadiness and
	// read under s.mu; a nil checker answers not-ready (a worker with no
	// readiness source is not ready). It is installed by Run before the socket
	// starts serving, so a query always sees a checker.
	readiness ReadinessChecker
	// serviceBindAddr/serviceAdvertiseAddr are the worker's effective
	// publication configuration reported with live endpoints. They are set via
	// SetServicePublication during worker startup (before the worker becomes
	// ready) and read under s.mu. The advertise address is presentation metadata
	// only.
	serviceBindAddr      string
	serviceAdvertiseAddr string
	ln                   net.Listener

	// baseCtx is cancelled by Close, so an in-flight manual invocation (whose
	// own context bounds it to invokeTimeout) is cancelled promptly on shutdown
	// instead of holding Close's handler wait for up to invokeTimeout. It is
	// created once in NewSocketServer.
	baseCtx context.Context
	cancel  context.CancelFunc

	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
	done   chan struct{}
	wg     sync.WaitGroup
}

// NewSocketServer creates path's parent directory (enforcing owner-only mode),
// removes a stale socket file, binds the Unix socket at path (then enforces
// owner-only mode on it), and starts serving in a goroutine. It returns an error
// only for an unrecoverable setup failure (directory, stale handling, chmod, or
// bind); a later transient accept failure is logged and retried, never fatal.
// The bound path is stored in the returned server, so every later operation
// (serve, close, unlink) uses that instance path and never a package-level one.
//
// resetter handles the semantic "reset stats" command. Run always supplies the
// stats flusher (constructed with the state handle and the always-present
// accounting registry), so production always has a resetter and a NodeID for a
// local reset's expected-target check; a nil resetter answers stats_unavailable,
// which the CLI surfaces (a live worker with no stats source is authoritative —
// it deliberately does NOT fall back to a direct state-DB write that would mask
// it).
//
// The stale removal is safe because the caller (`relay start` via worker.Run)
// holds the process lock: see the file comment.
func NewSocketServer(
	path string,
	manager PoolSnapshotter,
	resetter StatsResetter,
	logger *slog.Logger,
) (*SocketServer, error) {
	if err := ensureSocketDir(path); err != nil {
		return nil, fmt.Errorf("create runtime dir: %w", err)
	}
	if err := prepareSocketPath(path); err != nil {
		return nil, err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("listen %q: %w", path, err)
	}
	// Enforce the socket's owner-only mode explicitly: net.Listen creates it
	// with the process umask applied, and the socket is a control surface that
	// must stay reachable only by the owning user. A chmod failure is fatal:
	// the listener is closed so the freshly bound path is not leaked.
	if err := os.Chmod(path, socketFilePerm); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("set socket permissions %q: %w", path, err)
	}
	server := &SocketServer{
		path:     path,
		log:      logger,
		manager:  manager,
		resetter: resetter,
		ln:       ln,
		conns:    make(map[net.Conn]struct{}),
		done:     make(chan struct{}),
	}
	server.baseCtx, server.cancel = context.WithCancel(context.Background())
	go server.serve()
	return server, nil
}

// SetInvoker wires the live runner that serves the synchronous manual-invocation
// command. It is called after the socket is constructed and the runner is built
// (the socket must start before the runner so a pool query works as early as
// possible, while the runner needs the reconciler/stream wiring to exist first).
// The assignment is mutex-guarded so a request racing the wiring reads either nil
// (invoke_unavailable) or the fully built runner. Passing nil leaves manual
// invocation unavailable, which is the correct pre-wiring state.
func (s *SocketServer) SetInvoker(invoker AppInvoker) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.invoker = invoker
	s.mu.Unlock()
}

// currentInvoker returns the wired manual invoker, or nil when none is set. It
// takes the mutex so a concurrent SetInvoker is race-free.
func (s *SocketServer) currentInvoker() AppInvoker {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.invoker
}

// SetReplayer wires the live runner that serves the DLQ-replay command. It is
// called alongside SetInvoker (the same runner implements both seams); passing
// nil leaves replay unavailable. The assignment is mutex-guarded so a request
// racing the wiring reads either nil or the fully built runner.
func (s *SocketServer) SetReplayer(replayer HandlerReplayer) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.replayer = replayer
	s.mu.Unlock()
}

// SetReadiness wires the worker's readiness state that answers the readiness
// query. It is called before the socket starts serving; passing nil answers
// not-ready (a worker with no readiness source cannot claim readiness). The
// assignment is mutex-guarded so a request racing the wiring reads either nil
// or the checker.
func (s *SocketServer) SetReadiness(checker ReadinessChecker) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.readiness = checker
	s.mu.Unlock()
}

// currentReadiness returns the wired readiness checker, or nil when none is
// set. It takes the mutex so a concurrent SetReadiness is race-free.
func (s *SocketServer) currentReadiness() ReadinessChecker {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readiness
}

// SetServicePublication wires the worker's effective SERVICE_BIND_ADDR and
// SERVICE_ADVERTISE_ADDR so the service-endpoint query reports the addresses
// the worker actually uses. Both may be empty (publication disabled). The
// assignment is mutex-guarded and happens during worker startup, before the
// worker is ready to serve queries.
func (s *SocketServer) SetServicePublication(bindAddr, advertiseAddr string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.serviceBindAddr = bindAddr
	s.serviceAdvertiseAddr = advertiseAddr
	s.mu.Unlock()
}

// servicePublication returns the wired bind and advertise addresses under the
// mutex, so a concurrent setter cannot produce a torn pair.
func (s *SocketServer) servicePublication() (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serviceBindAddr, s.serviceAdvertiseAddr
}

// currentReplayer returns the wired DLQ replayer, or nil when none is set. It
// takes the mutex so a concurrent SetReplayer is race-free.
func (s *SocketServer) currentReplayer() HandlerReplayer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replayer
}

// prepareSocketPath makes path safe to bind by clearing only a genuinely stale
// socket left by a previous worker. A missing path is not an error, and any
// other file kind is refused rather than deleted:
//
//   - a non-socket (regular file, symlink, directory, device, ...) is a path
//     collision or misconfiguration, not leftover process state, so it is
//     reported and left untouched;
//   - a Unix socket that still accepts a connection belongs to a live listener,
//     so it is reported rather than unlinked (the process lock should already
//     prevent this, but the socket layer must not assume it);
//   - a Unix socket that refuses a connection is stale and is removed.
//
// Lstat (not Stat) is used deliberately so a symlink is never followed and
// deleted as if it were the socket.
func prepareSocketPath(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect socket path %q: %w", path, err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("socket path %q exists and is not a socket (mode %v); refusing to remove it", path, info.Mode())
	}
	if socketIsActive(path) {
		return fmt.Errorf("socket path %q is in use by an active listener", path)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove stale socket %q: %w", path, err)
	}
	return nil
}

// socketIsActive reports whether a Unix socket at path accepts a connection. A
// refused dial (nobody listening) means the socket file is stale; a successful
// dial is closed immediately and means a live listener owns it.
func socketIsActive(path string) bool {
	dialer := net.Dialer{Timeout: socketProbeTimeout}
	conn, err := dialer.Dial("unix", path)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// serve accepts and dispatches connections until Close. The listener's own
// Close surfaces as an accept error, which isClosed turns into a clean return.
func (s *SocketServer) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if s.isClosed() {
				return
			}
			// A transient accept error (e.g. the process is out of file
			// descriptors) must not kill the socket: back off, then retry, unless
			// Close raced in.
			s.log.Warn("Runtime state socket: accept failed", "error", err)
			select {
			case <-time.After(runtimeStateAcceptBackoff):
			case <-s.done:
				return
			}
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.wg.Add(1)
		s.conns[conn] = struct{}{}
		s.mu.Unlock()
		go s.handle(conn)
	}
}

// handle serves exactly one query on conn. Every exit path is bounded by the
// connection deadline set here, so a peer that never sends or never reads
// cannot leak the handler.
func (s *SocketServer) handle(conn net.Conn) {
	defer s.wg.Done()
	defer s.untrack(conn)
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(runtimeStateRequestTimeout))

	line, err := bufio.NewReader(io.LimitReader(conn, runtimeStateMaxRequest)).ReadBytes('\n')
	if err != nil && len(bytes.TrimSpace(line)) == 0 {
		// The peer vanished or sent nothing before the deadline: there is no
		// request to answer.
		return
	}
	var req socketRequest
	if err := json.Unmarshal(line, &req); err != nil {
		s.respond(conn, socketResponse{Error: errCodeMalformedRequest})
		return
	}
	switch req.Command {
	case cmdResetStats:
		s.handleResetStats(conn, req.NodeID, false)
	case cmdResetAllStats:
		s.handleResetStats(conn, "", true)
	case cmdRuntimeState:
		s.handleRuntimeState(conn, req.App)
	case cmdInvokeApp:
		s.handleInvokeApp(conn, req.App, req.Event)
	case cmdReplayDLQ:
		s.handleReplayDLQ(conn, req.App, req.Handler, req.InvocationKey, req.Event, req.Trace, req.SourceMessageID)
	case cmdReady:
		s.handleReady(conn)
	case cmdServiceEndpoints:
		s.handleServiceEndpoints(conn, req.App)
	default:
		s.respond(conn, socketResponse{Error: errCodeMalformedRequest})
	}
}

// handleResetStats resets the worker's accumulated Relay statistics through the
// StatsResetter. A local reset requires a non-empty expectedNodeID and verifies
// it against the resetter's actual node BEFORE resetting, so a CLI whose
// NODE_ID drifted cannot clear a different node's counters. A mismatch is a
// worker-reported failure (stats_reset_failed), never a fallback. all=true
// performs the shared reset and requires GlobalStatsResetter; the expected node
// is ignored because the operation is deliberately cluster-wide. A nil or
// incapable resetter answers stats_unavailable; the CLI surfaces that (the
// worker is authoritative and cannot reset), it does not fall back to a direct
// state-DB write. A reset error answers stats_reset_failed so the CLI surfaces
// it instead of masking a failed worker reset. On success the frame carries
// reset_stats.
func (s *SocketServer) handleResetStats(conn net.Conn, expectedNodeID string, all bool) {
	if s.resetter == nil {
		s.respond(conn, socketResponse{Error: errCodeStatsUnavailable})
		return
	}
	if all {
		global, ok := s.resetter.(GlobalStatsResetter)
		if !ok {
			s.respond(conn, socketResponse{Error: errCodeStatsUnavailable})
			return
		}
		if err := global.ResetAllStats(); err != nil {
			s.respond(conn, socketResponse{Error: errCodeStatsFailed})
			return
		}
		s.respond(conn, socketResponse{ResetStats: true})
		return
	}
	identified, ok := s.resetter.(NodeStatsResetter)
	if !ok {
		s.respond(conn, socketResponse{Error: errCodeStatsUnavailable})
		return
	}
	actualNodeID := identified.NodeID()
	if actualNodeID == "" {
		s.respond(conn, socketResponse{Error: errCodeStatsUnavailable})
		return
	}
	if expectedNodeID == "" {
		s.respond(conn, socketResponse{
			Error:   errCodeStatsFailed,
			Message: "node id required for a local stats reset",
		})
		return
	}
	if expectedNodeID != actualNodeID {
		s.respond(conn, socketResponse{
			Error: errCodeStatsFailed,
			Message: fmt.Sprintf(
				"node id mismatch for a local stats reset: requested %s, worker is %s",
				expectedNodeID, actualNodeID,
			)})
		return
	}
	if err := s.resetter.ResetStats(); err != nil {
		s.respond(conn, socketResponse{Error: errCodeStatsFailed})
		return
	}
	s.respond(conn, socketResponse{ResetStats: true})
}

// handleRuntimeState answers the live pool-gauges query for one app. An
// empty app name or an unknown app is reported without gauges so the
// CLI renders the live fields unknown.
func (s *SocketServer) handleRuntimeState(conn net.Conn, name string) {
	if name == "" {
		s.respond(conn, socketResponse{Error: errCodeMalformedRequest})
		return
	}
	snap, ok := s.manager.PoolSnapshot(name)
	if !ok {
		s.respond(conn, socketResponse{Error: errCodeUnknownApp})
		return
	}
	s.respond(conn, socketResponse{RuntimeState: &RuntimeState{
		Capacity:   snap.Capacity,
		Containers: snap.Containers,
		Busy:       snap.Busy,
		Idle:       snap.Idle,
		Starting:   snap.Starting,
	}})
}

// errInvokeStreamWrite marks a failure to write the manual-invocation stream.
// It is a transport failure, never a handler failure: it stops execution and is
// never counted or retried as a handler attempt.
var errInvokeStreamWrite = errors.New("invoke result stream write failed")

// handleInvokeApp answers the synchronous manual-invocation command for one
// app. An empty app name or an absent/invalid event object is malformed. A
// nil runner answers invoke_unavailable (the CLI has no offline fallback, so
// this is a hard error that it treats as a definitive no-start). The runner
// selects the app's matching event rules and executes them with result
// capture through the live runtime pool, bounded by invokeTimeout on the
// worker side. A successful answer streams a begin frame, one bounded result
// frame per matching handler in declaration order, and an end frame, so any
// number of individually valid results can be returned without an aggregate
// response ceiling. A runner error is classified:
//
//   - an unknown app answers unknown_app;
//   - a registered but unrunnable app answers app_unavailable;
//   - a successful response whose result count, presence, validity, or single
//     frame size is invalid answers invoke_failed, because the handlers may
//     have executed;
//   - any other error answers invoke_failed.
//
// Every failure is written as a single error frame before any result frame, so
// a failed invocation never leaves partial result JSON on the wire. The error's
// text is carried in Message (and logged) so the CLI can surface a clear cause,
// while Error stays the stable code it classifies on. It deliberately never
// touches Redis, ACK/retry, invocation state, or the DLQ: dispatch is entirely
// within the runner's broker-free manual path.
func (s *SocketServer) handleInvokeApp(conn net.Conn, name string, rawEvent json.RawMessage) {
	if name == "" || len(rawEvent) == 0 {
		s.respondInvokeError(conn, errCodeMalformedRequest, "")
		return
	}
	// The event must be a JSON object because the matcher is defined over a
	// map[string]any; reject arrays/scalars/null with the malformed code so the
	// CLI's validation and the worker's agree.
	var event map[string]any
	if err := json.Unmarshal(rawEvent, &event); err != nil || event == nil {
		s.respondInvokeError(conn, errCodeMalformedRequest, "")
		return
	}

	invoker := s.currentInvoker()
	if invoker == nil {
		s.respondInvokeError(conn, errCodeInvokeUnavailable, "")
		return
	}

	// A manual invocation can legitimately run a handler far longer than the
	// short query exchange the connection deadline was set for at the top of
	// handle; extend the deadline for the invocation so the response write is not
	// cut off, while still bounding the whole exchange so a wedged peer can never
	// hold the handler open. The runner enforces its own per-rule timeout.
	_ = conn.SetDeadline(time.Now().Add(invokeTimeout + runtimeStateRequestTimeout))

	// Bound the worker side of a manual invocation so a wedged container can
	// never hold the handler (and the CLI's dial) open indefinitely. The
	// per-rule timeout still bounds the actual execution. The server's base
	// context is also a parent, so Close cancels an in-flight invocation
	// promptly instead of waiting for invokeTimeout.
	ctx, cancel := context.WithTimeout(s.baseCtx, invokeTimeout)
	defer cancel()
	enc := json.NewEncoder(conn)
	enc.SetEscapeHTML(false)

	var (
		streamErr    error
		began        bool
		beginInvoked int
		resultIndex  int
	)
	count, err := invoker.InvokeAppStream(ctx, name, event,
		func(invoked int) error {
			if invoked < 0 {
				return fmt.Errorf(
					"app %q: invocation reported %d matching handlers", name, invoked)
			}
			began = true
			beginInvoked = invoked
			if err := enc.Encode(invokeWireFrame{Type: invokeFrameBegin, Invoked: invoked}); err != nil {
				return fmt.Errorf("%w: %v", errInvokeStreamWrite, err)
			}
			return nil
		},
		func(result runner.ManualHandlerResult) error {
			if streamErr != nil {
				// A previous result already invalidated the stream. Keep draining
				// the runner so every matching handler is still attempted, but
				// emit no further results.
				return nil
			}
			if resultIndex >= beginInvoked {
				streamErr = fmt.Errorf(
					"app %q: invocation produced more results than the %d reported "+
						"handler(s); the handlers may have executed",
					name, beginInvoked)
				return nil
			}
			if err := validateInvokeResult(name, resultIndex, result); err != nil {
				streamErr = err
				return nil
			}
			if err := enc.Encode(invokeWireFrame{
				Type:    invokeFrameResult,
				Index:   resultIndex,
				Handler: result.Handler,
				Result:  result.Result.Result,
			}); err != nil {
				return fmt.Errorf("%w: %v", errInvokeStreamWrite, err)
			}
			resultIndex++
			return nil
		},
	)
	if err != nil {
		if errors.Is(err, errInvokeStreamWrite) {
			// The peer is gone or the exchange was cancelled. There is no
			// connection left to carry a terminal frame, so stop without
			// classifying this as a handler failure or attempting an error write.
			s.log.Warn("App invoke: result stream write failed",
				"app", name,
				"error", err,
			)
			return
		}
		code := invokeErrorCode(err)
		s.log.Warn("App invoke: manual invocation failed",
			"app", name,
			"code", code,
			"error", err,
		)
		if !began {
			s.respondInvokeError(conn, code, err.Error())
			return
		}
		// Results may already be on the wire. A terminal error frame prevents the
		// stream from looking like a successfully completed response.
		_ = enc.Encode(invokeWireFrame{Type: invokeFrameError, Error: code, Message: err.Error()})
		return
	}
	if !began {
		s.respondInvokeError(conn, errCodeInvokeFailed,
			fmt.Sprintf("app %q: invocation did not begin; the handlers may have executed", name))
		return
	}
	if streamErr != nil {
		s.log.Warn("App invoke: invalid invocation result",
			"app", name,
			"error", streamErr,
		)
		_ = enc.Encode(invokeWireFrame{
			Type:    invokeFrameError,
			Error:   errCodeInvokeFailed,
			Message: streamErr.Error(),
		})
		return
	}
	if count != beginInvoked || resultIndex != beginInvoked {
		message := fmt.Sprintf(
			"app %q: invocation reported %d handler(s) but %d result(s); "+
				"the handlers may have executed",
			name, beginInvoked, resultIndex)
		s.log.Warn("App invoke: invocation result count does not match the handler count",
			"app", name,
			"invoked", beginInvoked,
			"attempted", count,
			"results", resultIndex,
		)
		_ = enc.Encode(invokeWireFrame{
			Type:    invokeFrameError,
			Error:   errCodeInvokeFailed,
			Message: message,
		})
		return
	}
	_ = enc.Encode(invokeWireFrame{Type: invokeFrameEnd})
}

// validateInvokeResult proves one streamed result frame can be emitted: it has a
// captured result, that result is explicit valid JSON, and the exact encoded
// frame fits the per-frame ceiling. A failure invalidates the stream but does
// not stop the runner from attempting the remaining handlers.
func validateInvokeResult(name string, index int, result runner.ManualHandlerResult) error {
	if !result.Result.HasResult {
		return fmt.Errorf(
			"app %q handler %q: successful invocation returned no captured "+
				"result; the handler may have executed",
			name, result.Handler)
	}
	if !runner.ValidCapturedResult(result.Result.Result) {
		return fmt.Errorf(
			"app %q handler %q: successful invocation returned an invalid "+
				"captured result; the handler may have executed",
			name, result.Handler)
	}
	size, err := invokeResultFrameBytes(index, result.Handler, result.Result.Result)
	if err != nil {
		return fmt.Errorf(
			"app %q handler %q: could not encode the captured result: %w; "+
				"the handler may have executed",
			name, result.Handler, err)
	}
	if size > invokeMaxResultFrame {
		return fmt.Errorf(
			"app %q handler %q: captured result frame is %d bytes, exceeding "+
				"the %d-byte control-socket frame limit; the handler may have executed",
			name, result.Handler, size, invokeMaxResultFrame)
	}
	return nil
}

// respondInvokeError writes one invoke error frame. message is optional; an
// empty message leaves only the stable error code. The frame uses the same
// no-HTML-escaping encoder as the result stream.
func (s *SocketServer) respondInvokeError(conn net.Conn, code, message string) {
	enc := json.NewEncoder(conn)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(invokeWireFrame{Type: invokeFrameError, Error: code, Message: message})
}

// handleReplayDLQ answers the synchronous DLQ-replay command for the exact
// recorded app/handler, optionally addressed by the persisted invocation key so
// named rules sharing a handler replay as the exact rule that exhausted. An
// empty app or handler, or an absent event payload, is malformed. A nil
// replayer answers invoke_unavailable (there is no offline fallback). The runner
// validates the app and handler against the CURRENT registry and executes
// exactly that one handler once, bounded by invokeTimeout on the worker side; it
// never touches Redis, ACK/retry, invocation state, event classification, or the
// DLQ.
//
// The runner's errors are classified:
//
//   - an unknown app answers unknown_app;
//   - a registered but unrunnable app answers app_unavailable;
//   - a handler no longer in the current template answers handler_not_found;
//   - any other error answers replay_failed.
//
// The error's text is carried in Message (and logged) so the CLI can surface a
// clear cause, while Error stays the stable code it classifies on. On success the
// frame carries replayed=true; the CLI deletes the DLQ entry only then.
//
// trace optionally carries the entry's compact lineage (a control-path field,
// not part of the event payload); it is forwarded so the worker can link the
// replay's new operation span back to the original failed invocation. An empty
// invocationKey uses the historical app/handler replay contract.
func (s *SocketServer) handleReplayDLQ(
	conn net.Conn, name, handler, invocationKey string,
	rawEvent json.RawMessage, trace, sourceMessageID string,
) {
	if name == "" || handler == "" || len(rawEvent) == 0 {
		s.respond(conn, socketResponse{Error: errCodeMalformedRequest})
		return
	}

	replayer := s.currentReplayer()
	if replayer == nil {
		s.respond(conn, socketResponse{Error: errCodeInvokeUnavailable})
		return
	}

	// A replay can legitimately run a handler for up to the rule timeout, so
	// extend the connection deadline exactly as a manual invocation does, and
	// bound the worker side with the same invokeTimeout. Close still cancels an
	// in-flight replay promptly via the server's base context.
	_ = conn.SetDeadline(time.Now().Add(invokeTimeout + runtimeStateRequestTimeout))

	ctx, cancel := context.WithTimeout(s.baseCtx, invokeTimeout)
	defer cancel()
	var err error
	if keyed, ok := replayer.(InvocationKeyReplayer); ok && invocationKey != "" {
		err = keyed.ReplayDLQWithInvocationKey(
			ctx, name, handler, invocationKey, rawEvent, trace, sourceMessageID)
	} else {
		err = replayer.ReplayDLQ(ctx, name, handler, rawEvent, trace, sourceMessageID)
	}
	if err != nil {
		code := replayErrorCode(err)
		s.log.Warn("DLQ replay: handler execution failed",
			"app", name,
			"handler", handler,
			"invocation_key", invocationKey,
			"code", code,
			"error", err,
		)
		s.respond(conn, socketResponse{Error: code, Message: err.Error()})
		return
	}
	s.respond(conn, socketResponse{Replayed: true})
}

// handleReady answers the readiness query. A nil checker (the socket was
// never wired) answers not-ready with a fixed reason: a worker with no readiness
// source must never claim readiness. A ready worker answers ready=true; a
// not-ready worker answers ready=false with the checker's short reason and NO
// error code, so the CLI can distinguish "worker answered not-ready" from "no
// worker answered". It never terminates or mutates the worker.
func (s *SocketServer) handleReady(conn net.Conn) {
	checker := s.currentReadiness()
	if checker == nil {
		s.respond(conn, socketResponse{ReadyResult: &ReadyResult{Ready: false, Reason: "readiness unavailable"}})
		return
	}
	// The readiness probe is bounded by readinessProbeTimeout, which can exceed
	// the short query deadline set at the top of handle; extend it so a
	// slow-but-bounded probe's response is not cut off. The probe is still
	// bounded independently, so a hung dependency cannot hold the handler open.
	_ = conn.SetDeadline(time.Now().Add(readinessProbeTimeout + runtimeStateRequestTimeout))
	ready, reason := checker.Ready(s.baseCtx)
	s.respond(conn, socketResponse{ReadyResult: &ReadyResult{Ready: ready, Reason: reason}})
}

// handleServiceEndpoints answers the live service-endpoint query for one app.
// An empty app name is malformed. A manager without the ServiceEndpoints
// capability, or a Docker inspection failure, answers
// service_endpoints_unavailable so the CLI renders the endpoints unavailable
// rather than substituting persisted state. The response carries the worker's
// effective bind/advertise addresses and Docker's current container/port facts;
// nothing is persisted and no container is mutated.
func (s *SocketServer) handleServiceEndpoints(conn net.Conn, name string) {
	if name == "" {
		s.respond(conn, socketResponse{Error: errCodeMalformedRequest})
		return
	}
	provider, ok := s.manager.(ServiceEndpointProvider)
	if !ok || provider == nil {
		s.respond(conn, socketResponse{Error: errCodeServiceEndpointsUnavailable})
		return
	}
	// The inspection walk can exceed the default query budget, so give this
	// command its own bounded deadline while it runs.
	_ = conn.SetDeadline(time.Now().Add(serviceEndpointsRequestTimeout))
	bindAddr, advertiseAddr := s.servicePublication()
	ctx, cancel := context.WithTimeout(s.baseCtx, serviceEndpointsRequestTimeout)
	defer cancel()
	endpoints, err := provider.ServiceEndpoints(ctx, name, bindAddr)
	if err != nil {
		s.log.Warn("Service endpoints: live query failed",
			"app", name,
			"error", err,
		)
		s.respond(conn, socketResponse{Error: errCodeServiceEndpointsUnavailable})
		return
	}
	result := &ServiceEndpointsResult{
		BindAddr:      bindAddr,
		AdvertiseAddr: advertiseAddr,
		Endpoints:     make([]ServiceEndpoint, 0, len(endpoints)),
	}
	for _, ep := range endpoints {
		result.Endpoints = append(result.Endpoints, ServiceEndpoint{
			Service:     ep.Service,
			Replica:     ep.Replica,
			ContainerID: ep.ContainerID,
			State:       string(ep.State),
			Missing:     ep.Missing,
			Health:      string(ep.Health),
			Port:        ep.Port,
			HostIP:      ep.HostIP,
			HostPort:    ep.HostPort,
		})
	}
	s.respond(conn, socketResponse{ServiceEndpointsResult: result})
}

// invokeResultFrameBytes returns the exact encoded size of one streamed result
// frame, including the trailing newline. It mirrors the socket encoder (HTML
// escaping disabled, raw result compacted) so the preflight bound matches the
// bytes actually written.
func invokeResultFrameBytes(index int, handler string, result json.RawMessage) (int, error) {
	var size frameByteCounter
	enc := json.NewEncoder(&size)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(invokeWireFrame{
		Type:    invokeFrameResult,
		Index:   index,
		Handler: handler,
		Result:  result,
	}); err != nil {
		return 0, err
	}
	return int(size), nil
}

// frameByteCounter counts encoded output without retaining it, so a per-frame
// size preflight never allocates the frame it is measuring.
type frameByteCounter int

func (c *frameByteCounter) Write(p []byte) (int, error) {
	*c += frameByteCounter(len(p))
	return len(p), nil
}

// replayErrorCode maps a runner DLQ-replay error onto a stable wire code. The
// runner's sentinels are recognized with errors.Is; everything else is a handler
// failure. It keeps the wire classification independent of error prose.
func replayErrorCode(err error) string {
	switch {
	case errors.Is(err, runner.ErrAppNotFound):
		return errCodeUnknownApp
	case errors.Is(err, runner.ErrAppUnavailable):
		return errCodeAppUnavailable
	case errors.Is(err, runner.ErrHandlerNotFound):
		return errCodeHandlerNotFound
	default:
		return errCodeReplayFailed
	}
}

// invokeErrorCode maps a runner manual-invocation error onto a stable wire code.
// The runner's unknown/unavailable sentinels are recognized with errors.Is;
// everything else is a handler failure. It keeps the wire classification
// independent of error prose.
func invokeErrorCode(err error) string {
	switch {
	case errors.Is(err, runner.ErrAppNotFound):
		return errCodeUnknownApp
	case errors.Is(err, runner.ErrAppUnavailable):
		return errCodeAppUnavailable
	default:
		return errCodeInvokeFailed
	}
}

// respond writes one newline-JSON frame. json.Encoder appends the trailing
// newline the line protocol expects; a write error is ignored because the peer
// is already gone and there is nothing to recover. HTML escaping is disabled so
// a captured result's raw JSON is not inflated by escaping its characters.
func (s *SocketServer) respond(conn net.Conn, resp socketResponse) {
	enc := json.NewEncoder(conn)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(resp)
}

// untrack removes conn from the in-flight set after its handler returns.
func (s *SocketServer) untrack(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
}

// isClosed reports whether Close has run.
func (s *SocketServer) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Close stops serving, closes every in-flight connection and the listener, waits
// for handlers (each bounded by its own deadline), and removes the socket file.
// It is idempotent and nil-safe, so the worker can both stop it explicitly in
// the shutdown tail and defer it as a safety net. Removing the file is what lets
// the next start bind cleanly and stops the CLI from resolving a dead endpoint.
func (s *SocketServer) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.done)
	ln := s.ln
	conns := make([]net.Conn, 0, len(s.conns))
	for conn := range s.conns {
		conns = append(conns, conn)
	}
	s.mu.Unlock()

	// Cancel any in-flight manual invocation so Close's handler wait is bounded
	// by the connection teardown below rather than by invokeTimeout.
	if s.cancel != nil {
		s.cancel()
	}

	var firstErr error
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			firstErr = err
		}
	}
	for _, conn := range conns {
		_ = conn.Close()
	}
	s.wg.Wait()
	if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		if firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
