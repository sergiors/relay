//go:build e2e && nats && linux

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"
	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/testutil"
	"relay/internal/worker"
)

var (
	childWorker = flag.Bool("relay-worker-child", false, "")
	readyFile   = flag.String("relay-ready-file", "", "")
	runtimeDir  = flag.String("relay-runtime-dir", "", "")
)

func TestNATSWorkerChildProcess(t *testing.T) {
	if !*childWorker {
		return
	}
	if *readyFile == "" || *runtimeDir == "" {
		t.Fatal("relay-ready-file and relay-runtime-dir are required")
	}
	if err := isolateWorkerRuntime(*runtimeDir); err != nil {
		t.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Worker logs go to stderr, which the parent captures into the
	// process's buffer, so a failed scenario keeps the real diagnostics
	// instead of a discard logger's silence.
	logger := slog.New(slog.NewTextHandler(os.Stderr,
		&slog.HandlerOptions{Level: slog.LevelDebug}))
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx, logger) }()
	deadline := time.Now().Add(readyTimeout)
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("worker.Run: %v", err)
			}
			return
		default:
		}
		ready, _, err := worker.CheckReady(t.Context(), worker.SocketPath)
		if ready {
			if err := os.WriteFile(*readyFile, []byte("ready"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("worker.Run after signal: %v", err)
			}
			return
		}
		if err != nil && !errors.Is(err, worker.ErrNotReady) && !errors.Is(err, worker.ErrReadyUnavailable) {
			t.Logf("readiness probe: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatal("worker did not become ready")
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func isolateWorkerRuntime(privateDir string) error {
	if err := syscall.Mount("", "/", "", syscall.MS_REC|syscall.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("make mount propagation private: %w", err)
	}
	target := filepath.Dir(worker.SocketPath)
	if err := os.MkdirAll(target, 0o755); err != nil {
		return fmt.Errorf("create worker runtime directory: %w", err)
	}
	if err := os.MkdirAll(privateDir, 0o700); err != nil {
		return fmt.Errorf("create private worker runtime directory: %w", err)
	}
	if err := syscall.Mount(privateDir, target, "", syscall.MS_BIND, ""); err != nil {
		return fmt.Errorf("isolate worker runtime directory: %w", err)
	}
	return nil
}

type actualWorker struct {
	cmd    *exec.Cmd
	ready  string
	logs   *testutil.SyncBuffer
	nodeID string

	done    chan struct{}
	mu      sync.Mutex
	waitErr error
	killed  bool
}

func startActualWorker(t *testing.T, res *resources, dsn, nodeID string) *actualWorker {
	t.Helper()
	return startActualWorkerWithEnv(t, res, dsn, nodeID, nil)
}

func startActualWorkerWithEnv(
	t *testing.T, res *resources, dsn, nodeID string,
	overrides map[string]string,
) *actualWorker {
	t.Helper()
	tempDir := t.TempDir()
	ready := filepath.Join(tempDir, "ready")
	runtimeDir := filepath.Join(tempDir, "runtime")
	logs := &testutil.SyncBuffer{}
	args := []string{"-test.run=^TestNATSWorkerChildProcess$", "-test.v",
		"--relay-worker-child", "--relay-ready-file", ready,
		"--relay-runtime-dir", runtimeDir}
	cmd := exec.Command(os.Args[0], args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWNS,
		Pdeathsig:  syscall.SIGTERM,
	}
	env := workerEnv(t, res, dsn, nodeID)
	for key, value := range overrides {
		env[key] = value
	}
	cmd.Env = mergeEnv(os.Environ(), env)
	cmd.Stdout, cmd.Stderr = logs, logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker process %s: %v", nodeID, err)
	}
	p := &actualWorker{
		cmd: cmd, ready: ready, logs: logs, nodeID: nodeID,
		done: make(chan struct{}),
	}
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.waitErr = err
		p.mu.Unlock()
		close(p.done)
	}()
	t.Cleanup(func() {
		if err := p.stop(); err != nil {
			t.Errorf("stop worker process %s: %v", nodeID, err)
		}
		removeControlNetwork(t, nodeID)
	})
	deadline := time.Now().Add(readyTimeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(ready); err == nil {
			t.Logf("worker process %s ready (pid %d)", nodeID, cmd.Process.Pid)
			return p
		}
		if err, finished := p.result(); finished {
			t.Fatalf("worker process %s exited before readiness: %v\n%s",
				nodeID, err, tailString(logs.String(), 8192))
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("worker process %s did not become ready\n%s",
		nodeID, tailString(logs.String(), 8192))
	return nil
}

// kill terminates the process abruptly with SIGKILL and proves the exit
// was that signal, never a graceful SIGTERM shutdown.
func (p *actualWorker) kill() error {
	if _, finished := p.result(); finished {
		p.mu.Lock()
		killed := p.killed
		p.mu.Unlock()
		if killed {
			return nil
		}
		err, _ := p.result()
		return fmt.Errorf("worker %s already exited with %v before SIGKILL\n%s",
			p.nodeID, err, tailString(p.logs.String(), 8192))
	}
	p.mu.Lock()
	p.killed = true
	p.mu.Unlock()
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		return fmt.Errorf("SIGKILL worker %s (pid %d): %w",
			p.nodeID, p.cmd.Process.Pid, err)
	}
	select {
	case <-p.done:
	case <-time.After(stopTimeout):
		return fmt.Errorf("worker %s did not exit after SIGKILL\n%s",
			p.nodeID, tailString(p.logs.String(), 8192))
	}
	state := p.cmd.ProcessState
	signaledKilled := false
	if state != nil {
		if waitStatus, ok := state.Sys().(syscall.WaitStatus); ok &&
			waitStatus.Signaled() &&
			waitStatus.Signal() == syscall.SIGKILL {
			signaledKilled = true
		}
	}
	if !signaledKilled {
		err, _ := p.result()
		return fmt.Errorf("worker %s exit = err %v state %v, want signal "+
			"killed\n%s", p.nodeID, err, state,
			tailString(p.logs.String(), 8192))
	}
	return nil
}

func (p *actualWorker) stop() error {
	if err, finished := p.result(); finished {
		p.mu.Lock()
		killed := p.killed
		p.mu.Unlock()
		if killed {
			return nil
		}
		return err
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
		err, _ := p.result()
		if err != nil {
			return fmt.Errorf("worker process exited: %w\n%s", err,
				tailString(p.logs.String(), 8192))
		}
		return nil
	case <-time.After(stopTimeout):
		_ = p.cmd.Process.Kill()
		<-p.done
		return fmt.Errorf("worker process did not stop\n%s",
			tailString(p.logs.String(), 8192))
	}
}

func (p *actualWorker) result() (error, bool) {
	select {
	case <-p.done:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.waitErr, true
	default:
		return nil, false
	}
}

// socketPath resolves the worker's fixed control socket through the child's
// private mount namespace. The child bind-mounts its private runtime directory
// over /run/relay, so the parent observes the live socket via /proc rather than
// the child's hidden mount.
func (p *actualWorker) socketPath() string {
	return fmt.Sprintf("/proc/%d/root%s", p.cmd.Process.Pid, worker.SocketPath)
}

func mergeEnv(base []string, overrides map[string]string) []string {
	values := make(map[string]string, len(base)+len(overrides))
	for _, entry := range base {
		key, value, ok := strings.Cut(entry, "=")
		if ok {
			values[key] = value
		}
	}
	for key, value := range overrides {
		values[key] = value
	}
	result := make([]string, 0, len(values))
	for key, value := range values {
		result = append(result, key+"="+value)
	}
	return result
}

func TestWorkerNATSActualProcessesShareDurableConsumer(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	sink, callbackBase := newCallbackServer(t)
	writeApp(t, callbackBase+"/event")
	dsn := testutil.NewStateDSN(t)

	first := startActualWorker(t, res, dsn, uniqueName(t, "e2e_process_a"))

	firstEmail := publish(t, adm, res.subject)
	waitActualCallback(t, sink, firstEmail, first)
	waitForHandlerSettlement(t, res.kv)
	testutil.WaitFor(t, operationTimeout, "first process delivery acknowledgment", func() bool {
		return ackPending(t, adm, res) == 0
	})

	second := startActualWorker(t, res, dsn, uniqueName(t, "e2e_process_b"))
	overlapEmail := publish(t, adm, res.subject)
	waitActualCallback(t, sink, overlapEmail, first, second)
	waitForHandlerSettlement(t, res.kv)
	testutil.WaitFor(t, operationTimeout, "overlapping worker delivery acknowledgment", func() bool {
		return ackPending(t, adm, res) == 0
	})
	if err := first.stop(); err != nil {
		t.Fatalf("stop first worker: %v", err)
	}

	secondEmail := publish(t, adm, res.subject)
	waitActualCallback(t, sink, secondEmail, second)
	waitForHandlerSettlement(t, res.kv)
	testutil.WaitFor(t, operationTimeout, "second process delivery acknowledgment", func() bool {
		return ackPending(t, adm, res) == 0
	})
	if err := second.stop(); err != nil {
		t.Fatalf("stop second worker: %v", err)
	}
}

func waitActualCallback(t *testing.T, sink *callbackSink, email string, workers ...*actualWorker) {
	t.Helper()
	timer := time.NewTimer(settleTimeout)
	defer timer.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case got := <-sink.calls:
			if got.tag != "event" || got.email != email {
				t.Fatalf("callback = (%q, %q), want (event, %q)", got.tag, got.email, email)
			}
			return
		case <-ticker.C:
			for _, p := range workers {
				if err, finished := p.result(); finished {
					t.Fatalf("worker %s exited before callback: %v\n%s",
						p.nodeID, err, tailString(p.logs.String(), 8192))
				}
			}
		case <-timer.C:
			for _, p := range workers {
				t.Logf("worker %s:\n%s", p.nodeID,
					tailString(p.logs.String(), 8192))
			}
			t.Fatalf("no handler callback for %s", email)
		}
	}
}

// --- SIGKILL recovery scenario ---

// recoveryTimeout bounds the wait for the surviving process to reclaim the
// killed worker's invocation after its claim-protection horizon expires
// (handler timeout plus the fixed preparation/teardown allowance) and the
// consumer's ack window delivers the message again. It is deliberately far
// longer than settleTimeout: recovery cannot happen before the persisted
// running deadline, however healthy the survivor is.
const recoveryTimeout = 6 * time.Minute

// gatedCallback is a handler callback server whose /first route holds each
// request open until the test releases that exact entry. Holding the first
// handler mid-execution is what lets the test kill its worker process at a
// deterministic point: the invocation is claimed and running, the handler
// is inside the container, and nothing can complete or time out in between
// (within the rule's generous handler timeout). The /second route answers
// immediately so the independent second handler always completes once run.
type gatedCallback struct {
	url     string
	entered chan callback

	mu     sync.Mutex
	counts map[string]int
	holds  map[int]chan struct{}
	next   int

	done     chan struct{}
	closeOne sync.Once
}

func newGatedCallback(t *testing.T) *gatedCallback {
	t.Helper()
	gate := &gatedCallback{
		entered: make(chan callback, 16),
		counts:  make(map[string]int),
		holds:   make(map[int]chan struct{}),
		done:    make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Email string `json:"email"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&body); err != nil {
			http.Error(w, "decode", http.StatusBadRequest)
			return
		}
		tag := strings.TrimPrefix(r.URL.Path, "/")
		gate.mu.Lock()
		gate.counts[tag]++
		var hold chan struct{}
		if tag == "first" {
			gate.next++
			hold = make(chan struct{})
			gate.holds[gate.next] = hold
		}
		gate.mu.Unlock()
		gate.entered <- callback{tag: tag, email: body.Email}
		if hold == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		select {
		case <-hold:
			w.WriteHeader(http.StatusNoContent)
		case <-gate.done:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	})
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen for gated callback: %v", err)
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})
	// Registered after the shutdown cleanup, so LIFO releases every held
	// handler before the server waits for its connections.
	t.Cleanup(gate.close)
	port := listener.Addr().(*net.TCPAddr).Port
	gate.url = "http://" + net.JoinHostPort(containerReachableHost(t),
		strconv.Itoa(port))
	return gate
}

func (g *gatedCallback) close() {
	g.closeOne.Do(func() { close(g.done) })
}

// releaseFirst releases the seq-th blocked /first entry (1-based, in
// arrival order). Entries are released individually, never through a shared
// channel, so an orphaned request from a killed worker can never consume
// the release meant for the survivor's recovery attempt.
func (g *gatedCallback) releaseFirst(seq int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if hold, ok := g.holds[seq]; ok {
		delete(g.holds, seq)
		close(hold)
	}
}

func (g *gatedCallback) countsSnapshot() map[string]int {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make(map[string]int, len(g.counts))
	for tag, n := range g.counts {
		out[tag] = n
	}
	return out
}

func waitGatedEntry(
	t *testing.T, gate *gatedCallback, wantTag, email string,
	timeout time.Duration, diag procDiagContext, workers ...*actualWorker,
) callback {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case got := <-gate.entered:
			if got.tag != wantTag || got.email != email {
				t.Fatalf("gated callback = (%q, %q), want (%q, %q); counts %v",
					got.tag, got.email, wantTag, email,
					gate.countsSnapshot())
			}
			return got
		case <-ticker.C:
			for _, p := range workers {
				if err, finished := p.result(); finished {
					t.Fatalf("worker %s exited while waiting for %s "+
						"callback: %v\n%s", p.nodeID, wantTag, err,
						tailString(p.logs.String(), 8192))
				}
			}
		case <-timer.C:
			for _, p := range workers {
				t.Logf("worker %s (pid %d) log tail:\n%s",
					p.nodeID, p.cmd.Process.Pid,
					tailString(p.logs.String(), 8192))
			}
			t.Fatalf("no %s gated callback for %s within %s; "+
				"counts %v; diagnostics:\n%s",
				wantTag, email, timeout, gate.countsSnapshot(),
				diag.snapshot())
		}
	}
}

func waitFirstEntryRecordingSecond(
	t *testing.T, gate *gatedCallback, email string,
	timeout time.Duration, diag procDiagContext, workers ...*actualWorker,
) bool {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	secondSeen := false
	for {
		select {
		case got := <-gate.entered:
			if got.email != email || (got.tag != "first" && got.tag != "second") {
				t.Fatalf("gated callback = (%q, %q), want first or second for %q; counts %v",
					got.tag, got.email, email, gate.countsSnapshot())
			}
			if got.tag == "first" {
				return secondSeen
			}
			secondSeen = true
		case <-ticker.C:
			for _, p := range workers {
				if err, finished := p.result(); finished {
					t.Fatalf("worker %s exited while waiting for first callback: %v\n%s",
						p.nodeID, err, tailString(p.logs.String(), 8192))
				}
			}
		case <-timer.C:
			for _, p := range workers {
				t.Logf("worker %s (pid %d) log tail:\n%s",
					p.nodeID, p.cmd.Process.Pid, tailString(p.logs.String(), 8192))
			}
			t.Fatalf("no first gated callback for %s within %s; counts %v; diagnostics:\n%s",
				email, timeout, gate.countsSnapshot(), diag.snapshot())
		}
	}
}

// procInvocation mirrors one invocation entry in the durable NATS
// invocation-state record. The record schema is backend-private; the token
// is never logged, only compared for change.
type procInvocation struct {
	Attempt        int    `json:"attempt"`
	Token          string `json:"token,omitempty"`
	Phase          string `json:"phase"`
	DeadlineMillis int64  `json:"deadline_ms,omitempty"`
}

type procDoc struct {
	Invocations          map[string]procInvocation `json:"invocations"`
	Classified           bool                      `json:"classified,omitempty"`
	SettlementAuthorized bool                      `json:"settlement_authorized,omitempty"`
	AckIntent            json.RawMessage           `json:"ack_intent,omitempty"`
	AckEvidence          json.RawMessage           `json:"ack_evidence,omitempty"`
}

// procDocForInvocation reads the current durable record carrying
// invocationID. It reports found=false on any transient read problem so
// polling callers can retry instead of failing on a racing write.
func procDocForInvocation(
	kv jetstream.KeyValue, invocationID string,
) (procDoc, procInvocation, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	keys, err := kv.Keys(ctx)
	if err != nil {
		return procDoc{}, procInvocation{}, false
	}
	for _, key := range keys {
		entry, err := kv.Get(ctx, key)
		if err != nil {
			continue
		}
		var doc procDoc
		if err := json.Unmarshal(entry.Value(), &doc); err != nil {
			continue
		}
		if inv, ok := doc.Invocations[invocationID]; ok {
			return doc, inv, true
		}
	}
	return procDoc{}, procInvocation{}, false
}

// procDiagContext carries the live surfaces a failed recovery wait must
// report: the consumer's redelivery counters, the durable invocation
// snapshot, and each worker's status and log tail. Claim tokens are
// deliberately never included: snapshots format phase, attempt, and
// deadline only.
type procDiagContext struct {
	adm          *admin
	res          *resources
	kv           jetstream.KeyValue
	invocationID string
	proxy        *natsTCPProxy
	workers      []*actualWorker
}

func (d procDiagContext) snapshot() string {
	if d.adm == nil && d.res == nil && d.kv == nil &&
		d.proxy == nil && len(d.workers) == 0 {
		return "(no diagnostics context)"
	}
	var b strings.Builder
	if d.proxy != nil {
		fmt.Fprintf(&b, "proxy %s\n", d.proxy.snapshot())
	}
	if d.adm != nil && d.res != nil {
		if info, ok := procConsumerSnapshot(d.adm, d.res); ok {
			fmt.Fprintf(&b, "consumer delivered(stream=%d consumer=%d) "+
				"ackFloor(stream=%d consumer=%d) ackPending=%d "+
				"redelivered=%d waiting=%d\n",
				info.Delivered.Stream, info.Delivered.Consumer,
				info.AckFloor.Stream, info.AckFloor.Consumer,
				info.NumAckPending, info.NumRedelivered, info.NumWaiting)
		} else {
			b.WriteString("consumer snapshot unavailable\n")
		}
	}
	if d.kv != nil && d.invocationID != "" {
		if doc, inv, ok := procDocForInvocation(d.kv, d.invocationID); ok {
			fmt.Fprintf(&b, "invocation %s phase=%s attempt=%d "+
				"deadline_ms=%d settlement_authorized=%v "+
				"ack_intent_bytes=%d ack_evidence_bytes=%d\n",
				d.invocationID, inv.Phase, inv.Attempt,
				inv.DeadlineMillis, doc.SettlementAuthorized,
				len(doc.AckIntent), len(doc.AckEvidence))
		} else {
			fmt.Fprintf(&b, "invocation %s not found in KV\n",
				d.invocationID)
		}
	}
	for _, p := range d.workers {
		err, finished := p.result()
		status := "running"
		if finished {
			status = fmt.Sprintf("exited err=%v", err)
		}
		readyMarker := "absent"
		if _, statErr := os.Stat(p.ready); statErr == nil {
			readyMarker = "present"
		}
		fmt.Fprintf(&b, "worker %s pid=%d status=%s readyMarker=%s "+
			"logTail:\n%s\n", p.nodeID, p.cmd.Process.Pid, status,
			readyMarker, tailString(p.logs.String(), 4096))
	}
	return b.String()
}

// procConsumerSnapshot reads the durable consumer's redelivery counters
// without failing the test, for use inside diagnostics.
func procConsumerSnapshot(
	adm *admin, res *resources,
) (*jetstream.ConsumerInfo, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	stream, err := adm.js.Stream(ctx, res.stream)
	if err != nil {
		return nil, false
	}
	consumer, err := stream.Consumer(ctx, res.group)
	if err != nil {
		return nil, false
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return nil, false
	}
	return info, true
}

func procDeliveryCounters(adm *admin, res *resources) string {
	info, ok := procConsumerSnapshot(adm, res)
	if !ok {
		return "jetstream=unavailable"
	}
	return fmt.Sprintf("deliveredConsumer=%d numRedelivered=%d ackWait=%s",
		info.Delivered.Consumer, info.NumRedelivered, info.Config.AckWait)
}

func waitForProcInvocation(
	t *testing.T, kv jetstream.KeyValue, invocationID, what string,
	timeout time.Duration, match func(procInvocation) bool,
	diag procDiagContext,
) (procDoc, procInvocation) {
	t.Helper()
	last := "not found"
	deadline := time.Now().Add(timeout)
	for {
		doc, inv, ok := procDocForInvocation(kv, invocationID)
		if !ok {
			last = "not found"
		} else {
			last = fmt.Sprintf("phase=%s attempt=%d deadline_ms=%d",
				inv.Phase, inv.Attempt, inv.DeadlineMillis)
			if match(inv) {
				return doc, inv
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s; "+
				"last invocation state for %s: %s; diagnostics:\n%s",
				timeout, what, invocationID, last, diag.snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func waitForProcSettlement(
	t *testing.T, kv jetstream.KeyValue, firstID, secondID string,
	diag procDiagContext,
) procDoc {
	t.Helper()
	deadline := time.Now().Add(settleTimeout)
	for {
		doc, first, ok := procDocForInvocation(kv, firstID)
		if ok && doc.SettlementAuthorized && len(doc.AckEvidence) > 0 {
			if second, present := doc.Invocations[secondID]; present &&
				first.Phase == "complete" &&
				second.Phase == "complete" {
				return doc
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for the "+
				"SIGKILL-recovered delivery to settle terminally; "+
				"diagnostics:\n%s", settleTimeout, diag.snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitForProcInvocationSettlement waits until the delivery carrying
// invocationID completed terminally with durable settlement authorization and
// acknowledgment evidence, and reports the full diagnostics snapshot on
// timeout instead of failing only on the generic wait.
func waitForProcInvocationSettlement(
	t *testing.T, kv jetstream.KeyValue, invocationID, what string,
	diag procDiagContext,
) procDoc {
	t.Helper()
	deadline := time.Now().Add(settleTimeout)
	for {
		doc, inv, ok := procDocForInvocation(kv, invocationID)
		if ok && inv.Phase == "complete" && doc.SettlementAuthorized &&
			len(doc.AckEvidence) > 0 {
			return doc
		}
		if time.Now().After(deadline) {
			last := "not found"
			if ok {
				last = fmt.Sprintf(
					"phase=%s attempt=%d settlement_authorized=%v "+
						"ack_evidence_bytes=%d",
					inv.Phase, inv.Attempt, doc.SettlementAuthorized,
					len(doc.AckEvidence))
			}
			t.Fatalf("timed out after %s waiting for %s; "+
				"last invocation state for %s: %s; diagnostics:\n%s",
				settleTimeout, what, invocationID, last, diag.snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// executingWorker identifies which candidate process is executing the
// blocked handler.first invocation. The pull consumer delivers the
// message to exactly one process, and only that process logs the
// handler.first matched-event line (at attempt 1) before dispatching to
// the gate, so the captured worker logs name the executor uniquely while
// the handler is held.
func executingWorker(
	t *testing.T, candidates ...*actualWorker,
) *actualWorker {
	t.Helper()
	deadline := time.Now().Add(settleTimeout)
	for {
		var matched []*actualWorker
		for _, p := range candidates {
			for _, line := range strings.Split(
				p.logs.String(), "\n") {
				if strings.Contains(line,
					"App rule: matched event") &&
					strings.Contains(line, "handler.first") &&
					strings.Contains(line, "handler_attempt=1") {
					matched = append(matched, p)
					break
				}
			}
		}
		switch len(matched) {
		case 1:
			return matched[0]
		case 0:
		default:
			names := make([]string, 0, len(matched))
			for _, p := range matched {
				names = append(names, p.nodeID)
			}
			t.Fatalf("multiple workers claim handler.first attempt 1: "+
				"%v, want exactly one executor", names)
		}
		if time.Now().After(deadline) {
			for _, p := range candidates {
				t.Logf("worker %s (pid %d) log tail:\n%s",
					p.nodeID, p.cmd.Process.Pid,
					tailString(p.logs.String(), 8192))
			}
			t.Fatalf("no worker logged the handler.first matched "+
				"event within %s", settleTimeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func tailString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[len(s)-max:]
}

// removeNodeContainers force-removes containers carrying exactly the given
// node's relay.node_id label. After SIGKILL the dead worker cannot discard
// its execution containers, so the test removes only that dead node's
// orphans, which also closes the orphaned gated HTTP request.
func removeNodeContainers(t *testing.T, nodeID string) {
	t.Helper()
	cli, err := client.New(client.FromEnv)
	if err != nil {
		t.Logf("orphan container cleanup for node %s: %v", nodeID, err)
		return
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	list, err := cli.ContainerList(ctx,
		client.ContainerListOptions{All: true})
	if err != nil {
		t.Logf("orphan container list for node %s: %v", nodeID, err)
		return
	}
	removed := 0
	for _, item := range list.Items {
		if item.Labels["relay.node_id"] != nodeID {
			continue
		}
		if _, err := cli.ContainerRemove(ctx, item.ID,
			client.ContainerRemoveOptions{Force: true}); err != nil &&
			!cerrdefs.IsNotFound(err) {
			t.Logf("orphan container %s for node %s: %v",
				item.ID, nodeID, err)
			continue
		}
		removed++
	}
	t.Logf("removed %d orphan container(s) for killed node %s "+
		"(listed %d containers total)", removed, nodeID, len(list.Items))
}

// TestWorkerNATSActualProcessSIGKILLRecovery proves abrupt-termination
// recovery across two real worker processes sharing one durable consumer:
//
//   - Given: both workers are ready in separate processes and handler.first
//     is blocked mid-execution (claimed attempt 1) at the callback gate.
//   - When: the executing process is SIGKILLed, the survivor receives the
//     redelivery but the persisted claim refuses a duplicate execution of
//     handler.first (same attempt, same claim), while the independent
//     handler.second completes on that same redelivery.
//   - Then: once the claim-protection horizon expires, the survivor
//     reclaims handler.first as attempt 2, finishes it, and the delivery
//     settles terminally with durable evidence and no pending ACK.
func TestWorkerNATSActualProcessSIGKILLRecovery(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	dsn := testutil.NewStateDSN(t)
	gate := newGatedCallback(t)
	appName := writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_FIRST: %q
  CALLBACK_SECOND: %q
events:
  - handler: handler.first
    timeout: 30s
    retries: 3
    pattern:
      recordType: [INSERT]
      tableName: [users]
  - handler: handler.second
    timeout: 30s
    retries: 3
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, gate.url+"/first", gate.url+"/second"),
		map[string]string{"handler.js": `async function call(url, event) {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
}

export async function first(event) {
  await call(process.env.CALLBACK_FIRST, event);
}
export async function second(event) {
  await call(process.env.CALLBACK_SECOND, event);
}
`})
	firstID := appName + "/handler.first"
	secondID := appName + "/handler.second"

	// Given: two separate ready worker processes share the consumer.
	workerA := startActualWorker(t, res, dsn, uniqueName(t, "e2e_kill_a"))
	workerB := startActualWorker(t, res, dsn, uniqueName(t, "e2e_kill_b"))

	// Failure diagnostics run while the worker fixture teardowns are still
	// pending (cleanups are LIFO): the workers are still un-stopped, the
	// gate still counts executions, and the stream/KV still exist. It only
	// logs, and only on failure.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		diag := procDiagContext{
			adm: adm, res: res, kv: res.kv, invocationID: firstID,
			workers: []*actualWorker{workerA, workerB},
		}
		t.Logf("failure diagnostics (gate counts %v):\n%s",
			gate.countsSnapshot(), diag.snapshot())
	})

	email := publish(t, adm, res.subject)
	origin := time.Now()
	secondCallbackSeen := waitFirstEntryRecordingSecond(t, gate, email, settleTimeout,
		procDiagContext{
			adm: adm, res: res, kv: res.kv, invocationID: firstID,
			workers: []*actualWorker{workerA, workerB},
		}, workerA, workerB)
	executor := executingWorker(t, workerA, workerB)
	survivor := workerB
	if executor == workerB {
		survivor = workerA
	}
	t.Logf("handler.first attempt 1 executing under node %s (pid %d); "+
		"survivor node %s (pid %d)",
		executor.nodeID, executor.cmd.Process.Pid,
		survivor.nodeID, survivor.cmd.Process.Pid)
	diagSurvivor := procDiagContext{
		adm: adm, res: res, kv: res.kv, invocationID: firstID,
		workers: []*actualWorker{survivor},
	}

	diagBoth := procDiagContext{
		adm: adm, res: res, kv: res.kv, invocationID: firstID,
		workers: []*actualWorker{workerA, workerB},
	}
	_, claim1 := waitForProcInvocation(t, res.kv, firstID,
		"attempt 1 of handler.first to be claimed and running",
		settleTimeout, func(inv procInvocation) bool {
			return inv.Phase == "running" && inv.Attempt == 1 &&
				inv.Token != "" && inv.DeadlineMillis > 0
		}, diagBoth)
	t.Logf("claim 1: attempt=%d deadline=%s tokenRecorded=%v",
		claim1.Attempt,
		time.UnixMilli(claim1.DeadlineMillis).UTC().Format(time.RFC3339),
		claim1.Token != "")
	t.Logf("elapsed=%s event=claim delivery=ackPending:%d %s",
		time.Since(origin), ackPending(t, adm, res),
		procDeliveryCounters(adm, res))

	// Prove the sibling invocation completed before killing the worker. The
	// first callback remains gate-held, so this does not allow settlement.
	if !secondCallbackSeen {
		waitGatedEntry(t, gate, "second", email, settleTimeout,
			diagBoth, workerA, workerB)
	}
	_, secondBeforeKill := waitForProcInvocation(t, res.kv, secondID,
		"handler.second to complete before SIGKILL", settleTimeout,
		func(inv procInvocation) bool { return inv.Phase == "complete" },
		diagBoth)
	secondDoc, _, ok := procDocForInvocation(res.kv, secondID)
	if !ok || secondDoc.SettlementAuthorized {
		t.Fatalf("delivery settled before SIGKILL: found=%v authorized=%v",
			ok, secondDoc.SettlementAuthorized)
	}
	if pending := ackPending(t, adm, res); pending != 1 {
		t.Fatalf("ack pending before SIGKILL = %d, want 1", pending)
	}
	t.Logf("elapsed=%s event=sibling-complete secondPhase=%s delivery=ackPending:1 settlementAuthorized=false",
		time.Since(origin), secondBeforeKill.Phase)

	// When: the executing process dies abruptly mid-handler.
	if err := executor.kill(); err != nil {
		t.Fatalf("SIGKILL executing worker %s: %v", executor.nodeID, err)
	}
	t.Logf("elapsed=%s event=kill delivery=ackPending:%d",
		time.Since(origin), ackPending(t, adm, res))
	cleanupExecutor := sync.OnceFunc(func() {
		removeNodeContainers(t, executor.nodeID)
	})
	t.Cleanup(cleanupExecutor)
	if err, finished := survivor.result(); finished {
		t.Fatalf("survivor %s exited with the killed worker: %v\n%s",
			survivor.nodeID, err, tailString(survivor.logs.String(), 8192))
	}
	cleanupExecutor()

	// Claim protection: the survivor's redelivery must refuse to execute
	// handler.first again while attempt 1's deadline is active. The sibling
	// invocation is already complete and must remain so.
	testutil.WaitFor(t, settleTimeout,
		"the survivor to refuse the protected reclaim", func() bool {
			for _, line := range strings.Split(
				survivor.logs.String(), "\n") {
				if strings.Contains(line,
					"not eligible for event (running or waiting for retry)") &&
					strings.Contains(line, "handler.first") &&
					strings.Contains(line, "handler_attempt=1") {
					return true
				}
			}
			return false
		})
	_, held := waitForProcInvocation(t, res.kv, firstID,
		"attempt 1 to remain claimed after the protected redelivery",
		operationTimeout, func(inv procInvocation) bool {
			return inv.Phase == "running" && inv.Attempt == 1 &&
				inv.Token == claim1.Token
		}, diagSurvivor)
	if pending := ackPending(t, adm, res); pending != 1 {
		t.Fatalf("ack pending after protected redelivery = %d, want 1 "+
			"(delivery must stay pending while handler.first is protected)",
			pending)
	}
	secondProtectedDoc, secondProtected, secondFound :=
		procDocForInvocation(res.kv, secondID)
	if !secondFound || secondProtected.Phase != "complete" ||
		secondProtectedDoc.SettlementAuthorized ||
		len(secondProtectedDoc.AckEvidence) != 0 {
		t.Fatalf("protected redelivery state: secondFound=%v "+
			"secondPhase=%s settlementAuthorized=%v ackEvidenceBytes=%d",
			secondFound, secondProtected.Phase,
			secondProtectedDoc.SettlementAuthorized,
			len(secondProtectedDoc.AckEvidence))
	}
	t.Logf("elapsed=%s event=protected-redelivery firstAttempt=%d sameToken=%v secondPhase=%s delivery=ackPending:%d settlementAuthorized=%v ackEvidenceBytes=%d %s",
		time.Since(origin), held.Attempt, held.Token == claim1.Token,
		secondProtected.Phase, ackPending(t, adm, res),
		secondProtectedDoc.SettlementAuthorized,
		len(secondProtectedDoc.AckEvidence), procDeliveryCounters(adm, res))

	// Keep checking the durable claim through its recorded protection
	// deadline. The callback count makes an accidental duplicate execution
	// observable even if the KV snapshot is updated immediately afterward.
	claimDeadline := time.UnixMilli(claim1.DeadlineMillis)
	for time.Now().Before(claimDeadline) {
		_, current, found := procDocForInvocation(res.kv, firstID)
		if !found || current.Phase != "running" ||
			current.Attempt != 1 || current.Token != claim1.Token {
			t.Fatalf("first claim changed before recorded deadline %s: "+
				"found=%v phase=%s attempt=%d",
				claimDeadline.UTC().Format(time.RFC3339),
				found, current.Phase, current.Attempt)
		}
		if counts := gate.countsSnapshot(); counts["first"] != 1 {
			t.Fatalf("first callback executions before recorded deadline = %v, want 1",
				counts["first"])
		}
		time.Sleep(min(250*time.Millisecond, time.Until(claimDeadline)))
	}
	if pending := ackPending(t, adm, res); pending != 1 {
		t.Fatalf("ack pending at recorded first-claim deadline = %d, want 1",
			pending)
	}
	t.Logf("elapsed=%s event=claim-deadline firstAttempt=1 firstCallbacks=%d delivery=ackPending:%d %s",
		time.Since(origin), gate.countsSnapshot()["first"],
		ackPending(t, adm, res), procDeliveryCounters(adm, res))

	// Recovery: after the persisted deadline and the next redelivery, the
	// survivor reclaims handler.first as attempt 2 and blocks at the gate
	// again, holding the invocation running for observation.
	waitGatedEntry(t, gate, "first", email, recoveryTimeout,
		diagSurvivor, survivor)
	_, claim2 := waitForProcInvocation(t, res.kv, firstID,
		"attempt 2 of handler.first to be claimed by the survivor",
		settleTimeout, func(inv procInvocation) bool {
			return inv.Phase == "running" && inv.Attempt == 2 &&
				inv.Token != "" && inv.Token != claim1.Token
		}, diagSurvivor)
	t.Logf("elapsed=%s event=attempt2 attempt=%d tokenChanged=%v deadline=%s ackPending=%d %s",
		time.Since(origin),
		claim2.Attempt, claim2.Token != claim1.Token,
		time.UnixMilli(claim2.DeadlineMillis).UTC().Format(time.RFC3339),
		ackPending(t, adm, res),
		procDeliveryCounters(adm, res))
	if pending := ackPending(t, adm, res); pending != 1 {
		t.Fatalf("ack pending during recovery attempt = %d, want 1", pending)
	}

	// Then: releasing the recovery attempt lets the survivor finish both
	// handlers and settle the delivery terminally.
	gate.releaseFirst(2)
	settled := waitForProcSettlement(t, res.kv, firstID, secondID,
		diagSurvivor)
	if !settled.SettlementAuthorized || len(settled.AckEvidence) == 0 {
		t.Fatalf("recovered delivery settled without durable evidence: "+
			"authorized=%v ackEvidenceBytes=%d firstPhase=%s "+
			"secondPhase=%s", settled.SettlementAuthorized,
			len(settled.AckEvidence),
			settled.Invocations[firstID].Phase,
			settled.Invocations[secondID].Phase)
	}
	t.Logf("elapsed=%s event=settled settlementAuthorized=%v ackEvidenceBytes=%d delivery=ackPending:%d %s",
		time.Since(origin), settled.SettlementAuthorized,
		len(settled.AckEvidence), ackPending(t, adm, res),
		procDeliveryCounters(adm, res))
	testutil.WaitFor(t, operationTimeout,
		"the recovered delivery acknowledgment", func() bool {
			return ackPending(t, adm, res) == 0
		})
	t.Logf("elapsed=%s event=ack-confirmed delivery=ackPending:%d %s",
		time.Since(origin), ackPending(t, adm, res),
		procDeliveryCounters(adm, res))
	select {
	case got := <-gate.entered:
		t.Fatalf("unexpected extra handler execution after settlement: %+v",
			got)
	case <-time.After(2 * time.Second):
	}
	if counts := gate.countsSnapshot(); counts["first"] != 2 ||
		counts["second"] != 1 {
		t.Fatalf("handler executions = counts %v, want first=2 second=1",
			counts)
	}
	if err := executor.stop(); err != nil {
		t.Fatalf("killed worker cleanup: %v", err)
	}
	if err := survivor.stop(); err != nil {
		t.Fatalf("stop survivor %s: %v\n%s",
			survivor.nodeID, err, tailString(survivor.logs.String(), 8192))
	}
}
