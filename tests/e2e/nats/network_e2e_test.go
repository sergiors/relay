//go:build e2e && nats && linux

package nats_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/testutil"
	"relay/internal/worker"
)

func TestWorkerNATSRecoversFromNetworkInterruption(t *testing.T) {
	requireWorkerPaths(t)
	_ = testutil.RequireDocker(t)
	adm := requireAdmin(t)
	res := provision(t, adm)
	proxy := startNATSProxy(t, testutil.RequireEnv(t, "TEST_NATS_URI"))
	gate := newGatedCallback(t)
	appName := writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_FIRST: %q
  CALLBACK_SECOND: %q
events:
  - handler: handler.recovery
    pattern:
      recordType: [INSERT]
      tableName: [recovery]
  - handler: handler.inflight
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, gate.url+"/first", gate.url+"/second"), map[string]string{"handler.js": `async function call(url, event) {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
}

export async function recovery(event) {
  await call(process.env.CALLBACK_FIRST, event);
}

export async function inflight(event) {
  await call(process.env.CALLBACK_FIRST, event);
  await call(process.env.CALLBACK_SECOND, event);
}
`})
	recoveryID := appName + "/handler.recovery"
	inflightID := appName + "/handler.inflight"
	workerProc := startActualWorkerWithEnv(t, res, testutil.NewStateDSN(t),
		uniqueName(t, "e2e_net_node"),
		map[string]string{"NATS_URI": proxy.uri})
	diagRecovery := procDiagContext{
		adm: adm, res: res, kv: res.kv, invocationID: recoveryID,
		proxy: proxy, workers: []*actualWorker{workerProc},
	}
	diagInflight := procDiagContext{
		adm: adm, res: res, kv: res.kv, invocationID: inflightID,
		proxy: proxy, workers: []*actualWorker{workerProc},
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("failure diagnostics (gate counts %v):\nrecovery:\n%s\n"+
				"inflight:\n%s", gate.countsSnapshot(),
				diagRecovery.snapshot(), diagInflight.snapshot())
		}
		// Release any handler still held at the gate so worker teardown
		// cannot wait on the failing scenario's synchronization point.
		gate.close()
	})

	waitProxyState(t, proxy, "the worker TCP connection through the NATS proxy",
		operationTimeout, func(state natsProxyState) bool {
			return state.Established >= 1 && state.Active >= 1
		}, diagRecovery)

	// Recovery from a fully interrupted transport: no event is acquired while
	// the worker is disconnected, and the publish survives until reconnection.
	proxy.disable()
	waitActualNotReady(t, workerProc, diagRecovery)
	waitProxyState(t, proxy, "every NATS proxy connection to close",
		operationTimeout, func(state natsProxyState) bool {
			return !state.Enabled && state.Active == 0 && state.OpenSockets == 0
		}, diagRecovery)
	recoveryEmail := publishOnTable(t, adm, res.subject, "recovery")
	waitForPendingMessage(t, adm, res, 1, diagRecovery)
	requireNoInvocationState(t, res.kv)

	proxy.enable()
	waitActualReady(t, workerProc, diagRecovery)
	waitProxyState(t, proxy, "a new worker TCP connection through the NATS proxy",
		operationTimeout, func(state natsProxyState) bool {
			return state.Enabled && state.Active >= 1 && state.Established >= 2
		}, diagRecovery)
	waitGatedEntry(t, gate, "first", recoveryEmail, settleTimeout,
		diagRecovery, workerProc)
	gate.releaseFirst(1)
	waitForProcInvocationSettlement(t, res.kv, recoveryID,
		"the disconnected delivery to execute and settle after reconnection",
		diagRecovery)
	waitNoPendingAck(t, adm, res, diagRecovery)

	// In-flight connection loss: the handler is claimed and running when the
	// proxy drops its actual TCP connection. Releasing the handler while still
	// disconnected must retain the running claim and leave the delivery pending
	// with no fabricated settlement; only reconnection completes and ACKs it.
	inflightEmail := publish(t, adm, res.subject)
	waitGatedEntry(t, gate, "first", inflightEmail, settleTimeout,
		diagInflight, workerProc)
	_, claim := waitForProcInvocation(t, res.kv, inflightID,
		"attempt 1 of handler.inflight to be claimed and running",
		settleTimeout, func(inv procInvocation) bool {
			return inv.Phase == "running" && inv.Attempt == 1 &&
				inv.Token != "" && inv.DeadlineMillis > 0
		}, diagInflight)

	proxy.disable()
	waitActualNotReady(t, workerProc, diagInflight)
	waitProxyState(t, proxy, "every NATS proxy connection to close",
		operationTimeout, func(state natsProxyState) bool {
			return !state.Enabled && state.Active == 0 && state.OpenSockets == 0
		}, diagInflight)
	_, retained := waitForProcInvocation(t, res.kv, inflightID,
		"the running claim to stay durable while the transport is lost",
		operationTimeout, func(inv procInvocation) bool {
			return inv.Phase == "running" && inv.Attempt == claim.Attempt &&
				inv.Token == claim.Token &&
				inv.DeadlineMillis == claim.DeadlineMillis
		}, diagInflight)

	gate.releaseFirst(2)
	waitGatedEntry(t, gate, "second", inflightEmail, operationTimeout,
		diagInflight, workerProc)
	requirePendingAckCount(t, adm, res, 1, diagInflight)
	requireRetainedProcInvocation(t, res.kv, inflightID, retained, diagInflight)

	proxy.enable()
	waitActualReady(t, workerProc, diagInflight)
	waitProxyState(t, proxy, "a new worker TCP connection through the NATS proxy",
		operationTimeout, func(state natsProxyState) bool {
			return state.Enabled && state.Active >= 1 && state.Established >= 3
		}, diagInflight)
	waitForProcInvocationSettlement(t, res.kv, inflightID,
		"the in-flight interrupted delivery to settle terminally after "+
			"reconnection", diagInflight)
	waitNoPendingAck(t, adm, res, diagInflight)

	select {
	case got := <-gate.entered:
		t.Fatalf("unexpected extra handler execution after settlement: %+v\n%s",
			got, diagInflight.snapshot())
	case <-time.After(2 * time.Second):
	}
	if counts := gate.countsSnapshot(); counts["first"] != 2 ||
		counts["second"] != 1 {
		t.Fatalf("handler executions = counts %v, want first=2 second=1",
			counts)
	}
	if err := workerProc.stop(); err != nil {
		t.Fatalf("stop worker %s: %v\n%s", workerProc.nodeID, err,
			tailString(workerProc.logs.String(), 8192))
	}
}

type natsProxyState struct {
	Enabled      bool
	Active       int
	OpenSockets  int
	Accepted     int
	Established  int
	Rejected     int
	DialFailures int
}

type natsTCPProxy struct {
	listener net.Listener
	target   string
	uri      string

	mu           sync.Mutex
	enabled      bool
	conns        map[net.Conn]struct{}
	active       int
	accepted     int
	established  int
	rejected     int
	dialFailures int

	acceptDone chan struct{}
	wg         sync.WaitGroup
	closeOnce  sync.Once
}

func startNATSProxy(t *testing.T, targetURI string) *natsTCPProxy {
	t.Helper()
	target, err := url.Parse(targetURI)
	if err != nil {
		t.Fatalf("parse NATS URI: %v", err)
	}
	host := target.Host
	if _, _, err := net.SplitHostPort(host); err != nil {
		host = net.JoinHostPort(host, "4222")
	}
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen for NATS proxy: %v", err)
	}
	proxy := &natsTCPProxy{
		listener:   listener,
		target:     host,
		enabled:    true,
		conns:      make(map[net.Conn]struct{}),
		uri:        "nats://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)),
		acceptDone: make(chan struct{}),
	}
	t.Cleanup(func() { proxy.close() })
	go proxy.accept()
	return proxy
}

func (p *natsTCPProxy) accept() {
	defer close(p.acceptDone)
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		p.accepted++
		if !p.enabled {
			p.rejected++
			p.mu.Unlock()
			_ = client.Close()
			continue
		}
		p.conns[client] = struct{}{}
		p.mu.Unlock()
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.forward(client)
		}()
	}
}

func (p *natsTCPProxy) forward(client net.Conn) {
	defer func() {
		_ = client.Close()
		p.removeConn(client)
	}()
	upstream, err := net.DialTimeout("tcp", p.target, 5*time.Second)
	if err != nil {
		p.mu.Lock()
		p.dialFailures++
		p.mu.Unlock()
		return
	}
	p.mu.Lock()
	if !p.enabled {
		p.mu.Unlock()
		_ = upstream.Close()
		return
	}
	p.conns[upstream] = struct{}{}
	p.active++
	p.established++
	p.mu.Unlock()
	defer func() {
		_ = upstream.Close()
		p.mu.Lock()
		delete(p.conns, upstream)
		p.active--
		p.mu.Unlock()
	}()
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(upstream, client); done <- struct{}{} }()
	go func() { _, _ = io.Copy(client, upstream); done <- struct{}{} }()
	<-done
	_ = client.Close()
	_ = upstream.Close()
	<-done
}

func (p *natsTCPProxy) removeConn(conn net.Conn) {
	p.mu.Lock()
	delete(p.conns, conn)
	p.mu.Unlock()
}

func (p *natsTCPProxy) disable() {
	p.mu.Lock()
	p.enabled = false
	conns := make([]net.Conn, 0, len(p.conns))
	for conn := range p.conns {
		conns = append(conns, conn)
	}
	p.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (p *natsTCPProxy) enable() {
	p.mu.Lock()
	p.enabled = true
	p.mu.Unlock()
}

func (p *natsTCPProxy) close() {
	p.closeOnce.Do(func() {
		p.disable()
		_ = p.listener.Close()
		<-p.acceptDone
		p.wg.Wait()
	})
}

func (p *natsTCPProxy) state() natsProxyState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return natsProxyState{
		Enabled:      p.enabled,
		Active:       p.active,
		OpenSockets:  len(p.conns),
		Accepted:     p.accepted,
		Established:  p.established,
		Rejected:     p.rejected,
		DialFailures: p.dialFailures,
	}
}

func (p *natsTCPProxy) snapshot() string {
	state := p.state()
	return fmt.Sprintf(
		"uri=%s target=%s enabled=%v active=%d openSockets=%d accepted=%d "+
			"established=%d rejectedWhileDisabled=%d dialFailures=%d",
		p.uri, p.target, state.Enabled, state.Active, state.OpenSockets,
		state.Accepted, state.Established, state.Rejected, state.DialFailures)
}

func waitProxyState(
	t *testing.T, proxy *natsTCPProxy, what string, timeout time.Duration,
	match func(natsProxyState) bool, diag procDiagContext,
) natsProxyState {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		state := proxy.state()
		if match(state) {
			return state
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s; last proxy state "+
				"%+v; diagnostics:\n%s", timeout, what, state, diag.snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func publishOnTable(
	t *testing.T, adm *admin, subject, tableName string,
) string {
	t.Helper()
	email := fmt.Sprintf("e2e-%d@example.com", time.Now().UnixNano())
	publishPayload(t, adm, subject, fmt.Sprintf(
		`{"recordType":"INSERT","tableName":%q,"newImage":{"email":%q}}`,
		tableName, email))
	return email
}

func waitActualReady(
	t *testing.T, proc *actualWorker, diag procDiagContext,
) {
	t.Helper()
	deadline := time.Now().Add(operationTimeout)
	last := "unobserved"
	for {
		if err, finished := proc.result(); finished {
			t.Fatalf("worker %s exited before readiness recovered: %v\n%s",
				proc.nodeID, err, diag.snapshot())
		}
		ready, reason, err := worker.CheckReady(t.Context(), proc.socketPath())
		last = fmt.Sprintf("ready=%v reason=%q err=%v", ready, reason, err)
		if ready {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for worker readiness to "+
				"recover; last readiness %s; diagnostics:\n%s",
				operationTimeout, last, diag.snapshot())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func waitActualNotReady(
	t *testing.T, proc *actualWorker, diag procDiagContext,
) {
	t.Helper()
	deadline := time.Now().Add(operationTimeout)
	last := "unobserved"
	for {
		if err, finished := proc.result(); finished {
			t.Fatalf("worker %s exited before readiness dropped: %v\n%s",
				proc.nodeID, err, diag.snapshot())
		}
		ready, reason, err := worker.CheckReady(t.Context(), proc.socketPath())
		last = fmt.Sprintf("ready=%v reason=%q err=%v", ready, reason, err)
		if !ready && (err == nil || errors.Is(err, worker.ErrNotReady)) {
			t.Logf("worker %s not ready: reason=%q", proc.nodeID, reason)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for worker readiness to "+
				"drop during NATS interruption; last readiness %s; "+
				"diagnostics:\n%s", operationTimeout, last, diag.snapshot())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func waitForPendingMessage(
	t *testing.T, adm *admin, res *resources, want int,
	diag procDiagContext,
) {
	t.Helper()
	deadline := time.Now().Add(operationTimeout)
	last := "unobserved"
	for {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		stream, err := adm.js.Stream(ctx, res.stream)
		var msgs uint64
		var pending int
		if err == nil {
			info, infoErr := stream.Info(ctx)
			if infoErr != nil {
				err = infoErr
			} else {
				msgs = info.State.Msgs
			}
		}
		if err == nil {
			consumer, consumerErr := stream.Consumer(ctx, res.group)
			if consumerErr != nil {
				err = consumerErr
			} else {
				info, infoErr := consumer.Info(ctx)
				if infoErr != nil {
					err = infoErr
				} else {
					pending = info.NumAckPending
				}
			}
		}
		cancel()
		if err == nil && msgs == uint64(want) && pending == 0 {
			return
		}
		if err != nil {
			last = fmt.Sprintf("query error: %v", err)
		} else {
			last = fmt.Sprintf("stream_msgs=%d ack_pending=%d", msgs, pending)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %d disconnected "+
				"event(s) to remain pending and unsettled; last %s; "+
				"diagnostics:\n%s", operationTimeout, want, last,
				diag.snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func requireNoInvocationState(t *testing.T, kv jetstream.KeyValue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	keys, err := kv.Keys(ctx)
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		return
	}
	if err != nil {
		t.Fatalf("read invocation-state keys: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("disconnected delivery fabricated invocation state: %v", keys)
	}
}

func waitNoPendingAck(
	t *testing.T, adm *admin, res *resources, diag procDiagContext,
) {
	t.Helper()
	deadline := time.Now().Add(operationTimeout)
	last := "unavailable"
	for {
		info, ok := procConsumerSnapshot(adm, res)
		if ok {
			last = strconv.Itoa(info.NumAckPending)
			if info.NumAckPending == 0 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for durable NATS "+
				"acknowledgment; last ackPending=%s; diagnostics:\n%s",
				operationTimeout, last, diag.snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func requirePendingAckCount(
	t *testing.T, adm *admin, res *resources, want int, diag procDiagContext,
) {
	t.Helper()
	info, ok := procConsumerSnapshot(adm, res)
	if !ok {
		t.Fatalf("consumer snapshot unavailable; diagnostics:\n%s",
			diag.snapshot())
	}
	if info.NumAckPending != want {
		t.Fatalf("ack pending during transport interruption = %d, want %d; "+
			"diagnostics:\n%s", info.NumAckPending, want, diag.snapshot())
	}
}

func requireRetainedProcInvocation(
	t *testing.T, kv jetstream.KeyValue, invocationID string,
	want procInvocation, diag procDiagContext,
) {
	t.Helper()
	doc, inv, ok := procDocForInvocation(kv, invocationID)
	if !ok {
		t.Fatalf("invocation state disappeared while the delivery was "+
			"disconnected; diagnostics:\n%s", diag.snapshot())
	}
	if inv.Phase != "running" || inv.Attempt != want.Attempt ||
		inv.Token != want.Token || inv.DeadlineMillis != want.DeadlineMillis {
		t.Fatalf("invocation claim changed while disconnected: got "+
			"phase=%s attempt=%d deadline_ms=%d sameToken=%v, want "+
			"phase=running attempt=%d deadline_ms=%d token preserved; "+
			"diagnostics:\n%s", inv.Phase, inv.Attempt,
			inv.DeadlineMillis, inv.Token == want.Token, want.Attempt,
			want.DeadlineMillis, diag.snapshot())
	}
	if doc.SettlementAuthorized || len(doc.AckIntent) > 0 ||
		len(doc.AckEvidence) > 0 {
		t.Fatalf("disconnected delivery fabricated settlement state: "+
			"settlement_authorized=%v ack_intent_bytes=%d "+
			"ack_evidence_bytes=%d; diagnostics:\n%s",
			doc.SettlementAuthorized, len(doc.AckIntent),
			len(doc.AckEvidence), diag.snapshot())
	}
}
