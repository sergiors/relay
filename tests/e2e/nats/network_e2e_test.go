//go:build e2e && nats && linux

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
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
	env := workerEnv(t, res, testutil.NewStateDSN(t), uniqueName(t, "e2e_net_node"))
	env["NATS_URI"] = proxy.uri

	gate := newNetworkCallbackGate(t)
	writeTemplateApp(t, fmt.Sprintf(`runtime: nodejs24.x
env:
  CALLBACK_URL: %q
events:
  - handler: handler.handler
    pattern:
      recordType: [INSERT]
      tableName: [users]
`, gate.url), map[string]string{"handler.js": `export async function handler(event) {
  const response = await fetch(process.env.CALLBACK_URL, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!response.ok) throw new Error("callback failed: " + response.status);
  const completed = await fetch(process.env.CALLBACK_URL.replace("/event", "/completed"), {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email: event.newImage.email }),
  });
  if (!completed.ok) throw new Error("completion callback failed: " + completed.status);
}`})

	proc := startWorker(t, env)
	waitReady(t, proc)

	proxy.disable()
	waitNotReady(t, proc)
	disconnectedEmail := publish(t, adm, res.subject)
	waitForPendingMessage(t, adm, res, 1)
	requireNoInvocationState(t, res.kv)

	proxy.enable()
	waitReady(t, proc)
	waitCallback(t, gate.entered, disconnectedEmail, proc)
	gate.release <- struct{}{}
	waitCallbackFinished(t, gate.finished, disconnectedEmail, proc)
	waitHandlerFinished(t, gate.handlerFinished, disconnectedEmail, proc)
	waitForHandlerSettlement(t, res.kv)
	waitNoPendingAck(t, adm, res)

	gatedEmail := publish(t, adm, res.subject)
	waitCallback(t, gate.entered, gatedEmail, proc)
	proxy.disable()
	waitNotReady(t, proc)
	waitForRunningInvocation(t, res.kv)
	gate.release <- struct{}{}
	gate.release <- struct{}{}
	waitCallbackFinished(t, gate.finished, gatedEmail, proc)
	waitHandlerFinished(t, gate.handlerFinished, gatedEmail, proc)
	waitForPendingAck(t, adm, res)
	requireRunningInvocation(t, res.kv)
	proxy.enable()
	waitReady(t, proc)
	waitForHandlerSettlement(t, res.kv)
	waitNoPendingAck(t, adm, res)
}

type natsTCPProxy struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	enabled  bool
	conns    map[net.Conn]struct{}
	uri      string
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
	proxy := &natsTCPProxy{listener: listener, target: host, enabled: true, conns: make(map[net.Conn]struct{}),
		uri: "nats://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))}
	t.Cleanup(func() { proxy.close() })
	go proxy.accept()
	return proxy
}

func (p *natsTCPProxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if !p.enabled {
			p.mu.Unlock()
			_ = client.Close()
			continue
		}
		p.conns[client] = struct{}{}
		p.mu.Unlock()
		go p.forward(client)
	}
}

func (p *natsTCPProxy) forward(client net.Conn) {
	defer func() {
		_ = client.Close()
		p.mu.Lock()
		delete(p.conns, client)
		p.mu.Unlock()
	}()
	upstream, err := net.DialTimeout("tcp", p.target, 5*time.Second)
	if err != nil {
		return
	}
	p.mu.Lock()
	if !p.enabled {
		p.mu.Unlock()
		_ = upstream.Close()
		return
	}
	p.conns[upstream] = struct{}{}
	p.mu.Unlock()
	defer func() {
		_ = upstream.Close()
		p.mu.Lock()
		delete(p.conns, upstream)
		p.mu.Unlock()
	}()
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(upstream, client); done <- struct{}{} }()
	go func() { _, _ = io.Copy(client, upstream); done <- struct{}{} }()
	<-done
}

func (p *natsTCPProxy) disable() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.enabled = false
	for conn := range p.conns {
		_ = conn.Close()
	}
}

func (p *natsTCPProxy) enable() {
	p.mu.Lock()
	p.enabled = true
	p.mu.Unlock()
}

func (p *natsTCPProxy) close() {
	p.disable()
	_ = p.listener.Close()
}

type callbackGate struct {
	url             string
	entered         chan string
	finished        chan string
	handlerFinished chan string
	release         chan struct{}
}

func newNetworkCallbackGate(t *testing.T) *callbackGate {
	t.Helper()
	gate := &callbackGate{
		entered:         make(chan string, 8),
		finished:        make(chan string, 8),
		handlerFinished: make(chan string, 8),
		release:         make(chan struct{}, 8),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/event", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Email string `json:"email"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		gate.entered <- body.Email
		select {
		case <-gate.release:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
		gate.finished <- body.Email
	})
	mux.HandleFunc("/completed", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Email string `json:"email"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		gate.handlerFinished <- body.Email
		w.WriteHeader(http.StatusNoContent)
	})
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen for callback gate: %v", err)
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})
	gate.url = "http://" + net.JoinHostPort(containerReachableHost(t), strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)) + "/event"
	return gate
}

func waitNotReady(t *testing.T, proc *workerProcess) {
	t.Helper()
	testutil.WaitFor(t, operationTimeout, "worker readiness to drop during NATS interruption", func() bool {
		ready, _, err := worker.CheckReady(t.Context(), worker.SocketPath)
		return !ready && (err == nil || errors.Is(err, worker.ErrNotReady))
	})
}

func waitCallback(t *testing.T, callbacks <-chan string, email string, proc *workerProcess) {
	t.Helper()
	select {
	case got := <-callbacks:
		if got != email {
			t.Fatalf("callback email = %q, want %q", got, email)
		}
	case <-time.After(settleTimeout):
		t.Fatalf("callback for %s did not arrive\n%s", email, proc.logs.String())
	}
}

func waitCallbackFinished(
	t *testing.T, callbacks <-chan string, email string, proc *workerProcess,
) {
	t.Helper()
	select {
	case got := <-callbacks:
		if got != email {
			t.Fatalf("finished callback email = %q, want %q", got, email)
		}
	case <-time.After(operationTimeout):
		t.Fatalf("callback for %s did not finish\n%s", email, proc.logs.String())
	}
}

func waitHandlerFinished(
	t *testing.T, callbacks <-chan string, email string, proc *workerProcess,
) {
	t.Helper()
	select {
	case got := <-callbacks:
		if got != email {
			t.Fatalf("handler completion email = %q, want %q", got, email)
		}
	case <-time.After(operationTimeout):
		t.Fatalf("handler for %s did not finish\n%s", email, proc.logs.String())
	}
}

func waitForPendingMessage(t *testing.T, adm *admin, res *resources, want int) {
	t.Helper()
	testutil.WaitFor(t, operationTimeout, "disconnected event to remain pending and unsettled", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		stream, err := adm.js.Stream(ctx, res.stream)
		if err != nil {
			return false
		}
		info, err := stream.Info(ctx)
		if err != nil || info.State.Msgs != uint64(want) || ackPending(t, adm, res) != 0 {
			return false
		}
		return true
	})
}

func waitForPendingAck(t *testing.T, adm *admin, res *resources) {
	t.Helper()
	testutil.WaitFor(t, operationTimeout, "interrupted delivery to remain unacknowledged", func() bool {
		return ackPending(t, adm, res) > 0
	})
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

func waitNoPendingAck(t *testing.T, adm *admin, res *resources) {
	t.Helper()
	testutil.WaitFor(t, operationTimeout, "durable NATS acknowledgment", func() bool {
		return ackPending(t, adm, res) == 0
	})
}

func waitForRunningInvocation(t *testing.T, kv jetstream.KeyValue) {
	t.Helper()
	testutil.WaitFor(t, settleTimeout, "handler invocation claim before recovery", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		keys, err := kv.Keys(ctx)
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return false
		}
		if err != nil {
			return false
		}
		for _, key := range keys {
			entry, err := kv.Get(ctx, key)
			if err != nil {
				continue
			}
			var doc stateDoc
			if err := json.Unmarshal(entry.Value(), &doc); err != nil {
				continue
			}
			for _, invocation := range doc.Invocations {
				if invocation.Phase == "running" {
					return true
				}
			}
		}
		return false
	})
}

func requireRunningInvocation(t *testing.T, kv jetstream.KeyValue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	keys, err := kv.Keys(ctx)
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		t.Fatal("invocation state disappeared while the delivery was pending")
	}
	if err != nil {
		t.Fatalf("read invocation-state keys: %v", err)
	}
	for _, key := range keys {
		entry, err := kv.Get(ctx, key)
		if err != nil {
			continue
		}
		var doc stateDoc
		if err := json.Unmarshal(entry.Value(), &doc); err != nil {
			continue
		}
		for _, invocation := range doc.Invocations {
			if invocation.Phase == "running" {
				return
			}
		}
	}
	t.Fatal("invocation claim was not preserved during the network interruption")
}
