//go:build integration

// Direct-process tests for the Node bootstrap's authenticated, length-prefixed
// execution channel (see internal/runtime/node/bootstrap.mjs and
// internal/runtime/protocol.go). The real embedded bootstrap runs as a child
// process on a HOST-LOCAL reserved loopback port (RELAY_EXECUTION_PORT is
// test-overridable; production pins 7000 inside isolated containers), and the
// test speaks the wire contract as the Relay client: framed hello/auth/ready
// HMAC handshake, then sequential framed invoke/result exchanges. App output is
// the child's native stdout/stderr — never protocol data — and is observed
// directly on those pipes. The python and node packages may run concurrently
// under `go test ./...`, so each child gets its OWN reserved port.
package node_test

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"relay/internal/runtime/node"
)

// Frame caps from the wire contract (payload bytes, excluding the 4-byte
// header). Hardcoded to avoid an import cycle with the Go runtime package.
const (
	channelHandshakeCap = 4 << 10  // 4 KiB
	channelRequestCap   = 8 << 20  // 8 MiB
	channelResultCap    = 1 << 20  // 1 MiB
	channelErrorCap     = 64 << 10 // 64 KiB

	bootstrapAuthContext = "relay-bootstrap-auth-v1:"
	clientAuthContext    = "relay-client-auth-v1:"
	shutdownAuthContext  = "relay-shutdown-v1:"

	// channelProtocolVersion is the version every handshake and shutdown frame
	// carries. A peer offering any other integer version is rejected, which the
	// legacy-version rejection tests pin explicitly.
	channelProtocolVersion = 2
)

// nodeProc is a live bootstrap process driven over its authenticated channel:
// invoke frames are written to the connection, result frames are read from it,
// and stdout/stderr (native app output) are collected separately.
type nodeProc struct {
	cmd      *exec.Cmd
	port     int
	secret   string
	conn     net.Conn
	seq      int
	exitDone chan struct{}
	waitErr  error

	stdoutMu sync.Mutex
	stdout   strings.Builder
	stderrMu sync.Mutex
	stderr   strings.Builder
}

// invokeResult is one result frame plus the native stdout produced while the
// invocation ran.
type invokeResult struct {
	OK        bool
	Err       string
	ErrorKind string
	Result    json.RawMessage
	Out       string
	Frame     string
}

func (r invokeResult) hasErrorText(frag string) bool { return strings.Contains(r.Err, frag) }

func (p *nodeProc) Write(b []byte) (int, error) {
	p.stderrMu.Lock()
	defer p.stderrMu.Unlock()
	_, _ = p.stderr.Write(b)
	return len(b), nil
}

func (p *nodeProc) stderrString() string {
	p.stderrMu.Lock()
	defer p.stderrMu.Unlock()
	return p.stderr.String()
}

func (p *nodeProc) stdoutLen() int {
	p.stdoutMu.Lock()
	defer p.stdoutMu.Unlock()
	return p.stdout.Len()
}

func (p *nodeProc) stdoutSince(off int) string {
	p.stdoutMu.Lock()
	defer p.stdoutMu.Unlock()
	return p.stdout.String()[off:]
}

func (p *nodeProc) stdoutString() string {
	return p.stdoutSince(0)
}

// stdoutWriter routes the copy goroutine's appends through stdoutMu — the
// same lock every stdout accessor takes — so collecting output never races
// test reads of the builder. The lock is taken per Write, not for the whole
// copy, keeping reads unblocked while output streams in.
type stdoutWriter struct{ p *nodeProc }

func (w stdoutWriter) Write(b []byte) (int, error) {
	w.p.stdoutMu.Lock()
	defer w.p.stdoutMu.Unlock()
	_, _ = w.p.stdout.Write(b)
	return len(b), nil
}

// awaitStdoutQuiet waits until the child's stdout has stopped growing (stable
// across a 30ms window) so an invocation's prints are observable right after
// its result frame, bounded by 2s. The protocol arrives on the connection
// while app output arrives on the stdout pipe; the two schedulings are not
// ordered relative to each other.
func (p *nodeProc) awaitStdoutQuiet() {
	deadline := time.Now().Add(2 * time.Second)
	last := -1
	stable := 0
	for time.Now().Before(deadline) {
		n := p.stdoutLen()
		if n == last {
			stable++
			if stable >= 2 {
				return
			}
		} else {
			stable = 0
			last = n
		}
		time.Sleep(15 * time.Millisecond)
	}
}

// closeChannel closes the authenticated connection (Relay being done).
func (p *nodeProc) closeChannel() error {
	if p.conn == nil {
		return nil
	}
	return p.conn.Close()
}

// sendShutdown writes Relay's final authenticated shutdown frame with the
// effective grace the bootstrap should use for cleanup, measured from receipt.
func (p *nodeProc) sendShutdown(t *testing.T, grace time.Duration) error {
	t.Helper()
	if p.conn == nil {
		t.Fatal("shutdown on a process without a channel")
	}
	graceMS := grace.Milliseconds()
	frame, err := json.Marshal(map[string]any{
		"type": "shutdown", "version": channelProtocolVersion, "graceMs": graceMS,
		"mac": channelChallengeMAC(
			p.secret, shutdownAuthContext, strconv.FormatInt(graceMS, 10)),
	})
	if err != nil {
		t.Fatalf("build shutdown frame: %v", err)
	}
	return channelWriteFrame(p.conn, frame)
}

// waitExit waits for the process to exit within bound and returns its error
// (nil for exit 0).
func (p *nodeProc) waitExit(t *testing.T, bound time.Duration) error {
	t.Helper()
	select {
	case <-p.exitDone:
		return p.waitErr
	case <-time.After(bound):
		t.Fatalf("bootstrap did not exit within %v; stderr:\n%s", bound, p.stderrString())
		return nil
	}
}

func appRoot(t *testing.T) string {
	t.Helper()
	root := appRootWithoutOtel(t)
	writeOTelAPIStub(t, root)
	return root
}

// appRootWithoutOtel returns the same fake in-image layout as appRoot but with
// NO @opentelemetry/api package at all: a real-OpenTelemetry test links the
// official API singleton there instead of the stub, and
// TestNodeRuntimeHandlerWithoutOtelAPIIsBestEffort pins the fully-uninstalled
// application shape where telemetry must degrade best-effort without failing
// valid handlers.
func appRootWithoutOtel(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "app"), 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(root, "relay"), 0o755); err != nil {
		t.Fatalf("mkdir relay: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "app", "package.json"), []byte(`{"type":"module"}`), 0o644); err != nil {
		t.Fatalf("write app package: %v", err)
	}
	return root
}

func writeOTelAPIStub(t *testing.T, root string) {
	t.Helper()
	dir := filepath.Join(root, "app", "node_modules", "@opentelemetry", "api")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir OTel API stub: %v", err)
	}
	write := func(name, contents string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o644); err != nil {
			t.Fatalf("write OTel API stub: %v", err)
		}
	}
	write("package.json", `{"main":"index.cjs"}`)
	write("index.cjs", `
const { AsyncLocalStorage } = require("node:async_hooks");
const root = {};
const storage = new AsyncLocalStorage();
exports.context = { active: () => storage.getStore() ?? root, with: (value, fn) => storage.run(value, fn) };
exports.propagation = { extract: (base, carrier) => Object.keys(carrier).length ? { parent: carrier.traceparent ?? "", state: carrier.tracestate ?? "", baggage: carrier.baggage ?? "" } : base };
`)
}

func writeModule(t *testing.T, root, modPath, src string) {
	t.Helper()
	path := filepath.Join(root, "app", filepath.FromSlash(modPath))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatalf("write module: %v", err)
	}
}

// writeMountedModule writes a handler under the HOT_RELOAD root (root/app/src),
// mirroring the in-image /app/src bind target.
func writeMountedModule(t *testing.T, root, modPath, src string) {
	t.Helper()
	path := filepath.Join(root, "app", "src", filepath.FromSlash(modPath))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatalf("write mounted module: %v", err)
	}
}

// writeRuntimeModules materializes every embedded Node runtime module beside
// the bootstrap (root/relay), mirroring the image's /relay directory: the
// entrypoint bootstrap.mjs plus the sibling modules it imports. Each module's
// in-image constants (the source roots, the mount target, the generated
// overlay, the persisted esbuild path, and the runtime metadata path) are
// rewritten to the test's fake layout — the same rewrite the single-file
// bootstrap applied before the runtime was split. The metadata constant points
// at root/relay/runtime-metadata.json, so a test stages one exactly when it
// wants INIT_START, like the image always carries. mounted selects the
// HOT_RELOAD layout; a baked layout keeps the mounted conditional absent.
func writeRuntimeModules(t *testing.T, root string, mounted bool) {
	t.Helper()
	relayDir := filepath.Join(root, "relay")
	for name, content := range embeddedModuleSources(t) {
		if err := os.MkdirAll(relayDir, 0o755); err != nil {
			t.Fatalf("mkdir relay: %v", err)
		}
		if err := os.WriteFile(filepath.Join(relayDir, name),
			[]byte(rewriteModuleLayout(content, root, mounted)), 0o644); err != nil {
			t.Fatalf("write module %s: %v", name, err)
		}
	}
}

// rewriteModuleLayout applies the fake in-image layout to one embedded module:
// BAKED_ROOT always points at root/app (the dependency root and the fallback
// source root); mount mode preserves the MOUNTED conditional (the process runs
// with the --source-mount flag) and re-anchors the mount root, the generated
// overlay, and the persisted esbuild binary under the test root, while a baked
// process pins the SOURCE_ROOT directly at root/app. The lifecycle module's
// static metadata path is mirrored to root/relay for every layout.
func rewriteModuleLayout(content, root string, mounted bool) string {
	content = strings.Replace(
		content,
		`const BAKED_ROOT = "/app";`,
		fmt.Sprintf(`const BAKED_ROOT = %s;`, quote(filepath.Join(root, "app"))),
		-1,
	)
	// The telemetry module's private OTel project root is re-anchored under
	// the test root, mirroring the image's /relay/otel directory. A real-
	// package test materializes the official install there and verifies this
	// rewrite happened (a renamed production anchor must fail loudly rather
	// than silently fall back to /relay/otel on the host).
	content = strings.Replace(
		content,
		`const OTEL_ROOT = "/relay/otel";`,
		fmt.Sprintf(`const OTEL_ROOT = %s;`, quote(filepath.Join(root, "relay", "otel"))),
		1,
	)
	content = strings.Replace(
		content,
		`const RUNTIME_METADATA_PATH = "/relay/runtime-metadata.json";`,
		fmt.Sprintf(`const RUNTIME_METADATA_PATH = %s;`, quote(filepath.Join(root, "relay", "runtime-metadata.json"))),
		1,
	)
	if mounted {
		content = strings.Replace(
			content,
			`const SOURCE_ROOT = MOUNTED ? MOUNT_ROOT : BAKED_ROOT;`,
			fmt.Sprintf(`const SOURCE_ROOT = MOUNTED ? MOUNT_ROOT : %s;`, quote(filepath.Join(root, "app"))),
			1,
		)
		content = strings.Replace(
			content,
			`const MOUNT_ROOT = "/app/src";`,
			fmt.Sprintf(`const MOUNT_ROOT = %s;`, quote(filepath.Join(root, "app", "src"))),
			1,
		)
		content = strings.Replace(
			content,
			`const GENERATED_ROOT = "/tmp/relay-gen";`,
			fmt.Sprintf(`const GENERATED_ROOT = %s;`, quote(filepath.Join(root, "gen"))),
			1,
		)
		content = strings.Replace(
			content,
			`const ESBUILD_BIN = "/relay/esbuild/node_modules/.bin/esbuild";`,
			fmt.Sprintf(`const ESBUILD_BIN = %s;`, quote(filepath.Join(root, "esbuild"))),
			1,
		)
		return content
	}
	return strings.Replace(
		content,
		`const SOURCE_ROOT = MOUNTED ? MOUNT_ROOT : BAKED_ROOT;`,
		fmt.Sprintf(`const SOURCE_ROOT = %s;`, quote(filepath.Join(root, "app"))),
		1,
	)
}

// startNode runs the real embedded bootstrap under node. The bootstrap is
// written into root/relay with the /app base rewritten to root/app, mirroring
// the in-image layout. Two controlled variables are seeded into the child
// environment so the exact-per-invocation env tests can prove baseline
// restoration and system-var preservation:
//
//	RELAY_TEST_BASELINE=process-baseline  (a key Relay may override then restore)
//	RELAY_TEST_SYSTEM=system-value        (a key Relay never touches)
func startNode(t *testing.T, root string) *nodeProc {
	t.Helper()
	return startNodeScript(t, root, string(node.Bootstrap))
}

// resolveHookForMounted returns the embedded shared resolve hook rewritten for
// the test's fake roots (root/app/src, root/app, and the generated overlay
// root/gen), mirroring the in-image layout so the mounted bootstrap's dynamic
// import of ./resolve-hook.mjs finds a hook that re-anchors to the fake
// dependency root and resolves app self-references from the fake mounted
// manifest.
func resolveHookForMounted(root string) string {
	hook := strings.Replace(
		string(node.ResolveHook),
		`const MOUNT_ROOT = "/app/src";`,
		fmt.Sprintf(`const MOUNT_ROOT = %s;`, quote(filepath.Join(root, "app", "src"))),
		1,
	)
	hook = strings.Replace(
		hook,
		`const BAKED_ROOT = "/app";`,
		fmt.Sprintf(`const BAKED_ROOT = %s;`, quote(filepath.Join(root, "app"))),
		1,
	)
	return strings.Replace(
		hook,
		`const GENERATED_ROOT = "/tmp/relay-gen";`,
		fmt.Sprintf(`const GENERATED_ROOT = %s;`, quote(filepath.Join(root, "gen"))),
		1,
	)
}

// startNodeMounted starts the real embedded bootstrap in HOT_RELOAD mode (the
// --source-mount ENTRYPOINT flag) with the mount root and generated overlay
// rewritten under root. It writes the shared resolve hook beside the bootstrap
// (root/relay/resolve-hook.mjs) exactly as a source-mounted image would, so the
// bootstrap's dynamic import installs it.
func startNodeMounted(t *testing.T, root string) *nodeProc {
	t.Helper()
	hookPath := filepath.Join(root, "relay", "resolve-hook.mjs")
	if err := os.WriteFile(hookPath, []byte(resolveHookForMounted(root)), 0o644); err != nil {
		t.Fatalf("write resolve hook: %v", err)
	}
	return startNodeScriptArgs(t, root, string(node.Bootstrap), "--source-mount")
}

func startNodeScript(t *testing.T, root, bs string) *nodeProc {
	return startNodeScriptArgs(t, root, bs)
}

// startNodeScriptArgs materializes the embedded runtime module set beside the
// bootstrap, writes bs to root/relay/bootstrap.mjs, and runs it as a live
// process on its OWN reserved loopback port, completing one authenticated
// channel before returning. The mount-mode module layout is selected from the
// presence of the ENTRYPOINT's --source-mount flag. The spawn retries with a
// fresh port when the child loses the bind race with another concurrent test
// package.
func startNodeScriptArgs(t *testing.T, root, bs string, args ...string) *nodeProc {
	t.Helper()
	return startNodeScriptEnv(t, root, bs, nil, args...)
}

// startNodeScriptEnv is startNodeScriptArgs with extra process environment
// entries appended after the channel environment, so a test can pin
// worker-tier process configuration (the equivalent of execEnv) before the
// child starts. Later entries win on a duplicate name.
func startNodeScriptEnv(t *testing.T, root, bs string, extraEnv []string, args ...string) *nodeProc {
	t.Helper()
	mounted := slices.Contains(args, sourceMountFlag)
	writeRuntimeModules(t, root, mounted)
	bsPath := filepath.Join(root, "relay", "bootstrap.mjs")
	if err := os.WriteFile(bsPath, []byte(bs), 0o644); err != nil {
		t.Fatalf("write bootstrap: %v", err)
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		p := spawnNodeProcess(t, bsPath, args, extraEnv...)
		conn := p.dialChannel(t, 10*time.Second)
		if err := clientHandshake(t, conn, p.secret); err != nil {
			_ = conn.Close()
			select {
			case <-p.exitDone:
				lastErr = fmt.Errorf("attempt %d: process exited during handshake: %v (%v)",
					attempt+1, p.waitErr, err)
				continue
			default:
				t.Fatalf("handshake: %v; stderr:\\n%s", err, p.stderrString())
			}
		}
		p.conn = conn
		return p
	}
	t.Fatalf("could not start the bootstrap channel after retries: %v", lastErr)
	return nil
}

// startNodeUnauthenticated writes the standard rewritten bootstrap and spawns
// it WITHOUT opening a channel: the listener is idle, so the test can drive
// the raw handshake itself and prove the listener-stays contract — a rejected
// peer is followed by a valid one on the SAME still-running process (once a
// session is authenticated, admission closes every further connection).
func startNodeUnauthenticated(t *testing.T, root string) *nodeProc {
	t.Helper()
	writeRuntimeModules(t, root, false)
	bsPath := filepath.Join(root, "relay", "bootstrap.mjs")
	if err := os.WriteFile(bsPath, node.Bootstrap, 0o644); err != nil {
		t.Fatalf("write bootstrap: %v", err)
	}
	return spawnNodeProcess(t, bsPath, nil)
}

// spawnNodeProcess starts node <bsPath> with the Relay-owned channel
// environment plus the test's controlled baseline/system env and any extra
// environment entries (later entries win). Exit is tracked exactly once; no
// connection is made yet.
func spawnNodeProcess(t *testing.T, bsPath string, args []string, extraEnv ...string) *nodeProc {
	t.Helper()
	port := reserveLoopbackPort(t)
	secret := testSecret(t)
	cmd := exec.Command("node", append([]string{bsPath}, args...)...)
	cmd.Env = append(os.Environ(),
		"RELAY_EXECUTION_PORT="+strconv.Itoa(port),
		"RELAY_EXECUTION_SECRET="+secret,
		"RELAY_TEST_BASELINE=process-baseline",
		"RELAY_TEST_SYSTEM=system-value",
	)
	cmd.Env = append(cmd.Env, extraEnv...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("stderr pipe: %v", err)
	}
	p := &nodeProc{
		cmd:      cmd,
		port:     port,
		secret:   secret,
		exitDone: make(chan struct{}),
	}
	go func() {
		_, _ = io.Copy(stdoutWriter{p}, stdout)
	}()
	go func() {
		_, _ = io.Copy(p, stderr)
	}()
	if err := cmd.Start(); err != nil {
		t.Fatalf("start bootstrap: %v", err)
	}
	go func() {
		p.waitErr = cmd.Wait()
		close(p.exitDone)
	}()
	t.Cleanup(func() {
		_ = p.closeChannel()
		select {
		case <-p.exitDone:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-p.exitDone
		}
	})
	return p
}

// reserveLoopbackPort reserves an ephemeral port bound on ALL interfaces (the
// bootstrap listens on 0.0.0.0), then releases it for the child to bind. The
// spawn/connect path retries with a fresh port if another process wins the
// race, so parallel test packages never collide on a fixed port.
func reserveLoopbackPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatalf("release reserved port: %v", err)
	}
	return port
}

// testSecret returns a fresh 64-lowercase-hex channel credential.
func testSecret(t *testing.T) string {
	t.Helper()
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("generate secret: %v", err)
	}
	return hex.EncodeToString(b[:])
}

// channelWriteFrame writes one 4-byte big-endian length-prefixed frame.
func channelWriteFrame(w io.Writer, payload []byte) error {
	if len(payload) == 0 {
		return fmt.Errorf("empty frame")
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// channelReadFrame reads one frame with the contract's zero/oversize/truncated
// checks against max payload bytes.
func channelReadFrame(r io.Reader, max int) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 {
		return nil, fmt.Errorf("empty frame")
	}
	if int64(size) > int64(max) {
		return nil, fmt.Errorf("frame of %d bytes exceeds the %d-byte limit", size, max)
	}
	payload := make([]byte, int(size))
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

// channelChallengeMAC is the handshake MAC: HMAC-SHA256 keyed by the ASCII
// secret over the direction context plus the nonce.
func channelChallengeMAC(secret, contextPrefix, nonce string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(contextPrefix + nonce))
	return hex.EncodeToString(mac.Sum(nil))
}

// dialChannel dials the child's reserved loopback port, retrying while the
// process is alive (the listener binds slightly after startup) and failing as
// soon as the process dies, within bound.
func (p *nodeProc) dialChannel(t *testing.T, bound time.Duration) net.Conn {
	t.Helper()
	deadline := time.Now().Add(bound)
	addr := fmt.Sprintf("127.0.0.1:%d", p.port)
	for {
		conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			return conn
		}
		select {
		case <-p.exitDone:
			t.Fatalf("bootstrap exited before accepting a connection (port %d): %v; stderr:\\n%s",
				p.port, p.waitErr, p.stderrString())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("no connection to the bootstrap on %s within %v; stderr:\\n%s",
				addr, bound, p.stderrString())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// clientHandshake performs the Relay side of the contract handshake on conn:
// hello with a fresh nonce, verify the bootstrap's auth MAC, answer its
// challenge with ready, then clear the handshake deadline.
func clientHandshake(t *testing.T, conn net.Conn, secret string) error {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set handshake deadline: %v", err)
	}
	var nonceBytes [32]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		t.Fatalf("hello nonce: %v", err)
	}
	relayNonce := hex.EncodeToString(nonceBytes[:])
	hello, err := json.Marshal(map[string]any{
		"type": "hello", "version": channelProtocolVersion, "nonce": relayNonce,
	})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	if err := channelWriteFrame(conn, hello); err != nil {
		return fmt.Errorf("write hello: %w", err)
	}
	raw, err := channelReadFrame(conn, channelHandshakeCap)
	if err != nil {
		return fmt.Errorf("read auth: %w", err)
	}
	var auth struct {
		Type         string   `json:"type"`
		Version      int      `json:"version"`
		MAC          string   `json:"mac"`
		Nonce        string   `json:"nonce"`
		Capabilities []string `json:"capabilities"`
	}
	if err := json.Unmarshal(raw, &auth); err != nil {
		return fmt.Errorf("malformed auth frame: %w", err)
	}
	if auth.Type != "auth" || auth.Version != channelProtocolVersion || len(auth.Nonce) != 64 {
		return fmt.Errorf("unexpected auth frame: %q", raw)
	}
	if !slices.Contains(auth.Capabilities, "shutdown-grace-v1") {
		return fmt.Errorf("auth frame does not advertise shutdown-grace-v1: %q", raw)
	}
	want := channelChallengeMAC(secret, bootstrapAuthContext, relayNonce)
	if !hmac.Equal([]byte(want), []byte(auth.MAC)) {
		return fmt.Errorf("auth MAC does not verify (got %q)", auth.MAC)
	}
	ready, err := json.Marshal(map[string]any{
		"type": "ready", "version": channelProtocolVersion,
		"mac": channelChallengeMAC(secret, clientAuthContext, auth.Nonce),
	})
	if err != nil {
		t.Fatalf("marshal ready: %v", err)
	}
	if err := channelWriteFrame(conn, ready); err != nil {
		return fmt.Errorf("write ready: %w", err)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("clear handshake deadline: %v", err)
	}
	return nil
}

// reconnect opens a fresh connection to the same still-running process and
// completes the handshake — the proof that a rejected peer did not kill the
// listener.
func (p *nodeProc) reconnect(t *testing.T) net.Conn {
	t.Helper()
	conn := p.dialChannel(t, 5*time.Second)
	if err := clientHandshake(t, conn, p.secret); err != nil {
		t.Fatalf("reconnect handshake: %v; stderr:\\n%s", err, p.stderrString())
	}
	return conn
}

// expectFrameReadFails asserts the next read fails within bound with ANY
// error (the bootstrap closed the channel).
func expectFrameReadFails(t *testing.T, conn net.Conn, bound time.Duration) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(bound)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := channelReadFrame(conn, channelResultCap); err == nil {
		t.Fatal("expected a read failure (closed channel), got a frame")
	} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		t.Fatalf("channel stayed open after %v (no close observed)", bound)
	}
}

type reqFrame struct {
	Type          string            `json:"type"`
	ID            string            `json:"id"`
	Handler       string            `json:"handler"`
	Event         json.RawMessage   `json:"event"`
	Env           map[string]string `json:"env"`
	Trace         map[string]string `json:"trace,omitempty"`
	Context       any               `json:"context,omitempty"`
	CaptureResult bool              `json:"captureResult"`
}

// defaultHandlerContext returns a complete per-request context frame in the
// protocol's camelCase shape, with a live future deadline, so an invocation
// test that does not care about the context still runs the production
// handler(event, context) path.
func defaultHandlerContext(handler string) map[string]any {
	return map[string]any{
		"requestId":   "test-request",
		"attempt":     1,
		"maxAttempts": 3,
		"deadline":    time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
		"app":         "testapp",
		"handler":     handler,
	}
}

type respFrame struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	OK        bool            `json:"ok"`
	Error     string          `json:"error"`
	ErrorKind string          `json:"errorKind"`
	Result    json.RawMessage `json:"result"`
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// invoke writes one framed invoke request on the authenticated channel, reads
// the result frame, and collects the native stdout produced meanwhile. A dead
// channel surfaces as invokeResult without OK instead of failing the test; the
// frame contract (type, id echo) is validated on every exchange.
func (p *nodeProc) invoke(t *testing.T, handler string, event string, env map[string]string) invokeResult {
	return p.invokeTrace(t, handler, event, env, nil)
}

func (p *nodeProc) invokeTrace(t *testing.T, handler string, event string, env, trace map[string]string) invokeResult {
	t.Helper()
	return p.invokeFrame(t, handler, event, env, trace, defaultHandlerContext(handler))
}

// invokeFrame is invokeTrace with an explicit "context" frame object; a nil
// ctxFrame omits the field entirely (a protocol violation the bootstrap must
// reject by closing the channel).
func (p *nodeProc) invokeFrame(t *testing.T, handler string, event string, env, trace map[string]string, ctxFrame any) invokeResult {
	return p.invokeFrameCapture(t, handler, event, env, trace, ctxFrame, false)
}

func (p *nodeProc) invokeCaptured(t *testing.T, handler string, event string) invokeResult {
	t.Helper()
	return p.invokeFrameCapture(
		t, handler, event, nil, nil, defaultHandlerContext(handler), true,
	)
}

func (p *nodeProc) invokeFrameCapture(
	t *testing.T, handler string, event string, env, trace map[string]string,
	ctxFrame any, captureResult bool,
) invokeResult {
	t.Helper()
	if p.conn == nil {
		t.Fatalf("invoke on a process without a channel")
	}
	id := fmt.Sprintf("t%d", p.seq)
	p.seq++
	frame, err := json.Marshal(reqFrame{
		Type: "invoke", ID: id, Handler: handler,
		Event: json.RawMessage(event), Env: env, Trace: trace, Context: ctxFrame,
		CaptureResult: captureResult,
	})
	if err != nil {
		t.Fatalf("build request frame: %v", err)
	}
	off := p.stdoutLen()
	if err := p.conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("set invoke deadline: %v", err)
	}
	if err := channelWriteFrame(p.conn, frame); err != nil {
		return invokeResult{Err: "write invoke frame: " + err.Error()}
	}
	raw, err := channelReadFrame(p.conn, channelResultCap)
	if err != nil {
		return invokeResult{Err: "read result frame: " + err.Error()}
	}
	if err := p.conn.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("clear invoke deadline: %v", err)
	}
	p.awaitStdoutQuiet()
	res := invokeResult{Frame: string(raw), Out: p.stdoutSince(off)}
	var resp respFrame
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("result frame is not parseable JSON: %q", raw)
	}
	if resp.Type != "result" {
		t.Errorf("result type = %q, want %q", resp.Type, "result")
	}
	if resp.ID != id {
		t.Errorf("result id = %q, want the echoed request id %q", resp.ID, id)
	}
	res.OK = resp.OK
	res.Err = resp.Error
	res.ErrorKind = resp.ErrorKind
	res.Result = resp.Result
	return res
}

// writeInvoke frames one invocation with an EXPLICIT request id — the
// harness's generated ids (t0, t1, ...) are far too short to exercise the
// response-cap bound on the echoed id — and writes it on the authenticated
// channel under a 10s deadline.
func (p *nodeProc) writeInvoke(t *testing.T, id, handler, event string, captureResult bool) {
	t.Helper()
	if p.conn == nil {
		t.Fatalf("invoke on a process without a channel")
	}
	frame, err := json.Marshal(reqFrame{
		Type: "invoke", ID: id, Handler: handler,
		Event: json.RawMessage(event), Context: defaultHandlerContext(handler),
		CaptureResult: captureResult,
	})
	if err != nil {
		t.Fatalf("build request frame: %v", err)
	}
	if err := p.conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("set invoke deadline: %v", err)
	}
	if err := channelWriteFrame(p.conn, frame); err != nil {
		t.Fatalf("write invoke frame: %v", err)
	}
}

// invokeWithID is invokeFrameCapture driven by an explicit request id, so a
// test can pin the response-cap bound on the echoed id. The frame contract
// (type, echoed id) is validated exactly as on the generated ids, and an
// unparseable or oversized result frame fails the test loudly.
func (p *nodeProc) invokeWithID(t *testing.T, id, handler, event string, captureResult bool) invokeResult {
	t.Helper()
	off := p.stdoutLen()
	p.writeInvoke(t, id, handler, event, captureResult)
	raw, err := channelReadFrame(p.conn, channelResultCap)
	if err != nil {
		return invokeResult{Err: "read result frame: " + err.Error()}
	}
	if err := p.conn.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("clear invoke deadline: %v", err)
	}
	p.awaitStdoutQuiet()
	res := invokeResult{Frame: string(raw), Out: p.stdoutSince(off)}
	var resp respFrame
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("result frame is not parseable JSON (%d bytes): %v", len(raw), err)
	}
	if resp.Type != "result" {
		t.Errorf("result type = %q, want %q", resp.Type, "result")
	}
	if resp.ID != id {
		t.Errorf("result id length = %d, want the echoed request id length %d", len(resp.ID), len(id))
	}
	res.OK = resp.OK
	res.Err = resp.Error
	res.ErrorKind = resp.ErrorKind
	res.Result = resp.Result
	return res
}

func requireNode(t *testing.T) {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Fatalf("Node.js 24 or newer is required for these integration tests: %v", err)
	}
	out, err := exec.Command(node, "--version").Output()
	if err != nil {
		t.Fatalf("check Node.js version: %v", err)
	}
	version := strings.TrimPrefix(strings.TrimSpace(string(out)), "v")
	majorText, _, _ := strings.Cut(version, ".")
	major, err := strconv.Atoi(majorText)
	if err != nil || major < 24 {
		t.Fatalf("Node.js 24 or newer is required for these integration tests; found %q", strings.TrimSpace(string(out)))
	}
}

func TestNodeRuntimeTwoInvocationsAndModuleState(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
const counter = { n: 0 };

export function count(event, context) {
  counter.n += 1;
  console.log("count=" + counter.n);
}

export function send(event, context) {
  console.log("send " + event.msg);
}
`)
	p := startNode(t, root)

	r1 := p.invoke(t, "index.count", `{}`, nil)
	r2 := p.invoke(t, "index.count", `{}`, nil)
	r3 := p.invoke(t, "index.send", `{"msg":"hi"}`, nil)
	for i, r := range []invokeResult{r1, r2, r3} {
		if !r.OK {
			t.Fatalf("invoke %d failed: %s", i+1, r.Err)
		}
	}
	// The invocation window carries the START/END lifecycle lines beside the
	// app prints; match the count prints wherever they land in the window.
	if !strings.Contains(r1.Out, "count=1") {
		t.Errorf("first count out = %q, want count=1", r1.Out)
	}
	if !strings.Contains(r2.Out, "count=2") {
		t.Errorf("second count out = %q, want count=2 (module state persisted, interpreter stayed alive)", r2.Out)
	}
	if !strings.Contains(r3.Out, "send hi") {
		t.Errorf("third invoke (different handler) out = %q, want it to contain 'send hi'", r3.Out)
	}
}

func TestNodeRuntimeShutdownFrameRequiresAuthentication(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	p := startNode(t, root)
	frame, err := json.Marshal(map[string]any{
		"type": "shutdown", "version": channelProtocolVersion, "graceMs": int64(3000),
		"mac": strings.Repeat("0", 64),
	})
	if err != nil {
		t.Fatalf("build forged shutdown frame: %v", err)
	}
	if err := channelWriteFrame(p.conn, frame); err != nil {
		t.Fatalf("write forged shutdown frame: %v", err)
	}
	expectFrameReadFails(t, p.conn, 5*time.Second)
	if err := p.waitExit(t, 10*time.Second); err == nil {
		t.Fatal("bootstrap exited successfully after rejecting a forged shutdown frame")
	}
}

func TestNodeRuntimeNestedModule(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "src/email.mjs", `
export function send(event, context) {
  console.log("send " + event.msg);
}
`)
	p := startNode(t, root)
	r := p.invoke(t, "src.email.send", `{"msg":"hi"}`, nil)
	if !r.OK {
		t.Fatalf("expected success, error: %s", r.Err)
	}
	if !strings.Contains(r.Out, "send hi") {
		t.Errorf("out = %q, want to contain 'send hi'", r.Out)
	}
}

// TestNodeRuntimeSourceMountResolvesFromMountedRootAndDeps proves the
// HOT_RELOAD bootstrap resolves handlers from the mounted root (/app/src) and
// still resolves bare packages from /app/node_modules (an ancestor of the mount
// target), i.e. the distinct mount target does not hide the dependency tree.
// TypeScript transpilation at container startup needs the persisted esbuild and
// is covered by the Docker integration suite.
func TestNodeRuntimeSourceMountResolvesFromMountedRootAndDeps(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeMountedModule(t, root, "index.mjs", `
import { context as otelContext } from "@opentelemetry/api";
export function show(event, context) {
  console.log("mounted " + event.msg + " " + (otelContext.active().parent ?? "root"));
}
`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.show", `{"msg":"live"}`, nil)
	if !r.OK {
		t.Fatalf("mounted invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "mounted live root") {
		t.Fatalf("out = %q, want mounted-root resolution with the shared OTel API from /app/node_modules", r.Out)
	}
}

// writePackage writes a minimal ESM package named name that exports a `marker`
// string, under nodeModules (an in-image dependency tree or a conflicting host
// tree).
func writePackage(t *testing.T, nodeModules, name, marker string) {
	t.Helper()
	dir := filepath.Join(nodeModules, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir package %s: %v", name, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "package.json"), []byte(`{"name":"`+name+`","type":"module","main":"index.js"}`), 0o644); err != nil {
		t.Fatalf("write package.json for %s: %v", name, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"), []byte("export const marker = "+quote(marker)+";\n"), 0o644); err != nil {
		t.Fatalf("write index.js for %s: %v", name, err)
	}
}

// TestNodeRuntimeSourceMountResolveHookPrefersDependencyImage proves the mounted
// bootstrap re-anchors bare package imports to the dependency tree even when a
// conflicting node_modules is visible at the mount root: the dependency package
// (BAKED_ROOT/node_modules) and a conflicting host package
// (MOUNT_ROOT/node_modules) both exist, and the hook must pick the dependency
// one. A relative local import must still resolve from the mounted source and the
// shared OTel API singleton must be preserved.
func TestNodeRuntimeSourceMountResolveHookPrefersDependencyImage(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writePackage(t, filepath.Join(root, "app", "node_modules"), "shadowpkg", "DEP")
	writePackage(t, filepath.Join(root, "app", "src", "node_modules"), "shadowpkg", "HOST")
	writeMountedModule(t, root, "local.mjs", `export const where = "LOCAL";`)
	writeMountedModule(t, root, "index.mjs", `
import { marker } from "shadowpkg";
import { where } from "./local.mjs";
import { context as otelContext } from "@opentelemetry/api";
export function show(event, context) {
  console.log("pkg=" + marker + " local=" + where + " otel=" + (typeof otelContext.active === "function"));
}
`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.show", `{}`, nil)
	if !r.OK {
		t.Fatalf("mounted invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "pkg=DEP") {
		t.Fatalf("out = %q, want pkg=DEP (dependency image must win over a host node_modules)", r.Out)
	}
	if strings.Contains(r.Out, "pkg=HOST") {
		t.Fatalf("host node_modules shadowed the dependency image: %q", r.Out)
	}
	if !strings.Contains(r.Out, "local=LOCAL") {
		t.Fatalf("out = %q, want the relative import to resolve from the mounted source", r.Out)
	}
	if !strings.Contains(r.Out, "otel=true") {
		t.Fatalf("out = %q, want the shared OTel API from BAKED_ROOT/node_modules", r.Out)
	}
}

// TestNodeRuntimeSourceMountResolveHookHonorsImportConditions proves the hook
// delegates to Node's own resolver: a dependency package using conditional
// "exports" still selects the "import" condition (not "require") when it is
// re-anchored to BAKED_ROOT.
func TestNodeRuntimeSourceMountResolveHookHonorsImportConditions(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	dir := filepath.Join(root, "app", "node_modules", "condpkg")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir condpkg: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "package.json"), []byte(`{"name":"condpkg","type":"module","exports":{".":{"import":"./esm.js","require":"./cjs.cjs"}}}`), 0o644); err != nil {
		t.Fatalf("write condpkg package.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "esm.js"), []byte("export const kind = \"ESM\";\n"), 0o644); err != nil {
		t.Fatalf("write condpkg esm.js: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cjs.cjs"), []byte("module.exports = { kind: \"CJS\" };\n"), 0o644); err != nil {
		t.Fatalf("write condpkg cjs.cjs: %v", err)
	}
	writeMountedModule(t, root, "index.mjs", `
import { kind } from "condpkg";
export function show(event, context) { console.log("kind=" + kind); }
`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.show", `{}`, nil)
	if !r.OK {
		t.Fatalf("mounted invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "kind=ESM") {
		t.Fatalf("out = %q, want the import condition to select the ESM entry", r.Out)
	}
}

// TestNodeRuntimeSourceMountDoesNotSeeBakedRoot proves the mount root is the
// resolution root: a handler present only under the baked workdir is NOT found
// when the process runs in source-mount mode.
func TestNodeRuntimeSourceMountDoesNotSeeBakedRoot(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "only-baked.mjs", `export function f(event, context) {}`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "only-baked.f", `{}`, nil)
	if r.OK {
		t.Fatal("a source-mounted bootstrap must not resolve handlers from the baked workdir")
	}
	if !r.hasErrorText("module not found") {
		t.Errorf("error = %q, want 'module not found'", r.Err)
	}
}

// TestNodeRuntimeSourceMountSharesOtelSingleton proves the mounted handler
// resolves the SAME @opentelemetry/api instance as the bootstrap: the handler's
// context.active() observes the trace context the bootstrap installed with
// context.with. A second, distinct API instance would have its own
// AsyncLocalStorage and report the root context instead.
func TestNodeRuntimeSourceMountSharesOtelSingleton(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeMountedModule(t, root, "index.mjs", `
import { context as otelContext } from "@opentelemetry/api";
export function inspect(event, context) {
  console.log("trace=" + (otelContext.active().parent ?? "root"));
}
`)
	p := startNodeMounted(t, root)
	r := p.invokeTrace(t, "index.inspect", `{}`, nil, map[string]string{
		"traceparent": "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
	})
	if !r.OK || !strings.Contains(r.Out, "trace=00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01") {
		t.Fatalf("mounted handler must share the bootstrap's OTel singleton: %+v", r)
	}
}

// TestResolveHookPreloadPrefersDependencyImage proves the shared resolve hook
// self-installs when PRELOADED with --import, which is exactly how a mounted
// Node entrypoint service consumes it (a service process never runs the
// bootstrap). A bare import from a module under the mount root must resolve from
// the dependency root even when a conflicting host node_modules sits under the
// mount. This exercises the service path without Docker.
func TestResolveHookPreloadPrefersDependencyImage(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writePackage(t, filepath.Join(root, "app", "node_modules"), "shadowpkg", "DEP")
	writePackage(t, filepath.Join(root, "app", "src", "node_modules"), "shadowpkg", "HOST")
	writeMountedModule(t, root, "app/service.mjs", `
import { marker } from "shadowpkg";
console.log("marker=" + marker);
`)
	hookPath := filepath.Join(root, "relay", "resolve-hook.mjs")
	if err := os.WriteFile(hookPath, []byte(resolveHookForMounted(root)), 0o644); err != nil {
		t.Fatalf("write resolve hook: %v", err)
	}
	cmd := exec.Command("node", "--import", hookPath,
		filepath.Join(root, "app", "src", "app", "service.mjs"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("preloaded hook run failed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "marker=DEP") {
		t.Fatalf("out = %q, want marker=DEP (dependency root must win when the hook is preloaded)", out)
	}
	if strings.Contains(string(out), "marker=HOST") {
		t.Fatalf("host node_modules shadowed the dependency root: %q", out)
	}
}

// writeCJSPackage writes a minimal CommonJS package named name that exports a
// `marker` string, under nodeModules (an in-image dependency tree or a
// conflicting host tree). It is the CommonJS counterpart of writePackage: a
// require() of a CJS module has no ambiguity about which export shape applies.
func writeCJSPackage(t *testing.T, nodeModules, name, marker string) {
	t.Helper()
	dir := filepath.Join(nodeModules, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir package %s: %v", name, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "package.json"), []byte(`{"name":"`+name+`","main":"index.cjs"}`), 0o644); err != nil {
		t.Fatalf("write package.json for %s: %v", name, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.cjs"), []byte("module.exports = { marker: "+quote(marker)+" };\n"), 0o644); err != nil {
		t.Fatalf("write index.cjs for %s: %v", name, err)
	}
}

// writeMountedCJSPackage writes the app's own CommonJS package.json under the
// mount root (root/app/src/package.json), so a mounted .js handler is
// interpreted as CommonJS and can use require().
func writeMountedCJSPackage(t *testing.T, root string) {
	t.Helper()
	writeMountedModule(t, root, "package.json", `{"type":"commonjs"}`)
}

// TestNodeRuntimeSourceMountCommonJSRequirePrefersDependencyImage proves the
// mounted bootstrap's resolve hook re-anchors a CommonJS require() to the
// dependency tree even when a conflicting node_modules is visible at the mount
// root. Node's default require resolver ignores a re-anchored parentURL, so this
// is the regression the CommonJS branch exists for: the dependency package
// (BAKED_ROOT/node_modules) must win over the host package
// (MOUNT_ROOT/node_modules), while a relative require keeps resolving from the
// mounted source.
func TestNodeRuntimeSourceMountCommonJSRequirePrefersDependencyImage(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeCJSPackage(t, filepath.Join(root, "app", "node_modules"), "shadowpkg", "DEP")
	writeCJSPackage(t, filepath.Join(root, "app", "src", "node_modules"), "shadowpkg", "HOST")
	writeMountedCJSPackage(t, root)
	writeMountedModule(t, root, "local.cjs", `module.exports = { where: "LOCAL" };`)
	writeMountedModule(t, root, "index.js", `
const { marker } = require("shadowpkg");
const local = require("./local.cjs");
exports.handler = function (event, context) {
  console.log("cjs=" + marker + " local=" + local.where);
};
`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.handler", `{}`, nil)
	if !r.OK {
		t.Fatalf("mounted CommonJS invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "cjs=DEP") {
		t.Fatalf("out = %q, want cjs=DEP (dependency image must win a CommonJS require over a host node_modules)", r.Out)
	}
	if strings.Contains(r.Out, "cjs=HOST") {
		t.Fatalf("host node_modules shadowed the dependency image for require(): %q", r.Out)
	}
	if !strings.Contains(r.Out, "local=LOCAL") {
		t.Fatalf("out = %q, want the relative require to resolve from the mounted source", r.Out)
	}
}

// TestNodeRuntimeSourceMountCommonJSRequireNestedPrefersDependencyImage proves a
// NESTED host node_modules (MOUNT_ROOT/sub/node_modules) cannot shadow the
// dependency image either: a mounted handler in a subdirectory requires a bare
// package, and the hook re-anchors it to BAKED_ROOT/node_modules.
func TestNodeRuntimeSourceMountCommonJSRequireNestedPrefersDependencyImage(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeCJSPackage(t, filepath.Join(root, "app", "node_modules"), "shadowpkg", "DEP")
	writeCJSPackage(t, filepath.Join(root, "app", "src", "sub", "node_modules"), "shadowpkg", "NESTED_HOST")
	writeMountedCJSPackage(t, root)
	writeMountedModule(t, root, "sub/index.js", `
const { marker } = require("shadowpkg");
exports.handler = function (event, context) { console.log("nested=" + marker); };
`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "sub.index.handler", `{}`, nil)
	if !r.OK {
		t.Fatalf("mounted nested CommonJS invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "nested=DEP") {
		t.Fatalf("out = %q, want nested=DEP (a nested host node_modules must not shadow the dependency image)", r.Out)
	}
	if strings.Contains(r.Out, "nested=NESTED_HOST") {
		t.Fatalf("nested host node_modules shadowed the dependency image: %q", r.Out)
	}
}

// TestNodeRuntimeSourceMountCommonJSRequireLateHostNodeModulesDoesNotShadow
// proves the hook defends a host node_modules created AFTER the process started
// (so it carries no prepare-time mask): the dependency image still wins a
// CommonJS require, at both the top level and a nested directory.
func TestNodeRuntimeSourceMountCommonJSRequireLateHostNodeModulesDoesNotShadow(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeCJSPackage(t, filepath.Join(root, "app", "node_modules"), "shadowpkg", "DEP")
	writeMountedCJSPackage(t, root)
	writeMountedModule(t, root, "index.js", `
const { marker } = require("shadowpkg");
exports.handler = function (event, context) { console.log("late=" + marker); };
`)
	writeMountedModule(t, root, "sub/index.js", `
const { marker } = require("shadowpkg");
exports.handler = function (event, context) { console.log("late-nested=" + marker); };
`)
	p := startNodeMounted(t, root)

	// Create the conflicting host trees only AFTER the hook is installed and the
	// process is running: no prepare-time mask could have covered them.
	writeCJSPackage(t, filepath.Join(root, "app", "src", "node_modules"), "shadowpkg", "LATE_HOST")
	writeCJSPackage(t, filepath.Join(root, "app", "src", "sub", "node_modules"), "shadowpkg", "LATE_NESTED_HOST")

	r1 := p.invoke(t, "index.handler", `{}`, nil)
	if !r1.OK || !strings.Contains(r1.Out, "late=DEP") {
		t.Fatalf("late top-level invoke = %+v, want late=DEP", r1)
	}
	if strings.Contains(r1.Out, "late=LATE_HOST") {
		t.Fatalf("late top-level host node_modules shadowed the dependency image: %q", r1.Out)
	}
	r2 := p.invoke(t, "sub.index.handler", `{}`, nil)
	if !r2.OK || !strings.Contains(r2.Out, "late-nested=DEP") {
		t.Fatalf("late nested invoke = %+v, want late-nested=DEP", r2)
	}
	if strings.Contains(r2.Out, "late-nested=LATE_NESTED_HOST") {
		t.Fatalf("late nested host node_modules shadowed the dependency image: %q", r2.Out)
	}
}

// TestNodeRuntimeSourceMountCommonJSRequireKeepsRelativeAbsoluteAndBuiltinNative
// proves the hook only re-anchors BARE specifiers: a relative require resolves
// from the mounted source, an absolute require resolves the exact path, and a
// builtin ("fs") keeps its builtin identity (it has no file to re-anchor).
func TestNodeRuntimeSourceMountCommonJSRequireKeepsRelativeAbsoluteAndBuiltinNative(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeMountedCJSPackage(t, root)
	writeMountedModule(t, root, "local.cjs", `module.exports = { where: "LOCAL" };`)
	writeMountedModule(t, root, "index.js", `
const fs = require("fs");
const local = require("./local.cjs");
const abs = require(process.argv[process.argv.length - 1]);
exports.handler = function (event, context) {
  console.log("fs=" + (typeof fs.readFileSync) + " local=" + local.where + " abs=" + abs.where);
};
`)
	// The bootstrap is invoked as `node bootstrap.mjs --source-mount <abs>`, so
	// process.argv[2] is the absolute path passed after the flag. The hook must
	// exist BEFORE the process starts (the bootstrap imports it at startup).
	hookPath := filepath.Join(root, "relay", "resolve-hook.mjs")
	if err := os.WriteFile(hookPath, []byte(resolveHookForMounted(root)), 0o644); err != nil {
		t.Fatalf("write resolve hook: %v", err)
	}
	absPath := filepath.Join(root, "app", "src", "local.cjs")
	p := startNodeScriptArgs(t, root, string(node.Bootstrap), "--source-mount", absPath)
	r := p.invoke(t, "index.handler", `{}`, nil)
	if !r.OK {
		t.Fatalf("mounted invoke failed: %s", r.Err)
	}
	for _, want := range []string{"fs=function", "local=LOCAL", "abs=LOCAL"} {
		if !strings.Contains(r.Out, want) {
			t.Fatalf("out = %q, want %q (relative/absolute/builtin requires must stay native)", r.Out, want)
		}
	}
}

// TestNodeRuntimeSourceMountPackageImportsStayNative proves a package-imports
// specifier ("#...") keeps MOUNT_ROOT as its resolution root for BOTH module
// systems: it is not bare, so the hook leaves it to Node, which resolves it
// against the mounted app's own package.json. This is the "#imports unchanged"
// guarantee.
func TestNodeRuntimeSourceMountPackageImportsStayNative(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeMountedModule(t, root, "package.json",
		`{"type":"commonjs","imports":{"#util":{"require":"./util.cjs","import":"./util.mjs"}}}`)
	writeMountedModule(t, root, "util.cjs", `module.exports = { where: "MOUNT_UTIL" };`)
	writeMountedModule(t, root, "util.mjs", `export const where = "MOUNT_UTIL";`)
	writeMountedModule(t, root, "cjs.js", `
const util = require("#util");
exports.handler = function (event, context) { console.log("cjs-imports=" + util.where); };
`)
	writeMountedModule(t, root, "esm.mjs", `
import { where } from "#util";
export function handler(event, context) { console.log("esm-imports=" + where); }
`)
	p := startNodeMounted(t, root)
	r1 := p.invoke(t, "cjs.handler", `{}`, nil)
	if !r1.OK || !strings.Contains(r1.Out, "cjs-imports=MOUNT_UTIL") {
		t.Fatalf("CommonJS package-imports invoke = %+v, want cjs-imports=MOUNT_UTIL (#imports must keep the mounted source as its root)", r1)
	}
	r2 := p.invoke(t, "esm.handler", `{}`, nil)
	if !r2.OK || !strings.Contains(r2.Out, "esm-imports=MOUNT_UTIL") {
		t.Fatalf("ESM package-imports invoke = %+v, want esm-imports=MOUNT_UTIL (#imports must keep the mounted source as its root)", r2)
	}
}

// TestNodeRuntimeSourceMountConditionsDifferForRequireAndImport proves the hook
// preserves each module system's own export conditions for a dual package: a
// CommonJS require selects the "require" entry and an ESM import selects the
// "import" entry, both resolved from the dependency image.
func TestNodeRuntimeSourceMountConditionsDifferForRequireAndImport(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	dir := filepath.Join(root, "app", "node_modules", "condpkg")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir condpkg: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "package.json"), []byte(`{"name":"condpkg","type":"module","exports":{".":{"import":"./esm.js","require":"./cjs.cjs"}}}`), 0o644); err != nil {
		t.Fatalf("write condpkg package.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "esm.js"), []byte("export const kind = \"ESM\";\n"), 0o644); err != nil {
		t.Fatalf("write condpkg esm.js: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cjs.cjs"), []byte("module.exports = { kind: \"CJS\" };\n"), 0o644); err != nil {
		t.Fatalf("write condpkg cjs.cjs: %v", err)
	}
	writeMountedCJSPackage(t, root)
	writeMountedModule(t, root, "cjs.js", `
const { kind } = require("condpkg");
exports.handler = function (event, context) { console.log("require-kind=" + kind); };
`)
	writeMountedModule(t, root, "esm.mjs", `
import { kind } from "condpkg";
export function handler(event, context) { console.log("import-kind=" + kind); }
`)
	p := startNodeMounted(t, root)
	r1 := p.invoke(t, "cjs.handler", `{}`, nil)
	if !r1.OK || !strings.Contains(r1.Out, "require-kind=CJS") {
		t.Fatalf("require invoke = %+v, want require-kind=CJS (the require condition)", r1)
	}
	r2 := p.invoke(t, "esm.handler", `{}`, nil)
	if !r2.OK || !strings.Contains(r2.Out, "import-kind=ESM") {
		t.Fatalf("import invoke = %+v, want import-kind=ESM (the import condition)", r2)
	}
}

// TestResolveHookPreloadCommonJSRequirePrefersDependencyImage proves the shared
// hook's CommonJS branch when PRELOADED with --import, which is exactly how a
// mounted Node entrypoint service consumes it (a service process never runs the
// bootstrap). A CJS service under the mount root requires a bare package and the
// dependency root must win over a conflicting host node_modules.
func TestResolveHookPreloadCommonJSRequirePrefersDependencyImage(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeCJSPackage(t, filepath.Join(root, "app", "node_modules"), "shadowpkg", "DEP")
	writeCJSPackage(t, filepath.Join(root, "app", "src", "node_modules"), "shadowpkg", "HOST")
	writeMountedModule(t, root, "app/service.cjs", `
const { marker } = require("shadowpkg");
console.log("marker=" + marker);
`)
	hookPath := filepath.Join(root, "relay", "resolve-hook.mjs")
	if err := os.WriteFile(hookPath, []byte(resolveHookForMounted(root)), 0o644); err != nil {
		t.Fatalf("write resolve hook: %v", err)
	}
	cmd := exec.Command("node", "--import", hookPath,
		filepath.Join(root, "app", "src", "app", "service.cjs"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("preloaded hook run failed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "marker=DEP") {
		t.Fatalf("out = %q, want marker=DEP (dependency root must win a CommonJS require when the hook is preloaded)", out)
	}
	if strings.Contains(string(out), "marker=HOST") {
		t.Fatalf("host node_modules shadowed the dependency root for a preloaded CommonJS require: %q", out)
	}
}

// TestNodeRuntimeSourceMountTranspilesTSWithMountedTsconfigToTmp proves the
// mounted TypeScript path: the bootstrap loads tsconfig.json from the MOUNT root
// (/app/src/tsconfig.json), bundles the handler with the pinned esbuild into the
// writable GENERATED_ROOT under /tmp (never back into the read-only mount), and
// imports the generated .mjs. A fake esbuild records its argv and writes the
// output, so the test needs neither the real tool nor Docker.
func TestNodeRuntimeSourceMountTranspilesTSWithMountedTsconfigToTmp(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeMountedModule(t, root, "tsconfig.json",
		`{"compilerOptions":{"strict":true,"paths":{"@app/*":["./*"]}}}`)
	writeMountedModule(t, root, "index.ts", `
export function handler(event: { msg: string }, context: unknown): void {
  console.log("source-ts " + event.msg);
}
`)

	// The fake esbuild records every argv entry and writes the --outfile target
	// with a valid ESM handler, so the bootstrap's dynamic import succeeds.
	logPath := filepath.Join(root, "esbuild-args.txt")
	esbuild := "#!/bin/sh\n" +
		"LOG=" + quote(logPath) + "\n" +
		": > \"$LOG\"\n" +
		"OUT=\"\"\n" +
		"for a in \"$@\"; do\n" +
		"  echo \"$a\" >> \"$LOG\"\n" +
		"  case \"$a\" in --outfile=*) OUT=\"${a#--outfile=}\" ;; esac\n" +
		"done\n" +
		"mkdir -p \"$(dirname \"$OUT\")\"\n" +
		"printf '%s\\n' 'export function handler(event, context) { console.log(\"fake-ts-ok \" + event.msg); }' > \"$OUT\"\n" +
		"exit 0\n"
	if err := os.WriteFile(filepath.Join(root, "esbuild"), []byte(esbuild), 0o755); err != nil {
		t.Fatalf("write fake esbuild: %v", err)
	}

	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.handler", `{"msg":"live"}`, nil)
	if !r.OK {
		t.Fatalf("mounted TS invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "fake-ts-ok live") {
		t.Fatalf("out = %q, want the transpiled handler output", r.Out)
	}

	argsRaw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read esbuild args: %v", err)
	}
	args := string(argsRaw)
	wantTsconfig := "--tsconfig=" + filepath.Join(root, "app", "src", "tsconfig.json")
	wantOutfile := "--outfile=" + filepath.Join(root, "gen", "index.mjs")
	for _, want := range []string{
		"--bundle",
		"--format=esm",
		"--platform=node",
		"--packages=external",
		"--target=node",
		wantTsconfig,
		wantOutfile,
	} {
		if !strings.Contains(args, want) {
			t.Errorf("esbuild args missing %q; got:\n%s", want, args)
		}
	}
	// The generated file must land in GENERATED_ROOT (/tmp), never beside the
	// source inside the read-only mount.
	if _, err := os.Stat(filepath.Join(root, "app", "src", "index.mjs")); err == nil {
		t.Fatal("the bootstrap wrote the generated .mjs into the mount; output must stay under /tmp")
	}
	walkErr := filepath.Walk(filepath.Join(root, "app", "src"), func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() && strings.HasSuffix(path, ".mjs") {
			t.Errorf("generated module %s leaked into the mount", path)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walk mount: %v", walkErr)
	}
}

// writeBodyEsbuild writes a fake esbuild at root/esbuild that records every argv
// entry to logPath and writes body (a complete ESM module) to the --outfile
// target. The body comes from a file so the shell never has to interpret it.
// This lets the mounted TypeScript transpile path be exercised end to end
// without the real tool, including the EXTERNAL imports --packages=external
// leaves in the generated bundle.
func writeBodyEsbuild(t *testing.T, root, logPath, body string) {
	t.Helper()
	bodyPath := filepath.Join(root, "generated-body.mjs")
	if err := os.WriteFile(bodyPath, []byte(body), 0o644); err != nil {
		t.Fatalf("write generated body: %v", err)
	}
	esbuild := "#!/bin/sh\n" +
		"LOG=" + quote(logPath) + "\n" +
		"BODY=" + quote(bodyPath) + "\n" +
		": > \"$LOG\"\n" +
		"OUT=\"\"\n" +
		"for a in \"$@\"; do\n" +
		"  echo \"$a\" >> \"$LOG\"\n" +
		"  case \"$a\" in --outfile=*) OUT=\"${a#--outfile=}\" ;; esac\n" +
		"done\n" +
		"mkdir -p \"$(dirname \"$OUT\")\"\n" +
		"cp \"$BODY\" \"$OUT\"\n" +
		"exit 0\n"
	if err := os.WriteFile(filepath.Join(root, "esbuild"), []byte(esbuild), 0o755); err != nil {
		t.Fatalf("write fake esbuild: %v", err)
	}
}

// TestNodeRuntimeSourceMountESMSelfReferenceUsesMountedExports proves a mounted
// JavaScript ESM handler can import its OWN package by name, resolved natively
// through the MOUNTED manifest's "exports". The exports map deliberately DIVERGES
// from the filesystem layout ("./lib/util" points at a nested
// ./lib/impl/real-util.js while a decoy ./lib/util.js exists), so a
// filesystem-layout alias would resolve the decoy or fail; the hook must honor
// the manifest's real target. A normal bare dependency in the same module still
// anchors to the dependency image over a conflicting host node_modules.
func TestNodeRuntimeSourceMountESMSelfReferenceUsesMountedExports(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writePackage(t, filepath.Join(root, "app", "node_modules"), "shadowpkg", "DEP")
	writePackage(t, filepath.Join(root, "app", "src", "node_modules"), "shadowpkg", "HOST")
	writeMountedModule(t, root, "package.json",
		`{"name":"@scope/app","type":"module","exports":{"./lib/util":"./lib/impl/real-util.js","./lib/*":"./lib/*.js"}}`)
	writeMountedModule(t, root, "lib/util.js", `export const where = "DECOY-LAYOUT";`)
	writeMountedModule(t, root, "lib/impl/real-util.js", `export const where = "REAL-EXPORT";`)
	writeMountedModule(t, root, "index.mjs", `
import { where } from "@scope/app/lib/util";
import { marker } from "shadowpkg";
export function show(event, context) {
  console.log("self=" + where + " pkg=" + marker);
}
`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.show", `{}`, nil)
	if !r.OK {
		t.Fatalf("mounted ESM self-reference invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "self=REAL-EXPORT") {
		t.Fatalf("out = %q, want self=REAL-EXPORT (the mounted manifest's real exports target)", r.Out)
	}
	if strings.Contains(r.Out, "DECOY-LAYOUT") {
		t.Fatalf("self-reference resolved by filesystem layout instead of the manifest exports: %q", r.Out)
	}
	if !strings.Contains(r.Out, "pkg=DEP") {
		t.Fatalf("out = %q, want pkg=DEP (a normal bare dependency must still anchor to the dependency image)", r.Out)
	}
	if strings.Contains(r.Out, "pkg=HOST") {
		t.Fatalf("host node_modules shadowed the dependency image for a normal bare import: %q", r.Out)
	}
}

// TestNodeRuntimeSourceMountSelfReferenceWithoutExportsAnchorsToDependency proves
// the self-reference exception is gated on name+exports: a manifest with a name
// but NO exports is not a self-reference source, so importing that name resolves
// like any other bare dependency through the dependency image (never the host
// node_modules).
func TestNodeRuntimeSourceMountSelfReferenceWithoutExportsAnchorsToDependency(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writePackage(t, filepath.Join(root, "app", "node_modules"), "@scope/noexp", "DEP")
	writePackage(t, filepath.Join(root, "app", "src", "node_modules"), "@scope/noexp", "HOST")
	writeMountedModule(t, root, "package.json", `{"name":"@scope/noexp","type":"module"}`)
	writeMountedModule(t, root, "index.mjs", `
import { marker } from "@scope/noexp";
export function show(event, context) { console.log("noexp=" + marker); }
`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.show", `{}`, nil)
	if !r.OK {
		t.Fatalf("mounted no-exports invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "noexp=DEP") {
		t.Fatalf("out = %q, want noexp=DEP (without exports the app name resolves as a dependency from the dependency image)", r.Out)
	}
	if strings.Contains(r.Out, "noexp=HOST") {
		t.Fatalf("host node_modules shadowed the dependency image: %q", r.Out)
	}
}

// TestNodeRuntimeSourceMountCommonJSSelfReferenceUsesMountedExports proves a
// mounted CommonJS handler can require its OWN package by name, resolved natively
// through the MOUNTED manifest's "require" export condition. The exports map
// diverges from the layout (the decoy ./lib/util.cjs exists, the real target is a
// nested ./lib/impl/real.cjs), so a layout alias would pick the wrong file.
func TestNodeRuntimeSourceMountCommonJSSelfReferenceUsesMountedExports(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeMountedModule(t, root, "package.json",
		`{"name":"@scope/appc","type":"commonjs","exports":{"./lib/util":{"require":"./lib/impl/real.cjs","import":"./lib/impl/real.mjs"}}}`)
	writeMountedModule(t, root, "lib/util.cjs", `module.exports = { where: "CJS-DECOY" };`)
	writeMountedModule(t, root, "lib/impl/real.cjs", `module.exports = { where: "CJS-REAL" };`)
	writeMountedModule(t, root, "index.js", `
const { where } = require("@scope/appc/lib/util");
exports.handler = function (event, context) { console.log("cjs=" + where); };
`)
	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.handler", `{}`, nil)
	if !r.OK {
		t.Fatalf("mounted CommonJS self-reference invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "cjs=CJS-REAL") {
		t.Fatalf("out = %q, want cjs=CJS-REAL (the manifest's require export condition)", r.Out)
	}
	if strings.Contains(r.Out, "CJS-DECOY") {
		t.Fatalf("self-reference resolved by filesystem layout instead of the manifest exports: %q", r.Out)
	}
}

// TestNodeRuntimeSourceMountGeneratedTSSelfReferenceUsesMountedExports proves a
// mounted TypeScript handler's self-reference survives transpilation WITHOUT an
// esbuild alias: the fake esbuild emits the self-reference as an EXTERNAL import
// (as the real pinned esbuild does with --packages=external) into the generated
// overlay under GENERATED_ROOT, and the shared hook resolves it through the
// mounted manifest's divergent exports map. It also pins that no --alias is ever
// passed to esbuild and that the rest of the transpile contract is unchanged.
func TestNodeRuntimeSourceMountGeneratedTSSelfReferenceUsesMountedExports(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeMountedModule(t, root, "package.json",
		`{"name":"@scope/appts","type":"module","exports":{"./lib/util":"./lib/impl/real-util.js","./lib/*":"./lib/*.js"}}`)
	writeMountedModule(t, root, "lib/util.js", `export const where = "TS-DECOY";`)
	writeMountedModule(t, root, "lib/impl/real-util.js", `export const where = "TS-REAL";`)
	writeMountedModule(t, root, "index.ts", `
import { where } from "@scope/appts/lib/util";
export function handler(event: { msg: string }, context: unknown): void { console.log("gen=" + where); }
`)
	logPath := filepath.Join(root, "esbuild-args.txt")
	writeBodyEsbuild(t, root, logPath,
		"import { where } from \"@scope/appts/lib/util\";\n"+
			"export function handler(event, context) { console.log(\"gen=\" + where); }\n")

	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.handler", `{"msg":"live"}`, nil)
	if !r.OK {
		t.Fatalf("mounted generated TS self-reference invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "gen=TS-REAL") {
		t.Fatalf("out = %q, want gen=TS-REAL (the generated bundle's external self-reference must resolve through the mounted manifest)", r.Out)
	}
	if strings.Contains(r.Out, "TS-DECOY") {
		t.Fatalf("generated self-reference resolved by filesystem layout instead of the manifest exports: %q", r.Out)
	}
	// The generated module must have landed in the generated overlay, not the mount.
	if _, err := os.Stat(filepath.Join(root, "gen", "index.mjs")); err != nil {
		t.Fatalf("expected the generated module under the overlay: %v", err)
	}
	argsRaw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read esbuild args: %v", err)
	}
	args := string(argsRaw)
	if strings.Contains(args, "--alias") {
		t.Errorf("esbuild must not receive a filesystem-layout self-reference alias; got:\n%s", args)
	}
	for _, want := range []string{"--bundle", "--packages=external", "--format=esm", "--outfile="} {
		if !strings.Contains(args, want) {
			t.Errorf("esbuild args missing %q; got:\n%s", want, args)
		}
	}
}

// TestNodeRuntimeSourceMountGeneratedBareDependencyAnchorsToDependency proves a
// generated TypeScript bundle's NORMAL bare dependency still anchors to the
// dependency image, over a conflicting host node_modules, even though the
// generated file lives outside the mount. (The generated overlay's node_modules
// symlink points at the dependency root; this pins the hook's re-anchor, which
// holds even when that symlink is unavailable.)
func TestNodeRuntimeSourceMountGeneratedBareDependencyAnchorsToDependency(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writePackage(t, filepath.Join(root, "app", "node_modules"), "shadowpkg", "DEP")
	writePackage(t, filepath.Join(root, "app", "src", "node_modules"), "shadowpkg", "HOST")
	writeMountedModule(t, root, "package.json", `{"type":"module"}`)
	writeMountedModule(t, root, "index.ts", `
import { marker } from "shadowpkg";
export function handler(event: { msg: string }, context: unknown): void { console.log("gendep=" + marker); }
`)
	logPath := filepath.Join(root, "esbuild-args.txt")
	writeBodyEsbuild(t, root, logPath,
		"import { marker } from \"shadowpkg\";\n"+
			"export function handler(event, context) { console.log(\"gendep=\" + marker); }\n")

	p := startNodeMounted(t, root)
	r := p.invoke(t, "index.handler", `{"msg":"live"}`, nil)
	if !r.OK {
		t.Fatalf("mounted generated dependency invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "gendep=DEP") {
		t.Fatalf("out = %q, want gendep=DEP (a generated bundle's bare dependency must anchor to the dependency image)", r.Out)
	}
	if strings.Contains(r.Out, "gendep=HOST") {
		t.Fatalf("host node_modules shadowed the dependency image for a generated bare import: %q", r.Out)
	}
}

// TestResolveHookPreloadSelfReferenceUsesMountedExports proves the shared hook
// resolves an app self-reference when PRELOADED with --import, which is exactly
// how a mounted Node entrypoint service consumes it (a service process never runs
// the bootstrap). The service module lives under the mount root and imports its
// own package by name through a divergent exports map.
func TestResolveHookPreloadSelfReferenceUsesMountedExports(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeMountedModule(t, root, "package.json",
		`{"name":"@scope/appsvc","type":"module","exports":{"./lib/util":"./lib/impl/real-util.js","./lib/*":"./lib/*.js"}}`)
	writeMountedModule(t, root, "lib/util.js", `export const where = "SVC-DECOY";`)
	writeMountedModule(t, root, "lib/impl/real-util.js", `export const where = "SVC-REAL";`)
	writeMountedModule(t, root, "app/service.mjs", `
import { where } from "@scope/appsvc/lib/util";
console.log("svc-self=" + where);
`)
	hookPath := filepath.Join(root, "relay", "resolve-hook.mjs")
	if err := os.WriteFile(hookPath, []byte(resolveHookForMounted(root)), 0o644); err != nil {
		t.Fatalf("write resolve hook: %v", err)
	}
	cmd := exec.Command("node", "--import", hookPath,
		filepath.Join(root, "app", "src", "app", "service.mjs"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("preloaded hook run failed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "svc-self=SVC-REAL") {
		t.Fatalf("out = %q, want svc-self=SVC-REAL (the preloaded hook must resolve the self-reference through the mounted manifest)", out)
	}
	if strings.Contains(string(out), "SVC-DECOY") {
		t.Fatalf("self-reference resolved by filesystem layout instead of the manifest exports: %q", out)
	}
}

func TestNodeRuntimeAsyncHandler(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export async function async_handler(event, context) {
  await new Promise((r) => setTimeout(r, 0));
  console.log("async " + event.msg);
}
`)
	p := startNode(t, root)
	r := p.invoke(t, "index.async_handler", `{"msg":"hi"}`, nil)
	if !r.OK {
		t.Fatalf("expected success for async handler, error: %s", r.Err)
	}
	if !strings.Contains(r.Out, "async hi") {
		t.Errorf("out = %q, want to contain 'async hi'", r.Out)
	}
}

func TestNodeRuntimeCapturedResultSegmentsAndPreservesWireValues(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function value(event) {
  if (event.mode === "unsupported") return 1n;
  if (event.mode === "oversized") return "x".repeat(1024 * 1024);
  return event.value;
}
`)
	p := startNode(t, root)

	const framePrefix = `{"type":"result","id":"t0","ok":true,"result":""}`
	valueBytes := channelResultCap - len(framePrefix)
	value := strings.Repeat("a", 4095) + "🙂" +
		strings.Repeat("a", valueBytes-4099)
	event, err := json.Marshal(map[string]string{"value": value})
	if err != nil {
		t.Fatalf("marshal large event: %v", err)
	}
	got := p.invokeCaptured(t, "index.value", string(event))
	if !got.OK {
		t.Fatalf("near-limit captured result failed: %s", got.Err)
	}
	if len(got.Frame) != channelResultCap {
		t.Fatalf("captured frame bytes = %d, want exact limit %d", len(got.Frame), channelResultCap)
	}
	var decoded string
	if err := json.Unmarshal(got.Result, &decoded); err != nil {
		t.Fatalf("decode captured string: %v", err)
	}
	if decoded != value {
		t.Fatal("captured near-limit string differs from the handler result")
	}

	negativeZero := p.invokeCaptured(t, "index.value", `{"value":-0}`)
	if !negativeZero.OK || string(negativeZero.Result) != "-0" {
		t.Fatalf("captured negative zero = %s (ok=%t), want -0", negativeZero.Result, negativeZero.OK)
	}

	unsupported := p.invokeCaptured(t, "index.value", `{"mode":"unsupported"}`)
	if unsupported.OK || unsupported.ErrorKind != "result_capture" ||
		unsupported.Err != "unsupported captured result" {
		t.Fatalf("unsupported capture = %+v, want safe result_capture diagnostic", unsupported)
	}

	oversized := p.invokeCaptured(t, "index.value", `{"mode":"oversized"}`)
	if oversized.OK || oversized.ErrorKind != "result_capture" ||
		oversized.Err != "captured result exceeds response limit" {
		t.Fatalf("oversized capture = %+v, want bounded result_capture diagnostic", oversized)
	}
}

// TestNodeRuntimeEventValueMatrixPreservedAndObservedNatively pins the
// arbitrary-JSON event contract: every value shape Relay may carry internally
// reaches the handler as its exact native JS value (the appended observation
// log proves the shape the handler saw, distinguishing null, arrays, and
// plain objects) and the captured result returns the event's exact wire bytes
// unchanged.
func TestNodeRuntimeEventValueMatrixPreservedAndObservedNatively(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	logPath := filepath.Join(root, "observed.log")
	writeModule(t, root, "index.mjs", fmt.Sprintf(`
import fs from "node:fs";

export function observe(event) {
  const kind =
    event === null ? "null"
    : Array.isArray(event) ? "array"
    : typeof event;
  fs.appendFileSync(%q, kind + "\t" + JSON.stringify(event) + "\n");
  return event;
}
`, logPath))
	p := startNode(t, root)

	matrix := []struct {
		event string
		kind  string
	}{
		{`{"k":"v"}`, "object"},
		{`[1,2]`, "array"},
		{`"hello"`, "string"},
		{`42`, "number"},
		{`true`, "boolean"},
		{`false`, "boolean"},
		{`null`, "null"},
		{`0`, "number"},
		{`""`, "string"},
		{`[]`, "array"},
		{`{}`, "object"},
	}
	for _, tc := range matrix {
		got := p.invokeCaptured(t, "index.observe", tc.event)
		if !got.OK {
			t.Fatalf("event %s: capture failed: %s", tc.event, got.Err)
		}
		if string(got.Result) != tc.event {
			t.Errorf(
				"event %s: captured result = %s, want the event bytes unchanged",
				tc.event, got.Result,
			)
		}
	}

	// The handler's own observation, in invocation order: the native shape
	// plus the value rendered the way it arrived on the wire.
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read observation log: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) != len(matrix) {
		t.Fatalf("observation lines = %d, want %d: %q", len(lines), len(matrix), raw)
	}
	for i, tc := range matrix {
		want := tc.kind + "\t" + tc.event
		if lines[i] != want {
			t.Errorf("observation %d = %q, want %q", i, lines[i], want)
		}
	}
}

// TestNodeRuntimeMissingEventRejectedBeforeHandler pins presence versus
// value: an invoke frame with no "event" member at all is a protocol
// violation — the bootstrap terminates without running the handler — while
// the matrix test above shows an explicit "event":null is an accepted payload.
func TestNodeRuntimeMissingEventRejectedBeforeHandler(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f() { console.log("handler-ran"); }`)
	p := startNode(t, root)
	req, err := json.Marshal(map[string]any{
		"type": "invoke", "id": "missing-event", "handler": "index.f",
		"env": nil, "captureResult": true,
		"context": defaultHandlerContext("index.f"),
	})
	if err != nil {
		t.Fatalf("marshal invocation without event: %v", err)
	}
	if err := channelWriteFrame(p.conn, req); err != nil {
		t.Fatalf("write invocation without event: %v", err)
	}
	expectFrameReadFails(t, p.conn, 5*time.Second)
	_ = p.closeChannel()
	if err := p.waitExit(t, 10*time.Second); err == nil {
		t.Fatalf("missing event must terminate the bootstrap; stderr:\n%s", p.stderrString())
	}
	if strings.Contains(p.stdoutString(), "handler-ran") {
		t.Fatal("handler ran before the missing event was rejected")
	}
}

// TestNodeRuntimeUncapturedUnsupportedAndOversizedReturnsSucceed pins the
// captureResult=false boundary: capture is never attempted, so a return value
// that COULD NOT be framed (a BigInt, a result over the response cap) still
// succeeds with the result member omitted and no result_capture
// discriminator. A later captured invocation then returns its own fresh
// value, proving neither the uncaptured returns nor an earlier capture
// leaves a stale result member on the channel.
func TestNodeRuntimeUncapturedUnsupportedAndOversizedReturnsSucceed(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function value(event) {
  if (event.mode === "unsupported") return 1n;
  if (event.mode === "oversized") return "x".repeat(1024 * 1024);
  return event.value;
}
`)
	p := startNode(t, root)

	uncaptured := []struct {
		name  string
		event string
	}{
		{"unsupported return", `{"mode":"unsupported"}`},
		{"oversized return", `{"mode":"oversized"}`},
		{"ordinary return", `{"value":"plain"}`},
	}
	// given one genuinely captured result before the uncaptured runs
	before := p.invokeWithID(t, "cap-before", "index.value",
		`{"value":"before"}`, true)
	if !before.OK || string(before.Result) != `"before"` {
		t.Fatalf("baseline capture = %+v, want the raw result", before)
	}
	for _, tc := range uncaptured {
		// when the handler returns without result capture requested
		got := p.invokeWithID(t, "uncap", "index.value", tc.event, false)
		// then the invocation succeeds with NO result member at all
		if !got.OK {
			t.Fatalf("%s: uncaptured invoke failed: %s", tc.name, got.Err)
		}
		if got.ErrorKind != "" {
			t.Errorf("%s: errorKind = %q, want no capture failure", tc.name, got.ErrorKind)
		}
		if got.Result != nil {
			t.Errorf("%s: result = %s, want the member omitted", tc.name, got.Result)
		}
	}

	// when the next invocation requests capture again
	fresh := p.invokeWithID(t, "cap-fresh", "index.value",
		`{"value":"fresh"}`, true)
	// then it carries exactly its own value: no stale result leaks
	if !fresh.OK || string(fresh.Result) != `"fresh"` {
		t.Fatalf("captured reuse = %+v, want a fresh exact result", fresh)
	}
}

// TestNodeRuntimeInvocationIdBoundByResultCaptureEnvelope pins the id bound
// against the LARGEST fixed result envelope: an ASCII id of length
// channelResultCap-47 (1,048,529) still fits an ordinary empty error frame
// (47+L == 1 MiB exactly) but overflows the result_capture error envelope
// (76+L == 1,048,605), so it must be refused as a protocol failure BEFORE the
// handler runs. The largest id that still fits the result_capture envelope
// (76+L == 1 MiB exactly) is accepted and executes, which pins the bound to
// that envelope rather than to "ids above some other size".
func TestNodeRuntimeInvocationIdBoundByResultCaptureEnvelope(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	fittingMarker := filepath.Join(root, "ran-fitting")
	oversizedMarker := filepath.Join(root, "ran-oversized")
	writeModule(t, root, "index.mjs", `
import { writeFileSync } from "node:fs";
export function mark(event, context) {
  writeFileSync(event.marker, "ran");
}
`)
	p := startNode(t, root)

	// given the largest id whose empty result_capture envelope still fits
	fittingID := strings.Repeat("a", channelResultCap-76)
	// when a captured invoke carries it
	got := p.invokeWithID(t, fittingID, "index.mark",
		`{"marker":`+quote(fittingMarker)+`}`, true)
	// then it is accepted and the handler runs
	if !got.OK {
		t.Fatalf("id at the result_capture envelope bound must be accepted: %s", got.Err)
	}
	if _, err := os.Stat(fittingMarker); err != nil {
		t.Fatalf("handler did not run for the accepted id: %v", err)
	}

	// given an id that fits ONLY the ordinary empty error frame (47+L == 1 MiB)
	oversizedID := strings.Repeat("a", channelResultCap-47)
	if len(oversizedID) != 1_048_529 {
		t.Fatalf("oversized id length = %d, want 1048529", len(oversizedID))
	}
	// when a captured invoke carries it
	p.writeInvoke(t, oversizedID, "index.mark",
		`{"marker":`+quote(oversizedMarker)+`}`, true)
	// then the protocol rejects it and closes the channel
	expectFrameReadFails(t, p.conn, 5*time.Second)
	_ = p.conn.SetDeadline(time.Time{})
	if _, err := os.Stat(oversizedMarker); err == nil {
		t.Fatal("handler ran before the oversized id was rejected")
	}
	_ = p.closeChannel()
	if err := p.waitExit(t, 10*time.Second); err == nil {
		t.Fatalf("an id past the response cap must terminate the bootstrap; stderr:\n%s", p.stderrString())
	}
}

// TestNodeRuntimeOversizedCaptureAtExactResponseCap pins the bounded capture
// diagnostic AT the response limit: an ASCII id of length
// channelResultCap-76-len(captureError) (1,048,462) leaves exactly the
// diagnostic's bytes inside the 1 MiB cap, so an oversized captured return must
// still be emitted as a result_capture error frame of EXACTLY channelResultCap
// bytes — parseable, carrying the echoed id and the untruncated diagnostic —
// instead of being dropped or tearing the channel down.
func TestNodeRuntimeOversizedCaptureAtExactResponseCap(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function value(event) {
  if (event.mode === "oversized") return "x".repeat(1024 * 1024);
  return event.value;
}
`)
	p := startNode(t, root)

	const captureError = "captured result exceeds response limit"
	id := strings.Repeat("a", channelResultCap-76-len(captureError))
	if len(id) != 1_048_462 {
		t.Fatalf("id length = %d, want 1048462", len(id))
	}

	// when the captured return is too large to encode, then the bounded
	// result_capture error frame lands exactly on the cap and stays parseable
	// (invokeWithID parses it and fails the test if it does not).
	got := p.invokeWithID(t, id, "index.value", `{"mode":"oversized"}`, true)
	if len(got.Frame) != channelResultCap {
		t.Fatalf("result frame bytes = %d, want exactly the response cap %d", len(got.Frame), channelResultCap)
	}
	if got.OK || got.ErrorKind != "result_capture" || got.Err != captureError {
		t.Fatalf("oversized capture = ok:%t kind:%q err:%q, want the bounded result_capture diagnostic",
			got.OK, got.ErrorKind, got.Err)
	}

	// the exact-cap frame is not a channel failure: the warm process keeps
	// serving.
	after := p.invokeCaptured(t, "index.value", `{"value":"still-alive"}`)
	if !after.OK || string(after.Result) != `"still-alive"` {
		t.Fatalf("post-cap invoke = %+v, want a healthy channel", after)
	}
}

func TestNodeRuntimeTraceContextIsolatedAcrossInvocations(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
import { context as otelContext } from "@opentelemetry/api";
export async function inspect(event, context) {
  await new Promise((resolve) => setTimeout(resolve, 0));
  console.log("trace=" + (otelContext.active().parent ?? "root"));
  if (event.fail) throw new Error("trace failure");
}
`)
	p := startNode(t, root)

	r1 := p.invokeTrace(t, "index.inspect", `{"fail":false}`, nil, map[string]string{
		"traceparent": "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
	})
	if !r1.OK || !strings.Contains(r1.Out, "trace=00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01") {
		t.Fatalf("traced invoke = %+v", r1)
	}
	r2 := p.invokeTrace(t, "index.inspect", `{"fail":true}`, nil, map[string]string{
		"traceparent": "00-cccccccccccccccccccccccccccccccc-dddddddddddddddd-01",
	})
	if r2.OK || !strings.Contains(r2.Out, "trace=00-cccccccccccccccccccccccccccccccc-dddddddddddddddd-01") {
		t.Fatalf("failed traced invoke = %+v", r2)
	}
	r3 := p.invoke(t, "index.inspect", `{}`, nil)
	if !r3.OK || !strings.Contains(r3.Out, "trace=root") {
		t.Fatalf("post-failure context = %+v, want restored root context", r3)
	}
}

// TestNodeRuntimeHandlerWithoutOtelAPIIsBestEffort pins the fully-uninstalled
// degradation contract: an application tree with NO @opentelemetry/api
// package at all must not fail valid handlers — telemetry setup degrades
// best-effort (withParent runs the callback without context when the
// API/context setup is unavailable), the handler's own output is unaffected,
// the warm channel keeps serving with persisted module state, and the process
// still exits 0 when Relay closes the channel.
func TestNodeRuntimeHandlerWithoutOtelAPIIsBestEffort(t *testing.T) {
	requireNode(t)
	// Deliberately NO API package: neither the stub nor the official
	// singleton — the fully-uninstalled application shape.
	root := appRootWithoutOtel(t)
	writeModule(t, root, "index.mjs", `
const counter = { n: 0 };

export function plain(event, context) {
  counter.n += 1;
  console.log("plain-ok " + event.msg + " n=" + counter.n);
}

export async function asyncPlain(event, context) {
  await new Promise((resolve) => setTimeout(resolve, 10));
  console.log("async-ok " + event.msg);
}
`)
	p := startNode(t, root)

	// Given no API package anywhere, when a valid handler is invoked, then it
	// succeeds and its output is untouched.
	r1 := p.invoke(t, "index.plain", `{"msg":"one"}`, nil)
	if !r1.OK {
		t.Fatalf("a valid handler must succeed without the OTel API: %s", r1.Err)
	}
	if !strings.Contains(r1.Out, "plain-ok one n=1") {
		t.Errorf("out = %q, want the handler's own output", r1.Out)
	}
	// The degradation is observable and best-effort: telemetry announces the
	// missing API as a warning, never as an invocation failure.
	if !strings.Contains(p.stderrString(), "OpenTelemetry API unavailable") {
		t.Errorf("stderr = %q, want the best-effort missing-API warning", p.stderrString())
	}

	// An async handler also runs: no context carrier is available, but the
	// callback still executes across the await boundary.
	r2 := p.invoke(t, "index.asyncPlain", `{"msg":"two"}`, nil)
	if !r2.OK {
		t.Fatalf("a valid async handler must succeed without the OTel API: %s", r2.Err)
	}
	if !strings.Contains(r2.Out, "async-ok two") {
		t.Errorf("async out = %q, want the handler's own output", r2.Out)
	}

	// Channel health: the same warm process keeps serving with persisted
	// module state, and the only exit is the clean channel close.
	r3 := p.invoke(t, "index.plain", `{"msg":"three"}`, nil)
	if !r3.OK || !strings.Contains(r3.Out, "plain-ok three n=2") {
		t.Errorf("third invoke = %+v, want the warm process still serving with persisted module state", r3)
	}
	if err := p.closeChannel(); err != nil {
		t.Fatalf("close channel: %v", err)
	}
	if err := p.waitExit(t, 10*time.Second); err != nil {
		t.Fatalf("bootstrap did not exit 0 on channel close: %v; stderr:\n%s", err, p.stderrString())
	}
}

func TestNodeRuntimeHandlerErrorKeepsProcessAlive(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
const counter = { n: 0 };

export function count(event, context) {
  counter.n += 1;
  console.log("count=" + counter.n);
}

export function boom(event, context) {
  throw new Error("kaboom");
}
`)
	p := startNode(t, root)

	r := p.invoke(t, "index.boom", `{}`, nil)
	if r.OK {
		t.Fatal("expected the raising handler to fail the invocation")
	}
	if !strings.Contains(r.Err, "kaboom") {
		t.Errorf("error = %q, want it to contain 'kaboom'", r.Err)
	}
	// A missing handler/module is an invocation failure too, not a crash.
	rMissing := p.invoke(t, "index.absent", `{}`, nil)
	if rMissing.OK || !rMissing.hasErrorText("has no function") {
		t.Errorf("missing export = %+v, want an ok:false with 'has no function'", rMissing)
	}
	// The process must stay healthy: a THIRD invocation succeeds and module
	// state survived.
	r2 := p.invoke(t, "index.count", `{}`, nil)
	if !r2.OK || !strings.Contains(r2.Out, "count=1") {
		t.Fatalf("post-error invoke = %+v, want count=1 on a healthy container", r2)
	}
}

func TestNodeRuntimeMissingModule(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	p := startNode(t, root)
	r := p.invoke(t, "absent.exists", `{}`, nil)
	if r.OK {
		t.Fatal("expected failure for missing module")
	}
	if !r.hasErrorText("module not found") {
		t.Errorf("error = %q, want 'module not found'", r.Err)
	}
}

// TestNodeRuntimeBrokenImport keeps the regression test for the module
// resolution bug: a module that exists but imports a missing dependency must
// surface the REAL import error, not a "module not found" message, and the
// container (bootstrap process) stays healthy.
func TestNodeRuntimeBrokenImport(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
import "missing-package";
export function f(event, context) {}
`)
	p := startNode(t, root)
	r := p.invoke(t, "index.f", `{}`, nil)
	if r.OK {
		t.Fatal("expected failure for broken import")
	}
	if strings.Contains(r.Err, "module not found") {
		t.Errorf("broken import must NOT be reported as 'module not found', error: %s", r.Err)
	}
	if !strings.Contains(r.Err, "missing-package") {
		t.Errorf("error = %q, expected the real import error to mention 'missing-package'", r.Err)
	}
	r2 := p.invoke(t, "index.f", `{}`, nil)
	if r2.OK || !r2.hasErrorText("missing-package") {
		t.Errorf("second invoke = %+v, want the same real failure (cached import), not a crash", r2)
	}
}

func TestNodeRuntimeEnvRotation(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function env(event, context) {
  console.log("VAR=" + (process.env.VAR ?? ""));
}
`)
	p := startNode(t, root)

	r1 := p.invoke(t, "index.env", `{}`, map[string]string{"VAR": "one", "SECRET": "aaa"})
	if !r1.OK || !strings.Contains(r1.Out, "VAR=one") {
		t.Fatalf("first env invoke: %+v, want VAR=one", r1)
	}
	r2 := p.invoke(t, "index.env", `{}`, map[string]string{"VAR": "two"})
	if !r2.OK || !strings.Contains(r2.Out, "VAR=two") {
		t.Fatalf("second env invoke: %+v, want VAR=two (rotated)", r2)
	}
}

// TestNodeRuntimeEnvAppliedExactlyAcrossInvocations proves the bootstrap applies
// each request frame's env EXACTLY on the reused process: a key present in
// invocation 1 and absent in invocation 2 is removed (or restored to its
// pre-Relay baseline), unrelated OS/system/container variables are preserved,
// and RELAY_HANDLER is overwritten every invocation.
func TestNodeRuntimeEnvAppliedExactlyAcrossInvocations(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function show(event, context) {
  const e = process.env;
  console.log("FOO=" + (e.FOO ?? "<unset>"));
  console.log("BAR=" + (e.BAR ?? "<unset>"));
  console.log("BASELINE=" + (e.RELAY_TEST_BASELINE ?? "<unset>"));
  console.log("SYSTEM=" + (e.RELAY_TEST_SYSTEM ?? "<unset>"));
  console.log("HANDLER=" + (e.RELAY_HANDLER ?? "<unset>"));
}
`)
	p := startNode(t, root)

	// Invocation 1 carries FOO and BAR plus an override of an existing baseline
	// variable.
	r1 := p.invoke(t, "index.show", `{}`, map[string]string{
		"FOO": "one", "BAR": "bar1", "RELAY_TEST_BASELINE": "overridden",
	})
	if !r1.OK {
		t.Fatalf("invoke 1 failed: %s", r1.Err)
	}
	for _, want := range []string{"FOO=one", "BAR=bar1", "BASELINE=overridden", "SYSTEM=system-value", "HANDLER=index.show"} {
		if !strings.Contains(r1.Out, want) {
			t.Fatalf("invoke 1 out = %q, want %q", r1.Out, want)
		}
	}

	// Invocation 2 carries ONLY FOO: BAR must be gone, and the baseline override
	// must be restored to the process's original value. System env is intact.
	r2 := p.invoke(t, "index.show", `{}`, map[string]string{"FOO": "two"})
	if !r2.OK {
		t.Fatalf("invoke 2 failed: %s", r2.Err)
	}
	for _, want := range []string{"FOO=two", "BAR=<unset>", "BASELINE=process-baseline", "SYSTEM=system-value"} {
		if !strings.Contains(r2.Out, want) {
			t.Fatalf("invoke 2 out = %q, want %q (removed key must not leak forward)", r2.Out, want)
		}
	}

	// Invocation 3 carries NO env: FOO must be removed too.
	r3 := p.invoke(t, "index.show", `{}`, nil)
	if !r3.OK {
		t.Fatalf("invoke 3 failed: %s", r3.Err)
	}
	for _, want := range []string{"FOO=<unset>", "BAR=<unset>", "BASELINE=process-baseline", "SYSTEM=system-value"} {
		if !strings.Contains(r3.Out, want) {
			t.Fatalf("invoke 3 out = %q, want %q", r3.Out, want)
		}
	}
}

// TestNodeRuntimeEnvCleanupAfterHandlerFailure proves the top-of-request
// cleanup is robust even when the previous handler failed: a key applied for a
// failing invocation is still removed on the next request.
func TestNodeRuntimeEnvCleanupAfterHandlerFailure(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function boom(event, context) {
  throw new Error("kaboom");
}
export function show(event, context) {
  console.log("TOKEN=" + (process.env.TOKEN ?? "<unset>"));
}
`)
	p := startNode(t, root)

	r1 := p.invoke(t, "index.boom", `{}`, map[string]string{"TOKEN": "secret-v1"})
	if r1.OK {
		t.Fatal("expected the raising handler to fail")
	}
	r2 := p.invoke(t, "index.show", `{}`, nil)
	if !r2.OK {
		t.Fatalf("post-failure invoke failed: %s", r2.Err)
	}
	if !strings.Contains(r2.Out, "TOKEN=<unset>") {
		t.Fatalf("out = %q, want TOKEN=<unset> (cleanup must run even after a failed handler)", r2.Out)
	}
}

// TestNodeRuntimeNoEnvValueLeaks proves the bootstrap never writes an env value
// to a response error or operator-visible stderr: a resolved secret value is
// visible only to the handler through process.env.
func TestNodeRuntimeNoEnvValueLeaks(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function leak(event, context) {
  console.log("value=" + (process.env.SUPER_SECRET ?? ""));
  throw new Error("handler failed");
}
`)
	p := startNode(t, root)
	const secret = "CANARY-SECRET-VALUE-abc123"
	r := p.invoke(t, "index.leak", `{}`, map[string]string{"SUPER_SECRET": secret})
	if r.OK {
		t.Fatal("expected the raising handler to fail")
	}
	if strings.Contains(r.Err, secret) {
		t.Fatalf("response error leaked the secret value: %q", r.Err)
	}
	if !strings.Contains(r.Out, "value="+secret) {
		t.Fatalf("handler must observe its own env value; out = %q", r.Out)
	}
	// stderr carries the handler failure text only, never the env value.
	if strings.Contains(p.stderrString(), secret) {
		t.Fatalf("stderr leaked the secret value:\n%s", p.stderrString())
	}
}

// TestNodeRuntimeChannelCloseExitsZero pins the lifecycle: after Relay is
// done with its authenticated connection the container exits 0 cleanly.
func TestNodeRuntimeChannelCloseExitsZero(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f(event, context) {}`)
	p := startNode(t, root)
	r := p.invoke(t, "index.f", `{}`, nil)
	if !r.OK {
		t.Fatalf("invoke failed: %s", r.Err)
	}
	if err := p.closeChannel(); err != nil {
		t.Fatalf("close channel: %v", err)
	}
	if err := p.waitExit(t, 10*time.Second); err != nil {
		t.Fatalf("bootstrap did not exit 0 on channel close: %v; stderr:\n%s", err, p.stderrString())
	}
}

// TestNodeRuntimeMalformedFrameIsFatal pins authenticated-phase framing: a
// malformed JSON payload on the authenticated channel is a fatal protocol
// failure — the channel closes, no result arrives, and the process exits
// NONZERO so Relay discards the container (mjs stop(1)).
func TestNodeRuntimeMalformedFrameIsFatal(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f(event, context) {}`)
	p := startNode(t, root)
	if err := channelWriteFrame(p.conn, []byte("this is not json")); err != nil {
		t.Fatalf("write malformed frame: %v", err)
	}
	expectFrameReadFails(t, p.conn, 5*time.Second)
	_ = p.closeChannel()
	if err := p.waitExit(t, 10*time.Second); err == nil {
		t.Fatalf("a malformed authenticated frame must exit nonzero; stderr:\n%s", p.stderrString())
	}
}

func TestNodeRuntimeMissingCaptureResultIsFatalBeforeHandler(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f() { console.log("handler-ran"); }`)
	p := startNode(t, root)
	req, err := json.Marshal(map[string]any{
		"type": "invoke", "id": "missing-capture", "handler": "index.f",
		"event": map[string]any{}, "env": nil,
		"context": defaultHandlerContext("index.f"),
	})
	if err != nil {
		t.Fatalf("marshal invocation without captureResult: %v", err)
	}
	if err := channelWriteFrame(p.conn, req); err != nil {
		t.Fatalf("write invocation without captureResult: %v", err)
	}
	expectFrameReadFails(t, p.conn, 5*time.Second)
	_ = p.closeChannel()
	if err := p.waitExit(t, 10*time.Second); err == nil {
		t.Fatalf("missing captureResult must terminate the bootstrap; stderr:\n%s", p.stderrString())
	}
	if strings.Contains(p.stdoutString(), "handler-ran") {
		t.Fatal("handler ran before missing captureResult was rejected")
	}
}

// TestNodeRuntimeResultFrameContract pins the result frame itself: a single
// line (no in-band newline delimiter), parseable JSON, type=result, and the
// echoed request id — validated on every exchange by the invoke helper and
// re-asserted on the raw payload here.
func TestNodeRuntimeResultFrameContract(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f(event, context) { console.log("print-line"); }`)
	p := startNode(t, root)
	r := p.invoke(t, "index.f", `{}`, nil)
	if !r.OK {
		t.Fatalf("invoke failed: %s", r.Err)
	}
	if strings.Contains(r.Frame, "\n") {
		t.Errorf("result frame %q must be EXACTLY one line", r.Frame)
	}
	if !json.Valid([]byte(r.Frame)) {
		t.Errorf("result frame payload %q must be valid JSON", r.Frame)
	}
	var resp respFrame
	if err := json.Unmarshal([]byte(r.Frame), &resp); err != nil {
		t.Fatalf("result frame must unmarshal: %v", err)
	}
	if resp.Type != "result" || resp.ID == "" {
		t.Errorf("resp = %+v, want type=result with a non-empty id", resp)
	}
	// Channel/log separation: the protocol never touches stdout.
	if strings.Contains(p.stdoutString(), `"type":"result"`) ||
		strings.Contains(p.stdoutString(), `"type":"invoke"`) ||
		strings.Contains(p.stdoutString(), `"mac"`) ||
		strings.Contains(p.stdoutString(), "@@RELAY@@") {
		t.Errorf("protocol data leaked to stdout:\n%s", p.stdoutString())
	}
	if !strings.Contains(r.Out, "print-line") {
		t.Errorf("stdout out = %q, want the native print", r.Out)
	}
	if !utf8.ValidString(p.stdoutString()) {
		t.Error("stdout must remain valid text (no binary frame headers)")
	}
}

// resultFrameCap is the contract's result payload cap (1 MiB), mirrored here
// to avoid an import cycle with the Go runtime package; the error string itself
// is additionally bounded by channelErrorCap (64 KiB).
const resultFrameCap = 1 << 20

// TestNodeRuntimeErrorFrameBound pins the error-frame bounds across ASCII,
// multibyte, emoji, accented, and control/escaped text: the emitted frame stays
// within the 1 MiB result cap in UTF-8 bytes, its error field within 64 KiB,
// it remains parseable JSON with a non-empty id and ok:false, and the process
// stays healthy afterwards.
func TestNodeRuntimeErrorFrameBound(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function short(event, context) { throw new Error("short ascii"); }
export function long(event, context) { throw new Error("x".repeat(100000)); }
export function multi(event, context) { throw new Error("é".repeat(100000)); }
export function emoji(event, context) { throw new Error("😀".repeat(40000)); }
export function accented(event, context) { throw new Error("àéîõü".repeat(30000)); }
export function control(event, context) { throw new Error("\t\n\u0000\u0007".repeat(30000)); }
`)
	p := startNode(t, root)

	for _, tc := range []struct {
		name    string
		handler string
	}{
		{"short ascii", "index.short"},
		{"long ascii", "index.long"},
		{"multibyte", "index.multi"},
		{"emoji", "index.emoji"},
		{"accented", "index.accented"},
		{"control", "index.control"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := p.invoke(t, tc.handler, `{}`, nil)
			if r.OK {
				t.Fatal("expected the raising handler to fail the invocation")
			}
			if len(r.Frame) > resultFrameCap {
				t.Fatalf("frame length %d exceeds the result cap %d", len(r.Frame), resultFrameCap)
			}
			if !utf8.ValidString(r.Frame) {
				t.Fatal("frame must be valid UTF-8")
			}
			var resp respFrame
			if err := json.Unmarshal([]byte(r.Frame), &resp); err != nil {
				t.Fatalf("frame must be valid parseable JSON: %v (%q)", err, r.Frame)
			}
			if resp.ID == "" || resp.OK {
				t.Fatalf("resp = %+v, want a non-empty id and ok:false for the handler error", resp)
			}
			if resp.Error == "" {
				t.Fatal("expected a non-empty bounded error string")
			}
			if len(resp.Error) > channelErrorCap {
				t.Fatalf("error length %d exceeds the %d-byte diagnostic cap", len(resp.Error), channelErrorCap)
			}
			// The process must stay healthy after an oversized error.
			ok := p.invoke(t, "index.short", `{}`, nil)
			if ok.OK {
				t.Fatal("expected the short handler to also fail")
			}
		})
	}
}

// TestNodeRuntimeHandlerContextValues verifies the handler's second argument
// carries the frame's execution identity as camelCase fields: the stable
// request ID, the confirmed attempt and configured budget, the ISO-8601
// deadline passed through verbatim, the optional message and trace IDs, and
// the app/handler. The event payload stays verbatim and the handler is always
// called with exactly two arguments.
func TestNodeRuntimeHandlerContextValues(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function show(event, context) {
  console.log("event=" + event.msg);
  console.log("requestId=" + context.requestId);
  console.log("attempt=" + context.attempt);
  console.log("maxAttempts=" + context.maxAttempts);
  console.log("deadline=" + context.deadline);
  console.log("messageId=" + context.messageId);
  console.log("traceId=" + context.traceId);
  console.log("app=" + context.app);
  console.log("handler=" + context.handler);
  console.log("argc=" + arguments.length);
}
`)
	p := startNode(t, root)

	r := p.invokeFrame(t, "index.show", `{"msg":"hi"}`, nil, nil, map[string]any{
		"requestId":   "event:m-7:app/index.show",
		"attempt":     2,
		"maxAttempts": 4,
		"deadline":    "2031-04-05T06:07:08.123456789Z",
		"messageId":   "m-7",
		"traceId":     "4bf92f3577b34da6a3ce929d0e0e4736",
		"app":         "app",
		"handler":     "index.show",
	})
	if !r.OK {
		t.Fatalf("invoke failed: %s", r.Err)
	}
	for _, want := range []string{
		"event=hi",
		"requestId=event:m-7:app/index.show",
		"attempt=2",
		"maxAttempts=4",
		"deadline=2031-04-05T06:07:08.123456789Z",
		"messageId=m-7",
		"traceId=4bf92f3577b34da6a3ce929d0e0e4736",
		"app=app",
		"handler=index.show",
		"argc=2",
	} {
		if !strings.Contains(r.Out, want) {
			t.Errorf("out = %q, want it to contain %q", r.Out, want)
		}
	}
}

// TestNodeRuntimeHandlerContextRequired pins the strict context contract: a
// frame whose context is missing or not an object is a PROTOCOL violation —
// the authenticated channel closes before any handler runs (no result, no side
// effect), and the process exits nonzero so Relay discards the container. Each
// case needs a fresh process because one violation ends the session.
func TestNodeRuntimeHandlerContextRequired(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function shouldNotRun(event, context) {
  console.log("handler-ran");
}
`)
	for _, tc := range []struct {
		name    string
		context any
	}{
		{name: "missing"},
		{name: "null", context: json.RawMessage("null")},
		{name: "string", context: "invalid"},
		{name: "array", context: []any{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := startNode(t, root)
			r := p.invokeFrame(t, "index.shouldNotRun", `{}`, nil, nil, tc.context)
			if r.OK {
				t.Fatal("invocation succeeded without an object context")
			}
			// No result frame arrives: the channel closes instead.
			expectFrameReadFails(t, p.conn, 5*time.Second)
			if strings.Contains(p.stdoutString(), "handler-ran") {
				t.Errorf("handler ran despite invalid context: %q", p.stdoutString())
			}
			_ = p.closeChannel()
			if err := p.waitExit(t, 10*time.Second); err == nil {
				t.Errorf("a context violation must exit nonzero; stderr:\n%s", p.stderrString())
			}
		})
	}
}

// TestNodeRuntimeHandlerContextOptionalMetadataAbsent verifies the optional
// broker and trace identities stay undefined when the frame omits them (a
// state-free execution): they are optional, never fabricated by the bootstrap.
func TestNodeRuntimeHandlerContextOptionalMetadataAbsent(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function opt(event, context) {
  console.log("messageId=" + context.messageId);
  console.log("traceId=" + context.traceId);
}
`)
	p := startNode(t, root)

	r := p.invokeFrame(t, "index.opt", `{}`, nil, nil, map[string]any{
		"requestId":   "manual-1",
		"attempt":     1,
		"maxAttempts": 1,
		"deadline":    "2031-01-01T00:00:00Z",
		"app":         "fn",
		"handler":     "index.opt",
	})
	if !r.OK {
		t.Fatalf("invoke failed: %s", r.Err)
	}
	if !strings.Contains(r.Out, "messageId=undefined") {
		t.Errorf("out = %q, want messageId=undefined when the frame omits messageId", r.Out)
	}
	if !strings.Contains(r.Out, "traceId=undefined") {
		t.Errorf("out = %q, want traceId=undefined when the frame omits traceId", r.Out)
	}
}

// TestNodeRuntimeHandlerContextRemainingTime verifies getRemainingTimeMs()
// against a future deadline (positive and bounded by the configured span), an
// expired deadline (clamped to zero), and the zero instant the protocol emits
// for a context with no deadline (also zero, never negative).
func TestNodeRuntimeHandlerContextRemainingTime(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function remain(event, context) {
  console.log("ms=" + context.getRemainingTimeMs());
}
`)
	p := startNode(t, root)

	ctxFor := func(deadline string) map[string]any {
		return map[string]any{
			"requestId":   "req-1",
			"attempt":     1,
			"maxAttempts": 1,
			"deadline":    deadline,
			"app":         "fn",
			"handler":     "index.remain",
		}
	}
	remaining := func(t *testing.T, deadline string) int {
		t.Helper()
		r := p.invokeFrame(t, "index.remain", `{}`, nil, nil, ctxFor(deadline))
		if !r.OK {
			t.Fatalf("invoke with deadline %q failed: %s", deadline, r.Err)
		}
		// The invocation window carries the START/END lifecycle lines beside
		// the handler's console output, which the formatter prefixes with a
		// timestamp and level; read the LAST ms=<int> value in the window.
		msText := ""
		for _, line := range strings.Split(r.Out, "\n") {
			if _, v, ok := strings.Cut(line, "ms="); ok && v != "" {
				msText = v
			}
		}
		if msText == "" {
			t.Fatalf("out = %q, want an ms=<int> line", r.Out)
		}
		ms, err := strconv.Atoi(msText)
		if err != nil {
			t.Fatalf("remaining %q is not an integer: %v", msText, err)
		}
		return ms
	}

	futureDeadline := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	future := remaining(t, futureDeadline)
	if future <= 3_590_000 || future > 3_600_000 {
		t.Errorf("remaining for a +1h deadline = %d ms, want within (3590000, 3600000]", future)
	}
	if got := remaining(t, "2000-01-01T00:00:00Z"); got != 0 {
		t.Errorf("remaining for an expired deadline = %d, want 0 (clamped)", got)
	}
	if got := remaining(t, "0001-01-01T00:00:00Z"); got != 0 {
		t.Errorf("remaining for the zero instant = %d, want 0 (clamped)", got)
	}
}

// TestNodeRuntimeHandlerContextFreshPerInvocation proves the warm, reused
// process builds a fresh context per request: each invocation sees its own
// frame's request ID (no leakage from the previous one) and a distinct object
// identity even though the module state persists.
func TestNodeRuntimeHandlerContextFreshPerInvocation(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
let prev = null;

export function remember(event, context) {
  console.log("fresh=" + (context !== prev));
  console.log("requestId=" + context.requestId);
  prev = context;
}
`)
	p := startNode(t, root)

	ctxFor := func(requestID string) map[string]any {
		return map[string]any{
			"requestId":   requestID,
			"attempt":     1,
			"maxAttempts": 3,
			"deadline":    "2031-01-01T00:00:00Z",
			"app":         "fn",
			"handler":     "index.remember",
		}
	}
	r1 := p.invokeFrame(t, "index.remember", `{}`, nil, nil, ctxFor("event:m-a:fn/remember"))
	if !r1.OK {
		t.Fatalf("first invoke failed: %s", r1.Err)
	}
	r2 := p.invokeFrame(t, "index.remember", `{}`, nil, nil, ctxFor("event:m-b:fn/remember"))
	if !r2.OK {
		t.Fatalf("second invoke failed: %s", r2.Err)
	}
	for i, r := range []invokeResult{r1, r2} {
		if !strings.Contains(r.Out, "fresh=true") {
			t.Errorf("invoke %d out = %q, want fresh=true (a new context object per invocation)", i+1, r.Out)
		}
	}
	if !strings.Contains(r1.Out, "requestId=event:m-a:fn/remember") {
		t.Errorf("first out = %q, want its own request ID", r1.Out)
	}
	if !strings.Contains(r2.Out, "requestId=event:m-b:fn/remember") {
		t.Errorf("second out = %q, want its own request ID (no leakage from the first)", r2.Out)
	}
}

// writeMarkerModule writes a handler that records its execution in a marker
// file, so a rejection test can prove NO handler side effect occurred.
func writeMarkerModule(t *testing.T, root string) string {
	t.Helper()
	marker := filepath.Join(root, "RAN-marker")
	writeModule(t, root, "index.mjs", fmt.Sprintf(`
import { writeFileSync } from "node:fs";
export function mark(event, context) {
  writeFileSync(%q, "ran");
}
`, marker))
	return marker
}

// TestNodeRuntimeHelloVersionBooleanRejected pins strict version typing: the
// JSON boolean true is `!== 1` in JS, so a hello carrying it is rejected
// before authentication, the listener survives, and a valid peer connects.
func TestNodeRuntimeHelloVersionBooleanRejected(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f(event, context) {}`)
	p := startNodeUnauthenticated(t, root)

	conn := p.dialChannel(t, 5*time.Second)
	raw := fmt.Sprintf(`{"type":"hello","version":true,"nonce":%q}`, strings.Repeat("a", 64))
	if err := channelWriteFrame(conn, []byte(raw)); err != nil {
		t.Fatalf("write boolean-version hello: %v", err)
	}
	expectFrameReadFails(t, conn, 5*time.Second)
	_ = conn.Close()

	conn2 := p.reconnect(t)
	defer conn2.Close()
	p.conn = conn2
	r := p.invoke(t, "index.f", `{}`, nil)
	if !r.OK {
		t.Fatalf("invoke after the rejected hello failed: %s", r.Err)
	}
}

// TestNodeRuntimeHelloVersionLegacyOneRejected pins the version negotiation: a
// well-formed hello carrying the legacy integer version 1 is rejected before
// authentication, the listener survives, and a current-version peer connects.
func TestNodeRuntimeHelloVersionLegacyOneRejected(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f(event, context) {}`)
	p := startNodeUnauthenticated(t, root)

	conn := p.dialChannel(t, 5*time.Second)
	raw := fmt.Sprintf(`{"type":"hello","version":1,"nonce":%q}`, strings.Repeat("a", 64))
	if err := channelWriteFrame(conn, []byte(raw)); err != nil {
		t.Fatalf("write legacy-version hello: %v", err)
	}
	expectFrameReadFails(t, conn, 5*time.Second)
	_ = conn.Close()

	conn2 := p.reconnect(t)
	defer conn2.Close()
	p.conn = conn2
	r := p.invoke(t, "index.f", `{}`, nil)
	if !r.OK {
		t.Fatalf("invoke after the rejected legacy hello failed: %s", r.Err)
	}
}

// TestNodeRuntimeReadyVersionBooleanRejected pins the same strict typing on
// Relay's ready frame: version:true fails authentication, the peer is closed,
// and the listener survives for the correct ready.
func TestNodeRuntimeReadyVersionBooleanRejected(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f(event, context) {}`)
	p := startNodeUnauthenticated(t, root)

	conn := p.dialChannel(t, 5*time.Second)
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	hello, _ := json.Marshal(map[string]any{
		"type": "hello", "version": channelProtocolVersion, "nonce": strings.Repeat("b", 64),
	})
	if err := channelWriteFrame(conn, hello); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	if _, err := channelReadFrame(conn, channelHandshakeCap); err != nil {
		t.Fatalf("read auth: %v", err)
	}
	ready := fmt.Sprintf(`{"type":"ready","version":true,"mac":%q}`, strings.Repeat("c", 64))
	if err := channelWriteFrame(conn, []byte(ready)); err != nil {
		t.Fatalf("write boolean-version ready: %v", err)
	}
	expectFrameReadFails(t, conn, 5*time.Second)
	_ = conn.Close()

	conn2 := p.reconnect(t)
	defer conn2.Close()
	p.conn = conn2
	r := p.invoke(t, "index.f", `{}`, nil)
	if !r.OK {
		t.Fatalf("invoke after the rejected ready failed: %s", r.Err)
	}
}

// TestNodeRuntimeWrongSecretRejectedNoInvocation pins the credential check: a
// peer that answers the challenge under the WRONG secret is closed before any
// handler runs, and the listener stays available for Relay's correct secret.
func TestNodeRuntimeWrongSecretRejectedNoInvocation(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	marker := writeMarkerModule(t, root)
	p := startNodeUnauthenticated(t, root)

	conn := p.dialChannel(t, 5*time.Second)
	wrong := testSecret(t)
	if err := clientHandshake(t, conn, wrong); err == nil {
		t.Fatal("a handshake under the wrong secret must fail")
	}
	expectFrameReadFails(t, conn, 5*time.Second)
	_ = conn.Close()
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the unauthenticated peer must never reach a handler")
	}

	conn2 := p.reconnect(t)
	defer conn2.Close()
	p.conn = conn2
	r := p.invoke(t, "index.mark", `{}`, nil)
	if !r.OK {
		t.Fatalf("invoke with the correct secret failed: %s", r.Err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("correct peer's handler did not run: %v", err)
	}
}

// TestNodeRuntimeNonStandardJSONConstantsRejectedBeforeHandler pins the JSON
// extension rejection parity with Python: NaN / Infinity / -Infinity (which
// JSON.parse rejects natively) fail at frame decode BEFORE any handler side
// effect, closing the channel with a nonzero exit. Sibling test: standard
// exponent numbers remain valid.
func TestNodeRuntimeNonStandardJSONConstantsRejectedBeforeHandler(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	marker := writeMarkerModule(t, root)
	ctxJSON, err := json.Marshal(defaultHandlerContext("index.mark"))
	if err != nil {
		t.Fatalf("marshal context: %v", err)
	}
	for _, constant := range []string{"NaN", "Infinity", "-Infinity"} {
		t.Run(constant, func(t *testing.T) {
			p := startNode(t, root)
			raw := fmt.Sprintf(
				`{"type":"invoke","id":"bad-const","handler":"index.mark","event":{"v":%s},"env":{},"context":%s}`,
				constant, ctxJSON,
			)
			if err := channelWriteFrame(p.conn, []byte(raw)); err != nil {
				t.Fatalf("write nonstandard frame: %v", err)
			}
			expectFrameReadFails(t, p.conn, 5*time.Second)
			_ = p.closeChannel()
			if _, err := os.Stat(marker); err == nil {
				t.Fatalf("%s must be rejected before any handler side effect", constant)
			}
			if err := p.waitExit(t, 10*time.Second); err == nil {
				t.Errorf("a nonstandard JSON constant must exit nonzero; stderr:\n%s", p.stderrString())
			}
		})
	}
}

// TestNodeRuntimeValidNumericPayloadPreserved keeps the standard half of the
// contract green: exponents, negatives, and plain integers in the event decode
// and reach the handler unchanged.
func TestNodeRuntimeValidNumericPayloadPreserved(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
export function nums(event, context) {
  console.log("sci=" + event.sci);
  console.log("tiny=" + event.tiny);
  console.log("int=" + event.int);
}
`)
	p := startNode(t, root)
	r := p.invoke(t, "index.nums", `{"sci":1.5e3,"tiny":-2.51e-8,"int":42}`, nil)
	if !r.OK {
		t.Fatalf("standard numeric payload rejected: %s", r.Err)
	}
	for _, want := range []string{"sci=1500", "tiny=-2.51e-8", "int=42"} {
		if !strings.Contains(r.Out, want) {
			t.Errorf("out = %q, want %q", r.Out, want)
		}
	}
}

// TestNodeRuntimeContextHandlerMismatchClosesChannel pins the strict routing
// identity: context.handler must equal the invocation's handler. A mismatch is
// a protocol violation that closes the authenticated channel BEFORE handler
// execution — no result, no side effect, nonzero exit.
func TestNodeRuntimeContextHandlerMismatchClosesChannel(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	marker := writeMarkerModule(t, root)
	p := startNode(t, root)

	r := p.invokeFrame(t, "index.mark", `{}`, nil, nil, defaultHandlerContext("index.other"))
	if r.OK {
		t.Fatal("a context.handler mismatch must close the channel, not return a result")
	}
	expectFrameReadFails(t, p.conn, 5*time.Second)
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the mismatch must be rejected before the handler runs")
	}
	_ = p.closeChannel()
	if err := p.waitExit(t, 10*time.Second); err == nil {
		t.Errorf("a context.handler mismatch must exit nonzero; stderr:\n%s", p.stderrString())
	}
}

// TestNodeRuntimeSecondConnectionRejectedWhileActive pins the single-session
// admission: while Relay's authenticated session is active a second connection
// can never drive handlers — whatever it attempts, its channel closes without
// any handler side effect — and the active session keeps serving untouched.
func TestNodeRuntimeSecondConnectionRejectedWhileActive(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `
const counter = { n: 0 };
export function count(event, context) {
  counter.n += 1;
  console.log("count=" + counter.n);
}
`)
	p := startNode(t, root)

	r1 := p.invoke(t, "index.count", `{}`, nil)
	if !r1.OK || !strings.Contains(r1.Out, "count=1") {
		t.Fatalf("first invoke = %+v, want count=1", r1)
	}

	// A second connection: depending on the admission point it is closed before
	// or just after its handshake, but an invoke attempt on it must never
	// complete and no handler may run through it.
	intruder := p.dialChannel(t, 5*time.Second)
	_ = clientHandshake(t, intruder, p.secret) // may fail if admission closed early
	frame, err := json.Marshal(reqFrame{
		Type: "invoke", ID: "intruder", Handler: "index.count",
		Event: json.RawMessage(`{}`), Env: map[string]string{},
		Context: defaultHandlerContext("index.count"),
	})
	if err != nil {
		t.Fatalf("marshal intruder frame: %v", err)
	}
	_ = channelWriteFrame(intruder, frame) // may fail on an already-closed socket
	expectFrameReadFails(t, intruder, 5*time.Second)
	_ = intruder.Close()

	// The active session is untouched: the counter proves NO handler ran for
	// the intruder and the channel still serves invocations.
	r2 := p.invoke(t, "index.count", `{}`, nil)
	if !r2.OK || !strings.Contains(r2.Out, "count=2") {
		t.Fatalf("invoke after the rejected second connection = %+v, want count=2 (no extra handler, session intact)", r2)
	}
}

// TestNodeRuntimeOversizeHelloRejected pins the handshake frame cap: a
// declared length over 4 KiB is refused before allocation, the peer is closed
// unauthenticated, and the listener survives.
func TestNodeRuntimeOversizeHelloRejected(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f(event, context) {}`)
	p := startNodeUnauthenticated(t, root)

	conn := p.dialChannel(t, 5*time.Second)
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(channelHandshakeCap+1))
	if _, err := conn.Write(header[:]); err != nil {
		t.Fatalf("write oversize header: %v", err)
	}
	expectFrameReadFails(t, conn, 5*time.Second)
	_ = conn.Close()

	conn2 := p.reconnect(t)
	defer conn2.Close()
	p.conn = conn2
	r := p.invoke(t, "index.f", `{}`, nil)
	if !r.OK {
		t.Fatalf("invoke after the oversize rejection failed: %s", r.Err)
	}
}

// TestNodeRuntimePartialHelloFrameTimesOut pins the exact-read rule: a frame
// whose payload never completes gets the peer closed by the 2s handshake
// deadline, with no handler side effect and the listener left standing.
func TestNodeRuntimePartialHelloFrameTimesOut(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	writeModule(t, root, "index.mjs", `export function f(event, context) {}`)
	p := startNodeUnauthenticated(t, root)

	conn := p.dialChannel(t, 5*time.Second)
	var header [4]byte
	header[3] = 100 // declares 100 bytes, delivers only a few
	if _, err := conn.Write(header[:]); err != nil {
		t.Fatalf("write partial header: %v", err)
	}
	if _, err := conn.Write([]byte(`{"type":"he`)); err != nil {
		t.Fatalf("write partial payload: %v", err)
	}
	expectFrameReadFails(t, conn, 6*time.Second)
	_ = conn.Close()

	conn2 := p.reconnect(t)
	defer conn2.Close()
	p.conn = conn2
	r := p.invoke(t, "index.f", `{}`, nil)
	if !r.OK {
		t.Fatalf("invoke after the partial-frame timeout failed: %s", r.Err)
	}
}

// TestNodeRuntimePartialInvokeFrameClosesChannelWithoutHandler is the
// authenticated-phase counterpart of the partial-hello regression: a framed
// invoke whose HEADER or whose PAYLOAD arrives truncated (split writes) must
// never busy-spin the event loop, must never produce a result or reach the
// handler on truncated JSON, and — once the peer stops sending and closes —
// must terminate the channel/process within a bounded wait, exactly as the
// contract requires (a malformed/incomplete authenticated frame closes the
// connection and the bootstrap exits so Relay discards the container).
//
// The bounded waits are the busy-spin detector: a spinning read loop never
// processes the peer's close, so waitExit would exceed its bound and fail.
func TestNodeRuntimePartialInvokeFrameClosesChannelWithoutHandler(t *testing.T) {
	requireNode(t)
	root := appRoot(t)
	marker := writeMarkerModule(t, root)
	frame, err := json.Marshal(reqFrame{
		Type: "invoke", ID: "partial-frame", Handler: "index.mark",
		Event: json.RawMessage(`{}`), Env: map[string]string{},
		Context: defaultHandlerContext("index.mark"),
	})
	if err != nil {
		t.Fatalf("marshal invoke frame: %v", err)
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(frame)))

	for _, tc := range []struct {
		name string
		// writes performs the truncated send on the authenticated connection.
		writes func(t *testing.T, conn net.Conn)
	}{
		{
			name: "split header",
			writes: func(t *testing.T, conn net.Conn) {
				if _, err := conn.Write(header[:2]); err != nil { // 2 of 4 header bytes
					t.Fatalf("write partial header: %v", err)
				}
			},
		},
		{
			name: "split payload",
			writes: func(t *testing.T, conn net.Conn) {
				if _, err := conn.Write(header[:]); err != nil { // full length header...
					t.Fatalf("write header: %v", err)
				}
				if _, err := conn.Write(frame[:len(frame)/2]); err != nil { // ...half the JSON
					t.Fatalf("write partial payload: %v", err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A protocol failure ends the session: each case needs a fresh
			// authenticated process.
			p := startNode(t, root)
			tc.writes(t, p.conn)

			// 1) No result frame may come back for truncated input (the
			// bootstrap either awaits the remainder or tears the channel
			// down — it must never answer a half-frame).
			if err := p.conn.SetReadDeadline(time.Now().Add(1500 * time.Millisecond)); err != nil {
				t.Fatalf("set read deadline: %v", err)
			}
			raw, rerr := channelReadFrame(p.conn, channelResultCap)
			if rerr == nil {
				t.Fatalf("a truncated frame must never produce a result: %q", raw)
			}
			_ = p.conn.SetReadDeadline(time.Time{})

			// 2) Close our side and require bounded termination: a busy-spinning
			// read loop would never observe this close and waitExit would fail
			// its bound.
			_ = p.closeChannel()
			_ = p.waitExit(t, 10*time.Second)

			// 3) Truncated JSON must never reach the handler.
			if _, err := os.Stat(marker); err == nil {
				t.Fatal("handler ran on a truncated invocation frame")
			}
		})
	}
}
