//go:build integration

// Local-Git fixtures for coordinator production-path tests: a real repository
// driven through the git CLI, and an in-process SSH git server the coordinator
// fetches from.
//
// The coordinator's materialization transport is SSH-only by construction:
// Coordinator.materialize calls git.SyncCommitFromConfig with plain
// NewSyncOptions (no CloneURL/RepositoryURL seam) and Config.Repository must
// pass the SSH-only URL rule, so the ONLY way to exercise the real fetch/
// checkout path without production hooks is to serve the fixture repository
// over a real SSH endpoint. This server is that endpoint: it accepts the
// client key relay's own git.GenerateKey wrote into the fixture SSHDir
// (Relay's TOFU known_hosts trusts the server host key on first fetch), and
// bridges each `git-upload-pack '<path>'` exec request to the system git
// binary — exactly the program a real git-over-SSH host runs.
package reconciler_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"relay/internal/git"
)

// localGitSSHJoinTimeout bounds the fixture teardown: shutdown closes every
// tracked connection first, so handlers are expected to return immediately and
// a timeout means a leaked goroutine rather than a slow runner.
const localGitSSHJoinTimeout = 10 * time.Second

// localGitRepo is a real Git working repository created and committed through
// the git CLI, so every revision the tests publish is an actual commit.
type localGitRepo struct {
	dir string
}

func newLocalGitRepo(t *testing.T) *localGitRepo {
	t.Helper()
	dir := t.TempDir()
	gitRun(t, dir, "init", "-b", "main")
	gitRun(t, dir, "config", "user.email", "relay@example.test")
	gitRun(t, dir, "config", "user.name", "relay test")
	return &localGitRepo{dir: dir}
}

// gitRun runs one git command in the repository and returns its trimmed
// stdout, failing the test on any error.
func gitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// write writes the given files under a repository-relative directory.
func (r *localGitRepo) write(t *testing.T, relDir string, files map[string]string) {
	t.Helper()
	dir := filepath.Join(r.dir, filepath.FromSlash(relDir))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s/%s: %v", relDir, name, err)
		}
	}
}

// commit stages everything and returns the new commit's full SHA.
func (r *localGitRepo) commit(t *testing.T, message string) string {
	t.Helper()
	gitRun(t, r.dir, "add", "-A")
	gitRun(t, r.dir, "commit", "-m", message)
	return gitRun(t, r.dir, "rev-parse", "HEAD")
}

// localGitSSHServer serves one repository over an in-process SSH endpoint on
// 127.0.0.1. Every upload-pack session runs the system git binary against the
// repository path the client requested (pinned to the fixture's own path).
type localGitSSHServer struct {
	repoPath string
	ln       net.Listener
	config   *ssh.ServerConfig
	wg       sync.WaitGroup

	// Active connections are tracked so shutdown can close them BEFORE
	// joining: a client still handshaking or mid-upload would otherwise block
	// a session goroutine on a read for as long as the test process lives.
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

// startLocalGitSSHServer starts the server and registers its shutdown.
func startLocalGitSSHServer(t *testing.T, repoPath string) *localGitSSHServer {
	t.Helper()
	_, hostKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate host key: %v", err)
	}
	signer, err := ssh.NewSignerFromKey(hostKey)
	if err != nil {
		t.Fatalf("host key signer: %v", err)
	}
	cfg := &ssh.ServerConfig{
		// The fixture client authenticates with the key Relay generated into
		// its SSHDir; any public key is acceptable for this loopback endpoint.
		PublicKeyCallback: func(ssh.ConnMetadata, ssh.PublicKey) (*ssh.Permissions, error) {
			return nil, nil
		},
	}
	cfg.AddHostKey(signer)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &localGitSSHServer{
		repoPath: repoPath,
		ln:       ln,
		config:   cfg,
		conns:    make(map[net.Conn]struct{}),
	}
	s.wg.Add(1)
	go s.serve()
	t.Cleanup(func() {
		s.close()
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(localGitSSHJoinTimeout):
			t.Error("local git SSH fixture did not join after shutdown")
		}
	})
	return s
}

// close stops accepting and closes every established connection, which
// unblocks the handshake, channel, and stream reads a handler may be waiting
// on. Established connections are untracked by their handler, so a connection
// accepted concurrently with shutdown is closed exactly once by either side.
func (s *localGitSSHServer) close() {
	s.mu.Lock()
	s.closed = true
	conns := make([]net.Conn, 0, len(s.conns))
	for conn := range s.conns {
		conns = append(conns, conn)
	}
	s.mu.Unlock()
	_ = s.ln.Close()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// track registers an accepted connection, reporting false once shutdown has
// begun so the accept loop stops instead of starting a handler it cannot join.
func (s *localGitSSHServer) track(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.conns[conn] = struct{}{}
	return true
}

func (s *localGitSSHServer) untrack(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
}

// addr returns the loopback host:port the server listens on.
func (s *localGitSSHServer) addr() string {
	return s.ln.Addr().String()
}

func (s *localGitSSHServer) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		if !s.track(conn) {
			_ = conn.Close()
			return
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer s.untrack(conn)
			s.handleConn(conn)
		}()
	}
}

func (s *localGitSSHServer) handleConn(conn net.Conn) {
	sshConn, chans, reqs, err := ssh.NewServerConn(conn, s.config)
	if err != nil {
		conn.Close()
		return
	}
	defer sshConn.Close()
	go ssh.DiscardRequests(reqs)
	for newChan := range chans {
		if newChan.ChannelType() != "session" {
			newChan.Reject(ssh.UnknownChannelType, "session only")
			continue
		}
		ch, chanReqs, err := newChan.Accept()
		if err != nil {
			continue
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handleSession(ch, chanReqs)
		}()
	}
}

// handleSession serves exactly one exec request: `git-upload-pack '<path>'`,
// the command go-git's SSH transport sends (endpointToCommand).
func (s *localGitSSHServer) handleSession(ch ssh.Channel, reqs <-chan *ssh.Request) {
	defer ch.Close()
	for req := range reqs {
		switch req.Type {
		case "exec":
			var payload struct{ Command string }
			ssh.Unmarshal(req.Payload, &payload)
			if req.WantReply {
				req.Reply(true, nil)
			}
			s.runUploadPack(ch, payload.Command)
			return
		default:
			if req.WantReply {
				req.Reply(false, nil)
			}
		}
	}
}

// runUploadPack bridges one upload-pack session: client stdin feeds the git
// process, its stdout/stderr stream back over the channel, and the process
// exit status is reported through the SSH exit-status request — the same
// shape a real git-over-SSH server produces.
func (s *localGitSSHServer) runUploadPack(ch ssh.Channel, command string) {
	fail := func() {
		s.sendStatus(ch, 128)
	}
	name, path, ok := strings.Cut(command, " ")
	if !ok || name != "git-upload-pack" {
		fail()
		return
	}
	path = strings.Trim(path, "'")
	if filepath.Clean(path) != filepath.Clean(s.repoPath) {
		fail()
		return
	}
	cmd := exec.Command("git", "upload-pack", path)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		fail()
		return
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		fail()
		return
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		fail()
		return
	}
	if err := cmd.Start(); err != nil {
		fail()
		return
	}
	go func() {
		_, _ = io.Copy(stdin, ch)
		stdin.Close()
	}()
	go func() {
		_, _ = io.Copy(ch.Stderr(), stderr)
	}()
	_, _ = io.Copy(ch, stdout)
	_ = cmd.Wait()
	code := 1
	if cmd.ProcessState != nil {
		code = cmd.ProcessState.ExitCode()
	}
	s.sendStatus(ch, code)
}

// sendStatus reports the session's exit status and closes the channel.
func (s *localGitSSHServer) sendStatus(ch ssh.Channel, code int) {
	_, _ = ch.SendRequest("exit-status", false,
		ssh.Marshal(struct{ Status uint32 }{Status: uint32(code)}))
	ch.Close()
}

// startRepoGitSSH wires the full transport fixture for one repository: the
// SSH server plus the gitDir holding source.json and the client key the
// coordinator loads, returning the SSH repository URL that source.json and
// every publish must carry.
func startRepoGitSSH(t *testing.T, repo *localGitRepo) (repoURL, gitDir string) {
	t.Helper()
	srv := startLocalGitSSHServer(t, repo.dir)
	repoURL = fmt.Sprintf("ssh://git@%s%s", srv.addr(), repo.dir)
	gitDir = t.TempDir()
	gitSSHDir := filepath.Join(gitDir, "ssh")
	if err := os.MkdirAll(gitSSHDir, 0o700); err != nil {
		t.Fatalf("mkdir ssh dir: %v", err)
	}
	if err := git.SetSource(filepath.Join(gitDir, "source.json"), repoURL,
		"main", "apps", ""); err != nil {
		t.Fatalf("set source: %v", err)
	}
	if _, err := git.GenerateKey(gitSSHDir); err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	return repoURL, gitDir
}
