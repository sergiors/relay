//go:build !integration && !e2e

package cli

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	gitpkg "relay/internal/git"
)

// implementationDetailPhrases are internal-mechanics words that must never
// surface in user-facing help: the command surface explains operator behavior,
// not Relay's storage or coordination internals.
var implementationDetailPhrases = []string{
	"PostgreSQL", "DATABASE_URL", "branch-tip", "publication", "materialization",
}

// assertNoImplementationDetails fails when a help output leaks any
// implementation-detail phrase. CAS is matched as a whole word so ordinary
// words such as "case" stay unaffected.
func assertNoImplementationDetails(t *testing.T, label, out string) {
	t.Helper()
	for _, phrase := range implementationDetailPhrases {
		if strings.Contains(strings.ToLower(out), strings.ToLower(phrase)) {
			t.Fatalf("%s exposes implementation detail %q:\n%s", label, phrase, out)
		}
	}
	if regexp.MustCompile(`(?i)\bCAS\b`).MatchString(out) {
		t.Fatalf("%s exposes implementation detail %q:\n%s", label, "CAS", out)
	}
}

// cliGitPaths carries the redirected dirs the CLI git tests use for assertions.
type cliGitPaths struct {
	configPath, checkoutDir, sshDir, appsDir string
}

// redirectGitDirs builds test dependencies whose CLI git paths live under
// fresh temp dirs so tests never touch /var/lib/relay or /apps, and returns
// the dependencies together with the injected paths for assertions. The sync
// transport override (deps.GitCloneURL) stays zero-valued here: sync uses the
// persisted, validated SSH repository, and a test that wants a local
// filesystem source opts in explicitly by setting the field on its own
// dependencies.
func redirectGitDirs(t *testing.T) (Dependencies, cliGitPaths) {
	t.Helper()
	p := cliGitPaths{
		configPath:  filepath.Join(t.TempDir(), "git", "source.json"),
		checkoutDir: filepath.Join(t.TempDir(), "git", "checkout"),
		sshDir:      filepath.Join(t.TempDir(), "ssh"),
		appsDir:     filepath.Join(t.TempDir(), "functions"),
	}
	deps := testDeps(t)
	deps.GitConfigPath = p.configPath
	deps.GitCheckoutDir = p.checkoutDir
	deps.GitSSHDir = p.sshDir
	deps.GitAppsDir = p.appsDir
	return deps, p
}

// runGitCLI is runCLI with caller-supplied git dependencies.
func runGitCLI(t *testing.T, deps Dependencies, stdin string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	return runCLIWithDeps(t, deps, stdin, args...)
}

// runGitCLIWithLogger is runCLIWithLogger with caller-supplied git dependencies.
func runGitCLIWithLogger(t *testing.T, logger *slog.Logger, deps Dependencies, stdin string, args ...string) (
	stdout, stderr string, err error) {
	t.Helper()
	return runCLIWithLoggerAndDeps(t, logger, deps, stdin, args...)
}

// TestGitKeygenPrintsPublicKey drives the CLI keygen command and verifies the
// public key line prints with the authorized_keys prefix and the key file is
// written under the redirected SSH dir.
func TestGitKeygenPrintsPublicKey(t *testing.T) {
	deps, p := redirectGitDirs(t)
	out, _, err := runGitCLI(t, deps, "", "git", "keygen")
	if err != nil {
		t.Fatalf("git keygen: err = %v, want nil", err)
	}
	if !strings.Contains(out, "ssh-ed25519 ") {
		t.Fatalf("keygen output missing public key:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(p.sshDir, gitpkg.PrivateKeyFile)); err != nil {
		t.Fatalf("key file not written: %v", err)
	}
}

// TestGitKeygenRefusesExistingKey drives a second keygen through the CLI and
// expects an error mentioning the key already exists.
func TestGitKeygenRefusesExistingKey(t *testing.T) {
	deps, _ := redirectGitDirs(t)
	if _, _, err := runGitCLI(t, deps, "", "git", "keygen"); err != nil {
		t.Fatalf("first keygen: %v", err)
	}
	_, _, err := runGitCLI(t, deps, "", "git", "keygen")
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("second keygen err = %v, want 'already exists'", err)
	}
}

// TestGitSetPersistsAndDefaultsRef drives `git set` through the CLI and verifies
// the config file persists with the repository and the default ref.
func TestGitSetPersistsAndDefaultsRef(t *testing.T) {
	deps, p := redirectGitDirs(t)
	out, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git")
	if err != nil {
		t.Fatalf("git set: %v", err)
	}
	if !strings.Contains(out, "Set git source") {
		t.Fatalf("set output missing confirmation:\n%s", out)
	}
	cfg, err := gitpkg.LoadConfig(p.configPath)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.Repository != "git@github.com:acme/repo.git" || cfg.Ref != gitpkg.DefaultRef {
		t.Fatalf("persisted = %+v, want repo + default ref %s", cfg, gitpkg.DefaultRef)
	}
}

// TestGitSetExplicitRefAndPath verifies --ref and --path are persisted.
func TestGitSetExplicitRefAndPath(t *testing.T) {
	deps, p := redirectGitDirs(t)
	_, _, err := runGitCLI(t, deps, "", "git", "set", "--ref", "v1.2.3", "--path", "pkg/fn", "git@github.com:acme/repo.git")
	if err != nil {
		t.Fatalf("git set: %v", err)
	}
	cfg, _ := gitpkg.LoadConfig(p.configPath)
	if cfg.Ref != "v1.2.3" || cfg.Path != "pkg/fn" {
		t.Fatalf("persisted = %+v, want ref v1.2.3 path pkg/fn", cfg)
	}
}

// TestGitSetWebhookSecretPersistsRef verifies --webhook-secret persists the
// secret REFERENCE name into source.json and reflects it in the confirmation
// line (the name, never the value).
func TestGitSetWebhookSecretPersistsRef(t *testing.T) {
	deps, p := redirectGitDirs(t)
	out, _, err := runGitCLI(t, deps, "", "git", "set", "--webhook-secret", "gh_secret", "git@github.com:acme/repo.git")
	if err != nil {
		t.Fatalf("git set --webhook-secret: %v", err)
	}
	if !strings.Contains(out, "webhook-secret=gh_secret") {
		t.Fatalf("set output missing webhook-secret confirmation:\n%s", out)
	}
	cfg, err := gitpkg.LoadConfig(p.configPath)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.WebhookSecretRef != "gh_secret" {
		t.Fatalf("WebhookSecretRef = %q, want %q", cfg.WebhookSecretRef, "gh_secret")
	}
}

// TestGitSetWebhookSecretDefaultsEmpty verifies omitting --webhook-secret leaves
// it empty (the webhook endpoint stays disabled) and the confirmation omits the field.
func TestGitSetWebhookSecretDefaultsEmpty(t *testing.T) {
	deps, p := redirectGitDirs(t)
	out, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git")
	if err != nil {
		t.Fatalf("git set: %v", err)
	}
	if strings.Contains(out, "webhook-secret=") {
		t.Fatalf("set output should not mention webhook-secret when unset:\n%s", out)
	}
	cfg, _ := gitpkg.LoadConfig(p.configPath)
	if cfg.WebhookSecretRef != "" {
		t.Fatalf("WebhookSecretRef = %q, want empty", cfg.WebhookSecretRef)
	}
}

// TestGitSetRejectsInvalidWebhookSecret verifies an invalid --webhook-secret
// name (uppercase, slash) is rejected and nothing is persisted.
func TestGitSetRejectsInvalidWebhookSecret(t *testing.T) {
	deps, p := redirectGitDirs(t)
	for _, ref := range []string{"GH_secret", "a/b"} {
		_, _, err := runGitCLI(t, deps, "", "git", "set", "--webhook-secret", ref, "git@github.com:acme/repo.git")
		if err == nil {
			t.Fatalf("git set --webhook-secret %q: nil, want error", ref)
		}
		if _, statErr := os.Stat(p.configPath); !os.IsNotExist(statErr) {
			t.Fatal("config persisted despite invalid webhook-secret name")
		}
	}
}

// TestGitSetRejectsInvalidURL ensures an http/https/non-SSH URL is rejected.
func TestGitSetRejectsInvalidURL(t *testing.T) {
	deps, p := redirectGitDirs(t)
	for _, u := range []string{"https://github.com/a/r", "http://x/y", "file:///tmp/r"} {
		_, _, err := runGitCLI(t, deps, "", "git", "set", u)
		if err == nil || !strings.Contains(err.Error(), "SSH") {
			t.Fatalf("git set %q err = %v, want SSH-only error", u, err)
		}
	}
	if _, err := os.Stat(p.configPath); !os.IsNotExist(err) {
		t.Fatal("config persisted despite invalid URL")
	}
}

// TestGitSetRejectsTraversal ensures a monorepo --path that escapes is rejected.
func TestGitSetRejectsTraversal(t *testing.T) {
	deps, p := redirectGitDirs(t)
	for _, path := range []string{"../x", "/abs", "a/../../b"} {
		_, _, err := runGitCLI(t, deps, "", "git", "set", "--path", path, "git@github.com:acme/repo.git")
		if err == nil {
			t.Fatalf("git set --path %q: nil, want traversal error", path)
		}
	}
	if _, err := os.Stat(p.configPath); !os.IsNotExist(err) {
		t.Fatal("config persisted despite traversal path")
	}
}

// TestGitSetAndLoadConfigShareValidators pins that the operator path (`git set`
// via git.SetSource) and persisted loading (git.LoadConfig) run the SAME
// canonical validators: a value rejected by `git set` is rejected identically
// when hand-edited into source.json. It asserts the error substrings match for
// each malformed field and that neither path silently accepts the bad value.
func TestGitSetAndLoadConfigShareValidators(t *testing.T) {
	type tc struct {
		name string
		// args are the `git set` arguments (repository + optional flags).
		args []string
		// raw is the equivalent hand-edited source.json.
		raw string
	}
	cases := []tc{
		{
			name: "non-ssh repository",
			args: []string{"git", "set", "https://github.com/a/r"},
			raw:  `{"repository":"https://github.com/a/r","ref":"main"}`,
		},
		{
			name: "whitespace ref",
			args: []string{"git", "set", "--ref", "has space", "git@github.com:a/r.git"},
			raw:  `{"repository":"git@github.com:a/r.git","ref":"has space"}`,
		},
		{
			name: "traversal path",
			args: []string{"git", "set", "--path", "../x", "git@github.com:a/r.git"},
			raw:  `{"repository":"git@github.com:a/r.git","ref":"main","path":"../x"}`,
		},
		{
			name: "invalid webhook secret",
			args: []string{"git", "set", "--webhook-secret", "GH_secret", "git@github.com:a/r.git"},
			raw:  `{"repository":"git@github.com:a/r.git","ref":"main","webhookSecretRef":"GH_secret"}`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			deps, p := redirectGitDirs(t)
			_, _, setErr := runGitCLI(t, deps, "", c.args...)
			if setErr == nil {
				t.Fatal("git set: nil error, want rejection")
			}
			if _, err := os.Stat(p.configPath); !os.IsNotExist(err) {
				t.Fatal("config persisted despite invalid value")
			}
			if err := os.MkdirAll(filepath.Dir(p.configPath), 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			if err := os.WriteFile(p.configPath, []byte(c.raw), 0o600); err != nil {
				t.Fatalf("write raw config: %v", err)
			}
			_, loadErr := gitpkg.LoadConfig(p.configPath)
			if loadErr == nil {
				t.Fatal("LoadConfig of hand-edited invalid config: nil error, want rejection")
			}
			// Shared canonical validators => identical error semantics.
			for _, want := range []string{setErr.Error(), loadErr.Error()} {
				if want == "" {
					t.Fatalf("empty error text for %s", c.name)
				}
			}
			if setErr.Error() != loadErr.Error() {
				t.Fatalf("git set err = %q, LoadConfig err = %q; want identical", setErr, loadErr)
			}
		})
	}
}

// TestGitStatusNoConfig drives `git status` with nothing configured: it prints
// "No git source configured." and exits 0 (not an error).
func TestGitStatusNoConfig(t *testing.T) {
	deps, _ := redirectGitDirs(t)
	out, _, err := runGitCLI(t, deps, "", "git", "status")
	if err != nil {
		t.Fatalf("git status (no config): err = %v, want nil", err)
	}
	if !strings.Contains(out, "No git source configured.") {
		t.Fatalf("status output = %q, want 'No git source configured'", out)
	}
}

// TestGitStatusShowsConfigured drives `git status` after a set: it prints the
// configured repository/ref and the key/checkout booleans, never key material.
func TestGitStatusShowsConfigured(t *testing.T) {
	deps, _ := redirectGitDirs(t)
	if _, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git"); err != nil {
		t.Fatalf("set: %v", err)
	}
	out, _, err := runGitCLI(t, deps, "", "git", "status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if !strings.Contains(out, "git@github.com:acme/repo.git") || !strings.Contains(out, "SSH key") {
		t.Fatalf("status output missing fields:\n%s", out)
	}
	if strings.Contains(out, "BEGIN OPENSSH PRIVATE") {
		t.Fatalf("status leaked key material:\n%s", out)
	}
}

// TestGitUnknownSubcommandFriendlyError verifies an unknown subcommand (single
// and multi-token) returns a friendly Docker-style usage error naming the full
// command path and pointing at the exact help command.
func TestGitUnknownSubcommandFriendlyError(t *testing.T) {
	deps, _ := redirectGitDirs(t)
	for _, c := range []struct {
		args []string
		full string
	}{
		{[]string{"git", "asdsa"}, "relay git asdsa"},
		{[]string{"git", "foo", "bar"}, "relay git foo bar"},
	} {
		_, _, err := runGitCLI(t, deps, "", c.args...)
		if err == nil {
			t.Fatalf("%v: err = nil, want usage error", c.args)
		}
		for _, want := range []string{
			"relay: unknown command: " + c.full,
			"Usage: relay git",
			"Run 'relay git --help' for more information",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("%v err missing %q: %v", c.args, want, err)
			}
		}
	}
}

// TestGitBareShowsHelp verifies `git` alone shows the subcommand help on stdout
// and exits 0 (nil error), listing every subcommand with a helpful,
// user-facing one-line description rather than implementation jargon.
func TestGitBareShowsHelp(t *testing.T) {
	deps, _ := redirectGitDirs(t)
	out, _, err := runGitCLI(t, deps, "", "git")
	if err != nil {
		t.Fatalf("git alone: err = %v, want nil", err)
	}
	if !strings.Contains(out, "COMMANDS:") {
		t.Fatalf("bare git help missing COMMANDS section:\n%s", out)
	}
	for _, want := range []string{
		"keygen", "set", "sync", "status", "remove",
		"Generate an SSH deploy key",
		"Set the git source repository",
		"Deploy the latest revision from the configured Git source",
		"Show the Git source and last sync",
		"Remove the git source config and checkout",
		"`git set` saves the Git source; `git sync` deploys its latest revision",
		"No running worker is required",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("bare git help missing %q:\n%s", want, out)
		}
	}
	assertNoImplementationDetails(t, "bare git help", out)
}

// TestGitRemoveConfirmed drives `git remove` with each affirmative answer (short
// and long form): removal happens, the config is gone, and success is reported.
func TestGitRemoveConfirmed(t *testing.T) {
	for _, answer := range []string{"y\n", "yes\n"} {
		t.Run("answer="+strings.TrimSpace(answer), func(t *testing.T) {
			deps, p := redirectGitDirs(t)
			if _, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git"); err != nil {
				t.Fatalf("set: %v", err)
			}
			out, _, err := runGitCLI(t, deps, answer, "git", "remove")
			if err != nil {
				t.Fatalf("remove: %v", err)
			}
			if !strings.Contains(out, "Removed git source config") {
				t.Fatalf("remove output missing confirmation:\n%s", out)
			}
			if _, err := os.Stat(p.configPath); !os.IsNotExist(err) {
				t.Fatal("config not removed after confirming")
			}
		})
	}
}

// TestGitRemoveCancelled verifies non-affirmative answers (an explicit no and
// a junk answer) cancel silently: nil error, NO output on the command writer,
// the config STILL present, and the checkout untouched.
func TestGitRemoveCancelled(t *testing.T) {
	deps, p := redirectGitDirs(t)
	for _, answer := range []string{"n\n", "maybe\n"} {
		if _, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git"); err != nil {
			t.Fatalf("set: %v", err)
		}
		out, _, err := runGitCLI(t, deps, answer, "git", "remove")
		if err != nil {
			t.Fatalf("remove with %q: err = %v, want nil", answer, err)
		}
		if out != "" {
			t.Fatalf("remove with %q should stay silent on cancel, got:\n%s", answer, out)
		}
		if _, err := os.Stat(p.configPath); err != nil {
			t.Fatalf("remove with %q: config should still exist, got %v", answer, err)
		}
		if _, err := os.Stat(p.checkoutDir); !os.IsNotExist(err) {
			t.Fatalf("remove with %q: checkout should be untouched", answer)
		}
	}
}

// TestGitRemoveSkipsPromptWithYesFlag verifies `git remove -y` (short form) and
// `git remove --yes` (long form) skip the prompt entirely: removal happens
// with empty stdin and the -y flag is accepted.
func TestGitRemoveSkipsPromptWithYesFlag(t *testing.T) {
	for _, flag := range []string{"-y", "--yes"} {
		deps, p := redirectGitDirs(t)
		if _, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git"); err != nil {
			t.Fatalf("set: %v", err)
		}
		// Empty stdin: with the flag the prompt is skipped, so removal proceeds.
		out, _, err := runGitCLI(t, deps, "", "git", "remove", flag)
		if err != nil {
			t.Fatalf("remove %s: err = %v, want nil", flag, err)
		}
		if !strings.Contains(out, "Removed git source config") {
			t.Fatalf("remove %s output missing confirmation:\n%s", flag, out)
		}
		if _, err := os.Stat(p.configPath); !os.IsNotExist(err) {
			t.Fatalf("remove %s: config not removed", flag)
		}
	}
}

// TestGitRemoveCancelledEmptyStdin verifies the safe default of No for
// non-interactive stdin: a bare `git remove` reading EOF (empty piped stdin)
// cancels silently (nil error, no output) and leaves the config intact.
func TestGitRemoveCancelledEmptyStdin(t *testing.T) {
	deps, p := redirectGitDirs(t)
	if _, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git"); err != nil {
		t.Fatalf("set: %v", err)
	}
	out, _, err := runGitCLI(t, deps, "", "git", "remove")
	if err != nil {
		t.Fatalf("remove: err = %v, want nil", err)
	}
	if out != "" {
		t.Fatalf("cancelled remove should stay silent, got:\n%s", out)
	}
	if _, err := os.Stat(p.configPath); err != nil {
		t.Fatal("config should still exist after cancelled remove")
	}
}

// TestGitRemoveIdempotent drives `git remove` twice and verifies the config is
// gone and that the second remove reports "not configured" rather than failing.
// The first remove passes -y so it skips the confirmation gate; the second
// passes -y too (there is nothing configured, so there is no risk either way).
func TestGitRemoveIdempotent(t *testing.T) {
	deps, p := redirectGitDirs(t)
	if _, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git"); err != nil {
		t.Fatalf("set: %v", err)
	}
	if _, _, err := runGitCLI(t, deps, "", "git", "remove", "-y"); err != nil {
		t.Fatalf("first remove: %v", err)
	}
	if _, err := os.Stat(p.configPath); !os.IsNotExist(err) {
		t.Fatal("config not removed")
	}
	out, _, err := runGitCLI(t, deps, "", "git", "remove", "-y")
	if err != nil {
		t.Fatalf("second remove: %v", err)
	}
	if !strings.Contains(out, "Not configured") {
		t.Fatalf("second remove output = %q, want 'Not configured'", out)
	}
}

// TestGitRemoveInvalidConfig drives the operator path end to end: a hand-edited
// source.json that the canonical loader rejects (so `git status`/`sync` refuse
// it) is still removable by `git remove -y`, which decides by file existence and
// never parses the contents. The persisted config is dropped and the checkout is
// cleaned up alongside it.
func TestGitRemoveInvalidConfig(t *testing.T) {
	deps, p := redirectGitDirs(t)

	// A hand-edited config with bad JSON: LoadConfig rejects it.
	if err := os.MkdirAll(filepath.Dir(p.configPath), 0o700); err != nil {
		t.Fatalf("mkdir config dir: %v", err)
	}
	if err := os.WriteFile(p.configPath, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write invalid config: %v", err)
	}
	if _, err := gitpkg.LoadConfig(p.configPath); err == nil {
		t.Fatal("LoadConfig accepted invalid config; precondition broken")
	}
	// A checkout directory that remove must also drop.
	if err := os.MkdirAll(filepath.Join(p.checkoutDir, ".git"), 0o755); err != nil {
		t.Fatalf("mkdir checkout: %v", err)
	}

	out, _, err := runGitCLI(t, deps, "", "git", "remove", "-y")
	if err != nil {
		t.Fatalf("git remove -y with invalid config: %v", err)
	}
	if !strings.Contains(out, "Removed git source config") {
		t.Fatalf("remove output missing confirmation:\n%s", out)
	}
	if _, err := os.Stat(p.configPath); !os.IsNotExist(err) {
		t.Fatal("invalid config not removed")
	}
	if _, err := os.Stat(p.checkoutDir); !os.IsNotExist(err) {
		t.Fatal("checkout not removed alongside invalid config")
	}
}

// TestGitHelpRendersSubcommands verifies `git --help` lists the subcommands,
// and `git sync --help` explains the operator-facing contract: it deploys the
// latest revision from the configured source, states what a pinned deployment
// blocks and how to proceed, and gives retry guidance when another update wins
// during sync — with no /apps layout details and no implementation wording.
func TestGitHelpRendersSubcommands(t *testing.T) {
	deps, _ := redirectGitDirs(t)
	out, _, err := runGitCLI(t, deps, "", "git", "--help")
	if err != nil {
		t.Fatalf("git --help: %v", err)
	}
	for _, want := range []string{"keygen", "set", "sync", "status", "remove"} {
		if !strings.Contains(out, want) {
			t.Fatalf("git --help missing %q:\n%s", want, out)
		}
	}
	assertNoImplementationDetails(t, "git --help", out)

	syncOut, _, err := runGitCLI(t, deps, "", "git", "sync", "--help")
	if err != nil {
		t.Fatalf("git sync --help: %v", err)
	}
	for _, want := range []string{
		"Deploy the latest revision from the configured Git source",
		"Other Relay nodes using the same source update independently",
		"A pinned deployment blocks sync; run 'relay deploy unpin' first",
		"If another update wins during sync, retry",
	} {
		if !strings.Contains(syncOut, want) {
			t.Fatalf("git sync --help missing %q:\n%s", want, syncOut)
		}
	}
	if strings.Contains(syncOut, "/apps") {
		t.Fatalf("git sync --help exposes the /apps layout:\n%s", syncOut)
	}
	assertNoImplementationDetails(t, "git sync --help", syncOut)
}

// TestGitSetTooManyArgs verifies extra positional args after the repository are
// rejected.
func TestGitSetTooManyArgs(t *testing.T) {
	deps, _ := redirectGitDirs(t)
	_, _, err := runGitCLI(t, deps, "", "git", "set", "git@github.com:acme/repo.git", "extra")
	if err == nil || !strings.Contains(err.Error(), "too many arguments") {
		t.Fatalf("git set extra err = %v, want too many arguments", err)
	}
}

// TestGitCommandsDoNotUseLogger pins that the single-step git commands (keygen,
// set, status, remove) present their success on the command writer only and
// never emit process-log output. The commands take no logger at all, so a
// future change cannot reintroduce CLI debug/progress logging without also
// changing the signature; this guards the wiring through the command tree.
func TestGitCommandsDoNotUseLogger(t *testing.T) {
	deps, _ := redirectGitDirs(t)
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// keygen: public key + guidance on the writer.
	out, _, err := runGitCLIWithLogger(t, logger, deps, "", "git", "keygen")
	if err != nil {
		t.Fatalf("git keygen: %v", err)
	}
	if !strings.Contains(out, "ssh-ed25519 ") {
		t.Fatalf("keygen writer output missing public key:\n%s", out)
	}

	// set: confirmation on the writer.
	out, _, err = runGitCLIWithLogger(t, logger, deps, "", "git", "set", "git@github.com:acme/repo.git")
	if err != nil {
		t.Fatalf("git set: %v", err)
	}
	if !strings.Contains(out, "Set git source") {
		t.Fatalf("set writer output missing confirmation:\n%s", out)
	}

	// status: table on the writer.
	out, _, err = runGitCLIWithLogger(t, logger, deps, "", "git", "status")
	if err != nil {
		t.Fatalf("git status: %v", err)
	}
	if !strings.Contains(out, "Repository:") {
		t.Fatalf("status writer output missing fields:\n%s", out)
	}

	// remove: report on the writer (-y skips the prompt).
	out, _, err = runGitCLIWithLogger(t, logger, deps, "", "git", "remove", "-y")
	if err != nil {
		t.Fatalf("git remove: %v", err)
	}
	if !strings.Contains(out, "Removed git source config") {
		t.Fatalf("remove writer output missing confirmation:\n%s", out)
	}

	if logs.Len() != 0 {
		t.Fatalf("git commands wrote to the process log:\n%s", logs.String())
	}
}
