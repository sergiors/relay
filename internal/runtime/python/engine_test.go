//go:build !integration && !e2e

package python

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"relay/internal/runtime/plan"
)

// testUvTag is a stand-in for the production pinned uv image tag. The engine
// treats RuntimeTools as opaque plan data passed through from the spec, so any
// pinned tag exercises it; the real pin is asserted in the runtime registry
// tests (runtime.UvImageTag).
const testUvTag = "ghcr.io/astral-sh/uv:0.12.17"

// Two runtime versions served by the same Python engine. The engine must
// produce identical build logic for both, differing only in the base image
// (and runtime tools) taken from the spec.
var testSpecs = []plan.Spec{
	{
		Name:      "python3.14",
		Engine:    plan.EnginePython,
		BaseImage: "python:3.14-slim",
		RuntimeTools: []plan.RuntimeTool{{
			From: testUvTag, Source: "/uv", Destination: "/usr/local/bin/uv",
		}},
	},
	{
		Name:      "python3.15",
		Engine:    plan.EnginePython,
		BaseImage: "python:3.15-slim",
		RuntimeTools: []plan.RuntimeTool{{
			From: testUvTag, Source: "/uv", Destination: "/usr/local/bin/uv",
		}},
	},
}

// write puts a file into dir, failing the test on error.
func write(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

func TestPlanBootstrapAndBase(t *testing.T) {
	for _, spec := range testSpecs {
		t.Run(spec.Name, func(t *testing.T) {
			dir := t.TempDir()

			p, err := Engine{}.Plan(spec, dir, nil)
			if err != nil {
				t.Fatalf("plan: %v", err)
			}
			if p.BaseImage != spec.BaseImage {
				t.Errorf("base image = %q, want %q", p.BaseImage, spec.BaseImage)
			}
			if p.WorkDir != "/app" {
				t.Errorf("work dir = %q, want /app", p.WorkDir)
			}
			if !p.Deps.IsZero() {
				t.Errorf("expected zero Deps without a manifest, got %+v", p.Deps)
			}
			if len(p.BeforeSourceInstall) != 1 || !strings.Contains(p.BeforeSourceInstall[0], "opentelemetry-api") {
				t.Errorf("expected the managed OTel API install, got %v", p.BeforeSourceInstall)
			}
			wantEntry := []string{"python", "-u", "/relay/bootstrap.py"}
			if len(p.Entrypoint) != len(wantEntry) {
				t.Fatalf("entrypoint = %v, want %v", p.Entrypoint, wantEntry)
			}
			for i := range wantEntry {
				if p.Entrypoint[i] != wantEntry[i] {
					t.Errorf("entrypoint[%d] = %q, want %q", i, p.Entrypoint[i], wantEntry[i])
				}
			}
			if p.User != "10001:10001" {
				t.Errorf("user = %q, want 10001:10001", p.User)
			}
			if p.CopyOwner != "10001:10001" {
				t.Errorf("copy owner = %q, want 10001:10001", p.CopyOwner)
			}
			if !strings.Contains(p.UserSetup, "useradd -u 10001") {
				t.Errorf("user setup = %q, want a useradd for uid 10001", p.UserSetup)
			}
			if strings.Contains(p.UserSetup, "chown -R") {
				t.Errorf("user setup = %q must not recursively chown copied content", p.UserSetup)
			}
			if len(p.Env) != 1 || p.Env[0] != "PYTHONDONTWRITEBYTECODE=1" {
				t.Errorf("env = %v, want [PYTHONDONTWRITEBYTECODE=1]", p.Env)
			}

			// The uv runtime tool is carried through even with no dependencies,
			// so every Python build (dependency or managed install) can mount it
			// read-only; the tool itself never enters the workload image.
			if len(p.RuntimeTools) != 1 || p.RuntimeTools[0].Destination != "/usr/local/bin/uv" {
				t.Errorf("runtime tools = %+v, want the uv tool", p.RuntimeTools)
			}

			var found bool
			for _, f := range p.Files {
				if f.Path == "/relay/bootstrap.py" && string(f.Content) == string(Bootstrap) {
					found = true
					if f.Mode != fs.FileMode(0o644) {
						t.Errorf("bootstrap mode = %v, want 0644", f.Mode)
					}
				}
			}
			if !found {
				t.Error("expected bootstrap file /relay/bootstrap.py in plan, matched on Bootstrap content")
			}
		})
	}
}

// TestPlanUserSetupPreparesWritableEphemeralRoots pins that the managed
// Python image pre-creates every path Relay may mount an anonymous volume over
// with runtime-user ownership. Docker copies a mount target's mode and
// ownership into an empty volume, so a missing or root-owned directory would
// leave a volume the non-root process cannot write. It also pins that the setup
// does NOT recursively chown copied application content: COPY --chown owns that
// layer without duplicating dependency payload.
func TestPlanUserSetupPreparesWritableEphemeralRoots(t *testing.T) {
	p, err := Engine{}.Plan(testSpecs[0], t.TempDir(), nil)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	for _, fragment := range []string{
		"mkdir -p /tmp /run /var/cache",
		"chmod 1777 /tmp",
		"chown 10001:10001 /run /var/cache",
		"chmod 0775 /run /var/cache",
	} {
		if !strings.Contains(p.UserSetup, fragment) {
			t.Errorf("user setup = %q, want it to contain %q",
				p.UserSetup, fragment)
		}
	}
	if strings.Contains(p.UserSetup, "chown -R") {
		t.Errorf("user setup = %q must not recursively chown copied content", p.UserSetup)
	}
	if p.CopyOwner != userID {
		t.Errorf("copy owner = %q, want %q", p.CopyOwner, userID)
	}
}

// TestPlanWithRequirements pins the classic path: a requirements.txt is
// installed with uv's pip interface into the system environment (not pip, not a
// project-local .venv), and it stays valid even beside an unrelated
// pyproject.toml.
func TestPlanWithRequirements(t *testing.T) {
	for _, spec := range testSpecs {
		t.Run(spec.Name, func(t *testing.T) {
			dir := t.TempDir()
			write(t, dir, "requirements.txt", "# comment\n")

			p, err := Engine{}.Plan(spec, dir, nil)
			if err != nil {
				t.Fatalf("plan: %v", err)
			}
			if len(p.BeforeSourceInstall) != 1 || !strings.Contains(p.BeforeSourceInstall[0], "opentelemetry-api") {
				t.Errorf("expected only the managed OTel API install, got %v", p.BeforeSourceInstall)
			}
			want := plan.Deps{
				Files:   []string{"requirements.txt"},
				Install: "UV_CACHE_DIR=/root/.cache/uv UV_LINK_MODE=copy uv pip install --system -r requirements.txt",
				Dir:     "/app",
				CacheMounts: []plan.CacheMount{{
					ID:      spec.CacheIDBase("deps"),
					Target:  "/root/.cache/uv",
					Sharing: "shared",
				}},
			}
			if !p.Deps.Equal(want) {
				t.Errorf("deps = %+v, want %+v", p.Deps, want)
			}
			// The persistent uv cache replaces --no-cache: wheels resolve into
			// the mount, UV_LINK_MODE=copy keeps installs mount-safe, and the
			// app image's managed installs get their own role-distinct mount.
			if strings.Contains(p.Deps.Install, "--no-cache") {
				t.Errorf("deps install %q must use the cache mount, not --no-cache", p.Deps.Install)
			}
			wantPlanMount := []plan.CacheMount{{
				ID:      spec.CacheIDBase("install"),
				Target:  "/root/.cache/uv",
				Sharing: "shared",
			}}
			if len(p.InstallCacheMounts) != 1 || p.InstallCacheMounts[0] != wantPlanMount[0] {
				t.Errorf("InstallCacheMounts = %+v, want %+v", p.InstallCacheMounts, wantPlanMount)
			}
			if p.InstallCacheMounts[0].ID == p.Deps.CacheMounts[0].ID {
				t.Errorf("dep and managed-install cache ids must be role-distinct, both %q",
					p.InstallCacheMounts[0].ID)
			}
		})
	}
}

// TestPlanRequirementsBesideUnrelatedPyproject verifies the precedence rule:
// with requirements.txt present and NO uv.lock, requirements.txt wins even if a
// (tool-config-only) pyproject.toml also exists.
func TestPlanRequirementsBesideUnrelatedPyproject(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "requirements.txt", "six==1.16.0\n")
	write(t, dir, "pyproject.toml", "[tool.black]\nline-length = 100\n")

	p, err := Engine{}.Plan(testSpecs[0], dir, nil)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	want := plan.Deps{
		Files:   []string{"requirements.txt"},
		Install: "UV_CACHE_DIR=/root/.cache/uv UV_LINK_MODE=copy uv pip install --system -r requirements.txt",
		Dir:     "/app",
		CacheMounts: []plan.CacheMount{{
			ID:      testSpecs[0].CacheIDBase("deps"),
			Target:  "/root/.cache/uv",
			Sharing: "shared",
		}},
	}
	if !p.Deps.Equal(want) {
		t.Errorf("deps = %+v, want the requirements path %+v", p.Deps, want)
	}
}

// TestPlanNativeUvProject pins the native path: pyproject.toml + uv.lock select
// the frozen export+install workflow, both files participate (so a change to
// either re-fingerprints), and requirements.txt is ignored when a committed
// lock is present.
func TestPlanNativeUvProject(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "pyproject.toml", "[project]\nname = \"x\"\nversion = \"0.1.0\"\n")
	write(t, dir, "uv.lock", "version = 1\n")
	// requirements.txt is deliberately also present: the committed lock must win.
	write(t, dir, "requirements.txt", "six==1.16.0\n")

	p, err := Engine{}.Plan(testSpecs[0], dir, nil)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	want := plan.Deps{
		Files:   []string{"pyproject.toml", "uv.lock"},
		Install: nativeInstall,
		Dir:     "/app",
		CacheMounts: []plan.CacheMount{{
			ID:      testSpecs[0].CacheIDBase("deps"),
			Target:  "/root/.cache/uv",
			Sharing: "shared",
		}},
	}
	if !p.Deps.Equal(want) {
		t.Errorf("deps = %+v, want the native uv path %+v", p.Deps, want)
	}
	// Both uv invocations run against the persistent cache (no --no-cache).
	if strings.Contains(p.Deps.Install, "--no-cache") {
		t.Errorf("native install must use the cache mount, not --no-cache: %q", p.Deps.Install)
	}
	for _, banned := range []string{" -r requirements.txt", "pip install --no-cache-dir"} {
		if strings.Contains(p.Deps.Install, banned) {
			t.Errorf("native install must not use %q: %q", banned, p.Deps.Install)
		}
	}
	// The workflow is frozen/locked: it must not resolve a fresh set.
	for _, wantFlag := range []string{"uv export --locked", "--no-emit-project", "uv pip install --system"} {
		if !strings.Contains(p.Deps.Install, wantFlag) {
			t.Errorf("native install %q missing %q", p.Deps.Install, wantFlag)
		}
	}
	// Clean extraction: the locked set is exported to Relay's transient file,
	// chained with && so an export failure aborts the build instead of
	// installing an empty set, installed into the system site-packages the
	// entrypoint reads, and the transient file is removed in the SAME RUN so
	// the finished layer carries the packages and nothing else.
	export := "uv export --locked --no-dev --no-emit-project -o " + exportedRequirements
	exportIdx := strings.Index(p.Deps.Install, export)
	installIdx := strings.Index(p.Deps.Install, "uv pip install --system -r "+exportedRequirements)
	remove := "&& rm -f " + exportedRequirements
	removeIdx := strings.Index(p.Deps.Install, remove)
	if exportIdx < 0 || installIdx < 0 || removeIdx < 0 {
		t.Fatalf("native install %q must export, install, and remove %s",
			p.Deps.Install, exportedRequirements)
	}
	if !(exportIdx < installIdx && installIdx < removeIdx) {
		t.Errorf("native install order must be export (%d) < install (%d) < cleanup (%d): %q",
			exportIdx, installIdx, removeIdx, p.Deps.Install)
	}
	if !strings.Contains(p.Deps.Install, export+" && ") {
		t.Errorf("native install must chain the export with && to fail closed: %q", p.Deps.Install)
	}
}

// TestPlanNativeIncompleteErrors pins the deterministic incomplete-native
// behavior: uv.lock without pyproject.toml and pyproject.toml without uv.lock
// both error rather than guessing, while a lone requirements.txt stays valid.
func TestPlanNativeIncompleteErrors(t *testing.T) {
	cases := []struct {
		name   string
		files  map[string]string
		wantOK bool
	}{
		{
			name:  "lock without pyproject",
			files: map[string]string{"uv.lock": "version = 1\n"},
		},
		{
			name:  "pyproject without lock",
			files: map[string]string{"pyproject.toml": "[project]\nname = \"x\"\n"},
		},
		{
			// A lone lock is never trusted, even beside a requirements.txt:
			// the lock cannot be validated without its pyproject.
			name: "lock without pyproject errors even with requirements",
			files: map[string]string{
				"uv.lock":          "version = 1\n",
				"requirements.txt": "six==1.16.0\n",
			},
		},
		{
			name:   "requirements only stays valid",
			files:  map[string]string{"requirements.txt": "six==1.16.0\n"},
			wantOK: true,
		},
		{
			name: "lock wins when complete",
			files: map[string]string{
				"pyproject.toml":   "[project]\nname = \"x\"\n",
				"uv.lock":          "version = 1\n",
				"requirements.txt": "six==1.16.0\n",
			},
			wantOK: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, content := range tc.files {
				write(t, dir, name, content)
			}
			_, err := Engine{}.Plan(testSpecs[0], dir, nil)
			if tc.wantOK && err != nil {
				t.Fatalf("plan: unexpected error %v", err)
			}
			if !tc.wantOK {
				if err == nil {
					t.Fatal("expected an error for an incomplete native uv project")
				}
				if !strings.Contains(err.Error(), "incomplete") {
					t.Errorf("error = %q, want it to mention an incomplete native project", err)
				}
			}
		})
	}
}

// TestPlanRequirementsOnlyInstallUsesUv pins that the classic path never shells
// out to pip: the install command must invoke the copied uv binary.
func TestPlanRequirementsOnlyInstallUsesUv(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "requirements.txt", "six==1.16.0\n")

	p, err := Engine{}.Plan(testSpecs[0], dir, nil)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if strings.HasPrefix(p.Deps.Install, "pip ") {
		t.Errorf("requirements install must use uv, got %q", p.Deps.Install)
	}
	if !strings.Contains(p.Deps.Install, "--system") {
		t.Errorf("requirements install must target the system environment, got %q", p.Deps.Install)
	}
}

// TestPlanInstallsManagedOtelAPI pins the trace-propagation build change: every
// Python app image installs the OpenTelemetry API with uv into the system
// environment (where the bootstrap and any user SDK resolve it), the spec is
// shell-safe (a range, unlike Node's exact pin, because the Python API version
// is coupled to the user's SDK), and the install stays OUT of the reusable
// dependency layer so it never perturbs the dependency fingerprint.
func TestPlanInstallsManagedOtelAPI(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "requirements.txt", "six==1.16.0\n")

	p, err := Engine{}.Plan(testSpecs[0], dir, nil)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(p.BeforeSourceInstall) != 1 {
		t.Fatalf("BeforeSourceInstall = %v, want exactly the managed OTel API install", p.BeforeSourceInstall)
	}
	cmd := p.BeforeSourceInstall[0]
	if !strings.HasPrefix(cmd, uvCacheEnv+" uv pip install --system") {
		t.Errorf("managed install must use uv --system on the persistent cache, got %q", cmd)
	}
	if strings.Contains(cmd, "--no-cache") {
		t.Errorf("managed install must use the cache mount, not --no-cache: %q", cmd)
	}
	if !strings.Contains(cmd, "opentelemetry-api") {
		t.Errorf("managed install must install the OpenTelemetry API, got %q", cmd)
	}
	// The version range's < and > would be shell redirection if unquoted.
	if !strings.Contains(cmd, "'opentelemetry-api") {
		t.Errorf("managed install spec must be single-quoted, got %q", cmd)
	}
	// It is a build step, not a reusable dependency: Deps stays the user's.
	if strings.Contains(p.Deps.Install, "opentelemetry") {
		t.Errorf("managed OTel install must not enter the dependency layer, got %q", p.Deps.Install)
	}
}

// TestPlanToolCommandsDeclareManagedInstalls pins the per-command tool
// selection: every Python managed install runs uv (the OTel API floor, the
// full invocation set, the optional zuvloop pin), so the whole
// BeforeSourceInstall list is declared as tool commands — exactly what the
// renderer mounts the read-only toolchain on. The dependency install itself is
// declared by the builder's synthetic dependency plan, never here (it lives in
// Deps, not in an image command list).
func TestPlanToolCommandsDeclareManagedInstalls(t *testing.T) {
	for _, tc := range []struct {
		name    string
		zuvloop bool
	}{
		{name: "otel only"},
		{name: "otel and zuvloop", zuvloop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := testSpecs[0]
			spec.PythonZuvloop = tc.zuvloop

			p, err := Engine{}.Plan(spec, t.TempDir(), []string{"handler"})
			if err != nil {
				t.Fatalf("plan: %v", err)
			}
			if len(p.BeforeSourceInstall) == 0 {
				t.Fatalf("fixture must produce managed installs, got none")
			}
			if len(p.ToolCommands) != len(p.BeforeSourceInstall) {
				t.Fatalf("ToolCommands = %v, want every managed install %v",
					p.ToolCommands, p.BeforeSourceInstall)
			}
			for i, cmd := range p.ToolCommands {
				if cmd != p.BeforeSourceInstall[i] {
					t.Errorf("ToolCommands[%d] = %q, want %q", i, cmd, p.BeforeSourceInstall[i])
				}
				if !strings.Contains(cmd, " uv ") && !strings.HasSuffix(cmd, " uv") &&
					!strings.Contains(cmd, uvCacheEnv+" uv") {
					t.Errorf("declared tool command must invoke uv: %q", cmd)
				}
			}
			// The dependency install is plan data (Deps), not an image
			// command, so it is not duplicated into ToolCommands.
			if len(p.Deps.Files) > 0 && containsString(p.ToolCommands, p.Deps.Install) {
				t.Errorf("the dependency install must not appear in ToolCommands: %v", p.ToolCommands)
			}
		})
	}
}

// containsString reports whether cmds holds want exactly.
func containsString(cmds []string, want string) bool {
	for _, cmd := range cmds {
		if cmd == want {
			return true
		}
	}
	return false
}
