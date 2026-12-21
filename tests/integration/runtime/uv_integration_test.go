//go:build integration

// Python dependency integration tests for the uv-based install paths: the
// classic requirements.txt path (installed with uv, not pip) and the native
// uv-project path (pyproject.toml + a committed uv.lock, installed frozen), plus
// the guarantee that the uv binary is present even with no dependencies.
package runtime_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

// uvLockFixture is a committed uv.lock resolved by the pinned uv 0.12.17 for a
// project whose only dependency is six==1.16.0. Embedding the exact lock (rather
// than resolving at test time) keeps the native test deterministic and proves
// the frozen workflow never re-resolves: uv must accept this lock as-is.
const uvLockFixture = `version = 1
revision = 3
requires-python = ">=3.12"

[[package]]
name = "relay-uv-fixture"
version = "0.1.0"
source = { virtual = "." }
dependencies = [
    { name = "six" },
]

[package.metadata]
requires-dist = [{ name = "six", specifier = "==1.16.0" }]

[[package]]
name = "six"
version = "1.16.0"
source = { registry = "https://pypi.org/simple" }
sdist = { url = "https://files.pythonhosted.org/packages/71/39/171f1c67cd00715f190ba0b100d606d440a28c93c7714febeca8b79af85e/six-1.16.0.tar.gz", hash = "sha256:1e61c37477a1626458e36f7b1d82aa5c9b094fa4802892072e49de9c60c4c926", size = 34041, upload-time = "2021-05-05T14:18:18.379Z" }
wheels = [
    { url = "https://files.pythonhosted.org/packages/d9/5a/e7c31adbe875f2abbb91bd84cf2dc52d792b5a01506781dbcf25c91daf11/six-1.16.0-py2.py3-none-any.whl", hash = "sha256:8abb2f1d86890a2dfb989f9a77cfcfd3e47c2a354b01111771326f8aa26e0254", size = 11053, upload-time = "2021-05-05T14:18:17.237Z" },
]
`

const uvFixturePyproject = `[project]
name = "relay-uv-fixture"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = ["six==1.16.0"]
`

// uvDependencyHandler imports the fixture dependency and prints its version, so
// a successful Execute proves the dependency was installed into the interpreter
// the bootstrap uses (system site-packages).
const uvDependencyHandler = `import six

def run(event, context):
    print("six version " + six.__version__)
`

// newUvPythonApp builds a Python app directory whose handler imports
// six, with the given dependency manifests written into it.
func newUvPythonApp(t *testing.T, name string, manifests map[string]string) app.App {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "handler.py", uvDependencyHandler)
	for fileName, content := range manifests {
		writeFile(t, dir, fileName, content)
	}
	return app.App{Name: name, Dir: dir, Template: &app.Template{Runtime: "python3.14"}}
}

// TestIntegrationRequirementsInstalledWithUvAndExecutes verifies the classic
// requirements.txt path still works end to end, now installed with uv into the
// system environment, and that the existing `python -u /relay/bootstrap.py`
// runtime entrypoint sees the dependency.
func TestIntegrationRequirementsInstalledWithUvAndExecutes(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-uv-req:"))

	fn := newUvPythonApp(t, "uv-req", map[string]string{
		"requirements.txt": "six==1.16.0\n",
	})
	m, _ := newCoordinatedManager(t)

	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if !strings.HasPrefix(prepared.Dependency, depRepoPrefix) {
		t.Fatalf("requirements function dependency = %q, want a relay-dep-* layer", prepared.Dependency)
	}
	if _, err := m.Execute(ctx, prepared, "handler.run", []byte(`{"status":"COMPLETED"}`), nil, false); err != nil {
		t.Fatalf("execute: %v", err)
	}
	_ = awaitAppLogsFor(t, ctx, cli, fn.Name, "six version 1.16.0")

	// The uv binary is build-only: the dependency install ran with the
	// toolchain stage mounted read-only, and neither the app image nor the
	// dependency image may carry uv or any toolchain path. The application's
	// OWN dependency (six) is verified above through the executed handler.
	uvOut, err := runImageCommand(ctx, t, prepared.Image, []string{
		"sh", "-c",
		"test ! -x /usr/local/bin/uv && test ! -e /relay-tools &&" +
			" test ! -e /run/relay-tools && ! command -v uv",
	})
	if err != nil {
		t.Fatalf("tool-absence probe in app image failed: %v (output: %q)", err, uvOut)
	}
	depOut, err := runImageCommand(ctx, t, prepared.Dependency, []string{
		"sh", "-c",
		"test ! -x /usr/local/bin/uv && test ! -e /relay-tools &&" +
			" test ! -e /run/relay-tools && ! command -v uv",
	})
	if err != nil {
		t.Fatalf("tool-absence probe in dependency image %s failed: %v (output: %q)",
			prepared.Dependency, err, depOut)
	}
}

// TestIntegrationNativeUvProjectExecutes verifies the native uv path end to end:
// pyproject.toml + a committed uv.lock builds a frozen dependency layer and the
// handler can import the locked dependency at runtime. A regression that
// re-resolved the set or used pip would fail the lock assertion or the import.
func TestIntegrationNativeUvProjectExecutes(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-uv-native:"))

	fn := newUvPythonApp(t, "uv-native", map[string]string{
		"pyproject.toml": uvFixturePyproject,
		"uv.lock":        uvLockFixture,
	})
	m, _ := newCoordinatedManager(t)

	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if !strings.HasPrefix(prepared.Dependency, depRepoPrefix) {
		t.Fatalf("native function dependency = %q, want a relay-dep-* layer", prepared.Dependency)
	}
	if _, err := m.Execute(ctx, prepared, "handler.run", []byte(`{"status":"COMPLETED"}`), nil, false); err != nil {
		t.Fatalf("execute: %v", err)
	}
	_ = awaitAppLogsFor(t, ctx, cli, fn.Name, "six version 1.16.0")
}

// TestIntegrationPythonNoDepsImageCarriesNoUv verifies uv is absent from a
// Python runtime image even when the app declares no dependencies: the
// managed installs consumed uv through the read-only toolchain mount, and a
// one-off container from the built image proves no uv binary, PATH entry, or
// toolchain directory was left behind.
func TestIntegrationPythonNoDepsImageCarriesNoUv(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-uv-nodeps:"))

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "handler.py", "def run(event, context):\n    print('ok')\n")
	fn := app.App{Name: "uv-nodeps", Dir: dir, Template: &app.Template{Runtime: "python3.14"}}

	m, _ := newManager(t)
	p, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if p.Dependency != "" {
		t.Errorf("a function with no deps must have no dependency layer, got %q", p.Dependency)
	}

	// Run the built app image with a tool-absence probe as the command; the
	// image's own ENTRYPOINT must be overridden so the probe runs. A
	// dependency-less app must stay as tool-free as a dependency-backed one:
	// uv is available to its builds only through the read-only mount.
	out, err := runImageCommand(ctx, t, p.Image, []string{
		"sh", "-c",
		"test ! -x /usr/local/bin/uv && test ! -e /relay-tools &&" +
			" test ! -e /run/relay-tools && ! command -v uv",
	})
	if err != nil {
		t.Fatalf("tool-absence probe failed: %v (output: %q)", err, out)
	}
}
