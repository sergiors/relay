//go:build integration

// Phase 4 toolchain integration coverage: two applications of the same managed
// runtime prepared concurrently share one content-addressed toolchain stage.
// Both workload images must end up tool-free even though the stage is built
// (and cached) once — the stage is only ever mounted read-only during the
// install RUNs.
package runtime_test

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

func newToolchainPythonApp(t *testing.T, name string) app.App {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: python3.14
events:
  - handler: handler.run
    pattern:
      status: [COMPLETED]
`)
	writeFile(t, dir, "handler.py", "def run(event, context):\n    print('toolchain ok')\n")
	return app.App{Name: name, Dir: dir, Template: &app.Template{Runtime: "python3.14"}}
}

// TestIntegrationToolchainStageSharedAcrossConcurrentAppPrepares prepares two
// distinct apps of the same runtime concurrently. Their Dockerfiles define the
// identical content-addressed toolchain stage, so BuildKit must reuse it (or
// build it once under concurrency), and both final workload images must be
// tool-free: the stage is only ever mounted read-only during install RUNs, so
// no Relay-provided tool or stage path leaks into the image.
func TestIntegrationToolchainStageSharedAcrossConcurrentAppPrepares(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	names := []string{
		fmt.Sprintf("toolchain-a-%s", runtime.GOARCH),
		fmt.Sprintf("toolchain-b-%s", runtime.GOARCH),
	}
	for _, name := range names {
		t.Cleanup(cleanupImagePrefixes(cli, appRepoPrefix+name+":"))
	}

	apps := make([]app.App, len(names))
	for i, name := range names {
		apps[i] = newToolchainPythonApp(t, name)
	}

	m, _ := newManager(t)
	prepared := make([]*Prepared, len(apps))
	errs := make([]error, len(apps))
	var wg sync.WaitGroup
	for i := range apps {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			prepared[i], errs[i] = m.Prepare(ctx, apps[i])
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("prepare %s: %v", apps[i].Name, err)
		}
	}
	if prepared[0].Image == prepared[1].Image {
		t.Fatalf("two distinct apps resolved the same image %q", prepared[0].Image)
	}

	for _, p := range prepared {
		// The toolchain is build-only: uv must be absent from PATH and every
		// Relay toolchain path, while the image still runs (prepared above
		// through the real build path).
		out, err := runImageCommand(ctx, t, p.Image, []string{
			"sh", "-c",
			"test ! -x /usr/local/bin/uv && test ! -e /relay-tools &&" +
				" test ! -e /run/relay-tools && ! command -v uv",
		})
		if err != nil {
			t.Fatalf("tool-absence probe %s failed: %v (output: %q)", p.Name, err, out)
		}
	}
}
