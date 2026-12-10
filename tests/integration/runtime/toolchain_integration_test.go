//go:build integration

// Phase 4 toolchain integration coverage: two applications of the same managed
// runtime prepared concurrently share one content-addressed toolchain stage.
// Both workload images must end up with the pinned tool even though the stage
// is built (and cached) once.
package runtime_test

import (
	"context"
	"fmt"
	"runtime"
	"strings"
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
// build it once under concurrency), and both final images must expose the
// pinned uv binary with no build-only stage root leaked into the workload.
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
		out, err := runImageCommand(ctx, t, p.Image, []string{
			"sh", "-c", "test -x /usr/local/bin/uv && test ! -e /opt/relay-tools && test ! -e /run/relay-tools && uv --version",
		})
		if err != nil {
			t.Fatalf("probe %s: %v", p.Name, err)
		}
		if !strings.Contains(out, "uv 0.12.17") {
			t.Errorf("%s uv output = %q, want the pinned uv 0.12.17", p.Name, out)
		}
	}
}
