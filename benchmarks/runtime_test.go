//go:build benchmark

package benchmarks

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	stdruntime "runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/git"
	"relay/internal/testutil"
	"relay/internal/worker"
)

const (
	runtimeBenchmarkReadyTimeout     = 10 * time.Minute
	runtimeBenchmarkStopTimeout      = 2 * time.Minute
	runtimeBenchmarkCallbackPoll     = 20 * time.Millisecond
	runtimeBenchmarkSettlePoll       = 25 * time.Millisecond
	runtimeBenchmarkLocalSample      = 100 * time.Millisecond
	runtimeBenchmarkRemoteSampleTick = 10
	runtimeBenchmarkWarmupCap        = 1000
	runtimeSettleWait                = 2 * time.Minute

	runtimeAppConcurrency = 2
	runtimeAppMemory      = "256MiB"
	runtimeAppCPUs        = "1"
	runtimeAppPids        = 128
	runtimeHandlerTimeout = "30s"

	runtimeRedisStreamRetention     = "24h"
	runtimeRedisInvocationRetention = "48h"
	runtimeDLQRetention             = "168h"
	runtimeStatsRetention           = "168h"
)

func runtimePhaseTimeout(size int) time.Duration {
	return 5*time.Minute + time.Duration(size)*20*time.Millisecond
}

type runtimeScenario struct {
	name      string
	appPrefix string
	runtimeID string
	baseImage string
	tags      []string
	workMs    int
	sizes     []int
	workers   int
	note      string
}

func runtimeBenchmarkScenarios() []runtimeScenario {
	return []runtimeScenario{
		{
			name: "minimal-python", appPrefix: "benchpy",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			tags: []string{"single"}, sizes: []int{1000, 10000}, workers: 1,
		},
		{
			name: "minimal-node", appPrefix: "benchnode",
			runtimeID: "nodejs24.x", baseImage: "node:24-alpine",
			tags: []string{"single"}, sizes: []int{1000, 10000}, workers: 1,
		},
		{
			name: "simulated-100ms-python", appPrefix: "benchslow",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			tags: []string{"single"}, workMs: 100, sizes: []int{1000}, workers: 1,
			note: "~100ms simulated sleep in the handler",
		},
		{
			name: "three-handlers-node", appPrefix: "benchthree",
			runtimeID: "nodejs24.x", baseImage: "node:24-alpine",
			tags: []string{"first", "second", "third"}, sizes: []int{1000}, workers: 1,
			note: "3 sequential matching handlers; one settled event = 3 invocations",
		},
		{
			name: "minimal-python-2workers", appPrefix: "bench2w",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			tags: []string{"single"}, sizes: []int{1000}, workers: 2,
			note: "2 Relay workers sharing one consumer group; app concurrency 2 per worker",
		},
	}
}

type runtimeBenchmarkEnv struct {
	redisURI    string
	natsURI     string
	databaseURI string
	docker      *client.Client
}

func TestRuntimeBenchmark(t *testing.T) {
	requireRuntimeBenchmarkPlatform(t)
	requireRuntimeBenchmarkPaths(t)
	env := runtimeBenchmarkEnv{
		redisURI:    testutil.RequireEnv(t, "TEST_REDIS_URI"),
		natsURI:     testutil.RequireEnv(t, "TEST_NATS_URI"),
		databaseURI: testutil.RequireEnv(t, "TEST_DATABASE_URI"),
		docker:      testutil.RequireDocker(t),
	}
	if _, err := os.Stat(git.ConfigPath); err == nil {
		t.Fatalf("runtime benchmark requires no configured Git source at %s", git.ConfigPath)
	}
	binary := buildRuntimeRelayBinary(t)
	callbacks := newRuntimeCallbackServer(t)
	var runSeq atomic.Int64
	var results []runtimeScenarioResult

	for _, sc := range runtimeBenchmarkScenarios() {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			appName := testutil.UniqueName(t, sc.appPrefix)
			writeRuntimeApp(t, appName, sc, callbacks.callbackURL)
			t.Cleanup(func() {
				removeRuntimeAppImages(t, env.docker, appName)
			})
			for _, broker := range []string{"redis", "nats"} {
				broker := broker
				for _, size := range sc.sizes {
					size := size
					t.Run(fmt.Sprintf("%s_%d", broker, size), func(t *testing.T) {
						result := runRuntimeBrokerScenario(
							t, env, binary, callbacks, appName, sc, broker, size, &runSeq,
						)
						results = append(results, result)
					})
				}
			}
		})
	}

	if len(results) == 0 {
		t.Fatal("runtime benchmark produced no results")
	}
	settings := results[0].settings
	for _, result := range results {
		if result.settings != settings {
			t.Fatalf("worker settings differ between %s/%s and %s/%s: %+v vs %+v",
				results[0].broker, results[0].scenario,
				result.broker, result.scenario, settings, result.settings)
		}
	}
	versions := make(map[string]string)
	for _, result := range results {
		if result.runtimeID == "" {
			continue
		}
		desc := result.runtimeBase
		if result.runtimeVer != "" {
			if desc != "" {
				desc += ", "
			}
			desc += result.runtimeVer
		}
		if desc != "" {
			versions[result.runtimeID] = desc
		}
	}
	info := runtimeReportInfo{
		settings:       settings,
		versions:       versions,
		appConcurrency: runtimeAppConcurrency,
		memoryLimit:    runtimeAppMemory,
		cpusLimit:      runtimeAppCPUs,
		pidsLimit:      runtimeAppPids,
	}
	t.Log("\n" + renderRuntimeReport(results, info))
}

func requireRuntimeBenchmarkPaths(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Fatalf("runtime benchmark must run as root so it can use %s and %s; "+
			"run it through make ci-local-benchmark-runtime",
			app.Dir, filepath.Dir(worker.SocketPath))
	}
	if err := os.MkdirAll(app.Dir, 0o755); err != nil {
		t.Fatalf("prepare %s: %v", app.Dir, err)
	}
	if err := os.MkdirAll(filepath.Dir(worker.SocketPath), 0o755); err != nil {
		t.Fatalf("prepare %s: %v", filepath.Dir(worker.SocketPath), err)
	}
}

func buildRuntimeRelayBinary(t *testing.T) string {
	t.Helper()
	root, err := runtimeBenchmarkModuleRoot()
	if err != nil {
		t.Fatalf("locate module root: %v", err)
	}
	binary := filepath.Join(t.TempDir(), "relay")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd")
	cmd.Dir = root
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build Relay binary: %v\n%s", err, out)
	}
	return binary
}

func runtimeBenchmarkModuleRoot() (string, error) {
	if _, file, _, ok := stdruntime.Caller(0); ok {
		dir := filepath.Dir(file)
		for i := 0; i < 5; i++ {
			if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
				return dir, nil
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for dir := wd; ; dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found from %s", wd)
		}
	}
}

func writeRuntimeApp(t *testing.T, appName string, sc runtimeScenario, callbackURL string) {
	t.Helper()
	dir := filepath.Join(app.Dir, appName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create app dir %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	writeRuntimeFile(t, filepath.Join(dir, "template.yaml"),
		runtimeAppTemplate(sc, callbackURL))
	if strings.HasPrefix(sc.runtimeID, "python") {
		writeRuntimeFile(t, filepath.Join(dir, "handler.py"),
			runtimePythonHandler(sc))
	} else {
		writeRuntimeFile(t, filepath.Join(dir, "handler.js"),
			runtimeNodeHandler(sc))
	}
}

func writeRuntimeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func runtimeAppTemplate(sc runtimeScenario, callbackURL string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "runtime: %s\nconcurrency: %d\nresources:\n"+
		"  memory: %s\n  cpus: %s\n  pids: %d\nenv:\n  CALLBACK_URL: %q\nevents:\n",
		sc.runtimeID, runtimeAppConcurrency, runtimeAppMemory,
		runtimeAppCPUs, runtimeAppPids, callbackURL)
	for _, tag := range sc.tags {
		fmt.Fprintf(&b, "  - handler: handler.%s\n    timeout: %s\n"+
			"    retries: 0\n    pattern:\n      recordType: [INSERT]\n"+
			"      tableName: [users]\n", tag, runtimeHandlerTimeout)
	}
	return b.String()
}

func runtimePythonHandler(sc runtimeScenario) string {
	var b strings.Builder
	b.WriteString(`import json
import os
import time
import urllib.request

# The callback server is directly reachable from the container; bypass any
# container proxy environment so callbacks do not depend on proxy behavior.
_CALLBACK_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def _send(event, tag, work_ms):
    body = json.dumps({
        "eventId": event["newImage"]["eventId"],
        "handler": tag,
        "workMs": work_ms,
    }).encode("utf-8")
    request = urllib.request.Request(
        os.environ["CALLBACK_URL"],
        data=body,
        headers={"content-type": "application/json"},
        method="POST",
    )
    with _CALLBACK_OPENER.open(request, timeout=10) as response:
        response.read()

`)
	for _, tag := range sc.tags {
		fmt.Fprintf(&b, "def %s(event, context):\n    start = time.perf_counter()\n", tag)
		if sc.workMs > 0 {
			fmt.Fprintf(&b, "    time.sleep(%.3f)\n", float64(sc.workMs)/1000)
		}
		fmt.Fprintf(&b, "    work_ms = (time.perf_counter() - start) * 1000.0\n"+
			"    _send(event, %q, work_ms)\n\n", tag)
	}
	return b.String()
}

func runtimeNodeHandler(sc runtimeScenario) string {
	var b strings.Builder
	b.WriteString(`const send = async (tag, event, workMs) => {
  const response = await fetch(process.env.CALLBACK_URL, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      eventId: event.newImage.eventId,
      handler: tag,
      workMs,
    }),
  });
  if (!response.ok) {
    throw new Error("callback failed: " + response.status);
  }
};

`)
	for _, tag := range sc.tags {
		fmt.Fprintf(&b, "export async function %s(event) {\n"+
			"  const start = process.hrtime.bigint();\n", tag)
		if sc.workMs > 0 {
			fmt.Fprintf(&b, "  await new Promise((resolve) => setTimeout(resolve, %d));\n",
				sc.workMs)
		}
		fmt.Fprintf(&b, "  const workMs = Number(process.hrtime.bigint() - start) / 1e6;\n"+
			"  await send(%q, event, workMs);\n}\n\n", tag)
	}
	return b.String()
}
