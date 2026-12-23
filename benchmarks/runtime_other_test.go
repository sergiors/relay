//go:build benchmark && !linux

package benchmarks

import (
	"errors"
	"os/exec"
	"testing"

	"relay/internal/worker"
)

var errRuntimeBenchmarkUnsupported = errors.New("runtime benchmark requires Linux")

func requireRuntimeBenchmarkPlatform(t *testing.T) {
	t.Helper()
	t.Fatal("runtime benchmark requires Linux root with writable /apps and /run/relay paths " +
		"(per-worker private tmpfs mount for control-socket isolation); " +
		"run it through make ci-local-benchmark-runtime")
}

func launchRuntimeWorkerCommand(*exec.Cmd) error {
	return errRuntimeBenchmarkUnsupported
}

func runtimeWorkerSocketPath(int) string {
	return worker.SocketPath
}

func runtimeWorkerProcMetrics(int) (float64, int64, bool) {
	return 0, 0, false
}
