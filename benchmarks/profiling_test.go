//go:build benchmark

package benchmarks

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"syscall"
	"testing"
	"time"
)

func benchOutDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join("artifacts",
		fmt.Sprintf("relay-broker-bench-%d", time.Now().UnixNano()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create artifact directory: %v", err)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("resolve artifact directory: %v", err)
	}
	t.Logf("benchmark artifacts: %s", abs)
	return abs
}

// measuredRunCPUProfile starts a CPU profile for a measured run only; the
// warmup run keeps the artifact set lean. The returned stop function is a
// no-op when profiling did not start, so deferring it is always safe.
func measuredRunCPUProfile(
	t *testing.T, outDir string, run int, name string,
) func() {
	t.Helper()
	if outDir == "" || run < warmupRuns {
		return func() {}
	}
	return startRunCPUProfile(t, outDir, name)
}

func startRunCPUProfile(t *testing.T, outDir, name string) func() {
	t.Helper()
	f, err := os.Create(filepath.Join(outDir, name))
	if err != nil {
		t.Logf("cpu profile %s not created: %v", name, err)
		return func() {}
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		t.Logf("cpu profile %s not started: %v", name, err)
		_ = f.Close()
		return func() {}
	}
	return func() {
		pprof.StopCPUProfile()
		_ = f.Close()
	}
}

func writeStateProfiles(t *testing.T, outDir string) {
	t.Helper()
	runtime.GC()
	for _, kind := range []string{"heap", "allocs", "block"} {
		p := pprof.Lookup(kind)
		if p == nil {
			continue
		}
		f, err := os.Create(filepath.Join(outDir, kind+".prof"))
		if err != nil {
			t.Logf("profile %s not created: %v", kind, err)
			continue
		}
		if err := p.WriteTo(f, 0); err != nil {
			t.Logf("profile %s not written: %v", kind, err)
		}
		_ = f.Close()
	}
	t.Logf("wrote heap, allocs, and block profiles to %s", outDir)
}

// processCPUSeconds returns this process's cumulative CPU seconds through
// getrusage, so each run can report the runner's own CPU cost as a delta.
func processCPUSeconds() (float64, bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false
	}
	user := float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6
	sys := float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6
	return user + sys, true
}
