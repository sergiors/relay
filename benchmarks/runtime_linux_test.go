//go:build benchmark && linux

package benchmarks

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"relay/internal/worker"
)

func requireRuntimeBenchmarkPlatform(t *testing.T) {
	t.Helper()
	if _, err := os.Stat("/proc/self/stat"); err != nil {
		t.Fatalf("runtime benchmark requires readable /proc: %v", err)
	}
}

func launchRuntimeWorkerCommand(cmd *exec.Cmd) error {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWNS,
		Pdeathsig:  syscall.SIGTERM,
	}
	return nil
}

func runtimeWorkerSocketPath(pid int) string {
	return fmt.Sprintf("/proc/%d/root%s", pid, worker.SocketPath)
}

// runtimeWorkerProcMetrics reads the worker process's cumulative CPU seconds
// and resident memory. Linux reports utime/stime in USER_HZ, which is 100 on
// every mainstream Linux ABI.
func runtimeWorkerProcMetrics(pid int) (cpuSeconds float64, rssBytes int64, ok bool) {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, 0, false
	}
	text := string(stat)
	end := strings.LastIndex(text, ")")
	if end < 0 || end+2 > len(text) {
		return 0, 0, false
	}
	fields := strings.Fields(text[end+1:])
	// Fields after ")" start at field 3 (state); utime is field 14 (index 11),
	// stime is field 15 (index 12).
	if len(fields) < 13 {
		return 0, 0, false
	}
	utime, errU := strconv.ParseUint(fields[11], 10, 64)
	stime, errS := strconv.ParseUint(fields[12], 10, 64)
	if errU != nil || errS != nil {
		return 0, 0, false
	}
	statm, err := os.ReadFile(fmt.Sprintf("/proc/%d/statm", pid))
	if err != nil {
		return 0, 0, false
	}
	statmFields := strings.Fields(string(statm))
	if len(statmFields) < 2 {
		return 0, 0, false
	}
	pages, err := strconv.ParseUint(statmFields[1], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	cpuTicks := utime + stime
	return float64(cpuTicks) / 100.0, int64(pages) * int64(os.Getpagesize()), true
}
