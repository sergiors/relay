//go:build integration

package python_test

// End-to-end coverage for zuvloop slow-callback instrumentation through the
// REAL embedded enabled bootstrap, the REAL official OpenTelemetry SDK/OTLP
// exporter, and the REAL pinned zuvloop package (not the factory test double).
// The bootstrap is driven over its authenticated channel at host Python
// runtime; the zuvloop wheel must be available for the host platform.

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const pinnedZuvloopVersion = "0.0.17"

var zuvloopPythonInstall = &sharedDir{
	message: "python3 cannot import or install the pinned zuvloop package",
}

// requirePythonAtLeast fails when the host python3 predates the pinned
// zuvloop's minimum runtime. It never skips: the surrounding integration suite
// fails rather than silently losing coverage when its environment is wrong.
func requirePythonAtLeast(t *testing.T, wantMajor, wantMinor int) {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatalf("python3 is required for these tests: %v", err)
	}
	out, err := exec.Command(python, "-c",
		"import sys; print('%d.%d' % sys.version_info[:2])").Output()
	if err != nil {
		t.Fatalf("check python3 version: %v", err)
	}
	version := strings.TrimSpace(string(out))
	majorText, minorText, ok := strings.Cut(version, ".")
	major, majorErr := strconv.Atoi(majorText)
	minor, minorErr := strconv.Atoi(minorText)
	if !ok || majorErr != nil || minorErr != nil ||
		major < wantMajor || (major == wantMajor && minor < wantMinor) {
		t.Fatalf("this test needs Python %d.%d or newer (pinned zuvloop %s); found %q",
			wantMajor, wantMinor, pinnedZuvloopVersion, version)
	}
}

// requireZuvloopPython resolves a PYTHONPATH directory holding the exact pinned
// zuvloop release. It is installed with --no-deps so it never shadows the OTel
// SDK/API tree supplied by requireOtelPython. It FAILS (never skips) when the
// host cannot provide the package.
func requireZuvloopPython(t *testing.T, otelDir string) string {
	t.Helper()
	requirePythonAtLeast(t, 3, 14)
	return zuvloopPythonInstall.resolve(t, func() (string, bool, error) {
		if err := pythonProbe("import zuvloop", otelDir); err == nil {
			return "", false, nil
		}
		return installZuvloopPython(otelDir)
	})
}

func installZuvloopPython(otelDir string) (string, bool, error) {
	python, err := exec.LookPath("python3")
	if err != nil {
		return "", false, err
	}
	type installer struct {
		name string
		bin  string
		args []string
	}
	var attempts []installer
	if uv, err := exec.LookPath("uv"); err == nil {
		attempts = append(attempts, installer{name: "uv", bin: uv, args: []string{
			"pip", "install", "--python", python,
		}})
	} else {
		attempts = append(attempts, installer{name: "uv lookup"})
	}
	attempts = append(attempts, installer{name: "pip", bin: python, args: []string{
		"-m", "pip", "install", "--quiet",
	}})

	var failures []string
	for _, inst := range attempts {
		if inst.bin == "" {
			failures = append(failures, inst.name+": not found on PATH")
			continue
		}
		dir, err := os.MkdirTemp("", "relay-zuvloop-python-")
		if err != nil {
			return "", false, err
		}
		args := append(append([]string{}, inst.args...), "--target", dir,
			"--no-deps", "zuvloop=="+pinnedZuvloopVersion)
		out, err := exec.Command(inst.bin, args...).CombinedOutput()
		if err != nil {
			failures = append(failures,
				inst.name+" install: "+err.Error()+": "+tailOutput(out))
			_ = os.RemoveAll(dir)
			continue
		}
		probePath := joinPythonPath(dir, otelDir)
		if probeErr := pythonProbe("import zuvloop", probePath); probeErr != nil {
			failures = append(failures, inst.name+" probe: "+probeErr.Error())
			_ = os.RemoveAll(dir)
			continue
		}
		return dir, true, nil
	}
	return "", false, &zuvloopInstallError{failures: failures}
}

type zuvloopInstallError struct{ failures []string }

func (e *zuvloopInstallError) Error() string {
	return "all pinned zuvloop install attempts failed:\n  " + strings.Join(e.failures, "\n  ")
}

func joinPythonPath(dirs ...string) string {
	parts := make([]string, 0, len(dirs))
	for _, dir := range dirs {
		if dir != "" {
			parts = append(parts, dir)
		}
	}
	return strings.Join(parts, string(os.PathListSeparator))
}

// zuvloopPythonEnv puts the no-deps pinned zuvloop directory before the OTel
// tree (so zuvloop resolves while its OTel imports come from the real install)
// and the test dir last.
func zuvloopPythonEnv(zuvDir, otelDir string, dirs ...string) string {
	return "PYTHONPATH=" + joinPythonPath(append([]string{zuvDir, otelDir}, dirs...)...)
}

// slowCallbackHandlerSource contains the probe handlers used by the
// slow-callback tests. All handlers are synchronous unless named async_*: a
// sync handler runs inline on the loop, so a blocking call inside it is the
// callback zuvloop times.
const slowCallbackHandlerSource = `
import asyncio
import time


def marker(event, context):
    loop = asyncio.get_running_loop()
    print("loop-module=%s" % type(loop).__module__.split(".")[0])
    print("duration=%s" % loop.slow_callback_duration)
    print("cpu=%s" % getattr(loop, "slow_callback_cpu_time_enabled", "n/a"))


def blocking(event, context):
    time.sleep(float(event.get("seconds", 0.15)))
    print("blocking-done")


async def async_sleep(event, context):
    await asyncio.sleep(float(event.get("seconds", 0.15)))
    print("async-sleep-done")


def busy(event, context):
    seconds = float(event.get("seconds", 0.15))
    deadline = time.process_time() + seconds
    while time.process_time() < deadline:
        pass
    print("busy-done")


async def _background_probe():
    await asyncio.sleep(0.05)
    loop = asyncio.get_running_loop()
    print("background duration=%s cpu=%s" % (
        loop.slow_callback_duration, loop.slow_callback_cpu_time_enabled))
    time.sleep(0.1)


def spawn_background(event, context):
    asyncio.create_task(_background_probe())
    print("background-spawned")
`

func slowCallbackSpans(rec *otlpReceiver) []otlpSpan {
	var out []otlpSpan
	for _, span := range rec.snapshot() {
		if span.Name == "zuvloop.slow_callback" {
			out = append(out, span)
		}
	}
	return out
}

// waitForSlowCallbacks polls until at least min slow-callback spans have been
// exported and returns them. The provider's batch delay is configured small by
// the callers; the bound leaves room for the OTel export worker.
func waitForSlowCallbacks(t *testing.T, rec *otlpReceiver, min int) []otlpSpan {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		spans := slowCallbackSpans(rec)
		if len(spans) >= min {
			return spans
		}
		if time.Now().After(deadline) {
			t.Fatalf("receiver got %d slow-callback span(s), want >= %d; all spans: %+v",
				len(spans), min, rec.snapshot())
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// waitForSlowCallbacksCountStable proves the async-sleep control and the
// high-threshold invocation produced no new slow-callback span.
// waitForCPUSlowCallbacks polls until min slow-callback spans carry cpu_time.
func waitForCPUSlowCallbacks(t *testing.T, rec *otlpReceiver, min int) []otlpSpan {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var out []otlpSpan
		for _, span := range slowCallbackSpans(rec) {
			if span.Attributes["cpu_time"] != "" {
				out = append(out, span)
			}
		}
		if len(out) >= min {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("receiver got %d CPU slow-callback span(s), want >= %d; all spans: %+v",
				len(out), min, rec.snapshot())
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func waitForSlowCallbacksCountStable(t *testing.T, rec *otlpReceiver, want int) {
	t.Helper()
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := len(slowCallbackSpans(rec)); got != want {
			t.Fatalf("slow-callback span count = %d, want %d (a non-blocking callback or a callback below the threshold must not be reported)", got, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestPythonZuvloopSlowCallbackExportsOTLPSpan proves the real pinned zuvloop
// emits an actual OTLP slow-callback span for a blocking callback, that an
// async sleep does not, that a high per-invocation threshold suppresses it, and
// that removing the app override restores the default 0.1s threshold.
func TestPythonZuvloopSlowCallbackExportsOTLPSpan(t *testing.T) {
	requirePython(t)
	otelDir := requireOtelPython(t)
	zuvDir := requireZuvloopPython(t, otelDir)
	rec := newHTTPOTLPReceiver(t)

	dir := t.TempDir()
	writeHandler(t, dir, "handler", slowCallbackHandlerSource)
	p := startEmbeddedBootstrap(t, dir, bootstrapVariant(t, true), []string{
		zuvloopPythonEnv(zuvDir, otelDir, dir),
		"OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf",
		"OTEL_BSP_SCHEDULE_DELAY=25",
		"OTEL_SERVICE_NAME=zuvloop-slow",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION=0.1",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=false",
	})

	// First invocation installs Relay's managed provider and applies the
	// app-tier zuvloop settings (threshold 0.05s, CPU time off). zuvloop then
	// arms slow-callback monitoring within metrics_interval (10s); wait it out.
	first := p.invoke(t, "handler.marker", `{}`, map[string]string{
		"OTEL_EXPORTER_OTLP_ENDPOINT":           rec.endpoint,
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "0.05",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME": "false",
	})
	if !first.OK {
		t.Fatalf("first invoke failed: %s", first.Err)
	}
	if !strings.Contains(first.Out, "loop-module=zuvloop") {
		t.Fatalf("first invocation must run on the real zuvloop loop, out = %q", first.Out)
	}
	time.Sleep(11 * time.Second)

	before := len(slowCallbackSpans(rec))
	blocking := p.invoke(t, "handler.blocking", `{}`, map[string]string{
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "0.05",
	})
	if !blocking.OK {
		t.Fatalf("blocking invoke failed: %s", blocking.Err)
	}
	spans := waitForSlowCallbacks(t, rec, before+1)
	var span *otlpSpan
	for i := range spans {
		duration, err := strconv.ParseFloat(spans[i].Attributes["duration"], 64)
		if err != nil {
			t.Fatalf("slow-callback duration = %q: %v", spans[i].Attributes["duration"], err)
		}
		if duration >= 0.12 {
			span = &spans[i]
			break
		}
	}
	if span == nil {
		t.Fatalf("no slow-callback span for the 0.15s blocking callback: %+v", spans)
	}
	if span.Attributes["code.callback"] == "" || span.Attributes["thread.id"] == "" {
		t.Errorf("slow-callback span is missing code.callback/thread.id: %+v", span.Attributes)
	}
	if span.Attributes["asyncio.call_graph"] == "" {
		t.Errorf("slow-callback span is missing the call-graph attribute: %+v", span.Attributes)
	}
	if _, ok := span.Attributes["cpu_time"]; ok {
		t.Errorf("cpu_time must be absent when PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=false: %+v", span.Attributes)
	}

	// Control: a long asyncio.sleep suspends rather than blocks the callback, so
	// it must not produce a slow-callback span even above the threshold.
	async := p.invoke(t, "handler.async_sleep", `{"seconds":0.2}`, map[string]string{
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "0.05",
	})
	if !async.OK || !strings.Contains(async.Out, "async-sleep-done") {
		t.Fatalf("async sleep invoke = %+v, want success", async)
	}
	waitForSlowCallbacksCountStable(t, rec, before+1)

	// Warm per-invocation override: a higher threshold suppresses the same
	// blocking callback.
	high := p.invoke(t, "handler.blocking", `{"seconds":0.15}`, map[string]string{
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "0.5",
	})
	if !high.OK {
		t.Fatalf("high-threshold invoke failed: %s", high.Err)
	}
	waitForSlowCallbacksCountStable(t, rec, before+1)

	// Removing the app override restores the default 0.1s threshold, so a
	// 0.15s blocking callback is reported again.
	restored := p.invoke(t, "handler.blocking", `{"seconds":0.15}`, nil)
	if !restored.OK {
		t.Fatalf("restored-default invoke failed: %s", restored.Err)
	}
	waitForSlowCallbacks(t, rec, before+2)

	closeAndWait(t, p, 15*time.Second)
}

// TestPythonZuvloopSlowCallbackCPUTime proves CPU-time reporting is opt-in and
// real: with CPU time enabled, a busy callback reports a cpu_time close to its
// wall duration, while a blocking sleep over the same wall duration reports
// almost none.
func TestPythonZuvloopSlowCallbackCPUTime(t *testing.T) {
	requirePython(t)
	otelDir := requireOtelPython(t)
	zuvDir := requireZuvloopPython(t, otelDir)
	rec := newHTTPOTLPReceiver(t)

	dir := t.TempDir()
	writeHandler(t, dir, "handler", slowCallbackHandlerSource)
	p := startEmbeddedBootstrap(t, dir, bootstrapVariant(t, true), []string{
		zuvloopPythonEnv(zuvDir, otelDir, dir),
		"OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf",
		"OTEL_BSP_SCHEDULE_DELAY=25",
		"OTEL_SERVICE_NAME=zuvloop-cpu",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION=0.1",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=false",
	})

	first := p.invoke(t, "handler.marker", `{}`, map[string]string{
		"OTEL_EXPORTER_OTLP_ENDPOINT":           rec.endpoint,
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "0.05",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME": "true",
	})
	if !first.OK {
		t.Fatalf("first invoke failed: %s", first.Err)
	}
	time.Sleep(11 * time.Second)

	cpuEnv := map[string]string{
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "0.05",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME": "true",
	}
	busy := p.invoke(t, "handler.busy", `{"seconds":0.2}`, cpuEnv)
	if !busy.OK {
		t.Fatalf("busy invoke failed: %s", busy.Err)
	}
	blocking := p.invoke(t, "handler.blocking", `{"seconds":0.15}`, cpuEnv)
	if !blocking.OK {
		t.Fatalf("blocking invoke failed: %s", blocking.Err)
	}

	spans := waitForCPUSlowCallbacks(t, rec, 2)
	var busySpan, blockingSpan *otlpSpan
	for i := range spans {
		duration, err := strconv.ParseFloat(spans[i].Attributes["duration"], 64)
		if err != nil {
			t.Fatalf("slow-callback duration = %q: %v", spans[i].Attributes["duration"], err)
		}
		switch {
		case duration >= 0.18:
			busySpan = &spans[i]
		case duration >= 0.12:
			blockingSpan = &spans[i]
		}
	}
	if busySpan == nil || blockingSpan == nil {
		t.Fatalf("expected a busy (~0.2s) and a blocking (~0.15s) CPU-time span, got %+v", spans)
	}
	busyCPU, err := strconv.ParseFloat(busySpan.Attributes["cpu_time"], 64)
	if err != nil {
		t.Fatalf("busy cpu_time = %q: %v", busySpan.Attributes["cpu_time"], err)
	}
	blockingCPU, err := strconv.ParseFloat(blockingSpan.Attributes["cpu_time"], 64)
	if err != nil {
		t.Fatalf("blocking cpu_time = %q: %v", blockingSpan.Attributes["cpu_time"], err)
	}
	if busyCPU < 0.1 {
		t.Errorf("busy cpu_time = %v, want a real CPU time near the wall duration", busyCPU)
	}
	if blockingCPU*10 >= busyCPU {
		t.Errorf("blocking cpu_time = %v, busy cpu_time = %v; a sleep must report far less CPU than a busy loop", blockingCPU, busyCPU)
	}

	closeAndWait(t, p, 15*time.Second)
}

// TestPythonZuvloopSlowCallbackSettingsScopeAndInvalidValues proves the
// zuvloop-only scope and the per-invocation failure boundary: settings apply on
// the real zuvloop loop, a standard asyncio loop ignores them, and an invalid
// value on the zuvloop loop fails only that invocation (the handler does not
// run) without contaminating the next.
func TestPythonZuvloopSlowCallbackSettingsScopeAndInvalidValues(t *testing.T) {
	requirePython(t)
	otelDir := requireOtelPython(t)
	zuvDir := requireZuvloopPython(t, otelDir)

	t.Run("defaults and warm override/restoration", func(t *testing.T) {
		dir := t.TempDir()
		writeHandler(t, dir, "handler", slowCallbackHandlerSource)
		p := startEmbeddedBootstrap(t, dir, bootstrapVariant(t, true), []string{
			zuvloopPythonEnv(zuvDir, otelDir, dir),
		})
		// No app env: the module's documented defaults apply (0.1s, CPU off).
		base := p.invoke(t, "handler.marker", `{}`, nil)
		if !base.OK || !strings.Contains(base.Out, "duration=0.1") || !strings.Contains(base.Out, "cpu=False") {
			t.Fatalf("default invoke = %+v, want duration=0.1 cpu=False", base)
		}
		// Warm override.
		override := p.invoke(t, "handler.marker", `{}`, map[string]string{
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "0.25",
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME": "true",
		})
		if !override.OK || !strings.Contains(override.Out, "duration=0.25") || !strings.Contains(override.Out, "cpu=True") {
			t.Fatalf("override invoke = %+v, want duration=0.25 cpu=True", override)
		}
		// Removal restores the defaults on the same warm process.
		restored := p.invoke(t, "handler.marker", `{}`, nil)
		if !restored.OK || !strings.Contains(restored.Out, "duration=0.1") || !strings.Contains(restored.Out, "cpu=False") {
			t.Fatalf("restored invoke = %+v, want duration=0.1 cpu=False", restored)
		}
		closeAndWait(t, p, 10*time.Second)
	})

	t.Run("standard asyncio loop ignores zuvloop settings", func(t *testing.T) {
		dir := t.TempDir()
		writeHandler(t, dir, "handler", slowCallbackHandlerSource)
		p := startEmbeddedBootstrap(t, dir, bootstrapVariant(t, false), []string{
			otelPythonEnv(otelDir, dir),
		})
		ignored := p.invoke(t, "handler.marker", `{}`, map[string]string{
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "bogus",
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME": "bogus",
		})
		if !ignored.OK {
			t.Fatalf("standard asyncio invocation must ignore zuvloop-only settings; got %+v", ignored)
		}
		if !strings.Contains(ignored.Out, "loop-module=asyncio") {
			t.Fatalf("expected the standard asyncio loop, out = %q", ignored.Out)
		}
		closeAndWait(t, p, 10*time.Second)
	})

	t.Run("invalid values fail only that invocation", func(t *testing.T) {
		dir := t.TempDir()
		writeHandler(t, dir, "handler", slowCallbackHandlerSource)
		p := startEmbeddedBootstrap(t, dir, bootstrapVariant(t, true), []string{
			zuvloopPythonEnv(zuvDir, otelDir, dir),
		})
		for _, value := range []string{"bogus", "0", "-0.1", "NaN", "Inf", "-Inf"} {
			r := p.invoke(t, "handler.marker", `{}`, map[string]string{
				"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": value,
			})
			if r.OK {
				t.Fatalf("duration %q must fail the invocation", value)
			}
			if !strings.Contains(r.Err, "PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION") ||
				!strings.Contains(r.Err, "finite positive") {
				t.Errorf("duration %q error = %q, want an actionable variable-naming error", value, r.Err)
			}
			if strings.Contains(r.Out, "loop-module=") {
				t.Errorf("duration %q must fail before the handler runs, out = %q", value, r.Out)
			}
		}
		for _, value := range []string{"bogus", "2", "yes"} {
			r := p.invoke(t, "handler.marker", `{}`, map[string]string{
				"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME": value,
			})
			if r.OK {
				t.Fatalf("CPU flag %q must fail the invocation", value)
			}
			if !strings.Contains(r.Err, "PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME") ||
				!strings.Contains(r.Err, "boolean") {
				t.Errorf("CPU flag %q error = %q, want an actionable variable-naming error", value, r.Err)
			}
		}
		// A later valid invocation must run normally: the bad value did not
		// contaminate the warm process.
		valid := p.invoke(t, "handler.marker", `{}`, map[string]string{
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": "0.05",
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME": "true",
		})
		if !valid.OK || !strings.Contains(valid.Out, "duration=0.05") || !strings.Contains(valid.Out, "cpu=True") {
			t.Fatalf("valid invocation after failures = %+v, want duration=0.05 cpu=True", valid)
		}
		closeAndWait(t, p, 10*time.Second)
	})
}

// TestPythonZuvloopSlowCallbackCoverageForAvailablePythonVersions exercises the
// pinned wheel and the per-invocation settings on each managed Python version
// installed on the host (3.14 and 3.15 when present). This is a real-process
// probe, not the Docker image suite: it verifies the wheel loads and the loop
// properties are readable/writable on both supported interpreters.
func TestPythonZuvloopSlowCallbackCoverageForAvailablePythonVersions(t *testing.T) {
	for _, python := range []string{"python3.14", "python3.15"} {
		t.Run(python, func(t *testing.T) {
			path, err := exec.LookPath(python)
			if err != nil {
				t.Skipf("%s is not installed; this extra coverage probe runs on the versions present", python)
			}
			dir := t.TempDir()
			script := filepath.Join(dir, "probe.py")
			source := `
import asyncio, sys
import zuvloop

async def main():
    loop = asyncio.get_running_loop()
    assert type(loop).__module__.split(".")[0] == "zuvloop", type(loop).__module__
    loop.slow_callback_duration = 0.05
    loop.slow_callback_cpu_time_enabled = True
    print("version=%d.%d duration=%s cpu=%s" % (
        sys.version_info[0], sys.version_info[1],
        loop.slow_callback_duration, loop.slow_callback_cpu_time_enabled))

zuvloop.run(main())
`
			if err := os.WriteFile(script, []byte(source), 0o644); err != nil {
				t.Fatalf("write probe: %v", err)
			}
			// Install the pinned wheel for this interpreter (with its tiny
			// OTel-API/typing dependency set, since the probe imports zuvloop
			// directly rather than sharing the main OTel tree).
			target := filepath.Join(dir, "site")
			if err := os.MkdirAll(target, 0o755); err != nil {
				t.Fatalf("mkdir site: %v", err)
			}
			var installErr error
			if uv, err := exec.LookPath("uv"); err == nil {
				out, err := exec.Command(uv, "pip", "install", "--python", path,
					"--target", target, "zuvloop=="+pinnedZuvloopVersion).CombinedOutput()
				if err != nil {
					installErr = &zuvloopInstallError{failures: []string{
						"uv: " + err.Error() + ": " + tailOutput(out),
					}}
				}
			} else {
				out, err := exec.Command(path, "-m", "pip", "install", "--quiet", "--target", target,
					"zuvloop=="+pinnedZuvloopVersion).CombinedOutput()
				if err != nil {
					installErr = &zuvloopInstallError{failures: []string{
						"pip: " + err.Error() + ": " + tailOutput(out),
					}}
				}
			}
			if installErr != nil {
				t.Fatalf("install zuvloop for %s: %v", python, installErr)
			}
			cmd := exec.Command(path, script)
			cmd.Env = append(os.Environ(), "PYTHONPATH="+target)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("run zuvloop probe on %s: %v: %s", python, err, tailOutput(out))
			}
			if !strings.Contains(string(out), "duration=0.05 cpu=True") {
				t.Errorf("probe output = %q, want duration=0.05 cpu=True", out)
			}
		})
	}
}
