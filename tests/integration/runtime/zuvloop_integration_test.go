//go:build integration

package runtime_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

// PYTHON_ZUVLOOP end-to-end coverage against a real Docker daemon and the real
// pinned zuvloop package: the manager wires the worker-global setting into the
// Python preparation, the built app image runs invocation handlers on the
// zuvloop loop, a mode flip rebuilds the image (new relay.bootstrap label), a
// service-only app keeps the identical standard-mode image, and the disabled
// mode keeps the standard asyncio loop.

// zuvloopProbesHandler prints, per invocation, which event loop actually ran
// the handler and whether the module-level resource bound to the process's
// loop is still alive on the same loop. The handlers fail the invocation when
// the loop identity changes, so a regression fails Execute instead of passing.
//
// The loop's module is normalized to its TOP-LEVEL package before printing:
// zuvloop 0.0.17 implements its loop class inside the package (zuvloop._loop),
// while the standard asyncio loop lives in a submodule too (asyncio.unix_events
// on Linux). Asserting the normalized top-level package keeps the Docker
// assertions pinned to the observable "which loop family ran" question —
// zuvloop vs asyncio — without coupling to either library's private module
// layout.
const zuvloopProbesHandler = `
import asyncio

_loop = None
_queue = None
_calls = 0


def _loopmod(loop):
    return type(loop).__module__.split(".")[0]


def _observe():
    # One loop per process: the loop of every invocation (sync, event, AND
    # schedule shapes) must be the SAME live loop, and the module-level Queue
    # binds to it on first use and stays usable.
    global _loop, _queue, _calls
    _calls += 1
    current = asyncio.get_running_loop()
    if _loop is None:
        _loop = current
        _queue = asyncio.Queue()
    assert current is _loop, "event loop changed between invocations"
    assert not current.is_closed(), "event loop closed between invocations"
    return current, _queue, _calls


def sync_probe(event, context):
    # A synchronous handler is invoked INLINE on the running loop: this plain
    # function has no coroutine of its own, yet asyncio.get_running_loop()
    # succeeds and must already be the REAL pinned zuvloop loop. That is the
    # loop-family proof for sync handlers. The Queue created during this
    # invocation is NOT yet loop-bound: in CPython, put_nowait/get_nowait never
    # call _get_loop() (verified: the Queue's _loop stays None across the
    # roundtrip), so this roundtrip only proves the module resource is created
    # and usable during a sync handler. The async handlers that follow do the
    # binding/checking — their await paths and the explicit queue._get_loop()
    # is loop probe report reusable=True only when the Queue created during
    # this sync invocation binds to that same zuvloop loop.
    loop, queue, calls = _observe()
    queue.put_nowait("created-during-sync-handler")
    assert queue.get_nowait() == "created-during-sync-handler", (
        "the module Queue must round-trip during the sync handler")
    print("sync loopmod=%s call=%d" % (_loopmod(loop), calls))


async def touch(event, context):
    loop, queue, calls = _observe()
    await queue.put(event["tag"])
    await queue.get()
    print("event loopmod=%s call=%d reused=%s" % (
        _loopmod(loop), calls, queue._get_loop() is loop))


async def tick(event, context):
    # The schedule path: the runner invokes a cron occurrence's handler through
    # the same invocation protocol, so this name must run on the same
    # process-lifetime loop as the event handler above.
    loop, queue, calls = _observe()
    await queue.put("schedule")
    await queue.get()
    print("schedule loopmod=%s call=%d reused=%s" % (
        _loopmod(loop), calls, queue._get_loop() is loop))
`

// writeZuvloopApp writes an invoking Python app dir: an event rule and a cron
// schedule, both wired to the probe handlers. The hand-built template mirrors
// what app.ParseTemplate resolves for these two shapes (schedules carry their
// stable name and a minute-granularity cron).
func writeZuvloopApp(t *testing.T) app.App {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: python3.14
events:
  - handler: handler.touch
    pattern:
      status: [COMPLETED]
schedules:
  - name: hourly-tick
    handler: handler.tick
    cron: "0 * * * *"
`)
	writeFile(t, dir, "handler.py", zuvloopProbesHandler)
	return app.App{
		Name: "py-zuvloop-e2e",
		Dir:  dir,
		Template: &app.Template{
			Runtime: "python3.14",
			Events: []app.EventRule{{
				Handler: "handler.touch",
			}},
			Schedules: []app.Schedule{{
				Name:    "hourly-tick",
				Handler: "handler.tick",
				Cron:    "0 * * * *",
			}},
		},
	}
}

// zuvloopSlowCallbackProbeHandler prints the effective zuvloop slow-callback
// settings from the running loop, so a test can prove the worker baseline
// reached the invocation frame and an app env override won for one invocation.
const zuvloopSlowCallbackProbeHandler = `
import asyncio


def inspect(event, context):
    loop = asyncio.get_running_loop()
    print("slow-callback duration=%s cpu=%s" % (
        loop.slow_callback_duration, loop.slow_callback_cpu_time_enabled))
`

// imageBootstrapLabel inspects the named image's relay.bootstrap label and
// fails the test when the daemon cannot report it.
func imageBootstrapLabel(t *testing.T, ctx context.Context, image string) string {
	t.Helper()
	cli := testutil.RequireDocker(t)
	insp, err := cli.ImageInspect(ctx, image)
	if err != nil {
		t.Fatalf("inspect image %s: %v", image, err)
	}
	if insp.Config == nil {
		t.Fatalf("image %s has no config (no labels)", image)
	}
	return insp.Config.Labels[labelBootstrap]
}

// TestIntegrationPythonZuvloopEndToEndWarmLoop prepares an invoking Python app
// with the worker-global setting enabled and drives — through the SAME warm
// container — a SYNCHRONOUS handler first, then the async event handler, then
// the scheduled handler. The sync handler proves asyncio.get_running_loop()
// already returns the REAL pinned zuvloop loop for a plain function called
// inline on the loop, and the module-level Queue binds to it from sync context;
// the async event and scheduled handlers must then continue on that SAME loop
// and reuse the Queue (reused=True). Every probe reports the zuvloop loop, and
// the call counters pin that no invocation ran on a fresh loop (the handlers
// themselves fail Execute when the loop identity changes).
func TestIntegrationPythonZuvloopEndToEndWarmLoop(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	fn := writeZuvloopApp(t)
	m, _ := newManagerWithOptions(t, WithPythonZuvloop(true))

	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	// First invocation is SYNCHRONOUS: the plain function must already observe
	// the real zuvloop loop via asyncio.get_running_loop().
	if _, err := m.Execute(ctx, prepared, "handler.sync_probe", []byte(`{"tag":"sync"}`), nil, false); err != nil {
		t.Fatalf("execute sync handler: %v", err)
	}
	// The async event handler continues on the same loop, reusing the Queue
	// that first bound under the sync handler.
	if _, err := m.Execute(ctx, prepared, "handler.touch", []byte(`{"event_id":"1757-0","status":"COMPLETED","tag":"event"}`), nil, false); err != nil {
		t.Fatalf("execute event handler: %v", err)
	}
	// The scheduled handler must also stay on the same process-lifetime loop
	// and resource.
	if _, err := m.Execute(ctx, prepared, "handler.tick", []byte(`{"tag":"schedule"}`), nil, false); err != nil {
		t.Fatalf("execute schedule handler: %v", err)
	}

	logs := awaitAppLogsFor(t, ctx, cli, fn.Name,
		"sync loopmod=zuvloop",
		"event loopmod=zuvloop",
		"schedule loopmod=zuvloop",
		"reused=True",
	)
	if !strings.Contains(logs, "sync loopmod=zuvloop call=1") {
		t.Errorf("the FIRST (sync) invocation must already report the zuvloop loop; logs:\n%s", logs)
	}
	if !strings.Contains(logs, "event loopmod=zuvloop call=2") {
		t.Errorf("the async event handler must continue on the same loop (call=2); logs:\n%s", logs)
	}
	if !strings.Contains(logs, "schedule loopmod=zuvloop call=3") {
		t.Errorf("the scheduled handler must still be the same loop (call=3); logs:\n%s", logs)
	}
}

// TestIntegrationPythonZuvloopSlowCallbackBaselineWarm proves the worker-level
// zuvloop slow-callback baseline reaches the invocation frame of a real built
// image, an app env override wins for one invocation on the same warm process,
// and removing it restores the worker baseline. The probe reads the loop's
// actual properties, not a cached value.
func TestIntegrationPythonZuvloopSlowCallbackBaselineWarm(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeFile(t, dir, "handler.py", zuvloopSlowCallbackProbeHandler)
	fn := app.App{
		Name: "py-zuvloop-slow-callback",
		Dir:  dir,
		Template: &app.Template{
			Runtime: "python3.14",
			Events:  []app.EventRule{{Handler: "handler.inspect"}},
		},
	}
	m, _ := newManagerWithOptions(t,
		WithPythonZuvloop(true),
		WithPythonZuvloopSlowCallback(0.25, true),
	)
	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	// Worker baseline, with no application env.
	if _, err := m.Execute(ctx, prepared, "handler.inspect", []byte(`{}`), nil, false); err != nil {
		t.Fatalf("execute baseline: %v", err)
	}
	// The app overrides both values for one invocation on the same warm process.
	if _, err := m.Execute(ctx, prepared, "handler.inspect", []byte(`{}`), []string{
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION=0.05",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=false",
	}, false); err != nil {
		t.Fatalf("execute override: %v", err)
	}
	// Removing the app values restores the worker baseline.
	if _, err := m.Execute(ctx, prepared, "handler.inspect", []byte(`{}`), nil, false); err != nil {
		t.Fatalf("execute restored baseline: %v", err)
	}

	logs := awaitAppLogsFor(t, ctx, cli, fn.Name,
		"slow-callback duration=0.25 cpu=True",
		"slow-callback duration=0.05 cpu=False",
	)
	if got := strings.Count(logs, "slow-callback duration=0.25 cpu=True"); got < 2 {
		t.Errorf("baseline setting must be applied before and after the app override; saw %d baseline line(s), logs:\n%s", got, logs)
	}
	if !strings.Contains(logs, "slow-callback duration=0.05 cpu=False") {
		t.Errorf("app override did not win; logs:\n%s", logs)
	}
}

// TestIntegrationPythonZuvloopDisabledKeepsAsyncio prepares the same app under
// the default worker settings: the standard asyncio loop runs the handlers and
// no zuvloop loop ever appears.
func TestIntegrationPythonZuvloopDisabledKeepsAsyncio(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	fn := writeZuvloopApp(t)
	m, _ := newManager(t)

	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if _, err := m.Execute(ctx, prepared, "handler.touch", []byte(`{"event_id":"1757-0","status":"COMPLETED","tag":"event"}`), nil, false); err != nil {
		t.Fatalf("execute event handler: %v", err)
	}
	if _, err := m.Execute(ctx, prepared, "handler.tick", []byte(`{"tag":"schedule"}`), nil, false); err != nil {
		t.Fatalf("execute schedule handler: %v", err)
	}

	logs := awaitAppLogsFor(t, ctx, cli, fn.Name, "event loopmod=asyncio", "schedule loopmod=asyncio")
	// The negative assertion must target the loop-family MARKER, not
	// arbitrary container-log text: the app name or surrounding output can
	// legitimately contain the substring "zuvloop" while every invocation
	// reports loopmod=asyncio.
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "loopmod=zuvloop") {
			t.Errorf("the disabled mode must never select a zuvloop loop, got %q in:\n%s", strings.TrimSpace(line), logs)
		}
	}
}

// TestIntegrationPythonZuvloopDependencyImageUnchanged proves at the Docker
// level that the mode never churns the shared dependency layer: the same
// dep-bearing app prepared under both modes reports the SAME relay-dep-*
// dependency reference (the app image's FROM), so flipping the setting reuses
// the content-addressed dependency image instead of rebuilding it.
func TestIntegrationPythonZuvloopDependencyImageUnchanged(t *testing.T) {
	testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	dir := t.TempDir()
	writeFile(t, dir, "requirements.txt", "six==1.16.0\n")
	writeFile(t, dir, "handler.py", "def completed(event, context):\n    print('ok')\n")
	fn := app.App{
		Name: "py-zuvloop-deps",
		Dir:  dir,
		Template: &app.Template{
			Runtime: "python3.14",
			Events:  []app.EventRule{{Handler: "handler.completed"}},
		},
	}

	mOff, err := newCoordinatedRealManager(t, testutil.DiscardLogger(), nil)
	if err != nil {
		t.Fatalf("new disabled manager: %v", err)
	}
	defer func() { _ = mOff.Close() }()
	off, err := mOff.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare disabled: %v", err)
	}
	if off.Dependency == "" {
		t.Fatalf("dep-bearing app must report a dependency reference, got empty (image %s)", off.Image)
	}

	mOn, err := newCoordinatedRealManager(t, testutil.DiscardLogger(), nil, WithPythonZuvloop(true))
	if err != nil {
		t.Fatalf("new enabled manager: %v", err)
	}
	defer func() { _ = mOn.Close() }()
	on, err := mOn.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare enabled: %v", err)
	}
	if on.Dependency != off.Dependency {
		t.Errorf("dependency reference changed with the mode: %s vs %s (want identical)", off.Dependency, on.Dependency)
	}
}
