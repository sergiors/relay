//go:build !integration && !e2e

package runtime

import (
	"context"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"relay/internal/app"
)

// TestResolveManagerOptionsPythonSlowCallback pins the worker baseline's
// normalization: omitted values get the zuvloop defaults, explicit values are
// preserved, and a non-positive, NaN, or infinite duration falls back to the
// default rather than reaching a request frame.
func TestResolveManagerOptionsPythonSlowCallback(t *testing.T) {
	if got := resolveManagerOptions(nil).pythonSlowCallbackDuration; got != DefaultPythonZuvloopSlowCallbackDuration {
		t.Fatalf("default duration = %v, want %v", got, DefaultPythonZuvloopSlowCallbackDuration)
	}
	if resolveManagerOptions(nil).pythonSlowCallbackCPU {
		t.Fatal("default CPU time = true, want false")
	}

	got := resolveManagerOptions([]ManagerOption{
		WithPythonZuvloopSlowCallback(0.25, true),
	})
	if got.pythonSlowCallbackDuration != 0.25 || !got.pythonSlowCallbackCPU {
		t.Fatalf("explicit baseline = (%v, %v), want (0.25, true)",
			got.pythonSlowCallbackDuration, got.pythonSlowCallbackCPU)
	}

	for _, bad := range []float64{0, -0.1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		got := resolveManagerOptions([]ManagerOption{
			WithPythonZuvloopSlowCallback(bad, true),
		})
		if got.pythonSlowCallbackDuration != DefaultPythonZuvloopSlowCallbackDuration {
			t.Errorf("duration %v resolved to %v, want default %v",
				bad, got.pythonSlowCallbackDuration, DefaultPythonZuvloopSlowCallbackDuration)
		}
	}
}

// TestPreparePythonLoopEnvScopedToEligibleZuvloopHandlerApps proves the loop
// baseline is prepared only for the exact image shape that runs the zuvloop
// invocation bootstrap: Python + PYTHON_ZUVLOOP + at least one event/schedule
// handler. Services, service-only images, disabled zuvloop, and Node never
// carry it.
func TestPreparePythonLoopEnvScopedToEligibleZuvloopHandlerApps(t *testing.T) {
	prepare := func(t *testing.T, fn app.App, zuvloop bool) *Prepared {
		t.Helper()
		builtTags := &builtTagSet{}
		cli := newScriptedDockerClient(t,
			dockerRoute{method: http.MethodGet, path: "/json",
				serve: builtImageInspectServe(builtTags, nil)},
			dockerRoute{method: http.MethodPost, path: "/build", body: `{}`,
				onRequest: func(r *http.Request) {
					registerBuiltTag(builtTags, r)
				}},
		)
		m := newLifecycleManager(t, cli, context.Background())
		m.pythonZuvloop = zuvloop
		m.pythonSlowCallbackDuration = 0.25
		m.pythonSlowCallbackCPU = true
		got, err := m.Prepare(context.Background(), fn)
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		return got
	}

	write := func(t *testing.T, name, source string) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(source), 0o644); err != nil {
			t.Fatalf("write source: %v", err)
		}
		return dir
	}
	pythonHandler := func(t *testing.T) string {
		return write(t, "main.py", "def handle(event, context):\n    pass\n")
	}

	wantBaseline := []string{
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION=0.25",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=true",
	}
	hasLoopEnv := func(env []string) bool {
		for _, entry := range env {
			if strings.Contains(entry, "PYTHON_ZUVLOOP_SLOW_CALLBACK") {
				return true
			}
		}
		return false
	}

	t.Run("eligible python handler app", func(t *testing.T) {
		got := prepare(t, app.App{
			Name: "orders",
			Dir:  pythonHandler(t),
			Template: &app.Template{
				Runtime: "python3.14",
				Events:  []app.EventRule{{Handler: "main.handle"}},
			},
		}, true)
		for _, want := range wantBaseline {
			if !hasEntry(got.execEnv, want) {
				t.Errorf("execEnv = %v, want the baseline entry %q", got.execEnv, want)
			}
		}
		// The baseline is execution-only: the service-visible Env stays
		// untouched, so services can never inherit it.
		if hasLoopEnv(got.Env) {
			t.Errorf("Prepared.Env carries a loop baseline (services could inherit it): %v", got.Env)
		}
	})

	t.Run("service-only python app", func(t *testing.T) {
		got := prepare(t, app.App{
			Name: "orders",
			Dir:  pythonHandler(t),
			Template: &app.Template{
				Runtime: "python3.14",
				Services: []app.Service{{
					Name: "web", Port: 8080, Entrypoint: "main.py",
				}},
			},
		}, true)
		if hasLoopEnv(got.execEnv) {
			t.Fatalf("service-only execEnv = %v, want no loop baseline", got.execEnv)
		}
	})

	t.Run("disabled zuvloop python handler app", func(t *testing.T) {
		got := prepare(t, app.App{
			Name: "orders",
			Dir:  pythonHandler(t),
			Template: &app.Template{
				Runtime: "python3.14",
				Events:  []app.EventRule{{Handler: "main.handle"}},
			},
		}, false)
		if hasLoopEnv(got.execEnv) {
			t.Fatalf("disabled execEnv = %v, want no loop baseline", got.execEnv)
		}
	})

	t.Run("node handler app", func(t *testing.T) {
		got := prepare(t, app.App{
			Name: "web",
			Dir:  write(t, "index.js", "export function handle(event, context) {}\n"),
			Template: &app.Template{
				Runtime: "nodejs24.x",
				Events:  []app.EventRule{{Handler: "index.handle"}},
			},
		}, true)
		if hasLoopEnv(got.execEnv) {
			t.Fatalf("node execEnv = %v, want no loop baseline", got.execEnv)
		}
	})
}

// TestPythonLoopEnvFormatsResolvedBaseline pins the shape of the baseline
// frame entries: the resolved default round-trips exactly (0.1 seconds, CPU
// time off) so the Python side parses the same value the config resolved.
func TestPythonLoopEnvFormatsResolvedBaseline(t *testing.T) {
	resolved := resolveManagerOptions(nil)
	got := pythonLoopEnv(resolved.pythonSlowCallbackDuration,
		resolved.pythonSlowCallbackCPU)
	want := []string{
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION=0.1",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=false",
	}
	if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("pythonLoopEnv(defaults) = %v, want %v", got, want)
	}
}

// TestExecutePythonLoopBaselineStaysInContainerEnv proves the transport split:
// the worker baseline is a create-time execution-container environment, while
// an app's template env travels in the request frame and wins for that
// invocation. The frame never receives a Relay-injected baseline copy.
func TestExecutePythonLoopBaselineStaysInContainerEnv(t *testing.T) {
	m := &Manager{maxConcurrentInvocations: 4}
	m.containers = newContainerCache()

	c := &capturingContainer{}
	var createdEnv []string
	m.startContainerFn = func(_ context.Context, _ string, _ resolvedImage, env []string, _ app.ResourceLimits, _ RunMeta) (reusableContainer, error) {
		createdEnv = append([]string(nil), env...)
		return c, nil
	}
	prepared := &Prepared{
		Name:        "fn",
		Image:       "relay-app-fn:tag",
		Fingerprint: "fp",
		Concurrency: 1,
		execEnv: []string{
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION=0.25",
			"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=true",
		},
	}

	if _, err := m.Execute(context.Background(), prepared, "h", []byte(`{}`), nil, false); err != nil {
		t.Fatalf("execute baseline: %v", err)
	}
	if len(createdEnv) != 2 ||
		createdEnv[0] != "PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION=0.25" ||
		createdEnv[1] != "PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=true" {
		t.Fatalf("create env = %v, want the worker baseline", createdEnv)
	}
	if got := c.lastEnv(); len(got) != 0 {
		t.Fatalf("baseline frame env = %v, want no Relay-injected frame copy", got)
	}

	if _, err := m.Execute(context.Background(), prepared, "h", []byte(`{}`), []string{
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION=0.05",
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME=false",
	}, false); err != nil {
		t.Fatalf("execute override: %v", err)
	}
	got := c.lastEnv()
	if got["PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION"] != "0.05" ||
		got["PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME"] != "false" {
		t.Fatalf("override frame env = %v, want exactly the app values", got)
	}
}
