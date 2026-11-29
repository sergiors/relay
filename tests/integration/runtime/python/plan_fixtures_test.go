//go:build integration

package python_test

// Engine-plan fixtures for the black-box Python suite: every runtime artifact
// these tests materialize (the embedded module set, the bootstrap variants,
// the managed-install spec set) is read back through the engine's exported
// Plan, so the suite proves the artifacts an image build actually consumes
// without reaching into package-private embed state. The layout constants
// below are part of the bootstrap's in-image contract and are hardcoded like
// the channel frame caps, never imported from engine internals.
//
// Each fixture below is a write-once, read-only-for-the-rest-of-the-binary
// value: the first test that needs it computes it, every later test only reads
// it, and no test mutates shared state. Any failure while computing a fixture
// is RECORDED inside the Once body and re-raised by every caller with t.Fatal
// after Do returns: calling t.Fatal inside Do would consume the Once while
// leaving the value zero, so every later test would observe an empty fixture
// instead of the failure. TestMain (telemetry_integration_test)
// owns the process-lifetime TEMP directories the suite creates; these fixtures
// own no state beyond their immutable snapshot.

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"

	"relay/internal/runtime/plan"
	"relay/internal/runtime/python"
)

const (
	relayDir           = "/relay"
	bootstrapFile      = "bootstrap.py"
	bootstrapRelayPath = relayDir + "/" + bootstrapFile
)

// sharedDir is a process-lifetime fixture directory with explicit ownership:
// the FIRST test that needs it loads it exactly once, every later test only
// reads the resolved path, and the fixture records whether this test binary
// OWNS the directory (a temp dir it must delete) or merely BORROWS it (an
// ambient host resource, empty when the host already provides it). TestMain is
// the single owner that deletes every owned dir after the run.
type sharedDir struct {
	once    sync.Once
	dir     string
	owned   bool
	err     error
	message string
}

func (s *sharedDir) resolve(t *testing.T, load func() (dir string, owned bool, err error)) string {
	t.Helper()
	s.once.Do(func() {
		s.dir, s.owned, s.err = load()
	})
	if s.err != nil {
		t.Fatalf("environmental blocker: %s: %v", s.message, s.err)
	}
	return s.dir
}

// planSpec is the minimal spec the Python engine plans a fake test layout
// from. The name doubles as the runtime metadata document's runtime field.
var planSpec = plan.Spec{
	Name:      "python3.14",
	Engine:    plan.EnginePython,
	BaseImage: "python:3.14",
}

// planFiles returns the engine's staged file set for one image layout, keyed
// by in-image path. zuvloop selects the ENABLED loop-factory layout (the only
// one that injects the zuvloop bootstrap variant and stages its install). It
// fails the test on a Plan error; a sync.Once body must call stagePlanFiles
// instead so the failure is recorded rather than consuming the Once with a
// zero fixture.
func planFiles(t *testing.T, zuvloop bool) map[string]string {
	t.Helper()
	files, err := stagePlanFiles(zuvloop)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// stagePlanFiles is planFiles without the testing dependency: it owns its own
// throwaway layout directory and returns the Plan failure instead of calling
// t.Fatal, so callers inside a sync.Once body record the error and re-raise
// it after Do returns. zuvloop selects the ENABLED loop-factory layout (the
// only one that injects the zuvloop bootstrap variant and stages its install).
func stagePlanFiles(zuvloop bool) (map[string]string, error) {
	spec := planSpec
	spec.PythonZuvloop = zuvloop
	var handlers []string
	if zuvloop {
		// The engine selects the enabled variant only for an image that
		// actually serves handlers.
		handlers = []string{"handler"}
	}
	dir, err := os.MkdirTemp("", "relay-python-plan-")
	if err != nil {
		return nil, fmt.Errorf("create the fake layout dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	p, err := python.Engine{}.Plan(spec, dir, handlers)
	if err != nil {
		return nil, fmt.Errorf("plan the fake layout: %w", err)
	}
	files := make(map[string]string, len(p.Files))
	for _, f := range p.Files {
		files[f.Path] = string(f.Content)
	}
	return files, nil
}

var (
	moduleSourcesOnce sync.Once
	moduleSourcesVal  map[string]string
	moduleSourcesErr  string
)

// embeddedRuntimeModules returns every runtime module exactly as the engine
// stages it into the /relay image directory, minus the bootstrap itself (the
// harness writes it separately, in the variant the scenario needs). The
// service health probe never reaches the plan at all.
func embeddedRuntimeModules(t *testing.T) map[string]string {
	t.Helper()
	moduleSourcesOnce.Do(func() {
		prefix := relayDir + "/"
		files, err := stagePlanFiles(false)
		if err != nil {
			moduleSourcesErr = err.Error()
			return
		}
		sources := make(map[string]string)
		for path, content := range files {
			name := strings.TrimPrefix(path, prefix)
			if !strings.HasPrefix(path, prefix) || !strings.HasSuffix(name, ".py") ||
				name == bootstrapFile {
				continue
			}
			sources[name] = content
		}
		if len(sources) == 0 {
			moduleSourcesErr = "the planned file set carries no runtime module"
			return
		}
		moduleSourcesVal = sources
	})
	if moduleSourcesErr != "" {
		t.Fatal(moduleSourcesErr)
	}
	return moduleSourcesVal
}

// bootstrapVariant returns the engine's bootstrap content for the resolved
// loop mode: the embedded standard bootstrap byte-for-byte when disabled, and
// the injected zuvloop variant when enabled (what an enabled image bakes).
func bootstrapVariant(t *testing.T, zuvloop bool) []byte {
	t.Helper()
	if !zuvloop {
		return python.Bootstrap
	}
	content, ok := planFiles(t, true)[bootstrapRelayPath]
	if !ok {
		t.Fatalf("the zuvloop plan stages no %s", bootstrapRelayPath)
	}
	return []byte(content)
}

var (
	otelSpecsOnce sync.Once
	otelSpecsVal  []string
	otelSpecsErr  string
)

// otelPythonSpecs returns the managed OTel install set exactly as the engine
// declares it in the invocation image's install command — the four floor
// specs resolved together so the packages stay version-coupled. It is parsed
// from the plan rather than restated here, so the harness can never drift
// from what the image actually installs. Write-once and read-only afterwards;
// a compute failure is recorded in otelSpecsErr and re-raised after Do, never
// fatal inside it.
func otelPythonSpecs(t *testing.T) []string {
	t.Helper()
	otelSpecsOnce.Do(func() {
		dir, err := os.MkdirTemp("", "relay-python-otel-")
		if err != nil {
			otelSpecsErr = "create the fake layout dir: " + err.Error()
			return
		}
		defer func() { _ = os.RemoveAll(dir) }()
		p, err := python.Engine{}.Plan(planSpec, dir, []string{"handler"})
		if err != nil {
			otelSpecsErr = fmt.Sprintf("plan the invocation layout: %v", err)
			return
		}
		if len(p.Install) == 0 {
			otelSpecsErr = "the invocation plan carries no managed install command"
			return
		}
		matches := regexp.MustCompile(`'([^']+)'`).FindAllStringSubmatch(p.Install[0], -1)
		if len(matches) == 0 {
			otelSpecsErr = fmt.Sprintf("the managed install command %q carries no quoted spec", p.Install[0])
			return
		}
		specs := make([]string, 0, len(matches))
		for _, match := range matches {
			specs = append(specs, match[1])
		}
		otelSpecsVal = specs
	})
	if otelSpecsErr != "" {
		t.Fatal(otelSpecsErr)
	}
	return otelSpecsVal
}
