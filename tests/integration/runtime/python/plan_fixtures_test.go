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
// instead of the failure. A fixture computed INSIDE another fixture's Once
// body (the materialized OTel install path below) must therefore return its
// failure as an error, never terminate the test: terminating the outer load
// would consume the OUTER Once with a zero value, which every later caller
// would read as a legitimate empty-directory success. TestMain
// (telemetry_integration_test) owns the process-lifetime TEMP directories the
// suite creates; these fixtures own no state beyond their immutable snapshot.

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

// fetch runs load exactly once and thereafter hands every caller the same
// recorded result. load MUST return its failure instead of terminating the
// calling test (t.Fatal) or otherwise unwinding past this frame: termination
// inside Do consumes the Once while the recorded fields are still zero, and
// every later caller would observe that zero value as success — an empty
// BORROWED directory. An empty dir with a nil error is the legitimate ambient
// success, reachable only when load itself returned it (having proved the host
// provides the resource).
func (s *sharedDir) fetch(load func() (dir string, owned bool, err error)) (string, bool, error) {
	s.once.Do(func() {
		s.dir, s.owned, s.err = load()
	})
	return s.dir, s.owned, s.err
}

// resolve returns the shared directory or fails the calling test with the
// recorded load error. The fatal happens AFTER Do returns, so the Once keeps
// its recorded failure and every later caller observes the same error.
func (s *sharedDir) resolve(t *testing.T, load func() (dir string, owned bool, err error)) string {
	t.Helper()
	dir, _, err := s.fetch(load)
	if err != nil {
		t.Fatalf("environmental blocker: %s: %v", s.message, err)
	}
	return dir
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
	// otelSpecQuoted matches one single-quoted install spec: the engine
	// single-quotes every spec because the version ranges' < and > are shell
	// redirection operators.
	otelSpecQuoted = regexp.MustCompile(`'([^']+)'`)
	// otelSpecName matches the leading distribution name of a PEP 508 spec,
	// stopping at the first character that cannot be part of the name.
	otelSpecName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*`)
)

// otelSpecPackages are the four version-coupled distributions the invocation
// image installs together, listed without version text: extraction classifies
// every quoted spec by distribution name alone, so a floor change can never
// drift the harness, while a package added, dropped, or renamed fails it
// loudly. The kinds order the missing-spec diagnostics.
var otelSpecPackages = []struct{ name, kind string }{
	{"opentelemetry-api", "API"},
	{"opentelemetry-sdk", "SDK"},
	{"opentelemetry-exporter-otlp-proto-http", "HTTP exporter"},
	{"opentelemetry-exporter-otlp-proto-grpc", "gRPC exporter"},
}

// otelPythonSpecsFrom extracts the managed OTel install set from an invocation
// build plan. The engine stages it in BeforeSourceInstall — the
// source-independent phase the builder runs before the app source COPY — so
// extraction scans that phase for the command carrying the opentelemetry-
// marker instead of trusting any fixed position, and every returned spec is
// quoted verbatim from the command the image actually runs. The set must
// cover all four managed distributions: a plan with no such command, an
// unquotable command, an unrecognized distribution, or an incomplete set is
// an explicit error, never a partial set.
func otelPythonSpecsFrom(p plan.BuildPlan) ([]string, error) {
	const marker = "opentelemetry-"
	var specs []string
	matched := false
	for _, cmd := range p.BeforeSourceInstall {
		if !strings.Contains(cmd, marker) {
			continue
		}
		matched = true
		quoted := otelSpecQuoted.FindAllStringSubmatch(cmd, -1)
		if len(quoted) == 0 {
			return nil, fmt.Errorf(
				"the managed OTel install command %q carries no single-quoted spec", cmd)
		}
		for _, match := range quoted {
			specs = append(specs, match[1])
		}
	}
	if !matched {
		return nil, fmt.Errorf(
			"the invocation plan carries no managed OTel install command (BeforeSourceInstall = %v, Install = %v)",
			p.BeforeSourceInstall, p.Install)
	}
	installed := make(map[string]bool, len(otelSpecPackages))
	for _, spec := range specs {
		pkg := otelSpecName.FindString(spec)
		known := false
		for _, managed := range otelSpecPackages {
			if pkg == managed.name {
				known = true
				break
			}
		}
		if !known {
			return nil, fmt.Errorf(
				"the managed OTel install spec %q is not one of the four managed distributions", spec)
		}
		installed[pkg] = true
	}
	var missing []string
	for _, managed := range otelSpecPackages {
		if !installed[managed.name] {
			missing = append(missing, managed.kind)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("the managed OTel install set is missing specs for: %s",
			strings.Join(missing, ", "))
	}
	return specs, nil
}

// otelSpecsFixture is the write-once managed-install set: the first caller
// computes it, every later caller receives the same value OR the same error.
// A compute failure is recorded before the Once completes, so no later caller
// can read the zero value as success.
type otelSpecsFixture struct {
	once sync.Once
	val  []string
	err  error
}

func (f *otelSpecsFixture) resolve(compute func() ([]string, error)) ([]string, error) {
	f.once.Do(func() {
		f.val, f.err = compute()
	})
	return f.val, f.err
}

var otelSpecs otelSpecsFixture

// computeOtelPythonSpecs plans a fake invocation layout (handlers non-empty:
// the image that serves event/schedule invocations) and extracts the managed
// OTel install set from the resulting BuildPlan. Every failure is returned,
// never raised, so it stays safe inside another fixture's Once load body.
func computeOtelPythonSpecs() ([]string, error) {
	dir, err := os.MkdirTemp("", "relay-python-otel-")
	if err != nil {
		return nil, fmt.Errorf("create the fake layout dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	p, err := python.Engine{}.Plan(planSpec, dir, []string{"handler"})
	if err != nil {
		return nil, fmt.Errorf("plan the invocation layout: %w", err)
	}
	return otelPythonSpecsFrom(p)
}

// otelPythonSpecsResult is the never-terminating accessor: the materialized
// OTel install runs INSIDE the shared directory Once's load body, where a
// t.Fatal would consume that Once with a zero directory and turn every later
// caller's view into an empty ambient success. Failures return here as errors,
// recorded once for every caller.
func otelPythonSpecsResult() ([]string, error) {
	return otelSpecs.resolve(computeOtelPythonSpecs)
}

// otelPythonSpecs returns the managed OTel install set exactly as the engine
// declares it in the invocation image's install command — the four floor
// specs resolved together so the packages stay version-coupled. It is
// extracted from the plan rather than restated here, so the harness can never
// drift from what the image actually installs. A compute failure fails the
// calling test only AFTER Do returns, so every later caller observes the same
// recorded error instead of a zero fixture.
func otelPythonSpecs(t *testing.T) []string {
	t.Helper()
	specs, err := otelPythonSpecsResult()
	if err != nil {
		t.Fatal(err)
	}
	return specs
}
