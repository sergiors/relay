//go:build integration

package node_test

// Engine-plan fixtures for the black-box Node suite: every runtime artifact
// these tests materialize (the embedded module set, the private OTel project
// manifest and lock, the pinned API version) is read back through the engine's
// exported Plan, so the suite proves the artifacts an image build actually
// consumes without reaching into package-private embed state. The layout
// constants below are part of the bootstrap's in-image contract and are
// hardcoded like the channel frame caps, never imported from engine internals.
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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"

	"relay/internal/runtime/node"
	"relay/internal/runtime/plan"
)

const (
	relayDir        = "/relay"
	otelProjectDir  = "/relay/otel"
	resolveHookFile = "resolve-hook.mjs"
	sourceMountFlag = "--source-mount"
	pkgFileName     = "package.json"
	pnpmLockName    = "pnpm-lock.yaml"
)

// planSpec is the minimal spec the Node engine plans a fake test layout from.
var planSpec = plan.Spec{
	Name:      "nodejs24.x",
	Engine:    plan.EngineNode,
	BaseImage: "node:24-alpine",
}

// stagePlanFiles returns the engine's staged file set for one image layout,
// keyed by in-image path, without the testing dependency so a sync.Once body
// can record its failure instead of calling t.Fatal inside Do (which would
// consume the Once while leaving the cached fixture zero). withHandlers
// selects the invocation layout (the only one that stages the private
// /relay/otel project), mounted the HOT_RELOAD layout (the only one that
// stages the shared resolve hook). The throwaway layout directory lives only
// for this call; the returned set is a plain snapshot.
func stagePlanFiles(mounted, withHandlers bool) (map[string]string, error) {
	spec := planSpec
	spec.SourceMounted = mounted
	fnDir, err := os.MkdirTemp("", "relay-node-plan-")
	if err != nil {
		return nil, fmt.Errorf("create the fake layout dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(fnDir) }()
	var handlers []string
	if withHandlers {
		if err := os.WriteFile(filepath.Join(fnDir, "index.mjs"),
			[]byte("export function work() {}\n"), 0o644); err != nil {
			return nil, fmt.Errorf("write plan fixture handler: %w", err)
		}
		handlers = []string{"index"}
	}
	p, err := node.Engine{}.Plan(spec, fnDir, handlers)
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

// embeddedModuleSources returns the shared runtime module set exactly as the
// engine stages it into the /relay image directory: the bootstrap plus every
// sibling module it imports. The resolve hook is excluded (planned separately
// into source-mounted images only) and the service health probe never reaches
// the plan at all.
func embeddedModuleSources(t *testing.T) map[string]string {
	t.Helper()
	moduleSourcesOnce.Do(func() {
		prefix := relayDir + "/"
		files, err := stagePlanFiles(false, false)
		if err != nil {
			moduleSourcesErr = err.Error()
			return
		}
		sources := make(map[string]string)
		for path, content := range files {
			name := strings.TrimPrefix(path, prefix)
			if !strings.HasPrefix(path, prefix) || !strings.HasSuffix(name, ".mjs") ||
				name == resolveHookFile {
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

// runtimeOtelImports returns every @opentelemetry package specifier the
// planned runtime modules import or require — the exact set the staged
// private OTel manifest must declare so the bootstrap can resolve each one
// from the private project (pnpm exposes only declared dependencies at the
// project root).
func runtimeOtelImports(t *testing.T) []string {
	t.Helper()
	re := regexp.MustCompile(`"(@opentelemetry/[^"]+)"`)
	found := map[string]bool{}
	for _, src := range embeddedModuleSources(t) {
		for _, match := range re.FindAllStringSubmatch(src, -1) {
			found[match[1]] = true
		}
	}
	if len(found) == 0 {
		t.Fatal("no @opentelemetry package specifier found in the planned runtime modules")
	}
	imports := make([]string, 0, len(found))
	for name := range found {
		imports = append(imports, name)
	}
	sort.Strings(imports)
	return imports
}

var (
	otelManifestOnce sync.Once
	otelManifestVal  []byte
	otelLockVal      []byte
	otelAPIPinVal    string
	otelManifestErr  string
)

// otelManifest returns the invocation image's staged private OTel manifest,
// frozen lock, and the pinned @opentelemetry/api version taken from the
// manifest's own dependency entry, so every consumer stays tied to the
// engine's install authority. Write-once and read-only afterwards.
func otelManifest(t *testing.T) (manifest, lockfile []byte, apiVersion string) {
	t.Helper()
	otelManifestOnce.Do(func() {
		files, err := stagePlanFiles(false, true)
		if err != nil {
			otelManifestErr = err.Error()
			return
		}
		manifestBody, ok := files[otelProjectDir+"/"+pkgFileName]
		if !ok {
			otelManifestErr = "the invocation plan stages no " + otelProjectDir + "/" + pkgFileName
			return
		}
		lockBody, ok := files[otelProjectDir+"/"+pnpmLockName]
		if !ok {
			otelManifestErr = "the invocation plan stages no " + otelProjectDir + "/" + pnpmLockName
			return
		}
		var doc struct {
			Dependencies map[string]string `json:"dependencies"`
		}
		if err := json.Unmarshal([]byte(manifestBody), &doc); err != nil {
			otelManifestErr = "staged private manifest is not a JSON object: " + err.Error()
			return
		}
		version, ok := doc.Dependencies["@opentelemetry/api"]
		if !ok || version == "" {
			otelManifestErr = "staged private manifest declares no @opentelemetry/api dependency"
			return
		}
		otelManifestVal = []byte(manifestBody)
		otelLockVal = []byte(lockBody)
		otelAPIPinVal = version
	})
	if otelManifestErr != "" {
		t.Fatal(otelManifestErr)
	}
	return otelManifestVal, otelLockVal, otelAPIPinVal
}

// otelAPIVersion returns the engine's pinned @opentelemetry/api version from
// the staged private manifest.
func otelAPIVersion(t *testing.T) string {
	t.Helper()
	_, _, version := otelManifest(t)
	return version
}

// repoRoot resolves the repository root from this test package's directory
// (tests/integration/runtime/node), for fixtures that vendor sources from the
// working tree (the packaged Node SDK).
func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve the repository root: %v", err)
	}
	return root
}
