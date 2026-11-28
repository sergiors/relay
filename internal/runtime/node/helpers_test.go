package node

import (
	"io/fs"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// embeddedModuleSources returns the shared embedded Node runtime module set:
// the bootstrap plus every sibling module it imports, exactly as the engine
// embeds and ships them into the /relay image directory. The resolve hook is
// excluded because it is planned separately into source-mounted images only,
// never carried by the shared module set, and the service health probe is
// excluded because it belongs to Relay, not the image.
func embeddedModuleSources(t *testing.T) map[string]string {
	t.Helper()
	entries, err := fs.ReadDir(runtimeModules, ".")
	if err != nil {
		t.Fatalf("read embedded node modules: %v", err)
	}
	sources := make(map[string]string)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".mjs") ||
			name == resolveHookFile || name == healthcheckFile {
			continue
		}
		content, err := runtimeModules.ReadFile(name)
		if err != nil {
			t.Fatalf("read embedded module %s: %v", name, err)
		}
		sources[name] = string(content)
	}
	if len(sources) == 0 {
		t.Fatal("no embedded node modules found")
	}
	return sources
}

// runtimeOtelImports returns every @opentelemetry package specifier the
// embedded runtime modules import or require — the exact set the private
// managed-OTel manifest must declare so the bootstrap can resolve each one
// from /relay/otel (pnpm exposes only declared dependencies at the project
// root).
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
		t.Fatal("no @opentelemetry package specifier found in the embedded runtime modules")
	}
	imports := make([]string, 0, len(found))
	for name := range found {
		imports = append(imports, name)
	}
	sort.Strings(imports)
	return imports
}
