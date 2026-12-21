//go:build !integration && !e2e

package node

import (
	"regexp"
	"strings"
	"testing"
)

// joinedModuleSources joins the embedded module set's contents, so a constant
// that the split bootstrap moved into one of its sibling modules still holds a
// single assertion point for bootstrap/engine agreement.
func joinedModuleSources(t *testing.T) string {
	t.Helper()
	sources := embeddedModuleSources(t)
	joined := make([]string, 0, len(sources))
	for _, name := range []string{"bootstrap.mjs", "lifecycle.mjs", "protocol.mjs", "invocation.mjs", "handler-loader.mjs", "telemetry.mjs"} {
		content, ok := sources[name]
		if !ok {
			t.Fatalf("the shared module set is missing %s, got %v", name, moduleNames(sources))
		}
		joined = append(joined, content)
	}
	return strings.Join(joined, "\n")
}

// moduleNames returns the map's keys in embedded (sorted) order for diagnostics.
func moduleNames(sources map[string]string) []string {
	names := make([]string, 0, len(sources))
	for name := range sources {
		names = append(names, name)
	}
	for i := 1; i < len(names); i++ {
		for j := i; j > 0 && names[j] < names[j-1]; j-- {
			names[j], names[j-1] = names[j-1], names[j]
		}
	}
	return names
}

// TestBootstrapIsEmbeddedAndResolvesModulesByStat asserts the two things static
// source inspection is actually needed for. The integration process tests
// cover the rest of the invocation protocol (sentinel framing, module caching,
// env rotation, error handling), so they are no longer duplicated as brittle
// substring checks. The stat-sync assertion is kept because it pins the specific
// module-resolution contract: modules are resolved via the filesystem (statSync),
// never by attempting an import of a path that may not exist. The assertion
// covers the SPLIT module set (the bootstrap and the handlers module resolution
// it imports), not just the entrypoint file.
func TestBootstrapIsEmbeddedAndResolvesModulesByStat(t *testing.T) {
	if len(Bootstrap) == 0 {
		t.Fatal("embedded node bootstrap is empty")
	}
	joined := joinedModuleSources(t)
	if !strings.Contains(joined, "statSync") {
		t.Error("node bootstrap must resolve modules via filesystem stat (statSync), not import attempts")
	}
}

func TestCapturedResultsAreEncodedOnceAndWrittenAsBytes(t *testing.T) {
	joined := joinedModuleSources(t)
	for _, required := range []string{
		`return Buffer.from(parts.join(""), "utf8")`,
		`const MAX_RESPONSE_SEGMENT_CHARS = 4096`,
		`parts.push(pending)`,
		`if (bytes > MAX_RESPONSE_BYTES) throw OVERSIZED_CAPTURE`,
		`Object.is(item, -0) ? "-0"`,
		`"captured result exceeds response limit"`,
		`"unsupported captured result"`,
		`!descriptor.enumerable`,
	} {
		if !strings.Contains(joined, required) {
			t.Errorf("captured response encoding must contain %q", required)
		}
	}
	if strings.Contains(joined, `parts.push(part)`) {
		t.Error("captured response must not retain one output part per character")
	}
	if strings.Contains(joined, "JSON.stringify(response)") {
		t.Error("captured response must not be serialized a second time")
	}
}

func TestCapturedResultFailuresHaveSafeDiscriminator(t *testing.T) {
	invocation := embeddedModuleSources(t)["invocation.mjs"]
	for _, required := range []string{
		`"captured result exceeds response limit"`,
		`"unsupported captured result"`,
		`"result_capture"`,
		`errorKind`,
	} {
		if !strings.Contains(invocation, required) {
			t.Errorf("capture failures must include safe discriminator contract %q", required)
		}
	}
	if strings.Contains(invocation, `makeResult(id, false, e.message`) {
		t.Error("capture failures must not expose serialization errors or result content")
	}
}

func TestNodeInvokeRequiresExplicitCaptureResultBoolean(t *testing.T) {
	protocol := embeddedModuleSources(t)["protocol.mjs"]
	start := strings.Index(protocol, "function parseInvoke(value)")
	if start < 0 {
		t.Fatal("parseInvoke implementation not found")
	}
	end := strings.Index(protocol[start:], "\n}\n")
	if end < 0 {
		t.Fatal("parseInvoke implementation not found")
	}
	parseInvoke := protocol[start : start+end]
	if !strings.Contains(parseInvoke, "!Object.hasOwn(value, \"captureResult\")") ||
		!strings.Contains(parseInvoke, "typeof value.captureResult !== \"boolean\"") {
		t.Fatal("parseInvoke must require an explicit boolean captureResult")
	}
}

func TestNodeShutdownRequiresProtocolVersionTwo(t *testing.T) {
	protocol := embeddedModuleSources(t)["protocol.mjs"]
	start := strings.Index(protocol, "function parseShutdown(value)")
	if start < 0 {
		t.Fatal("parseShutdown implementation not found")
	}
	end := strings.Index(protocol[start:], "\n}\n")
	if end < 0 {
		t.Fatal("parseShutdown implementation not found")
	}
	parseShutdown := protocol[start : start+end]
	if !strings.Contains(parseShutdown, "value.version !== 2") {
		t.Fatal("shutdown must accept protocol version 2")
	}
	if strings.Contains(parseShutdown, "value.version !== 1") {
		t.Fatal("shutdown must reject protocol version 1")
	}
}

// TestBootstrapSourceMountConstantsMatchEngine pins the module/engine
// agreement on the HOT_RELOAD layout: the argv flag, the mount target, the
// persisted esbuild path, and the shared resolve-hook preload are embedded
// verbatim in the module the bootstrap uses (handler-loader.mjs) and must equal
// the engine's constants, since the plan writes the matching ENTRYPOINT, install
// command, and resolve-hook file.
func TestBootstrapSourceMountConstantsMatchEngine(t *testing.T) {
	joined := joinedModuleSources(t)
	for _, want := range []string{
		`process.argv.includes("` + sourceMountFlag + `")`,
		`const MOUNT_ROOT = "` + SourceMountTarget + `";`,
		`const ESBUILD_BIN = "` + mountedEsbuildBin + `";`,
		// The bootstrap delegates the ESM resolve hook to the shared module; it
		// must import it (relative to /relay/bootstrap.mjs) rather than inline it.
		`await import("./resolve-hook.mjs")`,
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("bootstrap modules must contain %q", want)
		}
	}
	// The hook implementation lives in the shared module, not the bootstrap.
	if strings.Contains(joined, "registerHooks(") {
		t.Error("bootstrap modules must not inline registerHooks; the shared resolve hook owns it")
	}
	hook := string(ResolveHook)
	for _, want := range []string{
		`const MOUNT_ROOT = "` + SourceMountTarget + `";`,
		`const BAKED_ROOT = "/app";`,
		// The generated TypeScript overlay is matched separately so a bundled
		// handler's external self-reference is intercepted there too.
		`const GENERATED_ROOT = "/tmp/relay-gen";`,
		`registerHooks({`,
		"installResolveHook();",
		// The CommonJS branch resolves through a dependency-root require and
		// defers builtins; without it Node's default require resolver ignores a
		// re-anchored parentURL and a host node_modules would shadow the image.
		"createRequire(",
		"isBuiltin(",
		"isRequireContext(",
		"shortCircuit: true",
		// The app self-reference exception resolves through the mounted manifest
		// with native ESM/require semantics.
		"isAppSelfReference(",
		"resolveAppSelfReference(",
		"appSourceAnchor",
		"appSourceRequire",
	} {
		if !strings.Contains(hook, want) {
			t.Errorf("resolve hook must contain %q", want)
		}
	}
	// The bootstrap must NOT reintroduce the filesystem-layout alias: it bypasses
	// the mounted manifest's "exports" and resolves the wrong file when a target
	// remaps. Resolution lives entirely in the shared hook.
	if strings.Contains(joined, "selfPackageAlias") || strings.Contains(joined, "--alias:") {
		t.Error("bootstrap modules must not carry the esbuild self-reference alias; the shared hook owns self-reference resolution")
	}
}

// TestBootstrapImportsOnlyEmbeddedModules pins the packaging contract the
// embed-glob is supposed to guarantee: every runtime module the entrypoint
// imports by a relative specifier is embedded beside it, so the split bootstrap
// can never import a module the engine forgot to ship into the image.
func TestBootstrapImportsOnlyEmbeddedModules(t *testing.T) {
	sources := embeddedModuleSources(t)
	specifiers := regexp.MustCompile(`(?:\bfrom\s+|\bimport\()\s*"(\./[^"]+)"`)
	found := map[string]bool{}
	for _, spec := range specifiers.FindAllStringSubmatch(sources["bootstrap.mjs"], -1) {
		name := strings.TrimPrefix(spec[1], "./")
		found[name] = true
		if _, ok := sources[name]; !ok {
			t.Errorf("bootstrap imports ./%s, which is not embedded beside it (embedded: %v)", name, moduleNames(sources))
		}
	}
	for _, required := range []string{"lifecycle.mjs", "protocol.mjs", "invocation.mjs", "handler-loader.mjs", "telemetry.mjs"} {
		if !found[required] {
			t.Errorf("bootstrap must import the split module %s, found imports %v", required, found)
		}
	}
}

// TestTelemetryModuleNeverTerminatesTheProcess pins the exit boundary across
// the shared module set: telemetry setup, provider setup cleanup, export
// flushing, and context degradation are all best-effort and must never call
// process.exit — termination belongs solely to the protocol's final bounded
// shutdown. The telemetry module is part of the joined invariant set, so this
// holds for every embedded runtime module the bootstrap loads.
func TestTelemetryModuleNeverTerminatesTheProcess(t *testing.T) {
	sources := embeddedModuleSources(t)
	telemetry, ok := sources["telemetry.mjs"]
	if !ok {
		t.Fatalf("the shared module set is missing telemetry.mjs, got %v", moduleNames(sources))
	}
	if strings.Contains(telemetry, "process.exit(") || strings.Contains(telemetry, "process.abort(") {
		t.Error("telemetry.mjs must never terminate the process; " +
			"exit belongs to the protocol's final bounded shutdown only")
	}
}

func TestNodeShutdownUsesOneDeadline(t *testing.T) {
	joined := joinedModuleSources(t)
	for _, obsolete := range []string{
		"SHUTDOWN_TIMEOUT_MS = 7500",
		"PROCESS_SHUTDOWN_TIMEOUT_MS = 9500",
		"PROCESS_EXIT_FLUSH_TIMEOUT_MS = 250",
	} {
		if strings.Contains(joined, obsolete) {
			t.Errorf("node shutdown must not use independent timeout %q", obsolete)
		}
	}
	for _, required := range []string{
		"const budgetMs = graceMs ?? PROCESS_SHUTDOWN_TIMEOUT_MS",
		"onShutdown(shutdownDeadline)",
		"shutdownDeadline.remainingMs()",
		"Math.max(0, workExpiresAt - performance.now())",
		"Math.min(1000, Math.floor(budgetMs / 10))",
		"workExpiresAt = expiresAt - flushMarginMs",
		"shutdownHardDeadline.remainingMs()",
		"Math.max(0, shutdownHardDeadline.at - performance.now())",
		`capabilities: ["shutdown-grace-v1"]`,
		`macFor("relay-shutdown-v1:", String(value.graceMs))`,
		"parseShutdown(raw)",
	} {
		if !strings.Contains(joined, required) {
			t.Errorf("node shutdown must share its monotonic deadline through %q", required)
		}
	}
}
