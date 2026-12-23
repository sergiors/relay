//go:build !integration && !e2e

package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"sync"
	"testing"

	"relay/internal/runtime/plan"
)

// toolchainPlan returns a minimal plan requesting a toolchain stage. The base,
// architecture, and tool set are the inputs the content address must cover.
func toolchainPlan() plan.BuildPlan {
	return plan.BuildPlan{
		BaseImage:  "python:3.14-slim",
		TargetArch: "amd64",
		RuntimeTools: []plan.RuntimeTool{{
			From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv",
		}},
	}
}

// legacyV1ToolchainStageName reproduces the legacy v1 stage identity: the
// pre-mount scheme marker hashed before the same toolchain inputs, without the
// mount-layout fields the current renderer added. It exists so a test can prove current
// identities can never collide with a legacy v1 stage, cache, or label.
func legacyV1ToolchainStageName(baseImage, arch string, tools []plan.RuntimeTool) (string, error) {
	h := sha256.New()
	hashField(h, "relay-toolchain-stage-v1")
	hashField(h, baseImage)
	hashField(h, arch)
	hashField(h, strconv.Itoa(len(tools)))
	for _, tool := range tools {
		if err := hashRuntimeTool(h, tool, arch); err != nil {
			return "", err
		}
	}
	return toolchainStagePrefix + hex.EncodeToString(h.Sum(nil))[:tagPrefixLen], nil
}

// TestToolchainStageNameIsContentAddressed pins the toolchain stage identity:
// the same base, architecture, and tools produce the same stage name, while a
// change to any of them produces a different one. The name is the reuse identity
// BuildKit sees, so distinct content must never share it.
func TestToolchainStageNameIsContentAddressed(t *testing.T) {
	p := toolchainPlan()
	name, err := toolchainStageName(p)
	if err != nil {
		t.Fatalf("toolchainStageName: %v", err)
	}
	if !strings.HasPrefix(name, toolchainStagePrefix) {
		t.Fatalf("stage name = %q, want the %q prefix", name, toolchainStagePrefix)
	}
	if got := len(strings.TrimPrefix(name, toolchainStagePrefix)); got != tagPrefixLen {
		t.Fatalf("stage name suffix length = %d, want %d", got, tagPrefixLen)
	}
	if again, err := toolchainStageName(p); err != nil || again != name {
		t.Fatalf("same plan stage = (%q, %v), want stable %q", again, err, name)
	}

	changedTool := p
	changedTool.RuntimeTools = []plan.RuntimeTool{{
		From: "ghcr.io/astral-sh/uv:0.12.18", Source: "/uv", Destination: "/usr/local/bin/uv",
	}}
	changedBase := p
	changedBase.BaseImage = "python:3.15-slim"
	changedArch := p
	changedArch.TargetArch = "arm64"
	changedToolchainBase := p
	changedToolchainBase.ToolchainBaseImage = "python:3.15-slim"

	for label, mutated := range map[string]plan.BuildPlan{
		"tool":           changedTool,
		"base":           changedBase,
		"arch":           changedArch,
		"toolchain base": changedToolchainBase,
	} {
		got, err := toolchainStageName(mutated)
		if err != nil {
			t.Fatalf("%s mutation: %v", label, err)
		}
		if got == name {
			t.Fatalf("%s change kept stage name %q; the content address must rotate", label, got)
		}
	}

	// A plan without runtime tools requests no stage: there is nothing to
	// mount, so no toolchain identity exists.
	noTools := p
	noTools.RuntimeTools = nil
	if got, err := toolchainStageName(noTools); err != nil || got != "" {
		t.Fatalf("toolless plan stage = (%q, %v), want empty", got, err)
	}
}

// TestToolchainStageNameRotatesLegacyV1Scheme pins the current identity
// rotation: for identical inputs the current stage name must differ from the
// legacy v1 name, so a BuildKit stage cache entry, app-image tag, or
// bootstrap label produced by the materializing renderer can never be reused
// by the read-only-mount renderer.
func TestToolchainStageNameRotatesLegacyV1Scheme(t *testing.T) {
	p := toolchainPlan()
	current, err := toolchainStageName(p)
	if err != nil {
		t.Fatalf("toolchainStageName: %v", err)
	}
	legacy, err := legacyV1ToolchainStageName(p.BaseImage, p.TargetArch, p.RuntimeTools)
	if err != nil {
		t.Fatalf("legacy v1 stage name: %v", err)
	}
	if current == legacy {
		t.Fatalf("current stage name %q collides with the legacy v1 scheme", current)
	}

	// The rotation also holds for the toolchain base a dep-parent app uses.
	depParent := p
	depParent.BaseImage = "relay-dep-abcdef1234567890"
	depParent.ToolchainBaseImage = p.BaseImage
	fromDep, err := toolchainStageName(depParent)
	if err != nil {
		t.Fatalf("dep-parent toolchainStageName: %v", err)
	}
	legacyDepParent, err := legacyV1ToolchainStageName(depParent.BaseImage, depParent.TargetArch, depParent.RuntimeTools)
	if err != nil {
		t.Fatalf("legacy dep-parent stage name: %v", err)
	}
	if fromDep == legacyDepParent {
		t.Fatalf("dep-parent stage name %q collides with the legacy v1 scheme", fromDep)
	}
}

// TestToolchainStageNameRejectsIncompletePlans pins fail-closed identity input
// validation: a stage with no base reference, an absent architecture, or an
// artifact with no variant for the architecture must not silently hash to some
// reused name.
func TestToolchainStageNameRejectsIncompletePlans(t *testing.T) {
	noBase := toolchainPlan()
	noBase.BaseImage = ""
	noBase.ToolchainBaseImage = ""
	noArch := toolchainPlan()
	noArch.TargetArch = ""
	unsupportedArtifact := plan.BuildPlan{
		BaseImage:  "node:24-alpine",
		TargetArch: "amd64",
		RuntimeTools: []plan.RuntimeTool{{
			Destination: "/usr/local/bin/pnpm",
			Artifact: &plan.RuntimeArtifact{Variants: []plan.ArtifactVariant{{
				Arch: "arm64", URL: "https://example.test/pnpm.tar.gz",
				SHA256: strings.Repeat("a", 64), Member: "pnpm",
			}}},
		}},
	}

	for label, p := range map[string]plan.BuildPlan{
		"no base":              noBase,
		"no architecture":      noArch,
		"unsupported artifact": unsupportedArtifact,
	} {
		if _, err := toolchainStageName(p); err == nil {
			t.Fatalf("%s: toolchainStageName accepted an incomplete plan", label)
		}
	}
}

// TestToolchainStageNameIsDeterministicUnderConcurrency pins that the content
// address has no shared mutable state: concurrent preparations of the same
// runtime must derive the same reusable stage name.
func TestToolchainStageNameIsDeterministicUnderConcurrency(t *testing.T) {
	want, err := toolchainStageName(toolchainPlan())
	if err != nil {
		t.Fatalf("toolchainStageName: %v", err)
	}
	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan string, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := toolchainPlan()
			got, err := toolchainStageName(p)
			if err != nil {
				errs <- err.Error()
				return
			}
			if got != want {
				errs <- got
			}
		}()
	}
	wg.Wait()
	close(errs)
	for got := range errs {
		t.Fatalf("concurrent stage name = %q, want %q", got, want)
	}
}

// TestToolchainStageSharedAcrossAppAndDependencyPlans pins reuse across every
// plan shape: a dependency-image plan, a depless app plan, and a dep-parent app
// plan (whose workload FROM is a content-addressed dependency reference while
// its toolchain stays pinned to the runtime base) all name the identical
// content-addressed stage, so BuildKit reuses one cached stage across both
// build kinds and across apps whose source differs.
func TestToolchainStageSharedAcrossAppAndDependencyPlans(t *testing.T) {
	spec, err := lookup("python3.14")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	deps := plan.Deps{
		Files: []string{"requirements.txt"}, Install: "uv pip install --system -r requirements.txt", Dir: "/app",
	}
	depPlan := plan.BuildPlan{
		BaseImage: spec.BaseImage, ToolchainBaseImage: spec.BaseImage,
		WorkDir: deps.Dir, TargetArch: arch, RuntimeTools: spec.RuntimeTools,
		ToolCommands: []string{deps.Install}, Install: []string{deps.Install},
	}
	deplessAppPlan := plan.BuildPlan{
		BaseImage: spec.BaseImage, WorkDir: deps.Dir, TargetArch: arch,
		RuntimeTools: spec.RuntimeTools,
	}
	depParentAppPlan := plan.BuildPlan{
		BaseImage: "relay-dep-abcdef1234567890", ToolchainBaseImage: spec.BaseImage,
		WorkDir: deps.Dir, TargetArch: arch, RuntimeTools: spec.RuntimeTools,
		ToolCommands:        []string{"uv pip install --system 'opentelemetry-api>=1.16,<2'"},
		BeforeSourceInstall: []string{"uv pip install --system 'opentelemetry-api>=1.16,<2'"},
	}

	depStage, err := toolchainStageName(depPlan)
	if err != nil {
		t.Fatalf("dependency stage: %v", err)
	}
	for label, p := range map[string]plan.BuildPlan{
		"depless app": deplessAppPlan,
		"dep-parent":  depParentAppPlan,
		"dependency":  depPlan,
	} {
		got, err := toolchainStageName(p)
		if err != nil {
			t.Fatalf("%s stage: %v", label, err)
		}
		if got != depStage {
			t.Fatalf("%s stage = %q, want the shared stage %q", label, got, depStage)
		}
	}
}

// TestBootstrapHashRejectsToolchainArchMismatch pins that the label cannot
// hash a stage for one architecture while the plan says another. An empty
// TargetArch keeps the historical behavior of trusting the supplied build
// architecture.
func TestBootstrapHashRejectsToolchainArchMismatch(t *testing.T) {
	p := toolchainPlan()
	if _, err := bootstrapHash(p, "arm64"); err == nil {
		t.Fatalf("bootstrapHash accepted TargetArch %q with build architecture arm64", p.TargetArch)
	}

	unstamped := p
	unstamped.TargetArch = ""
	if _, err := bootstrapHash(unstamped, p.TargetArch); err != nil {
		t.Fatalf("bootstrapHash rejected an unstamped target architecture: %v", err)
	}
}

// TestBootstrapHashTracksToolchainStage pins the image-identity half of the
// toolchain contract: the label hashes the stage's content address, so a
// changed base reference (which selects a different toolchain stage) rotates
// the label even when the tool definitions are unchanged.
func TestBootstrapHashTracksToolchainStage(t *testing.T) {
	p := toolchainPlan()
	first, err := bootstrapHash(p, p.TargetArch)
	if err != nil {
		t.Fatalf("bootstrapHash: %v", err)
	}
	again, err := bootstrapHash(p, p.TargetArch)
	if err != nil || again != first {
		t.Fatalf("bootstrapHash same plan = (%q, %v), want stable %q", again, err, first)
	}

	changedBase := p
	changedBase.BaseImage = "python:3.15-slim"
	second, err := bootstrapHash(changedBase, changedBase.TargetArch)
	if err != nil {
		t.Fatalf("bootstrapHash changed base: %v", err)
	}
	if second == first {
		t.Fatalf("base change kept bootstrap label %q; the toolchain stage changed", first)
	}
}
