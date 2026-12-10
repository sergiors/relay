//go:build !integration && !e2e

package runtime

import (
	"strings"
	"sync"
	"testing"

	"relay/internal/runtime/plan"
)

// toolchainPlan returns a minimal plan requesting a toolchain stage. The base,
// architecture, and tool set are the inputs the content address must cover.
func toolchainPlan() plan.BuildPlan {
	return plan.BuildPlan{
		BaseImage:      "python:3.14-slim",
		TargetArch:     "amd64",
		ToolchainStage: true,
		RuntimeTools: []plan.RuntimeTool{{
			From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv",
		}},
	}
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

	for label, mutated := range map[string]plan.BuildPlan{
		"tool": changedTool,
		"base": changedBase,
		"arch": changedArch,
	} {
		got, err := toolchainStageName(mutated)
		if err != nil {
			t.Fatalf("%s mutation: %v", label, err)
		}
		if got == name {
			t.Fatalf("%s change kept stage name %q; the content address must rotate", label, got)
		}
	}

	// Disabling the stage returns no name; the legacy per-image materialization
	// has no toolchain identity.
	legacy := p
	legacy.ToolchainStage = false
	if got, err := toolchainStageName(legacy); err != nil || got != "" {
		t.Fatalf("legacy plan stage = (%q, %v), want empty", got, err)
	}
}

// TestToolchainStageNameRejectsIncompletePlans pins fail-closed identity input
// validation: a stage with no tools, no base reference, an absent architecture,
// or an artifact with no variant for the architecture must not silently hash to
// some reused name.
func TestToolchainStageNameRejectsIncompletePlans(t *testing.T) {
	noTools := toolchainPlan()
	noTools.RuntimeTools = nil
	noBase := toolchainPlan()
	noBase.BaseImage = ""
	noArch := toolchainPlan()
	noArch.TargetArch = ""
	unsupportedArtifact := plan.BuildPlan{
		BaseImage:      "node:24-alpine",
		TargetArch:     "amd64",
		ToolchainStage: true,
		RuntimeTools: []plan.RuntimeTool{{
			Destination: "/usr/local/bin/pnpm",
			Artifact: &plan.RuntimeArtifact{Variants: []plan.ArtifactVariant{{
				Arch: "arm64", URL: "https://example.test/pnpm.tar.gz",
				SHA256: strings.Repeat("a", 64), Member: "pnpm",
			}}},
		}},
	}

	for label, p := range map[string]plan.BuildPlan{
		"no tools":             noTools,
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

// TestToolchainStageSharedAcrossAppAndDependencyPlans pins reuse: an app image
// and the synthetic dependency-image plan for the same runtime/base/tools name
// the identical stage, so BuildKit can reuse one cached stage across both build
// kinds (and across apps whose source differs).
func TestToolchainStageSharedAcrossAppAndDependencyPlans(t *testing.T) {
	spec, err := lookup("python3.14")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	deps := plan.Deps{
		Files: []string{"requirements.txt"}, Install: "uv pip install --system -r requirements.txt", Dir: "/app",
	}
	depPlan := plan.BuildPlan{
		BaseImage: spec.BaseImage, WorkDir: deps.Dir, TargetArch: arch,
		ToolchainStage: true, RuntimeTools: spec.RuntimeTools,
		Install: []string{deps.Install},
	}
	appPlan := plan.BuildPlan{
		BaseImage: spec.BaseImage, WorkDir: deps.Dir, TargetArch: arch,
		ToolchainStage: true, RuntimeTools: spec.RuntimeTools,
	}

	depStage, err := toolchainStageName(depPlan)
	if err != nil {
		t.Fatalf("dependency stage: %v", err)
	}
	for i := 0; i < 2; i++ {
		appStage, err := toolchainStageName(appPlan)
		if err != nil {
			t.Fatalf("app stage: %v", err)
		}
		if appStage != depStage {
			t.Fatalf("app stage = %q, want the shared dependency stage %q", appStage, depStage)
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
