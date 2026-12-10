//go:build !integration && !e2e

package runtime

import (
	"strings"
	"testing"

	"relay/internal/runtime/plan"
)

// toolchainRenderPlan is a full app plan with a toolchain stage plus every
// workload-only instruction that must stay out of that stage.
func toolchainRenderPlan() plan.BuildPlan {
	return plan.BuildPlan{
		BaseImage:      "python:3.14-slim",
		WorkDir:        "/app",
		TargetArch:     "amd64",
		ToolchainStage: true,
		CopyOwner:      "10001:10001",
		RuntimeTools: []plan.RuntimeTool{
			{From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv"},
			artifactPnpmTool(),
		},
		Files: []plan.File{
			{Path: "/relay/bootstrap.py", Content: []byte("bootstrap")},
		},
		BeforeSourceInstall: []string{"RUN_OTEL_MANAGED_INSTALL"},
		Install:             []string{"RUN_ZUVLOOP_INSTALL"},
		UserSetup:           "useradd app",
		User:                "10001:10001",
		Entrypoint:          []string{"python", "/relay/bootstrap.py"},
	}
}

// TestRenderDockerfileToolchainStage pins the Phase 4 rendering contract: the
// runtime tools are materialized in one leading content-addressed stage, the
// workload image copies the finished tools out of it, and the stage carries
// ONLY the tools. Plan files, managed OTel/zuvloop installs, user setup, the
// source COPY, and the entrypoint stay in the workload image.
func TestRenderDockerfileToolchainStage(t *testing.T) {
	p := toolchainRenderPlan()
	stage, err := toolchainStageName(p)
	if err != nil {
		t.Fatalf("toolchainStageName: %v", err)
	}

	df := mustRenderDockerfile(t, p)
	stageHeader := "FROM " + p.BaseImage + " AS " + stage + "\n"
	if !strings.HasPrefix(df, stageHeader) {
		t.Fatalf("Dockerfile does not start with the toolchain stage %q:\n%s", stageHeader, df)
	}
	if got := strings.Count(df, "FROM "); got != 2 {
		t.Fatalf("FROM instructions = %d, want the toolchain stage and the workload image:\n%s", got, df)
	}

	// Split at the workload image's FROM. Everything before it is the toolchain
	// stage and must contain nothing but tool materialization.
	boundary := "\nFROM " + p.BaseImage + "\n"
	at := strings.Index(df, boundary)
	if at < 0 {
		t.Fatalf("Dockerfile has no workload FROM:\n%s", df)
	}
	stageBody := df[len(stageHeader):at]
	for _, want := range []string{
		"COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv /usr/local/bin/uv",
		"destination=/usr/local/bin/pnpm",
	} {
		if !strings.Contains(stageBody, want) {
			t.Errorf("toolchain stage does not contain %q:\n%s", want, stageBody)
		}
	}
	for _, banned := range []string{
		"COPY . /app",
		"relay/bootstrap.py",
		"RUN_OTEL_MANAGED_INSTALL",
		"RUN_ZUVLOOP_INSTALL",
		"useradd app",
		"USER ",
		"ENTRYPOINT",
		"--chown",
	} {
		if strings.Contains(stageBody, banned) {
			t.Errorf("toolchain stage must not contain workload-only %q:\n%s", banned, stageBody)
		}
	}

	// The workload image copies both finished tools from the stage and never
	// materializes them itself.
	workload := df[at+len(boundary):]
	for _, want := range []string{
		"COPY --from=" + stage + " /usr/local/bin/uv /usr/local/bin/uv\n",
		"COPY --from=" + stage + " /usr/local/bin/pnpm /usr/local/bin/pnpm\n",
	} {
		if !strings.Contains(workload, want) {
			t.Errorf("workload image does not contain %q:\n%s", want, workload)
		}
	}
	if strings.Contains(workload, "artifact_cache=") || strings.Contains(workload, "ghcr.io/astral-sh/uv") {
		t.Errorf("workload image re-materialized a tool instead of copying it:\n%s", workload)
	}

	// Existing Phase 3B ordering is preserved inside the workload image: tools
	// before user setup, source, and the managed installs.
	toolIdx := strings.Index(workload, "COPY --from="+stage)
	userSetupIdx := strings.Index(workload, "RUN useradd app")
	sourceIdx := strings.Index(workload, "COPY --chown=10001:10001 . /app")
	installIdx := strings.Index(workload, "RUN RUN_ZUVLOOP_INSTALL")
	if !(toolIdx >= 0 && toolIdx < userSetupIdx && userSetupIdx < sourceIdx && sourceIdx < installIdx) {
		t.Errorf("workload order must be tools < user setup < source < install (tool=%d setup=%d source=%d install=%d):\n%s",
			toolIdx, userSetupIdx, sourceIdx, installIdx, workload)
	}
}

// TestRenderDockerfileToolchainStageSourceMounted pins that the HOT_RELOAD
// (source-mounted) form also uses the stage and copies the tool before the
// managed installs, while still omitting the source COPY.
func TestRenderDockerfileToolchainStageSourceMounted(t *testing.T) {
	p := toolchainRenderPlan()
	stage, err := toolchainStageName(p)
	if err != nil {
		t.Fatalf("toolchainStageName: %v", err)
	}
	df := mustRenderDockerfileWithSource(t, p, false)
	if !strings.HasPrefix(df, "FROM "+p.BaseImage+" AS "+stage+"\n") {
		t.Fatalf("source-mounted Dockerfile does not start with the toolchain stage:\n%s", df)
	}
	if strings.Contains(df, "COPY --chown=10001:10001 . /app") {
		t.Errorf("source-mounted render must omit the source COPY:\n%s", df)
	}
	if !strings.Contains(df, "COPY --from="+stage+" /usr/local/bin/uv /usr/local/bin/uv\n") {
		t.Errorf("source-mounted workload does not copy the tool from the stage:\n%s", df)
	}
	toolIdx := strings.Index(df, "COPY --from="+stage+" /usr/local/bin/uv")
	installIdx := strings.Index(df, "RUN RUN_OTEL_MANAGED_INSTALL")
	if toolIdx < 0 || installIdx < 0 || toolIdx > installIdx {
		t.Errorf("source-mounted tool must precede the managed install (tool=%d install=%d):\n%s", toolIdx, installIdx, df)
	}
}

// TestRenderDockerfileDependencyImageToolchainStage pins the synthetic plan the
// builder renders for a dependency image: the same toolchain stage materializes
// uv, the dependency workload image copies it from the stage, and the image
// still carries only manifests, install, and no runtime concerns.
func TestRenderDockerfileDependencyImageToolchainStage(t *testing.T) {
	p := plan.BuildPlan{
		BaseImage:      "python:3.14-slim",
		WorkDir:        "/app",
		TargetArch:     "amd64",
		ToolchainStage: true,
		RuntimeTools: []plan.RuntimeTool{{
			From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv",
		}},
		Install: []string{"uv pip install --system -r requirements.txt"},
	}
	stage, err := toolchainStageName(p)
	if err != nil {
		t.Fatalf("toolchainStageName: %v", err)
	}
	df := mustRenderDockerfile(t, p)
	if !strings.HasPrefix(df, "FROM "+p.BaseImage+" AS "+stage+"\n") {
		t.Fatalf("dependency Dockerfile does not start with the toolchain stage:\n%s", df)
	}
	if !strings.Contains(df, "COPY --from="+stage+" /usr/local/bin/uv /usr/local/bin/uv\n") {
		t.Errorf("dependency workload does not copy uv from the stage:\n%s", df)
	}
	if !strings.Contains(df, "COPY . /app\nRUN uv pip install") {
		t.Errorf("dependency image lost its manifest install:\n%s", df)
	}
	for _, banned := range []string{"USER ", "ENTRYPOINT", "--chown", "groupadd", "addgroup"} {
		if strings.Contains(df, banned) {
			t.Errorf("dependency image must not contain runtime concern %q:\n%s", banned, df)
		}
	}
}

// TestRenderDockerfileToolchainStageRequiresTools pins that a plan asking for a
// stage without tools fails the render instead of emitting an empty stage.
func TestRenderDockerfileToolchainStageRequiresTools(t *testing.T) {
	p := plan.BuildPlan{
		BaseImage:      "python:3.14-slim",
		TargetArch:     "amd64",
		ToolchainStage: true,
	}
	if _, err := renderDockerfile(p); err == nil {
		t.Fatal("renderDockerfile accepted a toolchain stage with no runtime tools")
	}
}

// TestRenderDockerfileToolchainStageChangesImageContent pins that a tool
// change rotates the rendered stage name (and therefore the source-mounted
// image identity) rather than reusing a cached stage with different bytes.
func TestRenderDockerfileToolchainStageChangesImageContent(t *testing.T) {
	base := toolchainRenderPlan()
	base.RuntimeTools = base.RuntimeTools[:1]
	changed := base
	changed.RuntimeTools = []plan.RuntimeTool{{
		From: "ghcr.io/astral-sh/uv:0.12.18", Source: "/uv", Destination: "/usr/local/bin/uv",
	}}

	first := mustRenderDockerfileWithSource(t, base, false)
	second := mustRenderDockerfileWithSource(t, changed, false)
	if first == second {
		t.Fatal("a tool version change produced an identical source-mounted Dockerfile")
	}
	firstName, _ := toolchainStageName(base)
	secondName, _ := toolchainStageName(changed)
	if firstName == secondName {
		t.Fatalf("a tool version change kept stage name %q", firstName)
	}
}
