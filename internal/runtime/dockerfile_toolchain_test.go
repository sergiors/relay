//go:build !integration && !e2e

package runtime

import (
	"context"
	"path"
	"strings"
	"testing"

	"relay/internal/runtime/plan"
)

// toolchainRenderPlan is a full app plan with a toolchain stage, two declared
// tool commands, one plain command that must stay unmounted (the Node OTel API
// link shape), and every workload-only instruction that must stay out of the
// stage.
func toolchainRenderPlan() plan.BuildPlan {
	return plan.BuildPlan{
		BaseImage:  "python:3.14-slim",
		WorkDir:    "/app",
		TargetArch: "amd64",
		CopyOwner:  "10001:10001",
		RuntimeTools: []plan.RuntimeTool{
			{From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv"},
			artifactPnpmTool(),
		},
		Files: []plan.File{
			{Path: "/relay/bootstrap.py", Content: []byte("bootstrap")},
		},
		BeforeSourceInstall: []string{"RUN_OTEL_MANAGED_INSTALL"},
		Install:             []string{"RUN_ZUVLOOP_INSTALL", "RUN_PLAIN_LINK_STEP"},
		ToolCommands:        []string{"RUN_OTEL_MANAGED_INSTALL", "RUN_ZUVLOOP_INSTALL"},
		UserSetup:           "useradd app",
		User:                "10001:10001",
		Entrypoint:          []string{"python", "/relay/bootstrap.py"},
	}
}

// toolchainMountFlag is the read-only bind-mount flag a tool-using RUN carries.
func toolchainMountFlag(stage string) string {
	return " --mount=type=bind,from=" + stage +
		",source=" + plan.ToolchainDir + ",target=" + plan.ToolchainMountDir + ",readonly"
}

// splitWorkload returns the toolchain stage section and the workload section
// of a rendered Dockerfile, failing when the workload FROM is missing.
func splitWorkload(t *testing.T, df, baseImage string) (stage, workload string) {
	t.Helper()
	boundary := "\nFROM " + baseImage + "\n"
	at := strings.Index(df, boundary)
	if at < 0 {
		t.Fatalf("Dockerfile has no workload FROM:\n%s", df)
	}
	return df[:at], df[at+len(boundary):]
}

// TestRenderDockerfileToolchainStageMountsToolsReadOnly pins the Phase 4B
// rendering contract: the runtime tools are materialized in one leading
// content-addressed stage under the toolchain directory, every declared tool
// command runs with that stage bind-mounted read-only and put on PATH, and the
// workload image carries NO tool copy, NO materialization, and no mount on
// commands that do not invoke a tool.
func TestRenderDockerfileToolchainStageMountsToolsReadOnly(t *testing.T) {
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

	stageBody, workload := splitWorkload(t, df, p.BaseImage)

	// The stage carries ONLY the tools, at their toolchain paths.
	for _, want := range []string{
		"COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv " + plan.ToolchainDir + "/uv",
		"destination=" + plan.ToolchainDir + "/pnpm",
	} {
		if !strings.Contains(stageBody, want) {
			t.Errorf("toolchain stage does not contain %q:\n%s", want, stageBody)
		}
	}
	for _, banned := range []string{
		"COPY . /app",
		"relay/bootstrap.py",
		"RUN_OTEL_MANAGED_INSTALL",
		"RUN_PLAIN_LINK_STEP",
		"useradd app",
		"USER ",
		"ENTRYPOINT",
		"--chown",
	} {
		if strings.Contains(stageBody, banned) {
			t.Errorf("toolchain stage must not contain workload-only %q:\n%s", banned, stageBody)
		}
	}

	// The workload never receives a tool: no COPY out of the stage, no
	// materialization RUN, no pinned source image, no toolchain directory.
	for _, banned := range []string{
		"COPY --from=",
		"artifact_cache=",
		"ghcr.io/astral-sh/uv",
		"/usr/local/bin/uv",
		"/usr/local/bin/pnpm",
	} {
		if strings.Contains(workload, banned) {
			t.Errorf("workload image must not materialize a tool (%q):\n%s", banned, workload)
		}
	}

	// Every declared tool command carries the read-only mount and the PATH
	// wrapper; the wrapper quotes commands the shell would otherwise split.
	for _, tc := range []struct{ command, wrapped string }{
		{"RUN_OTEL_MANAGED_INSTALL", "PATH=" + plan.ToolchainMountDir + ":$PATH sh -c RUN_OTEL_MANAGED_INSTALL"},
		{"RUN_ZUVLOOP_INSTALL", "PATH=" + plan.ToolchainMountDir + ":$PATH sh -c RUN_ZUVLOOP_INSTALL"},
	} {
		want := "RUN" + toolchainMountFlag(stage) + " " + tc.wrapped + "\n"
		if !strings.Contains(workload, want) {
			t.Errorf("workload missing mounted tool command %q:\n%s\nwant line:\n%s", tc.command, workload, want)
		}
	}
	// The plain link step and the user setup stay historical: no mount, no
	// wrapper, byte-for-byte.
	for _, plain := range []string{"RUN RUN_PLAIN_LINK_STEP\n", "RUN useradd app\n"} {
		if !strings.Contains(workload, plain) {
			t.Errorf("workload missing unmounted plain RUN %q:\n%s", plain, workload)
		}
	}
	if got := strings.Count(df, "--mount=type=bind"); got != 2 {
		t.Errorf("toolchain bind mounts = %d, want exactly the two declared tool commands:\n%s", got, df)
	}
	if got := strings.Count(df, "PATH="+plan.ToolchainMountDir+":$PATH"); got != 2 {
		t.Errorf("PATH wrappers = %d, want exactly the two declared tool commands:\n%s", got, df)
	}

	// Existing Phase 3B ordering is preserved inside the workload image: user
	// setup, source, then the managed installs.
	userSetupIdx := strings.Index(workload, "RUN useradd app")
	sourceIdx := strings.Index(workload, "COPY --chown=10001:10001 . /app")
	installIdx := strings.Index(workload, "RUN_ZUVLOOP_INSTALL")
	if !(userSetupIdx >= 0 && userSetupIdx < sourceIdx && sourceIdx < installIdx) {
		t.Errorf("workload order must be user setup < source < install (setup=%d source=%d install=%d):\n%s",
			userSetupIdx, sourceIdx, installIdx, workload)
	}
}

// TestRenderDockerfileToolchainMountsOnlyDeclaredToolCommands pins the exact
// per-command selection: only the commands listed in ToolCommands get the
// mount and the PATH wrapper. The match is exact — a command that merely
// EXTENDS a declared command by a suffix is still unmounted (and would fail
// closed at build time), so the renderer never guesses from substrings.
func TestRenderDockerfileToolchainMountsOnlyDeclaredToolCommands(t *testing.T) {
	toolCmd := "uv pip install --system -r requirements.txt"
	lookalike := toolCmd + " --extra-flag"
	otherToolCmd := "pnpm install --prod --frozen-lockfile"
	plainLink := "ln -s /relay/otel/node_modules/@opentelemetry/api /app/node_modules/@opentelemetry/api"

	p := plan.BuildPlan{
		BaseImage:           "python:3.14-slim",
		WorkDir:             "/app",
		TargetArch:          "amd64",
		RuntimeTools:        []plan.RuntimeTool{{From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv"}},
		BeforeSourceInstall: []string{toolCmd, lookalike},
		Install:             []string{otherToolCmd, plainLink},
		ToolCommands:        []string{toolCmd, otherToolCmd},
	}

	df := mustRenderDockerfile(t, p)
	stage, err := toolchainStageName(p)
	if err != nil {
		t.Fatalf("toolchainStageName: %v", err)
	}

	// Declared commands: mounted, with the original command preserved
	// byte-for-byte inside the wrapper (quoted, because it has spaces).
	for _, cmd := range []string{toolCmd, otherToolCmd} {
		want := "RUN" + toolchainMountFlag(stage) +
			" PATH=" + plan.ToolchainMountDir + ":$PATH sh -c '" + cmd + "'\n"
		if !strings.Contains(df, want) {
			t.Errorf("declared tool command %q not rendered mounted:\n%s\nwant line:\n%s", cmd, df, want)
		}
	}
	// Undeclared commands: the historical plain RUN form, even when their text
	// extends or resembles a declared command.
	for _, plain := range []string{lookalike, plainLink} {
		if !strings.Contains(df, "RUN "+plain+"\n") {
			t.Errorf("undeclared command %q must render as a plain RUN:\n%s", plain, df)
		}
	}
	if got := strings.Count(df, "--mount=type=bind"); got != 2 {
		t.Errorf("toolchain bind mounts = %d, want exactly the 2 declared commands:\n%s", got, df)
	}
	if strings.Contains(df, toolchainMountFlag(stage)+" PATH="+plan.ToolchainMountDir+":$PATH sh -c '"+lookalike+"'") {
		t.Errorf("a substring-superstring command must not be mounted:\n%s", df)
	}
}

// TestRenderDockerfileToolchainStageSourceMounted pins that the HOT_RELOAD
// (source-mounted) form also declares the stage and mounts it on its tool
// commands, while still omitting the source COPY and keeping no tool in the
// image.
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
	// The workload section must carry no COPY out of the stage: the stage is
	// only ever mounted, never materialized into the image.
	_, workload := splitWorkload(t, df, p.BaseImage)
	if strings.Contains(workload, "COPY --from=") {
		t.Errorf("source-mounted workload must not copy a tool from the stage:\n%s", workload)
	}

	otelIdx := strings.Index(df, "sh -c RUN_OTEL_MANAGED_INSTALL")
	installIdx := strings.Index(df, "sh -c RUN_ZUVLOOP_INSTALL")
	setupIdx := strings.Index(df, "RUN useradd app")
	if otelIdx < 0 || installIdx < 0 || setupIdx < 0 {
		t.Fatalf("source-mounted render missing mounted tool commands or user setup:\n%s", df)
	}
	mountedLine := lineAt(df, otelIdx)
	if !strings.Contains(mountedLine, toolchainMountFlag(stage)) {
		t.Errorf("source-mounted tool command must carry the read-only mount: %s", mountedLine)
	}
	// The historical phase order holds: source-independent install before the
	// managed install before the user setup.
	if !(otelIdx < installIdx && installIdx < setupIdx) {
		t.Errorf("source-mounted order must be otel (%d) < zuvloop (%d) < setup (%d):\n%s",
			otelIdx, installIdx, setupIdx, df)
	}
}

// TestRenderDockerfileDependencyImageToolchainStage pins the synthetic plan
// the builder renders for a dependency image (see buildDependencyImage): the
// dependency install is declared a tool command, so it runs with the same
// read-only toolchain mount; the stage materializes uv; and the image carries
// only manifests, install, and no runtime concerns.
func TestRenderDockerfileDependencyImageToolchainStage(t *testing.T) {
	install := "UV_CACHE_DIR=/root/.cache/uv UV_LINK_MODE=copy uv pip install --system -r requirements.txt"
	p := plan.BuildPlan{
		BaseImage:          "python:3.14-slim",
		ToolchainBaseImage: "python:3.14-slim",
		WorkDir:            "/app",
		TargetArch:         "amd64",
		RuntimeTools: []plan.RuntimeTool{{
			From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv",
		}},
		ToolCommands: []string{install},
		Install:      []string{install},
	}
	stage, err := toolchainStageName(p)
	if err != nil {
		t.Fatalf("toolchainStageName: %v", err)
	}
	df := mustRenderDockerfile(t, p)
	if !strings.HasPrefix(df, "FROM "+p.BaseImage+" AS "+stage+"\n") {
		t.Fatalf("dependency Dockerfile does not start with the toolchain stage:\n%s", df)
	}
	if !strings.Contains(df, "COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv "+plan.ToolchainDir+"/uv\n") {
		t.Errorf("dependency stage does not materialize uv:\n%s", df)
	}
	wantRun := "RUN" + toolchainMountFlag(stage) +
		" PATH=" + plan.ToolchainMountDir + ":$PATH sh -c '" + install + "'\n"
	if !strings.Contains(df, wantRun) {
		t.Errorf("dependency install must run with the toolchain mount:\n%s\nwant line:\n%s", df, wantRun)
	}
	if !strings.Contains(df, "COPY . /app\n") {
		t.Errorf("dependency image lost its manifest COPY:\n%s", df)
	}
	if got := strings.Count(df, "--mount=type=bind"); got != 1 {
		t.Errorf("dependency bind mounts = %d, want exactly the install RUN:\n%s", got, df)
	}
	_, workload := splitWorkload(t, df, p.BaseImage)
	if strings.Contains(workload, "COPY --from=") {
		t.Errorf("dependency workload must not copy a tool from the stage:\n%s", workload)
	}
	for _, banned := range []string{"USER ", "ENTRYPOINT", "--chown", "groupadd", "addgroup"} {
		if strings.Contains(df, banned) {
			t.Errorf("dependency image must not contain runtime concern %q:\n%s", banned, df)
		}
	}
}

// TestRenderDockerfileToolchainStageForDepParentAndDeplessApps pins the stage
// declaration for every app shape: a depless app (workload FROM the runtime
// base) and a dep-parent app (workload FROM a content-addressed dependency
// reference) declare the IDENTICAL app-independent stage — built FROM the
// runtime base via ToolchainBaseImage — and mount it on their managed installs.
func TestRenderDockerfileToolchainStageForDepParentAndDeplessApps(t *testing.T) {
	otel := "uv pip install --system -r requirements.txt"
	depless := plan.BuildPlan{
		BaseImage:           "python:3.14-slim",
		WorkDir:             "/app",
		TargetArch:          "amd64",
		RuntimeTools:        []plan.RuntimeTool{{From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv"}},
		BeforeSourceInstall: []string{otel},
		ToolCommands:        []string{otel},
	}
	depParent := depless
	depParent.BaseImage = "relay-dep-abcdef1234567890"
	depParent.ToolchainBaseImage = "python:3.14-slim"

	deplessStage, err := toolchainStageName(depless)
	if err != nil {
		t.Fatalf("depless stage: %v", err)
	}
	depParentStage, err := toolchainStageName(depParent)
	if err != nil {
		t.Fatalf("dep-parent stage: %v", err)
	}
	if deplessStage != depParentStage {
		t.Fatalf("stage names differ across app shapes: depless %q, dep-parent %q",
			deplessStage, depParentStage)
	}

	deplessDF := mustRenderDockerfile(t, depless)
	depParentDF := mustRenderDockerfile(t, depParent)

	stageHeader := "FROM python:3.14-slim AS " + deplessStage + "\n"
	for label, df := range map[string]string{"depless": deplessDF, "dep-parent": depParentDF} {
		if !strings.HasPrefix(df, stageHeader) {
			t.Errorf("%s Dockerfile must declare the shared stage FROM the runtime base:\n%s", label, df)
		}
		if got := strings.Count(df, "FROM "); got != 2 {
			t.Errorf("%s FROM instructions = %d, want stage + workload:\n%s", label, got, df)
		}
		want := "RUN" + toolchainMountFlag(deplessStage) +
			" PATH=" + plan.ToolchainMountDir + ":$PATH sh -c '" + otel + "'"
		if !strings.Contains(df, want) {
			t.Errorf("%s managed install must mount the shared stage:\n%s", label, df)
		}
	}

	// The workload FROM differs per shape: the runtime base for a depless app,
	// the dependency reference for a dep-parent app.
	deplessWorkload := mustRenderDockerfile(t, depless)
	if !strings.Contains(deplessWorkload, "\nFROM python:3.14-slim\n") {
		t.Errorf("depless app workload must FROM the runtime base:\n%s", deplessWorkload)
	}
	if !strings.Contains(depParentDF, "\nFROM relay-dep-abcdef1234567890\n") {
		t.Errorf("dep-parent app workload must FROM the dependency image:\n%s", depParentDF)
	}
	// The stage declaration is app-independent: the dependency reference never
	// enters the stage's FROM or its content address.
	if strings.Contains(depParentDF, "FROM relay-dep-abcdef1234567890 AS") {
		t.Errorf("the toolchain stage must not be built FROM the dependency image:\n%s", depParentDF)
	}
}

// TestRenderDockerfileToolchainRequiresTargetArch pins that a plan carrying
// runtime tools without a target architecture fails the render: the stage name
// cannot be addressed, so an unstamped plan must never produce a Dockerfile.
func TestRenderDockerfileToolchainRequiresTargetArch(t *testing.T) {
	p := plan.BuildPlan{
		BaseImage:    "python:3.14-slim",
		RuntimeTools: []plan.RuntimeTool{{From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv"}},
		Install:      []string{"uv pip install --system -r requirements.txt"},
	}
	if _, err := renderDockerfile(p); err == nil || !strings.Contains(err.Error(), "target architecture") {
		t.Fatalf("renderDockerfile without TargetArch = %v, want target architecture error", err)
	}
}

// TestRenderDockerfileToolchainRejectsDuplicateToolNames pins that two tools
// whose destinations share a base name cannot silently overwrite each other in
// the toolchain stage.
func TestRenderDockerfileToolchainRejectsDuplicateToolNames(t *testing.T) {
	p := plan.BuildPlan{
		BaseImage:  "python:3.14-slim",
		TargetArch: "amd64",
		RuntimeTools: []plan.RuntimeTool{
			{From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv"},
			{From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/bin/uv"},
		},
	}
	if _, err := renderDockerfile(p); err == nil || !strings.Contains(err.Error(), "duplicate toolchain name") {
		t.Fatalf("renderDockerfile with duplicate tool names = %v, want duplicate toolchain name error", err)
	}
}

// TestRenderDockerfileToolchainStageChangesImageContent pins that a tool
// change rotates the rendered stage name (and therefore the rendered bytes the
// source-mounted image identity hashes) rather than reusing a stage with
// different bytes.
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

// legacyPhase4ASourceMountedRender reconstructs the Phase 4A source-mounted
// Dockerfile for a uv-only tool plan: the v1-scheme stage plus the finished
// tool COPIED into the workload image at its destination. It is the exact
// shape the pre-Phase-4B renderer produced for this plan.
func legacyPhase4ASourceMountedRender(t *testing.T, p plan.BuildPlan) string {
	t.Helper()
	stage, err := legacyV1ToolchainStageName(p.BaseImage, p.TargetArch, p.RuntimeTools)
	if err != nil {
		t.Fatalf("legacy stage name: %v", err)
	}
	var b strings.Builder
	b.WriteString("FROM " + p.BaseImage + " AS " + stage + "\n")
	b.WriteString("COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv /usr/local/bin/uv\n")
	b.WriteString("FROM " + p.BaseImage + "\n")
	b.WriteString("WORKDIR " + p.WorkDir + "\n")
	for _, f := range p.Files {
		b.WriteString("COPY --chown=" + p.CopyOwner + " " + strings.TrimPrefix(f.Path, "/") + " " + path.Dir(f.Path) + "/\n")
	}
	// The workload COPIED the finished tool out of the stage, in the
	// source-mounted phase position between the files and the installs.
	b.WriteString("COPY --from=" + stage + " /usr/local/bin/uv /usr/local/bin/uv\n")
	for _, cmd := range p.BeforeSourceInstall {
		b.WriteString("RUN " + cmd + "\n")
	}
	for _, cmd := range p.Install {
		b.WriteString("RUN " + cmd + "\n")
	}
	if p.UserSetup != "" {
		b.WriteString("RUN " + p.UserSetup + "\n")
	}
	if p.User != "" {
		b.WriteString("USER " + p.User + "\n")
	}
	if len(p.Entrypoint) > 0 {
		b.WriteString("ENTRYPOINT " + quoteEntrypointJSON(p.Entrypoint) + "\n")
	}
	return b.String()
}

// TestSourceMountedIdentityRotatesLegacyMaterializingRender pins the
// source-mounted invalidation: the same plan's Phase 4B render and its
// reconstructed Phase 4A (tool-copying) render produce different
// source-mounted image fingerprints, so an existing tag built by the legacy
// renderer can never be reused as a tool-free image.
func TestSourceMountedIdentityRotatesLegacyMaterializingRender(t *testing.T) {
	p := plan.BuildPlan{
		BaseImage:  "python:3.14-slim",
		WorkDir:    "/app",
		TargetArch: "amd64",
		CopyOwner:  "10001:10001",
		RuntimeTools: []plan.RuntimeTool{{
			From: "ghcr.io/astral-sh/uv:0.12.17", Source: "/uv", Destination: "/usr/local/bin/uv",
		}},
		Files:               []plan.File{{Path: "/relay/bootstrap.py", Content: []byte("bootstrap")}},
		BeforeSourceInstall: []string{"uv pip install --system --no-cache -r requirements.txt"},
		ToolCommands:        []string{"uv pip install --system --no-cache -r requirements.txt"},
		UserSetup:           "useradd app",
		User:                "10001:10001",
		Entrypoint:          []string{"python", "/relay/bootstrap.py"},
	}

	current := mustRenderDockerfileWithSource(t, p, false)
	legacy := legacyPhase4ASourceMountedRender(t, p)
	if current == legacy {
		t.Fatal("Phase 4B render is byte-identical to the legacy materializing render")
	}
	if !strings.Contains(legacy, "COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv /usr/local/bin/uv") {
		t.Fatalf("legacy reconstruction lost the materialized tool line:\n%s", legacy)
	}
	if strings.Contains(current, "/usr/local/bin/uv") {
		t.Errorf("Phase 4B render still materializes uv at its destination:\n%s", current)
	}

	currentFp := sourceMountImageFingerprint("python3.14", "", current)
	legacyFp := sourceMountImageFingerprint("python3.14", "", legacy)
	if currentFp == legacyFp {
		t.Fatalf("source-mounted fingerprint %s does not rotate from the legacy render", currentFp)
	}
}

// declaredToolchainStage returns the content-addressed stage name a rendered
// Dockerfile declares, failing when it declares none or declares several.
func declaredToolchainStage(t *testing.T, df string) string {
	t.Helper()
	found := ""
	for _, line := range strings.Split(df, "\n") {
		if !strings.Contains(line, " AS "+toolchainStagePrefix) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 4 || fields[len(fields)-2] != "AS" {
			t.Fatalf("malformed toolchain stage line %q:\n%s", line, df)
		}
		if found != "" {
			t.Fatalf("Dockerfile declares more than one toolchain stage:\n%s", df)
		}
		found = fields[len(fields)-1]
	}
	if found == "" {
		t.Fatalf("Dockerfile declares no toolchain stage:\n%s", df)
	}
	return found
}

// TestPrepareDeclaresToolchainStageForDependencyAndAppBuilds pins the wiring
// end to end through the real Prepare -> buildDependencyImage -> buildImage
// path (scripted daemon, no Docker): the dependency build declares the stage
// and mounts its install as a tool command; the app build — whose workload
// FROM is the content-addressed dependency reference — declares the IDENTICAL
// app-independent stage and mounts its managed install; neither workload stage
// carries a tool.
func TestPrepareDeclaresToolchainStageForDependencyAndAppBuilds(t *testing.T) {
	dir := t.TempDir()
	fn := pythonHandlerFixture(t, dir, "toolchain-decl", true)
	bootstrap := bootstrapForTest(t, fn)
	cl, builds := newReuseAwareCaptureScripts(t, bootstrap)
	m := newLifecycleManager(t, cl, context.Background())

	p, err := m.Prepare(context.Background(), fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if len(*builds) != 2 {
		t.Fatalf("builds = %d, want the dependency and app builds: %q", len(*builds), buildTags(builds))
	}
	depBuild, appBuild := (*builds)[0], (*builds)[1]
	depDF := depBuild.dockerfile(t)
	appDF := appBuild.dockerfile(t)

	depStage := declaredToolchainStage(t, depDF)
	appStage := declaredToolchainStage(t, appDF)
	if depStage != appStage {
		t.Fatalf("stage names differ: dependency %q, app %q — the stage must be app-independent",
			depStage, appStage)
	}

	// Dependency build: stage over the runtime base, install mounted, and the
	// dependency WORKLOAD is built FROM the runtime base itself (the dep ref
	// only tags its result).
	if !strings.HasPrefix(depDF, "FROM python:3.14-slim AS "+depStage+"\n") {
		t.Errorf("dependency stage must be FROM the runtime base:\n%s", depDF)
	}
	if got := dockerfileWorkloadFrom(t, depDF); got != "python:3.14-slim" {
		t.Errorf("dependency workload FROM = %q, want the runtime base python:3.14-slim", got)
	}
	wantMount := " --mount=type=bind,from=" + depStage +
		",source=" + plan.ToolchainDir + ",target=" + plan.ToolchainMountDir + ",readonly"
	depInstallIdx := strings.Index(depDF, wantMount)
	if depInstallIdx < 0 {
		t.Errorf("dependency build has no toolchain-mounted install RUN:\n%s", depDF)
	} else if installLine := lineAt(depDF, depInstallIdx); !strings.Contains(installLine, "uv pip install --system") ||
		!strings.Contains(installLine, "PATH="+plan.ToolchainMountDir+":$PATH") {
		t.Errorf("dependency install line is not a mounted tool command: %s", installLine)
	}
	if !strings.Contains(depDF, "COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv "+plan.ToolchainDir+"/uv") {
		t.Errorf("dependency stage does not materialize uv:\n%s", depDF)
	}

	// App build: workload FROM the dependency image, its own managed install
	// mounted from the same stage, no tool in the workload.
	if got := dockerfileWorkloadFrom(t, appDF); got != p.Dependency {
		t.Errorf("app workload FROM = %q, want the dependency %q", got, p.Dependency)
	}
	appMountIdx := strings.Index(appDF, wantMount)
	if appMountIdx < 0 {
		t.Errorf("app build has no toolchain-mounted managed install:\n%s", appDF)
	} else if installLine := lineAt(appDF, appMountIdx); !strings.Contains(installLine, "uv pip install --system") {
		t.Errorf("app managed install line is not mounted: %s", installLine)
	}
	_, appWorkload := splitWorkload(t, appDF, p.Dependency)
	if strings.Contains(appWorkload, "COPY --from=") {
		t.Errorf("app workload must not copy a tool from the stage:\n%s", appWorkload)
	}
}
