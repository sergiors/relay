//go:build !integration && !e2e

package runtime

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"relay/internal/runtime/node"
	"relay/internal/runtime/plan"
	"relay/internal/runtime/python"
)

// substringIndexes returns every byte offset of sub in s, in order.
func substringIndexes(s, sub string) []int {
	var idxs []int
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			idxs = append(idxs, i)
		}
	}
	return idxs
}

// writeHandlerSource writes one handler source file into dir so the Node
// engine's handler resolution succeeds at plan time.
func writeHandlerSource(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// TestRenderPythonManagedInstallsRunBeforeBakedSource renders the REAL Python
// engine plan. Given a baked Python image (with or without the zuvloop managed
// install), every managed install RUN must land between the user setup and the
// source COPY, so a source-only edit reuses their layers; the generated plan
// files stay after the source COPY and no post-source Install command remains.
// The source-mounted render of the same plan must keep the historical position
// (after the tools, before the user setup) with no source COPY at all.
func TestRenderPythonManagedInstallsRunBeforeBakedSource(t *testing.T) {
	for _, tc := range []struct {
		name         string
		zuvloop      bool
		wantInstalls int
	}{
		{name: "otel only", zuvloop: false, wantInstalls: 1},
		{name: "otel and zuvloop", zuvloop: true, wantInstalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec, err := lookup("python3.14")
			if err != nil {
				t.Fatalf("lookup python3.14: %v", err)
			}
			spec.PythonZuvloop = tc.zuvloop

			p, err := (python.Engine{}).Plan(spec, t.TempDir(), []string{"handler"})
			if err != nil {
				t.Fatalf("plan: %v", err)
			}
			p.TargetArch = arch
			p.CacheNamespace = "test-cache-namespace"

			df := mustRenderDockerfile(t, p)
			setupIdx := strings.Index(df, "RUN groupadd")
			sourceIdx := strings.Index(df, "COPY --chown=10001:10001 . /app")
			bootstrapIdx := strings.Index(df, "COPY --chown=10001:10001 relay/bootstrap.py")
			toolIdx := strings.Index(df, "COPY --from=")
			if setupIdx < 0 || sourceIdx < 0 || bootstrapIdx < 0 || toolIdx < 0 {
				t.Fatalf("rendered dockerfile missing expected instructions:\n%s", df)
			}

			installIdxs := substringIndexes(df, "uv pip install --system")
			if len(installIdxs) != tc.wantInstalls {
				t.Fatalf("managed install RUNs = %d, want %d:\n%s",
					len(installIdxs), tc.wantInstalls, df)
			}
			for _, idx := range installIdxs {
				if toolIdx > idx || setupIdx > idx || idx > sourceIdx {
					t.Errorf("expected tool (%d) < setup (%d) < managed install (%d) < source (%d):\n%s",
						toolIdx, setupIdx, idx, sourceIdx, df)
				}
				// The managed install runs on the persistent uv cache mount,
				// scoped to the plan's architecture, AND with the build-only
				// toolchain stage mounted read-only on PATH (every Python
				// managed install is a declared tool command).
				line := lineAt(df, idx)
				if !strings.Contains(line, "--mount=type=cache,id=") ||
					!strings.Contains(line, "target=/root/.cache/uv,sharing=shared") ||
					!strings.Contains(line, "-"+arch) {
					t.Errorf("managed install RUN must carry the scoped uv cache mount:\n%s", line)
				}
				if !strings.Contains(line, "--mount=type=bind,from="+toolchainStagePrefix) ||
					!strings.Contains(line, "PATH="+plan.ToolchainMountDir+":$PATH") {
					t.Errorf("managed install RUN must carry the read-only toolchain mount:\n%s", line)
				}
			}
			if sourceIdx > bootstrapIdx {
				t.Errorf("generated plan files must stay after the source COPY "+
					"(source=%d bootstrap=%d):\n%s", sourceIdx, bootstrapIdx, df)
			}
			if len(p.Install) != 0 {
				t.Errorf("Install = %v, want no post-source install for Python", p.Install)
			}

			mounted := mustRenderDockerfileWithSource(t, p, false)
			if strings.Contains(mounted, "COPY --chown=10001:10001 . /app") {
				t.Errorf("source-mounted render must omit the source COPY:\n%s", mounted)
			}
			mountedTool := strings.Index(mounted, "COPY --from=")
			mountedInstall := substringIndexes(mounted, "uv pip install --system")
			mountedSetup := strings.Index(mounted, "RUN groupadd")
			if mountedTool < 0 || mountedSetup < 0 || len(mountedInstall) != tc.wantInstalls {
				t.Fatalf("source-mounted render missing expected instructions:\n%s", mounted)
			}
			for _, idx := range mountedInstall {
				if !(mountedTool < idx && idx < mountedSetup) {
					t.Errorf("source-mounted managed install must keep the historical position "+
						"between the tool (%d) and the user setup (%d), got %d:\n%s",
						mountedTool, mountedSetup, idx, mounted)
				}
			}
		})
	}
}

// TestRenderNodeSplitsPrivateInstallAndAPILinkAroundBakedSource renders the
// REAL Node engine plan for a baked invocation image. The staged private OTel
// manifest and the frozen private-project install must run before the source
// COPY (so a source-only edit keeps them cached), while the /app API link must
// run after it (so a vendored node_modules in the source cannot win).
func TestRenderNodeSplitsPrivateInstallAndAPILinkAroundBakedSource(t *testing.T) {
	spec, err := lookup("nodejs24.x")
	if err != nil {
		t.Fatalf("lookup nodejs24.x: %v", err)
	}
	dir := t.TempDir()
	writeHandlerSource(t, dir, "handler.js", "export function run(event, context) {}\n")

	p, err := (node.Engine{}).Plan(spec, dir, []string{"handler"})
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	p.TargetArch = arch
	p.CacheNamespace = "test-cache-namespace"
	df := mustRenderDockerfile(t, p)

	setupIdx := strings.Index(df, "RUN addgroup")
	otelFileIdx := strings.Index(df, "COPY --chown=10001:10001 relay/otel/package.json")
	privateInstallIdx := strings.Index(df, "pnpm install -C /relay/otel")
	sourceIdx := strings.Index(df, "COPY --chown=10001:10001 . /app")
	bootstrapIdx := strings.Index(df, "COPY --chown=10001:10001 relay/bootstrap.mjs")
	apiLinkIdx := strings.Index(df, "mkdir -p /app/node_modules/@opentelemetry")
	if setupIdx < 0 || otelFileIdx < 0 || privateInstallIdx < 0 ||
		sourceIdx < 0 || bootstrapIdx < 0 || apiLinkIdx < 0 {
		t.Fatalf("rendered dockerfile missing expected instructions:\n%s", df)
	}
	if !(setupIdx < otelFileIdx &&
		otelFileIdx < privateInstallIdx &&
		privateInstallIdx < sourceIdx &&
		sourceIdx < bootstrapIdx &&
		bootstrapIdx < apiLinkIdx) {
		t.Errorf("expected order setup (%d) < otel file (%d) < private install (%d) < "+
			"source (%d) < plan files (%d) < API link (%d):\n%s",
			setupIdx, otelFileIdx, privateInstallIdx, sourceIdx, bootstrapIdx, apiLinkIdx, df)
	}

	linkLine := lineAt(df, apiLinkIdx)
	if !strings.Contains(linkLine,
		"ln -s /relay/otel/node_modules/@opentelemetry/api /app/node_modules/@opentelemetry/api") {
		t.Errorf("API link RUN missing the exact symlink step:\n%s", linkLine)
	}
	installLine := lineAt(df, privateInstallIdx)
	if strings.Contains(installLine, "ln -s ") {
		t.Errorf("private install runs before the source COPY and must not carry the API link:\n%s",
			installLine)
	}
	// The private install invokes pnpm: it is a declared tool command and must
	// carry the read-only toolchain mount with pnpm on PATH.
	if !strings.Contains(installLine, "--mount=type=bind,from="+toolchainStagePrefix) ||
		!strings.Contains(installLine, "PATH="+plan.ToolchainMountDir+":$PATH") {
		t.Errorf("private OTel install must run with the toolchain mount:\n%s", installLine)
	}
	// The API link is plain ln -s: it must NOT be mounted or wrapped, even
	// though the same plan declares tools.
	if strings.Contains(linkLine, "--mount=type=bind") ||
		strings.Contains(linkLine, "PATH="+plan.ToolchainMountDir) {
		t.Errorf("the tool-free API link must keep its plain RUN form:\n%s", linkLine)
	}
}

// TestRenderNodeTypeScriptCompileRunsAfterBakedSource renders the REAL Node
// engine plan for a baked TypeScript app: the combined esbuild install/compile
// RUN reads the copied source, so it must land after the source COPY and after
// the API link, never in the source-independent phase. The source-mounted
// render keeps the historical combined install command on one RUN and persists
// esbuild at its image path, with no source COPY.
func TestRenderNodeTypeScriptCompileRunsAfterBakedSource(t *testing.T) {
	spec, err := lookup("nodejs24.x")
	if err != nil {
		t.Fatalf("lookup nodejs24.x: %v", err)
	}
	dir := t.TempDir()
	writeHandlerSource(t, dir, "handler.ts", "export function run(event, context) {}\n")

	p, err := (node.Engine{}).Plan(spec, dir, []string{"handler"})
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	p.TargetArch = arch
	p.CacheNamespace = "test-cache-namespace"
	df := mustRenderDockerfile(t, p)

	sourceIdx := strings.Index(df, "COPY --chown=10001:10001 . /app")
	apiLinkIdx := strings.Index(df, "mkdir -p /app/node_modules/@opentelemetry")
	esbuildIdx := strings.Index(df, "pnpm add -C /tmp/relay-esbuild")
	privateInstallIdx := strings.Index(df, "pnpm install -C /relay/otel")
	if sourceIdx < 0 || apiLinkIdx < 0 || esbuildIdx < 0 || privateInstallIdx < 0 {
		t.Fatalf("rendered dockerfile missing expected instructions:\n%s", df)
	}
	if !(privateInstallIdx < sourceIdx && sourceIdx < apiLinkIdx && apiLinkIdx < esbuildIdx) {
		t.Errorf("expected order private install (%d) < source (%d) < API link (%d) < esbuild (%d):\n%s",
			privateInstallIdx, sourceIdx, apiLinkIdx, esbuildIdx, df)
	}
	// The combined esbuild install/compile invokes pnpm, so its RUN carries the
	// read-only toolchain mount; the plain API link between source and esbuild
	// must not.
	esbuildLine := lineAt(df, esbuildIdx)
	if !strings.Contains(esbuildLine, "--mount=type=bind,from="+toolchainStagePrefix) ||
		!strings.Contains(esbuildLine, "PATH="+plan.ToolchainMountDir+":$PATH") {
		t.Errorf("esbuild compile RUN must run with the toolchain mount:\n%s", esbuildLine)
	}
	apiLinkLine := lineAt(df, apiLinkIdx)
	if strings.Contains(apiLinkLine, "--mount=type=bind") {
		t.Errorf("the tool-free API link must keep its plain RUN form:\n%s", apiLinkLine)
	}

	mountedSpec := spec
	mountedSpec.SourceMounted = true
	mounted, err := (node.Engine{}).Plan(mountedSpec, dir, []string{"handler"})
	if err != nil {
		t.Fatalf("mounted plan: %v", err)
	}
	mounted.TargetArch = arch
	mounted.CacheNamespace = "test-cache-namespace"
	mdf := mustRenderDockerfileWithSource(t, mounted, false)
	if strings.Contains(mdf, "COPY --chown=10001:10001 . /app") {
		t.Errorf("source-mounted render must omit the source COPY:\n%s", mdf)
	}
	combinedIdx := strings.Index(mdf, "pnpm install -C /relay/otel")
	if combinedIdx < 0 {
		t.Fatalf("source-mounted render missing the managed install RUN:\n%s", mdf)
	}
	combinedLine := lineAt(mdf, combinedIdx)
	if !strings.Contains(combinedLine, "ln -s /relay/otel/node_modules/@opentelemetry/api") {
		t.Errorf("source-mounted install must keep the historical combined install+link RUN:\n%s",
			combinedLine)
	}
	// The combined command invokes pnpm (install half), so the source-mounted
	// form mounts the toolchain even though it also contains the link step.
	if !strings.Contains(combinedLine, "--mount=type=bind,from="+toolchainStagePrefix) ||
		!strings.Contains(combinedLine, "PATH="+plan.ToolchainMountDir+":$PATH") {
		t.Errorf("source-mounted combined install must run with the toolchain mount:\n%s", combinedLine)
	}
	persistedEsbuildIdx := strings.Index(mdf, "pnpm add -C /relay/esbuild")
	mountedSetupIdx := strings.Index(mdf, "RUN addgroup")
	if persistedEsbuildIdx < 0 || mountedSetupIdx < 0 {
		t.Fatalf("source-mounted render missing esbuild/user-setup instructions:\n%s", mdf)
	}
	if !(combinedIdx < persistedEsbuildIdx && persistedEsbuildIdx < mountedSetupIdx) {
		t.Errorf("expected order combined install (%d) < persisted esbuild (%d) < user setup (%d):\n%s",
			combinedIdx, persistedEsbuildIdx, mountedSetupIdx, mdf)
	}
	// The persisted esbuild install also invokes pnpm: mounted like the rest.
	mountedEsbuildLine := lineAt(mdf, persistedEsbuildIdx)
	if !strings.Contains(mountedEsbuildLine, "--mount=type=bind,from="+toolchainStagePrefix) {
		t.Errorf("persisted esbuild install must run with the toolchain mount:\n%s", mountedEsbuildLine)
	}
}

// lineAt returns the single rendered line containing byte offset idx.
func lineAt(df string, idx int) string {
	start := strings.LastIndex(df[:idx], "\n") + 1
	end := strings.Index(df[idx:], "\n")
	if end < 0 {
		return df[start:]
	}
	return df[start : idx+end]
}

// pnpmMountFlag renders the expected scoped cache-mount flag for one pnpm
// cache role: id base + app cache namespace + target architecture, exactly as
// the renderer scopes it.
func pnpmMountFlag(spec plan.Spec, role, target, ns string) string {
	return " --mount=type=cache,id=" + spec.CacheIDBase(role) + "-" + ns +
		"-" + arch + ",target=" + target + ",sharing=locked"
}

// TestRenderNodePnpmRunsCarryStoreAndCacheMounts pins the pnpm cache-mount
// rendering for real Node plans: every install-list RUN carries BOTH locked
// mounts — the store and the package (metadata) cache — scoped by the app
// cache namespace and the target architecture, and every pnpm invocation pins
// --config.cache-dir onto its mount so registry metadata can never commit to a
// layer. The user setup stays mount-free, and Python plans never gain a pnpm
// mount. The dependency-shaped plan carries the deps-role ids.
func TestRenderNodePnpmRunsCarryStoreAndCacheMounts(t *testing.T) {
	spec, err := lookup("nodejs24.x")
	if err != nil {
		t.Fatalf("lookup nodejs24.x: %v", err)
	}
	const ns = "test-cache-namespace"
	storeTarget := "/tmp/relay-pnpm-store"
	cacheTarget := "/tmp/relay-pnpm-cache"
	installStoreFlag := pnpmMountFlag(spec, "install", storeTarget, ns)
	installCacheFlag := pnpmMountFlag(spec, "install-cache", cacheTarget, ns)

	// Every command of an install list carries the scoped flags (cache mounts
	// are list-wide, performance-only); pnpm commands additionally pin the
	// relocated cache dir in their argv.
	assertInstallRun := func(t *testing.T, df, needle string) string {
		t.Helper()
		idx := strings.Index(df, needle)
		if idx < 0 {
			t.Fatalf("rendered Dockerfile missing %q:\n%s", needle, df)
		}
		line := lineAt(df, idx)
		for _, want := range []string{installStoreFlag, installCacheFlag} {
			if !strings.Contains(line, want) {
				t.Errorf("RUN %q missing mount flag %q:\n%s", needle, want, line)
			}
		}
		return line
	}

	t.Run("baked TypeScript image", func(t *testing.T) {
		dir := t.TempDir()
		writeHandlerSource(t, dir, "handler.ts", "export function run(event, context) {}\n")

		p, err := (node.Engine{}).Plan(spec, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		p.TargetArch = arch
		p.CacheNamespace = ns
		df := mustRenderDockerfile(t, p)

		privateInstall := assertInstallRun(t, df, "pnpm install -C /relay/otel")
		if !strings.Contains(privateInstall, "--config.cache-dir="+cacheTarget) {
			t.Errorf("private OTel install must pin the package cache dir: %s", privateInstall)
		}
		esbuild := assertInstallRun(t, df, "pnpm add -C /tmp/relay-esbuild")
		if !strings.Contains(esbuild, "--config.cache-dir="+cacheTarget) {
			t.Errorf("esbuild install must pin the package cache dir: %s", esbuild)
		}
		// The pnpm mounts ride every install-list RUN (store-args and plain
		// link alike) — one occurrence per command — and nowhere else.
		if want := len(p.BeforeSourceInstall) + len(p.Install); strings.Count(df, "target="+cacheTarget) != want {
			t.Errorf("package-cache mount occurrences = %d, want one per install command (%d):\n%s",
				strings.Count(df, "target="+cacheTarget), want, df)
		}
		// User setup never carries a cache mount.
		setupIdx := strings.Index(df, "RUN addgroup")
		if setupIdx < 0 {
			t.Fatalf("rendered Dockerfile missing user setup:\n%s", df)
		}
		if setupLine := lineAt(df, setupIdx); strings.Contains(setupLine, "--mount=type=cache") {
			t.Errorf("user setup must not carry cache mounts: %s", setupLine)
		}
	})

	t.Run("source-mounted TypeScript image", func(t *testing.T) {
		dir := t.TempDir()
		writeHandlerSource(t, dir, "handler.ts", "export function run(event, context) {}\n")
		mounted := spec
		mounted.SourceMounted = true

		p, err := (node.Engine{}).Plan(mounted, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		p.TargetArch = arch
		p.CacheNamespace = ns
		df := mustRenderDockerfileWithSource(t, p, false)

		combined := assertInstallRun(t, df, "pnpm install -C /relay/otel")
		if !strings.Contains(combined, "--config.cache-dir="+cacheTarget) {
			t.Errorf("combined install must pin the package cache dir: %s", combined)
		}
		persisted := assertInstallRun(t, df, "pnpm add -C /relay/esbuild")
		if !strings.Contains(persisted, "--config.cache-dir="+cacheTarget) {
			t.Errorf("persisted esbuild install must pin the package cache dir: %s", persisted)
		}
	})

	t.Run("dependency install carries deps-role ids", func(t *testing.T) {
		install := "pnpm install --prod --frozen-lockfile --config.dangerouslyAllowAllBuilds=true" +
			" --store-dir " + storeTarget + " --config.cache-dir=" + cacheTarget +
			" --package-import-method=copy"
		depPlan := plan.BuildPlan{
			BaseImage:          spec.BaseImage,
			ToolchainBaseImage: spec.BaseImage,
			WorkDir:            "/app",
			TargetArch:         arch,
			CacheNamespace:     ns,
			RuntimeTools:       spec.RuntimeTools,
			ToolCommands:       []string{install},
			Install:            []string{install},
			InstallCacheMounts: []plan.CacheMount{
				{ID: spec.CacheIDBase("deps"), Target: storeTarget, Sharing: "locked"},
				{ID: spec.CacheIDBase("deps-cache"), Target: cacheTarget, Sharing: "locked"},
			},
		}
		df := mustRenderDockerfile(t, depPlan)
		idx := strings.Index(df, install)
		if idx < 0 {
			t.Fatalf("dependency Dockerfile missing its install:\n%s", df)
		}
		line := lineAt(df, idx)
		for _, want := range []string{
			pnpmMountFlag(spec, "deps", storeTarget, ns),
			pnpmMountFlag(spec, "deps-cache", cacheTarget, ns),
			"--config.cache-dir=" + cacheTarget,
		} {
			if !strings.Contains(line, want) {
				t.Errorf("dependency install line missing %q:\n%s", want, line)
			}
		}
		if strings.Contains(df, pnpmMountFlag(spec, "install", storeTarget, ns)) {
			t.Errorf("dependency image must not carry install-role cache ids:\n%s", df)
		}
	})

	t.Run("Python plans never gain pnpm mounts", func(t *testing.T) {
		pySpec, err := lookup("python3.14")
		if err != nil {
			t.Fatalf("lookup python3.14: %v", err)
		}
		p, err := (python.Engine{}).Plan(pySpec, t.TempDir(), []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		p.TargetArch = arch
		p.CacheNamespace = ns
		df := mustRenderDockerfile(t, p)
		if strings.Contains(df, "relay-pnpm") || strings.Contains(df, cacheTarget) {
			t.Errorf("Python plan rendered pnpm cache mounts:\n%s", df)
		}
	})
}
