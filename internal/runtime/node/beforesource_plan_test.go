//go:build !integration && !e2e

package node

import (
	"strings"
	"testing"
)

// TestPlanBakedSplitsManagedInstallPhases pins the phase partition a baked
// image relies on: the source-independent private-project install (plus the
// staged manifest and lock) belongs to BeforeSourceInstall, while the /app API
// link is the ONLY managed command left in Install so it runs after the source
// COPY. A regression that recombines them would either redownload the managed
// tree on every source edit or let a vendored node_modules win the link.
func TestPlanBakedSplitsManagedInstallPhases(t *testing.T) {
	spec := specByName(t, "nodejs24.x")

	t.Run("invocation image", func(t *testing.T) {
		dir := t.TempDir()
		writeSource(t, dir, "handler.js", "export function run(event, context) {}\n")

		p, err := Engine{}.Plan(spec, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}

		if len(p.BeforeSourceInstall) != 1 || p.BeforeSourceInstall[0] != otelInvocationInstall {
			t.Errorf("BeforeSourceInstall = %v, want exactly [%q]",
				p.BeforeSourceInstall, otelInvocationInstall)
		}
		if strings.Contains(p.BeforeSourceInstall[0], "ln -s ") {
			t.Errorf("the API link must never run before the source COPY:\n%s",
				p.BeforeSourceInstall[0])
		}
		if len(p.Install) != 1 || p.Install[0] != otelAPILink {
			t.Errorf("Install = %v, want exactly [%q] after the source COPY",
				p.Install, otelAPILink)
		}
		if strings.Contains(p.Install[0], "--frozen-lockfile") ||
			strings.Contains(p.Install[0], "pnpm install") {
			t.Errorf("the private tree install must never run after the source COPY:\n%s",
				p.Install[0])
		}

		var beforeSource, regular int
		for _, f := range p.Files {
			isOtel := strings.HasPrefix(f.Path, otelProjectDir+"/")
			switch {
			case isOtel && !f.BeforeSource:
				t.Errorf("private OTel file %s must be marked BeforeSource", f.Path)
			case !isOtel && f.BeforeSource:
				t.Errorf("file %s must stay source-dependent, got BeforeSource", f.Path)
			case isOtel:
				beforeSource++
			default:
				regular++
			}
		}
		if beforeSource != 2 {
			t.Errorf("BeforeSource files = %d, want the private manifest and lock (2)", beforeSource)
		}
		if regular == 0 {
			t.Error("expected regular source-dependent plan files (bootstrap, metadata)")
		}
	})

	t.Run("service-only image", func(t *testing.T) {
		p, err := Engine{}.Plan(spec, t.TempDir(), nil)
		if err != nil {
			t.Fatalf("plan: %v", err)
		}

		if len(p.BeforeSourceInstall) != 1 || p.BeforeSourceInstall[0] != otelInstall {
			t.Errorf("BeforeSourceInstall = %v, want exactly [%q]",
				p.BeforeSourceInstall, otelInstall)
		}
		if len(p.Install) != 1 || p.Install[0] != otelAPILink {
			t.Errorf("Install = %v, want exactly [%q] after the source COPY",
				p.Install, otelAPILink)
		}
		for _, f := range p.Files {
			if f.BeforeSource {
				t.Errorf("service-only image stages no private OTel tree; file %s must not be BeforeSource",
					f.Path)
			}
		}
	})
}

// TestPlanTypeScriptCompileStaysPostSource pins that the combined esbuild
// install/compile RUN — which reads the copied handler sources — stays in
// Install for a baked image: the source-independent phase keeps only the frozen
// private-tree install. Under HOT_RELOAD the same plan persists esbuild in
// Install and keeps the historical combined install command, with nothing left
// in BeforeSourceInstall.
func TestPlanTypeScriptCompileStaysPostSource(t *testing.T) {
	spec := specByName(t, "nodejs24.x")
	dir := t.TempDir()
	writeSource(t, dir, "handler.ts", "export function run(event, context) {}\n")

	t.Run("baked", func(t *testing.T) {
		p, err := Engine{}.Plan(spec, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}

		if len(p.BeforeSourceInstall) != 1 || p.BeforeSourceInstall[0] != otelInvocationInstall {
			t.Fatalf("BeforeSourceInstall = %v, want only the source-independent private install",
				p.BeforeSourceInstall)
		}
		if strings.Contains(p.BeforeSourceInstall[0], esbuildPrefix) ||
			strings.Contains(p.BeforeSourceInstall[0], "esbuild@") {
			t.Errorf("TypeScript compile must not run before the source COPY:\n%s",
				p.BeforeSourceInstall[0])
		}
		if len(p.Install) != 2 {
			t.Fatalf("Install = %v, want the API link then the esbuild compile", p.Install)
		}
		if p.Install[0] != otelAPILink {
			t.Errorf("Install[0] = %q, want the post-source API link %q", p.Install[0], otelAPILink)
		}
		if !strings.Contains(p.Install[1], esbuildPrefix) ||
			!strings.Contains(p.Install[1], "esbuild@") {
			t.Errorf("Install[1] = %q, want the esbuild install/compile RUN", p.Install[1])
		}
	})

	t.Run("source-mounted", func(t *testing.T) {
		mountedSpec := spec
		mountedSpec.SourceMounted = true
		p, err := Engine{}.Plan(mountedSpec, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("mounted plan: %v", err)
		}

		if len(p.BeforeSourceInstall) != 0 {
			t.Errorf("BeforeSourceInstall = %v, want none for a source-mounted plan",
				p.BeforeSourceInstall)
		}
		if len(p.Install) != 2 {
			t.Fatalf("Install = %v, want the combined install then the persisted esbuild", p.Install)
		}
		if p.Install[0] != otelInvocationInstallWithAPILink {
			t.Errorf("Install[0] = %q, want the historical combined command %q",
				p.Install[0], otelInvocationInstallWithAPILink)
		}
		if !strings.Contains(p.Install[1], mountedEsbuildPrefix) {
			t.Errorf("Install[1] = %q, want esbuild persisted at %s", p.Install[1], mountedEsbuildPrefix)
		}
	})
}

// TestPlanSourceMountedKeepsCombinedHistoricalInstall pins the HOT_RELOAD
// contract byte-for-byte: with no source COPY to protect, the managed install
// stays the historical single combined RUN (private install + API link + store
// cleanup), and nothing moves into BeforeSourceInstall — so the rendered image
// identity of a source-mounted plan is unchanged by the phase split.
func TestPlanSourceMountedKeepsCombinedHistoricalInstall(t *testing.T) {
	spec := specByName(t, "nodejs24.x")
	mountedSpec := spec
	mountedSpec.SourceMounted = true

	t.Run("invocation image", func(t *testing.T) {
		dir := t.TempDir()
		writeSource(t, dir, "handler.js", "export function run(event, context) {}\n")

		p, err := Engine{}.Plan(mountedSpec, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		if len(p.BeforeSourceInstall) != 0 {
			t.Errorf("BeforeSourceInstall = %v, want none for a source-mounted plan",
				p.BeforeSourceInstall)
		}
		if len(p.Install) != 2 || p.Install[0] != otelInvocationInstallWithAPILink {
			t.Errorf("Install = %v, want the historical combined command first [%q], then the persisted esbuild",
				p.Install, otelInvocationInstallWithAPILink)
		}
		if !strings.Contains(p.Install[1], mountedEsbuildPrefix) {
			t.Errorf("Install[1] = %q, want esbuild persisted at %s", p.Install[1], mountedEsbuildPrefix)
		}
	})

	t.Run("service-only image", func(t *testing.T) {
		p, err := Engine{}.Plan(mountedSpec, t.TempDir(), nil)
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		if len(p.BeforeSourceInstall) != 0 {
			t.Errorf("BeforeSourceInstall = %v, want none for a source-mounted plan",
				p.BeforeSourceInstall)
		}
		if len(p.Install) != 2 || p.Install[0] != otelInstallWithAPILink {
			t.Errorf("Install = %v, want the historical combined command first [%q], then the persisted esbuild",
				p.Install, otelInstallWithAPILink)
		}
		if !strings.Contains(p.Install[1], mountedEsbuildPrefix) {
			t.Errorf("Install[1] = %q, want esbuild persisted at %s", p.Install[1], mountedEsbuildPrefix)
		}
	})
}
