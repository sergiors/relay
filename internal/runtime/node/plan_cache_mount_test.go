//go:build !integration && !e2e

package node

import (
	"strings"
	"testing"

	"relay/internal/runtime/plan"
)

// planCommands returns every build-time shell command of a plan, dependency
// layer included, so store-flag assertions see the full set.
func planCommands(p plan.BuildPlan, deps plan.Deps) []string {
	commands := make([]string, 0,
		len(p.BeforeSourceInstall)+len(p.Install)+1)
	commands = append(commands, p.BeforeSourceInstall...)
	commands = append(commands, p.Install...)
	if !deps.IsZero() {
		commands = append(commands, deps.Install)
	}
	return commands
}

// TestPlanManagedInstallsCarryRoleDistinctStoreCacheMounts pins the pnpm store
// cache mounts every Node plan declares: the app image's managed installs mount
// the store under the "install" role id and a dependency layer under the "deps"
// role id of the same runtime compatibility base — same target, never the same
// id — so an app's dependency store and its managed-install stores stay
// distinct BuildKit caches.
func TestPlanManagedInstallsCarryRoleDistinctStoreCacheMounts(t *testing.T) {
	spec := specByName(t, "nodejs24.x")

	t.Run("without dependencies", func(t *testing.T) {
		dir := t.TempDir()
		writeSource(t, dir, "handler.js", "export function run(event, context) {}\n")

		p, err := Engine{}.Plan(spec, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		want := []plan.CacheMount{{
			ID:      spec.CacheIDBase("install"),
			Target:  pnpmStoreDir,
			Sharing: "locked",
		}}
		if len(p.InstallCacheMounts) != 1 || p.InstallCacheMounts[0] != want[0] {
			t.Errorf("InstallCacheMounts = %+v, want %+v", p.InstallCacheMounts, want)
		}
		if !p.Deps.IsZero() {
			t.Errorf("Deps = %+v, want zero without manifests", p.Deps)
		}
	})

	t.Run("with a dependency layer", func(t *testing.T) {
		dir := t.TempDir()
		writeSource(t, dir, "handler.js", "export function run(event, context) {}\n")
		writeSource(t, dir, pnpmLockFileFixture, lockFixtureContent())
		writeSource(t, dir, "package.json", `{"type":"module"}`)

		p, err := Engine{}.Plan(spec, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		if p.Deps.IsZero() {
			t.Fatal("Deps is zero although a pnpm lock is committed")
		}
		wantDeps := []plan.CacheMount{{
			ID:      spec.CacheIDBase("deps"),
			Target:  pnpmStoreDir,
			Sharing: "locked",
		}}
		if len(p.Deps.CacheMounts) != 1 || p.Deps.CacheMounts[0] != wantDeps[0] {
			t.Errorf("Deps.CacheMounts = %+v, want %+v", p.Deps.CacheMounts, wantDeps)
		}
		if len(p.InstallCacheMounts) != 1 {
			t.Fatalf("InstallCacheMounts = %+v, want one managed-install mount",
				p.InstallCacheMounts)
		}
		if p.InstallCacheMounts[0].ID == p.Deps.CacheMounts[0].ID {
			t.Errorf("dep and managed-install roles share the cache id %q",
				p.InstallCacheMounts[0].ID)
		}
		if p.InstallCacheMounts[0].Target != p.Deps.CacheMounts[0].Target {
			t.Errorf("roles mount different targets: %q vs %q",
				p.InstallCacheMounts[0].Target, p.Deps.CacheMounts[0].Target)
		}
		for _, mount := range append(p.InstallCacheMounts, p.Deps.CacheMounts...) {
			if err := mount.Validate(); err != nil {
				t.Errorf("declared mount %+v is not renderable: %v", mount, err)
			}
		}
	})
}

// pnpmLockFileFixture/lockFixtureContent name the minimal committed pnpm lock
// the dependency layer requires (content beyond the lockfile version is never
// read at plan time).
const pnpmLockFileFixture = "pnpm-lock.yaml"

func lockFixtureContent() string { return "lockfileVersion: '9.0'\n" }

// TestPlanStoreInvocationsImportByCopyAndNeverDeleteStore pins the persistent
// store contract across every plan shape: each command that writes to the pnpm
// store imports entries with --package-import-method=copy (node_modules and the
// cache mount are different filesystems, so hardlinks would dangle once the
// mount unmounts), and NO plan ever deletes the store directory — only the
// ephemeral esbuild tooling is removed, while the HOT_RELOAD source-mounted
// plan keeps even that.
func TestPlanStoreInvocationsImportByCopyAndNeverDeleteStore(t *testing.T) {
	spec := specByName(t, "nodejs24.x")
	mounted := spec
	mounted.SourceMounted = true

	writeJSApp := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		writeSource(t, dir, "handler.js", "export function run(event, context) {}\n")
		return dir
	}
	writeTSApp := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		writeSource(t, dir, "src/order.ts", "export function handler(e, context) {}\n")
		return dir
	}

	tests := []struct {
		name      string
		spec      plan.Spec
		dir       func(t *testing.T) string
		handlers  []string
		wantStrip string
	}{
		{
			name:     "baked invocation image",
			spec:     spec,
			dir:      writeJSApp,
			handlers: []string{"handler"},
		},
		{
			name: "baked service-only image",
			spec: spec,
			dir:  writeJSApp,
		},
		{
			name:     "source-mounted invocation image",
			spec:     mounted,
			dir:      writeJSApp,
			handlers: []string{"handler"},
		},
		{
			name:      "baked TypeScript image strips the esbuild tooling",
			spec:      spec,
			dir:       writeTSApp,
			handlers:  []string{"src.order"},
			wantStrip: "rm -rf /tmp/relay-esbuild",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Engine{}.Plan(tc.spec, tc.dir(t), tc.handlers)
			if err != nil {
				t.Fatalf("plan: %v", err)
			}

			sawStoreUse := false
			for _, cmd := range planCommands(p, p.Deps) {
				if !strings.Contains(cmd, "--store-dir "+pnpmStoreDir) {
					continue
				}
				sawStoreUse = true
				if !strings.Contains(cmd, "--package-import-method=copy") {
					t.Errorf("store invocation must import by copy:\n%s", cmd)
				}
				if strings.Contains(cmd, "rm -rf "+pnpmStoreDir) {
					t.Errorf("store invocation must not delete the persisted store:\n%s", cmd)
				}
			}
			if !sawStoreUse {
				t.Fatal("no plan command writes to the pnpm store; " +
					"the fixture no longer exercises the cache mount")
			}

			for _, cmd := range planCommands(p, p.Deps) {
				if strings.Contains(cmd, "rm -rf "+pnpmStoreDir) {
					t.Errorf("plan command deletes the persisted store:\n%s", cmd)
				}
			}

			if tc.wantStrip != "" {
				var found bool
				for _, cmd := range planCommands(p, p.Deps) {
					if strings.Contains(cmd, tc.wantStrip) {
						found = true
					}
				}
				if !found {
					t.Errorf("plan must still strip the ephemeral tooling %q",
						tc.wantStrip)
				}
			}
		})
	}
}
