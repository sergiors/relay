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

// pnpmRoleMounts returns the exact cache mounts one build role declares: the
// content-addressable store under the role's base id and the package cache
// (registry metadata / verification results) under the distinct role+"-cache"
// id — both locked, never sharing an id or a target across caches.
func pnpmRoleMounts(spec plan.Spec, role string) []plan.CacheMount {
	return []plan.CacheMount{
		{ID: spec.CacheIDBase(role), Target: pnpmStoreDir, Sharing: "locked"},
		{ID: spec.CacheIDBase(role + "-cache"), Target: pnpmCacheDir, Sharing: "locked"},
	}
}

// TestPlanManagedInstallsCarryRoleDistinctStoreCacheMounts pins the pnpm cache
// cache mounts every Node plan declares: each pnpm-consuming build role mounts
// BOTH the store and the package cache (the metadata cache would otherwise
// commit ~5.6MB into the workload layer on a baked TypeScript build), under
// distinct id bases so a store can never be reused as metadata or vice versa.
// The app image's managed installs use the "install" role and a dependency
// layer the "deps" role, so an app's dependency caches and its managed-install
// caches stay distinct BuildKit caches.
func TestPlanManagedInstallsCarryRoleDistinctStoreCacheMounts(t *testing.T) {
	spec := specByName(t, "nodejs24.x")

	t.Run("without dependencies", func(t *testing.T) {
		dir := t.TempDir()
		writeSource(t, dir, "handler.js", "export function run(event, context) {}\n")

		p, err := Engine{}.Plan(spec, dir, []string{"handler"})
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		want := pnpmRoleMounts(spec, "install")
		if len(p.InstallCacheMounts) != 2 || p.InstallCacheMounts[0] != want[0] ||
			p.InstallCacheMounts[1] != want[1] {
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
		wantDeps := pnpmRoleMounts(spec, "deps")
		if len(p.Deps.CacheMounts) != 2 || p.Deps.CacheMounts[0] != wantDeps[0] ||
			p.Deps.CacheMounts[1] != wantDeps[1] {
			t.Errorf("Deps.CacheMounts = %+v, want %+v", p.Deps.CacheMounts, wantDeps)
		}
		wantInstall := pnpmRoleMounts(spec, "install")
		if len(p.InstallCacheMounts) != 2 {
			t.Fatalf("InstallCacheMounts = %+v, want the store and package-cache mounts",
				p.InstallCacheMounts)
		}
		for i := range wantInstall {
			if p.InstallCacheMounts[i] != wantInstall[i] {
				t.Errorf("InstallCacheMounts[%d] = %+v, want %+v",
					i, p.InstallCacheMounts[i], wantInstall[i])
			}
		}
		// Both roles pair the same two targets under role-distinct ids, and
		// within one list the targets never repeat (the renderer rejects
		// duplicate targets).
		for i := range p.InstallCacheMounts {
			if p.InstallCacheMounts[i].ID == p.Deps.CacheMounts[i].ID {
				t.Errorf("dep and managed-install roles share the cache id %q",
					p.InstallCacheMounts[i].ID)
			}
			if p.InstallCacheMounts[i].Target != p.Deps.CacheMounts[i].Target {
				t.Errorf("roles mount different targets at %d: %q vs %q",
					i, p.InstallCacheMounts[i].Target, p.Deps.CacheMounts[i].Target)
			}
		}
		for _, mount := range append(p.InstallCacheMounts, p.Deps.CacheMounts...) {
			if err := mount.Validate(); err != nil {
				t.Errorf("declared mount %+v is not renderable: %v", mount, err)
			}
		}
		if p.InstallCacheMounts[0].Target == p.InstallCacheMounts[1].Target {
			t.Errorf("store and package cache share target %q",
				p.InstallCacheMounts[0].Target)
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
				// The package cache (registry metadata) is relocated onto its
				// own mount too: --store-dir alone does not move it, and an
				// unmoved cache would commit into the workload layer.
				if !strings.Contains(cmd, "--config.cache-dir="+pnpmCacheDir) {
					t.Errorf("store invocation must pin the package cache dir:\n%s", cmd)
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
