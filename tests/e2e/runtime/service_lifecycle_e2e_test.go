//go:build e2e && !relayincontainer

package runtime_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

func TestIntegrationServiceImageRetirement(t *testing.T) {
	cli := testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	// Clean up containers and images this test creates.
	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		// Scope cleanup to this test's app (see the python service test).
		_, _ = m.RemoveAppServiceContainers(cc, "svc-retire")
		cleanupImagePrefixes(cli, "relay-app-svc-retire:", "relay-app-svc-other:")()
	})

	// fn1 with v1 source.
	dir1 := t.TempDir()
	writeFile(t, dir1, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir1, "index.js", "export function hi(e, context){ console.log('v1'); }\n")
	// SIGTERM handler so the daemon's stop is prompt (node as PID 1 ignores the
	// default SIGTERM action; without this every stop pays the full 10s grace).
	writeFile(t, dir1, "service.js", "process.on('SIGTERM', () => process.exit(0));\nsetInterval(() => {}, 1 << 30);\n")
	fn1 := app.App{Name: "svc-retire", Dir: dir1, Template: &app.Template{Runtime: "nodejs24.x"}}

	// Build v1, get its image ref. Reuse the test's single Manager for every
	// Prepare (mPrepare would spin a fresh client+manager per call): the
	// prepares are independent image builds, not independent daemons.
	p1, err := m.Prepare(ctx, fn1)
	if err != nil {
		t.Fatalf("prepare v1: %v", err)
	}
	v1Ref := p1.Image

	// Start ONE replica of v1 (running, references v1Ref).
	svc1, err := m.StartService(ctx, ServiceSpec{
		App:       "svc-retire",
		Name:      "svc",
		SourceRef: "service.js", Port: 3000,
		Image: v1Ref, Entry: []string{"node", "/app/service.js"}, Env: []string{"PORT=3000"},
	}, 0)
	if err != nil {
		t.Fatalf("start v1 replica: %v", err)
	}
	// Wait for it to be running.
	waitForContainerRunning(t, ctx, cli, svc1)

	// Now create a SECOND fingerprint v2 (touch a file) and build it -> new image.
	writeFile(t, dir1, "index.js", "export function hi(e, context){ console.log('v2'); }\n")
	p2, err := m.Prepare(ctx, fn1)
	if err != nil {
		t.Fatalf("prepare v2: %v", err)
	}
	v2Ref := p2.Image
	if v1Ref == v2Ref {
		t.Fatalf("v1 and v2 refs must differ, both %s", v1Ref)
	}

	// Stop the v1 replica (so nothing references v1Ref anymore).
	if _, err := m.RemoveAppServiceContainers(ctx, "svc-retire"); err != nil {
		t.Fatalf("remove function containers: %v", err)
	}

	// p1/p2 are direct (unpublished) Prepare handles; in production the registry
	// publication owns these leases and releases them on supersede. Release them
	// here so the retirement below is governed by container references alone.
	p1.ReleaseLease()
	p2.ReleaseLease()

	// Retire with NO containers present -> v1 (and v2, since v2 isn't referenced
	// by any container either) gets removed. But v1 must be removed and v2 too
	// if unreferenced. To assert "never remove an image a running service
	// depends on", start a NEW replica of v2 and retire -> v2 kept, v1 removed.
	// Re-start v2 replica so it references v2Ref.
	svc2, err := m.StartService(ctx, ServiceSpec{
		App:       "svc-retire",
		Name:      "svc",
		SourceRef: "service.js", Port: 3000,
		Image: v2Ref, Entry: []string{"node", "/app/service.js"}, Env: []string{"PORT=3000"},
	}, 0)
	if err != nil {
		t.Fatalf("start v2 replica: %v", err)
	}
	waitForContainerRunning(t, ctx, cli, svc2)

	// Retire svc-retire's images. v2 is referenced by the running container -> kept.
	removed := retireAppImages(t, ctx, m, "svc-retire")
	// v1 is no longer referenced -> removed. v2 kept. (Other unreferenced v-refs:
	// none.) removed should be >= 1 (v1).
	if removed == 0 {
		t.Error("expected at least the unreferenced v1 image to be retired")
	}
	if !imageExistsInDaemon(cli, ctx, v2Ref) {
		t.Error("v2 (referenced by a running service container) must be kept, but was removed")
	}
	if imageExistsInDaemon(cli, ctx, v1Ref) {
		t.Error("v1 (no longer referenced) should have been removed, but still present")
	}

	// A second app's repo must be untouched. Build fn2 image.
	dir2 := t.TempDir()
	writeFile(t, dir2, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir2, "index.js", "export function hi(e, context){ console.log('other'); }\n")
	fn2 := app.App{Name: "svc-other", Dir: dir2, Template: &app.Template{Runtime: "nodejs24.x"}}
	pOther, err := m.Prepare(ctx, fn2)
	if err != nil {
		t.Fatalf("prepare other: %v", err)
	}
	if !imageExistsInDaemon(cli, ctx, pOther.Image) {
		t.Fatalf("other function image should exist")
	}
	// Retire fn1's images again (any unreferenced leftovers); fn2's must survive.
	retireAppImages(t, ctx, m, "svc-retire")
	if !imageExistsInDaemon(cli, ctx, pOther.Image) {
		t.Error("unrelated function's image must not be touched by retirement")
	}
}

// TestIntegrationImageRetirementWaitsForServiceContainers pins the NO-force,
// skip-not-delete behavior at the Manager level: while a relay-owned (service)
// container references an image, RemoveImage must refuse (ErrImageInUse) and the
// image must still exist; only after the container is gone does removal succeed.
// A forced remove would have succeeded while the container was up, so this test
// proves the removal is force-free by construction.
func TestIntegrationImageRetirementWaitsForServiceContainers(t *testing.T) {
	cli := testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		// Scope cleanup to this test's app (see the python service test).
		_, _ = m.RemoveAppServiceContainers(cc, "svc-wait")
		cleanupImagePrefixes(cli, "relay-app-svc-wait:")()
	})

	_, v1Ref := buildServiceHost(t, ctx, "svc-wait")
	if !imageExistsInDaemon(cli, ctx, v1Ref) {
		t.Fatalf("v1 image should exist after build")
	}

	// Start ONE replica of v1 (running, references v1Ref).
	if _, err := m.StartService(ctx, ServiceSpec{
		App:       "svc-wait",
		Name:      "svc",
		SourceRef: "app/service.js", Port: 3000,
		Image: v1Ref, Entry: []string{"node", "/app/app/service.js"}, Env: []string{"PORT=3000"},
	}, 0); err != nil {
		t.Fatalf("start v1 replica: %v", err)
	}
	waitForServiceRunning(t, ctx, m, "svc-wait")

	// The new method reports the image referenced; RemoveImage refuses.
	referenced, err := m.ImageReferencedByManagedContainer(ctx, v1Ref)
	if err != nil {
		t.Fatalf("ImageReferencedByManagedContainer: %v", err)
	}
	if !referenced {
		t.Fatal("ImageReferencedByManagedContainer should report the image referenced by the running service container")
	}
	if err := m.RemoveImage(ctx, v1Ref); err == nil || !errors.Is(err, ErrImageInUse) {
		t.Fatalf("RemoveImage while referenced: err = %v, want a wrapped ErrImageInUse", err)
	}
	if !imageExistsInDaemon(cli, ctx, v1Ref) {
		t.Fatalf("image must still exist after a refused (non-forced) removal")
	}

	// Stop this test's container and wait for it to be gone. Scope the stop and
	// the "gone" poll to svc-wait: a whole-daemon empty check would wait on
	// unrelated service containers this test does not own.
	if _, err := m.RemoveAppServiceContainers(ctx, "svc-wait"); err != nil {
		t.Fatalf("remove function service containers: %v", err)
	}
	pollUntil(ctx, 30*time.Second, func() bool {
		return countServiceContainers(t, ctx, m, "svc-wait") == 0
	})

	// Now the image is removable and gone.
	if err := m.RemoveImage(ctx, v1Ref); err != nil {
		t.Fatalf("RemoveImage after container gone: %v", err)
	}
	if imageExistsInDaemon(cli, ctx, v1Ref) {
		t.Fatalf("image should have been removed once no container references it")
	}
}
