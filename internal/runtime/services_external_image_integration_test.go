//go:build integration

// Package-local external-image service test: the local built image's source
// reference has no registry presence, so the test must suppress the remote
// pull-freshness check with Manager.recordPullCheck. There is no exported
// equivalent for that freshness state; the rest of the service lifecycle is
// covered black-box in tests/integration/runtime.
package runtime

import (
	"context"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

// TestIntegrationExternalImageService resolves an `image` source end to end
// against a real daemon: it inspects a locally present image, reports its
// content ID, and runs the image with its OWN entrypoint (no per-container
// override). The image it targets is a local function image the test already
// built, so the test needs no registry access; a recorded pull check suppresses
// the remote freshness check, exercising the inspect path.
func TestIntegrationExternalImageService(t *testing.T) {
	cli := testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		_, _ = m.RemoveAppServiceContainers(cc, "svc-external")
	})

	// Build a small app image to serve as the external reference.
	dir := t.TempDir()
	writeFile(t, dir, "index.js", "setInterval(() => {}, 1 << 30);\n")
	tmpl, err := app.ParseTemplate([]byte("runtime: nodejs24.x\nevents:\n  - handler: index.handler\n    pattern:\n      event_name: [INSERT]\n"))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	fn := app.App{Name: "svc-external", Dir: dir, Template: tmpl}
	prep, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare host function: %v", err)
	}
	ref := prep.Image
	if ref == "" {
		t.Fatal("prepared host function has no image")
	}

	svcTmpl := &app.Template{Services: []app.Service{{Image: ref, Port: 80, Replicas: 1}}}
	svc := svcTmpl.Services[0]
	// Suppress the remote pull check: the image is present locally.
	m.recordPullCheck("svc-external", ref, time.Now())

	got, err := m.ResolveServiceImage(ctx, "svc-external", svcTmpl, svc, "")
	if err != nil {
		t.Fatalf("resolve external service: %v", err)
	}
	if got.Ref != ref {
		t.Fatalf("ref = %q, want the external reference %q", got.Ref, ref)
	}
	if got.ID == "" {
		t.Fatal("expected the external image's local content ID")
	}
	if got.Entry != nil {
		t.Fatalf("entry = %v, want nil (preserve image ENTRYPOINT)", got.Entry)
	}

	id, err := m.StartService(ctx, ServiceSpec{
		App: "svc-external", Name: "svc", SourceRef: ref, Port: 80,
		Image: got.Ref, ImageID: got.ID, Env: []string{"PORT=80"},
	}, 0)
	if err != nil {
		t.Fatalf("start external service: %v", err)
	}
	waitForContainerRunning(t, ctx, cli, id)
}
