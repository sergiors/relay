//go:build e2e && !relayincontainer

package runtime_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"relay/internal/testutil"
)

// TestIntegrationUnprivilegedExternalImageService keeps a legitimate external
// image service working under the hardened HostConfig. nginx-unprivileged runs
// as a non-root user and listens on 8080, so it needs no added capability and no
// writable rootfs path.
func TestIntegrationUnprivilegedExternalImageService(t *testing.T) {
	cli := testutil.RequireDocker(t)
	const image = "nginxinc/nginx-unprivileged:1.27-alpine"
	testutil.RequireImage(t, cli, image)

	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		_, _ = m.RemoveAppServiceContainers(cc, "svc-nginx")
	})

	id, err := m.StartService(ctx, ServiceSpec{
		App: "svc-nginx", Name: "web", SourceRef: image, Port: 8080,
		Image: image, Env: []string{"PORT=8080"},
		// Both explicit writable mounts the shipped examples have used for
		// this image: the cache directory nginx itself owns and the runtime
		// directory.
		Ephemeral: []string{"/run", "/var/cache/nginx"},
	}, 0)
	if err != nil {
		t.Fatalf("start external image service: %v", err)
	}
	waitForContainerRunning(t, ctx, cli, id)

	insp, err := cli.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	assertHardenedHostConfig(t, insp.Container.HostConfig)
	for _, destination := range []string{tmpVolumeTarget, "/run", "/var/cache/nginx"} {
		if _, ok := mountAt(insp.Container.HostConfig.Mounts, destination); !ok {
			t.Errorf("HostConfig.Mounts = %v, want an anonymous volume at %s", insp.Container.HostConfig.Mounts, destination)
		}
	}
	if len(insp.Container.HostConfig.CapAdd) != 0 {
		t.Fatalf("external image service gained capabilities: %v", insp.Container.HostConfig.CapAdd)
	}
	if insp.Container.Config == nil || insp.Container.Config.User != "101" {
		t.Fatalf("config user = %v, want the image's own 101 user", insp.Container.Config)
	}
	if insp.Container.State == nil || insp.Container.State.Status != container.StateRunning {
		t.Fatalf("container state = %+v, want running", insp.Container.State)
	}

	// The image's own non-root user must be able to write the paths Relay made
	// writable for it: the cache mount nginx owns and the baseline /tmp. /run
	// is root-owned in the image, so only its mounted presence is asserted
	// above — Docker copies the image directory's ownership into the volume.
	writeOut, writeCode := execInContainer(t, ctx, cli, id, "/bin/sh", "-c",
		`printf cache > /var/cache/nginx/relay-proof || exit 71; `+
			`printf tmp > /tmp/relay-proof || exit 72; `+
			`printf 'UID=%s CACHE=%s TMP=%s' "$(id -u)" `+
			`"$(cat /var/cache/nginx/relay-proof)" "$(cat /tmp/relay-proof)"`)
	if writeCode != 0 {
		t.Fatalf("non-root write exec failed (exit %d): %s", writeCode, writeOut)
	}
	if !strings.Contains(writeOut, "UID=101") {
		t.Errorf("write exec = %q, want the image's non-root uid 101", writeOut)
	}
	if !strings.Contains(writeOut, "CACHE=cache TMP=tmp") {
		t.Errorf("write exec = %q, want both writes read back", writeOut)
	}

	// The service must actually serve HTTP on its declared port inside the
	// container. nginx may still be starting when the container first reports
	// running, so the request is polled.
	var httpBody string
	if !pollUntil(ctx, 30*time.Second, func() bool {
		out, code := execInContainer(t, ctx, cli, id, "/bin/sh", "-c",
			"wget -qO- http://127.0.0.1:8080/")
		httpBody = out
		return code == 0
	}) {
		t.Fatalf("in-container HTTP request never succeeded; last response: %q",
			httpBody)
	}
	if !strings.Contains(httpBody, "nginx") {
		t.Errorf("HTTP response = %q, want it to identify nginx", httpBody)
	}
}
