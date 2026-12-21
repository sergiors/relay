//go:build integration

// This file exercises the workload security boundary against a real Docker
// daemon: the control-network refusal on both create paths, the effective
// hardened HostConfig for a low-port managed service, and a legitimate
// unprivileged external image service (nginx on a non-privileged port).
package runtime_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/testutil"
)

// Network-role label values the control-network guard reads. They are part of
// the stable Docker label protocol, observed as data by this suite.
const (
	networkRoleLabel            = "relay.network.role"
	executionControlNetworkRole = "execution-control"
)

// uniqueControlNetwork creates a bridge network labelled as Relay's control
// plane and registers its removal. The test owns the infrastructure; Relay
// never creates or removes networks.
func uniqueControlNetwork(t *testing.T, ctx context.Context, cli *client.Client) string {
	t.Helper()
	name := "relay-test-control-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	if _, err := cli.NetworkCreate(ctx, name, client.NetworkCreateOptions{
		Driver: "bridge",
		Labels: map[string]string{networkRoleLabel: executionControlNetworkRole},
	}); err != nil {
		t.Fatalf("create control network: %v", err)
	}
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = cli.NetworkRemove(cc, name, client.NetworkRemoveOptions{})
	})
	return name
}

// TestIntegrationServiceControlNetworkRejected proves the persistent-service
// create path refuses a network carrying only relay.network.role=execution-control
// before Docker ContainerCreate: no container is ever created for the rejected
// replica.
func TestIntegrationServiceControlNetworkRejected(t *testing.T) {
	cli := testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	networkName := uniqueControlNetwork(t, ctx, cli)
	isolateAppServiceContainers(t, ctx, cli, "ctl-svc")
	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		_, _ = m.RemoveAppServiceContainers(cc, "ctl-svc")
	})

	_, err := m.StartService(ctx, ServiceSpec{
		App: "ctl-svc", Name: "svc", SourceRef: "alpine:3.20", Port: 3000,
		Image: "alpine:3.20", Networks: []string{networkName},
	}, 0)
	if err == nil {
		t.Fatal("a service on the control network must be rejected")
	}
	if !strings.Contains(err.Error(), "control network") {
		t.Fatalf("error = %v, want a control-network rejection", err)
	}
	if got := countServiceContainers(t, ctx, m, "ctl-svc"); got != 0 {
		t.Fatalf("created %d service container(s) despite the rejection, want 0", got)
	}
}

// TestIntegrationDeclaredVolumeImageRejectedBeforeCreate builds a tiny external
// image whose Config declares a Docker VOLUME, then proves StartService rejects
// it before a persistent service container can be created.
func TestIntegrationDeclaredVolumeImageRejectedBeforeCreate(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	image := "relay-test-declared-volume-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	buildTestImage(ctx, t, image, `FROM scratch
VOLUME ["/relay-data"]
CMD []
`)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, image)
	})

	insp, err := cli.ImageInspect(ctx, image)
	if err != nil {
		t.Fatalf("inspect fixture image: %v", err)
	}
	if insp.Config == nil || len(insp.Config.Volumes) != 1 {
		t.Fatalf("fixture image Config.Volumes = %v, want /relay-data", insp.Config)
	}
	if _, ok := insp.Config.Volumes["/relay-data"]; !ok {
		t.Fatalf("fixture image Config.Volumes = %v, want /relay-data", insp.Config.Volumes)
	}

	m, _ := newManager(t)
	isolateAppServiceContainers(t, ctx, cli, "declared-volume")
	_, err = m.StartService(ctx, ServiceSpec{
		App: "declared-volume", Name: "external", SourceRef: image,
		Image: image, Port: 8080,
	}, 0)
	if err == nil || !strings.Contains(err.Error(), "declares writable volumes") {
		t.Fatalf("StartService error = %v, want declared-volume rejection", err)
	}
	if got := countServiceContainers(t, ctx, m, "declared-volume"); got != 0 {
		t.Fatalf("created %d service container(s) despite the declared-volume rejection, want 0", got)
	}
}

// TestIntegrationDeclaredVolumeCoveredByServiceEphemeral proves on a real Engine
// that an exactly configured ephemeral anonymous volume covers an image-declared
// VOLUME without creating a second implicit volume. The non-root image writes
// beneath that volume while its separately owned rootfs directory remains
// unwritable under ReadonlyRootfs, and an explicit container delete reclaims the
// anonymous volumes.
func TestIntegrationDeclaredVolumeCoveredByServiceEphemeral(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	image := "relay-test-volume-ephemeral-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	buildTestImage(ctx, t, image, `FROM alpine:3.20
RUN mkdir -p /run/cache /relay-root-check && chown 10001:10001 /run/cache /relay-root-check
VOLUME ["/run/cache"]
USER 10001:10001
CMD ["sh", "-c", "printf volume-ok > /run/cache/relay-proof || exit 21; test \"$(cat /run/cache/relay-proof)\" = volume-ok || exit 22; if printf bad > /relay-root-check/should-not-write 2>/dev/null; then echo ROOTFS_WRITABLE; exit 23; fi; echo VOLUME_WRITE_OK_ROOTFS_READONLY; exec sleep 3600"]
`)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, image)
	})

	imageInfo, err := cli.ImageInspect(ctx, image)
	if err != nil {
		t.Fatalf("inspect fixture image: %v", err)
	}
	if imageInfo.Config == nil || len(imageInfo.Config.Volumes) != 1 {
		t.Fatalf("fixture image Config.Volumes = %v, want only /run/cache", imageInfo.Config)
	}
	if _, ok := imageInfo.Config.Volumes["/run/cache"]; !ok {
		t.Fatalf("fixture image Config.Volumes = %v, want /run/cache", imageInfo.Config.Volumes)
	}

	m, _ := newManager(t)
	isolateAppServiceContainers(t, ctx, cli, "svc-volume-ephemeral")
	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		_, _ = m.RemoveAppServiceContainers(cc, "svc-volume-ephemeral")
	})

	id, err := m.StartService(ctx, ServiceSpec{
		App: "svc-volume-ephemeral", Name: "external", SourceRef: image,
		Image: image, Port: 8080, Ephemeral: []string{"/run/cache"},
	}, 0)
	if err != nil {
		t.Fatalf("start external service with exact VOLUME ephemeral coverage: %v", err)
	}
	waitForContainerRunning(t, ctx, cli, id)

	insp, err := cli.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect service: %v", err)
	}
	assertHardenedHostConfig(t, insp.Container.HostConfig)
	if !insp.Container.HostConfig.ReadonlyRootfs {
		t.Error("ReadonlyRootfs = false, want true")
	}
	if len(insp.Container.HostConfig.Tmpfs) != 0 {
		t.Errorf("HostConfig.Tmpfs = %v, want none", insp.Container.HostConfig.Tmpfs)
	}
	// HostConfig.Mounts is the requested configuration. The runtime mounts below
	// would also show Docker's implicit mount for the image VOLUME, so only this
	// proves Relay's Ephemeral entry was actually passed through.
	cacheVolume, ok := mountAt(insp.Container.HostConfig.Mounts, "/run/cache")
	if !ok || cacheVolume.Type != mount.TypeVolume || cacheVolume.Source != "" ||
		cacheVolume.ReadOnly || cacheVolume.VolumeOptions != nil {
		t.Errorf("HostConfig.Mounts at /run/cache = %+v (present=%v), want an "+
			"anonymous writable volume without options", cacheVolume, ok)
	}
	assertBaselineTmpVolume(t, insp.Container.HostConfig.Mounts)
	if insp.Container.Config == nil || insp.Container.Config.User != "10001:10001" {
		t.Errorf("container user = %v, want image's non-root 10001:10001", insp.Container.Config)
	}
	volumeNames := make(map[string]string)
	for _, mounted := range insp.Container.Mounts {
		if mounted.Type != "volume" {
			continue
		}
		volumeNames[mounted.Destination] = mounted.Name
		if !mounted.RW {
			t.Errorf("volume at %s is not writable", mounted.Destination)
		}
	}
	for _, destination := range []string{tmpVolumeTarget, "/run/cache"} {
		if volumeNames[destination] == "" {
			t.Errorf("ContainerInspect.Mounts = %+v, want an anonymous volume at %s", insp.Container.Mounts, destination)
		}
	}
	if len(volumeNames) != 2 {
		t.Errorf("container volume mounts = %v, want exactly /tmp and /run/cache", volumeNames)
	}

	var logs string
	var logErr error
	if !pollUntil(ctx, 30*time.Second, func() bool {
		rc, err := cli.ContainerLogs(ctx, id, client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true})
		if err != nil {
			logErr = err
			return false
		}
		var buf bytes.Buffer
		_, copyErr := io.Copy(&buf, rc)
		closeErr := rc.Close()
		logs = buf.String()
		if copyErr != nil || closeErr != nil {
			logErr = errors.Join(copyErr, closeErr)
			return false
		}
		return strings.Contains(logs, "VOLUME_WRITE_OK_ROOTFS_READONLY") || strings.Contains(logs, "ROOTFS_WRITABLE")
	}) {
		if logErr != nil {
			t.Fatalf("read service logs: %v; last logs:\n%s", logErr, logs)
		}
		t.Fatalf("service did not report volume write/rootfs checks; logs:\n%s", logs)
	}
	if !strings.Contains(logs, "VOLUME_WRITE_OK_ROOTFS_READONLY") {
		t.Errorf("service did not prove a writable ephemeral volume plus unwritable rootfs; logs:\n%s", logs)
	}
	t.Logf("non-root service write checks passed; logs=%q", logs)

	// Volume independence: a second replica of the same image and the same
	// ephemeral set must receive its OWN anonymous volumes rather than share
	// the first replica's, so one replica's state can never leak sideways.
	id2, err := m.StartService(ctx, ServiceSpec{
		App: "svc-volume-ephemeral", Name: "external", SourceRef: image,
		Image: image, Port: 8080, Ephemeral: []string{"/run/cache"},
	}, 1)
	if err != nil {
		t.Fatalf("start second replica: %v", err)
	}
	waitForContainerRunning(t, ctx, cli, id2)
	insp2, err := cli.ContainerInspect(ctx, id2, client.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect second replica: %v", err)
	}
	replica2Volumes := make(map[string]string)
	for _, mounted := range insp2.Container.Mounts {
		if mounted.Type == "volume" {
			replica2Volumes[mounted.Destination] = mounted.Name
		}
	}
	for _, destination := range []string{tmpVolumeTarget, "/run/cache"} {
		name2 := replica2Volumes[destination]
		if name2 == "" {
			t.Fatalf("second replica mounts = %+v, want an anonymous volume at %s",
				insp2.Container.Mounts, destination)
		}
		if name2 == volumeNames[destination] {
			t.Errorf("second replica shares anonymous volume %q at %s with the "+
				"first replica", name2, destination)
		}
	}
	if len(replica2Volumes) != 2 {
		t.Errorf("second replica volume mounts = %v, want exactly /tmp and /run/cache",
			replica2Volumes)
	}
	allVolumeNames := make(map[string]struct{}, len(volumeNames)+len(replica2Volumes))
	for _, volumes := range []map[string]string{volumeNames, replica2Volumes} {
		for _, name := range volumes {
			allVolumeNames[name] = struct{}{}
		}
	}
	if len(allVolumeNames) != len(volumeNames)+len(replica2Volumes) {
		t.Errorf("replica volume names = %v, want every replica to have its own "+
			"/tmp and /run/cache volumes", allVolumeNames)
	}

	// Explicit removal must reclaim the anonymous volumes of BOTH replicas, not
	// only the containers. AutoRemove covers one-shot containers; this covers
	// services.
	if _, err := m.RemoveAppServiceContainers(ctx, "svc-volume-ephemeral"); err != nil {
		t.Fatalf("remove service containers: %v", err)
	}
	for _, volumes := range []map[string]string{volumeNames, replica2Volumes} {
		for destination, name := range volumes {
			_, err := cli.VolumeInspect(ctx, name, client.VolumeInspectOptions{})
			switch {
			case cerrdefs.IsNotFound(err):
			case err != nil:
				t.Errorf("inspect anonymous volume %q at %s after explicit service removal: %v",
					name, destination, err)
			default:
				t.Errorf("anonymous volume %q at %s still exists after explicit service removal",
					name, destination)
			}
		}
	}
}

// TestIntegrationExecutionControlNetworkRejected proves the shared execution
// create path applies the same control-network guard: with the worker-global
// network set pointing at a control network, an invocation fails before any
// container exists.
func TestIntegrationExecutionControlNetworkRejected(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	networkName := uniqueControlNetwork(t, ctx, cli)
	m, _ := newManagerWithOptions(t, WithNetworks([]string{networkName}))
	t.Cleanup(cleanupImagePrefixes(cli, "relay-app-ctl-exec:"))

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.run
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js", "export function run(e, context){ console.log('must not run'); }\n")
	fn := app.App{Name: "ctl-exec", Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	prepared, err := m.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	execCtx := WithRunMeta(context.Background(),
		RunMeta{NodeID: "test-host", App: "ctl-exec", Image: prepared.Image})
	_, err = m.Execute(execCtx, prepared, "index.run", []byte(`{"event_name":"INSERT"}`), nil, false)
	if err == nil {
		t.Fatal("an execution on the control network must be rejected")
	}
	if !strings.Contains(err.Error(), "control network") {
		t.Fatalf("error = %v, want a control-network rejection", err)
	}
	if got := countContainersByLabel(ctx, cli, labelApp, "ctl-exec"); got != 0 {
		t.Fatalf("created %d execution container(s) despite the rejection, want 0", got)
	}
}

// TestIntegrationManagedServiceLowPort proves a managed (non-root UID 10001)
// service can bind a privileged declared port with the shared hardening and the
// single scoped NET_BIND_SERVICE addition. It also rechecks the effective
// inspect-level security baseline for a persistent service.
func TestIntegrationManagedServiceLowPort(t *testing.T) {
	cli := testutil.RequireDocker(t)
	m, _ := newManager(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		_, _ = m.RemoveAppServiceContainers(cc, "svc-low-port")
		cleanupImagePrefixes(cli, "relay-app-svc-low-port:")()
	})

	dir := t.TempDir()
	writeFile(t, dir, "template.yaml", `
runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`)
	writeFile(t, dir, "index.js", "export function hi(e, context){ console.log('hi'); }\n")
	writeFile(t, dir, "service.js", `
import http from "node:http";
process.on("SIGTERM", () => process.exit(0));
http.createServer((req, res) => res.end("ok")).listen(80, () => {
  console.log("listening on 80");
});
`)
	fn := app.App{Name: "svc-low-port", Dir: dir, Template: &app.Template{Runtime: "nodejs24.x"}}
	prepared, err := plainPrepare(ctx, t, fn)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	id, err := m.StartService(ctx, ServiceSpec{
		App: "svc-low-port", Name: "svc", SourceRef: "service.js",
		Port: 80, Image: prepared.Image, Entry: []string{"node", "/app/service.js"},
		Env: []string{"PORT=80"},
	}, 0)
	if err != nil {
		t.Fatalf("start low-port service: %v", err)
	}
	waitForContainerRunning(t, ctx, cli, id)

	var logs string
	if !pollUntil(ctx, 30*time.Second, func() bool {
		rc, err := cli.ContainerLogs(ctx, id, client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true})
		if err != nil {
			t.Fatalf("logs: %v", err)
		}
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, rc)
		rc.Close()
		logs = buf.String()
		return strings.Contains(logs, "listening on 80")
	}) {
		t.Fatalf("service never bound port 80; logs:\n%s", logs)
	}

	insp, err := cli.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	assertHardenedHostConfig(t, insp.Container.HostConfig)
	if len(insp.Container.HostConfig.CapAdd) != 1 ||
		!isLowPortCapability(insp.Container.HostConfig.CapAdd[0]) {
		t.Fatalf("cap add = %v, want the single low-port capability", insp.Container.HostConfig.CapAdd)
	}
	if insp.Container.Config == nil || insp.Container.Config.User != "10001:10001" {
		t.Fatalf("config user = %v, want the managed runtime user 10001:10001", insp.Container.Config)
	}
}

// TestIntegrationTmpVolumeHolds256MiBUnderMemoryLimit proves Relay's /tmp is
// disk-backed, not memory-backed: a non-root, read-only-rootfs container
// capped at the default 128 MiB streams a 256 MiB file into the anonymous /tmp
// volume — dd reads /dev/zero in 1 MiB blocks, so neither the container nor
// this test ever holds the payload in memory — and the resulting size is
// verified inside the container. A tmpfs /tmp could not do this: its pages are
// unreclaimable and would exhaust both a size-capped mount and the memory
// cgroup. The container is created through the production StartService path,
// so the assertions read the effective service HostConfig.
func TestIntegrationTmpVolumeHolds256MiBUnderMemoryLimit(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	image := "relay-test-tmp256-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	buildTestImage(ctx, t, image, `FROM alpine:3.20
USER 10001:10001
CMD ["sh", "-c", "dd if=/dev/zero of=/tmp/big bs=1048576 count=256 2>&1 || exit 41; sz=$(stat -c %s /tmp/big) || exit 42; [ \"$sz\" = 268435456 ] || { echo SIZE_MISMATCH=$sz; exit 43; }; echo TMP256_OK size=$sz; exec sleep 3600"]
`)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		cleanupImage(cli, cleanupCtx, image)
	})

	// The service create path is production's hardened baseline: this proves
	// the actual service HostConfig, not a hand-built one.
	m, _ := newManager(t)
	t.Cleanup(func() {
		cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		_, _ = m.RemoveAppServiceContainers(cc, "tmp256")
	})
	id, err := m.StartService(ctx, ServiceSpec{
		App: "tmp256", Name: "svc", SourceRef: image, Image: image,
		Port: 8080, Env: []string{"PORT=8080"},
	}, 0)
	if err != nil {
		t.Fatalf("start tmp-volume service: %v", err)
	}
	waitForContainerRunning(t, ctx, cli, id)

	var logs string
	var logErr error
	if !pollUntil(ctx, 2*time.Minute, func() bool {
		stdout, stderr, err := fetchAppLogs(ctx, cli, id)
		if err != nil {
			logErr = err
			return false
		}
		logs = stdout + stderr
		return strings.Contains(logs, "TMP256_OK") ||
			strings.Contains(logs, "SIZE_MISMATCH")
	}) {
		if logErr != nil {
			t.Fatalf("read 256 MiB /tmp write logs: %v; last logs:\n%s", logErr, logs)
		}
		t.Fatalf("container did not report the 256 MiB /tmp write; logs:\n%s", logs)
	}
	if !strings.Contains(logs, "TMP256_OK size=268435456") {
		t.Fatalf("write result = logs %q, want the verified 268435456-byte file", logs)
	}

	// The size is verified a second time through an in-container exec, running
	// as the image's non-root user, against the live volume.
	out, code := execInContainer(t, ctx, cli, id, "/bin/sh", "-c",
		"stat -c %s /tmp/big")
	if code != 0 {
		t.Fatalf("in-container stat exit code = %d, output: %s", code, out)
	}
	if !strings.Contains(out, "268435456") {
		t.Fatalf("in-container stat = %q, want 268435456", strings.TrimSpace(out))
	}

	// The effective runtime hardening still holds with the payload resident on
	// the volume: 128 MiB cap, read-only rootfs, no HostConfig.Tmpfs anywhere,
	// the image's non-root user, and exactly the baseline /tmp volume.
	insp, err := cli.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect container: %v", err)
	}
	assertHardenedHostConfig(t, insp.Container.HostConfig)
	if insp.Container.HostConfig.AutoRemove {
		t.Error("AutoRemove = true, want the persistent service shape so the test owns removal")
	}
	if insp.Container.Config == nil || insp.Container.Config.User != "10001:10001" {
		t.Errorf("container user = %v, want the image's non-root 10001:10001",
			insp.Container.Config)
	}
	volumeMounts := 0
	for _, mounted := range insp.Container.Mounts {
		if mounted.Type != "volume" {
			continue
		}
		volumeMounts++
		if !mounted.RW {
			t.Errorf("volume at %s is not writable", mounted.Destination)
		}
	}
	if volumeMounts != 1 {
		t.Errorf("volume mounts = %d, want exactly the baseline /tmp volume",
			volumeMounts)
	}
}
