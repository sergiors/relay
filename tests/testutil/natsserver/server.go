// Package natsserver provides a disposable, private JetStream server for
// restart tests: one nats:2.11.8-alpine container (the same image as the
// Compose NATS service) with file storage on its own named volume and a
// pinned loopback host port. Stopping and starting the container is a real
// server restart over persistent storage, isolated from every shared or
// externally managed deployment; the container and volume are removed by
// test cleanup.
package natsserver

import (
	"context"
	"fmt"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/testutil"
)

const (
	image   = "nats:2.11.8-alpine"
	timeout = 60 * time.Second
)

type Server struct {
	cli         *client.Client
	containerID string
	hostPort    string
	uri         string
}

func New(t *testing.T) *Server {
	t.Helper()
	cli := testutil.RequireDocker(t)
	testutil.RequireImage(t, cli, image)
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()

	volume := testutil.UniqueName(t, "relay_nats_restart_data")
	if _, err := cli.VolumeCreate(ctx, client.VolumeCreateOptions{
		Name: volume, Labels: map[string]string{"relay.test": "nats-restart"},
	}); err != nil {
		t.Fatalf("create persistent volume: %v", err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), timeout)
		defer stop()
		if _, err := cli.VolumeRemove(cleanup, volume, client.VolumeRemoveOptions{Force: true}); err != nil {
			t.Logf("remove NATS volume: %v", err)
		}
	})
	hostPort := strconv.Itoa(testutil.FreePort(t))
	created, err := cli.ContainerCreate(ctx, client.ContainerCreateOptions{
		Config: &container.Config{
			Image: image, Cmd: []string{"--jetstream", "--store_dir", "/data"},
			Labels:       map[string]string{"relay.test": "nats-restart"},
			ExposedPorts: network.PortSet{network.MustParsePort("4222/tcp"): {}},
		},
		HostConfig: &container.HostConfig{
			Mounts: []mount.Mount{{Type: mount.TypeVolume, Source: volume, Target: "/data"}},
			PortBindings: network.PortMap{network.MustParsePort("4222/tcp"): []network.PortBinding{{
				HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: hostPort,
			}}},
		},
	})
	if err != nil {
		t.Fatalf("create NATS container: %v", err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), timeout)
		defer stop()
		_, _ = cli.ContainerRemove(cleanup, created.ID, client.ContainerRemoveOptions{Force: true})
	})
	if _, err := cli.ContainerStart(ctx, created.ID, client.ContainerStartOptions{}); err != nil {
		t.Fatalf("start NATS container: %v", err)
	}
	s := &Server{cli: cli, containerID: created.ID, hostPort: hostPort, uri: "nats://127.0.0.1:" + hostPort}
	if err := s.waitReady("private JetStream server"); err != nil {
		t.Fatal(err)
	}
	return s
}

func (s *Server) URI() string { return s.uri }

// Restart stops and starts the server container over its persistent
// volume. It returns an error instead of failing a test so callers may run
// it from a goroutine and report the error from the test goroutine.
func (s *Server) Restart() error {
	before, err := s.startedAt()
	if err != nil {
		return fmt.Errorf("inspect NATS container before restart: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stopTimeout := 10
	if _, err := s.cli.ContainerStop(ctx, s.containerID, client.ContainerStopOptions{Timeout: &stopTimeout}); err != nil {
		return fmt.Errorf("stop NATS container: %w", err)
	}
	// Keep the server offline long enough for readiness probes to observe it.
	time.Sleep(2 * time.Second)
	if _, err := s.cli.ContainerStart(ctx, s.containerID, client.ContainerStartOptions{}); err != nil {
		return fmt.Errorf("restart NATS container: %w", err)
	}
	if err := s.waitReady("restarted JetStream server"); err != nil {
		return err
	}
	after, err := s.startedAt()
	if err != nil {
		return fmt.Errorf("inspect NATS container after restart: %w", err)
	}
	if after == before {
		return fmt.Errorf("NATS container start instant did not change")
	}
	published, err := s.publishedPort()
	if err != nil {
		return fmt.Errorf("inspect published port after restart: %w", err)
	}
	if published != s.hostPort {
		return fmt.Errorf(
			"published client port = %q after restart, want pinned %q",
			published, s.hostPort)
	}
	return nil
}

// publishedPort returns the loopback host port bound to the container's
// client port. It returns an error instead of failing a test so callers may
// run it from a goroutine via Restart.
func (s *Server) publishedPort() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	info, err := s.cli.ContainerInspect(ctx, s.containerID, client.ContainerInspectOptions{})
	if err != nil {
		return "", err
	}
	if info.Container.NetworkSettings == nil {
		return "", fmt.Errorf("NATS container has no network settings")
	}
	bindings := info.Container.NetworkSettings.Ports[network.MustParsePort("4222/tcp")]
	if len(bindings) != 1 {
		return "", fmt.Errorf(
			"NATS container published 4222/tcp bindings = %v, want one",
			bindings)
	}
	return bindings[0].HostPort, nil
}

func (s *Server) startedAt() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	info, err := s.cli.ContainerInspect(ctx, s.containerID, client.ContainerInspectOptions{})
	if err != nil {
		return "", err
	}
	if info.Container.State == nil || !info.Container.State.Running {
		return "", fmt.Errorf("NATS container state = %+v, want running", info.Container.State)
	}
	return info.Container.State.StartedAt, nil
}

func (s *Server) waitReady(what string) error {
	deadline := time.Now().Add(timeout)
	for {
		if s.ready() {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (s *Server) ready() bool {
	conn, err := natsio.Connect(s.uri, natsio.Timeout(2*time.Second), natsio.NoReconnect())
	if err != nil {
		return false
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = js.AccountInfo(ctx)
	return err == nil
}
