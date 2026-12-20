// Package natscluster provides a disposable, private three-server
// JetStream cluster for reliability tests: three pinned-version
// nats:2.11.8-alpine containers (the same image as the Compose NATS
// service) on one private bridge network, each with file storage on its
// own named volume and a pinned loopback client port. Routes and the
// cluster name are wired container-to-container over the private
// network, so stopping or starting one container is a real
// server-loss or server-recovery event against a quorum-based
// cluster, isolated from every shared or externally managed
// deployment. The containers, network, and volumes are removed by
// test cleanup.
package natscluster

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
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
	timeout = 90 * time.Second
	servers = 3
)

type server struct {
	name        string
	containerID string
	volume      string
	hostPort    string
	monitorPort string
}

// Cluster is one private three-server JetStream cluster. Server
// names double as container names and JetStream server identities,
// so a stream's reported cluster leader maps back to exactly one
// server index.
type Cluster struct {
	cli     *client.Client
	network string
	servers []server
}

// New provisions the three servers and waits until every endpoint
// answers JetStream account requests, which requires route
// formation and metadata quorum.
func New(t *testing.T) *Cluster {
	t.Helper()
	cli := testutil.RequireDocker(t)
	testutil.RequireImage(t, cli, image)
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()

	networkName := clusterName(t, "relay_nats_cluster")
	createdNetwork, err := cli.NetworkCreate(ctx, networkName,
		client.NetworkCreateOptions{
			Driver: "bridge",
			Labels: map[string]string{"relay.test": "nats-cluster"},
		})
	if err != nil {
		t.Fatalf("create cluster network: %v", err)
	}
	// Registered first so it runs last (cleanups are LIFO): every
	// container is removed before the network can be released.
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), timeout)
		defer stop()
		if _, err := cli.NetworkRemove(cleanup, createdNetwork.ID,
			client.NetworkRemoveOptions{}); err != nil {
			t.Logf("remove NATS cluster network: %v", err)
		}
	})

	// Server names double as DNS labels on the cluster network, so the
	// "-N" suffix must keep each name within the 63-octet label limit:
	// a longer name resolves nowhere and routes never form.
	base := clusterName(t, "relay_nats_node")
	if len(base) > 61 {
		base = base[:61]
	}
	names := make([]string, servers)
	for i := range servers {
		names[i] = base + "-" + strconv.Itoa(i+1)
	}
	c := &Cluster{cli: cli, network: networkName}
	for i, name := range names {
		// Each server solicits routes to its two peers only; a route to
		// itself is never formed.
		routes := make([]string, 0, servers-1)
		for j, peer := range names {
			if j != i {
				routes = append(routes, "nats://"+peer+":6222")
			}
		}
		c.servers = append(c.servers,
			c.startServer(t, ctx, i, name, strings.Join(routes, ",")))
	}
	for i := range c.servers {
		if err := c.waitJetStreamReady("cluster formation", i); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.waitMetaCluster(); err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *Cluster) startServer(
	t *testing.T, ctx context.Context, index int, name, routes string,
) server {
	t.Helper()
	volume := testutil.UniqueName(t, "relay_nats_cluster_data")
	if _, err := c.cli.VolumeCreate(ctx, client.VolumeCreateOptions{
		Name:   volume,
		Labels: map[string]string{"relay.test": "nats-cluster"},
	}); err != nil {
		t.Fatalf("create server %d volume: %v", index, err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), timeout)
		defer stop()
		if _, err := c.cli.VolumeRemove(cleanup, volume,
			client.VolumeRemoveOptions{Force: true}); err != nil {
			t.Logf("remove NATS cluster volume: %v", err)
		}
	})
	hostPort := strconv.Itoa(testutil.FreePort(t))
	monitorPort := strconv.Itoa(testutil.FreePort(t))
	created, err := c.cli.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: name,
		Config: &container.Config{
			Image: image,
			Cmd: []string{
				"--jetstream", "--store_dir", "/data",
				"--server_name", name,
				"--port", "4222",
				"--http_port", "8222",
				"--cluster_name", "relay-test-cluster",
				"--cluster", "nats://0.0.0.0:6222",
				"--routes", routes,
			},
			Labels: map[string]string{"relay.test": "nats-cluster"},
			ExposedPorts: network.PortSet{
				network.MustParsePort("4222/tcp"): {},
				network.MustParsePort("8222/tcp"): {},
			},
		},
		HostConfig: &container.HostConfig{
			Mounts: []mount.Mount{{
				Type: mount.TypeVolume, Source: volume, Target: "/data",
			}},
			PortBindings: network.PortMap{
				network.MustParsePort("4222/tcp"): []network.PortBinding{{
					HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: hostPort,
				}},
				network.MustParsePort("8222/tcp"): []network.PortBinding{{
					HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: monitorPort,
				}},
			},
		},
		NetworkingConfig: &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{
				c.network: {},
			},
		},
	})
	if err != nil {
		t.Fatalf("create NATS cluster server %d: %v", index, err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), timeout)
		defer stop()
		_, _ = c.cli.ContainerRemove(cleanup, created.ID,
			client.ContainerRemoveOptions{Force: true})
	})
	if _, err := c.cli.ContainerStart(ctx, created.ID,
		client.ContainerStartOptions{}); err != nil {
		t.Fatalf("start NATS cluster server %d: %v", index, err)
	}
	return server{
		name: name, containerID: created.ID, volume: volume,
		hostPort: hostPort, monitorPort: monitorPort,
	}
}

func clusterName(t *testing.T, prefix string) string {
	t.Helper()
	name := testutil.UniqueName(t, prefix)
	name = strings.NewReplacer(".", "_", "/", "_").Replace(name)
	return strings.ToLower(name)
}

// URI returns the multi-seed client URI covering every server, so
// clients reconnect to a surviving member when one server stops.
func (c *Cluster) URI() string {
	hosts := make([]string, len(c.servers))
	for i, s := range c.servers {
		hosts[i] = "127.0.0.1:" + s.hostPort
	}
	return "nats://" + strings.Join(hosts, ",")
}

// ServerURI returns server index's single loopback client endpoint.
func (c *Cluster) ServerURI(index int) string {
	return "nats://127.0.0.1:" + c.servers[index].hostPort
}

// ServerName returns server index's JetStream server identity.
func (c *Cluster) ServerName(index int) string { return c.servers[index].name }

// IndexOfName maps a reported cluster leader identity back to its
// server index.
func (c *Cluster) IndexOfName(name string) (int, bool) {
	for i, s := range c.servers {
		if s.name == name {
			return i, true
		}
	}
	return 0, false
}

// Stop gracefully stops one server container. It returns an error
// instead of failing a test so callers may run it from a goroutine
// and report the error from the test goroutine.
func (c *Cluster) Stop(index int) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stopTimeout := 10
	if _, err := c.cli.ContainerStop(ctx, c.servers[index].containerID,
		client.ContainerStopOptions{Timeout: &stopTimeout}); err != nil {
		return fmt.Errorf("stop NATS cluster server %d: %w", index, err)
	}
	return nil
}

// Start starts one previously stopped server container over its
// persistent volume and waits until its client endpoint accepts
// connections. JetStream quorum is the callers' concern: with the
// other members still down the restarted server accepts clients
// but cannot serve JetStream requests.
func (c *Cluster) Start(index int) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if _, err := c.cli.ContainerStart(ctx, c.servers[index].containerID,
		client.ContainerStartOptions{}); err != nil {
		return fmt.Errorf("start NATS cluster server %d: %w", index, err)
	}
	if err := c.waitAccepting(index); err != nil {
		return err
	}
	published, err := c.publishedPort(index)
	if err != nil {
		return fmt.Errorf("inspect published port after start: %w", err)
	}
	if published != c.servers[index].hostPort {
		return fmt.Errorf(
			"published client port = %q after start, want pinned %q",
			published, c.servers[index].hostPort)
	}
	return nil
}

func (c *Cluster) publishedPort(index int) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	info, err := c.cli.ContainerInspect(ctx, c.servers[index].containerID,
		client.ContainerInspectOptions{})
	if err != nil {
		return "", err
	}
	if info.Container.NetworkSettings == nil {
		return "", fmt.Errorf("NATS cluster server has no network settings")
	}
	bindings := info.Container.NetworkSettings.Ports[network.MustParsePort("4222/tcp")]
	if len(bindings) != 1 {
		return "", fmt.Errorf(
			"NATS cluster server published 4222/tcp bindings = %v, want one",
			bindings)
	}
	return bindings[0].HostPort, nil
}

func (c *Cluster) waitJetStreamReady(what string, index int) error {
	deadline := time.Now().Add(timeout)
	for {
		if c.jetStreamReady(index) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %s (server %d)", what, index)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (c *Cluster) jetStreamReady(index int) bool {
	conn, err := natsio.Connect(c.ServerURI(index),
		natsio.Timeout(2*time.Second), natsio.NoReconnect())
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

// waitMetaCluster waits until every server's monitoring endpoint
// reports the full three-member JetStream metadata group. Account
// readiness alone can succeed before placement knows all peers, which
// makes an immediate R3 create fail with "no suitable peers"; the
// metadata group size is the placement-relevant signal.
func (c *Cluster) waitMetaCluster() error {
	deadline := time.Now().Add(timeout)
	for {
		formed := true
		for i := range c.servers {
			if c.metaClusterSize(i) != servers {
				formed = false
				break
			}
		}
		if formed {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf(
				"timed out waiting for the three-server JetStream " +
					"metadata group to form")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (c *Cluster) metaClusterSize(index int) int {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(
		"http://127.0.0.1:" + c.servers[index].monitorPort + "/jsz")
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	var body struct {
		MetaCluster *struct {
			ClusterSize int    `json:"cluster_size"`
			Leader      string `json:"leader"`
		} `json:"meta_cluster"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil ||
		body.MetaCluster == nil || body.MetaCluster.Leader == "" {
		return 0
	}
	return body.MetaCluster.ClusterSize
}

func (c *Cluster) waitAccepting(index int) error {
	deadline := time.Now().Add(timeout)
	for {
		conn, err := natsio.Connect(c.ServerURI(index),
			natsio.Timeout(2*time.Second), natsio.NoReconnect())
		if err == nil {
			conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf(
				"timed out waiting for NATS cluster server %d to accept clients",
				index)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
