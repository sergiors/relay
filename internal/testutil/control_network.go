// Test cleanup for the per-node execution-control Docker network.
// Production (internal/runtime/control_network.go) deliberately persists
// relay-control-<NODE_ID> across shutdowns, so an integration or E2E test that
// provisions one for a unique test node ID must remove exactly that network
// afterwards — never a sweep, never another node's. The ownership predicates
// are pure so they are unit-testable without a daemon; the registered cleanup
// carries the real daemon reads behind them.
package testutil

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// Mirrors the deterministic name and strict ownership labels that
// runtime.EnsureControlNetwork derives from NODE_ID. They are redeclared
// because runtime does not export them and testutil must not depend on
// production internals; verifyControlNetworkOwnership below pins their exact
// expected values.
const (
	controlNetworkPrefix       = "relay-control-"
	controlNetworkManagedLabel = "relay.managed"
	controlNetworkRoleLabel    = "relay.network.role"
	controlNetworkRoleValue    = "execution-control"
	controlNetworkNodeIDLabel  = "relay.node_id"
)

const (
	// controlNetworkCleanupBound bounds the whole cleanup operation,
	// including the endpoint drain below.
	controlNetworkCleanupBound = 30 * time.Second
	// controlNetworkEndpointDrain bounds how long cleanup waits for async
	// container teardown (AutoRemove, forced manager-close removal) to release
	// the network's endpoints before failing visibly instead of removing a
	// network that still has members.
	controlNetworkEndpointDrain = 15 * time.Second
	controlNetworkPollInterval  = 100 * time.Millisecond
)

// controlNetworkName derives the deterministic per-node control-network name
// exactly as production does.
func controlNetworkName(nodeID string) string {
	return controlNetworkPrefix + nodeID
}

// ControlNetworkName returns the deterministic per-node control-network name
// so a test fixture can inspect the exact network it provisioned for nodeID.
func ControlNetworkName(nodeID string) string {
	return controlNetworkName(nodeID)
}

// isContainerIDLikeHostname mirrors runtime's default Docker container-ID
// hostname predicate: only a 12..64 character lowercase hex hostname can be
// this process's own OCI container identity.
func isContainerIDLikeHostname(hostname string) bool {
	if len(hostname) < 12 || len(hostname) > 64 {
		return false
	}
	for _, r := range hostname {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// isSelfContainer mirrors runtime's strict self-container identity proof: the
// inspected container must declare the process hostname, and an
// ID-like hostname must also prefix the inspected full container ID.
func isSelfContainer(c container.InspectResponse, hostname string) bool {
	if hostname == "" || c.Config == nil || c.Config.Hostname != hostname {
		return false
	}
	if isContainerIDLikeHostname(hostname) {
		return strings.HasPrefix(c.ID, hostname)
	}
	return true
}

// controlNetworkHasEndpoint reports whether the inspected network has an
// endpoint keyed by the exact full container ID. The key check is strict so
// cleanup disconnects only the identified container, never a similarly named
// or loosely matched endpoint.
func controlNetworkHasEndpoint(nw network.Inspect, containerID string) bool {
	if containerID == "" {
		return false
	}
	_, ok := nw.Containers[containerID]
	return ok
}

// verifyControlNetworkOwnership reports whether the inspected network is
// exactly the Relay-owned execution-control network named name and owned by
// nodeID: the daemon must resolve the requested name to that network, and the
// network must carry the strict ownership label triple (managed marker,
// execution-control role, node identity). Any mismatch fails the check so the
// caller refuses to touch a network it does not own. The managed marker
// tolerates case, mirroring production's strings.EqualFold comparison.
func verifyControlNetworkOwnership(nw network.Inspect, name, nodeID string) error {
	if nw.Name != name {
		return fmt.Errorf("daemon resolved name %q to network %q owned by %q", name, nw.Name, nw.Labels[controlNetworkNodeIDLabel])
	}
	if !strings.EqualFold(nw.Labels[controlNetworkManagedLabel], "true") {
		return fmt.Errorf("%s=%q is missing or not true", controlNetworkManagedLabel, nw.Labels[controlNetworkManagedLabel])
	}
	if nw.Labels[controlNetworkRoleLabel] != controlNetworkRoleValue {
		return fmt.Errorf("%s=%q, want %q", controlNetworkRoleLabel, nw.Labels[controlNetworkRoleLabel], controlNetworkRoleValue)
	}
	if nw.Labels[controlNetworkNodeIDLabel] != nodeID {
		return fmt.Errorf("%s=%q, want %q", controlNetworkNodeIDLabel, nw.Labels[controlNetworkNodeIDLabel], nodeID)
	}
	return nil
}

// controlNetworkEndpoints lists the endpoint members still attached to the
// inspected network, sorted for stable diagnostics: the endpoint's own name
// when present, otherwise its map key (the container ID).
func controlNetworkEndpoints(nw network.Inspect) []string {
	if len(nw.Containers) == 0 {
		return nil
	}
	endpoints := make([]string, 0, len(nw.Containers))
	for id, endpoint := range nw.Containers {
		if endpoint.Name != "" {
			endpoints = append(endpoints, endpoint.Name)
			continue
		}
		endpoints = append(endpoints, id)
	}
	sort.Strings(endpoints)
	return endpoints
}

// CleanupControlNetwork registers a t.Cleanup that removes exactly the
// execution-control network this test's runtime manager provisioned for
// nodeID (production names it "relay-control-" + NODE_ID and deliberately
// keeps it after shutdown). The cleanup, under the usual LIFO ordering, must
// be registered before whatever can still hold endpoints on the network
// (typically the manager close) so it runs after those cleanups have unwound.
//
// The cleanup inspects only the one network by its deterministic name and
// never lists, sweeps, or removes any other network. When this process runs
// inside a default-hostname Docker container, production attaches that exact
// container to the control network; cleanup disconnects only this process's
// verified self endpoint (matched by full container ID) before enforcing that
// no other endpoints remain. It refuses removal unless the inspected network
// still carries this node's strict ownership labels and no endpoints remain
// (waiting a bounded drain window for async container teardown first); a
// missing network — never provisioned, or already gone — is a no-op. Every
// other problem is reported through t.Errorf so a leaked or wedged network
// fails visibly instead of accumulating /16 subnets across runs.
func CleanupControlNetwork(t *testing.T, cli *client.Client, nodeID string) {
	t.Helper()
	if cli == nil {
		t.Fatal("CleanupControlNetwork requires a raw Docker client (use RequireDocker)")
	}
	if nodeID == "" {
		t.Fatal("CleanupControlNetwork requires the unique node ID the test's manager was constructed with")
	}
	name := controlNetworkName(nodeID)
	t.Cleanup(func() { removeControlNetwork(t, cli, name, nodeID) })
}

// selfContainerID resolves this test process's own container ID using the same
// strict default-hostname proof production relies on. It returns "" whenever
// self identity cannot be proven (host process, custom hostname, or inspect
// failure), so cleanup never guesses at or disconnects an unrelated container.
func selfContainerID(ctx context.Context, cli *client.Client) string {
	hostname, err := os.Hostname()
	if err != nil || !isContainerIDLikeHostname(hostname) {
		return ""
	}
	insp, err := cli.ContainerInspect(ctx, hostname, client.ContainerInspectOptions{})
	if err != nil {
		return ""
	}
	if !isSelfContainer(insp.Container, hostname) || insp.Container.ID == "" {
		return ""
	}
	return insp.Container.ID
}

// removeControlNetwork is the registered cleanup body: verify ownership,
// detach only this process's own self endpoint when this test runs inside a
// container, wait out the remaining endpoint drain, then remove that one exact
// network by its inspected ID.
func removeControlNetwork(t *testing.T, cli *client.Client, name, nodeID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), controlNetworkCleanupBound)
	defer cancel()

	drainDeadline := time.Now().Add(controlNetworkEndpointDrain)
	selfChecked := false
	for {
		insp, err := cli.NetworkInspect(ctx, name, client.NetworkInspectOptions{})
		if err != nil {
			if cerrdefs.IsNotFound(err) {
				return
			}
			t.Errorf("control network cleanup: inspect %s: %v", name, err)
			return
		}
		if err := verifyControlNetworkOwnership(insp.Network, name, nodeID); err != nil {
			t.Errorf("control network cleanup: refusing to remove %s: %v", name, err)
			return
		}
		endpoints := controlNetworkEndpoints(insp.Network)
		if len(endpoints) > 0 && !selfChecked {
			selfChecked = true
			selfID := selfContainerID(ctx, cli)
			if controlNetworkHasEndpoint(insp.Network, selfID) {
				if insp.Network.ID == "" {
					t.Errorf("control network cleanup: %s has no network id; refusing self disconnect by name", name)
					return
				}
				_, err := cli.NetworkDisconnect(ctx, insp.Network.ID, client.NetworkDisconnectOptions{
					Container: selfID,
					Force:     true,
				})
				if err != nil && !cerrdefs.IsNotFound(err) {
					t.Errorf("control network cleanup: disconnect self container %s from %s: %v", selfID, name, err)
					return
				}
				continue
			}
		}
		if len(endpoints) == 0 {
			if insp.Network.ID == "" {
				t.Errorf("control network cleanup: %s has no network id; refusing removal by name", name)
				return
			}
			if _, err := cli.NetworkRemove(ctx, insp.Network.ID, client.NetworkRemoveOptions{}); err != nil && !cerrdefs.IsNotFound(err) {
				t.Errorf("control network cleanup: remove %s (%s): %v", name, insp.Network.ID, err)
			}
			return
		}
		if time.Now().After(drainDeadline) {
			t.Errorf("control network cleanup: %s still has endpoint(s) %v after %s; refusing removal", name, endpoints, controlNetworkEndpointDrain)
			return
		}
		select {
		case <-ctx.Done():
			t.Errorf("control network cleanup: inspect %s: %v", name, ctx.Err())
			return
		case <-time.After(controlNetworkPollInterval):
		}
	}
}
