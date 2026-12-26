package testutil

import (
	"reflect"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
)

func TestControlNetworkName(t *testing.T) {
	if got, want := controlNetworkName("shutdown-itest-1"), "relay-control-shutdown-itest-1"; got != want {
		t.Fatalf("controlNetworkName = %q, want %q", got, want)
	}
}

func TestIsContainerIDLikeHostname(t *testing.T) {
	tests := []struct {
		hostname string
		want     bool
	}{
		{hostname: "abcdef012345", want: true},
		{hostname: strings.Repeat("a", 64), want: true},
		{hostname: "abcdef01234", want: false},
		{hostname: strings.Repeat("a", 65), want: false},
		{hostname: "ABCDEF012345", want: false},
		{hostname: "relay-ci-local", want: false},
		{hostname: "", want: false},
	}
	for _, tt := range tests {
		if got := isContainerIDLikeHostname(tt.hostname); got != tt.want {
			t.Errorf("isContainerIDLikeHostname(%q) = %v, want %v", tt.hostname, got, tt.want)
		}
	}
}

func TestIsSelfContainer(t *testing.T) {
	const id = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	tests := []struct {
		name     string
		hostname string
		insp     container.InspectResponse
		want     bool
	}{
		{
			name:     "default hostname prefixes inspected id",
			hostname: id[:12],
			insp: container.InspectResponse{
				ID:     id,
				Config: &container.Config{Hostname: id[:12]},
			},
			want: true,
		},
		{
			name:     "default hostname does not prefix another container",
			hostname: id[:12],
			insp: container.InspectResponse{
				ID:     strings.Repeat("f", 64),
				Config: &container.Config{Hostname: id[:12]},
			},
		},
		{
			name:     "hostname mismatch",
			hostname: id[:12],
			insp: container.InspectResponse{
				ID:     id,
				Config: &container.Config{Hostname: "different-host"},
			},
		},
		{
			name:     "nil config",
			hostname: id[:12],
			insp:     container.InspectResponse{ID: id},
		},
		{
			name:     "custom hostname matches config without id proof",
			hostname: "relay-ci-local",
			insp: container.InspectResponse{
				ID:     id,
				Config: &container.Config{Hostname: "relay-ci-local"},
			},
			want: true,
		},
		{
			name:     "empty hostname",
			hostname: "",
			insp: container.InspectResponse{
				ID:     id,
				Config: &container.Config{Hostname: ""},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isSelfContainer(tt.insp, tt.hostname); got != tt.want {
				t.Errorf("isSelfContainer = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestControlNetworkHasEndpoint(t *testing.T) {
	const selfID = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	nw := network.Inspect{Containers: map[string]network.EndpointResource{
		selfID:     {Name: "this-container"},
		"other-id": {Name: selfID},
	}}
	if !controlNetworkHasEndpoint(nw, selfID) {
		t.Fatal("controlNetworkHasEndpoint = false for exact container ID")
	}
	if controlNetworkHasEndpoint(nw, "") {
		t.Fatal("controlNetworkHasEndpoint = true for empty container ID")
	}
	nameOnly := network.Inspect{Containers: map[string]network.EndpointResource{
		"other-id": {Name: selfID},
	}}
	if controlNetworkHasEndpoint(nameOnly, selfID) {
		t.Fatal("controlNetworkHasEndpoint matched an endpoint Name instead of the exact container ID key")
	}
	if controlNetworkHasEndpoint(network.Inspect{}, selfID) {
		t.Fatal("controlNetworkHasEndpoint = true for a network with no endpoints")
	}
}

func TestVerifyControlNetworkOwnership(t *testing.T) {
	const nodeID = "runner-overlap-1"
	name := controlNetworkName(nodeID)
	owned := func() network.Inspect {
		return network.Inspect{Network: network.Network{
			Name: name,
			Labels: map[string]string{
				controlNetworkManagedLabel: "true",
				controlNetworkRoleLabel:    controlNetworkRoleValue,
				controlNetworkNodeIDLabel:  nodeID,
			},
		}}
	}

	tests := []struct {
		name    string
		mutate  func(*network.Inspect)
		wantErr string // "" asserts ownership accepted; non-empty is a substring
	}{
		{name: "exact ownership labels", mutate: func(*network.Inspect) {}},
		{name: "managed marker case-insensitive like production", mutate: func(nw *network.Inspect) {
			nw.Labels[controlNetworkManagedLabel] = "TRUE"
		}},
		{name: "daemon resolved a different name", mutate: func(nw *network.Inspect) {
			nw.Name = "relay-control-someone-else"
		}, wantErr: `resolved name`},
		{name: "managed marker missing", mutate: func(nw *network.Inspect) {
			delete(nw.Labels, controlNetworkManagedLabel)
		}, wantErr: controlNetworkManagedLabel},
		{name: "managed marker not true", mutate: func(nw *network.Inspect) {
			nw.Labels[controlNetworkManagedLabel] = "false"
		}, wantErr: controlNetworkManagedLabel},
		{name: "role missing", mutate: func(nw *network.Inspect) {
			delete(nw.Labels, controlNetworkRoleLabel)
		}, wantErr: controlNetworkRoleLabel},
		{name: "role is not execution-control", mutate: func(nw *network.Inspect) {
			nw.Labels[controlNetworkRoleLabel] = "data"
		}, wantErr: controlNetworkRoleValue},
		{name: "node id missing", mutate: func(nw *network.Inspect) {
			delete(nw.Labels, controlNetworkNodeIDLabel)
		}, wantErr: controlNetworkNodeIDLabel},
		{name: "owned by a different node", mutate: func(nw *network.Inspect) {
			nw.Labels[controlNetworkNodeIDLabel] = "another-node"
		}, wantErr: "another-node"},
		{name: "no labels at all", mutate: func(nw *network.Inspect) {
			nw.Labels = nil
		}, wantErr: controlNetworkManagedLabel},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nw := owned()
			tt.mutate(&nw)
			err := verifyControlNetworkOwnership(nw, name, nodeID)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("verifyControlNetworkOwnership = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("verifyControlNetworkOwnership = nil, want error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("verifyControlNetworkOwnership error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestControlNetworkEndpoints(t *testing.T) {
	t.Run("no endpoints", func(t *testing.T) {
		if got := controlNetworkEndpoints(network.Inspect{}); got != nil {
			t.Fatalf("controlNetworkEndpoints = %v, want nil", got)
		}
	})

	t.Run("sorted endpoint names with id fallback", func(t *testing.T) {
		nw := network.Inspect{Containers: map[string]network.EndpointResource{
			"id-b":              {Name: "container-b"},
			"id-a":              {Name: "container-a"},
			"id-unnamed":        {},
			"id-anotherunnamed": {},
		}}
		want := []string{"container-a", "container-b", "id-anotherunnamed", "id-unnamed"}
		if got := controlNetworkEndpoints(nw); !reflect.DeepEqual(got, want) {
			t.Fatalf("controlNetworkEndpoints = %v, want %v", got, want)
		}
	})
}
