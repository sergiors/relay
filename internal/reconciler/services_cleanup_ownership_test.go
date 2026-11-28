//go:build !integration && !e2e

package reconciler

import (
	"maps"
	"testing"
)

// TestServiceContainerOwnedBy pins the strict ownership predicate used by the
// Docker integration cleanup. Matching a returned container by App or name alone
// is not enough: only the complete relay.type + relay.app + relay.node_id label
// set proves this test owns it.
func TestServiceContainerOwnedBy(t *testing.T) {
	const (
		app    = "svc-env-abc"
		nodeID = "test-host"
	)
	own := map[string]string{
		testLabelType:   "service",
		testLabelApp:    app,
		testLabelNodeID: nodeID,
		"relay.service": "app-service",
	}
	with := func(key, value string) map[string]string {
		labels := maps.Clone(own)
		labels[key] = value
		return labels
	}
	without := func(key string) map[string]string {
		labels := maps.Clone(own)
		delete(labels, key)
		return labels
	}

	tests := []struct {
		name   string
		labels map[string]string
		app    string
		nodeID string
		want   bool
	}{
		{name: "own service container", labels: own, app: app, nodeID: nodeID, want: true},
		{name: "nil labels", labels: nil, app: app, nodeID: nodeID},
		{name: "invocation container with same app", labels: with(testLabelType, "event"), app: app, nodeID: nodeID},
		{name: "unknown container type", labels: with(testLabelType, "foreign"), app: app, nodeID: nodeID},
		{name: "missing container type", labels: without(testLabelType), app: app, nodeID: nodeID},
		{name: "same type, different app", labels: with(testLabelApp, "other-app"), app: app, nodeID: nodeID},
		{name: "missing app label", labels: without(testLabelApp), app: app, nodeID: nodeID},
		{name: "same app, different node identity", labels: with(testLabelNodeID, "other-host"), app: app, nodeID: nodeID},
		{name: "missing nodeID label", labels: without(testLabelNodeID), app: app, nodeID: nodeID},
		{name: "empty app argument", labels: with(testLabelApp, ""), app: "", nodeID: nodeID},
		{name: "empty nodeID argument", labels: with(testLabelNodeID, ""), app: app, nodeID: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := serviceContainerOwnedBy(tt.labels, tt.app, tt.nodeID); got != tt.want {
				t.Errorf("serviceContainerOwnedBy(%v, %q, %q) = %t, want %t", tt.labels, tt.app, tt.nodeID, got, tt.want)
			}
		})
	}
}
