//go:build !integration && !e2e

package runtime

import (
	"testing"

	"relay/internal/runtime/plan"
)

// TestBootstrapHashCoversBeforeSourceInstall pins that the source-independent
// build commands join the relay.bootstrap identity: an image built with a
// different or missing BeforeSourceInstall step (e.g. a changed managed OTel or
// zuvloop install under an unchanged source tag) must report a stale label and
// rebuild instead of being reused. BeforeSourceInstall is the new phase the
// hash must see; the post-source Install phase is pinned by
// TestBootstrapHashChangesWithInjectedContent.
func TestBootstrapHashCoversBeforeSourceInstall(t *testing.T) {
	hash := func(p plan.BuildPlan) string {
		t.Helper()
		got, err := bootstrapHash(p, "amd64")
		if err != nil {
			t.Fatalf("bootstrapHash: %v", err)
		}
		return got
	}

	base := plan.BuildPlan{
		Files:      []plan.File{{Path: "/relay/bootstrap.py", Content: []byte("boot")}},
		Entrypoint: []string{"python", "-u", "/relay/bootstrap.py"},
	}
	orig := hash(base)

	withInstall := base
	withInstall.BeforeSourceInstall = []string{"uv pip install --system --no-cache 'opentelemetry-api>=1.16,<2'"}
	if got := hash(withInstall); got == orig {
		t.Error("adding a BeforeSourceInstall command must change the bootstrap hash")
	}

	changed := withInstall
	changed.BeforeSourceInstall = []string{"uv pip install --system --no-cache 'opentelemetry-api>=1.17,<2'"}
	if got := hash(changed); got == hash(withInstall) {
		t.Error("changing a BeforeSourceInstall command must change the bootstrap hash")
	}
}
