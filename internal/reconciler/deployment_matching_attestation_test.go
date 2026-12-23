//go:build !integration && !e2e

package reconciler

import (
	"testing"

	"relay/internal/runner"
)

// TestDeploymentMatchingAttestationTracksConvergedGeneration pins the
// registry-generation attestation lifecycle: installing an authorization clears
// attestation and records every required app; each reconciler pass clears only
// its own name; the registry is attested only when all required names have
// reconciled under that authorization epoch; and a stale epoch cannot attest a
// newer generation.
func TestDeploymentMatchingAttestationTracksConvergedGeneration(t *testing.T) {
	root := t.TempDir()
	dirA := writeFnDir(t, root, "alpha")
	dirB := writeFnDir(t, root, "beta")
	b := &fakeBuilder{}
	r, reg := newTestReconciler(t, root, b, []*runner.PreparedApp{
		initialFn("alpha", dirA),
		initialFn("beta", dirB),
	}, nil)
	fpA, tidA := authorizationFor(t, root, "alpha")
	fpB, tidB := authorizationFor(t, root, "beta")

	r.SetDeploymentAuthorization(2,
		map[string]string{"alpha": fpA, "beta": fpB},
		map[string]string{"alpha": tidA, "beta": tidB}, nil)
	if gen, attested := reg.DeploymentGeneration(); gen != 2 || attested {
		t.Fatalf("generation = (%d, attested %v), want (2, false) before reconciliation", gen, attested)
	}
	epoch := r.deploymentEpoch
	if len(r.deploymentRequired) != 2 {
		t.Fatalf("required apps = %v, want alpha and beta", r.deploymentRequired)
	}

	r.reconcileApp("alpha")
	if len(r.deploymentRequired) != 1 {
		t.Fatalf("required after alpha = %v, want beta only", r.deploymentRequired)
	}
	if gen, attested := reg.DeploymentGeneration(); gen != 2 || attested {
		t.Fatalf("partial convergence attested generation = (%d, %v), want unattested", gen, attested)
	}

	r.reconcileApp("beta")
	if len(r.deploymentRequired) != 0 {
		t.Fatalf("required after beta = %v, want none", r.deploymentRequired)
	}
	if gen, attested := reg.DeploymentGeneration(); gen != 2 || !attested {
		t.Fatalf("generation after full reconciliation = (%d, attested %v), want attested 2", gen, attested)
	}

	// A newer authorization clears attestation; an old epoch cannot attest it.
	r.SetDeploymentAuthorization(3,
		map[string]string{"alpha": fpA, "beta": fpB},
		map[string]string{"alpha": tidA, "beta": tidB}, nil)
	if gen, attested := reg.DeploymentGeneration(); gen != 3 || attested {
		t.Fatalf("new authorization generation = (%d, attested %v), want unattested 3", gen, attested)
	}
	r.noteDeploymentMatchingReady("alpha", 3, epoch)
	r.noteDeploymentMatchingReady("beta", 3, epoch)
	if gen, attested := reg.DeploymentGeneration(); gen != 3 || attested {
		t.Fatalf("stale epoch attested generation = (%d, attested %v), want unattested 3", gen, attested)
	}

	// Startup-style attestation proves an already validated generation.
	r.MarkDeploymentMatchingReady(3)
	if gen, attested := reg.DeploymentGeneration(); gen != 3 || !attested {
		t.Fatalf("MarkDeploymentMatchingReady = (%d, attested %v), want attested 3", gen, attested)
	}
	// Stale attestation for an older generation is ignored.
	r.SetDeploymentAuthorization(4, nil, nil, nil)
	r.MarkDeploymentMatchingReady(3)
	if gen, attested := reg.DeploymentGeneration(); gen != 4 || attested {
		t.Fatalf("stale startup attestation = (%d, attested %v), want unattested 4", gen, attested)
	}
}
