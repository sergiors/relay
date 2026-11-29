//go:build integration

package deployment_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/deployment"
	"relay/internal/state"
)

// The drift backstop's ReadTemplateSource classification end to end: a
// TRANSIENT template read failure (permissions) requests nothing — it says
// nothing about the bytes, so the reconciler's retry owns it — while every
// deterministic outcome (the template is missing, replaced by a symlink, or
// its bytes no longer match the authorization) requests re-materialization.
//
// Each phase runs its own coordinator-loop lifetime so exactly one filesystem
// state is ever under check: negative phases are observed as several completed
// checks claiming nothing (through the verification-ledger callback, which
// runs once per check on the serial loop), positive phases as a fresh
// materialization-attempt claim. Filesystem mutations happen while the loop is
// stopped, so no check can ever observe a transitional tree.
func TestDriftCheckKicksOnDeterministicTemplateReadsOnly(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as uid 0: read permission is not enforced")
	}
	env, fn := newDriftAuditEnv(t, nil)
	ctx := context.Background()
	templatePath := filepath.Join(fn.Dir, "template.yaml")
	original, err := os.ReadFile(templatePath)
	if err != nil {
		t.Fatalf("read template: %v", err)
	}
	restore := func() {
		if err := os.Remove(templatePath); err != nil && !os.IsNotExist(err) {
			t.Fatalf("remove template: %v", err)
		}
		if err := os.WriteFile(templatePath, original, 0o644); err != nil {
			t.Fatalf("restore template: %v", err)
		}
	}

	cfg := env.cfg
	// The seam fixes the loader's view so each check reaches the per-app
	// ReadTemplateSource call under test, whatever the filesystem currently
	// looks like.
	cfg.LoadApps = loadAppsSeam([]app.App{fn}, nil)
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = time.Hour
	cfg.DriftInterval = 50 * time.Millisecond
	c := deployment.New(cfg)
	if _, err := c.ObserveStartup(ctx); err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)

	// The ledger callback is only the per-check barrier here (a nil verdict
	// keeps the full check, exactly like no ledger at all).
	windows, observe := ledgerWindows()
	c.SetVerificationLedger(func(since time.Time) map[string]struct{} {
		observe(since)
		return nil
	})

	var curCancel context.CancelFunc
	var curDone <-chan struct{}
	startLoop := func() {
		t.Helper()
		loopCtx, cancel := context.WithCancel(ctx)
		curCancel = cancel
		curDone = c.Start(loopCtx, nil, nil)
		t.Cleanup(func() {
			cancel()
			select {
			case <-curDone:
			case <-time.After(5 * time.Second):
				t.Error("coordinator loop did not stop after cancellation")
			}
		})
	}
	stopLoop := func() {
		t.Helper()
		curCancel()
		select {
		case <-curDone:
		case <-time.After(5 * time.Second):
			t.Fatal("coordinator loop did not stop after cancellation")
		}
	}

	// expectStable runs the backstop through several completed checks and
	// fails if any of them requested re-materialization. Receipt of the fourth
	// window proves three checks completed (the loop is serial and a claimed
	// attempt follows its request immediately); the extra interval bounds an
	// in-flight claim before the verdict is read. The loop is then stopped so
	// the next mutation cannot race a check.
	expectStable := func(what string) {
		t.Helper()
		startLoop()
		for i := 0; i < 4; i++ {
			awaitLedgerWindow(t, windows)
		}
		select {
		case <-time.After(150 * time.Millisecond):
		}
		if node := readDeploymentNode(t, env); node.Incarnation != baseline.Incarnation {
			t.Fatalf("%s: drift backstop claimed an attempt (incarnation %d -> %d)",
				what, baseline.Incarnation, node.Incarnation)
		}
		stopLoop()
	}
	// expectClaim starts the loop over the current tree and waits until a
	// check requests re-materialization, observed as a fresh attempt claim
	// above `above`, then stops the loop. It returns the claimed row for use
	// as the next threshold.
	expectClaim := func(above state.DeploymentNodeProgress, what string) state.DeploymentNodeProgress {
		t.Helper()
		startLoop()
		claimed := waitDeploymentNode(t, env, what, func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > above.Incarnation
		})
		stopLoop()
		return claimed
	}

	// Control: the tree still matches the authorization byte-for-byte.
	expectStable("matching tree")

	// A transient read failure requests nothing: an unreadable template says
	// nothing about its bytes.
	if err := os.Chmod(templatePath, 0o000); err != nil {
		t.Fatalf("chmod template: %v", err)
	}
	expectStable("transient template read failure")
	if err := os.Chmod(templatePath, 0o644); err != nil {
		t.Fatalf("restore template mode: %v", err)
	}
	expectStable("tree after the permissions were restored")

	// A missing template is deterministic drift: the authorized bytes are gone.
	if err := os.Remove(templatePath); err != nil {
		t.Fatalf("remove template: %v", err)
	}
	missing := expectClaim(baseline, "missing template")
	restore()

	// A symlinked template is deterministic invalid input (ErrInvalidPath).
	if err := os.Remove(templatePath); err != nil {
		t.Fatalf("remove template: %v", err)
	}
	if err := os.Symlink(filepath.Join(fn.Dir, "elsewhere.yaml"), templatePath); err != nil {
		t.Fatalf("symlink template: %v", err)
	}
	symlinked := expectClaim(missing, "symlinked template")
	restore()

	// Changed bytes under the same path are drift even when the content
	// fingerprint would not notice (runtime-only template fields).
	if err := os.WriteFile(templatePath,
		append(append([]byte(nil), original...), []byte("# local drift\n")...),
		0o644); err != nil {
		t.Fatalf("edit template: %v", err)
	}
	expectClaim(symlinked, "changed template bytes")
}
