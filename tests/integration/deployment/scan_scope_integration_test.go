//go:build integration

package deployment_test

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/deployment"
	"relay/internal/state"
	"relay/internal/testutil"
)

// TestConvergencePassesNeverScanAppsTree pins the scanner's scope: the
// desired-poll/retry/wake convergence passes only re-read the shared desired
// row and never load /apps when the desired revision equals the applied one —
// the bounded drift backstop is the loop's only filesystem scanner, which the
// control subtest proves by inverting the drift interval.
func TestConvergencePassesNeverScanAppsTree(t *testing.T) {
	t.Run("unchanged desired/applied passes perform no scan", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		var loadCalls atomic.Int64
		cfg := env.cfg
		// Fast convergence cadences, drift cadence an hour away: every pass in
		// this window comes from the poll ticker or an explicit wake.
		cfg.PollInterval = 10 * time.Millisecond
		cfg.RetryInterval = 10 * time.Millisecond
		cfg.DriftInterval = time.Hour
		cfg.LoadApps = func(string) ([]app.App, []app.LoadIssue, error) {
			loadCalls.Add(1)
			return nil, nil, nil
		}
		seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne)
		ctx := context.Background()

		c := deployment.New(cfg)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		// Desired equals applied (generation AND commit), so every pass takes
		// the unchanged-generation fast path. A clean startup observed no
		// failure, so nothing can arm retryable work either.
		publishDesired(t, env.st, commitOne, "main")
		baseline := readDeploymentNode(t, env)
		if n := logOccurrences(env.log, "materialization failed") +
			logOccurrences(env.log, "read desired revision failed"); n != 0 {
			t.Fatalf("startup failures = %d, want 0 after a clean observation:\n%s",
				n, env.log.String())
		}

		runCtx, cancel := context.WithCancel(ctx)
		t.Cleanup(cancel)
		done := c.Start(runCtx, nil, nil)
		for i := 0; i < 5; i++ {
			c.Wake()
		}
		// Let the 10ms poll ticks and the queued wakes run several passes.
		select {
		case <-time.After(300 * time.Millisecond):
		}
		if n := loadCalls.Load(); n != 0 {
			t.Fatalf("LoadApps calls = %d, want 0: an unchanged desired/applied "+
				"pass must not scan /apps (only the drift backstop may)", n)
		}
		after := readDeploymentNode(t, env)
		if after.Incarnation != baseline.Incarnation || after.Phase != baseline.Phase {
			t.Fatalf("node progress moved %+v -> %+v; an unchanged pass must not "+
				"rematerialize", baseline, after)
		}

		// Prove the loop actually processed wake passes during the window: a
		// failed desired read is reported by exactly the pass that would have
		// armed the retry state — and that pass still performs no scan.
		if err := env.st.Close(); err != nil {
			t.Fatalf("close state: %v", err)
		}
		c.Wake()
		waitLog(t, env, "read desired revision failed")
		if n := loadCalls.Load(); n != 0 {
			t.Fatalf("LoadApps calls after failed desired reads = %d, want 0", n)
		}

		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("coordinator loop did not exit after cancellation")
		}
	})

	t.Run("control: the drift cadence performs the scan", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		var loadCalls atomic.Int64
		cfg := env.cfg
		cfg.PollInterval = time.Hour
		cfg.RetryInterval = time.Hour
		cfg.DriftInterval = 30 * time.Millisecond
		cfg.LoadApps = func(string) ([]app.App, []app.LoadIssue, error) {
			loadCalls.Add(1)
			return nil, nil, nil
		}
		seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne)

		c := deployment.New(cfg)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		done := c.Start(ctx, nil, nil)

		// With poll and retry an hour away, any scan can only come from the
		// drift backstop — proving the counting seam above observes every
		// /apps load the loop performs.
		testutil.WaitFor(t, 5*time.Second, "drift backstop scan", func() bool {
			return loadCalls.Load() > 0
		})

		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("coordinator loop did not exit after cancellation")
		}
	})
}

// TestCheckDriftSkipsAppsVerifiedByReconciler pins the verification-ledger
// contract of the independent drift backstop: the ledger window is exactly one
// drift interval, an authorized app the reconciler verified within that window
// is never re-hashed (its bytes are neither trusted nor re-compared here — the
// reconciler owns that verdict), an app outside the window IS hashed so local
// edits are still detected, and the root name audit (a missing authorized app)
// never trusts the ledger.
func TestCheckDriftSkipsAppsVerifiedByReconciler(t *testing.T) {
	env := newCoordinatorEnv(t)
	fingerprint, templateID := writeCoordinatorApp(t, env.cfg.AppsDir, "fn")
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
		seededApp{name: "fn", fingerprint: fingerprint, templateID: templateID,
			phase: state.DeploymentAppPending})
	builtAt := time.Now()

	cfg := env.cfg
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = time.Hour
	cfg.DriftInterval = 100 * time.Millisecond
	c := deployment.New(cfg)
	ctx := context.Background()
	if _, err := c.ObserveStartup(ctx); err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}

	// The ledger models the reconciler's contract: an entry counts only when
	// it was recorded at or after the window boundary the check asks for — the
	// same freshness cutoff the coordinator applies to its own previous check.
	// The gate parks the loop inside check 2's query so the no-claim assertion
	// below observes check 1's verdict alone.
	verifiedAt := time.Now()
	var forceCover atomic.Bool
	windows, release := gatedLedger(t, c, func(since time.Time) map[string]struct{} {
		if forceCover.Load() {
			return map[string]struct{}{"fn": {}}
		}
		if !verifiedAt.Before(since) {
			return map[string]struct{}{"fn": {}}
		}
		return nil
	})

	// A local edit lands, but the reconciler already verified "fn" just before
	// it: check 1's window reaches back to construction, so it trusts the fresh
	// verification and must not hash the drifted bytes. Check 2's window starts
	// at check 1 — after the verification — so nothing is trusted anymore and
	// the edit is detected: exactly one tick late, never silently.
	indexPath := filepath.Join(env.cfg.AppsDir, "fn", "index.js")
	if err := os.WriteFile(indexPath,
		[]byte("export function hi(e, context){ /* drifted */ }\n"), 0o644); err != nil {
		t.Fatalf("edit app: %v", err)
	}
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)
	runCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	done := c.Start(runCtx, nil, nil)

	firstWindow := awaitLedgerWindow(t, windows)
	if firstWindow.Before(builtAt) || firstWindow.After(time.Now()) {
		t.Fatalf("first ledger window since = %v, want the construction boundary "+
			"in [%v, %v]", firstWindow, builtAt, time.Now())
	}
	secondWindow := awaitLedgerWindow(t, windows) // check 1 is now complete;
	// check 2 is parked pre-verdict, so only check 1 could have claimed.
	if node := readDeploymentNode(t, env); node.Incarnation != baseline.Incarnation {
		t.Fatalf("check trusted a fresh verification yet claimed an attempt "+
			"(incarnation %d -> %d)", baseline.Incarnation, node.Incarnation)
	}
	if secondWindow.Before(firstWindow) {
		t.Fatalf("second window since = %v, want a boundary no earlier than the "+
			"first (%v): a verification must never be re-trusted", secondWindow,
			firstWindow)
	}
	release()
	waitDeploymentNode(t, env, "edit hashed outside the verification window",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not exit after cancellation")
	}

	// The name audit never trusts the ledger: a missing authorized app is
	// drift even when the ledger marks it verified. The loop is stopped, so
	// the removal and the covering verdict land atomically between checks.
	if err := os.RemoveAll(filepath.Join(env.cfg.AppsDir, "fn")); err != nil {
		t.Fatalf("remove app: %v", err)
	}
	forceCover.Store(true)
	afterRemoval := readDeploymentNode(t, env)
	runCtx2, cancel2 := context.WithCancel(ctx)
	t.Cleanup(cancel2)
	done2 := c.Start(runCtx2, nil, nil)
	waitDeploymentNode(t, env, "missing authorized app detected despite the ledger",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > afterRemoval.Incarnation
		})
	cancel2()
	select {
	case <-done2:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not exit after cancellation")
	}
}
