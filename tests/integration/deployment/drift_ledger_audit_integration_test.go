//go:build integration

package deployment_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/deployment"
	"relay/internal/reconciler"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/state"
	"relay/internal/testutil"
)

// ledgerWindows returns a channel that receives the window boundary of every
// verification-ledger query the drift backstop makes (exactly one per check),
// plus a send helper that never blocks the coordinator loop.
func ledgerWindows() (windows <-chan time.Time, observe func(time.Time)) {
	ch := make(chan time.Time, 32)
	return ch, func(since time.Time) {
		select {
		case ch <- since:
		default:
		}
	}
}

// awaitLedgerWindow waits for the next verification-ledger window query.
func awaitLedgerWindow(t *testing.T, windows <-chan time.Time) time.Time {
	t.Helper()
	select {
	case since := <-windows:
		return since
	case <-time.After(5 * time.Second):
		t.Fatal("the drift backstop never queried the verification ledger")
	}
	return time.Time{}
}

// gatedLedger installs a verification-ledger verdict that PARKS the
// coordinator loop inside its second window query until the returned release
// func runs: the test receives both windows, then reads the claim row knowing
// check 1 is fully complete and check 2 has produced no verdict yet — so any
// claim visible at that moment came from check 1 alone. Later queries pass
// straight through. release is registered with t.Cleanup the moment the gate
// exists, so any failure path unblocks the parked loop; callers register their
// context cancel right after creating it, and because cleanup runs LIFO the
// loop is cancelled before the barrier is released — no stuck goroutine, no
// 30-second park. The bound inside the wait is only a last-resort guard for a
// cleanup that somehow never runs.
func gatedLedger(
	t *testing.T,
	c *deployment.Coordinator,
	verdict func(time.Time) map[string]struct{},
) (windows <-chan time.Time, release func()) {
	t.Helper()
	wch := make(chan time.Time, 8)
	gate := make(chan struct{})
	var released sync.Once
	queries := 0
	release = func() { released.Do(func() { close(gate) }) }
	t.Cleanup(release)
	c.SetVerificationLedger(func(since time.Time) map[string]struct{} {
		queries++
		select {
		case wch <- since:
		default:
		}
		if queries == 2 {
			select {
			case <-gate:
			case <-time.After(30 * time.Second):
			}
		}
		return verdict(since)
	})
	return wch, release
}

// expectDriftClaimed starts the coordinator loop (shared revision equal to the
// applied one, every periodic cadence an hour except the drift backstop the
// caller configured) and waits until a drift check requests re-materialization,
// observed as the loop claiming a fresh materialization attempt. Only a forced
// drift pass can claim while the fast path holds, so the claim is exactly the
// backstop's verdict.
func expectDriftClaimed(t *testing.T, env *coordinatorEnv, c *deployment.Coordinator) {
	t.Helper()
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)
	ctx, cancel := context.WithCancel(context.Background())
	done := c.Start(ctx, nil, nil)
	waitDeploymentNode(t, env, "drift-triggered re-materialization attempt",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
}

// expectNoDriftClaim runs the coordinator's drift backstop against the fixed
// loader view through several completed checks and fails if any of them
// requests re-materialization. The ledger callback doubles as the check
// barrier: the receipt of the FOURTH window query proves three checks ran to
// completion (the loop is serial), and any claim they requested would already
// have been consumed and claimed before that receipt — plus one extra
// interval as a failure bound for an in-flight claim.
func expectNoDriftClaim(
	t *testing.T,
	env *coordinatorEnv,
	c *deployment.Coordinator,
	verdict func(time.Time) map[string]struct{},
) {
	t.Helper()
	windows, observe := ledgerWindows()
	c.SetVerificationLedger(func(since time.Time) map[string]struct{} {
		observe(since)
		if verdict != nil {
			return verdict(since)
		}
		return nil
	})
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)
	ctx, cancel := context.WithCancel(context.Background())
	done := c.Start(ctx, nil, nil)
	for i := 0; i < 4; i++ {
		awaitLedgerWindow(t, windows)
	}
	select {
	case <-time.After(150 * time.Millisecond):
	}
	if after := readDeploymentNode(t, env); after.Incarnation != baseline.Incarnation {
		t.Fatalf("drift backstop claimed an attempt (incarnation %d -> %d) where the "+
			"check must request nothing", baseline.Incarnation, after.Incarnation)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
}

// TestDriftCheckTrustedVerificationIsSkippedOnceThenHashed pins the recency
// cutoff of the independent backstop: a reconciliation verification is trusted
// by exactly ONE check (the window whose previous-check boundary contains it),
// so a verification made just before a missed edit defers the coordinator's
// hash to the next drift tick — the edit is still detected, bounded by one
// extra tick — while the window itself advances monotonically so the same
// verification can never be re-trusted.
func TestDriftCheckTrustedVerificationIsSkippedOnceThenHashed(t *testing.T) {
	env, fn := newDriftAuditEnv(t, nil)
	fnDir := filepath.Join(env.cfg.AppsDir, "fn")

	cfg := env.cfg
	cfg.LoadApps = loadAppsSeam([]app.App{fn}, nil)
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = time.Hour
	cfg.DriftInterval = 100 * time.Millisecond
	builtAt := time.Now()
	c := deployment.New(cfg)
	if _, err := c.ObserveStartup(context.Background()); err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	// The ledger models the reconciler's contract: an entry counts only when
	// it was recorded at or after the window boundary the check asks for.
	verifiedAt := time.Now()
	windows, release := gatedLedger(t, c, func(since time.Time) map[string]struct{} {
		if verifiedAt.IsZero() || verifiedAt.Before(since) {
			return nil
		}
		return map[string]struct{}{"fn": {}}
	})

	// The reconciler verifies fn's content, then an edit lands immediately
	// after — the missed-edit window the cutoff can skip. The ledger parks the
	// loop inside check 2's window query: at the second receive, check 1 is
	// complete and check 2 has requested nothing yet, so the claim row observes
	// exactly check 1's verdict.
	if err := os.WriteFile(filepath.Join(fnDir, "index.js"),
		[]byte("export function hi(e, context){ /* missed edit */ }\n"), 0o644); err != nil {
		t.Fatalf("edit app: %v", err)
	}
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := c.Start(ctx, nil, nil)

	// Check 1: its window reaches back to construction, so it trusts the fresh
	// verification and must NOT hash the (already drifted) bytes. The ledger
	// parks the loop inside check 2's query, so at the second receive check 1 is
	// complete and check 2 has requested nothing: the claim row observes check
	// 1's verdict alone.
	firstWindow := awaitLedgerWindow(t, windows)
	secondWindow := awaitLedgerWindow(t, windows)
	if node := readDeploymentNode(t, env); node.Incarnation != baseline.Incarnation {
		t.Fatalf("first check claimed an attempt (incarnation %d -> %d) while "+
			"trusting a fresh verification", baseline.Incarnation, node.Incarnation)
	}

	// Check 2 (released): the window now starts at check 1, which is after the
	// verification. The entry no longer counts, the bytes are hashed, and the
	// edit is detected — exactly one tick late, never silently.
	release()
	waitDeploymentNode(t, env, "edit detected by the next drift check",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})

	if firstWindow.Before(builtAt) || firstWindow.After(time.Now()) {
		t.Fatalf("first window since = %v, want the construction boundary in [%v, %v]",
			firstWindow, builtAt, time.Now())
	}
	if secondWindow.Before(firstWindow) {
		t.Fatalf("second window since = %v, want a boundary no earlier than the "+
			"first (%v): a verification must never be re-trusted", secondWindow,
			firstWindow)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
}

// TestDriftCheckHashesOnlyAppsOutsideTheLedger pins the steady-state split of
// the backstop: authorized apps the reconciler verified in the current window
// are never hashed a second time — even when their bytes now differ, because
// the reconciler's own drift report already requested restoration — while an
// authorized app outside the ledger IS hashed and detected, no matter how many
// other apps the ledger covers. The ledger's verdict changes with its query
// index (covering both apps on the first check, only "fn" afterwards), so each
// check's scope is fixed before the check runs.
func TestDriftCheckHashesOnlyAppsOutsideTheLedger(t *testing.T) {
	env := newCoordinatorEnv(t)
	fnFP, fnTID := writeCoordinatorApp(t, env.cfg.AppsDir, "fn")
	extraFP, extraTID := writeCoordinatorApp(t, env.cfg.AppsDir, "extra")
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
		seededApp{name: "fn", fingerprint: fnFP, templateID: fnTID,
			phase: state.DeploymentAppPending},
		seededApp{name: "extra", fingerprint: extraFP, templateID: extraTID,
			phase: state.DeploymentAppPending},
	)
	fnApp := coordinatorAppFor(t, env.cfg.AppsDir, "fn")
	extraApp := coordinatorAppFor(t, env.cfg.AppsDir, "extra")

	cfg := env.cfg
	cfg.LoadApps = loadAppsSeam([]app.App{fnApp, extraApp}, nil)
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = time.Hour
	cfg.DriftInterval = 100 * time.Millisecond
	c := deployment.New(cfg)
	if _, err := c.ObserveStartup(context.Background()); err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}

	// Both apps drift locally after the reconciler verified them.
	for _, name := range []string{"fn", "extra"} {
		if err := os.WriteFile(filepath.Join(env.cfg.AppsDir, name, "index.js"),
			[]byte("export function hi(e, context){ /* local edit */ }\n"), 0o644); err != nil {
			t.Fatalf("edit %s: %v", name, err)
		}
	}

	// Ledger covers both within the window on check 1: no source hash, no
	// claim — the reconciler's own drift report is the requested restore, and
	// re-hashing here would duplicate that work. From check 2 on, "fn" alone
	// is covered: only "extra" is hashed, and its drift is detected despite
	// the other skip.
	// The ledger's verdict runs on the serial loop, so a plain counter fixes
	// each check's scope before the check starts: check 1 covers both apps,
	// later checks cover "fn" alone. The loop parks inside check 2's query, so
	// at the second receive check 1 is complete and check 2 has requested
	// nothing.
	covered := 0
	windows, release := gatedLedger(t, c, func(time.Time) map[string]struct{} {
		covered++
		if covered == 1 {
			return map[string]struct{}{"fn": {}, "extra": {}}
		}
		return map[string]struct{}{"fn": {}}
	})
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := c.Start(ctx, nil, nil)

	awaitLedgerWindow(t, windows) // check 1 started with both apps covered
	awaitLedgerWindow(t, windows) // check 1 is complete; check 2 is parked pre-verdict
	if node := readDeploymentNode(t, env); node.Incarnation != baseline.Incarnation {
		t.Fatalf("steady-state check claimed an attempt (incarnation %d -> %d): a "+
			"fully verified set must not be re-hashed", baseline.Incarnation,
			node.Incarnation)
	}
	release()
	waitDeploymentNode(t, env, "unverified app hashed despite a partially covered ledger",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
}

// TestDriftCheckInvalidAndLocalOnlyIssueMatrix pins the loader-issue half of
// the independent check against applied.Invalid/InvalidTemplates: a missing
// desired-invalid app is drift, deterministic identity changes on a
// desired-invalid app are drift, while an unchanged or identity-less
// (transient) desired-invalid issue stays with the reconciler's retry, and a
// local-only unloadable entry is unauthorized content. Each subtest fixes the
// loader's view and drives the real backstop ticks: positive verdicts are
// observed as a claimed re-materialization attempt, negative verdicts as
// several completed checks claiming nothing.
func TestDriftCheckInvalidAndLocalOnlyIssueMatrix(t *testing.T) {
	ctx := context.Background()

	// badIdentity is the loader view of the fixture's "bad" app directory.
	badIdentity := func(t *testing.T, env *coordinatorEnv) app.App {
		t.Helper()
		return coordinatorAppFor(t, env.cfg.AppsDir, "bad")
	}

	t.Run("missing desired-invalid app is drift", func(t *testing.T) {
		env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
			return invalidBadRow(writeInvalidBad(t, appsDir))
		})
		// The loader no longer sees bad at all: its directory vanished from
		// the materialized tree, and only the authorization still names it.
		cfg := env.cfg
		cfg.LoadApps = loadAppsSeam([]app.App{fn}, nil)
		cfg.PollInterval = time.Hour
		cfg.RetryInterval = time.Hour
		cfg.DriftInterval = 50 * time.Millisecond
		c := deployment.New(cfg)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		expectDriftClaimed(t, env, c)
	})

	t.Run("changed invalid identity is drift", func(t *testing.T) {
		env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
			return invalidBadRow(writeInvalidBad(t, appsDir))
		})
		badDir := filepath.Join(env.cfg.AppsDir, "bad")
		if err := os.WriteFile(filepath.Join(badDir, "template.yaml"),
			[]byte("runtime: python9.1\n"), 0o644); err != nil {
			t.Fatalf("edit invalid template: %v", err)
		}
		changed, err := app.ReadTemplateSource(env.cfg.AppsDir, "bad")
		if err != nil {
			t.Fatalf("template source bad: %v", err)
		}
		cfg := env.cfg
		cfg.LoadApps = loadAppsSeam([]app.App{fn}, []app.LoadIssue{{
			Name: "bad", Err: errors.New("runtime python9.1 is unknown"),
			Identity: changed.Identity,
		}})
		cfg.PollInterval = time.Hour
		cfg.RetryInterval = time.Hour
		cfg.DriftInterval = 50 * time.Millisecond
		c := deployment.New(cfg)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		expectDriftClaimed(t, env, c)
	})

	t.Run("unchanged invalid identity stays with the reconciler", func(t *testing.T) {
		env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
			return invalidBadRow(writeInvalidBad(t, appsDir))
		})
		recorded, err := app.ReadTemplateSource(env.cfg.AppsDir, "bad")
		if err != nil {
			t.Fatalf("template source bad: %v", err)
		}
		cfg := env.cfg
		cfg.LoadApps = loadAppsSeam([]app.App{fn}, []app.LoadIssue{{
			Name: "bad", Err: errors.New("runtime python9.9 is unknown"),
			Identity: recorded.Identity,
		}})
		cfg.PollInterval = time.Hour
		cfg.RetryInterval = time.Hour
		cfg.DriftInterval = 50 * time.Millisecond
		c := deployment.New(cfg)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		expectNoDriftClaim(t, env, c, nil)
	})

	t.Run("transient empty-identity issue on a desired-invalid stays with the reconciler",
		func(t *testing.T) {
			env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
				return invalidBadRow(writeInvalidBad(t, appsDir))
			})
			// An empty local identity says nothing about the bytes: even had
			// the deterministic bytes changed, a read failure must not request
			// a restore from evidence it never observed.
			cfg := env.cfg
			cfg.LoadApps = loadAppsSeam([]app.App{fn}, []app.LoadIssue{{
				Name: "bad", Err: errors.New("permission denied"), Identity: "",
			}})
			cfg.PollInterval = time.Hour
			cfg.RetryInterval = time.Hour
			cfg.DriftInterval = 50 * time.Millisecond
			c := deployment.New(cfg)
			if _, err := c.ObserveStartup(ctx); err != nil {
				t.Fatalf("ObserveStartup: %v", err)
			}
			expectNoDriftClaim(t, env, c, nil)
		})

	t.Run("unverifiable invalid identity requests re-authorization", func(t *testing.T) {
		env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
			// Materialization could not read/hash bad's template, so no
			// materialized identity was recorded (empty templateID on the row).
			writeInvalidBad(t, appsDir)
			return invalidBadRow("")
		})
		local, err := app.ReadTemplateSource(env.cfg.AppsDir, "bad")
		if err != nil {
			t.Fatalf("template source bad: %v", err)
		}
		if local.Identity == "" {
			t.Fatal("precondition: the local invalid bytes must hash to an identity")
		}
		// The loader deterministically hashes local invalid bytes, but there
		// is nothing recorded to compare against: unverifiable local invalid
		// content must request re-authorization of the exact shared SHA.
		cfg := env.cfg
		cfg.LoadApps = loadAppsSeam([]app.App{fn}, []app.LoadIssue{{
			Name: "bad", Err: errors.New("runtime python9.9 is unknown"),
			Identity: local.Identity,
		}})
		cfg.PollInterval = time.Hour
		cfg.RetryInterval = time.Hour
		cfg.DriftInterval = 50 * time.Millisecond
		c := deployment.New(cfg)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		expectDriftClaimed(t, env, c)
	})

	t.Run("empty issue identity with nothing recorded stays transient", func(t *testing.T) {
		env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
			writeInvalidBad(t, appsDir)
			return invalidBadRow("")
		})
		// A read failure produces no identity at all: with nothing recorded
		// and nothing observed, there is no evidence about the bytes either
		// way, so the transient stays with the reconciler's retry.
		cfg := env.cfg
		cfg.LoadApps = loadAppsSeam([]app.App{fn}, []app.LoadIssue{{
			Name: "bad", Err: errors.New("permission denied"), Identity: "",
		}})
		cfg.PollInterval = time.Hour
		cfg.RetryInterval = time.Hour
		cfg.DriftInterval = 50 * time.Millisecond
		c := deployment.New(cfg)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		expectNoDriftClaim(t, env, c, nil)
	})

	t.Run("transient empty-identity issue on an authorized app is drift", func(t *testing.T) {
		env, _ := newDriftAuditEnv(t, nil)
		// The name audit never needs content evidence: an authorized app the
		// loader cannot read at all is drift regardless of identity.
		cfg := env.cfg
		cfg.LoadApps = loadAppsSeam(nil, []app.LoadIssue{{
			Name: "fn", Err: errors.New("permission denied"), Identity: "",
		}})
		cfg.PollInterval = time.Hour
		cfg.RetryInterval = time.Hour
		cfg.DriftInterval = 50 * time.Millisecond
		c := deployment.New(cfg)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		expectDriftClaimed(t, env, c)
	})

	t.Run("local-only unloadable addition is drift", func(t *testing.T) {
		env, fn := newDriftAuditEnv(t, nil)
		junkDir := filepath.Join(env.cfg.AppsDir, "junk")
		if err := os.MkdirAll(junkDir, 0o755); err != nil {
			t.Fatalf("mkdir junk: %v", err)
		}
		if err := os.WriteFile(filepath.Join(junkDir, "template.yaml"),
			[]byte("runtime: python9.9\n"), 0o644); err != nil {
			t.Fatalf("write junk template: %v", err)
		}
		junk, err := app.ReadTemplateSource(env.cfg.AppsDir, "junk")
		if err != nil {
			t.Fatalf("template source junk: %v", err)
		}
		cfg := env.cfg
		cfg.LoadApps = loadAppsSeam([]app.App{fn}, []app.LoadIssue{{
			Name: "junk", Err: errors.New("runtime python9.9 is unknown"),
			Identity: junk.Identity,
		}})
		cfg.PollInterval = time.Hour
		cfg.RetryInterval = time.Hour
		cfg.DriftInterval = 50 * time.Millisecond
		c := deployment.New(cfg)
		if _, err := c.ObserveStartup(ctx); err != nil {
			t.Fatalf("ObserveStartup: %v", err)
		}
		expectDriftClaimed(t, env, c)
	})

	t.Run("desired-invalid that becomes loadable with changed bytes is drift",
		func(t *testing.T) {
			env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
				return invalidBadRow(writeInvalidBad(t, appsDir))
			})
			// bad is corrected locally: it now parses, so the loader returns
			// it as an app whose template identity no longer matches the
			// recorded materialized invalid identity.
			if err := os.RemoveAll(filepath.Join(env.cfg.AppsDir, "bad")); err != nil {
				t.Fatalf("remove bad: %v", err)
			}
			writeCoordinatorApp(t, env.cfg.AppsDir, "bad")
			badApp := coordinatorAppFor(t, env.cfg.AppsDir, "bad")
			cfg := env.cfg
			cfg.LoadApps = loadAppsSeam([]app.App{fn, badApp}, nil)
			cfg.PollInterval = time.Hour
			cfg.RetryInterval = time.Hour
			cfg.DriftInterval = 50 * time.Millisecond
			c := deployment.New(cfg)
			if _, err := c.ObserveStartup(ctx); err != nil {
				t.Fatalf("ObserveStartup: %v", err)
			}
			expectDriftClaimed(t, env, c)
		})

	t.Run("desired-invalid that becomes fingerprintable requests re-authorization",
		func(t *testing.T) {
			env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
				writeCoordinatorApp(t, appsDir, "bad")
				// No recorded materialized identity: the row carries none.
				return invalidBadRow("")
			})
			badApp := badIdentity(t, env)
			cfg := env.cfg
			cfg.LoadApps = loadAppsSeam([]app.App{fn, badApp}, nil)
			cfg.PollInterval = time.Hour
			cfg.RetryInterval = time.Hour
			cfg.DriftInterval = 50 * time.Millisecond
			c := deployment.New(cfg)
			if _, err := c.ObserveStartup(ctx); err != nil {
				t.Fatalf("ObserveStartup: %v", err)
			}
			expectDriftClaimed(t, env, c)
		})

	t.Run("loadable desired-invalid with matching identity stays with the reconciler",
		func(t *testing.T) {
			skipWithoutPosixPermissions(t)
			env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
				_, tid := writeCoordinatorApp(t, appsDir, "bad")
				return invalidBadRow(tid)
			})
			index := filepath.Join(env.cfg.AppsDir, "bad", "index.js")
			if err := os.Chmod(index, 0o000); err != nil {
				t.Fatalf("chmod index: %v", err)
			}
			t.Cleanup(func() { _ = os.Chmod(index, 0o644) })

			badApp := badIdentity(t, env)
			cfg := env.cfg
			cfg.LoadApps = loadAppsSeam([]app.App{fn, badApp}, nil)
			cfg.PollInterval = time.Hour
			cfg.RetryInterval = time.Hour
			cfg.DriftInterval = 50 * time.Millisecond
			c := deployment.New(cfg)
			if _, err := c.ObserveStartup(ctx); err != nil {
				t.Fatalf("ObserveStartup: %v", err)
			}
			// The local template identity matches the recorded materialized
			// one: a restore would be a no-op, so the failing source
			// fingerprint (and the retry it needs) stays with the reconciler —
			// even though this backstop window has not verified the app itself.
			expectNoDriftClaim(t, env, c, nil)
		})

	t.Run("loadable desired-invalid verified this window stays with the reconciler",
		func(t *testing.T) {
			env, fn := newDriftAuditEnv(t, func(appsDir string) seededApp {
				_, tid := writeCoordinatorApp(t, appsDir, "bad")
				return invalidBadRow(tid)
			})
			badApp := badIdentity(t, env)
			cfg := env.cfg
			cfg.LoadApps = loadAppsSeam([]app.App{fn, badApp}, nil)
			cfg.PollInterval = time.Hour
			cfg.RetryInterval = time.Hour
			cfg.DriftInterval = 50 * time.Millisecond
			c := deployment.New(cfg)
			if _, err := c.ObserveStartup(ctx); err != nil {
				t.Fatalf("ObserveStartup: %v", err)
			}
			// The reconciler read this app under the current authorization
			// since the previous check: it either reported the changed identity
			// as drift or already requested re-authorization, so the backstop
			// must not duplicate that verdict with a second hash.
			expectNoDriftClaim(t, env, c, func(time.Time) map[string]struct{} {
				return map[string]struct{}{"bad": {}}
			})
		})
}

// blockingBuildBuilder holds the first preparation until release closes.
type blockingBuildBuilder struct {
	started   chan struct{}
	release   chan struct{}
	startOnce sync.Once
}

func (b *blockingBuildBuilder) Prepare(
	_ context.Context, fn app.App,
) (*runtime.Prepared, error) {
	b.startOnce.Do(func() { close(b.started) })
	<-b.release
	return &runtime.Prepared{Name: fn.Name, Image: "img-" + fn.Name}, nil
}

func (b *blockingBuildBuilder) Execute(
	_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string,
	_ bool) (runtime.ExecutionResult, error) {
	return runtime.ExecutionResult{}, nil
}

// TestIndependentDriftCheckHashesQueuedAppWhilePumpBlocked is the end-to-end
// composition of the design: the worker wires the coordinator's backstop to the
// reconciler's verification ledger, a build holds the reconciler's serial pump
// with a drifted app queued behind it, and the independent check — running on
// the coordinator loop, never through the pump — still hashes that queued
// (unverified) app from the ledger's point of view and requests restoration
// (observed as a claimed attempt), while the blocked build's own
// already-verified content is not re-hashed.
func TestIndependentDriftCheckHashesQueuedAppWhilePumpBlocked(t *testing.T) {
	env := newCoordinatorEnv(t)
	blockedFP, blockedTID := writeCoordinatorApp(t, env.cfg.AppsDir, "01-blocked")
	queuedFP, queuedTID := writeCoordinatorApp(t, env.cfg.AppsDir, "zzz-queued")
	// The queued app drifts after authorization, before its reconcile runs.
	if err := os.WriteFile(filepath.Join(env.cfg.AppsDir, "zzz-queued", "index.js"),
		[]byte("export function hi(e, context){ /* local edit */ }\n"), 0o644); err != nil {
		t.Fatalf("edit queued app: %v", err)
	}
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne,
		seededApp{name: "01-blocked", fingerprint: blockedFP, templateID: blockedTID,
			phase: state.DeploymentAppPending},
		seededApp{name: "zzz-queued", fingerprint: queuedFP, templateID: queuedTID,
			phase: state.DeploymentAppPending},
	)
	ctx, cancel := context.WithCancel(context.Background())

	blocking := &blockingBuildBuilder{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	rec := reconciler.New(reconciler.Config{
		Root: env.cfg.AppsDir, Debounce: 5 * time.Millisecond, Interval: time.Hour,
	}, &runner.Registry{}, blocking, testutil.DiscardLogger())
	rec.SetDeploymentAuthorization(1,
		map[string]string{"01-blocked": blockedFP, "zzz-queued": queuedFP},
		map[string]string{"01-blocked": blockedTID, "zzz-queued": queuedTID}, nil)

	startDone := make(chan error, 1)
	go func() { startDone <- rec.Start(ctx) }()
	var releaseOnce sync.Once
	t.Cleanup(func() {
		// Unblock the pump before ending its lifecycle so the shutdown join
		// cannot hang inside the held build.
		releaseOnce.Do(func() { close(blocking.release) })
		cancel()
		select {
		case <-startDone:
		case <-time.After(5 * time.Second):
			t.Error("reconciler did not stop after cancellation")
		}
	})

	rec.Enqueue("01-blocked")
	select {
	case <-blocking.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the leading build never entered the pump")
	}
	rec.Enqueue("zzz-queued")

	// While the pump is inside the blocked build: the blocked app's content was
	// fingerprinted before Prepare (so the ledger has it), the queued drifted
	// app was never reached — the ledger must show exactly that staleness.
	if _, ok := rec.VerifiedSince(time.Time{})["01-blocked"]; !ok {
		t.Fatal("the in-flight app's pre-build verification must be visible in the ledger")
	}
	if _, ok := rec.VerifiedSince(time.Time{})["zzz-queued"]; ok {
		t.Fatal("a queued app behind the blocked build must stay unverified in the ledger")
	}

	// The coordinator sees the tree with the exact production wiring.
	env.cfg.PollInterval = time.Hour
	env.cfg.RetryInterval = time.Hour
	env.cfg.DriftInterval = 50 * time.Millisecond
	c := deployment.New(env.cfg)
	if _, err := c.ObserveStartup(ctx); err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	c.SetVerificationLedger(rec.VerifiedSince)
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)
	runCtx, runCancel := context.WithCancel(ctx)
	runDone := c.Start(runCtx, nil, nil)
	t.Cleanup(func() {
		runCancel()
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Error("coordinator loop did not stop after cancellation")
		}
	})

	// The independent check hashes the queued app from the ledger's point of
	// view and requests restoration; with poll and retry an hour away, the
	// claimed attempt can only come from that request traveling outside the
	// blocked pump.
	waitDeploymentNode(t, env, "independent check hashing the queued app while the pump is blocked",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})

	// The pump is still blocked: the detection above never traveled through it.
	if _, ok := rec.VerifiedSince(time.Time{})["zzz-queued"]; ok {
		t.Fatal("the queued app must still be unverified after the independent check")
	}
}
