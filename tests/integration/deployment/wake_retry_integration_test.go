//go:build integration

package deployment_test

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/deployment"
	"relay/internal/state"
	"relay/internal/testutil"
)

// Wake/retry cadence contracts against real PostgreSQL. Materialization
// attempts are observable through the node-progress claim
// (AcquireDeploymentNode bumps the incarnation BEFORE any Git work), so these
// tests count attempts without a real remote repository: an unreadable local
// source makes every attempt fail fast right after the claim.

// TestNormalWakeOnlyChecksUnchangedGeneration pins the split between the
// database-hint path and drift repair: a non-forcing pass (what Wake and every
// delivered notification run, and what the loop's first pass is) re-reads the
// desired row but performs NO materialization attempt when the shared revision
// equals the applied one and arms no retry work — while a forced pass
// (Kick/ReportDrift) rematerializes the unchanged generation, records the
// failure as retryable work, and is re-driven on the short retry cadence.
func TestNormalWakeOnlyChecksUnchangedGeneration(t *testing.T) {
	env := newCoordinatorEnv(t)
	if err := os.WriteFile(env.cfg.GitConfigPath, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write broken config: %v", err)
	}
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne)
	ctx := context.Background()

	env.cfg.PollInterval = time.Hour
	env.cfg.RetryInterval = 40 * time.Millisecond
	env.cfg.DriftInterval = time.Hour
	c := deployment.New(env.cfg)
	snapshot, err := c.ObserveStartup(ctx)
	if err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	if !snapshot.Authoritative || snapshot.Generation != 1 || snapshot.Error != nil {
		t.Fatalf("startup snapshot = %+v, want the applied generation 1 without an attempt",
			snapshot)
	}
	// The shared revision now equals the applied state; nothing is pending.
	publishDesired(t, env.st, commitOne, "main")
	baseline := readDeploymentNode(t, env)

	runCtx, cancel := context.WithCancel(ctx)
	done := c.Start(runCtx, nil, nil)

	// Non-forcing passes only check: the loop's first pass runs immediately
	// and every 40ms retry tick follows, but with no failure recorded none of
	// them may claim or report anything — an unchanged generation must not
	// rematerialize and a clean startup arms no retry cadence. (The window
	// spans many retry ticks: an ungated ticker would claim within one.)
	select {
	case <-time.After(400 * time.Millisecond):
	}
	after := readDeploymentNode(t, env)
	if after.Incarnation != baseline.Incarnation || after.Phase != baseline.Phase {
		t.Fatalf("normal pass moved node progress %+v -> %+v; "+
			"an unchanged generation must not rematerialize", baseline, after)
	}
	if n := logOccurrences(env.log, "materialization failed"); n != 0 {
		t.Fatalf("normal passes attempted materialization %d times:\n%s",
			n, env.log.String())
	}

	// The forced drift path DOES rematerialize the unchanged generation...
	c.Kick()
	forced := waitDeploymentNode(t, env, "forced pass claim",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})
	if forced.AppliedGeneration != 1 {
		t.Fatalf("forced claim = %+v, want generation 1 still applied", forced)
	}
	// The claim above is intentionally observed mid-attempt: its incarnation is
	// allocated before any Git work and the retry cadence can already be running
	// the next attempt. The failure log is emitted only after
	// RecordDeploymentNodeFailure commits, so it is the terminal barrier.
	waitLog(t, env, "materialization failed; retaining active generation")
	failed := readDeploymentNode(t, env)
	if failed.Incarnation <= baseline.Incarnation {
		t.Fatalf("failed attempt node = %+v, want an incarnation past baseline %d",
			failed, baseline.Incarnation)
	}
	if failed.Generation != 1 || failed.AppliedGeneration != 1 ||
		!strings.EqualFold(failed.AppliedCommit, commitOne) {
		t.Fatalf("failed attempt node = %+v, want generation 1 still applied",
			failed)
	}
	// ...and arms the short retry cadence: the next claims below can only
	// come from retry ticks re-driving that failure while poll and drift stay
	// an hour away.
	retry := waitDeploymentNode(t, env, "retry cadence re-driving the forced failure",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > failed.Incarnation &&
				n.AppliedGeneration == 1
		})
	if !strings.EqualFold(retry.AppliedCommit, commitOne) {
		t.Fatalf("retry node = %+v, want generation 1 still applied", retry)
	}
	testutil.WaitFor(t, 5*time.Second, "retry cadence reporting another failed attempt",
		func() bool {
			return logOccurrences(env.log,
				"materialization failed; retaining active generation") >= 2
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not stop after cancellation")
	}
	final := readDeploymentNode(t, env)
	if final.Generation != 1 || final.AppliedGeneration != 1 ||
		!strings.EqualFold(final.AppliedCommit, commitOne) {
		t.Fatalf("final node = %+v, want generation 1 still applied", final)
	}
}

// TestWakeDrivesConvergenceWithoutPollOrRetry pins that the non-forcing wake
// converges a published generation on its own: with the fallback poll, the
// retry ticker, and the drift ticker all moved an hour out, the startup pass
// converges the published change, an already-failed attempt does not spin
// early on its own, and a further generation converges only when woken.
func TestWakeDrivesConvergenceWithoutPollOrRetry(t *testing.T) {
	env := newCoordinatorEnv(t)
	if err := os.WriteFile(env.cfg.GitConfigPath, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write broken config: %v", err)
	}
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne)
	ctx := context.Background()

	cfg := env.cfg
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = time.Hour
	cfg.DriftInterval = time.Hour
	c := deployment.New(cfg)
	if _, err := c.ObserveStartup(ctx); err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	baseline := readDeploymentNode(t, env)

	// A new commit is published before the loop starts.
	publishDesired(t, env.st, commitTwo, "main")
	runCtx, cancel := context.WithCancel(ctx)
	done := c.Start(runCtx, nil, nil)

	// The immediate startup pass converges it without waiting for any timer...
	waitDeploymentNode(t, env, "startup pass attempt", func(n state.DeploymentNodeProgress) bool {
		return n.Incarnation > baseline.Incarnation
	})

	// ...then goes quiet: with poll, retry, and drift an hour away, the failed
	// attempt (which IS pending retry work) must not fire early on its own.
	quiet := readDeploymentNode(t, env)
	select {
	case <-time.After(400 * time.Millisecond):
	}
	if again := readDeploymentNode(t, env); again.Incarnation != quiet.Incarnation {
		t.Fatalf("attempt fired while only the hour timers were armed (incarnation %d -> %d)",
			quiet.Incarnation, again.Incarnation)
	}

	// A further generation converges ONLY through the wake.
	publishDesired(t, env.st, commitOne, "main") // generation 2
	c.Wake()
	waitDeploymentNode(t, env, "wake-driven generation 2 attempt",
		func(n state.DeploymentNodeProgress) bool {
			return n.Generation == 2
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not exit after cancellation")
	}
}

// TestRetryTickerRunsNoPassWithoutPendingWork pins the pending-only gate: the
// short retry ticker fires continuously, but with no failed read and no failed
// materialization it must not run a convergence pass — while a wake still
// drives one, proving the loop is healthy rather than stalled. The fallback
// poll is an hour away throughout, so the wake is the only possible trigger.
func TestRetryTickerRunsNoPassWithoutPendingWork(t *testing.T) {
	env := newCoordinatorEnv(t)
	cfg := env.cfg
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = 40 * time.Millisecond
	cfg.DriftInterval = time.Hour
	c := deployment.New(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	done := c.Start(ctx, nil, nil)

	// Let the coordinator's immediate startup pass settle BEFORE publishing:
	// with no desired row yet it must claim nothing, and no retry work is
	// armed — so every retry tick that follows stays gated.
	select {
	case <-time.After(400 * time.Millisecond):
	}

	// A revision is published with nothing pending: an ungated retry ticker
	// would claim it within one 40ms tick (and a previously armed failure
	// would keep re-driving it), so a silent node row proves the gate.
	publishDesired(t, env.st, commitOne, "main")
	select {
	case <-time.After(400 * time.Millisecond):
	}
	if node, found, err := env.st.ReadDeploymentNode(ctx, env.cfg.NodeID); err != nil ||
		found || node.NodeID != "" {
		t.Fatalf("retry ticker ran a pass with no pending work (node = %+v, found %v, err %v)",
			node, found, err)
	}

	// A wake still converges: the gate only silences the ticker, not the loop.
	c.Wake()
	waitDeploymentNode(t, env, "wake-driven pass", func(n state.DeploymentNodeProgress) bool {
		return n.Generation == 1
	})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not exit after cancellation")
	}
}

// TestFailedMaterializationRetriesOnShortCadence pins the prompt-retry half:
// with the fallback poll an hour away, a failed Git materialization is
// re-driven on the short ticker — because, and only while, the failure is
// pending.
func TestFailedMaterializationRetriesOnShortCadence(t *testing.T) {
	env := newCoordinatorEnv(t)
	if err := os.WriteFile(env.cfg.GitConfigPath, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write broken config: %v", err)
	}
	publishDesired(t, env.st, commitOne, "main")
	cfg := env.cfg
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = 40 * time.Millisecond
	cfg.DriftInterval = time.Hour
	c := deployment.New(cfg)
	ctx := context.Background()

	snapshot, err := c.ObserveStartup(ctx) // the startup attempt fails -> retry armed
	if err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	if snapshot.Error == nil {
		t.Fatal("precondition: the startup materialization must fail against the broken config")
	}
	baseline := readDeploymentNode(t, env)

	runCtx, cancel := context.WithCancel(ctx)
	done := c.Start(runCtx, nil, nil)
	// The immediate pass retries the pending failure...
	first := waitDeploymentNode(t, env, "startup retry pass", func(n state.DeploymentNodeProgress) bool {
		return n.Incarnation > baseline.Incarnation
	})
	// ...and the short ticker keeps re-driving it far faster than the
	// hour-away fallback poll ever could.
	waitDeploymentNode(t, env, "short-cadence retry pass",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > first.Incarnation
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not exit after cancellation")
	}
}

// TestFailedDesiredReadIsPendingRetryWork pins the other retryable state: a
// failed desired-state read arms the short retry cadence instead of silently
// waiting for the fallback poll — observed as the failing read being reported
// once by the loop's first pass and again by a retry tick. (Any later
// successful read clears it — pinned by TestNormalWakeOnlyChecksUnchangedGeneration.)
func TestFailedDesiredReadIsPendingRetryWork(t *testing.T) {
	env := newCoordinatorEnv(t)
	cfg := env.cfg
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = 40 * time.Millisecond
	cfg.DriftInterval = time.Hour
	// Closing the handle BEFORE the loop starts makes every desired-row read
	// fail deterministically: the loop's first pass cannot race a still-open
	// handle and succeed.
	if err := env.st.Close(); err != nil {
		t.Fatalf("close state: %v", err)
	}
	c := deployment.New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := c.Start(ctx, nil, nil)

	// The loop's first pass reports the failing read once...
	waitLog(t, env, "read desired revision failed")
	// ...and only an armed retry cadence can produce the further report: poll
	// and drift are an hour away, and an idle coordinator has nothing else to
	// re-run the failing read.
	testutil.WaitFor(t, 5*time.Second, "failed desired read re-driven by the retry cadence",
		func() bool {
			return logOccurrences(env.log, "read desired revision failed") >= 2
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not exit after cancellation")
	}
}

// TestWakeQueuedDuringActiveSyncIsNotLost pins the coalescing guarantee end to
// end: while the loop goroutine is busy inside one pass (the drift backstop
// held in its /apps load), wakes queue rather than block or vanish, and the
// queued pass converges a revision published during that activity — with poll
// and retry an hour away, that queued wake is the only possible trigger. (The
// one-signal coalescing itself is pinned by the package-local kick-channel
// test; here only "queued, not lost" is observable.)
func TestWakeQueuedDuringActiveSyncIsNotLost(t *testing.T) {
	env := newCoordinatorEnv(t)
	if err := os.WriteFile(env.cfg.GitConfigPath, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write broken config: %v", err)
	}
	// Authoritative applied generation with no app rows: the drift backstop
	// runs its /apps check, reaches the load seam, and later sees a matching
	// (empty) tree, so it never forces a pass of its own.
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne)

	gateEntered := make(chan struct{})
	releaseGate := make(chan struct{})
	var gateOnce sync.Once
	cfg := env.cfg
	cfg.PollInterval = time.Hour
	cfg.RetryInterval = time.Hour
	cfg.DriftInterval = 30 * time.Millisecond
	cfg.LoadApps = func(string) ([]app.App, []app.LoadIssue, error) {
		gateOnce.Do(func() { close(gateEntered) })
		<-releaseGate
		return nil, nil, nil
	}

	ctx := context.Background()
	c := deployment.New(cfg)
	if _, err := c.ObserveStartup(ctx); err != nil {
		t.Fatalf("ObserveStartup: %v", err)
	}
	baseline := readDeploymentNode(t, env)

	runCtx, cancel := context.WithCancel(ctx)
	done := c.Start(runCtx, nil, nil)

	// The drift backstop enters its /apps check and holds the loop goroutine.
	select {
	case <-gateEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("drift backstop never reached its /apps load")
	}
	// While that pass is active, a new revision is published and hinted.
	// Wake never blocks and never duplicates the pending signal.
	publishDesired(t, env.st, commitTwo, "main")
	c.Wake()
	c.Wake()
	close(releaseGate)

	// Poll and retry are an hour away and the drift check of the released
	// pass sees a matching (empty) tree: only the queued wake can run the
	// pass that claims the published revision.
	waitDeploymentNode(t, env, "wake queued during an active pass",
		func(n state.DeploymentNodeProgress) bool {
			return n.Incarnation > baseline.Incarnation
		})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator loop did not exit after cancellation")
	}
}
