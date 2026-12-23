//go:build integration

package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// advisoryLockWaitersQuery (in app_write_cancellation_integration_test.go)
// already observes server-side waits for one blocker. These helpers extend the
// same pg_stat_activity/pg_blocking_pids proof to every shared holder of the
// deployment desired lock, so ordering assertions never rely on a blind sleep.
const deploymentLockHoldersQuery = `
	SELECT pid
	  FROM pg_locks
	 WHERE locktype = 'advisory'
	   AND database = (
	       SELECT oid FROM pg_database WHERE datname = current_database()
	   )
	   AND granted
	   AND mode = $1
	   AND objsubid = 2
	   AND classid::bigint = $2
	   AND objid::bigint = $3
	 ORDER BY pid`

const (
	deploymentSharedLockMode    = "ShareLock"
	deploymentExclusiveLockMode = "ExclusiveLock"
)

// openDeploymentLockState uses a fresh database, not only a fresh schema,
// because PostgreSQL advisory locks are database-wide: a shared schema would
// let another package's deployment lock test contend with the exact lock
// observations below.
func openDeploymentLockState(t *testing.T) (*State, *sql.DB) {
	t.Helper()
	dsn := newNotificationTestDSN(t)
	st := testOpenOrFail(t, dsn)
	st.SetLogger(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	monitor, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open deployment lock monitor: %v", err)
	}
	t.Cleanup(func() { _ = monitor.Close() })
	return st, monitor
}

func deploymentLockHolderPIDs(
	ctx context.Context,
	monitor *sql.DB,
	mode string,
) ([]int, error) {
	rows, err := monitor.QueryContext(ctx, deploymentLockHoldersQuery,
		mode, int64(deploymentLockNamespace), int64(deploymentLockKey))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pids []int
	for rows.Next() {
		var pid int
		if err := rows.Scan(&pid); err != nil {
			return nil, err
		}
		pids = append(pids, pid)
	}
	return pids, rows.Err()
}

func waitForDeploymentLockHolders(
	t *testing.T,
	monitor *sql.DB,
	mode string,
	want int,
) []int {
	t.Helper()
	const (
		pollInterval = 10 * time.Millisecond
		pollDeadline = 10 * time.Second
	)
	deadline := time.Now().Add(pollDeadline)
	for {
		queryCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		pids, err := deploymentLockHolderPIDs(queryCtx, monitor, mode)
		cancel()
		if err != nil {
			t.Fatalf("query deployment lock holders: %v", err)
		}
		if len(pids) == want {
			return pids
		}
		if time.Now().After(deadline) {
			t.Fatalf("deployment lock %s holders = %v after %s, want %d",
				mode, pids, pollDeadline, want)
		}
		time.Sleep(pollInterval)
	}
}

func deploymentLockWaiterQuery(holderCount int) string {
	conditions := make([]string, holderCount)
	for i := range holderCount {
		conditions[i] = fmt.Sprintf("$%d = ANY(pg_blocking_pids(a.pid))", i+1)
	}
	return `SELECT COUNT(*)
		FROM pg_stat_activity a
		WHERE a.wait_event_type = 'Lock'
		  AND a.wait_event = 'advisory'
		  AND ` + strings.Join(conditions, " AND ")
}

func awaitDeploymentLockWaiters(
	t *testing.T,
	monitor *sql.DB,
	holderPIDs []int,
	satisfied func(int) bool,
) {
	t.Helper()
	const (
		pollInterval = 10 * time.Millisecond
		pollDeadline = 10 * time.Second
	)
	query := deploymentLockWaiterQuery(len(holderPIDs))
	args := make([]any, len(holderPIDs))
	for i, pid := range holderPIDs {
		args[i] = pid
	}
	deadline := time.Now().Add(pollDeadline)
	for {
		queryCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		var waiters int
		err := monitor.QueryRowContext(queryCtx, query, args...).Scan(&waiters)
		cancel()
		if err != nil {
			t.Fatalf("query deployment lock waiters: %v", err)
		}
		if satisfied(waiters) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("deployment lock waiters on %v = %d after %s",
				holderPIDs, waiters, pollDeadline)
		}
		time.Sleep(pollInterval)
	}
}

// Independent shared settlements must hold the desired lock concurrently, and
// an exclusive desired publication must wait until every shared holder has
// finished: this is the settle-before-publish contract.
func TestDeploymentDesiredSharedLockAllowsConcurrentSettlements(t *testing.T) {
	st, monitor := openDeploymentLockState(t)
	ctx := context.Background()
	seed := publishOrFatal(t, st, manualDeployRequest(deployCommitA, "seed", false))
	if !seed.Published || seed.Desired.Generation != 1 {
		t.Fatalf("seed = (%+v, %v), want generation 1", seed.Desired, seed.Published)
	}

	const settlements = 3
	type settlementOutcome struct {
		index      int
		generation int64
		found      bool
		err        error
	}
	entered := make(chan int, settlements)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)
	results := make(chan settlementOutcome, settlements)
	for i := range settlements {
		go func(index int) {
			var observed DeploymentDesired
			var found bool
			err := st.WithDeploymentDesiredSharedLock(ctx, func(
				desired DeploymentDesired, desiredFound bool,
			) error {
				observed, found = desired, desiredFound
				entered <- index
				<-release
				return nil
			})
			results <- settlementOutcome{
				index: index, generation: observed.Generation, found: found, err: err,
			}
		}(i)
	}

	enteredIndices := map[int]bool{}
	enterTimeout := time.After(5 * time.Second)
	for len(enteredIndices) < settlements {
		select {
		case index := <-entered:
			enteredIndices[index] = true
		case <-enterTimeout:
			t.Fatalf("only %d of %d settlements entered concurrently: "+
				"shared readers serialized", len(enteredIndices), settlements)
		}
	}
	holders := waitForDeploymentLockHolders(
		t, monitor, deploymentSharedLockMode, settlements)

	type publishOutcome struct {
		result DeploymentPublishResult
		err    error
	}
	publishDone := make(chan publishOutcome, 1)
	go func() {
		result, err := st.PublishDeploymentDesired(
			ctx, manualDeployRequest(deployCommitB, "next", false))
		publishDone <- publishOutcome{result: result, err: err}
	}()
	awaitDeploymentLockWaiters(t, monitor, holders, func(waiters int) bool {
		return waiters > 0
	})
	select {
	case out := <-publishDone:
		t.Fatalf("publication completed while shared settlements held the lock: "+
			"(%+v, %v)", out.result, out.err)
	default:
	}

	releaseAll()
	for range settlements {
		out := <-results
		if out.err != nil {
			t.Fatalf("settlement %d: %v", out.index, out.err)
		}
		if !out.found || out.generation != 1 {
			t.Fatalf("settlement %d observed generation %d found=%v, want 1/true",
				out.index, out.generation, out.found)
		}
	}
	out := <-publishDone
	if out.err != nil {
		t.Fatalf("publication after settlements: %v", out.err)
	}
	if !out.result.Published || out.result.Desired.Generation != 2 {
		t.Fatalf("publication = (%+v, published %v), want generation 2",
			out.result.Desired, out.result.Published)
	}
}

// Existing activation checks keep the EXCLUSIVE desired lock: two callers of
// WithDeploymentDesiredLock must not overlap, even though settlement readers
// use shared mode.
func TestDeploymentDesiredLockRemainsExclusiveForActivation(t *testing.T) {
	st, monitor := openDeploymentLockState(t)
	ctx := context.Background()

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	t.Cleanup(release)
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- st.WithDeploymentDesiredLock(ctx, func(
			DeploymentDesired, bool,
		) error {
			close(firstEntered)
			<-releaseFirst
			return nil
		})
	}()
	<-firstEntered
	holders := waitForDeploymentLockHolders(
		t, monitor, deploymentExclusiveLockMode, 1)

	secondEntered := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- st.WithDeploymentDesiredLock(ctx, func(
			DeploymentDesired, bool,
		) error {
			close(secondEntered)
			return nil
		})
	}()
	awaitDeploymentLockWaiters(t, monitor, holders, func(waiters int) bool {
		return waiters > 0
	})
	select {
	case <-secondEntered:
		t.Fatal("second exclusive activation entered while the first held the lock")
	default:
	}

	release()
	if err := <-firstDone; err != nil {
		t.Fatalf("first activation: %v", err)
	}
	select {
	case <-secondEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("second exclusive activation did not enter after release")
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second activation: %v", err)
	}
}

// A shared settlement canceled while waiting behind an exclusive holder must
// return promptly with context.Canceled, never run its callback, and release
// its server wait and pool connection so a later shared read succeeds.
func TestDeploymentDesiredSharedLockCanceledWhileWaitingForExclusive(t *testing.T) {
	st, monitor := openDeploymentLockState(t)
	ctx := context.Background()
	seed := publishOrFatal(t, st, manualDeployRequest(deployCommitA, "seed", false))
	if !seed.Published || seed.Desired.Generation != 1 {
		t.Fatalf("seed = (%+v, %v), want generation 1", seed.Desired, seed.Published)
	}

	holderEntered := make(chan struct{})
	releaseHolder := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseHolder) }) }
	t.Cleanup(release)
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- st.WithDeploymentDesiredLock(ctx, func(
			DeploymentDesired, bool,
		) error {
			close(holderEntered)
			<-releaseHolder
			return nil
		})
	}()
	<-holderEntered
	holders := waitForDeploymentLockHolders(
		t, monitor, deploymentExclusiveLockMode, 1)

	waitCtx, cancel := context.WithCancel(context.Background())
	var callbackCalls atomic.Int32
	sharedDone := make(chan error, 1)
	go func() {
		sharedDone <- st.WithDeploymentDesiredSharedLock(waitCtx, func(
			DeploymentDesired, bool,
		) error {
			callbackCalls.Add(1)
			return nil
		})
	}()
	awaitDeploymentLockWaiters(t, monitor, holders, func(waiters int) bool {
		return waiters > 0
	})
	cancel()
	select {
	case err := <-sharedDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled shared lock error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled shared lock did not return promptly")
	}
	if calls := callbackCalls.Load(); calls != 0 {
		t.Fatalf("canceled shared lock ran its callback %d time(s), want 0", calls)
	}
	awaitDeploymentLockWaiters(t, monitor, holders, func(waiters int) bool {
		return waiters == 0
	})
	release()
	if err := <-holderDone; err != nil {
		t.Fatalf("exclusive holder: %v", err)
	}
	waitForPoolIdle(t, st)

	var (
		observed DeploymentDesired
		found    bool
	)
	if err := st.WithDeploymentDesiredSharedLock(ctx, func(
		desired DeploymentDesired, desiredFound bool,
	) error {
		observed, found = desired, desiredFound
		return nil
	}); err != nil {
		t.Fatalf("shared lock after release: %v", err)
	}
	if !found || observed.Generation != 1 {
		t.Fatalf("shared lock after release observed (%+v, %v), want generation 1",
			observed, found)
	}
}

// Publish-before-settle: once a publication committed, a later shared
// settlement read observes the new generation instead of a stale snapshot.
func TestDeploymentDesiredSharedLockObservesCommittedPublication(t *testing.T) {
	st, _ := openDeploymentLockState(t)
	ctx := context.Background()
	if r := publishOrFatal(t, st, manualDeployRequest(deployCommitA, "seed", false)); !r.Published {
		t.Fatalf("seed publication = %+v", r)
	}
	next := publishOrFatal(t, st, manualDeployRequest(deployCommitB, "next", false))
	if !next.Published || next.Desired.Generation != 2 {
		t.Fatalf("next publication = (%+v, published %v), want generation 2",
			next.Desired, next.Published)
	}

	var (
		observed DeploymentDesired
		found    bool
	)
	if err := st.WithDeploymentDesiredSharedLock(ctx, func(
		desired DeploymentDesired, desiredFound bool,
	) error {
		observed, found = desired, desiredFound
		return nil
	}); err != nil {
		t.Fatalf("shared lock: %v", err)
	}
	if !found || observed.Generation != 2 || observed.Commit != deployCommitB {
		t.Fatalf("shared lock observed (%+v, %v), want generation 2 commit %s",
			observed, found, deployCommitB)
	}
}

func TestDeploymentDesiredSharedLockReportsCallbackContextCancellation(t *testing.T) {
	st, _ := openDeploymentLockState(t)
	ctx, cancel := context.WithCancel(context.Background())
	err := st.WithDeploymentDesiredSharedLock(ctx, func(
		DeploymentDesired, bool,
	) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("shared lock after callback cancellation = %v, want context.Canceled", err)
	}
}

// Repeat the settle-before-publish interleaving to exercise lock release,
// reacquisition, and publication ordering across many rounds.
func TestDeploymentDesiredSharedLockRepeatedSettleBeforePublish(t *testing.T) {
	st, monitor := openDeploymentLockState(t)
	ctx := context.Background()
	if r := publishOrFatal(t, st, manualDeployRequest(deployCommitA, "seed", false)); !r.Published {
		t.Fatalf("seed publication = %+v", r)
	}

	const (
		rounds      = 12
		settlements = 2
	)
	for round := range rounds {
		currentGeneration := int64(round + 1)
		runDeploymentSettlementRound(t, st, monitor, ctx,
			currentGeneration, fmt.Sprintf("%040x", round+2), settlements)
	}
	requireDesiredRow(t, st, rounds+1, "*", testRepository, testRef, "", "*")
}

func runDeploymentSettlementRound(
	t *testing.T,
	st *State,
	monitor *sql.DB,
	ctx context.Context,
	currentGeneration int64,
	nextCommit string,
	settlements int,
) {
	t.Helper()
	entered := make(chan int, settlements)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	type settlementOutcome struct {
		generation int64
		found      bool
		err        error
	}
	results := make(chan settlementOutcome, settlements)
	for i := range settlements {
		go func() {
			var observed DeploymentDesired
			var found bool
			err := st.WithDeploymentDesiredSharedLock(ctx, func(
				desired DeploymentDesired, desiredFound bool,
			) error {
				observed, found = desired, desiredFound
				entered <- i
				<-release
				return nil
			})
			results <- settlementOutcome{
				generation: observed.Generation, found: found, err: err,
			}
		}()
	}
	for range settlements {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("settlements did not enter concurrently for generation %d",
				currentGeneration)
		}
	}
	holders := waitForDeploymentLockHolders(
		t, monitor, deploymentSharedLockMode, settlements)

	type publishOutcome struct {
		result DeploymentPublishResult
		err    error
	}
	publishDone := make(chan publishOutcome, 1)
	go func() {
		result, err := st.PublishDeploymentDesired(
			ctx, manualDeployRequest(nextCommit, "round", false))
		publishDone <- publishOutcome{result: result, err: err}
	}()
	awaitDeploymentLockWaiters(t, monitor, holders, func(waiters int) bool {
		return waiters > 0
	})
	releaseAll()
	for range settlements {
		out := <-results
		if out.err != nil {
			t.Fatalf("settlement for generation %d: %v", currentGeneration, out.err)
		}
		if !out.found || out.generation != currentGeneration {
			t.Fatalf("settlement observed generation %d found=%v, want %d/true",
				out.generation, out.found, currentGeneration)
		}
	}
	out := <-publishDone
	if out.err != nil {
		t.Fatalf("publication for generation %d: %v", currentGeneration, out.err)
	}
	if !out.result.Published || out.result.Desired.Generation != currentGeneration+1 {
		t.Fatalf("publication = (%+v, published %v), want generation %d",
			out.result.Desired, out.result.Published, currentGeneration+1)
	}
}
