//go:build integration

// Deadline and due-discovery guarantees of the workflow store: an expired
// settlement races the deadline sweep across independent connections and both
// interleavings converge on exactly one TIMED_OUT terminalization, the sweep
// batches, is ordered, and is idempotent, the due-work view is a
// read-only, cursor-paginated projection on the database clock, and a
// canceled mutation reports only context.Canceled while rolling back the
// deadline terminalization it tried to commit alongside the rejection.

package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestWorkflowDeadlineSettlementRaceAcrossConnections races a settlement from
// the stale claimant against ExpireWorkflowDeadlines from a second independent
// connection once the absolute deadline has lapsed. The row lock serializes
// the two transactions, so whichever interleaving occurs, exactly one side
// records the terminal outcome, the fencing token advances exactly once, and
// the settlement never commits.
func TestWorkflowDeadlineSettlementRaceAcrossConnections(t *testing.T) {
	requireTestDB(t)
	dsn := newTestDSN(t)
	settler := testOpenOrFail(t, dsn)
	sweeper := testOpenOrFail(t, dsn)
	setClock := installWorkflowClock(workflowTestBase, settler, sweeper)
	ctx := context.Background()

	pending := createWorkflowTestExecution(t, settler,
		newWorkflowCreate("store", "orders", "deadline-race",
			workflowTestDefinition("orders", 1)))
	setClock(workflowTestBase.Add(time.Second))
	if _, err := settler.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	claimed := claimWorkflowTestExecution(t, settler, pending.ID,
		"worker-a", "inc-a",
		workflowTestBase.Add(time.Second), workflowTestBase.Add(30*time.Second))
	fence := workflowFenceOf(claimed)
	setClock(workflowTestBase.Add(2 * time.Second))
	_, occ, err := settler.BeginWorkflowExecution(ctx, fence)
	if err != nil {
		t.Fatalf("BeginWorkflowExecution: %v", err)
	}
	if _, _, err := settler.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: fence, StepSequence: occ.Sequence,
	}); err != nil {
		t.Fatalf("StartWorkflowTaskAttempt: %v", err)
	}
	attempts := mustListAttempts(t, settler, pending.ID)
	if len(attempts) != 1 {
		t.Fatalf("attempts after start = %d, want 1", len(attempts))
	}
	attemptSequence := attempts[0].Sequence

	// Lapse the absolute deadline between the attempt start and the race.
	if _, err := settler.db.ExecContext(ctx,
		`UPDATE workflow_executions SET deadline = $2 WHERE id = $1`,
		pending.ID, workflowTestBase.Add(5*time.Second)); err != nil {
		t.Fatalf("seed deadline: %v", err)
	}
	raceAt := workflowTestBase.Add(10 * time.Second)
	setClock(raceAt)

	// When: the stale claimant settles on one connection while the other
	// connection sweeps lapsed deadlines.
	start := make(chan struct{})
	var results struct {
		settleErr error
		expired   int
		expireErr error
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, _, results.settleErr = settler.CompleteWorkflowTaskAttempt(ctx,
			WorkflowTaskAttemptSuccess{
				Fence:           fence,
				AttemptSequence: attemptSequence,
				Result:          "null",
			})
	}()
	go func() {
		defer wg.Done()
		<-start
		results.expired, results.expireErr = sweeper.ExpireWorkflowDeadlines(ctx, 10)
	}()
	close(start)
	wg.Wait()

	// Then: the sweep succeeds, the settlement is rejected, and the two
	// outcomes pair deterministically with the sweep's counted result.
	if results.expireErr != nil {
		t.Fatalf("ExpireWorkflowDeadlines: %v", results.expireErr)
	}
	if results.settleErr == nil {
		t.Fatal("late settlement succeeded, want rejection")
	}
	switch {
	case errors.Is(results.settleErr, ErrWorkflowDeadline):
		if results.expired != 0 {
			t.Errorf("settlement recorded the deadline but the sweep counted %d",
				results.expired)
		}
	case errors.Is(results.settleErr, ErrWorkflowFence),
		errors.Is(results.settleErr, ErrWorkflowReplayMismatch):
		if results.expired != 1 {
			t.Errorf("settlement was rejected after the sweep counted %d, want 1",
				results.expired)
		}
	default:
		t.Errorf("late settlement error = %v, want ErrWorkflowDeadline, ErrWorkflowFence, or ErrWorkflowReplayMismatch",
			results.settleErr)
	}

	final := getWorkflowExecution(t, settler, pending.ID)
	if final.Activity != WorkflowActivityTimedOut ||
		final.Status != WorkflowExecutionTimedOut {
		t.Fatalf("final status/activity = %q/%q, want TIMED_OUT/timed_out",
			final.Status, final.Activity)
	}
	if final.TerminalReason != WorkflowTerminalReasonDeadline {
		t.Errorf("terminal reason = %q, want %q",
			final.TerminalReason, WorkflowTerminalReasonDeadline)
	}
	if final.Claim.Token != 2 {
		t.Errorf("claim token = %d, want 2 (exactly one terminalization advanced it)",
			final.Claim.Token)
	}
	if !final.Claim.LeaseUntil.IsZero() || !final.FinishedAt.Equal(raceAt) {
		t.Errorf("final claim/finish = lease %v/finished %v, want a cleared lease at %v",
			final.Claim.LeaseUntil, final.FinishedAt, raceAt)
	}

	events := workflowHistoryEvents(t, settler, pending.ID)
	timeouts, settlements := 0, 0
	for _, event := range events {
		switch event.Event {
		case WorkflowHistoryExecutionTimedOut:
			timeouts++
		case WorkflowHistoryAttemptSucceeded:
			settlements++
		}
	}
	if timeouts != 1 {
		t.Errorf("execution_timed_out events = %d, want exactly 1", timeouts)
	}
	if settlements != 0 {
		t.Errorf("attempt_succeeded events = %d, want 0: the late settlement never commits",
			settlements)
	}

	// The in-flight attempt is abandoned (its outcome is unknown at the
	// deadline), never a definitive success.
	attempts = mustListAttempts(t, settler, pending.ID)
	if len(attempts) != 1 || attempts[0].Status != WorkflowTaskAttemptAbandoned ||
		attempts[0].Error != ErrWorkflowDeadline.Error() ||
		!attempts[0].FinishedAt.Equal(raceAt) {
		t.Errorf("attempt after the race = %+v, want one deadline-abandoned attempt at %v",
			attempts, raceAt)
	}
	steps := mustListSteps(t, settler, pending.ID)
	if len(steps) != 1 || steps[0].Status != WorkflowStepFailed ||
		steps[0].LastError != ErrWorkflowDeadline.Error() {
		t.Errorf("occurrence after the race = %+v, want the deadline failure", steps)
	}
}

// TestWorkflowExpireDeadlinesSweep proves the sweep is bounded and ordered by
// deadline, terminalizes never-claimed and in-flight executions alike with
// their attempts abandoned, is idempotent on a repeat pass, and leaves a live
// execution untouched.
func TestWorkflowExpireDeadlinesSweep(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()
	def := workflowTestDefinition("orders", 1)

	// Given a pending execution, a claimed execution with an in-flight
	// attempt, and a live execution whose deadline has not lapsed.
	pendingRow := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "sweep-pending", def))
	running, _ := startWorkflowFirstAttempt(t, st, def, "store", "sweep-running")
	alive := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "sweep-alive", def,
			workflowTestBase.Add(time.Minute)))
	for _, seed := range []struct {
		id       string
		deadline time.Time
	}{
		{pendingRow.ID, workflowTestBase.Add(20 * time.Minute)},
		{running.ID, workflowTestBase.Add(30 * time.Minute)},
	} {
		if _, err := st.db.ExecContext(ctx,
			`UPDATE workflow_executions SET deadline = $2 WHERE id = $1`,
			seed.id, seed.deadline); err != nil {
			t.Fatalf("seed deadline: %v", err)
		}
	}
	expiredAt := workflowTestBase.Add(time.Hour)
	setClock(expiredAt)

	// Then: the limit-1 sweep expires only the earliest lapsed deadline.
	n, err := st.ExpireWorkflowDeadlines(ctx, 1)
	if err != nil || n != 1 {
		t.Fatalf("first sweep = (%d, %v), want (1, nil)", n, err)
	}
	first := getWorkflowExecution(t, st, pendingRow.ID)
	if first.Activity != WorkflowActivityTimedOut {
		t.Errorf("earliest lapsed deadline = %q, want timed_out", first.Activity)
	}
	if first.TerminalReason != WorkflowTerminalReasonDeadline {
		t.Errorf("earliest terminal reason = %q, want %q",
			first.TerminalReason, WorkflowTerminalReasonDeadline)
	}
	if first.FinishedAt.IsZero() {
		t.Error("expired pending execution has no finished_at")
	}
	// The limit-1 pass orders by deadline, so only the pending row (earlier
	// deadline) expires: the claimed row keeps its lease, in-flight attempt,
	// occurrence, and history untouched.
	second := getWorkflowExecution(t, st, running.ID)
	if second.Activity != WorkflowActivityRunning ||
		second.TerminalReason != "" || second.Claim.Token != 1 {
		t.Errorf("later-deadline row after the limit-1 sweep = activity %q/reason %q/token %d, want running/empty/1",
			second.Activity, second.TerminalReason, second.Claim.Token)
	}
	if second.Claim.LeaseUntil.IsZero() {
		t.Error("later-deadline row lost its claim lease during the limit-1 sweep")
	}
	inflightAttempts := mustListAttempts(t, st, running.ID)
	if len(inflightAttempts) != 1 ||
		inflightAttempts[0].Status != WorkflowTaskAttemptRunning {
		t.Errorf("in-flight attempt after the limit-1 sweep = %+v, want one running attempt",
			inflightAttempts)
	}
	inflightSteps := mustListSteps(t, st, running.ID)
	if len(inflightSteps) != 1 || inflightSteps[0].Status != WorkflowStepRunning {
		t.Errorf("in-flight occurrence after the limit-1 sweep = %+v, want the running step",
			inflightSteps)
	}
	if events := workflowHistoryEvents(t, st, running.ID); countWorkflowEvents(
		events, WorkflowHistoryExecutionTimedOut) != 0 {
		t.Errorf("later-deadline timeout events after the limit-1 sweep = %v, want none", events)
	}

	// The never-claimed row terminalizes with a failed start occurrence, no
	// attempts, and a single timeout event.
	if attempts := mustListAttempts(t, st, pendingRow.ID); len(attempts) != 0 {
		t.Errorf("pending execution attempts after sweep = %d, want 0", len(attempts))
	}
	pendingSteps := mustListSteps(t, st, pendingRow.ID)
	if len(pendingSteps) != 1 || pendingSteps[0].Status != WorkflowStepFailed ||
		pendingSteps[0].LastError != ErrWorkflowDeadline.Error() {
		t.Errorf("pending occurrence after sweep = %+v, want the deadline failure", pendingSteps)
	}
	pendingEvents := workflowHistoryEvents(t, st, pendingRow.ID)
	if count := countWorkflowEvents(pendingEvents, WorkflowHistoryExecutionTimedOut); count != 1 {
		t.Errorf("pending timeout events = %d, want 1 (history %v)", count, pendingEvents)
	}

	// The second pass expires the claimed execution.
	n, err = st.ExpireWorkflowDeadlines(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("second sweep = (%d, %v), want (1, nil)", n, err)
	}
	claimedFinal := getWorkflowExecution(t, st, running.ID)
	if claimedFinal.Activity != WorkflowActivityTimedOut {
		t.Fatalf("claimed execution after sweep = %q, want timed_out", claimedFinal.Activity)
	}
	if claimedFinal.Claim.Token != 2 {
		t.Errorf("claim token = %d, want 2 (the sweep fenced the stale claimant)",
			claimedFinal.Claim.Token)
	}
	if !claimedFinal.Claim.LeaseUntil.IsZero() {
		t.Errorf("claim lease after sweep = %v, want cleared", claimedFinal.Claim.LeaseUntil)
	}
	runningAttempts := mustListAttempts(t, st, running.ID)
	if len(runningAttempts) != 1 ||
		runningAttempts[0].Status != WorkflowTaskAttemptAbandoned ||
		runningAttempts[0].Error != ErrWorkflowDeadline.Error() ||
		!runningAttempts[0].FinishedAt.Equal(expiredAt) {
		t.Errorf("in-flight attempt after sweep = %+v, want one deadline-abandoned attempt",
			runningAttempts)
	}
	runningSteps := mustListSteps(t, st, running.ID)
	if len(runningSteps) != 1 || runningSteps[0].Status != WorkflowStepFailed ||
		runningSteps[0].LastError != ErrWorkflowDeadline.Error() {
		t.Errorf("in-flight occurrence after sweep = %+v, want the deadline failure",
			runningSteps)
	}
	runningEvents := workflowHistoryEvents(t, st, running.ID)
	if count := countWorkflowEvents(runningEvents, WorkflowHistoryExecutionTimedOut); count != 1 {
		t.Errorf("claimed timeout events = %d, want 1 (history %v)", count, runningEvents)
	}

	// A repeat pass finds nothing left to expire, and invalid limits are
	// rejected.
	if n, err := st.ExpireWorkflowDeadlines(ctx, 10); err != nil || n != 0 {
		t.Errorf("repeat sweep = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := st.ExpireWorkflowDeadlines(ctx, 0); err == nil {
		t.Error("sweep without a positive limit = nil error, want rejection")
	}

	// The live execution is untouched.
	finalAlive := getWorkflowExecution(t, st, alive.ID)
	if finalAlive.Activity != WorkflowActivityPending ||
		!finalAlive.Deadline.Equal(alive.Deadline) || !finalAlive.FinishedAt.IsZero() {
		t.Errorf("live execution after sweeps = %q/%v, want the untouched pending row",
			finalAlive.Activity, finalAlive.Deadline)
	}
	if events := workflowHistoryEvents(t, st, alive.ID); len(events) != 2 {
		t.Errorf("live execution history after sweeps = %d events, want only creation", len(events))
	}
}

// TestWorkflowDueCursorPassLocalRediscovery proves the due cursor is a
// pass-local position, not a durable watermark: a row that becomes eligible at
// an (eligible_at, id) position behind the active page cursor is missed by the
// ongoing pass, yet restarting with an empty cursor rediscovers it, so no
// eligible item is permanently skipped across a pass reset.
func TestWorkflowDueCursorPassLocalRediscovery(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()
	def := workflowSucceedDefinition("quick")

	// Given a pending row created before the due row, so its (eligible_at, id)
	// position sorts ahead of the due row while it is not yet eligible.
	deferred := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "due-deferred", def,
			workflowTestBase))
	due := createReadyWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "due-published", def,
			workflowTestBase.Add(time.Second)))
	publishWorkflowTestExecution(t, st, "publisher", "pub-1")

	// The due view compares deadline against the database clock while the
	// fixture instants come from the deterministic test clock, so anchor both
	// deadlines ahead of real time.
	for _, id := range []string{deferred.ID, due.ID} {
		if _, err := st.db.ExecContext(ctx,
			`UPDATE workflow_executions
			 SET deadline = clock_timestamp() + interval '1 day'
			 WHERE id = $1`, id); err != nil {
			t.Fatalf("seed deadline: %v", err)
		}
	}

	duePage := func(after WorkflowDueCursor, limit int) ([]WorkflowExecutionSummary, WorkflowDueCursor) {
		t.Helper()
		rows, next, err := st.ListDueWorkflowExecutions(ctx, after, limit)
		if err != nil {
			t.Fatalf("ListDueWorkflowExecutions(limit %d): %v", limit, err)
		}
		return rows, next
	}
	idsOf := func(rows []WorkflowExecutionSummary) []string {
		ids := make([]string, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		return ids
	}

	// Then: the active pass sees only the due row and stops at its exact
	// position, which the deferred row already sorts behind.
	page, cursor := duePage(WorkflowDueCursor{}, 10)
	if ids := idsOf(page); len(ids) != 1 || ids[0] != due.ID {
		t.Fatalf("initial due page = %v, want only %s", ids, due.ID)
	}
	if cursor.ID != due.ID ||
		!cursor.EligibleAt.Equal(workflowTestBase.Add(time.Second)) {
		t.Fatalf("pass cursor = %+v, want the due row's deterministic position", cursor)
	}

	// When: the deferred row becomes eligible behind the page cursor.
	setClock(workflowTestBase.Add(2 * time.Second))
	if _, err := st.MarkWorkflowExecutionReady(ctx, deferred.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	publishWorkflowTestExecution(t, st, "publisher", "pub-2")
	behind := getWorkflowExecution(t, st, deferred.ID)
	if !behind.EligibleAt.Before(cursor.EligibleAt) {
		t.Fatalf("deferred eligible_at = %v, want a position behind cursor %v",
			behind.EligibleAt, cursor.EligibleAt)
	}

	// Then: the ongoing pass may miss the row past its cursor and retains the
	// cursor instead of rewinding.
	rest, end := duePage(cursor, 10)
	if ids := idsOf(rest); len(ids) != 0 {
		t.Errorf("continuation page = %v, want no rows past the cursor", ids)
	}
	if end != cursor {
		t.Errorf("continuation cursor = %+v, want the retained %+v", end, cursor)
	}

	// And: restarting with an empty cursor rediscovers it first, proving the
	// cursor never persisted as a durable watermark.
	restarted, _ := duePage(WorkflowDueCursor{}, 10)
	if ids := idsOf(restarted); len(ids) != 2 ||
		ids[0] != deferred.ID || ids[1] != due.ID {
		t.Fatalf("restarted pass = %v, want [%s %s] in eligibility order",
			idsOf(restarted), deferred.ID, due.ID)
	}
	if !restarted[0].EligibleAt.Equal(workflowTestBase) {
		t.Errorf("rediscovered eligible_at = %v, want the deferred row's %v",
			restarted[0].EligibleAt, workflowTestBase)
	}

	// And: draining a fresh pass page by page never permanently skips an
	// eligible item across the reset.
	seen := map[string]int{}
	pass := WorkflowDueCursor{}
	for pages := 0; ; pages++ {
		if pages > 4 {
			t.Fatalf("due drain did not terminate, seen %v", seen)
		}
		rows, next := duePage(pass, 1)
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			seen[row.ID]++
		}
		pass = next
	}
	if len(seen) != 2 || seen[deferred.ID] != 1 || seen[due.ID] != 1 {
		t.Errorf("drained pass = %v, want each eligible item exactly once", seen)
	}
}

// TestWorkflowTxCanceledCommittedErrorRollsBack proves a workflow mutation
// canceled while reporting a committed deadline terminalization rolls its
// transaction back and reports only context.Canceled: the terminalization
// never committed, so callers must not observe ErrWorkflowDeadline as a
// durable outcome, the in-transaction UPDATE must not persist, and the
// canceled transaction must release its connection so the next persistence
// transaction commits normally.
func TestWorkflowTxCanceledCommittedErrorRollsBack(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	seed := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "cancel-committed",
			workflowTestDefinition("orders", 1)))

	// When: the callback performs a real UPDATE, then cancels the context
	// and reports the committed deadline error.
	txCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := st.workflowTx(txCtx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(txCtx,
			`UPDATE workflow_executions SET last_error = 'uncommitted' WHERE id = $1`,
			seed.ID); err != nil {
			return fmt.Errorf("canceled-commit probe update: %w", err)
		}
		cancel()
		return &workflowCommittedError{err: ErrWorkflowDeadline}
	})

	// Then: only the context error surfaces — the committed deadline error
	// must not leak through a transaction that never committed.
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled committed-error mutation = %v, want context.Canceled",
			err)
	}
	if errors.Is(err, ErrWorkflowDeadline) {
		t.Fatalf("canceled committed-error mutation = %v, must not report the "+
			"uncommitted deadline terminalization as durable", err)
	}

	// And: the UPDATE rolled back with the transaction.
	if got := getWorkflowExecution(t, st, seed.ID); got.LastError != seed.LastError {
		t.Fatalf("last_error after canceled mutation = %q, want the update "+
			"rolled back to %q", got.LastError, seed.LastError)
	}

	// And: the canceled transaction released its connection, so a subsequent
	// persistence transaction on the same handle commits its own UPDATE. The
	// bounded context keeps a leaked transaction a clear failure instead of
	// an indefinite row-lock wait.
	waitForPoolIdle(t, st)
	nextCtx, nextCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer nextCancel()
	if err := st.workflowTx(nextCtx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(nextCtx, `
			UPDATE workflow_executions SET last_error = $2 WHERE id = $1`,
			seed.ID, "committed-after-cancel"); err != nil {
			return fmt.Errorf("post-cancel probe update: %w", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("persistence transaction after canceled mutation: %v", err)
	}
	if got := getWorkflowExecution(t, st, seed.ID); got.LastError != "committed-after-cancel" {
		t.Fatalf("last_error after persistence transaction = %q, want %q",
			got.LastError, "committed-after-cancel")
	}
}
