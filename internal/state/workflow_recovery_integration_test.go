//go:build integration

// Infrastructure-recovery guarantees of the workflow store: lease expiry
// abandons the physical attempt instead of failing it, repeated recovery at
// retries=0 consumes no handler retry budget and never strands the step, later
// physical attempts continue at the same logical failure position, and a
// definitive failure of a task without a catch terminalizes the execution.

package state

import (
	"context"
	"errors"
	"testing"
	"time"
)

const workflowRecoveryMessage = "workflow claim lease expired before the task attempt completed; the attempt was abandoned and its outcome is unknown"

// TestWorkflowLeaseRecoveryRetriesZeroAbandonsWithoutBudgetConsumption drives
// a retries=0 task through two lease expiries: each recovery abandons the
// in-flight physical attempt, leaves the occurrence retrying at the same
// logical position with its definitive-failure budget untouched, and a later
// physical attempt starts normally. Only a definitive failure finally
// exhausts the single permitted failure.
func TestWorkflowLeaseRecoveryRetriesZeroAbandonsWithoutBudgetConsumption(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()
	// retries=0: one attempt plus no retries, so exactly ONE definitive
	// failure is the whole budget (retry.MaxAttempts(0) == 1).
	def := workflowTestDefinition("orders", 0)

	exec, stepSequence := startWorkflowFirstAttempt(t, st, def, "store", "retries-zero")
	fence := workflowFenceOf(exec)
	leaseEnd := workflowTestBase.Add(WorkflowClaimLease)
	owners := []string{"worker-b", "worker-c"}
	instances := []string{"inc-b", "inc-c"}

	// Two rounds of lease expiry with a fresh in-flight attempt each.
	for round := 1; round <= 2; round++ {
		reclaimAt := leaseEnd
		setClock(reclaimAt)
		reclaimed := claimWorkflowTestExecution(t, st, exec.ID,
			owners[round-1], instances[round-1],
			reclaimAt, reclaimAt.Add(time.Minute))
		if reclaimed.Claim.Token != int64(round+1) {
			t.Fatalf("round %d claim token = %d, want %d",
				round, reclaimed.Claim.Token, round+1)
		}
		fence = workflowFenceOf(reclaimed)
		leaseEnd = reclaimed.Claim.LeaseUntil

		// Then: the physical attempt is abandoned, not failed, and the
		// occurrence returns to retrying with no budget consumed.
		attempts := mustListAttempts(t, st, exec.ID)
		if len(attempts) != round {
			t.Fatalf("round %d attempts = %d, want %d", round, len(attempts), round)
		}
		abandoned := attempts[round-1]
		if abandoned.Status != WorkflowTaskAttemptAbandoned ||
			abandoned.Error != workflowRecoveryMessage ||
			!abandoned.FinishedAt.Equal(reclaimAt) {
			t.Errorf("round %d recovered attempt = %+v, want abandoned at %v",
				round, abandoned, reclaimAt)
		}
		if outcome := workflowAttemptMetadata(t, abandoned)["outcome"]; outcome !=
			WorkflowTaskAttemptOutcomeAbandoned {
			t.Errorf("round %d recovered outcome = %v, want %q",
				round, outcome, WorkflowTaskAttemptOutcomeAbandoned)
		}
		steps := mustListSteps(t, st, exec.ID)
		if len(steps) != 1 {
			t.Fatalf("round %d occurrences = %d, want 1", round, len(steps))
		}
		occ := steps[0]
		if occ.Status != WorkflowStepRetrying ||
			!occ.NextAttemptAt.Equal(reclaimAt) ||
			occ.LastError != workflowRecoveryMessage {
			t.Errorf("round %d occurrence = %+v, want retrying at %v after recovery",
				round, occ, reclaimAt)
		}
		if occ.FailureCount != 0 {
			t.Errorf("round %d failure count = %d, want 0: abandonment consumes no budget",
				round, occ.FailureCount)
		}
		if occ.AttemptCount != round {
			t.Errorf("round %d attempt count = %d, want %d physical attempts",
				round, occ.AttemptCount, round)
		}
		if recovery := countWorkflowEvents(
			workflowHistoryEvents(t, st, exec.ID), WorkflowHistoryClaimRecovered); recovery != round {
			t.Errorf("recovery events after round %d = %d, want %d", round, recovery, round)
		}
		row := getWorkflowExecution(t, st, exec.ID)
		if row.TerminalReason != "" {
			t.Errorf("round %d terminal reason = %q, want empty for a live execution",
				round, row.TerminalReason)
		}

		// When: the new claimant starts the next physical attempt at the
		// same logical position despite retries=0.
		startedAt := reclaimAt.Add(time.Second)
		setClock(startedAt)
		_, attempt, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
			Fence: fence, StepSequence: stepSequence,
		})
		// Then: the attempt starts because no definitive failure was spent.
		if err != nil {
			t.Fatalf("round %d StartWorkflowTaskAttempt after recovery: %v", round, err)
		}
		if attempt.Attempt != round+1 || attempt.StepSequence != stepSequence {
			t.Errorf("round %d physical attempt = %d on step %d, want %d",
				round, attempt.Attempt, attempt.StepSequence, round+1)
		}
	}

	// When: the third physical attempt records a definitive failure with a
	// retry disposition, the single permitted failure is finally consumed.
	attempts := mustListAttempts(t, st, exec.ID)
	if len(attempts) != 3 {
		t.Fatalf("attempts before the definitive failure = %d, want 3", len(attempts))
	}
	failAt := leaseEnd.Add(-time.Second)
	setClock(failAt)
	execAfter, failed, err := st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence:           fence,
		AttemptSequence: attempts[2].Sequence,
		Error:           "boom",
		Disposition:     WorkflowTaskFailureRetry,
	})
	if err != nil {
		t.Fatalf("FailWorkflowTaskAttempt: %v", err)
	}
	if failed.Status != WorkflowTaskAttemptFailed || failed.Error != "boom" {
		t.Errorf("definitive failure = %+v, want the settled failed attempt", failed)
	}
	if execAfter.Activity != WorkflowActivityRunning {
		t.Errorf("execution after the exhausting failure = %q, want claimed and running",
			execAfter.Activity)
	}
	steps := mustListSteps(t, st, exec.ID)
	occ := steps[0]
	if occ.Status != WorkflowStepFailed || occ.FailureCount != 1 ||
		occ.AttemptCount != 3 || !occ.CompletedAt.Equal(failAt) {
		t.Errorf("occurrence after the definitive failure = %+v, want one failed of three attempts",
			occ)
	}

	// Then: the budget is now genuinely spent, and only the catch path
	// remains.
	if _, _, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: fence, StepSequence: stepSequence,
	}); !errors.Is(err, ErrWorkflowAttemptsExhausted) {
		t.Errorf("attempt after exhaustion error = %v, want ErrWorkflowAttemptsExhausted", err)
	}
}

// TestWorkflowTaskWithoutCatchFailsDefinitively pins the no-catch contract: a
// definitively failed task without a declared catch cannot advance the graph
// and must terminalize the execution as failed with a structured terminal
// reason.
func TestWorkflowTaskWithoutCatchFailsDefinitively(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()
	def := workflowTestDefinition("orders", 0)
	for i := range def.Steps {
		if def.Steps[i].Kind == "task" {
			def.Steps[i].Catch = ""
		}
	}

	exec, stepSequence := startWorkflowFirstAttempt(t, st, def, "store", "no-catch")
	fence := workflowFenceOf(exec)
	attempts := mustListAttempts(t, st, exec.ID)
	if len(attempts) != 1 {
		t.Fatalf("attempts after start = %d, want 1", len(attempts))
	}

	failAt := workflowTestBase.Add(3 * time.Second)
	setClock(failAt)
	if _, _, err := st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence:           fence,
		AttemptSequence: attempts[0].Sequence,
		Error:           "boom",
		Disposition:     WorkflowTaskFailureExhausted,
	}); err != nil {
		t.Fatalf("FailWorkflowTaskAttempt: %v", err)
	}
	steps := mustListSteps(t, st, exec.ID)
	if steps[0].Status != WorkflowStepFailed {
		t.Fatalf("occurrence after the definitive failure = %q, want failed", steps[0].Status)
	}

	// Then: the failed task cannot advance the graph; without a catch the
	// only valid decision is a failed terminal transition.
	advanceAt := failAt.Add(time.Second)
	setClock(advanceAt)
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence, Next: "route",
	}); !errors.Is(err, ErrWorkflowInvalidState) {
		t.Errorf("advance without a catch error = %v, want ErrWorkflowInvalidState", err)
	}
	terminal, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence,
		Terminal: WorkflowExecutionFailed,
	})
	if err != nil {
		t.Fatalf("terminal TransitionWorkflowStep without a catch: %v", err)
	}
	if terminal.Activity != WorkflowActivityFailed ||
		terminal.Status != WorkflowExecutionFailed {
		t.Fatalf("terminal status/activity = %q/%q, want FAILED/failed",
			terminal.Status, terminal.Activity)
	}
	// The structured terminal reason for this path is pinned separately by
	// TestWorkflowUnhandledTaskFailureTerminalReason; this scenario owns the
	// last-error fallback: no explicit LastError was supplied, so the terminal
	// execution keeps the occurrence's failure detail.
	if !terminal.FinishedAt.Equal(advanceAt) || terminal.LastError != "boom" {
		t.Errorf("terminal finish = %v/error %q, want %v/boom",
			terminal.FinishedAt, terminal.LastError, advanceAt)
	}
	if !terminal.Claim.LeaseUntil.IsZero() {
		t.Errorf("terminal claim lease = %v, want cleared", terminal.Claim.LeaseUntil)
	}
	finalEvents := workflowHistoryEvents(t, st, exec.ID)
	if got := finalEvents[len(finalEvents)-1].Event; got != WorkflowHistoryExecutionFailed {
		t.Errorf("final history event = %v, want execution_failed", got)
	}
}

// countWorkflowEvents counts one event kind in an execution's history. It is
// shared by the recovery suites.
func countWorkflowEvents(events []WorkflowHistoryEvent, kind WorkflowHistoryEventKind) int {
	count := 0
	for _, event := range events {
		if event.Event == kind {
			count++
		}
	}
	return count
}
