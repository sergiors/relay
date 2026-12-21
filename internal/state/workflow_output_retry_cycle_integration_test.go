//go:build integration

// Derived output across redrive cycles: the occurrence's output attempt comes
// from the latest successful retry cycle of (execution_id, step_sequence,
// retry_cycle), never from a stored pointer, while earlier successful attempts
// stay readable in the attempt list. A second success is only legal in a new
// retry cycle; the same cycle stays unique.

package state

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestWorkflowOutputDerivesLatestRetryCycle settles a cycle-0 success through
// the API, seeds a cycle-1 successful attempt (the future redrive shape, no
// redrive operation exists yet), and verifies the step list derives the
// cycle-1 attempt as output while the attempt list keeps both cycles, and
// that a duplicate success inside the seeded cycle is still rejected.
func TestWorkflowOutputDerivesLatestRetryCycle(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()
	def := workflowTestDefinition("orders", 0)

	// Given: a task occurrence succeeded in retry cycle 0 with its own result.
	exec, stepSequence := startWorkflowFirstAttempt(t, st, def, "store", "cycle-output")
	cycle0Result := `{"cycle":0}`
	setClock(workflowTestBase.Add(3 * time.Second))
	if _, _, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence:           workflowFenceOf(exec),
		AttemptSequence: mustListAttempts(t, st, exec.ID)[0].Sequence,
		Result:          cycle0Result,
	}); err != nil {
		t.Fatalf("settle cycle-0 success: %v", err)
	}
	steps := mustListSteps(t, st, exec.ID)
	if steps[0].Status != WorkflowStepSucceeded ||
		steps[0].OutputAttemptSequence != mustListAttempts(t, st, exec.ID)[0].Sequence ||
		!steps[0].HasOutput || steps[0].Output != cycle0Result {
		t.Fatalf("cycle-0 occurrence = %+v, want succeeded with its attempt as output",
			steps[0])
	}

	// When: a later redrive cycle commits another successful attempt for the
	// same step occurrence, as one consistent fixture: history events, the
	// attempt row, the occurrence counters, and the execution projection all
	// move together inside a single workflow transaction.
	current := getWorkflowExecution(t, st, exec.ID)
	if current.CurrentStepSequence != stepSequence {
		t.Fatalf("current step = %d, want start step %d",
			current.CurrentStepSequence, stepSequence)
	}
	seededAt := workflowTestBase.Add(4 * time.Second)
	var seedSequence int64
	if err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		seeded, err := st.lockWorkflowExecutionTx(ctx, tx, exec.ID)
		if err != nil {
			return err
		}
		occ, err := st.lockWorkflowStepTx(ctx, tx, exec.ID, stepSequence)
		if err != nil {
			return err
		}
		seeded.RedriveGeneration = 1
		number := occ.AttemptCount + 1
		seedSequence = seeded.HistorySequence + 1
		if err := appendWorkflowHistoryTx(ctx, tx, &seeded,
			WorkflowHistoryAttemptStarted, occ.Sequence, occ.Name, occ.Kind,
			number, string(WorkflowTaskAttemptRunning), "",
			workflowHistoryDetails(map[string]any{
				"attempt":          number,
				"attempt_sequence": seedSequence,
				"retry_cycle":      seeded.RedriveGeneration,
				"failure_count":    occ.FailureCount,
			}), seededAt); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO workflow_task_attempts
				(execution_id, sequence, step_sequence, retry_cycle, attempt,
				 status, started_at, finished_at, error, result, metadata)
			VALUES ($1, $2, $3, $4, $5, 'running', $6, NULL, '', NULL,
				'{}'::jsonb)`,
			seeded.ID, seedSequence, stepSequence, seeded.RedriveGeneration,
			number, seededAt,
		); err != nil {
			return fmt.Errorf("seed cycle-1 attempt start: %w", err)
		}
		if err := appendWorkflowHistoryTx(ctx, tx, &seeded,
			WorkflowHistoryAttemptSucceeded, occ.Sequence, occ.Name, occ.Kind,
			number, string(WorkflowTaskAttemptSucceeded), "",
			workflowHistoryDetails(map[string]any{
				"attempt_sequence": seedSequence,
				"retry_cycle":      seeded.RedriveGeneration,
				"has_result":       true,
			}), seededAt); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_task_attempts
			SET status = 'succeeded', finished_at = $3, error = '',
				result = $4, metadata = '{}'::jsonb
			WHERE execution_id = $1 AND sequence = $2`,
			seeded.ID, seedSequence, seededAt, `{"cycle":1}`,
		); err != nil {
			return fmt.Errorf("seed cycle-1 attempt success: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_step_occurrences
			SET attempt_count = $3, updated_at = $4, completed_at = $4,
				last_error = ''
			WHERE execution_id = $1 AND sequence = $2`,
			seeded.ID, occ.Sequence, number, seededAt,
		); err != nil {
			return fmt.Errorf("seed cycle-1 occurrence: %w", err)
		}
		seeded.UpdatedAt = seededAt
		return updateWorkflowExecutionTx(ctx, tx, seeded)
	}); err != nil {
		t.Fatalf("seed cycle-1 success: %v", err)
	}

	// Then: the occurrence still reports succeeded and derives the cycle-1
	// attempt as its output, while the cycle-0 attempt remains listed with
	// its original result.
	steps = mustListSteps(t, st, exec.ID)
	if steps[0].Status != WorkflowStepSucceeded ||
		steps[0].OutputAttemptSequence != seedSequence ||
		!steps[0].HasOutput || steps[0].Output != `{"cycle":1}` {
		t.Fatalf("redriven occurrence = %+v, want succeeded with cycle-1 output",
			steps[0])
	}
	attempts := mustListAttempts(t, st, exec.ID)
	if len(attempts) != 2 {
		t.Fatalf("attempt rows = %d, want both cycles preserved", len(attempts))
	}
	if attempts[0].RetryCycle != 0 || attempts[0].Status != WorkflowTaskAttemptSucceeded ||
		!attempts[0].HasResult || attempts[0].Result != cycle0Result {
		t.Errorf("cycle-0 attempt = %+v, want the untouched success", attempts[0])
	}
	if attempts[1].Sequence != seedSequence || attempts[1].RetryCycle != 1 ||
		attempts[1].Status != WorkflowTaskAttemptSucceeded ||
		!attempts[1].HasResult || attempts[1].Result != `{"cycle":1}` {
		t.Errorf("cycle-1 attempt = %+v, want the seeded success", attempts[1])
	}

	// And: a second success inside the seeded cycle is rejected, so each
	// retry cycle still owns at most one successful attempt.
	if _, err := st.db.ExecContext(ctx, `
		INSERT INTO workflow_task_attempts
			(execution_id, sequence, step_sequence, retry_cycle, attempt,
			 status, started_at, finished_at, error, result, metadata)
		VALUES ($1, $2, $3, 1, 3, 'succeeded', $4, $4, '', $5, '{}'::jsonb)`,
		exec.ID, seedSequence+1, stepSequence, seededAt, `{"cycle":1}`,
	); err == nil {
		t.Fatal("duplicate cycle-1 success accepted, want a unique rejection")
	} else if !strings.Contains(err.Error(), "unique constraint") {
		t.Fatalf("duplicate cycle-1 success error = %v, want a unique rejection", err)
	}
	if attempts := mustListAttempts(t, st, exec.ID); len(attempts) != 2 {
		t.Errorf("attempt rows after rejected duplicate = %d, want 2", len(attempts))
	}
}
