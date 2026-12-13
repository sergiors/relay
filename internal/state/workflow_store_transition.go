package state

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"relay/internal/app"
	"relay/internal/retry"
)

// Step and task-attempt transitions. These functions own the per-step state
// machine rows (workflow_step_occurrences, workflow_task_attempts) and the
// history events they append; the execution root transaction helpers live in
// workflow_store.go.

// BeginWorkflowExecution enters the definition's start step and allocates its
// first step occurrence. It must be called exactly once per execution, after
// the first claim. A task/switch start continues under that claim; a wait start
// parks the execution and surrenders the claim for its timed publication; a
// succeed/fail start terminalizes immediately.
func (st *State) BeginWorkflowExecution(
	ctx context.Context,
	fence WorkflowFence,
) (WorkflowExecution, WorkflowStepOccurrence, error) {
	if err := validateWorkflowFence(fence); err != nil {
		return WorkflowExecution{}, WorkflowStepOccurrence{}, err
	}
	var (
		result WorkflowExecution
		occ    WorkflowStepOccurrence
	)
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		exec, err := st.lockWorkflowFenceTx(ctx, tx, fence)
		if err != nil {
			return err
		}
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		if err := st.requireWorkflowActiveTx(ctx, tx, &exec, now); err != nil {
			result = exec
			return err
		}
		if err := requireWorkflowClaim(exec, now); err != nil {
			return err
		}
		if exec.CurrentStepSequence == 0 {
			return fmt.Errorf("%w: creation did not persist a start occurrence",
				ErrWorkflowInvalidState)
		}
		occ, err = st.lockWorkflowStepTx(ctx, tx, exec.ID, exec.CurrentStepSequence)
		if err != nil {
			return err
		}
		if occ.Status != WorkflowStepEntered {
			return ErrWorkflowAlreadyStarted
		}
		if err := st.activateWorkflowStepTx(ctx, tx, &exec, &occ, now); err != nil {
			return err
		}
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result = exec
		return nil
	})
	return result, occ, err
}

func workflowDefinitionStep(def app.Workflow, name string) (app.WorkflowStep, bool) {
	for _, step := range def.Steps {
		if step.Name == name {
			return step, true
		}
	}
	return app.WorkflowStep{}, false
}

// insertWorkflowStepOccurrenceTx persists a new logical step entry. It consumes
// exactly one step_entry_count slot and appends the step_entered event. The
// occurrence starts "entered"; activateWorkflowStepTx applies wait/terminal
// side effects when the execution actually begins that step.
func (st *State) insertWorkflowStepOccurrenceTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	step app.WorkflowStep,
	now time.Time,
) (WorkflowStepOccurrence, error) {
	if err := st.requireWorkflowStepEntryTx(ctx, tx, exec, now); err != nil {
		return WorkflowStepOccurrence{}, err
	}
	exec.StepEntryCount++
	occ := WorkflowStepOccurrence{
		ExecutionID: exec.ID,
		Sequence:    exec.HistorySequence + 1,
		Name:        step.Name,
		Kind:        step.Kind,
		Status:      WorkflowStepEntered,
		EnteredAt:   now,
		UpdatedAt:   now,
		Input:       exec.Payload,
	}
	details := map[string]any{"step_kind": string(step.Kind)}
	switch step.Kind {
	case app.WorkflowStepTask:
		details["task"] = step.Task
		details["retries"] = step.Retries
	case app.WorkflowStepWait:
		details["wait"] = step.Wait.String()
	case app.WorkflowStepSwitch:
		details["default"] = step.Default
	}
	if err := appendWorkflowHistoryTx(ctx, tx, exec, WorkflowHistoryStepEntered,
		occ.Sequence, occ.Name, occ.Kind, 0, string(occ.Status), "",
		workflowHistoryDetails(details), now); err != nil {
		return WorkflowStepOccurrence{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO workflow_step_occurrences
			(execution_id, sequence, step_name, step_kind, status, entered_at,
			 updated_at, completed_at, wait_until, next_attempt_at,
			 transition_to, selected_case, selected_default,
			 input, attempt_count, failure_count, last_error)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, NULL, NULL, '', -1,
			FALSE, $8, 0, 0, '')`,
		occ.ExecutionID, occ.Sequence, occ.Name, string(occ.Kind),
		string(occ.Status), occ.EnteredAt.UTC(), occ.UpdatedAt.UTC(),
		occ.Input); err != nil {
		return WorkflowStepOccurrence{}, fmt.Errorf(
			"enter workflow step %s/%d: %w", exec.ID, occ.Sequence, err)
	}
	exec.CurrentStep = step.Name
	exec.CurrentStepKind = step.Kind
	exec.CurrentStepSequence = occ.Sequence
	exec.UpdatedAt = now
	return occ, nil
}

// activateWorkflowStepTx applies the immediate effect of a step that has just
// been entered: task/switch become runnable, wait parks the execution, and
// succeed/fail terminalize it.
func (st *State) activateWorkflowStepTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	occ *WorkflowStepOccurrence,
	now time.Time,
) error {
	step, ok := workflowDefinitionStep(exec.Definition, occ.Name)
	if !ok {
		return fmt.Errorf("%w: step %q is not declared",
			ErrWorkflowInvalidState, occ.Name)
	}
	switch step.Kind {
	case app.WorkflowStepTask, app.WorkflowStepSwitch:
		setWorkflowActivity(exec, WorkflowActivityRunning)
		exec.EligibleAt = now
	case app.WorkflowStepWait:
		waitUntil := now.Add(step.Wait)
		occ.Status = WorkflowStepWaiting
		occ.WaitUntil = waitUntil
		occ.UpdatedAt = now
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_step_occurrences
			SET status = 'waiting', wait_until = $3, updated_at = $3
			WHERE execution_id = $1 AND sequence = $2`,
			occ.ExecutionID, occ.Sequence, waitUntil); err != nil {
			return fmt.Errorf("activate wait step %s: %w", exec.ID, err)
		}
		setWorkflowActivity(exec, WorkflowActivityWaiting)
		exec.EligibleAt = waitUntil
		scheduleWorkflowPublication(exec)
		exec.Claim.LeaseUntil = time.Time{}
		exec.Claim.Owner = ""
		exec.Claim.Instance = ""
		if err := appendWorkflowHistoryTx(ctx, tx, exec,
			WorkflowHistoryWaitStarted, occ.Sequence, occ.Name, occ.Kind, 0,
			string(WorkflowStepWaiting), "", workflowHistoryDetails(map[string]any{
				"wait_until": waitUntil.UTC().Format(time.RFC3339Nano),
			}), now); err != nil {
			return err
		}
	case app.WorkflowStepSucceed:
		occ.Status = WorkflowStepSucceeded
		occ.CompletedAt = now
		occ.UpdatedAt = now
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_step_occurrences
			SET status = 'succeeded', completed_at = $3, updated_at = $3
			WHERE execution_id = $1 AND sequence = $2`,
			occ.ExecutionID, occ.Sequence, now); err != nil {
			return fmt.Errorf("activate succeed step %s: %w", exec.ID, err)
		}
		exec.LastError = ""
		setWorkflowTerminal(exec, WorkflowActivitySucceeded,
			WorkflowTerminalReasonSucceeded, now)
		if err := appendWorkflowHistoryTx(ctx, tx, exec,
			WorkflowHistoryExecutionSucceeded, occ.Sequence, occ.Name, occ.Kind, 0,
			string(WorkflowExecutionSucceeded), "", workflowHistoryDetails(map[string]any{
				"step":            occ.Name,
				"terminal_reason": string(WorkflowTerminalReasonSucceeded),
			}), now); err != nil {
			return err
		}
	case app.WorkflowStepFail:
		occ.Status = WorkflowStepFailed
		occ.CompletedAt = now
		occ.UpdatedAt = now
		occ.LastError = step.FailMessage
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_step_occurrences
			SET status = 'failed', completed_at = $3, updated_at = $3, last_error = $4
			WHERE execution_id = $1 AND sequence = $2`,
			occ.ExecutionID, occ.Sequence, now, step.FailMessage); err != nil {
			return fmt.Errorf("activate fail step %s: %w", exec.ID, err)
		}
		if exec.LastError == "" {
			exec.LastError = step.FailMessage
		}
		setWorkflowTerminal(exec, WorkflowActivityFailed,
			WorkflowTerminalReasonFailStep, now)
		if err := appendWorkflowHistoryTx(ctx, tx, exec,
			WorkflowHistoryExecutionFailed, occ.Sequence, occ.Name, occ.Kind, 0,
			string(WorkflowExecutionFailed), exec.LastError,
			workflowHistoryDetails(map[string]any{
				"step":            occ.Name,
				"reason":          step.FailMessage,
				"terminal_reason": string(WorkflowTerminalReasonFailStep),
			}), now); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: unknown step kind %q", ErrWorkflowInvalidState, step.Kind)
	}
	return nil
}

func (st *State) enterWorkflowStepTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	step app.WorkflowStep,
	now time.Time,
) (WorkflowStepOccurrence, error) {
	occ, err := st.insertWorkflowStepOccurrenceTx(ctx, tx, exec, step, now)
	if err != nil {
		return WorkflowStepOccurrence{}, err
	}
	if err := st.activateWorkflowStepTx(ctx, tx, exec, &occ, now); err != nil {
		return WorkflowStepOccurrence{}, err
	}
	return occ, nil
}

func (st *State) lockWorkflowStepTx(
	ctx context.Context,
	tx *sql.Tx,
	executionID string,
	sequence int64,
) (WorkflowStepOccurrence, error) {
	occ, err := scanWorkflowStepOccurrence(tx.QueryRowContext(ctx, `
		SELECT o.execution_id, o.sequence, o.step_name, o.step_kind, o.status,
			o.entered_at, o.updated_at, o.completed_at, o.wait_until,
			o.next_attempt_at, o.transition_to, o.selected_case,
			o.selected_default, o.input, oa.sequence, o.attempt_count,
			o.failure_count, o.last_error, oa.result
		FROM workflow_step_occurrences o
		LEFT JOIN LATERAL (
			SELECT oa.sequence, oa.result
			FROM workflow_task_attempts oa
			WHERE oa.execution_id = o.execution_id
			  AND oa.step_sequence = o.sequence
			  AND oa.status = 'succeeded'
			ORDER BY oa.retry_cycle DESC, oa.sequence DESC
			LIMIT 1
		) oa ON o.status = 'succeeded'
		WHERE o.execution_id = $1 AND o.sequence = $2
		FOR UPDATE OF o`, executionID, sequence))
	if errors.Is(err, sql.ErrNoRows) {
		return WorkflowStepOccurrence{}, fmt.Errorf(
			"%w: step occurrence %d", ErrWorkflowStepNotCurrent, sequence)
	}
	if err != nil {
		return WorkflowStepOccurrence{}, fmt.Errorf(
			"lock workflow step %s/%d: %w", executionID, sequence, err)
	}
	return occ, nil
}

// lockWorkflowAttemptTx resolves a physical attempt by its stable shared
// sequence, regardless of how far the graph has advanced since the attempt was
// created.
func (st *State) lockWorkflowAttemptTx(
	ctx context.Context,
	tx *sql.Tx,
	executionID string,
	sequence int64,
) (WorkflowTaskAttempt, error) {
	attempt, err := scanWorkflowTaskAttempt(tx.QueryRowContext(ctx, `
		SELECT execution_id, sequence, step_sequence, retry_cycle, attempt,
			status, started_at, finished_at, error, result,
			metadata::text
		FROM workflow_task_attempts
		WHERE execution_id = $1 AND sequence = $2
		FOR UPDATE`, executionID, sequence))
	if errors.Is(err, sql.ErrNoRows) {
		return WorkflowTaskAttempt{}, ErrWorkflowAttemptNotRunning
	}
	if err != nil {
		return WorkflowTaskAttempt{}, fmt.Errorf(
			"lock workflow attempt %s/%d: %w", executionID, sequence, err)
	}
	return attempt, nil
}

// StartWorkflowTaskAttempt allocates the next physical attempt of the current
// task step. The attempt ordinal keeps advancing across infrastructure recovery;
// the definitive-failure retry budget is checked against FailureCount, not the
// physical ordinal. The execution deadline bounds repeated recovery.
func (st *State) StartWorkflowTaskAttempt(
	ctx context.Context,
	in WorkflowTaskAttemptStart,
) (WorkflowExecution, WorkflowTaskAttempt, error) {
	if err := validateWorkflowFence(in.Fence); err != nil {
		return WorkflowExecution{}, WorkflowTaskAttempt{}, err
	}
	if err := validateWorkflowStepSequence(in.StepSequence); err != nil {
		return WorkflowExecution{}, WorkflowTaskAttempt{}, err
	}
	var (
		result  WorkflowExecution
		attempt WorkflowTaskAttempt
	)
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		exec, err := st.lockWorkflowFenceTx(ctx, tx, in.Fence)
		if err != nil {
			return err
		}
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		if err := st.requireWorkflowActiveTx(ctx, tx, &exec, now); err != nil {
			result = exec
			return err
		}
		if err := requireWorkflowClaim(exec, now); err != nil {
			return err
		}
		if exec.CurrentStepSequence != in.StepSequence {
			return ErrWorkflowStepNotCurrent
		}
		step, ok := workflowDefinitionStep(exec.Definition, exec.CurrentStep)
		if !ok || step.Kind != app.WorkflowStepTask {
			return fmt.Errorf("%w: current step %q is not a task",
				ErrWorkflowInvalidState, exec.CurrentStep)
		}
		occ, err := st.lockWorkflowStepTx(ctx, tx, exec.ID, in.StepSequence)
		if err != nil {
			return err
		}
		switch occ.Status {
		case WorkflowStepEntered, WorkflowStepRetrying:
		case WorkflowStepRunning:
			return ErrWorkflowAttemptInProgress
		case WorkflowStepSucceeded, WorkflowStepFailed, WorkflowStepCancelled:
			if occ.Status == WorkflowStepFailed &&
				occ.FailureCount >= retry.MaxAttempts(step.Retries) {
				return ErrWorkflowAttemptsExhausted
			}
			return ErrWorkflowStepTerminal
		default:
			return fmt.Errorf("%w: task step is %q", ErrWorkflowInvalidState, occ.Status)
		}
		if occ.Status == WorkflowStepRetrying && now.Before(occ.NextAttemptAt) {
			return ErrWorkflowNotDue
		}
		if occ.FailureCount >= retry.MaxAttempts(step.Retries) {
			return ErrWorkflowAttemptsExhausted
		}
		number := occ.AttemptCount + 1
		sequence := exec.HistorySequence + 1
		if err := appendWorkflowHistoryTx(ctx, tx, &exec,
			WorkflowHistoryAttemptStarted, occ.Sequence, occ.Name, occ.Kind,
			number, string(WorkflowTaskAttemptRunning), "",
			workflowHistoryDetails(map[string]any{
				"attempt":          number,
				"attempt_sequence": sequence,
				"retry_cycle":      exec.RedriveGeneration,
				"failure_count":    occ.FailureCount,
			}), now); err != nil {
			return err
		}
		attemptMetadata, err := marshalWorkflowAttemptMetadata(in.Metadata)
		if err != nil {
			return err
		}
		attempt = WorkflowTaskAttempt{
			ExecutionID:  exec.ID,
			Sequence:     sequence,
			StepSequence: occ.Sequence,
			RetryCycle:   exec.RedriveGeneration,
			Attempt:      number,
			Status:       WorkflowTaskAttemptRunning,
			StartedAt:    now,
			Metadata:     attemptMetadata,
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO workflow_task_attempts
				(execution_id, sequence, step_sequence, retry_cycle, attempt,
				 status, started_at, finished_at, error, result, metadata)
			VALUES ($1, $2, $3, $4, $5, 'running', $6, NULL, '', NULL,
				$7::jsonb)`,
			attempt.ExecutionID, attempt.Sequence, attempt.StepSequence,
			attempt.RetryCycle, attempt.Attempt, now,
			string(attempt.Metadata)); err != nil {
			return fmt.Errorf("start workflow attempt %s/%d/%d: %w",
				exec.ID, occ.Sequence, number, err)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_step_occurrences
			SET status = 'running', attempt_count = $3, next_attempt_at = NULL,
				updated_at = $4, completed_at = NULL, last_error = ''
			WHERE execution_id = $1 AND sequence = $2`,
			exec.ID, occ.Sequence, number, now); err != nil {
			return fmt.Errorf("start workflow attempt %s: step update: %w", exec.ID, err)
		}
		setWorkflowActivity(&exec, WorkflowActivityRunning)
		exec.LastError = ""
		exec.UpdatedAt = now
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result = exec
		return nil
	})
	return result, attempt, err
}

// CompleteWorkflowTaskAttempt records a successful attempt and its exact result
// JSON. AttemptSequence is the stable physical attempt reference; a replay of an
// already-committed success returns the stored attempt and current execution
// unchanged, while a mismatched or late success is rejected. A nil error means
// the success is durably committed, whether this call wrote it or read back an
// identical replay; the returned execution and attempt are authoritative. The
// caller then completes the step with TransitionWorkflowStep.
func (st *State) CompleteWorkflowTaskAttempt(
	ctx context.Context,
	in WorkflowTaskAttemptSuccess,
) (WorkflowExecution, WorkflowTaskAttempt, error) {
	if err := validateWorkflowFence(in.Fence); err != nil {
		return WorkflowExecution{}, WorkflowTaskAttempt{}, err
	}
	if err := validateWorkflowAttemptSequence(in.AttemptSequence); err != nil {
		return WorkflowExecution{}, WorkflowTaskAttempt{}, err
	}
	resultJSON, err := validateWorkflowJSONResult(in.Result)
	if err != nil {
		return WorkflowExecution{}, WorkflowTaskAttempt{}, err
	}
	var (
		result  WorkflowExecution
		attempt WorkflowTaskAttempt
	)
	err = st.workflowTx(ctx, func(tx *sql.Tx) error {
		exec, err := st.lockWorkflowExecutionTx(ctx, tx, in.Fence.ExecutionID)
		if err != nil {
			return err
		}
		current, err := st.lockWorkflowAttemptTx(ctx, tx, exec.ID, in.AttemptSequence)
		if err != nil {
			return err
		}
		if current.Status == WorkflowTaskAttemptSucceeded {
			if current.HasResult && current.Result == resultJSON {
				result, attempt = exec, current
				return nil
			}
			return ErrWorkflowReplayMismatch
		}
		if current.Status != WorkflowTaskAttemptRunning {
			return ErrWorkflowReplayMismatch
		}
		if err := requireWorkflowFenceToken(exec, in.Fence); err != nil {
			return err
		}
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		if err := st.requireWorkflowActiveTx(ctx, tx, &exec, now); err != nil {
			result = exec
			return err
		}
		if err := requireWorkflowClaim(exec, now); err != nil {
			return err
		}
		if exec.CurrentStepSequence != current.StepSequence {
			return ErrWorkflowStepNotCurrent
		}
		occ, err := st.lockWorkflowStepTx(ctx, tx, exec.ID, current.StepSequence)
		if err != nil {
			return err
		}
		if occ.Status != WorkflowStepRunning {
			return fmt.Errorf("%w: step is %q", ErrWorkflowInvalidState, occ.Status)
		}
		successMetadata := in.Metadata
		successMetadata.Outcome = WorkflowTaskAttemptOutcomeSucceeded
		settledMetadata, err := mergeWorkflowAttemptMetadata(current.Metadata, successMetadata)
		if err != nil {
			return err
		}
		if err := appendWorkflowHistoryTx(ctx, tx, &exec,
			WorkflowHistoryAttemptSucceeded, occ.Sequence, occ.Name, occ.Kind,
			current.Attempt, string(WorkflowTaskAttemptSucceeded), "",
			workflowHistoryDetails(map[string]any{
				"attempt_sequence": current.Sequence,
				"retry_cycle":      current.RetryCycle,
				"has_result":       true,
			}), now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_task_attempts
			SET status = 'succeeded', finished_at = $3, error = '',
				result = $4, metadata = $5::jsonb
			WHERE execution_id = $1 AND sequence = $2`,
			exec.ID, current.Sequence, now,
			resultJSON,
			string(settledMetadata)); err != nil {
			return fmt.Errorf("complete workflow attempt %s/%d: %w",
				exec.ID, current.Sequence, err)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_step_occurrences
			SET status = 'succeeded', completed_at = $3, updated_at = $3,
				next_attempt_at = NULL, last_error = ''
			WHERE execution_id = $1 AND sequence = $2`,
			exec.ID, occ.Sequence, now); err != nil {
			return fmt.Errorf("complete workflow attempt %s: step update: %w", exec.ID, err)
		}
		current.Status = WorkflowTaskAttemptSucceeded
		current.FinishedAt = now
		current.Duration = now.Sub(current.StartedAt)
		current.Error = ""
		current.HasResult = true
		current.Result = resultJSON
		current.Metadata = settledMetadata
		occ.Status = WorkflowStepSucceeded
		occ.CompletedAt = now
		occ.UpdatedAt = now
		occ.HasOutput = true
		occ.Output = resultJSON
		occ.OutputAttemptSequence = current.Sequence
		occ.LastError = ""
		exec.LastError = ""
		exec.UpdatedAt = now
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result = exec
		attempt = current
		return nil
	})
	return result, attempt, err
}

func marshalWorkflowAttemptMetadata(metadata WorkflowTaskAttemptMetadata) (json.RawMessage, error) {
	encoded, err := json.Marshal(metadata)
	if err != nil {
		return nil, fmt.Errorf("marshal workflow attempt metadata: %w", err)
	}
	return encoded, nil
}

func mergeWorkflowAttemptMetadata(
	existing json.RawMessage,
	add WorkflowTaskAttemptMetadata,
) (json.RawMessage, error) {
	merged := map[string]any{}
	if len(existing) > 0 {
		if err := json.Unmarshal(existing, &merged); err != nil {
			return nil, fmt.Errorf("decode workflow attempt metadata: %w", err)
		}
	}
	encoded, err := json.Marshal(add)
	if err != nil {
		return nil, fmt.Errorf("marshal workflow attempt metadata: %w", err)
	}
	additions := map[string]any{}
	if err := json.Unmarshal(encoded, &additions); err != nil {
		return nil, fmt.Errorf("decode workflow attempt metadata additions: %w", err)
	}
	for key, value := range additions {
		merged[key] = value
	}
	result, err := json.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("marshal merged workflow attempt metadata: %w", err)
	}
	return result, nil
}

// workflowAttemptDisposition reads the disposition recorded on a settled
// attempt. It lets a failure replay compare the committed classification without
// trusting the caller's new metadata.
func workflowAttemptDisposition(metadata json.RawMessage) string {
	var recorded struct {
		Disposition string `json:"disposition"`
	}
	if err := json.Unmarshal(metadata, &recorded); err != nil {
		return ""
	}
	return recorded.Disposition
}

// FailWorkflowTaskAttempt records a definitive failed attempt. A retry
// disposition parks the execution at database-now + retry.Backoff when the
// definitive-failure budget remains; exhausted (or retry on the failure that
// consumes the final allowed attempt) leaves it claimed and running so the
// caller can take the catch transition or fail the workflow. A nil error means
// the failure is durably committed, whether this call wrote it or read back an
// identical replay; the returned execution and attempt are authoritative.
func (st *State) FailWorkflowTaskAttempt(
	ctx context.Context,
	in WorkflowTaskAttemptFailure,
) (WorkflowExecution, WorkflowTaskAttempt, error) {
	if err := validateWorkflowFence(in.Fence); err != nil {
		return WorkflowExecution{}, WorkflowTaskAttempt{}, err
	}
	if err := validateWorkflowAttemptSequence(in.AttemptSequence); err != nil {
		return WorkflowExecution{}, WorkflowTaskAttempt{}, err
	}
	if !in.Disposition.valid() {
		return WorkflowExecution{}, WorkflowTaskAttempt{}, fmt.Errorf(
			"fail workflow task attempt: invalid disposition %q", in.Disposition)
	}
	message := strings.TrimSpace(in.Error)
	if message == "" {
		message = "workflow task attempt failed"
	}
	var (
		result  WorkflowExecution
		attempt WorkflowTaskAttempt
	)
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		exec, err := st.lockWorkflowExecutionTx(ctx, tx, in.Fence.ExecutionID)
		if err != nil {
			return err
		}
		current, err := st.lockWorkflowAttemptTx(ctx, tx, exec.ID, in.AttemptSequence)
		if err != nil {
			return err
		}
		if current.Status == WorkflowTaskAttemptFailed {
			if current.Error == message &&
				workflowAttemptDisposition(current.Metadata) == string(in.Disposition) {
				result, attempt = exec, current
				return nil
			}
			return ErrWorkflowReplayMismatch
		}
		if current.Status != WorkflowTaskAttemptRunning {
			return ErrWorkflowReplayMismatch
		}
		if err := requireWorkflowFenceToken(exec, in.Fence); err != nil {
			return err
		}
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		if err := st.requireWorkflowActiveTx(ctx, tx, &exec, now); err != nil {
			result = exec
			return err
		}
		if err := requireWorkflowClaim(exec, now); err != nil {
			return err
		}
		if exec.CurrentStepSequence != current.StepSequence {
			return ErrWorkflowStepNotCurrent
		}
		step, ok := workflowDefinitionStep(exec.Definition, exec.CurrentStep)
		if !ok || step.Kind != app.WorkflowStepTask {
			return fmt.Errorf("%w: current step %q is not a task",
				ErrWorkflowInvalidState, exec.CurrentStep)
		}
		occ, err := st.lockWorkflowStepTx(ctx, tx, exec.ID, current.StepSequence)
		if err != nil {
			return err
		}
		if occ.Status != WorkflowStepRunning {
			return fmt.Errorf("%w: step is %q", ErrWorkflowInvalidState, occ.Status)
		}

		// The retry budget counts definitive failures, never abandoned
		// infrastructure attempts. The physical attempt ordinal is only an
		// identity and may be much larger than failureCount after recoveries.
		failureCount := occ.FailureCount + 1
		retrying := in.Disposition == WorkflowTaskFailureRetry &&
			failureCount < retry.MaxAttempts(step.Retries)
		var retryAt time.Time
		if retrying {
			retryAt = now.Add(retry.Backoff(failureCount))
		}

		failureMetadata := in.Metadata
		failureMetadata.Disposition = string(in.Disposition)
		if retrying {
			failureMetadata.Outcome = string(WorkflowTaskFailureRetry)
		} else {
			failureMetadata.Outcome = string(WorkflowTaskFailureExhausted)
		}
		settledMetadata, err := mergeWorkflowAttemptMetadata(current.Metadata, failureMetadata)
		if err != nil {
			return err
		}
		if err := appendWorkflowHistoryTx(ctx, tx, &exec,
			WorkflowHistoryAttemptFailed, occ.Sequence, occ.Name, occ.Kind,
			current.Attempt, string(WorkflowTaskAttemptFailed), message,
			workflowHistoryDetails(map[string]any{
				"attempt_sequence": current.Sequence,
				"retry_cycle":      current.RetryCycle,
				"will_retry":       retrying,
				"disposition":      string(in.Disposition),
				"error_class":      in.Metadata.ErrorClass,
				"failure_count":    failureCount,
			}), now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_task_attempts
			SET status = 'failed', finished_at = $3, error = $4,
				result = NULL, metadata = $5::jsonb
			WHERE execution_id = $1 AND sequence = $2`,
			exec.ID, current.Sequence, now,
			message, string(settledMetadata)); err != nil {
			return fmt.Errorf("fail workflow attempt %s/%d: %w",
				exec.ID, current.Sequence, err)
		}
		current.Status = WorkflowTaskAttemptFailed
		current.FinishedAt = now
		current.Duration = now.Sub(current.StartedAt)
		current.Error = message
		current.HasResult = false
		current.Result = ""
		current.Metadata = settledMetadata
		occ.FailureCount = failureCount

		if retrying {
			if err := appendWorkflowHistoryTx(ctx, tx, &exec,
				WorkflowHistoryRetryScheduled, occ.Sequence, occ.Name, occ.Kind,
				current.Attempt, string(WorkflowStepRetrying), message,
				workflowHistoryDetails(map[string]any{
					"attempt_sequence": current.Sequence,
					"retry_cycle":      current.RetryCycle,
					"retry_at":         retryAt.UTC().Format(time.RFC3339Nano),
					"failure_count":    failureCount,
				}), now); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE workflow_step_occurrences
				SET status = 'retrying', next_attempt_at = $3, updated_at = $3,
					completed_at = NULL, last_error = $4, failure_count = $5
				WHERE execution_id = $1 AND sequence = $2`,
				exec.ID, occ.Sequence, retryAt, message, failureCount); err != nil {
				return fmt.Errorf("fail workflow attempt %s: step update: %w", exec.ID, err)
			}
			occ.Status = WorkflowStepRetrying
			occ.NextAttemptAt = retryAt
			occ.UpdatedAt = now
			occ.LastError = message
			setWorkflowActivity(&exec, WorkflowActivityRetrying)
			exec.EligibleAt = retryAt
			scheduleWorkflowPublication(&exec)
			exec.Claim.LeaseUntil = time.Time{}
			exec.Claim.Owner = ""
			exec.Claim.Instance = ""
		} else {
			if _, err := tx.ExecContext(ctx, `
				UPDATE workflow_step_occurrences
				SET status = 'failed', completed_at = $3, updated_at = $3,
					next_attempt_at = NULL, last_error = $4, failure_count = $5
				WHERE execution_id = $1 AND sequence = $2`,
				exec.ID, occ.Sequence, now, message, failureCount); err != nil {
				return fmt.Errorf("fail workflow attempt %s: step update: %w", exec.ID, err)
			}
			occ.Status = WorkflowStepFailed
			occ.CompletedAt = now
			occ.UpdatedAt = now
			occ.LastError = message
			setWorkflowActivity(&exec, WorkflowActivityRunning)
		}
		exec.LastError = message
		exec.UpdatedAt = now
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result = exec
		attempt = current
		return nil
	})
	return result, attempt, err
}

// workflowTransitionReplay recognizes a repeated advance on an occurrence that
// already committed an outgoing transition. committed reports that the
// occurrence has passed this decision point; matches reports that the stored
// decision is the same one the caller replays. A committed mismatch must be
// rejected rather than treated as a fresh transition.
func workflowTransitionReplay(
	exec WorkflowExecution,
	occ WorkflowStepOccurrence,
	step app.WorkflowStep,
	next string,
	in WorkflowStepTransition,
) (committed bool, matches bool) {
	if occ.TransitionTo == "" {
		return false, false
	}
	if next == "" || next != occ.TransitionTo {
		return true, false
	}
	if step.Kind == app.WorkflowStepSwitch {
		if occ.SelectedCase != in.SwitchCase ||
			occ.SelectedDefault != in.SwitchDefault {
			return true, false
		}
	}
	return true, true
}

// workflowTerminalMessage resolves the LastError a terminal transition durably
// records. An explicit request value wins; a failed occurrence contributes its
// recorded error; a successful terminal clears it; otherwise the prior value is
// retained. Replay compares against the same resolution because history stores
// the resolved message, not whether the caller supplied it explicitly.
func workflowTerminalMessage(
	exec WorkflowExecution,
	occ WorkflowStepOccurrence,
	in WorkflowStepTransition,
) string {
	switch {
	case in.LastError != "":
		return in.LastError
	case occ.Status == WorkflowStepFailed:
		return occ.LastError
	case in.Terminal == WorkflowExecutionSucceeded:
		return ""
	default:
		return exec.LastError
	}
}

type workflowHistoryFact struct {
	event          WorkflowHistoryEventKind
	stepSequence   int64
	status         string
	message        string
	terminal       string
	terminalReason string
}

// workflowHistoryFactTx reads one history row by its primary key.
func workflowHistoryFactTx(
	ctx context.Context,
	tx *sql.Tx,
	executionID string,
	sequence int64,
) (workflowHistoryFact, bool, error) {
	var (
		fact             workflowHistoryFact
		event            string
		terminal, reason sql.NullString
	)
	err := tx.QueryRowContext(ctx, `
		SELECT event, step_sequence, status, message,
			details->>'terminal', details->>'terminal_reason'
		FROM workflow_history
		WHERE execution_id = $1 AND sequence = $2`,
		executionID, sequence).Scan(
		&event, &fact.stepSequence, &fact.status, &fact.message,
		&terminal, &reason)
	if errors.Is(err, sql.ErrNoRows) {
		return workflowHistoryFact{}, false, nil
	}
	if err != nil {
		return workflowHistoryFact{}, false, fmt.Errorf(
			"read workflow history %s/%d: %w", executionID, sequence, err)
	}
	fact.event = WorkflowHistoryEventKind(event)
	fact.terminal = terminal.String
	fact.terminalReason = reason.String
	return fact, true, nil
}

// workflowTerminalReplayTx proves whether the current occurrence committed the
// caller's terminal decision. The terminal write appends the occurrence
// completion immediately before the execution terminal event through the shared
// history sequence, so the proof is two primary-key lookups at history_seq-1 and
// history_seq. Matching terminal activity and a current occurrence alone prove
// nothing: deadline expiry and fail/succeed step activation terminalize that
// occurrence without a transition.
func workflowTerminalReplayTx(
	ctx context.Context,
	tx *sql.Tx,
	exec WorkflowExecution,
	occ WorkflowStepOccurrence,
	in WorkflowStepTransition,
) (committed bool, matches bool, err error) {
	if exec.HistorySequence < 2 {
		return false, false, nil
	}
	completion, ok, err := workflowHistoryFactTx(
		ctx, tx, exec.ID, exec.HistorySequence-1)
	if err != nil {
		return false, false, err
	}
	if !ok || completion.terminal == "" ||
		completion.stepSequence != occ.Sequence ||
		(completion.event != WorkflowHistoryStepCompleted &&
			completion.event != WorkflowHistoryStepFailed) {
		return false, false, nil
	}
	final, ok, err := workflowHistoryFactTx(ctx, tx, exec.ID, exec.HistorySequence)
	if err != nil {
		return false, false, err
	}
	if !ok {
		return false, false, fmt.Errorf(
			"read workflow terminal transition %s/%d: final event is missing",
			exec.ID, exec.HistorySequence)
	}

	expectedCompletionEvent := WorkflowHistoryStepCompleted
	expectedCompletionStatus := string(WorkflowStepSucceeded)
	if occ.Status == WorkflowStepFailed {
		expectedCompletionEvent = WorkflowHistoryStepFailed
		expectedCompletionStatus = string(WorkflowStepFailed)
	}
	expectedFinalEvent := WorkflowHistoryExecutionSucceeded
	expectedTerminalReason := WorkflowTerminalReasonSucceeded
	switch in.Terminal {
	case WorkflowExecutionFailed:
		expectedFinalEvent = WorkflowHistoryExecutionFailed
		expectedTerminalReason = WorkflowTerminalReasonTaskFailure
	case WorkflowExecutionCancelled:
		expectedFinalEvent = WorkflowHistoryExecutionCancelled
		expectedTerminalReason = WorkflowTerminalReasonCancelled
	}
	expectedMessage := workflowTerminalMessage(exec, occ, in)
	matches = completion.terminal == string(in.Terminal) &&
		completion.event == expectedCompletionEvent &&
		completion.status == expectedCompletionStatus &&
		final.event == expectedFinalEvent &&
		final.stepSequence == occ.Sequence &&
		final.status == string(in.Terminal) &&
		final.terminalReason == string(expectedTerminalReason) &&
		final.message == expectedMessage &&
		exec.LastError == expectedMessage
	return true, matches, nil
}

// TransitionWorkflowStep completes the current step and either enters Next or
// terminalizes the execution. It is atomic: the occurrence completion, next
// occurrence, execution status, and history events commit together. Entering a
// task or switch step surrenders the current claim and arms a new publication
// epoch; a wait parks the execution for its timed wake. A replay of the same
// committed transition returns the current execution; a different decision on
// an already-advanced occurrence is rejected. A nil error means the decision is
// durably committed, whether this call wrote it or read back an identical
// replay; the returned execution is authoritative.
func (st *State) TransitionWorkflowStep(
	ctx context.Context,
	in WorkflowStepTransition,
) (WorkflowExecution, error) {
	if err := validateWorkflowStepTransition(in); err != nil {
		return WorkflowExecution{}, err
	}
	next := strings.TrimSpace(in.Next)
	var result WorkflowExecution
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		exec, err := st.lockWorkflowExecutionTx(ctx, tx, in.Fence.ExecutionID)
		if err != nil {
			return err
		}
		occ, err := st.lockWorkflowStepTx(ctx, tx, exec.ID, in.StepSequence)
		if err != nil {
			return err
		}
		step, ok := workflowDefinitionStep(exec.Definition, occ.Name)
		if !ok {
			return fmt.Errorf("%w: step %q is not declared",
				ErrWorkflowInvalidState, occ.Name)
		}
		if committed, matches := workflowTransitionReplay(
			exec, occ, step, next, in); committed {
			if !matches {
				return ErrWorkflowReplayMismatch
			}
			result = exec
			return nil
		}
		if occ.TransitionTo == "" && next == "" &&
			exec.Activity.terminal() &&
			exec.CurrentStepSequence == occ.Sequence {
			committed, matches, err := workflowTerminalReplayTx(
				ctx, tx, exec, occ, in)
			if err != nil {
				return err
			}
			if committed {
				if !matches {
					return ErrWorkflowReplayMismatch
				}
				result = exec
				return nil
			}
		}
		if err := requireWorkflowFenceToken(exec, in.Fence); err != nil {
			return err
		}
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		if err := st.requireWorkflowActiveTx(ctx, tx, &exec, now); err != nil {
			result = exec
			return err
		}
		if err := requireWorkflowClaim(exec, now); err != nil {
			return err
		}
		if exec.CurrentStepSequence != occ.Sequence {
			return ErrWorkflowStepNotCurrent
		}
		if err := validateWorkflowOccurrenceTransition(step, occ, now); err != nil {
			return err
		}
		failed := occ.Status == WorkflowStepFailed
		completionEvent := WorkflowHistoryStepCompleted
		completionStatus := string(WorkflowStepSucceeded)
		if failed {
			completionEvent = WorkflowHistoryStepFailed
			completionStatus = string(WorkflowStepFailed)
		}

		if err := validateWorkflowDefinitionTransition(
			step, occ, next, in.Terminal, in.SwitchCase, in.SwitchDefault); err != nil {
			return err
		}
		if next != "" {
			nextStep, ok := workflowDefinitionStep(exec.Definition, next)
			if !ok {
				return fmt.Errorf("%w: next step %q is not declared",
					ErrWorkflowInvalidState, next)
			}
			selectedCase := -1
			selectedDefault := false
			if step.Kind == app.WorkflowStepSwitch {
				selectedCase = in.SwitchCase
				selectedDefault = in.SwitchDefault
			}
			if err := appendWorkflowHistoryTx(ctx, tx, &exec, completionEvent,
				occ.Sequence, occ.Name, occ.Kind, 0, completionStatus,
				occ.LastError, workflowHistoryDetails(map[string]any{
					"next":             next,
					"selected_case":    selectedCase,
					"selected_default": selectedDefault,
				}), now); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE workflow_step_occurrences
				SET status = $3, completed_at = $4, updated_at = $4,
					transition_to = $5, selected_case = $6,
					selected_default = $7
				WHERE execution_id = $1 AND sequence = $2`,
				exec.ID, occ.Sequence, completionStatus, now, next,
				selectedCase, selectedDefault); err != nil {
				return fmt.Errorf("transition workflow step %s: %w", exec.ID, err)
			}
			occ.TransitionTo = next
			occ.SelectedBranch = workflowSelectedBranch(occ.Kind, next)
			occ.SelectedCase = selectedCase
			occ.SelectedDefault = selectedDefault
			if !failed {
				exec.LastError = ""
			}
			exec.UpdatedAt = now
			if _, err := st.enterWorkflowStepTx(ctx, tx, &exec, nextStep, now); err != nil {
				result = exec
				return err
			}
			// A claim covers one step boundary. Entering new runnable work
			// surrenders the current claim and arms a fresh publication epoch; the
			// successor is claimed only after that message is published. A wait
			// step already parked the execution and armed its timed wake.
			if nextStep.Kind == app.WorkflowStepTask ||
				nextStep.Kind == app.WorkflowStepSwitch {
				setWorkflowActivity(&exec, WorkflowActivityReady)
				exec.EligibleAt = now
				scheduleWorkflowPublication(&exec)
				exec.Claim.LeaseUntil = time.Time{}
				exec.Claim.Owner = ""
				exec.Claim.Instance = ""
			}
			if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
				return err
			}
			result = exec
			return nil
		}

		if err := appendWorkflowHistoryTx(ctx, tx, &exec, completionEvent,
			occ.Sequence, occ.Name, occ.Kind, 0, completionStatus,
			occ.LastError, workflowHistoryDetails(map[string]any{
				"terminal": string(in.Terminal),
			}), now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_step_occurrences
			SET status = $3, completed_at = $4, updated_at = $4
			WHERE execution_id = $1 AND sequence = $2`,
			exec.ID, occ.Sequence, completionStatus, now); err != nil {
			return fmt.Errorf("transition workflow step %s: %w", exec.ID, err)
		}
		activity := WorkflowActivityFailed
		reason := WorkflowTerminalReasonTaskFailure
		switch in.Terminal {
		case WorkflowExecutionSucceeded:
			activity = WorkflowActivitySucceeded
			reason = WorkflowTerminalReasonSucceeded
		case WorkflowExecutionCancelled:
			activity = WorkflowActivityCancelled
			reason = WorkflowTerminalReasonCancelled
		}
		exec.LastError = workflowTerminalMessage(exec, occ, in)
		setWorkflowTerminal(&exec, activity, reason, now)
		finalEvent := WorkflowHistoryExecutionSucceeded
		switch in.Terminal {
		case WorkflowExecutionFailed:
			finalEvent = WorkflowHistoryExecutionFailed
		case WorkflowExecutionCancelled:
			finalEvent = WorkflowHistoryExecutionCancelled
		}
		if err := appendWorkflowHistoryTx(ctx, tx, &exec, finalEvent,
			occ.Sequence, occ.Name, occ.Kind, 0, string(in.Terminal),
			exec.LastError, workflowHistoryDetails(map[string]any{
				"reason":          exec.LastError,
				"terminal_reason": string(reason),
			}), now); err != nil {
			return err
		}
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result = exec
		return nil
	})
	return result, err
}

// validateWorkflowDefinitionTransition enforces the immutable definition: a
// successful task must take its declared Next, an exhausted task must take its
// Catch when present (otherwise terminate failed), a wait must take its Next,
// and a switch may only choose a declared case/default destination.
func validateWorkflowDefinitionTransition(
	step app.WorkflowStep,
	occ WorkflowStepOccurrence,
	next string,
	terminal WorkflowExecutionStatus,
	switchCase int,
	switchDefault bool,
) error {
	switch step.Kind {
	case app.WorkflowStepTask:
		if occ.Status == WorkflowStepFailed {
			if step.Catch != "" {
				if next != step.Catch || terminal != "" {
					return fmt.Errorf("%w: failed task must take catch %q",
						ErrWorkflowInvalidState, step.Catch)
				}
				return nil
			}
			if next != "" || (terminal != WorkflowExecutionFailed &&
				terminal != WorkflowExecutionCancelled) {
				return fmt.Errorf("%w: failed task without catch must terminate failed",
					ErrWorkflowInvalidState)
			}
			return nil
		}
		if next != step.Next || terminal != "" {
			return fmt.Errorf("%w: successful task must take next %q",
				ErrWorkflowInvalidState, step.Next)
		}
	case app.WorkflowStepWait:
		if next != step.Next || terminal != "" {
			return fmt.Errorf("%w: wait step must take next %q",
				ErrWorkflowInvalidState, step.Next)
		}
	case app.WorkflowStepSwitch:
		if terminal != "" {
			return fmt.Errorf("%w: switch step cannot terminate directly",
				ErrWorkflowInvalidState)
		}
		if switchDefault {
			if next != step.Default {
				return fmt.Errorf("%w: switch default must target %q",
					ErrWorkflowInvalidState, step.Default)
			}
			return nil
		}
		if switchCase >= len(step.Cases) {
			return fmt.Errorf("%w: switch case %d is out of range",
				ErrWorkflowInvalidState, switchCase)
		}
		if next != step.Cases[switchCase].Next {
			return fmt.Errorf("%w: switch case %d targets %q, not %q",
				ErrWorkflowInvalidState, switchCase, step.Cases[switchCase].Next, next)
		}
		return nil
	case app.WorkflowStepSucceed, app.WorkflowStepFail:
		return fmt.Errorf("%w: terminal step %q cannot transition",
			ErrWorkflowInvalidState, step.Name)
	default:
		return fmt.Errorf("%w: unknown step kind %q", ErrWorkflowInvalidState, step.Kind)
	}
	return nil
}

func validateWorkflowOccurrenceTransition(
	step app.WorkflowStep,
	occ WorkflowStepOccurrence,
	now time.Time,
) error {
	switch occ.Status {
	case WorkflowStepEntered:
		switch step.Kind {
		case app.WorkflowStepTask:
			return fmt.Errorf("%w: task step must start a task attempt",
				ErrWorkflowInvalidState)
		case app.WorkflowStepSwitch:
			return nil
		default:
			return fmt.Errorf("%w: step %q is %q", ErrWorkflowInvalidState, step.Name, occ.Status)
		}
	case WorkflowStepRunning:
		return ErrWorkflowAttemptInProgress
	case WorkflowStepRetrying:
		return fmt.Errorf("%w: retrying task step must start its next attempt",
			ErrWorkflowInvalidState)
	case WorkflowStepWaiting:
		if step.Kind != app.WorkflowStepWait {
			return fmt.Errorf("%w: step %q is not a wait step",
				ErrWorkflowInvalidState, step.Name)
		}
		if !occ.WaitUntil.IsZero() && now.Before(occ.WaitUntil) {
			return ErrWorkflowNotDue
		}
		return nil
	case WorkflowStepSucceeded, WorkflowStepFailed:
		return nil
	case WorkflowStepCancelled:
		return ErrWorkflowStepTerminal
	default:
		return fmt.Errorf("%w: step %q is %q", ErrWorkflowInvalidState, step.Name, occ.Status)
	}
}
