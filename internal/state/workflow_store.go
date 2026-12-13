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
)

// workflowExecutionColumns is the complete execution projection. JSONB
// definition/metadata are rendered to text so their decoded Go values keep the
// existing app.Workflow JSON contract; input/payload are TEXT and are scanned
// byte-for-byte. Definition, input, metadata, payload, and created_at are
// immutable after insertion (payload starts as the normalized input; the store
// does not mutate it yet), which is why updateWorkflowExecutionTx does not
// write them.
const workflowExecutionColumns = `id, app_name, workflow_name, definition::text,
	trigger_kind, trigger_identity, trigger_name, input,
	metadata::text, payload, activity, terminal_reason, publication_state,
	publication_generation, publication_token, publication_owner,
	publication_instance, publication_lease_until, published_at, eligible_at,
	deadline, current_step, current_step_kind, current_step_seq,
	step_entry_count, redrive_generation, history_seq, claim_token, claim_owner,
	claim_instance, claim_lease_until, last_error, created_at, updated_at,
	started_at, finished_at`

const workflowExecutionSummaryColumns = `id, app_name, workflow_name,
	trigger_kind, trigger_identity, trigger_name, activity, terminal_reason,
	publication_state, publication_generation, publication_token,
	publication_owner, publication_instance, publication_lease_until, published_at,
	eligible_at, deadline, current_step, current_step_kind, current_step_seq,
	step_entry_count, redrive_generation, history_seq, claim_token, claim_owner,
	claim_instance, claim_lease_until, last_error, created_at, updated_at,
	started_at, finished_at`

// workflowCommittedError asks workflowTx to commit a terminalization that
// happened while rejecting the caller's transition (deadline expiry or history
// exhaustion), then return the wrapped public error.
type workflowCommittedError struct {
	err error
}

func (e *workflowCommittedError) Error() string { return e.err.Error() }
func (e *workflowCommittedError) Unwrap() error { return e.err }

// workflowTx runs one workflow mutation. Unlike rebuildTx it can COMMIT a
// terminalization that accompanies a rejected transition, because the
// terminalization is the durable outcome even though the requested mutation did
// not apply.
func (st *State) workflowTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := st.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("workflow transaction: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := fn(tx); err != nil {
		var committed *workflowCommittedError
		if errors.As(err, &committed) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				// Cancellation rolls the transaction back, so the
				// terminalization did not commit. Report only the context
				// error: the committed outcome never happened, and callers
				// must not treat it as durable.
				return ctxErr
			}
			if commitErr := tx.Commit(); commitErr != nil {
				return errors.Join(committed.err,
					fmt.Errorf("workflow transaction: commit: %w", commitErr))
			}
			return committed.err
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return errors.Join(err, ctxErr)
		}
		return fmt.Errorf("workflow transaction: commit: %w", err)
	}
	return nil
}

// workflowNowTx is the single authoritative instant for one mutation. In
// production it is PostgreSQL clock_timestamp(); tests may install State.nowFn
// to control the same instant deterministically.
func (st *State) workflowNowTx(ctx context.Context, tx *sql.Tx) (time.Time, error) {
	if st.nowFn != nil {
		return st.nowFn().UTC(), nil
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("workflow database clock: %w", err)
	}
	return now.UTC(), nil
}

func validateWorkflowStepSequence(sequence int64) error {
	if sequence <= 0 {
		return fmt.Errorf("workflow transition: step sequence must be positive")
	}
	return nil
}

func validateWorkflowAttemptSequence(sequence int64) error {
	if sequence <= 0 {
		return fmt.Errorf("workflow task attempt: attempt sequence must be positive")
	}
	return nil
}

func validateWorkflowStepTransition(in WorkflowStepTransition) error {
	if err := validateWorkflowFence(in.Fence); err != nil {
		return err
	}
	if err := validateWorkflowStepSequence(in.StepSequence); err != nil {
		return err
	}
	if in.SwitchCase < 0 {
		return fmt.Errorf("workflow step transition: switch case must not be negative")
	}
	hasNext := strings.TrimSpace(in.Next) != ""
	hasTerminal := in.Terminal != ""
	if hasNext == hasTerminal {
		return fmt.Errorf("workflow step transition: exactly one of next or terminal is required")
	}
	if hasTerminal {
		switch in.Terminal {
		case WorkflowExecutionSucceeded, WorkflowExecutionFailed, WorkflowExecutionCancelled:
		default:
			return fmt.Errorf("workflow step transition: invalid terminal status %q", in.Terminal)
		}
	}
	return nil
}

// nullableWorkflowTime renders a zero time as SQL NULL.
func nullableWorkflowTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC()
}

func (st *State) lockWorkflowExecutionTx(
	ctx context.Context, tx *sql.Tx, id string,
) (WorkflowExecution, error) {
	exec, err := scanWorkflowExecution(tx.QueryRowContext(ctx,
		`SELECT `+workflowExecutionColumns+` FROM workflow_executions WHERE id = $1 FOR UPDATE`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return WorkflowExecution{}, ErrWorkflowNotFound
	}
	if err != nil {
		return WorkflowExecution{}, fmt.Errorf("lock workflow execution %s: %w", id, err)
	}
	return exec, nil
}

func (st *State) lockWorkflowFenceTx(ctx context.Context, tx *sql.Tx, fence WorkflowFence) (WorkflowExecution, error) {
	if err := validateWorkflowFence(fence); err != nil {
		return WorkflowExecution{}, err
	}
	exec, err := st.lockWorkflowExecutionTx(ctx, tx, fence.ExecutionID)
	if err != nil {
		return WorkflowExecution{}, err
	}
	if exec.Claim.Token != fence.ClaimToken {
		return WorkflowExecution{}, ErrWorkflowFence
	}
	return exec, nil
}

func requireWorkflowRunning(exec WorkflowExecution) error {
	switch exec.Activity {
	case WorkflowActivityRunning:
		return nil
	case WorkflowActivitySucceeded, WorkflowActivityFailed,
		WorkflowActivityCancelled, WorkflowActivityTimedOut:
		return ErrWorkflowTerminal
	default:
		return ErrWorkflowNotRunning
	}
}

// requireWorkflowFenceToken checks only the fencing token. Replay readbacks use
// it to identify the authority that committed the original write without
// requiring that authority to still hold a live lease.
func requireWorkflowFenceToken(exec WorkflowExecution, fence WorkflowFence) error {
	if exec.Claim.Token != fence.ClaimToken {
		return ErrWorkflowFence
	}
	return nil
}

// requireWorkflowClaim authorizes a claim-bound mutation. The caller has
// already locked the execution row and must pass the database clock read after
// that lock. An expired lease is never revived, even if no reclaimer has won
// yet; renewal, attempt start/settlement, transition, and release all share this
// check.
func requireWorkflowClaim(exec WorkflowExecution, now time.Time) error {
	if err := requireWorkflowRunning(exec); err != nil {
		return err
	}
	if exec.Claim.Token <= 0 || exec.Claim.LeaseUntil.IsZero() ||
		!now.Before(exec.Claim.LeaseUntil) {
		return &WorkflowClaimExpiredError{
			ExecutionID: exec.ID,
			ClaimToken:  exec.Claim.Token,
			LeaseUntil:  exec.Claim.LeaseUntil,
			Now:         now,
		}
	}
	return nil
}

// requireWorkflowActiveTx rejects a terminal execution and enforces the
// absolute deadline. A transition that arrives after the deadline terminalizes
// the execution as failed and commits that terminal state even though the
// requested transition returns ErrWorkflowDeadline.
func (st *State) requireWorkflowActiveTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	now time.Time,
) error {
	if exec.Activity.terminal() {
		return ErrWorkflowTerminal
	}
	if now.Before(exec.Deadline) {
		return nil
	}
	if err := st.expireWorkflowExecutionDeadlineTx(ctx, tx, exec, now); err != nil {
		return err
	}
	return &workflowCommittedError{err: ErrWorkflowDeadline}
}

// requireWorkflowStepEntryTx enforces the independent 10k logical step-entry
// limit. History events and task attempts do not consume it. Exceeding it
// terminalizes the execution as failed; ordinary history is still allowed.
func (st *State) requireWorkflowStepEntryTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	now time.Time,
) error {
	if exec.StepEntryCount < MaxWorkflowStepEntries {
		return nil
	}
	if err := st.failWorkflowStepLimitTx(ctx, tx, exec, now); err != nil {
		return err
	}
	return &workflowCommittedError{err: ErrWorkflowStepLimit}
}

func (st *State) failWorkflowStepLimitTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	now time.Time,
) error {
	now = now.UTC()
	exec.LastError = ErrWorkflowStepLimit.Error()
	setWorkflowTerminal(exec, WorkflowActivityFailed,
		WorkflowTerminalReasonStepEntryLimit, now)
	if err := appendWorkflowHistoryTx(ctx, tx, exec,
		WorkflowHistoryExecutionFailed, exec.CurrentStepSequence, exec.CurrentStep,
		exec.CurrentStepKind, 0, string(WorkflowExecutionFailed),
		exec.LastError, workflowHistoryDetails(map[string]any{
			"reason":           ErrWorkflowStepLimit.Error(),
			"terminal_reason":  string(WorkflowTerminalReasonStepEntryLimit),
			"step_entry_count": exec.StepEntryCount,
		}), now); err != nil {
		return err
	}
	return updateWorkflowExecutionTx(ctx, tx, *exec)
}

func appendWorkflowHistoryTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	event WorkflowHistoryEventKind,
	stepSequence int64,
	stepName string,
	stepKind app.WorkflowStepKind,
	attempt int,
	status string,
	message string,
	details json.RawMessage,
	now time.Time,
) error {
	exec.HistorySequence++
	if len(details) == 0 {
		details = json.RawMessage(`{}`)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO workflow_history
			(execution_id, sequence, event, step_sequence, step_name, step_kind,
			 attempt, status, message, details, occurred_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, $11)`,
		exec.ID, exec.HistorySequence, string(event), stepSequence, stepName,
		string(stepKind), attempt, status, message, string(details), now.UTC()); err != nil {
		return fmt.Errorf("append workflow history %s %s: %w", exec.ID, event, err)
	}
	return nil
}

func workflowHistoryDetails(values map[string]any) json.RawMessage {
	if len(values) == 0 {
		return json.RawMessage(`{}`)
	}
	encoded, err := json.Marshal(values)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return encoded
}

func setWorkflowActivity(exec *WorkflowExecution, activity WorkflowExecutionActivity) {
	exec.Activity = activity
	exec.Status = activity.publicStatus()
}

// scheduleWorkflowPublication arms a new readiness epoch. It clears the prior
// publisher lease but retains PublishedAt as the last confirmed publication
// time. A delivery from an older epoch carries a lower generation and cannot
// claim or confirm this work.
func scheduleWorkflowPublication(exec *WorkflowExecution) {
	exec.Publication.Generation++
	exec.Publication.State = WorkflowPublicationPending
	exec.Publication.LeaseUntil = time.Time{}
	exec.Publication.Owner = ""
	exec.Publication.Instance = ""
}

// setWorkflowTerminal records a terminal activity and its structured reason in
// one place, advances the fencing token, and clears the claim. Callers set
// LastError separately because it carries human detail.
func setWorkflowTerminal(
	exec *WorkflowExecution,
	activity WorkflowExecutionActivity,
	reason WorkflowTerminalReason,
	now time.Time,
) {
	setWorkflowActivity(exec, activity)
	exec.TerminalReason = reason
	exec.FinishedAt = now.UTC()
	exec.UpdatedAt = now.UTC()
	exec.Claim.Token++
	exec.Claim.LeaseUntil = time.Time{}
	exec.Claim.Owner = ""
	exec.Claim.Instance = ""
}

func updateWorkflowExecutionTx(ctx context.Context, tx *sql.Tx, exec WorkflowExecution) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE workflow_executions SET
			activity = $2,
			terminal_reason = $3,
			publication_state = $4,
			publication_generation = $5,
			publication_token = $6,
			publication_owner = $7,
			publication_instance = $8,
			publication_lease_until = $9,
			published_at = $10,
			eligible_at = $11,
			deadline = $12,
			current_step = $13,
			current_step_kind = $14,
			current_step_seq = $15,
			step_entry_count = $16,
			redrive_generation = $17,
			history_seq = $18,
			claim_token = $19,
			claim_owner = $20,
			claim_instance = $21,
			claim_lease_until = $22,
			last_error = $23,
			updated_at = $24,
			started_at = $25,
			finished_at = $26
		WHERE id = $1`,
		exec.ID,
		string(exec.Activity),
		string(exec.TerminalReason),
		string(exec.Publication.State),
		exec.Publication.Generation,
		exec.Publication.Token,
		exec.Publication.Owner,
		exec.Publication.Instance,
		nullableWorkflowTime(exec.Publication.LeaseUntil),
		nullableWorkflowTime(exec.Publication.PublishedAt),
		exec.EligibleAt.UTC(),
		exec.Deadline.UTC(),
		exec.CurrentStep,
		string(exec.CurrentStepKind),
		exec.CurrentStepSequence,
		exec.StepEntryCount,
		exec.RedriveGeneration,
		exec.HistorySequence,
		exec.Claim.Token,
		exec.Claim.Owner,
		exec.Claim.Instance,
		nullableWorkflowTime(exec.Claim.LeaseUntil),
		exec.LastError,
		exec.UpdatedAt.UTC(),
		nullableWorkflowTime(exec.StartedAt),
		nullableWorkflowTime(exec.FinishedAt),
	)
	if err != nil {
		return fmt.Errorf("update workflow execution %s: %w", exec.ID, err)
	}
	return nil
}

// expireWorkflowExecutionDeadlineTx records the durable deadline outcome. It
// marks any in-flight attempt abandoned (its outcome is unknown), fails the
// current step occurrence, and appends a timed-out history event. The execution
// deadline is definitive for the run: unlike lease recovery, it terminalizes the
// execution and therefore does not consult the task retry budget.
func (st *State) expireWorkflowExecutionDeadlineTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	now time.Time,
) error {
	now = now.UTC()
	message := ErrWorkflowDeadline.Error()
	if exec.CurrentStepSequence > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_task_attempts
			SET status = 'abandoned', finished_at = $3,
				error = CASE WHEN error = '' THEN $4 ELSE error END,
				metadata = metadata || '{"outcome":"abandoned"}'::jsonb
			WHERE execution_id = $1 AND step_sequence = $2 AND status = 'running'`,
			exec.ID, exec.CurrentStepSequence, now, message); err != nil {
			return fmt.Errorf("expire workflow attempt %s: %w", exec.ID, err)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE workflow_step_occurrences
			SET status = 'failed', updated_at = $3,
				completed_at = COALESCE(completed_at, $3), last_error = $4
			WHERE execution_id = $1 AND sequence = $2
			  AND status NOT IN ('succeeded','failed','cancelled')`,
			exec.ID, exec.CurrentStepSequence, now, message); err != nil {
			return fmt.Errorf("expire workflow step %s: %w", exec.ID, err)
		}
	}
	exec.LastError = message
	setWorkflowTerminal(exec, WorkflowActivityTimedOut,
		WorkflowTerminalReasonDeadline, now)
	if err := appendWorkflowHistoryTx(ctx, tx, exec, WorkflowHistoryExecutionTimedOut,
		exec.CurrentStepSequence, exec.CurrentStep, exec.CurrentStepKind, 0,
		string(WorkflowExecutionTimedOut), message, workflowHistoryDetails(map[string]any{
			"deadline":        exec.Deadline.UTC().Format(time.RFC3339Nano),
			"terminal_reason": string(WorkflowTerminalReasonDeadline),
		}), now); err != nil {
		return err
	}
	return updateWorkflowExecutionTx(ctx, tx, *exec)
}

// CreateWorkflowExecution durably records one trigger at status pending. The
// (app, trigger kind, trigger identity) tuple is unique: a duplicate returns the
// existing row with inserted=false and writes no history. Call
// MarkWorkflowExecutionReady to make the execution claimable.
func (st *State) CreateWorkflowExecution(
	ctx context.Context,
	in WorkflowExecutionCreate,
) (WorkflowExecution, bool, error) {
	if in.Definition.Timeout <= 0 {
		in.Definition.Timeout = app.DefaultWorkflowTimeout
	}
	if in.Definition.Timeout > app.MaxWorkflowTimeout {
		in.Definition.Timeout = app.MaxWorkflowTimeout
	}
	definition, input, metadata, err := validateWorkflowCreate(in)
	if err != nil {
		return WorkflowExecution{}, false, err
	}
	id, err := newWorkflowExecutionID()
	if err != nil {
		return WorkflowExecution{}, false, err
	}

	var (
		result   WorkflowExecution
		inserted bool
	)
	err = st.workflowTx(ctx, func(tx *sql.Tx) error {
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		deadline := now.Add(in.Definition.Timeout)
		exec := WorkflowExecution{
			ID:          id,
			App:         strings.TrimSpace(in.App),
			Workflow:    strings.TrimSpace(in.Workflow),
			Definition:  in.Definition,
			Trigger:     in.Trigger,
			Input:       input,
			Metadata:    json.RawMessage(metadata),
			Payload:     input,
			Status:      WorkflowActivityPending.publicStatus(),
			Activity:    WorkflowActivityPending,
			Publication: WorkflowPublication{State: WorkflowPublicationUnpublished},
			EligibleAt:  now,
			Deadline:    deadline,
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO workflow_executions
				(id, app_name, workflow_name, definition,
				 trigger_kind, trigger_identity, trigger_name, input, metadata,
				 payload, activity, terminal_reason, publication_state,
				 publication_generation, publication_token, publication_owner,
				 publication_instance, publication_lease_until, published_at,
				 eligible_at, deadline, current_step, current_step_kind,
				 current_step_seq, step_entry_count, redrive_generation,
				 history_seq, claim_token, claim_owner, claim_instance,
				 claim_lease_until, last_error, created_at, updated_at,
				 started_at, finished_at)
			VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9::jsonb,
				$10, 'pending', '', 'unpublished', 0, 0, '', '', NULL,
				NULL, $11, $12, '', '', 0, 0, 0, 0, 0, '', '', NULL, '', $11,
				$11, NULL, NULL)
			ON CONFLICT (app_name, trigger_kind, trigger_identity) DO NOTHING`,
			exec.ID, exec.App, exec.Workflow, definition,
			string(exec.Trigger.Kind), exec.Trigger.Identity, exec.Trigger.Name,
			input, metadata, input, now, deadline)
		if err != nil {
			return fmt.Errorf("create workflow execution %s: %w", exec.ID, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("create workflow execution %s: rows affected: %w", exec.ID, err)
		}
		if n == 0 {
			existing, err := scanWorkflowExecution(tx.QueryRowContext(ctx,
				`SELECT `+workflowExecutionColumns+`
				 FROM workflow_executions
				 WHERE app_name = $1 AND trigger_kind = $2
				   AND trigger_identity = $3`,
				exec.App, string(exec.Trigger.Kind), exec.Trigger.Identity))
			if err != nil {
				return fmt.Errorf("read existing workflow execution: %w", err)
			}
			result, inserted = existing, false
			return nil
		}
		if err := appendWorkflowHistoryTx(ctx, tx, &exec,
			WorkflowHistoryExecutionCreated, 0, "", "", 0, string(exec.Status),
			exec.Trigger.Identity, workflowHistoryDetails(map[string]any{
				"trigger_kind": string(exec.Trigger.Kind),
				"deadline":     exec.Deadline.UTC().Format(time.RFC3339Nano),
			}), now); err != nil {
			return err
		}
		start, ok := workflowDefinitionStep(exec.Definition, exec.Definition.Start)
		if !ok {
			return fmt.Errorf("%w: start step %q is not declared",
				ErrWorkflowInvalidState, exec.Definition.Start)
		}
		if _, err := st.insertWorkflowStepOccurrenceTx(ctx, tx, &exec, start, now); err != nil {
			return err
		}
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result, inserted = exec, true
		return nil
	})
	if err != nil {
		return WorkflowExecution{}, false, err
	}
	return result, inserted, nil
}

// MarkWorkflowExecutionReady promotes a pending execution to ready. It is
// idempotent for an already-ready row and rejects terminal or active rows.
func (st *State) MarkWorkflowExecutionReady(
	ctx context.Context,
	id string,
) (WorkflowExecution, error) {
	if strings.TrimSpace(id) == "" {
		return WorkflowExecution{}, fmt.Errorf("mark workflow execution ready: id is required")
	}
	var result WorkflowExecution
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		exec, err := st.lockWorkflowExecutionTx(ctx, tx, id)
		if err != nil {
			return err
		}
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		switch exec.Activity {
		case WorkflowActivityReady:
			result = exec
			return nil
		case WorkflowActivityPending:
		case WorkflowActivitySucceeded, WorkflowActivityFailed,
			WorkflowActivityCancelled, WorkflowActivityTimedOut:
			return ErrWorkflowTerminal
		default:
			return fmt.Errorf("%w: cannot mark %q ready", ErrWorkflowInvalidState, exec.Activity)
		}
		if !now.Before(exec.Deadline) {
			if err := st.expireWorkflowExecutionDeadlineTx(ctx, tx, &exec, now); err != nil {
				return err
			}
			result = exec
			return &workflowCommittedError{err: ErrWorkflowDeadline}
		}
		if err := appendWorkflowHistoryTx(ctx, tx, &exec,
			WorkflowHistoryExecutionReady, 0, "", "", 0,
			string(WorkflowExecutionRunning), "", workflowHistoryDetails(map[string]any{
				"eligible_at": exec.EligibleAt.UTC().Format(time.RFC3339Nano),
			}), now); err != nil {
			return err
		}
		setWorkflowActivity(&exec, WorkflowActivityReady)
		scheduleWorkflowPublication(&exec)
		exec.UpdatedAt = now
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result = exec
		return nil
	})
	return result, err
}

// ClaimWorkflowExecutions leases up to Limit due executions. A running
// execution whose lease expired is reclaimable; its in-flight task attempt is
// abandoned and its step occurrence is returned to retrying so the new claimant
// can start a fresh physical attempt. Each claim advances the fencing token.
// A positive PublicationGeneration fences the claim to that readiness epoch, so
// a stale delivery cannot claim a later retry or successor step.
func (st *State) ClaimWorkflowExecutions(
	ctx context.Context,
	req WorkflowClaimRequest,
) ([]WorkflowExecution, error) {
	if err := validateClaimRequest(req); err != nil {
		return nil, err
	}
	limit := req.Limit
	if limit > MaxWorkflowListLimit {
		limit = MaxWorkflowListLimit
	}
	var out []WorkflowExecution
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		leaseUntil := now.Add(WorkflowClaimLease)
		query := `
			SELECT id FROM workflow_executions
			WHERE activity IN ('ready','waiting','retrying','running')
			  AND publication_state = 'published'
			  AND publication_generation = $3
			  AND eligible_at <= $1
			  AND deadline > $1
			  AND (claim_lease_until IS NULL OR claim_lease_until <= $1)
			ORDER BY eligible_at, id
			LIMIT $2
			FOR UPDATE SKIP LOCKED`
		rows, err := tx.QueryContext(ctx, query, now, limit,
			req.PublicationGeneration)
		if err != nil {
			return fmt.Errorf("claim workflow executions: select: %w", err)
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return fmt.Errorf("claim workflow executions: scan: %w", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("claim workflow executions: rows: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("claim workflow executions: close: %w", err)
		}

		out = make([]WorkflowExecution, 0, len(ids))
		for _, id := range ids {
			exec, err := st.lockWorkflowExecutionTx(ctx, tx, id)
			if err != nil {
				return err
			}
			if _, err := st.recoverWorkflowClaimTx(ctx, tx, &exec, now); err != nil {
				return err
			}
			setWorkflowActivity(&exec, WorkflowActivityRunning)
			exec.Claim.Token++
			exec.Claim.Owner = req.Owner
			exec.Claim.Instance = req.Instance
			exec.Claim.LeaseUntil = leaseUntil
			exec.UpdatedAt = now
			if exec.StartedAt.IsZero() {
				exec.StartedAt = now
			}
			if err := appendWorkflowHistoryTx(ctx, tx, &exec,
				WorkflowHistoryExecutionClaimed, exec.CurrentStepSequence,
				exec.CurrentStep, exec.CurrentStepKind, 0,
				string(WorkflowExecutionRunning), "", workflowHistoryDetails(map[string]any{
					"owner":       req.Owner,
					"instance":    req.Instance,
					"lease_until": leaseUntil.UTC().Format(time.RFC3339Nano),
				}), now); err != nil {
				return err
			}
			if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
				return err
			}
			out = append(out, exec)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ClaimWorkflowPublications leases work that still needs a broker wake-up
// message. It covers initial readiness, a released claim, wait expiry, and a
// scheduled retry, and is independent of task claim/activity authority. A
// waiting/retrying row is published only once it is eligible, so the message
// wakes a claimant at the right instant.
func (st *State) ClaimWorkflowPublications(
	ctx context.Context,
	req WorkflowPublicationRequest,
) ([]WorkflowPublicationClaim, error) {
	if strings.TrimSpace(req.Owner) == "" || strings.TrimSpace(req.Instance) == "" {
		return nil, fmt.Errorf("claim workflow publications: owner and instance are required")
	}
	if req.Limit <= 0 {
		return nil, fmt.Errorf("claim workflow publications: limit must be positive")
	}
	limit := req.Limit
	if limit > MaxWorkflowListLimit {
		limit = MaxWorkflowListLimit
	}
	var out []WorkflowPublicationClaim
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		leaseUntil := now.Add(WorkflowPublicationLease)
		rows, err := tx.QueryContext(ctx, `
			SELECT id FROM workflow_executions
			WHERE activity IN ('ready','waiting','retrying')
			  AND publication_state IN ('pending','publishing')
			  AND (publication_lease_until IS NULL OR publication_lease_until <= $1)
			  AND eligible_at <= $1
			  AND deadline > $1
			ORDER BY eligible_at, id
			LIMIT $2
			FOR UPDATE SKIP LOCKED`, now, limit)
		if err != nil {
			return fmt.Errorf("claim workflow publications: select: %w", err)
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return fmt.Errorf("claim workflow publications: scan: %w", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("claim workflow publications: rows: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("claim workflow publications: close: %w", err)
		}
		out = make([]WorkflowPublicationClaim, 0, len(ids))
		for _, id := range ids {
			exec, err := st.lockWorkflowExecutionTx(ctx, tx, id)
			if err != nil {
				return err
			}
			exec.Publication.Token++
			exec.Publication.State = WorkflowPublicationPublishing
			exec.Publication.Owner = req.Owner
			exec.Publication.Instance = req.Instance
			exec.Publication.LeaseUntil = leaseUntil
			exec.UpdatedAt = now
			if err := appendWorkflowHistoryTx(ctx, tx, &exec,
				WorkflowHistoryPublicationClaimed, exec.CurrentStepSequence,
				exec.CurrentStep, exec.CurrentStepKind, 0,
				string(WorkflowPublicationPublishing), "",
				workflowHistoryDetails(map[string]any{
					"generation":  exec.Publication.Generation,
					"owner":       req.Owner,
					"instance":    req.Instance,
					"lease_until": leaseUntil.UTC().Format(time.RFC3339Nano),
				}), now); err != nil {
				return err
			}
			if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
				return err
			}
			out = append(out, WorkflowPublicationClaim{
				ExecutionID: exec.ID,
				Generation:  exec.Publication.Generation,
				Token:       exec.Publication.Token,
				Owner:       req.Owner,
				Instance:    req.Instance,
				LeaseUntil:  leaseUntil,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// RecordWorkflowPublication records a fenced publication outcome. Confirmed
// publication is terminal for publication; retry returns the row to pending. A
// repeat confirmation with the same token returns the committed row as a
// readback. A fresh outcome requires the publishing state and a live lease at
// the database clock after the row lock.
func (st *State) RecordWorkflowPublication(
	ctx context.Context,
	claim WorkflowPublicationClaim,
	outcome WorkflowPublicationOutcome,
) (WorkflowExecution, error) {
	if outcome != WorkflowPublicationConfirmed && outcome != WorkflowPublicationRetry {
		return WorkflowExecution{}, fmt.Errorf(
			"record workflow publication: invalid outcome %q", outcome)
	}
	if strings.TrimSpace(claim.ExecutionID) == "" ||
		claim.Generation <= 0 || claim.Token <= 0 {
		return WorkflowExecution{}, fmt.Errorf(
			"record workflow publication: execution, generation, and token are required")
	}
	var result WorkflowExecution
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		exec, err := st.lockWorkflowExecutionTx(ctx, tx, claim.ExecutionID)
		if err != nil {
			return err
		}
		if exec.Publication.Generation != claim.Generation ||
			exec.Publication.Token != claim.Token {
			return ErrWorkflowFence
		}
		if outcome == WorkflowPublicationConfirmed &&
			exec.Publication.State == WorkflowPublicationPublished {
			result = exec
			return nil
		}
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		if exec.Publication.State != WorkflowPublicationPublishing {
			return ErrWorkflowFence
		}
		if exec.Publication.LeaseUntil.IsZero() ||
			!now.Before(exec.Publication.LeaseUntil) {
			return &WorkflowClaimExpiredError{
				ExecutionID: exec.ID,
				ClaimToken:  claim.Token,
				LeaseUntil:  exec.Publication.LeaseUntil,
				Now:         now,
			}
		}
		exec.UpdatedAt = now
		switch outcome {
		case WorkflowPublicationConfirmed:
			exec.Publication.State = WorkflowPublicationPublished
			exec.Publication.PublishedAt = now
			exec.Publication.LeaseUntil = time.Time{}
			exec.Publication.Owner = ""
			exec.Publication.Instance = ""
			if err := appendWorkflowHistoryTx(ctx, tx, &exec,
				WorkflowHistoryExecutionPublished, exec.CurrentStepSequence,
				exec.CurrentStep, exec.CurrentStepKind, 0,
				string(WorkflowExecutionRunning), "",
				workflowHistoryDetails(map[string]any{
					"published_at": now.UTC().Format(time.RFC3339Nano),
				}), now); err != nil {
				return err
			}
		case WorkflowPublicationRetry:
			exec.Publication.State = WorkflowPublicationPending
			exec.Publication.LeaseUntil = time.Time{}
			exec.Publication.Owner = ""
			exec.Publication.Instance = ""
			if err := appendWorkflowHistoryTx(ctx, tx, &exec,
				WorkflowHistoryPublicationRetry, exec.CurrentStepSequence,
				exec.CurrentStep, exec.CurrentStepKind, 0,
				string(WorkflowExecutionRunning), "",
				workflowHistoryDetails(map[string]any{
					"retry_at": now.UTC().Format(time.RFC3339Nano),
				}), now); err != nil {
				return err
			}
		}
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result = exec
		return nil
	})
	return result, err
}

// recoverWorkflowClaimTx repairs an in-flight attempt left by an expired lease.
// The physical attempt is marked abandoned because its outcome is unknown; it is
// not a definitive handler failure, so it consumes no retry budget and cannot
// take the task's catch transition. The step occurrence returns to retrying at
// the recovery instant, letting the new claimant start another physical attempt
// at the same logical position. The execution deadline remains the only bound on
// repeated infrastructure recovery. The execution row is updated by the caller
// to the new claim.
func (st *State) recoverWorkflowClaimTx(
	ctx context.Context,
	tx *sql.Tx,
	exec *WorkflowExecution,
	now time.Time,
) (bool, error) {
	if exec.CurrentStepSequence == 0 ||
		exec.CurrentStepKind != app.WorkflowStepTask {
		return false, nil
	}
	message := "workflow claim lease expired before the task attempt completed; the attempt was abandoned and its outcome is unknown"
	var (
		attemptSequence int64
		attempt         int
	)
	err := tx.QueryRowContext(ctx, `
		UPDATE workflow_task_attempts
		SET status = 'abandoned', finished_at = $3,
			error = CASE WHEN error = '' THEN $4 ELSE error END,
			metadata = metadata || '{"outcome":"abandoned"}'::jsonb
		WHERE execution_id = $1 AND step_sequence = $2 AND status = 'running'
		  AND retry_cycle = $5
		  AND sequence = (
			SELECT MAX(sequence) FROM workflow_task_attempts
			WHERE execution_id = $1 AND step_sequence = $2 AND status = 'running'
			  AND retry_cycle = $5)
		RETURNING sequence, attempt`,
		exec.ID, exec.CurrentStepSequence, now, message,
		exec.RedriveGeneration).Scan(&attemptSequence, &attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("recover workflow claim %s: attempt: %w", exec.ID, err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE workflow_step_occurrences
		SET status = 'retrying', next_attempt_at = $3, updated_at = $3,
			completed_at = NULL, last_error = $4
		WHERE execution_id = $1 AND sequence = $2
		  AND status NOT IN ('succeeded','failed','cancelled')`,
		exec.ID, exec.CurrentStepSequence, now, message); err != nil {
		return false, fmt.Errorf("recover workflow claim %s: step: %w", exec.ID, err)
	}
	exec.LastError = message
	if err := appendWorkflowHistoryTx(ctx, tx, exec,
		WorkflowHistoryClaimRecovered, exec.CurrentStepSequence, exec.CurrentStep,
		exec.CurrentStepKind, attempt, string(WorkflowStepRetrying), message,
		workflowHistoryDetails(map[string]any{
			"reason":           message,
			"attempt":          attempt,
			"attempt_sequence": attemptSequence,
			"retry_cycle":      exec.RedriveGeneration,
			"attempt_status":   string(WorkflowTaskAttemptAbandoned),
		}), now); err != nil {
		return false, err
	}
	return true, nil
}

// RenewWorkflowClaim extends the lease of a current running claim.
func (st *State) RenewWorkflowClaim(
	ctx context.Context,
	fence WorkflowFence,
) (WorkflowExecution, error) {
	if err := validateWorkflowFence(fence); err != nil {
		return WorkflowExecution{}, err
	}
	var result WorkflowExecution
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
		exec.Claim.LeaseUntil = now.Add(WorkflowClaimLease)
		exec.UpdatedAt = now
		if err := updateWorkflowExecutionTx(ctx, tx, exec); err != nil {
			return err
		}
		result = exec
		return nil
	})
	return result, err
}

// ReleaseWorkflowClaim returns a running execution to ready without ending its
// workflow. The next claim advances the fencing token, so a stale claimant
// cannot continue after a new claim.
func (st *State) ReleaseWorkflowClaim(
	ctx context.Context,
	fence WorkflowFence,
) (WorkflowExecution, error) {
	if err := validateWorkflowFence(fence); err != nil {
		return WorkflowExecution{}, err
	}
	var result WorkflowExecution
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
		setWorkflowActivity(&exec, WorkflowActivityReady)
		exec.EligibleAt = now
		scheduleWorkflowPublication(&exec)
		exec.Claim.LeaseUntil = time.Time{}
		exec.Claim.Owner = ""
		exec.Claim.Instance = ""
		exec.UpdatedAt = now
		if err := appendWorkflowHistoryTx(ctx, tx, &exec,
			WorkflowHistoryExecutionReleased, exec.CurrentStepSequence,
			exec.CurrentStep, exec.CurrentStepKind, 0,
			string(WorkflowExecutionRunning), "", nil, now); err != nil {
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

// ExpireWorkflowDeadlines terminalizes up to limit non-terminal executions whose
// deadline has passed and returns how many were failed.
func (st *State) ExpireWorkflowDeadlines(
	ctx context.Context,
	limit int,
) (int, error) {
	if limit <= 0 {
		return 0, fmt.Errorf("expire workflow deadlines: limit must be positive")
	}
	expired := 0
	err := st.workflowTx(ctx, func(tx *sql.Tx) error {
		now, err := st.workflowNowTx(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `
			SELECT id FROM workflow_executions
			WHERE activity IN ('pending','ready','running','waiting','retrying')
			  AND deadline <= $1
			ORDER BY deadline, id
			LIMIT $2
			FOR UPDATE SKIP LOCKED`, now, limit)
		if err != nil {
			return fmt.Errorf("expire workflow deadlines: select: %w", err)
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return fmt.Errorf("expire workflow deadlines: scan: %w", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("expire workflow deadlines: rows: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("expire workflow deadlines: close: %w", err)
		}
		for _, id := range ids {
			exec, err := st.lockWorkflowExecutionTx(ctx, tx, id)
			if err != nil {
				return err
			}
			if exec.Activity.terminal() {
				continue
			}
			if err := st.expireWorkflowExecutionDeadlineTx(ctx, tx, &exec, now); err != nil {
				return err
			}
			expired++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return expired, nil
}

// PruneWorkflowExecutions deletes at most limit terminal executions finished at
// or before cutoff. Child step, attempt, and history rows cascade.
func (st *State) PruneWorkflowExecutions(
	ctx context.Context,
	cutoff time.Time,
	limit int,
) (int, error) {
	if cutoff.IsZero() {
		return 0, fmt.Errorf("prune workflow executions: cutoff is required")
	}
	if limit <= 0 {
		return 0, fmt.Errorf("prune workflow executions: limit must be positive")
	}
	res, err := st.db.ExecContext(ctx, `
		DELETE FROM workflow_executions
		WHERE id IN (
			SELECT id FROM workflow_executions
			WHERE activity IN ('succeeded','failed','cancelled','timed_out')
			  AND finished_at IS NOT NULL
			  AND finished_at <= $1
			ORDER BY finished_at, id
			LIMIT $2
		)`, cutoff.UTC(), limit)
	if err != nil {
		return 0, fmt.Errorf("prune workflow executions: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("prune workflow executions: rows affected: %w", err)
	}
	return int(n), nil
}
