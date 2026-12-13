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

// Workflow execution reads and row scans: operator inspection pages, due-work
// discovery, child-row listings, and the shared scan helpers. Mutations live in
// workflow_store.go and workflow_store_transition.go.

// GetWorkflowExecution returns one complete execution. ok=false means no row.
func (st *State) GetWorkflowExecution(ctx context.Context, id string) (WorkflowExecution, bool, error) {
	if strings.TrimSpace(id) == "" {
		return WorkflowExecution{}, false, fmt.Errorf("get workflow execution: id is required")
	}
	exec, err := scanWorkflowExecution(st.db.QueryRowContext(ctx,
		`SELECT `+workflowExecutionColumns+` FROM workflow_executions WHERE id = $1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return WorkflowExecution{}, false, nil
	}
	if err != nil {
		return WorkflowExecution{}, false, fmt.Errorf("get workflow execution %s: %w", id, err)
	}
	return exec, true, nil
}

// ListWorkflowExecutions returns a stable (created_at, id)-ordered page.
func (st *State) ListWorkflowExecutions(
	ctx context.Context,
	filter WorkflowExecutionFilter,
) ([]WorkflowExecutionSummary, error) {
	limit := workflowListLimit(filter.Limit)
	where := []string{"1 = 1"}
	args := make([]any, 0, 4)
	if filter.App != "" {
		args = append(args, filter.App)
		where = append(where, fmt.Sprintf("app_name = $%d", len(args)))
	}
	if filter.Workflow != "" {
		args = append(args, filter.Workflow)
		where = append(where, fmt.Sprintf("workflow_name = $%d", len(args)))
	}
	if len(filter.Statuses) > 0 {
		activities := make([]string, 0, len(filter.Statuses))
		for _, status := range filter.Statuses {
			if !status.valid() {
				return nil, fmt.Errorf("list workflow executions: invalid status %q", status)
			}
			switch status {
			case WorkflowExecutionRunning:
				activities = append(activities,
					string(WorkflowActivityPending), string(WorkflowActivityReady),
					string(WorkflowActivityRunning), string(WorkflowActivityRetrying))
			case WorkflowExecutionWaiting:
				activities = append(activities, string(WorkflowActivityWaiting))
			case WorkflowExecutionSucceeded:
				activities = append(activities, string(WorkflowActivitySucceeded))
			case WorkflowExecutionFailed:
				activities = append(activities, string(WorkflowActivityFailed))
			case WorkflowExecutionTimedOut:
				activities = append(activities, string(WorkflowActivityTimedOut))
			case WorkflowExecutionCancelled:
				activities = append(activities, string(WorkflowActivityCancelled))
			}
		}
		placeholders := make([]string, 0, len(activities))
		for _, activity := range activities {
			args = append(args, activity)
			placeholders = append(placeholders, fmt.Sprintf("$%d", len(args)))
		}
		where = append(where, "activity IN ("+strings.Join(placeholders, ", ")+")")
	}
	if !filter.AfterCreatedAt.IsZero() || filter.AfterID != "" {
		if filter.AfterCreatedAt.IsZero() || filter.AfterID == "" {
			return nil, fmt.Errorf(
				"list workflow executions: cursor requires both after_created_at and after_id")
		}
		args = append(args, filter.AfterCreatedAt.UTC(), filter.AfterID)
		where = append(where, fmt.Sprintf(
			"(created_at, id) > ($%d, $%d)", len(args)-1, len(args)))
	}
	args = append(args, limit)
	query := `SELECT ` + workflowExecutionSummaryColumns +
		` FROM workflow_executions WHERE ` + strings.Join(where, " AND ") +
		fmt.Sprintf(` ORDER BY created_at, id LIMIT $%d`, len(args))

	rows, err := st.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflow executions: %w", err)
	}
	defer rows.Close()

	out := make([]WorkflowExecutionSummary, 0, limit)
	for rows.Next() {
		summary, err := scanWorkflowExecutionSummary(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, summary)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow executions: %w", err)
	}
	return out, nil
}

func workflowListLimit(limit int) int {
	if limit <= 0 {
		return DefaultWorkflowListLimit
	}
	if limit > MaxWorkflowListLimit {
		return MaxWorkflowListLimit
	}
	return limit
}

// NextWorkflowActivityAt returns the earliest instant at which any non-terminal
// execution needs timer attention: publication of newly eligible work (including
// a wait/retry wake), a running lease's expiry, or the absolute deadline.
// Work whose wake message is already published is left to that message, and a
// healthy published backlog does not contribute an instant: a timer must not
// spin on claimable rows. Each candidate is an indexed ORDER BY ... LIMIT 1
// branch, so the query reads at most one row per index. ok=false means no
// non-terminal executions exist. It does not poll, notify, claim, or mutate.
func (st *State) NextWorkflowActivityAt(ctx context.Context) (time.Time, bool, error) {
	var next sql.NullTime
	if err := st.db.QueryRowContext(ctx, `
		SELECT MIN(candidate.at)
		FROM (
			(SELECT GREATEST(eligible_at,
					COALESCE(publication_lease_until, eligible_at)) AS at
			 FROM workflow_executions
			 WHERE activity IN ('ready','waiting','retrying')
			   AND publication_state IN ('pending','publishing')
			 ORDER BY GREATEST(eligible_at,
					COALESCE(publication_lease_until, eligible_at))
			 LIMIT 1)
			UNION ALL
			(SELECT claim_lease_until AS at
			 FROM workflow_executions
			 WHERE activity = 'running'
			 ORDER BY claim_lease_until
			 LIMIT 1)
			UNION ALL
			(SELECT deadline AS at
			 FROM workflow_executions
			 WHERE activity IN ('pending','ready','running','waiting','retrying')
			 ORDER BY deadline
			 LIMIT 1)
		) AS candidate`).Scan(&next); err != nil {
		return time.Time{}, false, fmt.Errorf("next workflow activity: %w", err)
	}
	if !next.Valid {
		return time.Time{}, false, nil
	}
	return next.Time.UTC(), true, nil
}

// ListDueWorkflowExecutions is the read-only, bounded due-work discovery view.
// It uses the database clock and never claims, leases, or fences; a caller that
// intends to execute work must still call ClaimWorkflowExecutions. The returned
// cursor is the (eligible_at, id) position of the last row, so repeated calls
// make progress through a large due set instead of returning the same head. An
// empty page retains the input cursor unchanged, keeping the caller's stable
// position when the due set is drained.
func (st *State) ListDueWorkflowExecutions(
	ctx context.Context,
	after WorkflowDueCursor,
	limit int,
) ([]WorkflowExecutionSummary, WorkflowDueCursor, error) {
	if limit <= 0 {
		return nil, WorkflowDueCursor{}, fmt.Errorf(
			"list due workflow executions: limit must be positive")
	}
	if limit > MaxWorkflowListLimit {
		limit = MaxWorkflowListLimit
	}
	if after.EligibleAt.IsZero() != (after.ID == "") {
		return nil, WorkflowDueCursor{}, fmt.Errorf(
			"list due workflow executions: cursor requires both eligible_at and id")
	}
	where := `activity IN ('ready','waiting','retrying','running')
		  AND publication_state = 'published'
		  AND eligible_at <= now.at
		  AND deadline > now.at
		  AND (claim_lease_until IS NULL OR claim_lease_until <= now.at)`
	args := []any{limit}
	if !after.EligibleAt.IsZero() {
		where += ` AND (eligible_at, id) > ($2, $3)`
		args = append(args, after.EligibleAt.UTC(), after.ID)
	}
	rows, err := st.db.QueryContext(ctx, `
		WITH now AS (SELECT clock_timestamp() AS at)
		SELECT `+workflowExecutionSummaryColumns+`
		FROM workflow_executions, now
		WHERE `+where+`
		ORDER BY eligible_at, id
		LIMIT $1`, args...)
	if err != nil {
		return nil, WorkflowDueCursor{}, fmt.Errorf(
			"list due workflow executions: %w", err)
	}
	defer rows.Close()
	out := make([]WorkflowExecutionSummary, 0, limit)
	for rows.Next() {
		summary, err := scanWorkflowExecutionSummary(rows)
		if err != nil {
			return nil, WorkflowDueCursor{}, err
		}
		out = append(out, summary)
	}
	if err := rows.Err(); err != nil {
		return nil, WorkflowDueCursor{}, fmt.Errorf(
			"list due workflow executions: %w", err)
	}
	var next WorkflowDueCursor
	if len(out) == 0 {
		return out, after, nil
	}
	last := out[len(out)-1]
	next = WorkflowDueCursor{EligibleAt: last.EligibleAt, ID: last.ID}
	return out, next, nil
}

// ListWorkflowStepOccurrences returns step occurrences in creation order.
func (st *State) ListWorkflowStepOccurrences(
	ctx context.Context,
	executionID string,
	afterSequence int64,
	limit int,
) ([]WorkflowStepOccurrence, error) {
	if strings.TrimSpace(executionID) == "" {
		return nil, fmt.Errorf("list workflow steps: execution id is required")
	}
	if afterSequence < 0 {
		return nil, fmt.Errorf("list workflow steps: after sequence must not be negative")
	}
	rows, err := st.db.QueryContext(ctx, `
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
		WHERE o.execution_id = $1 AND o.sequence > $2
		ORDER BY o.sequence
		LIMIT $3`, executionID, afterSequence, workflowListLimit(limit))
	if err != nil {
		return nil, fmt.Errorf("list workflow steps: %w", err)
	}
	defer rows.Close()
	var out []WorkflowStepOccurrence
	for rows.Next() {
		occ, err := scanWorkflowStepOccurrence(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, occ)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow steps: %w", err)
	}
	return out, nil
}

// ListWorkflowTaskAttempts returns task attempts in creation order.
func (st *State) ListWorkflowTaskAttempts(
	ctx context.Context,
	executionID string,
	afterSequence int64,
	limit int,
) ([]WorkflowTaskAttempt, error) {
	if strings.TrimSpace(executionID) == "" {
		return nil, fmt.Errorf("list workflow attempts: execution id is required")
	}
	if afterSequence < 0 {
		return nil, fmt.Errorf("list workflow attempts: after sequence must not be negative")
	}
	rows, err := st.db.QueryContext(ctx, `
		SELECT execution_id, sequence, step_sequence, retry_cycle, attempt,
			status, started_at, finished_at, error, result, metadata::text
		FROM workflow_task_attempts
		WHERE execution_id = $1 AND sequence > $2
		ORDER BY sequence
		LIMIT $3`, executionID, afterSequence, workflowListLimit(limit))
	if err != nil {
		return nil, fmt.Errorf("list workflow attempts: %w", err)
	}
	defer rows.Close()
	var out []WorkflowTaskAttempt
	for rows.Next() {
		attempt, err := scanWorkflowTaskAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, attempt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow attempts: %w", err)
	}
	return out, nil
}

// ListWorkflowHistory returns the append-only event log in sequence order.
func (st *State) ListWorkflowHistory(
	ctx context.Context,
	executionID string,
	afterSequence int64,
	limit int,
) ([]WorkflowHistoryEvent, error) {
	if strings.TrimSpace(executionID) == "" {
		return nil, fmt.Errorf("list workflow history: execution id is required")
	}
	if afterSequence < 0 {
		return nil, fmt.Errorf("list workflow history: after sequence must not be negative")
	}
	rows, err := st.db.QueryContext(ctx, `
		SELECT execution_id, sequence, event, step_sequence, step_name,
			step_kind, attempt, status, message, details::text, occurred_at
		FROM workflow_history
		WHERE execution_id = $1 AND sequence > $2
		ORDER BY sequence
		LIMIT $3`, executionID, afterSequence, workflowListLimit(limit))
	if err != nil {
		return nil, fmt.Errorf("list workflow history: %w", err)
	}
	defer rows.Close()
	var out []WorkflowHistoryEvent
	for rows.Next() {
		var (
			event          WorkflowHistoryEvent
			kind, stepKind string
			details        string
		)
		if err := rows.Scan(&event.ExecutionID, &event.Sequence, &kind,
			&event.StepSequence, &event.StepName, &stepKind,
			&event.Attempt, &event.Status, &event.Message, &details,
			&event.OccurredAt); err != nil {
			return nil, fmt.Errorf("scan workflow history: %w", err)
		}
		event.Event = WorkflowHistoryEventKind(kind)
		event.StepKind = app.WorkflowStepKind(stepKind)
		event.Details = json.RawMessage(details)
		event.OccurredAt = event.OccurredAt.UTC()
		out = append(out, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow history: %w", err)
	}
	return out, nil
}

type workflowRowScanner interface {
	Scan(dest ...any) error
}

func scanWorkflowExecution(row workflowRowScanner) (WorkflowExecution, error) {
	var (
		exec                                       WorkflowExecution
		definition                                 string
		triggerKind, triggerIdentity, triggerName  string
		input, metadata, payload                   string
		activity, terminalReason                   string
		pubState, pubOwner, pubInstance            string
		currentStep, currentKind                   string
		claimOwner, claimInstance, lastError       string
		eligibleAt, deadline, createdAt, updatedAt time.Time
		pubLease, publishedAt                      sql.NullTime
		claimLeaseUntil, startedAt, finishedAt     sql.NullTime
	)
	if err := row.Scan(
		&exec.ID, &exec.App, &exec.Workflow, &definition,
		&triggerKind, &triggerIdentity, &triggerName,
		&input, &metadata, &payload, &activity, &terminalReason,
		&pubState, &exec.Publication.Generation, &exec.Publication.Token,
		&pubOwner, &pubInstance, &pubLease,
		&publishedAt, &eligibleAt, &deadline,
		&currentStep, &currentKind, &exec.CurrentStepSequence,
		&exec.StepEntryCount, &exec.RedriveGeneration, &exec.HistorySequence,
		&exec.Claim.Token,
		&claimOwner, &claimInstance, &claimLeaseUntil, &lastError,
		&createdAt, &updatedAt, &startedAt, &finishedAt,
	); err != nil {
		return WorkflowExecution{}, err
	}
	if err := json.Unmarshal([]byte(definition), &exec.Definition); err != nil {
		return WorkflowExecution{}, fmt.Errorf(
			"decode workflow definition %s: %w", exec.ID, err)
	}
	exec.Trigger = WorkflowTrigger{
		Kind:     WorkflowTriggerKind(triggerKind),
		Identity: triggerIdentity,
		Name:     triggerName,
	}
	exec.Input = input
	exec.Metadata = json.RawMessage(metadata)
	exec.Payload = payload
	exec.Activity = WorkflowExecutionActivity(activity)
	exec.Status = exec.Activity.publicStatus()
	exec.TerminalReason = WorkflowTerminalReason(terminalReason)
	exec.Publication = WorkflowPublication{
		State:       WorkflowPublicationState(pubState),
		Generation:  exec.Publication.Generation,
		Token:       exec.Publication.Token,
		Owner:       pubOwner,
		Instance:    pubInstance,
		LeaseUntil:  nullableWorkflowTimeValue(pubLease),
		PublishedAt: nullableWorkflowTimeValue(publishedAt),
	}
	exec.EligibleAt = eligibleAt.UTC()
	exec.Deadline = deadline.UTC()
	exec.CurrentStep = currentStep
	exec.CurrentStepKind = app.WorkflowStepKind(currentKind)
	exec.Claim.Owner = claimOwner
	exec.Claim.Instance = claimInstance
	exec.Claim.LeaseUntil = nullableWorkflowTimeValue(claimLeaseUntil)
	exec.LastError = lastError
	exec.CreatedAt = createdAt.UTC()
	exec.UpdatedAt = updatedAt.UTC()
	exec.StartedAt = nullableWorkflowTimeValue(startedAt)
	exec.FinishedAt = nullableWorkflowTimeValue(finishedAt)
	return exec, nil
}

func scanWorkflowExecutionSummary(row workflowRowScanner) (WorkflowExecutionSummary, error) {
	var (
		summary                                    WorkflowExecutionSummary
		triggerKind, triggerIdentity, triggerName  string
		activity, terminalReason                   string
		currentStep, currentKind                   string
		pubState, pubOwner, pubInstance            string
		claimOwner, claimInstance, lastError       string
		eligibleAt, deadline, createdAt, updatedAt time.Time
		pubLease, publishedAt                      sql.NullTime
		claimLeaseUntil, startedAt, finishedAt     sql.NullTime
	)
	if err := row.Scan(
		&summary.ID, &summary.App, &summary.Workflow, &triggerKind,
		&triggerIdentity, &triggerName, &activity, &terminalReason,
		&pubState, &summary.Publication.Generation, &summary.Publication.Token,
		&pubOwner, &pubInstance, &pubLease,
		&publishedAt, &eligibleAt, &deadline,
		&currentStep, &currentKind, &summary.CurrentStepSequence,
		&summary.StepEntryCount, &summary.RedriveGeneration,
		&summary.HistorySequence, &summary.Claim.Token,
		&claimOwner, &claimInstance, &claimLeaseUntil, &lastError,
		&createdAt, &updatedAt, &startedAt, &finishedAt,
	); err != nil {
		return WorkflowExecutionSummary{}, err
	}
	summary.Trigger = WorkflowTrigger{
		Kind:     WorkflowTriggerKind(triggerKind),
		Identity: triggerIdentity,
		Name:     triggerName,
	}
	summary.Activity = WorkflowExecutionActivity(activity)
	summary.Status = summary.Activity.publicStatus()
	summary.TerminalReason = WorkflowTerminalReason(terminalReason)
	summary.Publication = WorkflowPublication{
		State:       WorkflowPublicationState(pubState),
		Generation:  summary.Publication.Generation,
		Token:       summary.Publication.Token,
		Owner:       pubOwner,
		Instance:    pubInstance,
		LeaseUntil:  nullableWorkflowTimeValue(pubLease),
		PublishedAt: nullableWorkflowTimeValue(publishedAt),
	}
	summary.EligibleAt = eligibleAt.UTC()
	summary.Deadline = deadline.UTC()
	summary.CurrentStep = currentStep
	summary.CurrentStepKind = app.WorkflowStepKind(currentKind)
	summary.Claim.Owner = claimOwner
	summary.Claim.Instance = claimInstance
	summary.Claim.LeaseUntil = nullableWorkflowTimeValue(claimLeaseUntil)
	summary.LastError = lastError
	summary.CreatedAt = createdAt.UTC()
	summary.UpdatedAt = updatedAt.UTC()
	summary.StartedAt = nullableWorkflowTimeValue(startedAt)
	summary.FinishedAt = nullableWorkflowTimeValue(finishedAt)
	return summary, nil
}

func nullableWorkflowTimeValue(value sql.NullTime) time.Time {
	if !value.Valid {
		return time.Time{}
	}
	return value.Time.UTC()
}

func workflowSelectedBranch(kind app.WorkflowStepKind, transitionTo string) string {
	if kind == app.WorkflowStepSwitch && transitionTo != "" {
		return transitionTo
	}
	return ""
}

func scanWorkflowStepOccurrence(row workflowRowScanner) (WorkflowStepOccurrence, error) {
	var (
		occ                                   WorkflowStepOccurrence
		stepKind, status                      string
		completedAt, waitUntil, nextAttemptAt sql.NullTime
		outputAttemptSequence                 sql.NullInt64
		output                                sql.NullString
	)
	if err := row.Scan(
		&occ.ExecutionID, &occ.Sequence, &occ.Name, &stepKind, &status,
		&occ.EnteredAt, &occ.UpdatedAt, &completedAt, &waitUntil,
		&nextAttemptAt, &occ.TransitionTo, &occ.SelectedCase,
		&occ.SelectedDefault, &occ.Input, &outputAttemptSequence,
		&occ.AttemptCount, &occ.FailureCount, &occ.LastError, &output,
	); err != nil {
		return WorkflowStepOccurrence{}, fmt.Errorf("scan workflow step: %w", err)
	}
	occ.Kind = app.WorkflowStepKind(stepKind)
	occ.Status = WorkflowStepStatus(status)
	occ.SelectedBranch = workflowSelectedBranch(occ.Kind, occ.TransitionTo)
	occ.EnteredAt = occ.EnteredAt.UTC()
	occ.UpdatedAt = occ.UpdatedAt.UTC()
	occ.CompletedAt = nullableWorkflowTimeValue(completedAt)
	occ.WaitUntil = nullableWorkflowTimeValue(waitUntil)
	occ.NextAttemptAt = nullableWorkflowTimeValue(nextAttemptAt)
	if outputAttemptSequence.Valid && output.Valid {
		occ.OutputAttemptSequence = outputAttemptSequence.Int64
		occ.HasOutput = true
		occ.Output = output.String
	}
	return occ, nil
}

func scanWorkflowTaskAttempt(row workflowRowScanner) (WorkflowTaskAttempt, error) {
	var (
		attempt    WorkflowTaskAttempt
		status     string
		result     sql.NullString
		finishedAt sql.NullTime
		metadata   string
	)
	if err := row.Scan(
		&attempt.ExecutionID, &attempt.Sequence, &attempt.StepSequence,
		&attempt.RetryCycle, &attempt.Attempt, &status, &attempt.StartedAt,
		&finishedAt, &attempt.Error, &result, &metadata,
	); err != nil {
		return WorkflowTaskAttempt{}, fmt.Errorf("scan workflow attempt: %w", err)
	}
	attempt.Status = WorkflowTaskAttemptStatus(status)
	attempt.StartedAt = attempt.StartedAt.UTC()
	attempt.Metadata = json.RawMessage(metadata)
	attempt.FinishedAt = nullableWorkflowTimeValue(finishedAt)
	if !attempt.FinishedAt.IsZero() {
		attempt.Duration = attempt.FinishedAt.Sub(attempt.StartedAt)
	}
	if result.Valid {
		attempt.HasResult = true
		attempt.Result = result.String
	}
	return attempt, nil
}
