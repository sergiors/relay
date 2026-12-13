//go:build integration

package state

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestWorkflowExpiredUnpublishedPendingTerminalizes proves a never-armed
// pending execution can terminalize while publication is still unpublished at
// generation 0, both through the deadline sweep and through MarkReady's
// deadline path. Terminal rows need no wake message, so the constraint must
// allow this state.
func TestWorkflowExpiredUnpublishedPendingTerminalizes(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()
	def := workflowTestDefinition("orders", 1)

	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "expired-unpublished-sweep", def))
	if pending.Activity != WorkflowActivityPending ||
		pending.Publication.State != WorkflowPublicationUnpublished ||
		pending.Publication.Generation != 0 {
		t.Fatalf("created row = activity %q/publication %q/gen %d, want pending/unpublished/0",
			pending.Activity, pending.Publication.State, pending.Publication.Generation)
	}
	if _, err := st.db.ExecContext(ctx,
		`UPDATE workflow_executions SET deadline = $2 WHERE id = $1`,
		pending.ID, workflowTestBase.Add(time.Second)); err != nil {
		t.Fatalf("seed pending deadline: %v", err)
	}
	setClock(workflowTestBase.Add(2 * time.Second))
	n, err := st.ExpireWorkflowDeadlines(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("deadline sweep = (%d, %v), want (1, nil)", n, err)
	}
	expired := getWorkflowExecution(t, st, pending.ID)
	if expired.Status != WorkflowExecutionTimedOut ||
		expired.Activity != WorkflowActivityTimedOut {
		t.Fatalf("swept status/activity = %q/%q, want TIMED_OUT/timed_out",
			expired.Status, expired.Activity)
	}
	if expired.TerminalReason != WorkflowTerminalReasonDeadline {
		t.Errorf("swept terminal reason = %q, want %q",
			expired.TerminalReason, WorkflowTerminalReasonDeadline)
	}
	if expired.Publication.State != WorkflowPublicationUnpublished ||
		expired.Publication.Generation != 0 {
		t.Errorf("swept publication = %q/gen %d, want unpublished/0",
			expired.Publication.State, expired.Publication.Generation)
	}
	events := workflowHistoryEvents(t, st, expired.ID)
	if len(events) == 0 || events[len(events)-1].Event != WorkflowHistoryExecutionTimedOut {
		t.Errorf("swept history last event = %+v, want execution_timed_out",
			events[len(events)-1])
	}

	readyPending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "expired-unpublished-ready", def,
			workflowTestBase.Add(10*time.Second)))
	if _, err := st.db.ExecContext(ctx,
		`UPDATE workflow_executions SET deadline = $2 WHERE id = $1`,
		readyPending.ID, workflowTestBase.Add(11*time.Second)); err != nil {
		t.Fatalf("seed MarkReady deadline: %v", err)
	}
	setClock(workflowTestBase.Add(12 * time.Second))
	marked, err := st.MarkWorkflowExecutionReady(ctx, readyPending.ID)
	if !errors.Is(err, ErrWorkflowDeadline) {
		t.Fatalf("MarkWorkflowExecutionReady on a lapsed pending row = %v, want ErrWorkflowDeadline",
			err)
	}
	if marked.Status != WorkflowExecutionTimedOut ||
		marked.Activity != WorkflowActivityTimedOut ||
		marked.TerminalReason != WorkflowTerminalReasonDeadline {
		t.Errorf("MarkReady deadline outcome = %q/%q/%q, want TIMED_OUT/timed_out/%q",
			marked.Status, marked.Activity, marked.TerminalReason,
			WorkflowTerminalReasonDeadline)
	}
	if marked.Publication.State != WorkflowPublicationUnpublished ||
		marked.Publication.Generation != 0 {
		t.Errorf("MarkReady publication = %q/gen %d, want unpublished/0",
			marked.Publication.State, marked.Publication.Generation)
	}
}
