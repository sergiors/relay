//go:build integration

// Deadline terminalization of a never-claimed, never-ready pending execution:
// readiness is an external decision that may arrive after the absolute deadline
// has already lapsed, yet both deadline paths still terminalize the row — the
// sweep finds pending rows directly, and MarkWorkflowExecutionReady rejects the
// promotion with ErrWorkflowDeadline while committing the terminalization in
// the same transaction. Neither path claims the row first.

package state

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestWorkflowPendingRowDeadlineTerminalizes proves a pending execution whose
// deadline lapses terminalizes exactly once through each available path: the
// deadline sweep counts it, and a late MarkReady promotion reports
// ErrWorkflowDeadline together with the committed TIMED_OUT outcome.
func TestWorkflowPendingRowDeadlineTerminalizes(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()
	def := workflowTestDefinition("orders", 1)

	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "expired-sweep", def))
	if pending.Activity != WorkflowActivityPending {
		t.Fatalf("created activity = %q, want pending", pending.Activity)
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
	if expired.Claim.Token != 1 {
		t.Errorf("swept claim token = %d, want 1 (the sweep's single terminalization)",
			expired.Claim.Token)
	}
	events := workflowHistoryEvents(t, st, expired.ID)
	if len(events) == 0 {
		t.Errorf("swept history = empty, want execution_timed_out as the last event")
	} else if last := events[len(events)-1]; last.Event != WorkflowHistoryExecutionTimedOut {
		t.Errorf("swept history last event = %+v, want execution_timed_out", last)
	}

	readyPending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "expired-ready", def,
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
	markedRow := getWorkflowExecution(t, st, readyPending.ID)
	if !markedRow.Claim.LeaseUntil.IsZero() || markedRow.Claim.Token != 1 {
		t.Errorf("MarkReady deadline claim = token %d/lease %v, want an unclaimed terminal row",
			markedRow.Claim.Token, markedRow.Claim.LeaseUntil)
	}
}
