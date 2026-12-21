//go:build integration

// Due-discovery guarantees of the workflow store, exercised against the real
// database clock: a read-only, cursor-paginated projection whose visibility
// gating can be seeded through direct SQL on an independent connection. The
// companion cursor-pass test stays with the package-local suite in
// internal/state.

package state_test

import (
	"context"
	"testing"
	"time"

	"relay/internal/state"
)

// TestWorkflowDueDiscoveryReadOnly proves the due-work view is a read-only
// database-clock projection: only due, unexpired, unleased rows of ready,
// waiting, retrying, or running activity are visible, its cursor pages through
// the due set without repeats, a lapsed lease makes a claimed row due again, a
// future eligibility instant hides a ready row until it arrives, and listing
// never claims or mutates anything.
func TestWorkflowDueDiscoveryReadOnly(t *testing.T) {
	dsn := newTestDSN(t)
	st := testOpenOrFail(t, dsn)
	raw := openRawDB(t, dsn)
	ctx := context.Background()
	def := workflowSucceedDefinition("quick")

	// Given a claimed row with a live lease, a due ready row, a ready row
	// whose deadline has lapsed, a ready row whose eligibility instant is in
	// the future, and a pending row. The claimed row is created first, so it
	// sorts first once its lease lapses.
	claimedRow := createReadyWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "due-claimed", def))
	claimedRow = claimWorkflowTestExecution(t, st, claimedRow.ID, "worker-a", "inc-a")
	due := createReadyWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "due-ready", def))
	lapsed := createReadyWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "due-lapsed", def))
	if _, err := raw.ExecContext(ctx,
		`UPDATE workflow_executions
		 SET created_at = clock_timestamp() - interval '2 minutes',
		     deadline = clock_timestamp() - interval '1 minute'
		 WHERE id = $1`, lapsed.ID); err != nil {
		t.Fatalf("seed lapsed deadline: %v", err)
	}
	future := createReadyWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "due-future", def))
	if _, err := raw.ExecContext(ctx,
		`UPDATE workflow_executions
		 SET eligible_at = clock_timestamp() + interval '1 minute'
		 WHERE id = $1`, future.ID); err != nil {
		t.Fatalf("seed future eligibility: %v", err)
	}
	createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "due-pending", def))

	duePage := func(after state.WorkflowDueCursor, limit int) ([]string, state.WorkflowDueCursor) {
		t.Helper()
		rows, next, err := st.ListDueWorkflowExecutions(ctx, after, limit)
		if err != nil {
			t.Fatalf("ListDueWorkflowExecutions(limit %d): %v", limit, err)
		}
		ids := make([]string, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		return ids, next
	}

	// Then: only the due eligible execution is visible.
	got, next := duePage(state.WorkflowDueCursor{}, 10)
	if len(got) != 1 || got[0] != due.ID {
		t.Fatalf("due executions = %v, want only %s", got, due.ID)
	}
	if next.ID != due.ID || next.EligibleAt.IsZero() {
		t.Errorf("due cursor after the page = %+v, want the last row's position", next)
	}
	if page, _ := duePage(state.WorkflowDueCursor{}, 1); len(page) != 1 || page[0] != due.ID {
		t.Errorf("due limit 1 = %v, want %s", page, due.ID)
	}
	if _, _, err := st.ListDueWorkflowExecutions(ctx, state.WorkflowDueCursor{}, 0); err == nil {
		t.Error("due list without a positive limit = nil error, want rejection")
	}
	if _, _, err := st.ListDueWorkflowExecutions(ctx,
		state.WorkflowDueCursor{EligibleAt: time.Now().UTC()}, 10); err == nil {
		t.Error("due list with a partial cursor = nil error, want rejection")
	}

	// The view never claims: repeating it changes nothing and the row stays
	// untouched for a real claim.
	if again, _ := duePage(state.WorkflowDueCursor{}, 10); len(again) != 1 || again[0] != due.ID {
		t.Errorf("second due listing = %v, want the same single row", again)
	}
	row := getWorkflowExecution(t, st, due.ID)
	if row.Claim.Token != 0 || row.Activity != state.WorkflowActivityReady {
		t.Errorf("due row after listings = claim %d/activity %q, want untouched",
			row.Claim.Token, row.Activity)
	}

	// When the claimed row's lease lapses, it becomes due again and the
	// cursor pages through both rows in claim order (it was created first).
	if _, err := raw.ExecContext(ctx,
		`UPDATE workflow_executions
		 SET claim_lease_until = clock_timestamp() - interval '1 minute'
		 WHERE id = $1`, claimedRow.ID); err != nil {
		t.Fatalf("seed expired lease: %v", err)
	}
	firstPage, next := duePage(state.WorkflowDueCursor{}, 1)
	if len(firstPage) != 1 || firstPage[0] != claimedRow.ID {
		t.Fatalf("first due page after the lease lapse = %v, want %s", firstPage, claimedRow.ID)
	}
	secondPage, next := duePage(next, 1)
	if len(secondPage) != 1 || secondPage[0] != due.ID {
		t.Fatalf("cursor page after the lease lapse = %v, want %s", secondPage, due.ID)
	}
	// A page past the end returns no rows and retains the input cursor.
	rest, end := duePage(next, 10)
	if len(rest) != 0 || end != next {
		t.Errorf("page past the end = %v/cursor %+v, want no rows and cursor %+v",
			rest, end, next)
	}

	// And: a ready row whose future eligibility instant arrives becomes due
	// without any other promotion — the view tracks eligibility, and a fresh
	// pass pages all three due rows in (eligible_at, id) order.
	if _, err := raw.ExecContext(ctx,
		`UPDATE workflow_executions
		 SET eligible_at = created_at
		 WHERE id = $1`, future.ID); err != nil {
		t.Fatalf("advance eligibility: %v", err)
	}
	allDue, _ := duePage(state.WorkflowDueCursor{}, 10)
	wantIDs := []string{claimedRow.ID, due.ID, future.ID}
	if len(allDue) != len(wantIDs) {
		t.Fatalf("due executions after eligibility = %v, want %v", allDue, wantIDs)
	}
	for i, id := range wantIDs {
		if allDue[i] != id {
			t.Fatalf("due executions after eligibility = %v, want %v in order", allDue, wantIDs)
		}
	}
}
