//go:build integration

// Query and retention guarantees of the workflow store: filterable
// cursor-paginated execution lists, ordered child/history reads with their
// cursors, and bounded pruning of terminal executions with child cascade.

package state

import (
	"context"
	"testing"
	"time"
)

// TestWorkflowExecutionListFilters proves the inspection list filters by app,
// workflow, and status, orders by (created_at, id), pages stably through its
// cursor, and rejects malformed requests.
func TestWorkflowExecutionListFilters(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()

	defWf1 := workflowTestDefinition("wf1", 1)
	defWf2 := workflowTestDefinition("wf2", 0)

	// created_at comes from the trigger's eligibility instant, so the offsets
	// below fix the expected list order.
	a1 := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "wf1", "list-a1", defWf1, workflowTestBase))
	a3 := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "wf1", "list-a3", defWf1, workflowTestBase.Add(2*time.Minute)))
	a4 := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "wf2", "list-a4", defWf2, workflowTestBase.Add(3*time.Minute)))
	b1 := createWorkflowTestExecution(t, st,
		newWorkflowCreate("other", "wf1", "list-b1", defWf1, workflowTestBase.Add(5*time.Minute)))

	// One terminal row: claimable rows are claimed before any other row is
	// made ready, so the fixed-claim helper cannot pick the wrong execution.
	quickIn := newWorkflowCreate("store", "quick", "list-quick",
		workflowSucceedDefinition("quick"), workflowTestBase.Add(4*time.Minute))
	quickPending := createWorkflowTestExecution(t, st, quickIn)
	workflowAt(st, quickPending.CreatedAt)
	if _, err := st.MarkWorkflowExecutionReady(ctx, quickPending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady(quick): %v", err)
	}
	quickClaim := claimWorkflowTestExecution(t, st, quickPending.ID,
		"worker-a", "inc-a",
		workflowTestBase.Add(5*time.Minute), workflowTestBase.Add(6*time.Minute))
	workflowAt(st, workflowTestBase.Add(6*time.Minute))
	if _, _, err := st.BeginWorkflowExecution(ctx, workflowFenceOf(quickClaim)); err != nil {
		t.Fatalf("BeginWorkflowExecution(quick): %v", err)
	}

	a2 := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "wf1", "list-a2", defWf1, workflowTestBase.Add(time.Minute)))
	workflowAt(st, a2.CreatedAt)
	if _, err := st.MarkWorkflowExecutionReady(ctx, a2.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady(a2): %v", err)
	}

	list := func(filter WorkflowExecutionFilter) []WorkflowExecutionSummary {
		t.Helper()
		page, err := st.ListWorkflowExecutions(ctx, filter)
		if err != nil {
			t.Fatalf("ListWorkflowExecutions(%+v): %v", filter, err)
		}
		return page
	}
	idsOf := func(page []WorkflowExecutionSummary) []string {
		out := make([]string, 0, len(page))
		for _, summary := range page {
			out = append(out, summary.ID)
		}
		return out
	}
	assertIDs := func(stage string, got []string, want []WorkflowExecutionSummary) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %d IDs %v, want %d", stage, len(got), got, len(want))
		}
		for i := range want {
			if got[i] != want[i].ID {
				t.Fatalf("%s: ID %d = %q, want %q", stage, i, got[i], want[i].ID)
			}
		}
	}

	store := list(WorkflowExecutionFilter{App: "store"})
	assertIDs("app filter", idsOf(store), workflowSummaryIDs(a1, a2, a3, a4, quickPending))
	other := list(WorkflowExecutionFilter{App: "other"})
	assertIDs("other app filter", idsOf(other), workflowSummaryIDs(b1))
	wf1 := list(WorkflowExecutionFilter{App: "store", Workflow: "wf1"})
	assertIDs("workflow filter", idsOf(wf1), workflowSummaryIDs(a1, a2, a3))
	running := list(WorkflowExecutionFilter{Statuses: []WorkflowExecutionStatus{WorkflowExecutionRunning}})
	assertIDs("status filter", idsOf(running), workflowSummaryIDs(a1, a2, a3, a4, b1))
	settled := list(WorkflowExecutionFilter{
		Statuses: []WorkflowExecutionStatus{WorkflowExecutionSucceeded},
	})
	assertIDs("status set filter", idsOf(settled), workflowSummaryIDs(quickPending))

	for i, summary := range store {
		wantCreatedAt := workflowTestBase.Add(time.Duration(i) * time.Minute)
		if !summary.CreatedAt.Equal(wantCreatedAt) {
			t.Errorf("store row %d created_at = %v, want %v", i, summary.CreatedAt, wantCreatedAt)
		}
		if summary.Trigger.Identity == "" {
			t.Errorf("store row %d has no trigger identity", i)
		}
	}
	if store[4].Status != WorkflowExecutionSucceeded {
		t.Errorf("quick row status = %q, want succeeded", store[4].Status)
	}

	// Malformed requests are rejected.
	if _, err := st.ListWorkflowExecutions(ctx, WorkflowExecutionFilter{
		Statuses: []WorkflowExecutionStatus{"exploded"},
	}); err == nil {
		t.Error("list with an invalid status = nil error, want rejection")
	}
	if _, err := st.ListWorkflowExecutions(ctx, WorkflowExecutionFilter{
		AfterCreatedAt: workflowTestBase,
	}); err == nil {
		t.Error("list with a partial cursor = nil error, want rejection")
	}

	// Cursor pagination walks the same stable order without gaps or repeats.
	var paged []string
	cursorTime := time.Time{}
	cursorID := ""
	for {
		page := list(WorkflowExecutionFilter{
			App: "store", Limit: 2,
			AfterCreatedAt: cursorTime, AfterID: cursorID,
		})
		if len(page) == 0 {
			break
		}
		paged = append(paged, idsOf(page)...)
		last := page[len(page)-1]
		cursorTime, cursorID = last.CreatedAt, last.ID
		if len(page) < 2 {
			break
		}
	}
	assertIDs("cursor pagination", paged, store)
}

// TestWorkflowExecutionChildLists proves the child reads return ordered pages
// with their after-sequence cursors: step occurrences, task attempts with
// exact result text, and the complete append-only history.
func TestWorkflowExecutionChildLists(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()

	exec, stepSequence := startWorkflowFirstAttempt(t, st,
		workflowTestDefinition("orders", 1), "store", "children-1")
	fence := workflowFenceOf(exec)
	firstAttempts := mustListAttempts(t, st, exec.ID)
	if len(firstAttempts) != 1 {
		t.Fatalf("attempts after start = %d, want 1", len(firstAttempts))
	}
	failureAt := workflowTestBase.Add(3 * time.Second)
	retryAt := failureAt.Add(retryBackoff(1))

	workflowAt(st, failureAt)
	if _, _, err := st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence:           fence,
		AttemptSequence: firstAttempts[0].Sequence,
		Error:           "boom",
		Disposition:     WorkflowTaskFailureRetry,
	}); err != nil {
		t.Fatalf("FailWorkflowTaskAttempt: %v", err)
	}
	workflowAt(st, retryAt)
	reclaimed := claimWorkflowTestExecution(t, st, exec.ID, "worker-b", "inc-b")
	retryFence := workflowFenceOf(reclaimed)
	workflowAt(st, retryAt)
	_, attempt2, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: retryFence, StepSequence: stepSequence,
	})
	if err != nil {
		t.Fatalf("StartWorkflowTaskAttempt: %v", err)
	}
	if attempt2.Attempt != 2 {
		t.Fatalf("second attempt = %d, want 2", attempt2.Attempt)
	}
	const resultJSON = `{"ok":true}`
	workflowAt(st, workflowTestBase.Add(64*time.Second))
	if _, _, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence:           retryFence,
		AttemptSequence: attempt2.Sequence,
		Result:          resultJSON,
	}); err != nil {
		t.Fatalf("CompleteWorkflowTaskAttempt: %v", err)
	}
	workflowAt(st, workflowTestBase.Add(65*time.Second))
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: retryFence, StepSequence: stepSequence, Next: "route",
		SwitchDefault: true,
	}); err != nil {
		t.Fatalf("TransitionWorkflowStep: %v", err)
	}

	// Step occurrences, ordered, with cursors and validation.
	steps, err := st.ListWorkflowStepOccurrences(ctx, exec.ID, 0, MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowStepOccurrences: %v", err)
	}
	if len(steps) != 2 {
		t.Fatalf("occurrences = %d, want 2 (load, route)", len(steps))
	}
	if steps[0].Sequence != stepSequence || steps[0].Name != "load" ||
		steps[0].Status != WorkflowStepSucceeded || steps[0].TransitionTo != "route" {
		t.Errorf("first occurrence = %+v, want load/seq %d/succeeded -> route", steps[0], stepSequence)
	}
	if steps[1].Name != "route" || steps[1].Kind != "switch" ||
		steps[1].Status != WorkflowStepEntered {
		t.Errorf("second occurrence = %+v, want route/switch/entered", steps[1])
	}
	afterLoad, err := st.ListWorkflowStepOccurrences(ctx, exec.ID, stepSequence, MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowStepOccurrences(after): %v", err)
	}
	if len(afterLoad) != 1 || afterLoad[0].Name != "route" {
		t.Errorf("occurrences after %d = %+v, want only route", stepSequence, afterLoad)
	}
	limited, err := st.ListWorkflowStepOccurrences(ctx, exec.ID, 0, 1)
	if err != nil {
		t.Fatalf("ListWorkflowStepOccurrences(limit): %v", err)
	}
	if len(limited) != 1 || limited[0].Name != "load" {
		t.Errorf("limited occurrences = %+v, want only load", limited)
	}
	if _, err := st.ListWorkflowStepOccurrences(ctx, "", 0, 10); err == nil {
		t.Error("occurrence list without an execution id = nil error, want rejection")
	}
	if _, err := st.ListWorkflowStepOccurrences(ctx, exec.ID, -1, 10); err == nil {
		t.Error("occurrence list with a negative cursor = nil error, want rejection")
	}

	// Task attempts, ordered, with exact result fidelity.
	attempts, err := st.ListWorkflowTaskAttempts(ctx, exec.ID, 0, MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowTaskAttempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("attempts = %d, want 2", len(attempts))
	}
	if attempts[0].Attempt != 1 || attempts[0].Status != WorkflowTaskAttemptFailed ||
		attempts[0].Error != "boom" || attempts[0].HasResult {
		t.Errorf("first attempt = %+v, want attempt 1 failed/boom without a result", attempts[0])
	}
	if attempts[1].Attempt != 2 || attempts[1].Status != WorkflowTaskAttemptSucceeded ||
		!attempts[1].HasResult || attempts[1].Result != resultJSON {
		t.Errorf("second attempt = %+v, want attempt 2 succeeded with exact result", attempts[1])
	}
	if attempts[1].Sequence <= attempts[0].Sequence {
		t.Errorf("attempt sequences = %d then %d, want ascending",
			attempts[0].Sequence, attempts[1].Sequence)
	}
	afterFirst, err := st.ListWorkflowTaskAttempts(ctx, exec.ID, attempts[0].Sequence, MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowTaskAttempts(after): %v", err)
	}
	if len(afterFirst) != 1 || afterFirst[0].Attempt != 2 {
		t.Errorf("attempts after the first = %+v, want only attempt 2", afterFirst)
	}
	if _, err := st.ListWorkflowTaskAttempts(ctx, "", 0, 10); err == nil {
		t.Error("attempt list without an execution id = nil error, want rejection")
	}
	if _, err := st.ListWorkflowTaskAttempts(ctx, exec.ID, -1, 10); err == nil {
		t.Error("attempt list with a negative cursor = nil error, want rejection")
	}

	// The history is complete and contiguous. The scheduled retry re-arms
	// publication, so the second claim publishes again first.
	events := workflowHistoryEvents(t, st, exec.ID)
	wantKinds := []WorkflowHistoryEventKind{
		WorkflowHistoryExecutionCreated,
		WorkflowHistoryStepEntered, // load
		WorkflowHistoryExecutionReady,
		WorkflowHistoryPublicationClaimed,
		WorkflowHistoryExecutionPublished,
		WorkflowHistoryExecutionClaimed,
		WorkflowHistoryAttemptStarted, // attempt 1
		WorkflowHistoryAttemptFailed,
		WorkflowHistoryRetryScheduled,
		WorkflowHistoryPublicationClaimed,
		WorkflowHistoryExecutionPublished,
		WorkflowHistoryExecutionClaimed,
		WorkflowHistoryAttemptStarted, // attempt 2
		WorkflowHistoryAttemptSucceeded,
		WorkflowHistoryStepCompleted, // load
		WorkflowHistoryStepEntered,   // route
	}
	if len(events) != len(wantKinds) {
		t.Fatalf("history has %d events, want %d: %+v", len(events), len(wantKinds), events)
	}
	for i, want := range wantKinds {
		if events[i].Event != want || events[i].Sequence != int64(i+1) {
			t.Errorf("event %d = %q/%d, want %q/%d",
				i, events[i].Event, events[i].Sequence, want, i+1)
		}
	}
	if events[8].Message != "boom" {
		t.Errorf("attempt_failed message = %q, want boom", events[5].Message)
	}
	routeEvent := events[15]
	if routeEvent.StepName != "route" || routeEvent.StepKind != "switch" {
		t.Errorf("route step_entered = %q/%q, want route/switch",
			routeEvent.StepName, routeEvent.StepKind)
	}
	afterSix, err := st.ListWorkflowHistory(ctx, exec.ID, 8, MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowHistory(after): %v", err)
	}
	if len(afterSix) != 8 {
		t.Fatalf("history after 8 = %d events, want 8", len(afterSix))
	}
	if afterSix[0].Sequence != 9 {
		t.Errorf("history after 8 starts at sequence %d, want 9", afterSix[0].Sequence)
	}
	prefix, err := st.ListWorkflowHistory(ctx, exec.ID, 0, 3)
	if err != nil {
		t.Fatalf("ListWorkflowHistory(limit): %v", err)
	}
	if len(prefix) != 3 || prefix[0].Event != WorkflowHistoryExecutionCreated {
		t.Errorf("history prefix = %+v, want the first three events", prefix)
	}
	if _, err := st.ListWorkflowHistory(ctx, "", 0, 10); err == nil {
		t.Error("history list without an execution id = nil error, want rejection")
	}
	if _, err := st.ListWorkflowHistory(ctx, exec.ID, -1, 10); err == nil {
		t.Error("history list with a negative cursor = nil error, want rejection")
	}
}

// TestWorkflowExecutionPruneRetention proves retention deletes only terminal
// executions finished at or before the cutoff, respects the per-pass limit,
// and cascades their child rows while live executions stay untouched.
func TestWorkflowExecutionPruneRetention(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	setClock := installWorkflowClock(workflowTestBase, st)

	// mkQuick produces one terminal execution (a begun succeed step) that
	// owns child step and history rows.
	mkQuick := func(identity string, finishedAt time.Time) WorkflowExecution {
		t.Helper()
		pending := createWorkflowTestExecution(t, st,
			newWorkflowCreate("store", "quick", identity,
				workflowSucceedDefinition("quick")))
		setClock(workflowTestBase.Add(time.Second))
		if _, err := st.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
			t.Fatalf("MarkWorkflowExecutionReady(%s): %v", identity, err)
		}
		setClock(workflowTestBase.Add(2 * time.Second))
		claimed := claimWorkflowTestExecution(t, st, pending.ID, "worker-a", "inc-a")
		setClock(finishedAt)
		begun, _, err := st.BeginWorkflowExecution(ctx, workflowFenceOf(claimed))
		if err != nil {
			t.Fatalf("BeginWorkflowExecution(%s): %v", identity, err)
		}
		if begun.Status != WorkflowExecutionSucceeded {
			t.Fatalf("quick execution %s = %q, want succeeded", identity, begun.Status)
		}
		return begun
	}

	t1 := mkQuick("prune-1", workflowTestBase.Add(time.Minute))
	t2 := mkQuick("prune-2", workflowTestBase.Add(2*time.Minute))

	if steps := mustListSteps(t, st, t1.ID); len(steps) != 1 {
		t.Fatalf("t1 children (steps) = %d, want 1", len(steps))
	}
	if events := workflowHistoryEvents(t, st, t1.ID); len(events) != 7 {
		t.Fatalf("t1 children (history) = %d, want 7", len(events))
	}

	livePending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "prune-live-pending",
			workflowSucceedDefinition("quick"), workflowTestBase.Add(6*time.Minute)))
	liveReady := createReadyWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "prune-live-ready",
			workflowSucceedDefinition("quick"), workflowTestBase.Add(7*time.Minute)))

	if n, err := st.PruneWorkflowExecutions(ctx, workflowTestBase, 10); err != nil || n != 0 {
		t.Fatalf("Prune before every finish = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := st.PruneWorkflowExecutions(ctx, time.Time{}, 10); err == nil {
		t.Error("Prune with a zero cutoff = nil error, want rejection")
	}
	if _, err := st.PruneWorkflowExecutions(ctx, workflowTestBase.Add(time.Hour), 0); err == nil {
		t.Error("Prune with a zero limit = nil error, want rejection")
	}

	// The cutoff lands exactly on t1's finish: t1 goes, t2 stays.
	n, err := st.PruneWorkflowExecutions(ctx, workflowTestBase.Add(time.Minute), 10)
	if err != nil || n != 1 {
		t.Fatalf("Prune at t1 finish = (%d, %v), want (1, nil)", n, err)
	}
	if _, ok, err := st.GetWorkflowExecution(ctx, t1.ID); err != nil || ok {
		t.Fatalf("Get(t1) after prune = (%v, %v), want a gone row", ok, err)
	}
	if steps := mustListSteps(t, st, t1.ID); len(steps) != 0 {
		t.Errorf("t1 step children survived the prune: %d rows", len(steps))
	}
	if events := workflowHistoryEvents(t, st, t1.ID); len(events) != 0 {
		t.Errorf("t1 history children survived the prune: %d rows", len(events))
	}
	if attempts, err := st.ListWorkflowTaskAttempts(ctx, t1.ID, 0, MaxWorkflowListLimit); err != nil || len(attempts) != 0 {
		t.Errorf("t1 attempt children = (%d, %v), want none", len(attempts), err)
	}
	if after := getWorkflowExecution(t, st, t2.ID); after.Status != WorkflowExecutionSucceeded {
		t.Errorf("t2 status after prune = %q, want succeeded", after.Status)
	}
	if steps := mustListSteps(t, st, t2.ID); len(steps) != 1 {
		t.Errorf("t2 step children = %d, want 1", len(steps))
	}
	if events := workflowHistoryEvents(t, st, t2.ID); len(events) != 7 {
		t.Errorf("t2 history children = %d, want 7", len(events))
	}
	for _, live := range []WorkflowExecution{livePending, liveReady} {
		if row := getWorkflowExecution(t, st, live.ID); row.ID != live.ID {
			t.Errorf("live execution %s was pruned", live.ID)
		}
	}

	if n, err := st.PruneWorkflowExecutions(ctx, workflowTestBase.Add(time.Minute), 10); err != nil || n != 0 {
		t.Fatalf("second Prune at the same cutoff = (%d, %v), want (0, nil)", n, err)
	}
	n, err = st.PruneWorkflowExecutions(ctx, workflowTestBase.Add(time.Hour), 1)
	if err != nil || n != 1 {
		t.Fatalf("Prune with limit 1 = (%d, %v), want (1, nil)", n, err)
	}
	if _, ok, err := st.GetWorkflowExecution(ctx, t2.ID); err != nil || ok {
		t.Fatalf("Get(t2) after the limited prune = (%v, %v), want a gone row", ok, err)
	}
	if n, err := st.PruneWorkflowExecutions(ctx, workflowTestBase.Add(time.Hour), 10); err != nil || n != 0 {
		t.Fatalf("final Prune = (%d, %v), want nothing terminal left", n, err)
	}
}

func workflowSummaryIDs(execs ...WorkflowExecution) []WorkflowExecutionSummary {
	out := make([]WorkflowExecutionSummary, 0, len(execs))
	for _, exec := range execs {
		out = append(out, WorkflowExecutionSummary{ID: exec.ID})
	}
	return out
}
