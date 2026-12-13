//go:build integration

// Settlement replay guarantees of the workflow store: one successful task
// attempt has exactly one durable settled outcome. A replay of the identical
// success returns the committed attempt as a readback without writing
// anything, and a conflicting replay (different result or a failure over a
// success) is rejected. Result-boundary validation lives in
// tests/integration/state.

package state

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestWorkflowDuplicateSettlementReplayRejected settles one attempt exactly
// once: the identical replay reads back the committed outcome, a conflicting
// result or a cross-outcome failure replay is rejected, and the stored
// outcome, child rows, execution stamps, and history stay as first recorded.
func TestWorkflowDuplicateSettlementReplayRejected(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()
	def := workflowTestDefinition("orders", 2)

	exec, _ := startWorkflowFirstAttempt(t, st, def, "store", "settle-replay")
	fence := workflowFenceOf(exec)
	started := mustListAttempts(t, st, exec.ID)
	if len(started) != 1 {
		t.Fatalf("attempts after start = %d, want 1", len(started))
	}
	attemptSequence := started[0].Sequence

	settleAt := workflowTestBase.Add(3 * time.Second)
	setClock(settleAt)
	const firstResult = `{"ok":true,"n":1}`
	_, settled, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence:           fence,
		AttemptSequence: attemptSequence,
		Result:          firstResult,
	})
	if err != nil {
		t.Fatalf("CompleteWorkflowTaskAttempt: %v", err)
	}
	if settled.Status != WorkflowTaskAttemptSucceeded || settled.Result != firstResult {
		t.Fatalf("settled attempt = %+v, want succeeded with the exact result", settled)
	}
	settledEvents := workflowHistoryEvents(t, st, exec.ID)
	succeededEvents := 0
	for _, event := range settledEvents {
		if event.Event == WorkflowHistoryAttemptSucceeded {
			succeededEvents++
		}
	}
	if succeededEvents != 1 {
		t.Fatalf("attempt_succeeded events after settlement = %d, want 1", succeededEvents)
	}

	// When: the identical settlement is replayed after commit.
	setClock(settleAt.Add(time.Second))
	readback, replayed, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence:           fence,
		AttemptSequence: attemptSequence,
		Result:          firstResult,
	})
	// Then: the replay returns the committed outcome without writing.
	if err != nil {
		t.Fatalf("identical settlement replay: %v", err)
	}
	if replayed.Sequence != attemptSequence ||
		replayed.Status != WorkflowTaskAttemptSucceeded ||
		replayed.Result != firstResult || !replayed.FinishedAt.Equal(settleAt) {
		t.Errorf("replay readback = %+v, want the committed outcome unchanged", replayed)
	}
	if readback.ID != exec.ID || readback.Activity != WorkflowActivityRunning {
		t.Errorf("replay execution readback = %s/%q, want the live row",
			readback.ID, readback.Activity)
	}
	if events := workflowHistoryEvents(t, st, exec.ID); len(events) != len(settledEvents) {
		t.Errorf("history after the identical replay = %d events, want %d (replays write nothing)",
			len(events), len(settledEvents))
	}

	// When: a conflicting result replays over the committed success, and a
	// failure replays over it as well.
	setClock(settleAt.Add(2 * time.Second))
	_, _, err = st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence:           fence,
		AttemptSequence: attemptSequence,
		Result:          `{"ok":false}`,
	})
	// Then: both conflicting replays are rejected without touching the row.
	if !errors.Is(err, ErrWorkflowReplayMismatch) {
		t.Errorf("conflicting settlement replay error = %v, want ErrWorkflowReplayMismatch", err)
	}
	setClock(settleAt.Add(3 * time.Second))
	_, _, err = st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence:           fence,
		AttemptSequence: attemptSequence,
		Error:           "late failure",
		Disposition:     WorkflowTaskFailureExhausted,
	})
	if !errors.Is(err, ErrWorkflowReplayMismatch) {
		t.Errorf("cross-outcome replay error = %v, want ErrWorkflowReplayMismatch", err)
	}

	// Then: the single settled outcome and its history are unchanged.
	attempts := mustListAttempts(t, st, exec.ID)
	if len(attempts) != 1 {
		t.Fatalf("attempts after replays = %d, want 1", len(attempts))
	}
	after := attempts[0]
	if after.Status != WorkflowTaskAttemptSucceeded || after.Result != firstResult ||
		!after.FinishedAt.Equal(settleAt) || after.Error != "" {
		t.Errorf("settled attempt after replays = %+v, want the first outcome intact", after)
	}
	if outcome := workflowAttemptMetadata(t, after)["outcome"]; outcome !=
		WorkflowTaskAttemptOutcomeSucceeded {
		t.Errorf("settled outcome query = %v, want %q",
			outcome, WorkflowTaskAttemptOutcomeSucceeded)
	}
	steps := mustListSteps(t, st, exec.ID)
	if len(steps) != 1 || steps[0].Status != WorkflowStepSucceeded ||
		steps[0].Output != firstResult || !steps[0].CompletedAt.Equal(settleAt) {
		t.Errorf("occurrence after replays = %+v, want the settled output intact", steps)
	}
	events := workflowHistoryEvents(t, st, exec.ID)
	if len(events) != len(settledEvents) {
		t.Errorf("history after replays = %d events, want the settled %d: replays write nothing",
			len(events), len(settledEvents))
	}
	current := getWorkflowExecution(t, st, exec.ID)
	if !current.UpdatedAt.Equal(settleAt) || current.LastError != "" ||
		current.Activity != WorkflowActivityRunning {
		t.Errorf("execution after replays = updated %v/error %q/activity %q, want untouched",
			current.UpdatedAt, current.LastError, current.Activity)
	}
}
