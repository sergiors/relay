//go:build integration

// Result-boundary guarantees of successful settlement: a succeeded task
// attempt requires valid nonempty JSON at the API boundary, every rejection
// writes nothing (attempt, occurrence, and history stay untouched), and the
// same attempt settles normally once the result is valid JSON.

package state_test

import (
	"context"
	"strings"
	"testing"

	"relay/internal/state"
)

// TestWorkflowTaskAttemptInvalidResultRejected proves invalid or empty result
// text is refused at the result boundary before any transaction writes: the
// attempt stays running without a result, the occurrence stays running, no
// history was appended, and a later valid result still settles the attempt.
func TestWorkflowTaskAttemptInvalidResultRejected(t *testing.T) {
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	def := workflowTestDefinition("orders", 2)

	exec, _ := startWorkflowFirstAttempt(t, st, def, "store", "invalid-result")
	fence := workflowFenceOf(exec)
	started := mustListAttempts(t, st, exec.ID)
	if len(started) != 1 {
		t.Fatalf("attempts after start = %d, want 1", len(started))
	}
	attemptSequence := started[0].Sequence
	eventsBefore := workflowHistoryEvents(t, st, exec.ID)

	badResults := []struct {
		json string
		want string
	}{
		{`{"broken":`, "not valid JSON"},
		{`"unterminated`, "not valid JSON"},
		{`[1,2`, "not valid JSON"},
		{``, "required"},
		{`   `, "not valid JSON"},
	}
	for i, bad := range badResults {
		_, _, err := st.CompleteWorkflowTaskAttempt(ctx, state.WorkflowTaskAttemptSuccess{
			Fence:           fence,
			AttemptSequence: attemptSequence,
			Result:          bad.json,
		})
		if err == nil {
			t.Fatalf("result %d (%q) accepted, want rejection", i, bad.json)
		}
		if !strings.Contains(err.Error(), bad.want) {
			t.Errorf("result %d error = %v, want a %q rejection", i, err, bad.want)
		}
	}

	// A rejected result writes nothing: the attempt is still running and no
	// history was appended.
	attempts := mustListAttempts(t, st, exec.ID)
	if len(attempts) != 1 || attempts[0].Status != state.WorkflowTaskAttemptRunning ||
		attempts[0].HasResult {
		t.Fatalf("attempt after rejections = %+v, want one running attempt without a result",
			attempts)
	}
	steps := mustListSteps(t, st, exec.ID)
	if len(steps) != 1 || steps[0].Status != state.WorkflowStepRunning {
		t.Fatalf("occurrence after rejections = %+v, want the running step", steps)
	}
	if events := workflowHistoryEvents(t, st, exec.ID); len(events) != len(eventsBefore) {
		t.Fatalf("history after rejections = %d events, want %d",
			len(events), len(eventsBefore))
	}

	// The same attempt settles normally once the result is valid JSON.
	const validResult = `{"ok":true}`
	if _, _, err := st.CompleteWorkflowTaskAttempt(ctx, state.WorkflowTaskAttemptSuccess{
		Fence:           fence,
		AttemptSequence: attemptSequence,
		Result:          validResult,
	}); err != nil {
		t.Fatalf("valid CompleteWorkflowTaskAttempt after rejections: %v", err)
	}
	attempts = mustListAttempts(t, st, exec.ID)
	if len(attempts) != 1 || !attempts[0].HasResult ||
		attempts[0].Result != validResult {
		t.Errorf("settled attempt = %+v, want the valid result stored", attempts)
	}
}
