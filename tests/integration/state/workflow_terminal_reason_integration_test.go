//go:build integration

package state_test

import (
	"context"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/state"
)

// TestWorkflowUnhandledTaskFailureTerminalReason distinguishes a definitive
// task failure that has no catch from an explicit fail step: the former
// terminalizes through TransitionWorkflowStep with TaskFailure, while the fail
// step path records FailStep.
func TestWorkflowUnhandledTaskFailureTerminalReason(t *testing.T) {
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()

	def := app.Workflow{
		Name:    "uncaught",
		Start:   "load",
		Timeout: 6 * time.Hour,
		Steps: []app.WorkflowStep{
			{Name: "done", Kind: app.WorkflowStepSucceed},
			{
				Name:    "load",
				Kind:    app.WorkflowStepTask,
				Task:    "handlers.load",
				Timeout: 30 * time.Second,
				Retries: 0,
				Next:    "done",
			},
		},
	}
	exec, stepSequence := startWorkflowFirstAttempt(t, st, def, "store", "uncaught-1")
	fence := workflowFenceOf(exec)
	attempts := mustListAttempts(t, st, exec.ID)
	if len(attempts) != 1 {
		t.Fatalf("attempts = %d, want 1", len(attempts))
	}

	failed, _, err := st.FailWorkflowTaskAttempt(ctx, state.WorkflowTaskAttemptFailure{
		Fence: fence, AttemptSequence: attempts[0].Sequence,
		Error: "boom", Disposition: state.WorkflowTaskFailureExhausted,
	})
	if err != nil {
		t.Fatalf("FailWorkflowTaskAttempt: %v", err)
	}
	if failed.Status != state.WorkflowExecutionRunning {
		t.Fatalf("execution status after exhausted task = %q, want running", failed.Status)
	}
	terminal, err := st.TransitionWorkflowStep(ctx, state.WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence,
		Terminal: state.WorkflowExecutionFailed, LastError: "boom",
	})
	if err != nil {
		t.Fatalf("TransitionWorkflowStep(terminal failed): %v", err)
	}
	if terminal.Status != state.WorkflowExecutionFailed {
		t.Fatalf("terminal status = %q, want failed", terminal.Status)
	}
	if terminal.TerminalReason != state.WorkflowTerminalReasonTaskFailure {
		t.Fatalf("terminal reason = %q, want %q",
			terminal.TerminalReason, state.WorkflowTerminalReasonTaskFailure)
	}
}
