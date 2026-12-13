//go:build integration

// Terminal transition replay guarantees. A transition may only be acknowledged
// as a replay when the occurrence actually committed that decision. Terminal
// activity plus a matching current occurrence is not enough: deadline expiry
// and entering a fail/succeed step terminalize the current occurrence without a
// caller transition, and a stale claimant must not turn either into a readback.

package state

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"relay/internal/app"
)

type workflowTransitionSnapshot struct {
	execution WorkflowExecution
	steps     []WorkflowStepOccurrence
	attempts  []WorkflowTaskAttempt
	history   []WorkflowHistoryEvent
}

func snapshotWorkflowTransition(t *testing.T, st *State, id string) workflowTransitionSnapshot {
	t.Helper()
	return workflowTransitionSnapshot{
		execution: getWorkflowExecution(t, st, id),
		steps:     mustListSteps(t, st, id),
		attempts:  mustListAttempts(t, st, id),
		history:   workflowHistoryEvents(t, st, id),
	}
}

func requireWorkflowTransitionUnchanged(
	t *testing.T,
	before, after workflowTransitionSnapshot,
) {
	t.Helper()
	if !reflect.DeepEqual(before.execution, after.execution) {
		t.Errorf("execution mutated: before %+v after %+v",
			before.execution, after.execution)
	}
	if !reflect.DeepEqual(before.steps, after.steps) {
		t.Errorf("step occurrences mutated: before %+v after %+v",
			before.steps, after.steps)
	}
	if !reflect.DeepEqual(before.attempts, after.attempts) {
		t.Errorf("task attempts mutated: before %+v after %+v",
			before.attempts, after.attempts)
	}
	if !reflect.DeepEqual(before.history, after.history) {
		t.Errorf("history mutated: before %d events after %d",
			len(before.history), len(after.history))
	}
}

func workflowDefinitionWithoutCatch(name string) app.Workflow {
	def := workflowTestDefinition(name, 0)
	for i := range def.Steps {
		if def.Steps[i].Kind == app.WorkflowStepTask {
			def.Steps[i].Catch = ""
		}
	}
	return def
}

// TestWorkflowTerminalTransitionReplayUsesCommittedDecision replays the exact
// terminal transition that committed, after the execution is terminal and the
// presented claim token is stale, and proves it is a pure readback. A different
// terminal decision on the same occurrence is a committed mismatch.
func TestWorkflowTerminalTransitionReplayUsesCommittedDecision(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	exec, stepSequence := startWorkflowFirstAttempt(t, st,
		workflowDefinitionWithoutCatch("uncaught"), "store", "terminal-replay")
	fence := workflowFenceOf(exec)
	attempts := mustListAttempts(t, st, exec.ID)
	if len(attempts) != 1 {
		t.Fatalf("attempts after start = %d, want 1", len(attempts))
	}
	setClock(workflowTestBase.Add(3 * time.Second))
	if _, _, err := st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence: fence, AttemptSequence: attempts[0].Sequence,
		Error: "boom", Disposition: WorkflowTaskFailureExhausted,
	}); err != nil {
		t.Fatalf("FailWorkflowTaskAttempt: %v", err)
	}
	terminalAt := workflowTestBase.Add(4 * time.Second)
	setClock(terminalAt)
	terminal, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence,
		Terminal: WorkflowExecutionFailed, LastError: "boom",
	})
	if err != nil {
		t.Fatalf("terminal TransitionWorkflowStep: %v", err)
	}
	if terminal.Status != WorkflowExecutionFailed ||
		terminal.TerminalReason != WorkflowTerminalReasonTaskFailure {
		t.Fatalf("terminal execution = %q/%q, want FAILED/task_failure",
			terminal.Status, terminal.TerminalReason)
	}
	before := snapshotWorkflowTransition(t, st, exec.ID)

	// The committing claim token is stale now (terminalization advanced it).
	// The durable completion event proves the replay.
	setClock(terminalAt.Add(time.Second))
	replayed, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence,
		Terminal: WorkflowExecutionFailed, LastError: "boom",
	})
	if err != nil {
		t.Fatalf("committed terminal replay: %v", err)
	}
	if replayed.ID != exec.ID || !replayed.FinishedAt.Equal(terminalAt) {
		t.Errorf("terminal replay readback = %s/finished %v, want %s/%v",
			replayed.ID, replayed.FinishedAt, exec.ID, terminalAt)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, exec.ID))

	// A different explicit LastError is a different terminal decision even
	// though the status and occurrence match.
	setClock(terminalAt.Add(2 * time.Second))
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence,
		Terminal: WorkflowExecutionFailed, LastError: "different",
	}); !errors.Is(err, ErrWorkflowReplayMismatch) {
		t.Fatalf("conflicting LastError replay error = %v, want ErrWorkflowReplayMismatch", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, exec.ID))

	// An empty LastError resolves to the failed occurrence's recorded error,
	// which is the committed message, so this is the same durable decision.
	setClock(terminalAt.Add(3 * time.Second))
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence,
		Terminal: WorkflowExecutionFailed,
	}); err != nil {
		t.Fatalf("empty-LastError terminal replay: %v", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, exec.ID))

	// A different terminal decision was never committed for this occurrence.
	setClock(terminalAt.Add(4 * time.Second))
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence,
		Terminal: WorkflowExecutionCancelled,
	}); !errors.Is(err, ErrWorkflowReplayMismatch) {
		t.Fatalf("conflicting terminal replay error = %v, want ErrWorkflowReplayMismatch", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, exec.ID))
}

// TestWorkflowAutoTerminalizedStepRejectsTransitionReplay proves a fail step's
// activation terminalizes the execution without a transition on that
// occurrence. The transition that entered the fail step is replay-safe, but a
// terminal decision on the auto-terminalized occurrence is not a replay, even
// when the presented token matches the post-terminal row.
func TestWorkflowAutoTerminalizedStepRejectsTransitionReplay(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	exec, stepSequence := startWorkflowFirstAttempt(t, st,
		workflowTestDefinition("orders", 0), "store", "fail-step-replay")
	fence := workflowFenceOf(exec)
	attempts := mustListAttempts(t, st, exec.ID)
	setClock(workflowTestBase.Add(3 * time.Second))
	if _, _, err := st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence: fence, AttemptSequence: attempts[0].Sequence,
		Error: "boom", Disposition: WorkflowTaskFailureExhausted,
	}); err != nil {
		t.Fatalf("FailWorkflowTaskAttempt: %v", err)
	}
	setClock(workflowTestBase.Add(4 * time.Second))
	terminal, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence, Next: "reject",
	})
	if err != nil {
		t.Fatalf("load->reject: %v", err)
	}
	if terminal.Status != WorkflowExecutionFailed ||
		terminal.CurrentStep != "reject" ||
		terminal.TerminalReason != WorkflowTerminalReasonFailStep {
		t.Fatalf("terminal execution = %q/%q/%q, want FAILED/reject/fail_step",
			terminal.Status, terminal.CurrentStep, terminal.TerminalReason)
	}
	rejectSequence := terminal.CurrentStepSequence

	// The transition that entered the fail step committed and stays a readback.
	replayed, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence, Next: "reject",
	})
	if err != nil {
		t.Fatalf("committed load->reject replay: %v", err)
	}
	if replayed.CurrentStepSequence != rejectSequence {
		t.Fatalf("replay current occurrence = %d, want %d",
			replayed.CurrentStepSequence, rejectSequence)
	}
	before := snapshotWorkflowTransition(t, st, exec.ID)

	// The old authority cannot acknowledge a terminal decision on the fail
	// occurrence: no such transition ever committed.
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: rejectSequence,
		Terminal: WorkflowExecutionFailed,
	}); !errors.Is(err, ErrWorkflowFence) {
		t.Fatalf("stale terminal request on auto-terminalized step = %v, want ErrWorkflowFence", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, exec.ID))

	// Presenting the post-terminal token must not turn terminal status into a
	// replay either.
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: WorkflowFence{
			ExecutionID: exec.ID,
			ClaimToken:  terminal.Claim.Token,
		},
		StepSequence: rejectSequence,
		Terminal:     WorkflowExecutionFailed,
	}); !errors.Is(err, ErrWorkflowTerminal) {
		t.Fatalf("terminal request with matching token = %v, want ErrWorkflowTerminal", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, exec.ID))
}

// TestWorkflowAdvancedTransitionReplayAfterTerminal covers a succeed step's
// activation terminalizing the execution at its own occurrence. Replaying the
// committed switch transition that entered it remains a readback, while a
// terminal decision on the auto-terminalized succeed occurrence is rejected.
func TestWorkflowAdvancedTransitionReplayAfterTerminal(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "switcher", "succeed-step-replay",
			workflowSwitchDefinition("switcher")))
	setClock(workflowTestBase)
	if _, err := st.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	claimed := claimWorkflowTestExecution(t, st, pending.ID, "worker", "inc")
	fence := workflowFenceOf(claimed)
	setClock(workflowTestBase.Add(time.Second))
	_, occ, err := st.BeginWorkflowExecution(ctx, fence)
	if err != nil {
		t.Fatalf("BeginWorkflowExecution: %v", err)
	}
	setClock(workflowTestBase.Add(2 * time.Second))
	terminal, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: occ.Sequence,
		Next: "done", SwitchDefault: true,
	})
	if err != nil {
		t.Fatalf("route->done: %v", err)
	}
	if terminal.Status != WorkflowExecutionSucceeded ||
		terminal.CurrentStep != "done" {
		t.Fatalf("terminal execution = %q/%q, want SUCCEEDED/done",
			terminal.Status, terminal.CurrentStep)
	}
	doneSequence := terminal.CurrentStepSequence

	// The entering transition committed; replay it from its now-stale fence.
	replayed, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: occ.Sequence,
		Next: "done", SwitchDefault: true,
	})
	if err != nil {
		t.Fatalf("committed route->done replay: %v", err)
	}
	if replayed.CurrentStepSequence != doneSequence {
		t.Fatalf("replay current occurrence = %d, want %d",
			replayed.CurrentStepSequence, doneSequence)
	}
	before := snapshotWorkflowTransition(t, st, pending.ID)

	// The succeed occurrence terminalized by activation, not by a transition.
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: WorkflowFence{
			ExecutionID: pending.ID,
			ClaimToken:  terminal.Claim.Token,
		},
		StepSequence: doneSequence,
		Terminal:     WorkflowExecutionSucceeded,
	}); !errors.Is(err, ErrWorkflowTerminal) {
		t.Fatalf("terminal request on auto-terminalized succeed step = %v, want ErrWorkflowTerminal", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, pending.ID))
}

// TestWorkflowDeadlineTerminalizationRejectsTransitionReplay proves deadline
// expiry marks the current occurrence and terminalizes the execution without
// committing the caller's transition. Neither stale nor post-terminal authority
// may read that back as a requested terminal decision.
func TestWorkflowDeadlineTerminalizationRejectsTransitionReplay(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "deadline-transition-replay",
			workflowTestDefinition("orders", 1)))
	if _, err := st.db.ExecContext(ctx,
		`UPDATE workflow_executions SET deadline = $2 WHERE id = $1`,
		pending.ID, workflowTestBase.Add(time.Minute)); err != nil {
		t.Fatalf("seed deadline: %v", err)
	}
	setClock(workflowTestBase)
	if _, err := st.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	claimed := claimWorkflowTestExecution(t, st, pending.ID, "worker", "inc")
	fence := workflowFenceOf(claimed)
	setClock(workflowTestBase.Add(time.Second))
	_, occ, err := st.BeginWorkflowExecution(ctx, fence)
	if err != nil {
		t.Fatalf("BeginWorkflowExecution: %v", err)
	}
	setClock(workflowTestBase.Add(2 * time.Second))
	if _, _, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: fence, StepSequence: occ.Sequence,
	}); err != nil {
		t.Fatalf("StartWorkflowTaskAttempt: %v", err)
	}
	attempts := mustListAttempts(t, st, pending.ID)
	setClock(workflowTestBase.Add(2 * time.Minute))
	terminal, _, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence: fence, AttemptSequence: attempts[0].Sequence,
		Result: "null",
	})
	if !errors.Is(err, ErrWorkflowDeadline) {
		t.Fatalf("late settlement error = %v, want ErrWorkflowDeadline", err)
	}
	if terminal.Status != WorkflowExecutionTimedOut {
		t.Fatalf("terminal status = %q, want TIMED_OUT", terminal.Status)
	}
	before := snapshotWorkflowTransition(t, st, pending.ID)

	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: occ.Sequence,
		Terminal: WorkflowExecutionFailed,
	}); !errors.Is(err, ErrWorkflowFence) {
		t.Fatalf("stale terminal request after deadline = %v, want ErrWorkflowFence", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, pending.ID))

	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: WorkflowFence{
			ExecutionID: pending.ID,
			ClaimToken:  terminal.Claim.Token,
		},
		StepSequence: occ.Sequence,
		Terminal:     WorkflowExecutionFailed,
	}); !errors.Is(err, ErrWorkflowTerminal) {
		t.Fatalf("terminal request with matching token after deadline = %v, want ErrWorkflowTerminal", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, pending.ID))
}

// TestWorkflowObsoleteOccurrenceRejectsTerminalReplay covers an occurrence that
// is no longer current after a later wait deadline. Its committed next decision
// replays, but a terminal decision on that obsolete occurrence is a committed
// mismatch and must not be acknowledged from the execution's terminal status.
func TestWorkflowObsoleteOccurrenceRejectsTerminalReplay(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	exec, loadSequence := startWorkflowFirstAttempt(t, st,
		workflowTestDefinition("orders", 0), "store", "obsolete-replay")
	attempts := mustListAttempts(t, st, exec.ID)
	setClock(workflowTestBase.Add(3 * time.Second))
	if _, _, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence: workflowFenceOf(exec), AttemptSequence: attempts[0].Sequence,
		Result: "null",
	}); err != nil {
		t.Fatalf("CompleteWorkflowTaskAttempt: %v", err)
	}
	setClock(workflowTestBase.Add(4 * time.Second))
	route, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: workflowFenceOf(exec), StepSequence: loadSequence, Next: "route",
	})
	if err != nil {
		t.Fatalf("load->route: %v", err)
	}
	routeClaim := claimWorkflowTestExecution(t, st, exec.ID, "worker2", "inc2")
	setClock(workflowTestBase.Add(5 * time.Second))
	waiting, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence:        workflowFenceOf(routeClaim),
		StepSequence: route.CurrentStepSequence,
		Next:         "nap", SwitchCase: 0,
	})
	if err != nil {
		t.Fatalf("route->nap: %v", err)
	}
	if waiting.Activity != WorkflowActivityWaiting {
		t.Fatalf("route->nap activity = %q, want waiting", waiting.Activity)
	}
	if _, err := st.db.ExecContext(ctx,
		`UPDATE workflow_executions SET deadline = $2 WHERE id = $1`,
		exec.ID, workflowTestBase.Add(6*time.Second)); err != nil {
		t.Fatalf("seed deadline: %v", err)
	}
	setClock(workflowTestBase.Add(7 * time.Second))
	if n, err := st.ExpireWorkflowDeadlines(ctx, 10); err != nil || n != 1 {
		t.Fatalf("ExpireWorkflowDeadlines = (%d, %v), want (1, nil)", n, err)
	}
	terminal := getWorkflowExecution(t, st, exec.ID)
	if terminal.Status != WorkflowExecutionTimedOut ||
		terminal.CurrentStepSequence == loadSequence {
		t.Fatalf("terminal execution = %q at %d, want TIMED_OUT after %d",
			terminal.Status, terminal.CurrentStepSequence, loadSequence)
	}
	before := snapshotWorkflowTransition(t, st, exec.ID)

	// The obsolete occurrence committed its next decision, not a terminal one.
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: WorkflowFence{
			ExecutionID: exec.ID,
			ClaimToken:  terminal.Claim.Token,
		},
		StepSequence: loadSequence,
		Terminal:     WorkflowExecutionFailed,
	}); !errors.Is(err, ErrWorkflowReplayMismatch) {
		t.Fatalf("terminal request on obsolete occurrence = %v, want ErrWorkflowReplayMismatch", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, exec.ID))
}

// TestWorkflowExpiredAuthorityCannotAcknowledgeTransition keeps the typed
// expired-lease result: an expired claimant presenting a terminal decision that
// never committed is rejected before any replay readback.
func TestWorkflowExpiredAuthorityCannotAcknowledgeTransition(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	exec, stepSequence := startWorkflowFirstAttempt(t, st,
		workflowDefinitionWithoutCatch("uncaught"), "store", "expired-replay")
	fence := workflowFenceOf(exec)
	attempts := mustListAttempts(t, st, exec.ID)
	setClock(workflowTestBase.Add(3 * time.Second))
	if _, _, err := st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence: fence, AttemptSequence: attempts[0].Sequence,
		Error: "boom", Disposition: WorkflowTaskFailureExhausted,
	}); err != nil {
		t.Fatalf("FailWorkflowTaskAttempt: %v", err)
	}
	before := snapshotWorkflowTransition(t, st, exec.ID)

	setClock(exec.Claim.LeaseUntil.Add(time.Second))
	if _, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: stepSequence,
		Terminal: WorkflowExecutionFailed,
	}); !errors.Is(err, ErrWorkflowClaimExpired) {
		t.Fatalf("expired terminal request = %v, want ErrWorkflowClaimExpired", err)
	}
	requireWorkflowTransitionUnchanged(t, before, snapshotWorkflowTransition(t, st, exec.ID))
}
