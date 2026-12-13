//go:build integration

package state

import (
	"context"
	"errors"
	"testing"
	"time"

	"relay/internal/retry"
)

const workflowDefaultAttemptFailure = "workflow task attempt failed"

func TestWorkflowExecutionLifecycleAndInspection(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	setClock := installWorkflowClock(workflowTestBase, st)
	def := workflowTestDefinition("orders", 0)

	in := newWorkflowCreate("store", "orders", "lifecycle-1", def)
	in.Input = `{"z":1,"a":2}`
	pending := createWorkflowTestExecution(t, st, in)
	if pending.Status != WorkflowExecutionRunning || pending.Activity != WorkflowActivityPending {
		t.Fatalf("created status/activity = %q/%q", pending.Status, pending.Activity)
	}
	if pending.StepEntryCount != 1 || pending.CurrentStep != "load" {
		t.Fatalf("created step = %q/count %d, want load/1",
			pending.CurrentStep, pending.StepEntryCount)
	}
	setClock(workflowTestBase)
	if _, err := st.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	unpublished, err := st.ClaimWorkflowExecutions(ctx, WorkflowClaimRequest{
		Owner: "worker", Instance: "inc", PublicationGeneration: 1, Limit: 1,
	})
	if err != nil {
		t.Fatalf("claim unpublished: %v", err)
	}
	if len(unpublished) != 0 {
		t.Fatalf("task claim before publication = %d, want 0", len(unpublished))
	}
	claimed := claimWorkflowTestExecution(t, st, pending.ID, "worker", "inc")
	fence := workflowFenceOf(claimed)

	setClock(workflowTestBase.Add(time.Second))
	_, occ, err := st.BeginWorkflowExecution(ctx, fence)
	if err != nil {
		t.Fatalf("BeginWorkflowExecution: %v", err)
	}
	if occ.Input != in.Input {
		t.Fatalf("occurrence input = %q, want %q", occ.Input, in.Input)
	}
	setClock(workflowTestBase.Add(2 * time.Second))
	_, attempt, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: fence, StepSequence: occ.Sequence,
		Metadata: WorkflowTaskAttemptMetadata{
			WorkerID: "worker", NodeID: "node-a", Runtime: "python3.14",
			TraceID: "trace-1",
		},
	})
	if err != nil {
		t.Fatalf("StartWorkflowTaskAttempt: %v", err)
	}
	result := `{"z":1,"z":2,"n":123456789012345678901234567890,"nul":"\u0000"}`
	setClock(workflowTestBase.Add(3 * time.Second))
	_, completed, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence: fence, AttemptSequence: attempt.Sequence,
		Result: result,
	})
	if err != nil {
		t.Fatalf("CompleteWorkflowTaskAttempt: %v", err)
	}
	if !completed.HasResult || completed.Result != result || completed.Duration != time.Second {
		t.Fatalf("completed attempt = %+v", completed)
	}
	steps := mustListSteps(t, st, pending.ID)
	if steps[0].HasOutput != true || steps[0].Output != result {
		t.Fatalf("step output = %+v", steps[0])
	}
	if steps[0].Input != in.Input {
		t.Fatalf("step input changed = %q", steps[0].Input)
	}

	setClock(workflowTestBase.Add(4 * time.Second))
	exec, err := st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: fence, StepSequence: occ.Sequence, Next: "route", SwitchCase: 0,
	})
	if err != nil {
		t.Fatalf("TransitionWorkflowStep(load->route): %v", err)
	}
	if exec.Activity != WorkflowActivityReady || exec.CurrentStep != "route" {
		t.Fatalf("route = %q/%q, want ready/route", exec.Activity, exec.CurrentStep)
	}
	routeClaim := claimWorkflowTestExecution(t, st, pending.ID, "worker", "inc")
	routeFence := workflowFenceOf(routeClaim)
	setClock(workflowTestBase.Add(5 * time.Second))
	exec, err = st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: routeFence, StepSequence: exec.CurrentStepSequence, Next: "nap",
		SwitchCase: 0,
	})
	if err != nil {
		t.Fatalf("TransitionWorkflowStep(route->nap): %v", err)
	}
	if exec.Status != WorkflowExecutionWaiting || exec.Activity != WorkflowActivityWaiting {
		t.Fatalf("wait status/activity = %q/%q", exec.Status, exec.Activity)
	}
	waitUntil := exec.EligibleAt
	steps = mustListSteps(t, st, pending.ID)
	route := steps[1]
	if route.SelectedCase != 0 || route.SelectedDefault || route.SelectedBranch != "nap" {
		t.Fatalf("switch selection = %+v", route)
	}

	due, ok, err := st.NextWorkflowActivityAt(ctx)
	if err != nil || !ok {
		t.Fatalf("NextWorkflowActivityAt = %v/%v", due, err)
	}
	if due.After(waitUntil) {
		t.Fatalf("next activity = %v, want at or before wait %v", due, waitUntil)
	}
	setClock(waitUntil)
	reclaimed := claimWorkflowTestExecution(t, st, pending.ID, "worker2", "inc2")
	setClock(waitUntil)
	exec, err = st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: workflowFenceOf(reclaimed), StepSequence: exec.CurrentStepSequence, Next: "done",
	})
	if err != nil {
		t.Fatalf("TransitionWorkflowStep(nap->done): %v", err)
	}
	if exec.Status != WorkflowExecutionSucceeded || exec.Activity != WorkflowActivitySucceeded {
		t.Fatalf("terminal = %q/%q", exec.Status, exec.Activity)
	}
	if exec.TerminalReason != WorkflowTerminalReasonSucceeded {
		t.Fatalf("terminal reason = %q, want %q", exec.TerminalReason, WorkflowTerminalReasonSucceeded)
	}
}

func TestWorkflowExecutionRetryDispositionAndLeaseExpiry(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	setClock := installWorkflowClock(workflowTestBase, st)
	def := workflowTestDefinition("orders", 1)

	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "retry-1", def))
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
	_, attempt, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: fence, StepSequence: occ.Sequence,
	})
	if err != nil {
		t.Fatalf("StartWorkflowTaskAttempt: %v", err)
	}
	failureAt := workflowTestBase.Add(3 * time.Second)
	setClock(failureAt)
	exec, _, err := st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence: fence, AttemptSequence: attempt.Sequence,
		Error: "boom", Disposition: WorkflowTaskFailureRetry,
	})
	if err != nil {
		t.Fatalf("FailWorkflowTaskAttempt(retry): %v", err)
	}
	wantRetry := failureAt.Add(retry.Backoff(attempt.Attempt))
	if exec.Activity != WorkflowActivityRetrying || !exec.EligibleAt.Equal(wantRetry) {
		t.Fatalf("retry = %q at %v, want retrying at %v",
			exec.Activity, exec.EligibleAt, wantRetry)
	}

	setClock(wantRetry)
	reclaimed := claimWorkflowTestExecution(t, st, pending.ID, "worker2", "inc2")
	reclaimFence := workflowFenceOf(reclaimed)
	setClock(wantRetry)
	_, attempt2, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: reclaimFence, StepSequence: occ.Sequence,
	})
	if err != nil {
		t.Fatalf("StartWorkflowTaskAttempt(2): %v", err)
	}

	expiredAt := reclaimed.Claim.LeaseUntil.Add(time.Second)
	setClock(expiredAt)
	if _, _, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence: reclaimFence, AttemptSequence: attempt2.Sequence,
		Result: "null",
	}); !errors.Is(err, ErrWorkflowClaimExpired) {
		t.Fatalf("expired settlement error = %v, want ErrWorkflowClaimExpired", err)
	}

	// The expired lease abandons the physical attempt without consuming the
	// remaining definitive-failure budget, so the occurrence stays retrying.
	reclaimed = claimWorkflowTestExecution(t, st, pending.ID, "worker3", "inc3")
	reclaimFence = workflowFenceOf(reclaimed)
	stepsAfterRecovery := mustListSteps(t, st, pending.ID)
	if stepsAfterRecovery[0].Status != WorkflowStepRetrying {
		t.Fatalf("recovered attempt step = %q, want retrying",
			stepsAfterRecovery[0].Status)
	}
	if stepsAfterRecovery[0].FailureCount != 1 {
		t.Fatalf("recovered failure count = %d, want 1 (only the definitive failure)",
			stepsAfterRecovery[0].FailureCount)
	}
	attempts := mustListAttempts(t, st, pending.ID)
	if len(attempts) != 2 || attempts[1].Status != WorkflowTaskAttemptAbandoned {
		t.Fatalf("attempts after recovery = %+v, want attempt 2 abandoned", attempts)
	}
	_, attempt3, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: reclaimFence, StepSequence: occ.Sequence,
	})
	if err != nil {
		t.Fatalf("StartWorkflowTaskAttempt(3): %v", err)
	}
	setClock(expiredAt.Add(time.Second))
	if _, _, err := st.FailWorkflowTaskAttempt(ctx, WorkflowTaskAttemptFailure{
		Fence: reclaimFence, AttemptSequence: attempt3.Sequence,
		Error: "boom", Disposition: WorkflowTaskFailureExhausted,
	}); err != nil {
		t.Fatalf("FailWorkflowTaskAttempt(exhausted): %v", err)
	}
	setClock(expiredAt.Add(2 * time.Second))
	exec, err = st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: reclaimFence, StepSequence: occ.Sequence, Next: "reject",
	})
	if err != nil {
		t.Fatalf("catch transition: %v", err)
	}
	if exec.Status != WorkflowExecutionFailed || exec.CurrentStep != "reject" {
		t.Fatalf("catch = %q/%q", exec.Status, exec.CurrentStep)
	}
	if exec.TerminalReason != WorkflowTerminalReasonFailStep {
		t.Fatalf("catch terminal reason = %q, want %q", exec.TerminalReason, WorkflowTerminalReasonFailStep)
	}
}

func TestWorkflowDeadlineHistoryCapAndStepLimit(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	setClock := installWorkflowClock(workflowTestBase, st)

	deadlineIn := newWorkflowCreate("store", "orders", "deadline-1",
		workflowTestDefinition("orders", 0))
	deadline := createWorkflowTestExecution(t, st, deadlineIn)
	if _, err := st.db.ExecContext(ctx,
		`UPDATE workflow_executions SET deadline = $2 WHERE id = $1`,
		deadline.ID, workflowTestBase.Add(time.Minute)); err != nil {
		t.Fatalf("seed deadline: %v", err)
	}
	setClock(workflowTestBase)
	if _, err := st.MarkWorkflowExecutionReady(ctx, deadline.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	claimed := claimWorkflowTestExecution(t, st, deadline.ID, "worker", "inc")
	fence := workflowFenceOf(claimed)
	setClock(workflowTestBase.Add(time.Second))
	_, occ, err := st.BeginWorkflowExecution(ctx, fence)
	if err != nil {
		t.Fatalf("BeginWorkflowExecution: %v", err)
	}
	setClock(workflowTestBase.Add(2 * time.Second))
	_, attempt, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: fence, StepSequence: occ.Sequence,
	})
	if err != nil {
		t.Fatalf("StartWorkflowTaskAttempt: %v", err)
	}
	setClock(workflowTestBase.Add(2 * time.Minute))
	exec, _, err := st.CompleteWorkflowTaskAttempt(ctx, WorkflowTaskAttemptSuccess{
		Fence: fence, AttemptSequence: attempt.Sequence,
		Result: "null",
	})
	if !errors.Is(err, ErrWorkflowDeadline) {
		t.Fatalf("late settlement = %v, want ErrWorkflowDeadline", err)
	}
	if exec.Status != WorkflowExecutionTimedOut || exec.Activity != WorkflowActivityTimedOut {
		t.Fatalf("deadline status/activity = %q/%q", exec.Status, exec.Activity)
	}
	if exec.TerminalReason != WorkflowTerminalReasonDeadline {
		t.Fatalf("deadline reason = %q, want %q", exec.TerminalReason, WorkflowTerminalReasonDeadline)
	}
	events := workflowHistoryEvents(t, st, exec.ID)
	if events[len(events)-1].Event != WorkflowHistoryExecutionTimedOut {
		t.Fatalf("last event = %+v", events[len(events)-1])
	}

	stepIn := newWorkflowCreate("store", "switcher", "step-limit-1",
		workflowSwitchDefinition("switcher"))
	stepExec := createWorkflowTestExecution(t, st, stepIn)
	setClock(workflowTestBase)
	if _, err := st.MarkWorkflowExecutionReady(ctx, stepExec.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	stepClaim := claimWorkflowTestExecution(t, st, stepExec.ID, "worker", "inc")
	stepFence := workflowFenceOf(stepClaim)
	setClock(workflowTestBase.Add(time.Second))
	_, stepOcc, err := st.BeginWorkflowExecution(ctx, stepFence)
	if err != nil {
		t.Fatalf("BeginWorkflowExecution: %v", err)
	}
	if _, err := st.db.ExecContext(ctx,
		`UPDATE workflow_executions SET step_entry_count = $2 WHERE id = $1`,
		stepExec.ID, MaxWorkflowStepEntries); err != nil {
		t.Fatalf("seed step limit: %v", err)
	}
	setClock(workflowTestBase.Add(2 * time.Second))
	stepExec, err = st.TransitionWorkflowStep(ctx, WorkflowStepTransition{
		Fence: stepFence, StepSequence: stepOcc.Sequence, Next: "done", SwitchDefault: true,
	})
	if !errors.Is(err, ErrWorkflowStepLimit) {
		t.Fatalf("step limit error = %v, want ErrWorkflowStepLimit", err)
	}
	if stepExec.Status != WorkflowExecutionFailed {
		t.Fatalf("step limit status = %q", stepExec.Status)
	}
	if stepExec.TerminalReason != WorkflowTerminalReasonStepEntryLimit {
		t.Fatalf("step limit reason = %q, want %q", stepExec.TerminalReason, WorkflowTerminalReasonStepEntryLimit)
	}
}

func TestWorkflowPublicationClaimOutcomeAndRecovery(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	setClock := installWorkflowClock(workflowTestBase, st)

	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "publish-1", workflowSucceedDefinition("orders")))
	setClock(workflowTestBase)
	if _, err := st.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	claims, err := st.ClaimWorkflowPublications(ctx, WorkflowPublicationRequest{
		Owner: "publisher", Instance: "pub-1", Limit: 1,
	})
	if err != nil || len(claims) != 1 {
		t.Fatalf("ClaimWorkflowPublications = %d/%v", len(claims), err)
	}
	claim := claims[0]
	setClock(workflowTestBase.Add(time.Second))
	if _, err := st.RecordWorkflowPublication(ctx, claim, WorkflowPublicationRetry); err != nil {
		t.Fatalf("RecordWorkflowPublication(retry): %v", err)
	}
	setClock(workflowTestBase.Add(2 * time.Second))
	claims, err = st.ClaimWorkflowPublications(ctx, WorkflowPublicationRequest{
		Owner: "publisher", Instance: "pub-1", Limit: 1,
	})
	if err != nil || len(claims) != 1 {
		t.Fatalf("reclaim publication = %d/%v", len(claims), err)
	}
	claim = claims[0]
	setClock(workflowTestBase.Add(3 * time.Second))
	conf, err := st.RecordWorkflowPublication(ctx, claim, WorkflowPublicationConfirmed)
	if err != nil {
		t.Fatalf("RecordWorkflowPublication(confirmed): %v", err)
	}
	if conf.Publication.State != WorkflowPublicationPublished ||
		conf.Publication.PublishedAt.IsZero() {
		t.Fatalf("published = %+v", conf.Publication)
	}
	setClock(workflowTestBase.Add(4 * time.Second))
	replayed, err := st.RecordWorkflowPublication(ctx, claim, WorkflowPublicationConfirmed)
	if err != nil {
		t.Fatalf("duplicate confirmation = %v, want a readback", err)
	}
	if replayed.Publication.State != WorkflowPublicationPublished {
		t.Fatalf("duplicate confirmation state = %q, want published",
			replayed.Publication.State)
	}
	setClock(workflowTestBase.Add(5 * time.Second))
	if _, err := st.ClaimWorkflowExecutions(ctx, WorkflowClaimRequest{
		Owner: "worker", Instance: "inc", PublicationGeneration: 1, Limit: 1,
	}); err != nil {
		t.Fatalf("task claim after publication: %v", err)
	}
}
