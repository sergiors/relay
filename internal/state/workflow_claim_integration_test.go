//go:build integration

// Claim-side guarantees of the workflow store against real PostgreSQL row
// locking: lease gating, fencing-token advancement, stale-claimant rejection,
// expired-lease recovery of in-flight attempts, and disjoint concurrent
// claims across independent connections.

package state

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// TestWorkflowExecutionClaimLeaseAndFencing walks one execution through two
// claimants: an active lease is exclusive, renewal keeps the fence, an
// expired lease is reclaimable with an advanced fencing token, the
// superseded claimant is rejected on every mutation, release parks the row
// without ending it, and the next claim fences the released claimant.
func TestWorkflowExecutionClaimLeaseAndFencing(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()

	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "claim-1",
			workflowTestDefinition("orders", 1), workflowTestBase))
	workflowAt(st, workflowTestBase)
	if _, err := st.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}

	firstClaimAt := workflowTestBase.Add(time.Second)
	claimed := claimWorkflowTestExecution(t, st, pending.ID,
		"worker-a", "inc-a", firstClaimAt)
	if claimed.Status != WorkflowExecutionRunning || claimed.Activity != WorkflowActivityRunning {
		t.Errorf("claimed status/activity = %q/%q, want RUNNING/running",
			claimed.Status, claimed.Activity)
	}
	if claimed.Claim.Token != 1 {
		t.Errorf("claim token = %d, want 1 after the first claim", claimed.Claim.Token)
	}
	if claimed.Claim.Owner != "worker-a" || claimed.Claim.Instance != "inc-a" {
		t.Errorf("claim owner/instance = %q/%q, want worker-a/inc-a",
			claimed.Claim.Owner, claimed.Claim.Instance)
	}
	if !claimed.Claim.LeaseUntil.Equal(firstClaimAt.Add(WorkflowClaimLease)) {
		t.Errorf("lease until = %v, want %v",
			claimed.Claim.LeaseUntil, firstClaimAt.Add(WorkflowClaimLease))
	}
	if !claimed.StartedAt.Equal(firstClaimAt) {
		t.Errorf("started_at = %v, want %v", claimed.StartedAt, firstClaimAt)
	}

	events := workflowHistoryEvents(t, st, pending.ID)
	wantKinds := []WorkflowHistoryEventKind{
		WorkflowHistoryExecutionCreated,
		WorkflowHistoryStepEntered,
		WorkflowHistoryExecutionReady,
		WorkflowHistoryExecutionClaimed,
	}
	if len(events) != len(wantKinds) {
		t.Fatalf("history has %d events, want %d", len(events), len(wantKinds))
	}
	for i, want := range wantKinds {
		if events[i].Event != want || events[i].Sequence != int64(i+1) {
			t.Errorf("event %d = %q/%d, want %q/%d",
				i, events[i].Event, events[i].Sequence, want, i+1)
		}
	}

	// An unexpired lease is invisible to other claimants.
	workflowAt(st, workflowTestBase.Add(2*time.Second))
	busy, err := st.ClaimWorkflowExecutions(ctx, WorkflowClaimRequest{
		Owner: "worker-b", Instance: "inc-b", Limit: 5,
	})
	if err != nil {
		t.Fatalf("ClaimWorkflowExecutions during active lease: %v", err)
	}
	if len(busy) != 0 {
		t.Fatalf("claim during active lease returned %d executions, want 0", len(busy))
	}

	// Renewal extends the lease without moving the fence.
	workflowAt(st, workflowTestBase.Add(3*time.Second))
	renewed, err := st.RenewWorkflowClaim(ctx, workflowFenceOf(claimed))
	if err != nil {
		t.Fatalf("RenewWorkflowClaim: %v", err)
	}
	if renewed.Claim.Token != 1 {
		t.Errorf("renewal moved the fence: token = %d, want 1", renewed.Claim.Token)
	}
	if !renewed.Claim.LeaseUntil.Equal(workflowTestBase.Add(3*time.Second + WorkflowClaimLease)) {
		t.Errorf("renewed lease = %v, want %v",
			renewed.Claim.LeaseUntil, workflowTestBase.Add(3*time.Second+WorkflowClaimLease))
	}

	// Once the lease expires, another worker reclaims and the token advances.
	reclaimAt := renewed.Claim.LeaseUntil.Add(time.Second)
	reclaimed := claimWorkflowTestExecution(t, st, pending.ID,
		"worker-b", "inc-b", reclaimAt, reclaimAt.Add(time.Minute))
	if reclaimed.Claim.Token != 2 {
		t.Errorf("reclaim token = %d, want 2", reclaimed.Claim.Token)
	}
	if reclaimed.Claim.Owner != "worker-b" || reclaimed.Claim.Instance != "inc-b" {
		t.Errorf("reclaim owner/instance = %q/%q, want worker-b/inc-b",
			reclaimed.Claim.Owner, reclaimed.Claim.Instance)
	}
	if !reclaimed.StartedAt.Equal(firstClaimAt) {
		t.Errorf("reclaim moved started_at to %v, want first claim %v",
			reclaimed.StartedAt, firstClaimAt)
	}

	// The superseded claimant cannot mutate anything.
	staleFence := workflowFenceOf(claimed)
	workflowAt(st, workflowTestBase.Add(65*time.Second))
	if _, err := st.RenewWorkflowClaim(ctx, staleFence); !errors.Is(err, ErrWorkflowFence) {
		t.Errorf("stale RenewWorkflowClaim error = %v, want ErrWorkflowFence", err)
	}
	if _, err := st.ReleaseWorkflowClaim(ctx, staleFence); !errors.Is(err, ErrWorkflowFence) {
		t.Errorf("stale ReleaseWorkflowClaim error = %v, want ErrWorkflowFence", err)
	}
	unchanged := getWorkflowExecution(t, st, pending.ID)
	if unchanged.Claim.Token != 2 || unchanged.Claim.Owner != "worker-b" {
		t.Errorf("stale mutations changed the claim to %+v, want the worker-b claim intact",
			unchanged.Claim)
	}

	// Release parks the running execution as ready without ending it.
	workflowAt(st, workflowTestBase.Add(66*time.Second))
	released, err := st.ReleaseWorkflowClaim(ctx, workflowFenceOf(reclaimed))
	if err != nil {
		t.Fatalf("ReleaseWorkflowClaim: %v", err)
	}
	if released.Status != WorkflowExecutionRunning || released.Activity != WorkflowActivityReady {
		t.Errorf("released status/activity = %q/%q, want RUNNING/ready",
			released.Status, released.Activity)
	}
	if released.Claim.Owner != "" || !released.Claim.LeaseUntil.IsZero() {
		t.Errorf("released claim = %+v, want cleared owner and lease", released.Claim)
	}
	if released.Claim.Token != 2 {
		t.Errorf("release moved the fence: token = %d, want 2", released.Claim.Token)
	}
	if !released.EligibleAt.Equal(workflowTestBase.Add(66 * time.Second)) {
		t.Errorf("released eligible_at = %v, want %v",
			released.EligibleAt, workflowTestBase.Add(66*time.Second))
	}

	// The next claim advances the token again, fencing the released claimant.
	next := claimWorkflowTestExecution(t, st, pending.ID,
		"worker-a", "inc-a",
		workflowTestBase.Add(67*time.Second), workflowTestBase.Add(97*time.Second))
	if next.Claim.Token != 3 {
		t.Errorf("post-release claim token = %d, want 3", next.Claim.Token)
	}
	workflowAt(st, workflowTestBase.Add(68*time.Second))
	if _, err := st.RenewWorkflowClaim(ctx, workflowFenceOf(released)); !errors.Is(err, ErrWorkflowFence) {
		t.Errorf("released-claimant RenewWorkflowClaim error = %v, want ErrWorkflowFence", err)
	}

	events = workflowHistoryEvents(t, st, pending.ID)
	wantKinds = []WorkflowHistoryEventKind{
		WorkflowHistoryExecutionCreated,
		WorkflowHistoryStepEntered,
		WorkflowHistoryExecutionReady,
		WorkflowHistoryExecutionClaimed,
		WorkflowHistoryExecutionClaimed,
		WorkflowHistoryExecutionReleased,
		WorkflowHistoryExecutionClaimed,
	}
	if len(events) != len(wantKinds) {
		t.Fatalf("final history has %d events, want %d: %+v",
			len(events), len(wantKinds), events)
	}
	for i, want := range wantKinds {
		if events[i].Event != want || events[i].Sequence != int64(i+1) {
			t.Errorf("event %d = %q/%d, want %q/%d",
				i, events[i].Event, events[i].Sequence, want, i+1)
		}
	}
}

// TestWorkflowExecutionClaimRecoveryFinishesInflightAttempt proves an expired
// lease is repaired on reclaim: the in-flight task attempt is abandoned, the
// step occurrence returns to retrying, a recovery history event is appended,
// and only then can the new claimant start the next attempt — while the
// stale claimant stays fenced out.
func TestWorkflowExecutionClaimRecoveryFinishesInflightAttempt(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	def := workflowTestDefinition("orders", 1)

	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "recover-1", def, workflowTestBase))
	workflowAt(st, workflowTestBase)
	if _, err := st.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	claimed := claimWorkflowTestExecution(t, st, pending.ID,
		"worker-a", "inc-a",
		workflowTestBase.Add(time.Second), workflowTestBase.Add(30*time.Second))
	fence := workflowFenceOf(claimed)

	workflowAt(st, workflowTestBase.Add(time.Second))
	_, occ, err := st.BeginWorkflowExecution(ctx, fence)
	if err != nil {
		t.Fatalf("BeginWorkflowExecution: %v", err)
	}
	if occ.Sequence != 2 || occ.Name != "load" || occ.Kind != "task" {
		t.Fatalf("first occurrence = seq %d %q/%q, want seq 2 load/task",
			occ.Sequence, occ.Name, occ.Kind)
	}
	second, secondOcc, err := st.BeginWorkflowExecution(ctx, fence)
	if err != nil || secondOcc.Sequence != occ.Sequence || second.CurrentStepSequence != occ.Sequence {
		t.Errorf("idempotent BeginWorkflowExecution = %v/%+v, want same occurrence", err, secondOcc)
	}

	workflowAt(st, workflowTestBase.Add(2*time.Second))
	_, attempt, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: fence, StepSequence: occ.Sequence,
	})
	if err != nil {
		t.Fatalf("StartWorkflowTaskAttempt: %v", err)
	}
	if attempt.Attempt != 1 || attempt.Sequence != 5 || attempt.StepSequence != occ.Sequence ||
		attempt.Status != WorkflowTaskAttemptRunning {
		t.Fatalf("first attempt = %+v, want attempt 1/seq 5/step %d/running",
			attempt, occ.Sequence)
	}

	// The lease expires with the attempt still running; a new claim recovers.
	reclaimAt := claimed.Claim.LeaseUntil.Add(time.Second)
	reclaimed := claimWorkflowTestExecution(t, st, pending.ID,
		"worker-b", "inc-b", reclaimAt, reclaimAt.Add(time.Minute))
	if reclaimed.Claim.Token != 2 {
		t.Fatalf("reclaim token = %d, want 2", reclaimed.Claim.Token)
	}
	const recoveryMessage = "workflow claim lease expired before the task attempt completed; the attempt was abandoned and its outcome is unknown"
	if reclaimed.LastError != recoveryMessage {
		t.Errorf("reclaim last_error = %q, want %q", reclaimed.LastError, recoveryMessage)
	}

	attempts, err := st.ListWorkflowTaskAttempts(ctx, pending.ID, 0, MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowTaskAttempts: %v", err)
	}
	if len(attempts) != 1 {
		t.Fatalf("attempts = %d, want 1", len(attempts))
	}
	if attempts[0].Status != WorkflowTaskAttemptAbandoned ||
		attempts[0].Error != recoveryMessage ||
		!attempts[0].FinishedAt.Equal(reclaimAt) {
		t.Errorf("recovered attempt = %+v, want abandoned/%q at %v",
			attempts[0], recoveryMessage, reclaimAt)
	}

	steps, err := st.ListWorkflowStepOccurrences(ctx, pending.ID, 0, MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowStepOccurrences: %v", err)
	}
	if len(steps) != 1 {
		t.Fatalf("occurrences = %d, want 1", len(steps))
	}
	if steps[0].Status != WorkflowStepRetrying ||
		!steps[0].NextAttemptAt.Equal(reclaimAt) ||
		steps[0].AttemptCount != 1 ||
		steps[0].LastError != recoveryMessage {
		t.Errorf("recovered occurrence = %+v, want retrying at %v with attempt 1 and %q",
			steps[0], reclaimAt, recoveryMessage)
	}

	events := workflowHistoryEvents(t, st, pending.ID)
	if len(events) != 7 {
		t.Fatalf("history has %d events, want 7: %+v", len(events), events)
	}
	recovered := events[5]
	if recovered.Event != WorkflowHistoryClaimRecovered ||
		recovered.Sequence != 6 ||
		recovered.Status != string(WorkflowStepRetrying) ||
		recovered.Message != recoveryMessage {
		t.Errorf("recovery event = %+v, want claim_lease_recovered/6/retrying", recovered)
	}
	if claimed := events[6]; claimed.Event != WorkflowHistoryExecutionClaimed ||
		claimed.Sequence != 7 {
		t.Errorf("reclaim event = %+v, want execution_claimed/7", claimed)
	}

	// The stale claimant stays fenced out of the recovered execution.
	workflowAt(st, reclaimAt)
	if _, _, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: fence, StepSequence: occ.Sequence,
	}); !errors.Is(err, ErrWorkflowFence) {
		t.Errorf("stale StartWorkflowTaskAttempt error = %v, want ErrWorkflowFence", err)
	}

	// The new claimant resumes the step with the next attempt.
	resumed, attempt2, err := st.StartWorkflowTaskAttempt(ctx, WorkflowTaskAttemptStart{
		Fence: workflowFenceOf(reclaimed), StepSequence: occ.Sequence,
	})
	if err != nil {
		t.Fatalf("resumed StartWorkflowTaskAttempt: %v", err)
	}
	if attempt2.Attempt != 2 || attempt2.StepSequence != occ.Sequence {
		t.Errorf("resumed attempt = %+v, want attempt 2 on step %d", attempt2, occ.Sequence)
	}
	if resumed.CurrentStepSequence != occ.Sequence || resumed.Status != WorkflowExecutionRunning {
		t.Errorf("resumed execution = step %d/%q, want step %d/running",
			resumed.CurrentStepSequence, resumed.Status, occ.Sequence)
	}
}

// TestWorkflowExecutionClaimConcurrentDisjoint races two independent
// connections (two handles, two pools) claiming the same due set: FOR UPDATE
// SKIP LOCKED must partition the executions without overlap, and the
// resulting leases make the set unclaimable at the same instant.
func TestWorkflowExecutionClaimConcurrentDisjoint(t *testing.T) {
	requireTestDB(t)
	dsn := newTestDSN(t)
	first := testOpenOrFail(t, dsn)
	second := testOpenOrFail(t, dsn)
	handles := []*State{first, second}
	owners := []string{"worker-a", "worker-b"}

	const total = 12
	for i := 0; i < total; i++ {
		createReadyWorkflowTestExecution(t, first,
			newWorkflowCreate("store", "orders",
				workflowTestIdentity("race", i),
				workflowTestDefinition("orders", 1), workflowTestBase))
	}

	now := workflowTestBase.Add(time.Minute)
	for _, handle := range handles {
		workflowAt(handle, now)
	}
	start := make(chan struct{})
	results := make([][]WorkflowExecution, len(handles))
	errs := make([]error, len(handles))
	var wg sync.WaitGroup
	for i, handle := range handles {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			claimed, err := handle.ClaimWorkflowExecutions(context.Background(), WorkflowClaimRequest{
				Owner: owners[i], Instance: "inc-" + owners[i],
				Limit: total,
			})
			results[i], errs[i] = claimed, err
		}()
	}
	close(start)
	wg.Wait()

	claimedBy := make(map[string]int, total)
	for i := range handles {
		if errs[i] != nil {
			t.Fatalf("handle %d claim: %v", i, errs[i])
		}
		for _, exec := range results[i] {
			claimedBy[exec.ID]++
			if exec.Claim.Owner != owners[i] {
				t.Errorf("handle %d claimed %q with owner %q, want %q",
					i, exec.ID, exec.Claim.Owner, owners[i])
			}
			if exec.Status != WorkflowExecutionRunning || exec.Activity != WorkflowActivityRunning || exec.Claim.Token < 1 {
				t.Errorf("claimed %q = %q/token %d, want running with a positive token",
					exec.ID, exec.Status, exec.Claim.Token)
			}
		}
	}
	if len(claimedBy) != total {
		t.Fatalf("distinct claimed executions = %d, want %d", len(claimedBy), total)
	}
	for id, count := range claimedBy {
		if count != 1 {
			t.Errorf("execution %q claimed %d times, want exactly 1", id, count)
		}
	}

	// Both leases are active at the same instant, so the set is spent.
	workflowAt(first, now)
	again, err := first.ClaimWorkflowExecutions(context.Background(), WorkflowClaimRequest{
		Owner: "worker-c", Instance: "inc-c",
		Limit: total,
	})
	if err != nil {
		t.Fatalf("follow-up claim: %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("follow-up claim returned %d executions, want 0 while leases hold", len(again))
	}
}

// TestWorkflowExecutionClaimDuePredicateMatrix walks one execution per case
// through the complete due-claim predicate in a single claim pass: activity
// decides visibility (pending and terminal rows are never claimable;
// ready/waiting/retrying are), eligibility, deadline, and lease gates each
// exclude their row independently, and every claimable row has its fencing
// token advanced exactly once while every excluded row stays untouched. A
// repeat claim at the same instant is empty because the fresh leases hold.
func TestWorkflowExecutionClaimDuePredicateMatrix(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	// The terminal row is driven through the API first, while it is the only
	// ready row, so its setup claim cannot pick any matrix row.
	terminalPending := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "quick", "matrix-terminal",
			workflowSucceedDefinition("quick")))
	if _, err := st.MarkWorkflowExecutionReady(ctx, terminalPending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady(terminal): %v", err)
	}
	terminalClaim := claimWorkflowTestExecution(t, st, terminalPending.ID,
		"worker-setup", "inc-setup")
	if _, _, err := st.BeginWorkflowExecution(ctx, workflowFenceOf(terminalClaim)); err != nil {
		t.Fatalf("BeginWorkflowExecution(terminal): %v", err)
	}
	terminal := getWorkflowExecution(t, st, terminalPending.ID)
	if terminal.Activity != WorkflowActivitySucceeded {
		t.Fatalf("terminal activity = %q, want succeeded", terminal.Activity)
	}

	// Given one pending execution per predicate case, all created at the same
	// instant and seeded to differ in exactly one dimension.
	newCase := func(identity string) WorkflowExecution {
		t.Helper()
		return createWorkflowTestExecution(t, st,
			newWorkflowCreate("store", "orders", identity,
				workflowTestDefinition("orders", 1)))
	}
	cases := map[string]WorkflowExecution{
		"pending":         newCase("matrix-pending"),
		"ready":           newCase("matrix-ready"),
		"future-elig":     newCase("matrix-future-eligibility"),
		"lapsed-deadline": newCase("matrix-lapsed-deadline"),
		"waiting":         newCase("matrix-waiting"),
		"retrying":        newCase("matrix-retrying"),
		"running-live":    newCase("matrix-running-live-lease"),
		"running-expired": newCase("matrix-running-expired-lease"),
	}
	seed := func(name, query string, args ...any) {
		t.Helper()
		args = append([]any{cases[name].ID}, args...)
		if _, err := st.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
	}
	seed("ready", `UPDATE workflow_executions SET activity = 'ready' WHERE id = $1`)
	seed("future-elig", `UPDATE workflow_executions
		SET activity = 'ready', eligible_at = $2 WHERE id = $1`,
		workflowTestBase.Add(10*time.Minute))
	seed("lapsed-deadline", `UPDATE workflow_executions
		SET activity = 'ready', deadline = $2 WHERE id = $1`,
		workflowTestBase.Add(30*time.Second))
	seed("waiting", `UPDATE workflow_executions SET activity = 'waiting' WHERE id = $1`)
	seed("retrying", `UPDATE workflow_executions SET activity = 'retrying' WHERE id = $1`)
	seed("running-live", `UPDATE workflow_executions
		SET activity = 'running', claim_token = 1, claim_lease_until = $2 WHERE id = $1`,
		workflowTestBase.Add(2*time.Hour))
	seed("running-expired", `UPDATE workflow_executions
		SET activity = 'running', claim_token = 1, claim_lease_until = $2 WHERE id = $1`,
		workflowTestBase.Add(30*time.Second))

	// When: one claim pass runs at an instant where every gate is decided.
	claimAt := workflowTestBase.Add(time.Minute)
	setClock(claimAt)
	claimed, err := st.ClaimWorkflowExecutions(ctx, WorkflowClaimRequest{
		Owner: "matrix-worker", Instance: "inc-matrix", Limit: 100,
	})
	if err != nil {
		t.Fatalf("matrix claim: %v", err)
	}

	// Then: exactly the rows satisfying every gate are returned, each with its
	// fencing token advanced exactly once.
	wantClaimed := map[string]int64{
		"ready": 1, "waiting": 1, "retrying": 1, "running-expired": 2,
	}
	claimedIDs := make(map[string]int, len(claimed))
	for _, exec := range claimed {
		claimedIDs[exec.ID]++
	}
	if len(claimedIDs) != len(wantClaimed) {
		claimedNames := make([]string, 0, len(claimed))
		for name, exec := range cases {
			if claimedIDs[exec.ID] > 0 {
				claimedNames = append(claimedNames, name)
			}
		}
		t.Fatalf("matrix claim returned %d rows (%v), want %d",
			len(claimedIDs), claimedNames, len(wantClaimed))
	}
	for name, wantToken := range wantClaimed {
		got, ok := claimedIDs[cases[name].ID]
		if !ok || got != 1 {
			t.Errorf("case %q claimed %d times, want exactly once", name, got)
			continue
		}
		row := getWorkflowExecution(t, st, cases[name].ID)
		if row.Claim.Token != wantToken {
			t.Errorf("case %q token after claim = %d, want %d", name, row.Claim.Token, wantToken)
		}
		if row.Claim.Owner != "matrix-worker" ||
			!row.Claim.LeaseUntil.Equal(claimAt.Add(WorkflowClaimLease)) {
			t.Errorf("case %q claim = owner %q/lease %v, want matrix-worker at %v",
				name, row.Claim.Owner, row.Claim.LeaseUntil,
				claimAt.Add(WorkflowClaimLease))
		}
	}

	// And: every excluded row keeps its exact pre-claim authority.
	unchanged := map[string]struct {
		activity WorkflowExecutionActivity
		token    int64
	}{
		"pending":         {WorkflowActivityPending, 0},
		"future-elig":     {WorkflowActivityReady, 0},
		"lapsed-deadline": {WorkflowActivityReady, 0},
		"running-live":    {WorkflowActivityRunning, 1},
	}
	for name, want := range unchanged {
		row := getWorkflowExecution(t, st, cases[name].ID)
		if row.Activity != want.activity || row.Claim.Token != want.token {
			t.Errorf("excluded case %q = activity %q/token %d, want %q/%d (never claimed)",
				name, row.Activity, row.Claim.Token, want.activity, want.token)
		}
	}
	if live := getWorkflowExecution(t, st, cases["running-live"].ID); !live.Claim.LeaseUntil.Equal(
		workflowTestBase.Add(2 * time.Hour)) {
		t.Errorf("running-live lease after claim = %v, want the seeded live lease",
			live.Claim.LeaseUntil)
	}
	finalTerminal := getWorkflowExecution(t, st, terminal.ID)
	if finalTerminal.Activity != WorkflowActivitySucceeded ||
		finalTerminal.Claim.Token != terminal.Claim.Token {
		t.Errorf("terminal row after claim = %q/token %d, want untouched succeeded/%d",
			finalTerminal.Activity, finalTerminal.Claim.Token, terminal.Claim.Token)
	}

	// And: a repeat claim at the same instant finds nothing — every claimable
	// row now holds a live lease and every excluded row stays excluded.
	again, err := st.ClaimWorkflowExecutions(ctx, WorkflowClaimRequest{
		Owner: "matrix-worker-2", Instance: "inc-matrix", Limit: 100,
	})
	if err != nil {
		t.Fatalf("repeat matrix claim: %v", err)
	}
	if len(again) != 0 {
		t.Errorf("repeat matrix claim = %d rows, want 0 while leases hold", len(again))
	}
}
