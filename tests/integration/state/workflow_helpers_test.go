//go:build integration

// Shared fixtures for the black-box workflow integration tests. Everything
// here drives exported state API only: production derives every scheduling
// instant from the database clock, so these helpers never install a test
// clock. Deterministic time travel through the private State.nowFn seam and
// the private transaction hooks stay with the package-local suite in
// internal/state.
package state_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/state"
)

// workflowTestDefinition returns the shared five-step graph. Steps are listed
// in the name-sorted order the persisted definition snapshot decodes into, so
// a round-tripped definition compares DeepEqual to this value. The switch
// declares case 0 leading to nap so route->nap is a case edge and route->done
// is the default edge. Timeout bounds the derived deadline.
func workflowTestDefinition(name string, retries int) app.Workflow {
	return app.Workflow{
		Name:    name,
		Start:   "load",
		Timeout: 6 * time.Hour,
		Steps: []app.WorkflowStep{
			{Name: "done", Kind: app.WorkflowStepSucceed},
			{
				Name:    "load",
				Kind:    app.WorkflowStepTask,
				Task:    "handlers.load",
				Timeout: 30 * time.Second,
				Retries: retries,
				Next:    "route",
				Catch:   "reject",
			},
			{Name: "nap", Kind: app.WorkflowStepWait, Wait: 5 * time.Minute, Next: "done"},
			{Name: "reject", Kind: app.WorkflowStepFail, FailMessage: "order rejected"},
			{
				Name:    "route",
				Kind:    app.WorkflowStepSwitch,
				Cases:   []app.WorkflowCase{{When: app.Pattern{}, Next: "nap"}},
				Default: "done",
			},
		},
	}
}

// workflowSucceedDefinition returns a one-step graph that terminalizes as
// soon as it is begun: the cheapest way to produce a terminal execution row.
func workflowSucceedDefinition(name string) app.Workflow {
	return app.Workflow{
		Name:    name,
		Start:   "done",
		Timeout: 6 * time.Hour,
		Steps: []app.WorkflowStep{
			{Name: "done", Kind: app.WorkflowStepSucceed},
		},
	}
}

// newWorkflowCreate builds one trigger insertion. Creation time, eligibility,
// and the deadline are derived by the database clock, so the caller supplies
// no instants.
func newWorkflowCreate(appName, workflowName, identity string, def app.Workflow) state.WorkflowExecutionCreate {
	return state.WorkflowExecutionCreate{
		App:        appName,
		Workflow:   workflowName,
		Definition: def,
		Trigger: state.WorkflowTrigger{
			Kind:     state.WorkflowTriggerManual,
			Identity: identity,
			Name:     "manual-rule",
		},
	}
}

// createWorkflowTestExecution creates one pending execution and fails the
// test on any error or a deduplicated insert.
func createWorkflowTestExecution(t *testing.T, st *state.State, in state.WorkflowExecutionCreate) state.WorkflowExecution {
	t.Helper()
	exec, inserted, err := st.CreateWorkflowExecution(context.Background(), in)
	if err != nil {
		t.Fatalf("CreateWorkflowExecution(%q): %v", in.Trigger.Identity, err)
	}
	if !inserted {
		t.Fatalf("CreateWorkflowExecution(%q) inserted = false, want a new row",
			in.Trigger.Identity)
	}
	return exec
}

// createReadyWorkflowTestExecution creates an execution already promoted to
// ready (publication pending).
func createReadyWorkflowTestExecution(t *testing.T, st *state.State, in state.WorkflowExecutionCreate) state.WorkflowExecution {
	t.Helper()
	pending := createWorkflowTestExecution(t, st, in)
	ready, err := st.MarkWorkflowExecutionReady(context.Background(), pending.ID)
	if err != nil {
		t.Fatalf("MarkWorkflowExecutionReady(%q): %v", pending.ID, err)
	}
	return ready
}

// publishWorkflowTestExecution claims and confirms one broker publication.
// Use it only when the execution is the sole ready, unpublished row: the
// publication claim picks the earliest eligible ready row.
func publishWorkflowTestExecution(t *testing.T, st *state.State, owner string, instance ...string) {
	t.Helper()
	ownerName, instanceName := owner, "publisher-1"
	if len(instance) > 0 {
		instanceName = instance[0]
	} else {
		ownerName = "publisher"
	}
	ctx := context.Background()
	claims, err := st.ClaimWorkflowPublications(ctx, state.WorkflowPublicationRequest{
		Owner: ownerName, Instance: instanceName, Limit: 1,
	})
	if err != nil {
		t.Fatalf("ClaimWorkflowPublications: %v", err)
	}
	if len(claims) != 1 {
		t.Fatalf("ClaimWorkflowPublications claimed %d rows, want exactly 1", len(claims))
	}
	confirmed, err := st.RecordWorkflowPublication(ctx, claims[0], state.WorkflowPublicationConfirmed)
	if err != nil {
		t.Fatalf("RecordWorkflowPublication(confirmed): %v", err)
	}
	if confirmed.Publication.State != state.WorkflowPublicationPublished {
		t.Fatalf("publication state = %q, want %q",
			confirmed.Publication.State, state.WorkflowPublicationPublished)
	}
}

// claimWorkflowTestExecution publishes and then claims exactly one eligible
// execution, verifying it is the row the caller expects. Execution claims are
// gated on a confirmed publication, so every claim path publishes first. Use
// it only when the execution is the sole ready row of its schema.
func claimWorkflowTestExecution(t *testing.T, st *state.State, id, owner, instance string) state.WorkflowExecution {
	t.Helper()
	ctx := context.Background()
	if current := getWorkflowExecution(t, st, id); current.Publication.State != state.WorkflowPublicationPublished {
		publishWorkflowTestExecution(t, st, owner, instance)
	}
	current := getWorkflowExecution(t, st, id)
	claimed, err := st.ClaimWorkflowExecutions(ctx, state.WorkflowClaimRequest{
		Owner: owner, Instance: instance,
		PublicationGeneration: current.Publication.Generation,
		Limit:                 1,
	})
	if err != nil {
		t.Fatalf("ClaimWorkflowExecutions: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("ClaimWorkflowExecutions claimed %d executions, want exactly 1 (%s)",
			len(claimed), id)
	}
	if claimed[0].ID != id {
		t.Fatalf("ClaimWorkflowExecutions claimed %q, want %q", claimed[0].ID, id)
	}
	return claimed[0]
}

func workflowFenceOf(exec state.WorkflowExecution) state.WorkflowFence {
	return state.WorkflowFence{ExecutionID: exec.ID, ClaimToken: exec.Claim.Token}
}

func getWorkflowExecution(t *testing.T, st *state.State, id string) state.WorkflowExecution {
	t.Helper()
	exec, ok, err := st.GetWorkflowExecution(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("GetWorkflowExecution(%s) = (%v, %v), want an existing row", id, ok, err)
	}
	return exec
}

func workflowHistoryEvents(t *testing.T, st *state.State, id string) []state.WorkflowHistoryEvent {
	t.Helper()
	events, err := st.ListWorkflowHistory(context.Background(), id, 0, state.MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowHistory(%s): %v", id, err)
	}
	return events
}

func mustListSteps(t *testing.T, st *state.State, executionID string) []state.WorkflowStepOccurrence {
	t.Helper()
	steps, err := st.ListWorkflowStepOccurrences(context.Background(), executionID, 0, state.MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowStepOccurrences(%s): %v", executionID, err)
	}
	return steps
}

func mustListAttempts(t *testing.T, st *state.State, executionID string) []state.WorkflowTaskAttempt {
	t.Helper()
	attempts, err := st.ListWorkflowTaskAttempts(context.Background(), executionID, 0, state.MaxWorkflowListLimit)
	if err != nil {
		t.Fatalf("ListWorkflowTaskAttempts(%s): %v", executionID, err)
	}
	return attempts
}

// workflowEventDetails decodes one history event's structured details.
func workflowEventDetails(t *testing.T, event state.WorkflowHistoryEvent) map[string]any {
	t.Helper()
	var details map[string]any
	if err := json.Unmarshal(event.Details, &details); err != nil {
		t.Fatalf("unmarshal details of %s (seq %d): %v", event.Event, event.Sequence, err)
	}
	return details
}

// startWorkflowFirstAttempt drives a fresh execution from trigger through its
// first running task attempt on the definition's start step. Creation already
// persists the start occurrence; Begin activates it. The attempt carries a
// fixed worker identity so metadata merge can be asserted downstream. It
// returns the execution as the attempt starts and the start-step sequence.
func startWorkflowFirstAttempt(t *testing.T, st *state.State, def app.Workflow, appName, identity string) (state.WorkflowExecution, int64) {
	t.Helper()
	ctx := context.Background()
	pending := createWorkflowTestExecution(t, st,
		newWorkflowCreate(appName, def.Name, identity, def))
	if _, err := st.MarkWorkflowExecutionReady(ctx, pending.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	claimed := claimWorkflowTestExecution(t, st, pending.ID, "worker-a", "inc-a")
	fence := workflowFenceOf(claimed)
	_, occ, err := st.BeginWorkflowExecution(ctx, fence)
	if err != nil {
		t.Fatalf("BeginWorkflowExecution: %v", err)
	}
	if occ.Status != state.WorkflowStepEntered {
		t.Fatalf("BeginWorkflowExecution occurrence status = %q, want %q",
			occ.Status, state.WorkflowStepEntered)
	}
	started, _, err := st.StartWorkflowTaskAttempt(ctx, state.WorkflowTaskAttemptStart{
		Fence:        fence,
		StepSequence: occ.Sequence,
		Metadata:     state.WorkflowTaskAttemptMetadata{WorkerID: "w-1"},
	})
	if err != nil {
		t.Fatalf("StartWorkflowTaskAttempt: %v", err)
	}
	return started, occ.Sequence
}
