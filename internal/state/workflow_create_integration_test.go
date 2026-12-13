//go:build integration

// Creation round trip and trigger-dedup immutability under the frozen test
// clock: the normalized definition snapshot, DB-derived schedule, start-step
// occurrence, exact input/payload bytes, and creation history survive a
// read-back at exact pinned instants, and a duplicate trigger never rewrites
// the original row even an hour later. The seam-free creation guarantees
// (database-clock authority, validation rejections, concurrent dedup, TEXT
// payload fidelity, and the undeclared-start rollback) live in
// tests/integration/state.

package state

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

// TestWorkflowExecutionCreateDefinitionRoundTrip proves one trigger inserts a
// pending execution whose normalized definition snapshot, DB-derived schedule,
// initial start-step occurrence, and exact input/payload bytes all survive a
// read-back, and that creation records its history.
func TestWorkflowExecutionCreateDefinitionRoundTrip(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	def := workflowTestDefinition("orders", 2)
	in := newWorkflowCreate("store", "orders", "manual-1", def)
	in.Input = `{"z":1,"a":2}`
	in.Metadata = json.RawMessage(`{"b":2,"a":1}`)

	exec := createWorkflowTestExecution(t, st, in)

	if exec.Activity != WorkflowActivityPending {
		t.Errorf("activity = %q, want %q", exec.Activity, WorkflowActivityPending)
	}
	if exec.Status != WorkflowExecutionRunning {
		t.Errorf("public status = %q, want %q (pending projects to RUNNING)",
			exec.Status, WorkflowExecutionRunning)
	}
	if exec.Publication.State != WorkflowPublicationUnpublished {
		t.Errorf("publication state = %q, want %q at creation",
			exec.Publication.State, WorkflowPublicationUnpublished)
	}
	if exec.App != "store" || exec.Workflow != "orders" {
		t.Errorf("app/workflow = %q/%q, want store/orders", exec.App, exec.Workflow)
	}
	wantTrigger := WorkflowTrigger{
		Kind: WorkflowTriggerManual, Identity: "manual-1", Name: "manual-rule",
	}
	if exec.Trigger != wantTrigger {
		t.Errorf("trigger = %+v, want %+v", exec.Trigger, wantTrigger)
	}

	// Creation time, eligibility, and deadline are derived from the clock in
	// one transaction: created == eligible and deadline == created + timeout.
	if !exec.CreatedAt.Equal(workflowTestBase) || !exec.EligibleAt.Equal(workflowTestBase) {
		t.Errorf("created/eligible = %v/%v, want both %v",
			exec.CreatedAt, exec.EligibleAt, workflowTestBase)
	}
	if got, want := exec.Deadline.Sub(exec.CreatedAt), def.Timeout; got != want {
		t.Errorf("derived deadline offset = %v, want definition timeout %v", got, want)
	}
	if exec.Claim.Token != 0 {
		t.Errorf("claim token = %d, want 0 before the first claim", exec.Claim.Token)
	}
	if exec.StepEntryCount != 1 {
		t.Errorf("step entry count = %d, want 1 (creation enters the start step)", exec.StepEntryCount)
	}
	if exec.HistorySequence != 2 {
		t.Errorf("history sequence = %d, want 2 (created + step_entered)", exec.HistorySequence)
	}
	if exec.CurrentStep != "load" || exec.CurrentStepKind != "task" ||
		exec.CurrentStepSequence != 2 {
		t.Errorf("current step = %q/%q/%d, want load/task/2",
			exec.CurrentStep, exec.CurrentStepKind, exec.CurrentStepSequence)
	}
	if exec.Input != in.Input || exec.Payload != in.Input {
		t.Errorf("input/payload = %q/%q, want exact bytes %q",
			exec.Input, exec.Payload, in.Input)
	}

	got := getWorkflowExecution(t, st, exec.ID)
	if !reflect.DeepEqual(got.Definition, def) {
		t.Errorf("definition round trip = %+v, want %+v", got.Definition, def)
	}
	if got.Input != in.Input {
		t.Errorf("input round trip = %q, want %q", got.Input, in.Input)
	}
	if got.Payload != in.Input {
		t.Errorf("payload round trip = %q, want %q", got.Payload, in.Input)
	}
	var wantMeta, gotMeta map[string]any
	if err := json.Unmarshal(in.Metadata, &wantMeta); err != nil {
		t.Fatalf("unmarshal wanted metadata: %v", err)
	}
	if err := json.Unmarshal(got.Metadata, &gotMeta); err != nil {
		t.Fatalf("unmarshal stored metadata: %v", err)
	}
	if !reflect.DeepEqual(gotMeta, wantMeta) {
		t.Errorf("metadata round trip = %v, want %v", gotMeta, wantMeta)
	}

	// Creation atomically persists the start-step occurrence with the exact
	// normalized input as its input.
	steps := mustListSteps(t, st, exec.ID)
	if len(steps) != 1 {
		t.Fatalf("occurrences after create = %d, want 1", len(steps))
	}
	occ := steps[0]
	if occ.Sequence != 2 || occ.Name != "load" || occ.Kind != "task" ||
		occ.Status != WorkflowStepEntered {
		t.Errorf("start occurrence = seq %d %q/%q/%q, want 2 load/task/entered",
			occ.Sequence, occ.Name, occ.Kind, occ.Status)
	}
	if !occ.EnteredAt.Equal(workflowTestBase) {
		t.Errorf("occurrence entered_at = %v, want %v", occ.EnteredAt, workflowTestBase)
	}
	if occ.Input != in.Input {
		t.Errorf("occurrence input = %q, want the exact input %q", occ.Input, in.Input)
	}
	if occ.HasOutput || occ.Output != "" {
		t.Errorf("occurrence output = (%t, %q), want absent before any task result",
			occ.HasOutput, occ.Output)
	}
	if occ.SelectedBranch != "" || occ.SelectedCase != -1 || occ.SelectedDefault {
		t.Errorf("occurrence selection = (%q, %d, %t), want untouched (-1, false)",
			occ.SelectedBranch, occ.SelectedCase, occ.SelectedDefault)
	}

	events := workflowHistoryEvents(t, st, exec.ID)
	if len(events) != 2 {
		t.Fatalf("history has %d events, want 2 (created + step_entered)", len(events))
	}
	if events[0].Event != WorkflowHistoryExecutionCreated ||
		events[0].Sequence != 1 ||
		events[0].Message != "manual-1" ||
		!events[0].OccurredAt.Equal(workflowTestBase) {
		t.Errorf("creation event = %+v, want execution_created/1 at %v",
			events[0], workflowTestBase)
	}
	createdDetails := workflowEventDetails(t, events[0])
	if createdDetails["trigger_kind"] != string(WorkflowTriggerManual) {
		t.Errorf("creation details = %v, want the trigger kind", createdDetails)
	}
	if _, ok := createdDetails["definition_hash"]; ok {
		t.Errorf("creation details unexpectedly include a definition hash: %v", createdDetails)
	}
	if deadlineText, _ := createdDetails["deadline"].(string); deadlineText !=
		exec.Deadline.UTC().Format(time.RFC3339Nano) {
		t.Errorf("creation deadline detail = %q, want %q",
			deadlineText, exec.Deadline.UTC().Format(time.RFC3339Nano))
	}
	entered := events[1]
	if entered.Event != WorkflowHistoryStepEntered || entered.Sequence != 2 ||
		entered.StepName != "load" || entered.StepKind != "task" {
		t.Errorf("second event = %+v, want step_entered/2 for load", entered)
	}
	enteredDetails := workflowEventDetails(t, entered)
	if enteredDetails["task"] != "handlers.load" ||
		enteredDetails["retries"] != float64(2) ||
		enteredDetails["step_kind"] != "task" {
		t.Errorf("step_entered details = %v, want task/retries/step_kind facts", enteredDetails)
	}

	// Readiness promotion moves publication to pending, is idempotent, and
	// appends exactly one event.
	ready, err := st.MarkWorkflowExecutionReady(ctx, exec.ID)
	if err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	if ready.Activity != WorkflowActivityReady {
		t.Errorf("activity after ready = %q, want %q", ready.Activity, WorkflowActivityReady)
	}
	if ready.Status != WorkflowExecutionRunning {
		t.Errorf("public status after ready = %q, want %q", ready.Status, WorkflowExecutionRunning)
	}
	if ready.Publication.State != WorkflowPublicationPending {
		t.Errorf("publication state after ready = %q, want %q",
			ready.Publication.State, WorkflowPublicationPending)
	}
	again, err := st.MarkWorkflowExecutionReady(ctx, exec.ID)
	if err != nil {
		t.Fatalf("second MarkWorkflowExecutionReady: %v", err)
	}
	if again.Activity != WorkflowActivityReady {
		t.Errorf("activity after idempotent ready = %q, want %q", again.Activity, WorkflowActivityReady)
	}
	events = workflowHistoryEvents(t, st, exec.ID)
	if len(events) != 3 || events[2].Event != WorkflowHistoryExecutionReady {
		t.Fatalf("history after idempotent ready = %d events ending %v, want exactly one ready event",
			len(events), events)
	}
	_ = setClock
}

// TestWorkflowExecutionTriggerDedup proves (app, trigger kind, trigger
// identity) is the deduplication key: a repeat trigger returns the original
// row untouched — including its definition snapshot, input, current payload,
// schedule, and two creation events — while a different identity or app is a
// distinct execution.
func TestWorkflowExecutionTriggerDedup(t *testing.T) {
	requireTestDB(t)
	st := testOpenOrFail(t, newTestDSN(t))
	setClock := installWorkflowClock(workflowTestBase, st)
	ctx := context.Background()

	firstIn := newWorkflowCreate("store", "orders", "evt-1",
		workflowTestDefinition("orders", 2))
	firstIn.Input = `{"v":1}`
	first := createWorkflowTestExecution(t, st, firstIn)

	// A later duplicate with a different definition and input must not rewrite
	// anything on the original row, including its initial payload.
	setClock(workflowTestBase.Add(time.Hour))
	dupIn := newWorkflowCreate("store", "orders", "evt-1",
		workflowTestDefinition("orders", 0))
	dupIn.Input = `{"v":2}`
	dup, inserted, err := st.CreateWorkflowExecution(ctx, dupIn)
	if err != nil {
		t.Fatalf("duplicate CreateWorkflowExecution: %v", err)
	}
	if inserted {
		t.Error("duplicate trigger inserted = true, want false")
	}
	if dup.ID != first.ID {
		t.Errorf("duplicate returned ID %q, want the original %q", dup.ID, first.ID)
	}
	if !reflect.DeepEqual(dup.Definition, first.Definition) {
		t.Errorf("duplicate changed the definition snapshot to %+v, want immutable %+v",
			dup.Definition, first.Definition)
	}
	if dup.Input != first.Input {
		t.Errorf("duplicate changed the input to %q, want immutable %q",
			dup.Input, first.Input)
	}
	if first.Input != `{"v":1}` || first.Payload != first.Input {
		t.Fatalf("original input/payload = %q/%q, want %q",
			first.Input, first.Payload, `{"v":1}`)
	}
	if dup.Payload != first.Payload {
		t.Errorf("duplicate changed the payload to %q, want immutable %q",
			dup.Payload, first.Payload)
	}
	if !dup.CreatedAt.Equal(first.CreatedAt) || !dup.Deadline.Equal(first.Deadline) {
		t.Errorf("duplicate rescheduled the row to %v/%v, want the original %v/%v",
			dup.CreatedAt, dup.Deadline, first.CreatedAt, first.Deadline)
	}
	if events := workflowHistoryEvents(t, st, first.ID); len(events) != 2 {
		t.Errorf("duplicate wrote history: %d events, want only creation events", len(events))
	}

	otherIdentity := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "evt-2",
			workflowTestDefinition("orders", 2)))
	if otherIdentity.ID == first.ID {
		t.Errorf("distinct identity reused execution ID %q", first.ID)
	}
	otherApp := createWorkflowTestExecution(t, st,
		newWorkflowCreate("other", "orders", "evt-1",
			workflowTestDefinition("orders", 2)))
	if otherApp.ID == first.ID {
		t.Errorf("distinct app reused execution ID %q", first.ID)
	}

	page, err := st.ListWorkflowExecutions(ctx, WorkflowExecutionFilter{App: "store"})
	if err != nil {
		t.Fatalf("ListWorkflowExecutions: %v", err)
	}
	if len(page) != 2 {
		t.Fatalf("store executions = %d, want 2 (one per identity)", len(page))
	}
}
