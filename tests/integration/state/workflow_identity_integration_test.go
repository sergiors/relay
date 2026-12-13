//go:build integration

// Trigger identity and definition snapshot contracts of the workflow store:
// the deduplication key is (app, trigger kind, caller-supplied identity)
// persisted verbatim, and the immutable definition snapshot canonicalizes
// step declaration order and timeout clamping before it is stored as JSONB.

package state_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/state"
)

// TestWorkflowTriggerIdentityContract pins the caller-supplied trigger
// identity semantics: one canonical identity under three trigger kinds is
// three distinct executions, identity and kind round-trip verbatim, and the
// diagnostic trigger name is not part of the deduplication key.
func TestWorkflowTriggerIdentityContract(t *testing.T) {
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	def := workflowTestDefinition("orders", 2)

	const identity = `orders/created:2026-07-01T08:00:00.000Z`
	kinds := []state.WorkflowTriggerKind{
		state.WorkflowTriggerEvent, state.WorkflowTriggerSchedule,
		state.WorkflowTriggerManual,
	}
	ids := make([]string, 0, len(kinds))
	for _, kind := range kinds {
		in := newWorkflowCreate("store", "orders", identity, def)
		in.Trigger.Kind = kind
		in.Trigger.Name = string(kind) + "-rule"
		created := createWorkflowTestExecution(t, st, in)

		got := getWorkflowExecution(t, st, created.ID)
		if got.Trigger.Identity != identity {
			t.Errorf("%s identity = %q, want the caller's verbatim %q",
				kind, got.Trigger.Identity, identity)
		}
		if got.Trigger.Kind != kind {
			t.Errorf("trigger kind = %q, want %q", got.Trigger.Kind, kind)
		}
		ids = append(ids, created.ID)
	}
	for i := range ids {
		for j := i + 1; j < len(ids); j++ {
			if ids[i] == ids[j] {
				t.Errorf("trigger kinds %q and %q share execution ID %q",
					kinds[i], kinds[j], ids[i])
			}
		}
	}

	// The trigger name is diagnostic only: a repeat with a different name
	// deduplicates on (app, kind, identity) without rewriting the row.
	dup := newWorkflowCreate("store", "orders", identity, def)
	dup.Trigger.Kind = state.WorkflowTriggerManual
	dup.Trigger.Name = "renamed-rule"
	row, inserted, err := st.CreateWorkflowExecution(ctx, dup)
	if err != nil {
		t.Fatalf("duplicate CreateWorkflowExecution: %v", err)
	}
	if inserted {
		t.Error("duplicate trigger with a new name inserted = true, want false")
	}
	if row.ID != ids[len(ids)-1] {
		t.Errorf("duplicate returned ID %q, want the original manual row %q",
			row.ID, ids[len(ids)-1])
	}
	if row.Trigger.Name != "manual-rule" {
		t.Errorf("duplicate trigger name = %q, want the stored %q",
			row.Trigger.Name, "manual-rule")
	}
	page, err := st.ListWorkflowExecutions(ctx, state.WorkflowExecutionFilter{App: "store"})
	if err != nil {
		t.Fatalf("ListWorkflowExecutions: %v", err)
	}
	if len(page) != len(kinds) {
		t.Errorf("store executions = %d, want %d (one per trigger kind)", len(page), len(kinds))
	}
}

// TestWorkflowTriggerIdentityHelperFlowsIntoDedup pins the store-level
// contract of the helper-composed event identities: distinct delivery tuples
// are distinct executions, a redelivered tuple deduplicates to the original
// row, and the helper's identity is persisted verbatim.
func TestWorkflowTriggerIdentityHelperFlowsIntoDedup(t *testing.T) {
	st := testOpenOrFail(t, newTestDSN(t))
	ctx := context.Background()
	def := workflowTestDefinition("orders", 2)

	const (
		stream = "relay:events:orders"
		group  = "relay-worker"
		rule   = "event:workflow:6:orders"
	)
	delivery := state.WorkflowEventTriggerIdentity(stream, group, "1700000000000-0", rule)
	redelivery := state.WorkflowEventTriggerIdentity(stream, group, "1700000000000-0", rule)
	nextDelivery := state.WorkflowEventTriggerIdentity(stream, group, "1700000000001-0", rule)
	if delivery != redelivery {
		t.Fatalf("redelivery identity = %q, want the stable %q", redelivery, delivery)
	}

	newEvent := func(identity string) state.WorkflowExecutionCreate {
		in := newWorkflowCreate("store", "orders", identity, def)
		in.Trigger.Kind = state.WorkflowTriggerEvent
		return in
	}
	first := createWorkflowTestExecution(t, st, newEvent(delivery))
	if got := getWorkflowExecution(t, st, first.ID); got.Trigger.Identity != delivery {
		t.Errorf("stored identity = %q, want the helper's verbatim %q",
			got.Trigger.Identity, delivery)
	}

	dup, inserted, err := st.CreateWorkflowExecution(ctx, newEvent(redelivery))
	if err != nil {
		t.Fatalf("redelivered CreateWorkflowExecution: %v", err)
	}
	if inserted || dup.ID != first.ID {
		t.Errorf("redelivered tuple = (inserted %t, id %q), want dedup to %q",
			inserted, dup.ID, first.ID)
	}

	second := createWorkflowTestExecution(t, st, newEvent(nextDelivery))
	if second.ID == first.ID {
		t.Errorf("distinct delivery tuple reused execution ID %q", first.ID)
	}
	page, err := st.ListWorkflowExecutions(ctx, state.WorkflowExecutionFilter{App: "store"})
	if err != nil {
		t.Fatalf("ListWorkflowExecutions: %v", err)
	}
	if len(page) != 2 {
		t.Errorf("store executions = %d, want 2 (one per delivery tuple)", len(page))
	}
}

// TestWorkflowDefinitionSnapshotCanonicalization proves the stored definition
// is the normalized JSONB snapshot: the step declaration order does not change
// the stored snapshot, read-back decodes to the name-sorted graph, and the
// persisted timeout is the same clamped value the derived deadline uses.
func TestWorkflowDefinitionSnapshotCanonicalization(t *testing.T) {
	dsn := newTestDSN(t)
	st := testOpenOrFail(t, dsn)
	raw := openRawDB(t, dsn)
	ctx := context.Background()

	sorted := workflowTestDefinition("orders", 2)
	reversed := workflowTestDefinition("orders", 2)
	for i, j := 0, len(reversed.Steps)-1; i < j; i, j = i+1, j-1 {
		reversed.Steps[i], reversed.Steps[j] = reversed.Steps[j], reversed.Steps[i]
	}
	if reflect.DeepEqual(sorted.Steps, reversed.Steps) {
		t.Fatal("reversed fixture still matches the sorted step order")
	}

	ordered := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "def-ordered", sorted))
	shuffled := createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "def-shuffled", reversed))

	// Both triggers persist the SAME normalized JSONB snapshot: the stored
	// definition text is identical whatever order the caller declared.
	definitionText := func(t *testing.T, id string) string {
		t.Helper()
		var stored string
		if err := raw.QueryRowContext(ctx,
			`SELECT definition::text FROM workflow_executions WHERE id = $1`,
			id).Scan(&stored); err != nil {
			t.Fatalf("read stored definition for %s: %v", id, err)
		}
		return stored
	}
	orderedText := definitionText(t, ordered.ID)
	if shuffledText := definitionText(t, shuffled.ID); shuffledText != orderedText {
		t.Errorf("definition snapshot differs by declaration order:\n%s\nvs\n%s",
			orderedText, shuffledText)
	}
	for _, id := range []string{ordered.ID, shuffled.ID} {
		got := getWorkflowExecution(t, st, id)
		if !reflect.DeepEqual(got.Definition, sorted) {
			t.Errorf("definition read-back for %s =\n%+v\nwant the name-sorted graph\n%+v",
				id, got.Definition, sorted)
		}
	}

	var jsonType string
	if err := raw.QueryRowContext(ctx,
		`SELECT jsonb_typeof(definition) FROM workflow_executions WHERE id = $1`,
		ordered.ID).Scan(&jsonType); err != nil {
		t.Fatalf("read definition type: %v", err)
	}
	if jsonType != "object" {
		t.Errorf("stored definition jsonb_typeof = %q, want object", jsonType)
	}

	// Timeout is normalized before persistence: an omitted and an over-max
	// timeout both store the clamped value the derived deadline also uses.
	clamped := []struct {
		name    string
		timeout time.Duration
		want    time.Duration
	}{
		{"zero applies the default", 0, app.DefaultWorkflowTimeout},
		{"over-max caps at the maximum",
			app.MaxWorkflowTimeout + time.Hour, app.MaxWorkflowTimeout},
	}
	for i, tc := range clamped {
		def := workflowTestDefinition("orders", 1)
		def.Timeout = tc.timeout
		created := createWorkflowTestExecution(t, st,
			newWorkflowCreate("store", "orders", fmt.Sprintf("def-clamp-%d", i), def))
		got := getWorkflowExecution(t, st, created.ID)
		if got.Definition.Timeout != tc.want {
			t.Errorf("%s: stored timeout = %v, want %v",
				tc.name, got.Definition.Timeout, tc.want)
		}
		if offset := got.Deadline.Sub(got.CreatedAt); offset != tc.want {
			t.Errorf("%s: deadline offset = %v, want %v", tc.name, offset, tc.want)
		}
	}
}
