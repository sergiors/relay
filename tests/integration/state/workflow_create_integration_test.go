//go:build integration

// Creation-side guarantees of the workflow store reachable without a frozen
// test clock: the database-authoritative clock that derives creation time,
// eligibility, and the deadline, the rejection rules that write no row at all,
// (app, trigger kind, trigger identity) deduplication including concurrent
// independent connections on the real database clock, exact JSON TEXT payload
// and occurrence-input fidelity, and the rollback behind an undeclared start
// step. The frozen-clock creation round trip and duplicate-trigger immutability
// stay with the package-local suite in internal/state.

package state_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/state"
)

// TestWorkflowExecutionDatabaseClockAuthority runs without any test clock so
// every instant comes from PostgreSQL: creation stamps track the database
// clock, one transaction uses exactly one instant, the deadline is derived
// from creation time, and a claim's lease is exactly WorkflowClaimLease after
// its own update instant. Callers supply no Now anywhere.
func TestWorkflowExecutionDatabaseClockAuthority(t *testing.T) {
	dsn := newTestDSN(t)
	st := testOpenOrFail(t, dsn)
	raw := openRawDB(t, dsn)
	ctx := context.Background()
	def := workflowTestDefinition("orders", 1)
	const tolerance = 2 * time.Second

	dbClock := func() time.Time {
		t.Helper()
		var now time.Time
		if err := raw.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			t.Fatalf("read database clock: %v", err)
		}
		return now.UTC()
	}
	within := func(got, lo, hi time.Time) bool {
		return !got.Before(lo.Add(-tolerance)) && !got.After(hi.Add(tolerance))
	}

	dbBefore := dbClock()
	clientBefore := time.Now().UTC()
	in := newWorkflowCreate("store", "orders", "db-clock", def)
	in.Input = `{"origin":"db"}`
	exec := createWorkflowTestExecution(t, st, in)
	dbAfter := dbClock()
	clientAfter := time.Now().UTC()

	if !within(exec.CreatedAt, dbBefore, dbAfter) {
		t.Errorf("created_at = %v, want within the database clock bracket [%v, %v]",
			exec.CreatedAt, dbBefore, dbAfter)
	}
	if !within(exec.CreatedAt, clientBefore, clientAfter) {
		t.Errorf("created_at = %v, want within the client bracket [%v, %v]",
			exec.CreatedAt, clientBefore, clientAfter)
	}
	if !exec.EligibleAt.Equal(exec.CreatedAt) {
		t.Errorf("eligible_at = %v, want the transaction's single instant %v",
			exec.EligibleAt, exec.CreatedAt)
	}
	if got, want := exec.Deadline.Sub(exec.CreatedAt), def.Timeout; got != want {
		t.Errorf("derived deadline offset = %v, want the definition timeout %v", got, want)
	}
	events := workflowHistoryEvents(t, st, exec.ID)
	if len(events) != 2 || !events[0].OccurredAt.Equal(exec.CreatedAt) ||
		!events[1].OccurredAt.Equal(exec.CreatedAt) {
		t.Errorf("history instants = %v, want both events at the creation instant %v",
			events, exec.CreatedAt)
	}

	if _, err := st.MarkWorkflowExecutionReady(ctx, exec.ID); err != nil {
		t.Fatalf("MarkWorkflowExecutionReady: %v", err)
	}
	clientClaimBefore := time.Now().UTC()
	claimed := claimWorkflowTestExecution(t, st, exec.ID, "worker-a", "inc-a")
	clientClaimAfter := time.Now().UTC()

	if !within(claimed.UpdatedAt, clientClaimBefore, clientClaimAfter) {
		t.Errorf("claim updated_at = %v, want within the client bracket [%v, %v]",
			claimed.UpdatedAt, clientClaimBefore, clientClaimAfter)
	}
	if got, want := claimed.Claim.LeaseUntil.Sub(claimed.UpdatedAt), state.WorkflowClaimLease; got != want {
		t.Errorf("lease = updated_at + %v, want exactly %v (one database instant per mutation)",
			want, got)
	}
	if !claimed.StartedAt.Equal(claimed.UpdatedAt) {
		t.Errorf("started_at = %v, want the claim instant %v", claimed.StartedAt, claimed.UpdatedAt)
	}
	claimEvents := workflowHistoryEvents(t, st, exec.ID)
	published := claimEvents[len(claimEvents)-2]
	if published.Event != state.WorkflowHistoryExecutionPublished {
		t.Errorf("penultimate event = %v, want execution_published", published.Event)
	}
	claimedEvent := claimEvents[len(claimEvents)-1]
	if claimedEvent.Event != state.WorkflowHistoryExecutionClaimed {
		t.Errorf("last event = %v, want execution_claimed", claimedEvent.Event)
	}
	leaseText, _ := workflowEventDetails(t, claimedEvent)["lease_until"].(string)
	leaseDetail, err := time.Parse(time.RFC3339Nano, leaseText)
	if err != nil {
		t.Fatalf("parse lease_until detail %q: %v", leaseText, err)
	}
	if !leaseDetail.Equal(claimed.Claim.LeaseUntil) {
		t.Errorf("lease_until detail = %v, want the stored lease %v",
			leaseDetail, claimed.Claim.LeaseUntil)
	}
}

// TestWorkflowExecutionCreateValidation pins the rejection rules of one
// insertion: a rejected trigger must write no row at all.
func TestWorkflowExecutionCreateValidation(t *testing.T) {
	st := testOpenOrFail(t, newTestDSN(t))

	def := workflowTestDefinition("orders", 1)
	undeclaredStart := workflowTestDefinition("orders", 1)
	undeclaredStart.Start = "ghost"
	cases := []struct {
		name string
		in   state.WorkflowExecutionCreate
	}{
		{
			name: "definition name mismatch",
			in:   newWorkflowCreate("store", "other-name", "v-1", def),
		},
		{
			name: "empty trigger identity",
			in: func() state.WorkflowExecutionCreate {
				in := newWorkflowCreate("store", "orders", "v-2", def)
				in.Trigger.Identity = " "
				return in
			}(),
		},
		{
			name: "invalid trigger kind",
			in: func() state.WorkflowExecutionCreate {
				in := newWorkflowCreate("store", "orders", "v-3", def)
				in.Trigger.Kind = "webhook"
				return in
			}(),
		},
		{
			name: "invalid input JSON",
			in: func() state.WorkflowExecutionCreate {
				in := newWorkflowCreate("store", "orders", "v-4", def)
				in.Input = `{"broken":`
				return in
			}(),
		},
		{
			name: "metadata is not an object",
			in: func() state.WorkflowExecutionCreate {
				in := newWorkflowCreate("store", "orders", "v-6", def)
				in.Metadata = json.RawMessage(`[1,2]`)
				return in
			}(),
		},
		{
			name: "definition without steps",
			in: newWorkflowCreate("store", "orders", "v-7",
				app.Workflow{Name: "orders", Start: "load"}),
		},
		{
			name: "start step not declared",
			in:   newWorkflowCreate("store", "orders", "v-8", undeclaredStart),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := st.CreateWorkflowExecution(context.Background(), tc.in); err == nil {
				t.Fatal("CreateWorkflowExecution = nil error, want rejection")
			}
		})
	}

	page, err := st.ListWorkflowExecutions(context.Background(), state.WorkflowExecutionFilter{App: "store"})
	if err != nil {
		t.Fatalf("ListWorkflowExecutions: %v", err)
	}
	if len(page) != 0 {
		t.Fatalf("rejected creations persisted %d rows, want 0", len(page))
	}
}

// TestWorkflowExecutionTriggerDedupConcurrent races the same trigger through
// two independent connections (two handles, two pools) on the real database
// clock: exactly one insert wins per round and both callers observe the same
// execution.
func TestWorkflowExecutionTriggerDedupConcurrent(t *testing.T) {
	dsn := newTestDSN(t)
	first := testOpenOrFail(t, dsn)
	second := testOpenOrFail(t, dsn)
	handles := []*state.State{first, second}

	const rounds = 6
	type createResult struct {
		exec     state.WorkflowExecution
		inserted bool
		err      error
	}
	for round := 0; round < rounds; round++ {
		in := newWorkflowCreate("store", "orders",
			fmt.Sprintf("concurrent-%d", round),
			workflowTestDefinition("orders", 1))
		start := make(chan struct{})
		results := make([]createResult, len(handles))
		var wg sync.WaitGroup
		for i, handle := range handles {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				exec, inserted, err := handle.CreateWorkflowExecution(context.Background(), in)
				results[i] = createResult{exec: exec, inserted: inserted, err: err}
			}()
		}
		close(start)
		wg.Wait()

		insertedCount := 0
		for i, res := range results {
			if res.err != nil {
				t.Fatalf("round %d handle %d: CreateWorkflowExecution: %v", round, i, res.err)
			}
			if res.inserted {
				insertedCount++
			}
			if res.exec.ID != results[0].exec.ID {
				t.Fatalf("round %d handle %d returned ID %q, want the shared %q",
					round, i, res.exec.ID, results[0].exec.ID)
			}
		}
		if insertedCount != 1 {
			t.Fatalf("round %d: %d inserts won, want exactly 1", round, insertedCount)
		}
	}

	page, err := first.ListWorkflowExecutions(context.Background(),
		state.WorkflowExecutionFilter{App: "store"})
	if err != nil {
		t.Fatalf("ListWorkflowExecutions: %v", err)
	}
	if len(page) != rounds {
		t.Fatalf("store executions = %d, want %d (one per identity)", len(page), rounds)
	}
}

// TestWorkflowExecutionPayloadTextFidelity proves input, initial payload, and
// the start occurrence's input are stored as exact TEXT: scalars, null,
// duplicate keys, key order, whitespace, escaped U+0000, and
// extreme-but-valid numbers all round-trip byte-for-byte where JSONB would
// canonicalize or reject them. An empty value stores the JSON null default.
func TestWorkflowExecutionPayloadTextFidelity(t *testing.T) {
	st := testOpenOrFail(t, newTestDSN(t))
	def := workflowTestDefinition("orders", 1)

	// Escapes are built at runtime so the test source itself carries no
	// backslash-escape sequences under test.
	backslash := string([]byte{0x5c})
	nulEscape := backslash + "u0000"
	snowEscape := backslash + "u2603"
	smileEscape := backslash + "ud83d" + backslash + "ude00"

	cases := []struct {
		name  string
		input string
	}{
		{"scalars", `42`},
		{"boolean and string", `true`},
		{"key order and duplicate keys", `{"b":1,"a":2,"b":3}`},
		{"escaped NUL", `{"nul":"` + nulEscape + `","ok":1}`},
		{
			"extreme valid numbers",
			`{"big":1e308,"tiny":-1.0e-308,"bigint":123456789012345678901234567890,"precise":1.0000000000000000000000000000001}`,
		},
		{"whitespace preserved", "{\n\t\"a\": 1,\n  \"b\": 2\n}"},
		{"unicode escapes", `{"snow":"` + snowEscape + `","pair":"` + smileEscape + `"}`},
		{"empty stores JSON null", ""},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := newWorkflowCreate("store", "orders",
				fmt.Sprintf("fidelity-%d", i), def)
			in.Input = tc.input
			wantInput := tc.input
			if wantInput == "" {
				wantInput = "null"
			}
			created := createWorkflowTestExecution(t, st, in)
			if created.Input != wantInput {
				t.Errorf("input = %q, want exact bytes %q", created.Input, wantInput)
			}
			if created.Payload != wantInput {
				t.Errorf("payload = %q, want exact bytes %q", created.Payload, wantInput)
			}
			steps := mustListSteps(t, st, created.ID)
			if len(steps) != 1 {
				t.Fatalf("occurrences = %d, want 1", len(steps))
			}
			if steps[0].Input != wantInput {
				t.Errorf("occurrence input = %q, want the exact input %q",
					steps[0].Input, wantInput)
			}
		})
	}
}

// TestWorkflowExecutionStartStepMustBeDeclared pins that a definition whose
// start step is missing writes no row (the rollback inside creation).
func TestWorkflowExecutionStartStepMustBeDeclared(t *testing.T) {
	st := testOpenOrFail(t, newTestDSN(t))
	def := workflowTestDefinition("orders", 1)
	def.Start = "ghost"
	if _, _, err := st.CreateWorkflowExecution(context.Background(),
		newWorkflowCreate("store", "orders", "ghost-start", def)); !errors.Is(err, state.ErrWorkflowInvalidState) {
		t.Fatalf("create with an undeclared start step error = %v, want ErrWorkflowInvalidState", err)
	}
	page, err := st.ListWorkflowExecutions(context.Background(), state.WorkflowExecutionFilter{App: "store"})
	if err != nil {
		t.Fatalf("ListWorkflowExecutions: %v", err)
	}
	if len(page) != 0 {
		t.Fatalf("undeclared start persisted %d rows, want 0", len(page))
	}
}
