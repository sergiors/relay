//go:build integration

// Presence consistency between task results and the occurrence's derived
// output: a successful settlement requires exact JSON (the text "null" is a
// captured JSON null), non-success attempts have SQL NULL, and the schema
// enforces that only a succeeded attempt carries a result and that an occurrence
// has at most one succeeded attempt.

package state_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"relay/internal/state"
)

// TestWorkflowPresenceConsistencySQLNullVsJSONNull settles explicit JSON null
// and definitive failure attempts through the API, rejects an empty successful
// result, and verifies the raw columns agree with the presence flags, then
// proves the schema CHECK rejects a presence or reference violation written
// directly.
func TestWorkflowPresenceConsistencySQLNullVsJSONNull(t *testing.T) {
	dsn := newTestDSN(t)
	st := testOpenOrFail(t, dsn)
	// The schema probes need an independent connection: the production pool is
	// private to relay/internal/state, and the same search_path reaches
	// exactly the same per-test schema.
	raw := openRawDB(t, dsn)
	ctx := context.Background()
	def := workflowTestDefinition("orders", 2)

	// drive runs one fresh execution to a started first attempt. The rows of
	// earlier rounds keep their leases active, so each claim picks only the new
	// execution.
	drive := func(identity string) (state.WorkflowExecution, int64) {
		t.Helper()
		exec, _ := startWorkflowFirstAttempt(t, st, def, "store", identity)
		attempts := mustListAttempts(t, st, exec.ID)
		if len(attempts) != 1 {
			t.Fatalf("%s: attempts after start = %d, want 1", identity, len(attempts))
		}
		return exec, attempts[0].Sequence
	}

	attemptPresence := func(t *testing.T, id string) (bool, sql.NullString) {
		t.Helper()
		var result sql.NullString
		if err := raw.QueryRowContext(ctx,
			`SELECT result FROM workflow_task_attempts
			 WHERE execution_id = $1`, id,
		).Scan(&result); err != nil {
			t.Fatalf("read attempt presence for %s: %v", id, err)
		}
		return result.Valid, result
	}

	// Given: an attempt settled with an explicit JSON null.
	nullExec, nullSeq := drive("presence-null")
	if _, _, err := st.CompleteWorkflowTaskAttempt(ctx, state.WorkflowTaskAttemptSuccess{
		Fence:           workflowFenceOf(nullExec),
		AttemptSequence: nullSeq,
		Result:          "null",
	}); err != nil {
		t.Fatalf("settle JSON null result: %v", err)
	}
	// Then: flag true and the exact four bytes "null", never SQL NULL, and
	// the occurrence derives that attempt as its output owner.
	hasResult, result := attemptPresence(t, nullExec.ID)
	if !hasResult || !result.Valid || result.String != "null" {
		t.Errorf("null attempt presence = (%t, %v), want (true, the text \"null\")",
			hasResult, result)
	}
	nullRead := mustListAttempts(t, st, nullExec.ID)
	if !nullRead[0].HasResult || nullRead[0].Result != "null" {
		t.Errorf("null attempt readback = (%t, %q), want the present JSON null",
			nullRead[0].HasResult, nullRead[0].Result)
	}
	nullSteps := mustListSteps(t, st, nullExec.ID)
	if nullSteps[0].OutputAttemptSequence != nullSeq ||
		!nullSteps[0].HasOutput || nullSteps[0].Output != "null" {
		t.Errorf("null occurrence readback = (%d, %t, %q), want attempt %d with JSON null",
			nullSteps[0].OutputAttemptSequence, nullSteps[0].HasOutput,
			nullSteps[0].Output, nullSeq)
	}

	// Given: a definitively failed attempt carries no result at all.
	failExec, failSeq := drive("presence-failed")
	if _, _, err := st.FailWorkflowTaskAttempt(ctx, state.WorkflowTaskAttemptFailure{
		Fence:           workflowFenceOf(failExec),
		AttemptSequence: failSeq,
		Error:           "boom",
		Disposition:     state.WorkflowTaskFailureExhausted,
	}); err != nil {
		t.Fatalf("settle failed attempt: %v", err)
	}
	if hasResult, result := attemptPresence(t, failExec.ID); hasResult || result.Valid {
		t.Errorf("failed attempt presence = (%t, %v), want (false, SQL NULL)",
			hasResult, result)
	}
	failSteps := mustListSteps(t, st, failExec.ID)
	if failSteps[0].OutputAttemptSequence != 0 || failSteps[0].HasOutput ||
		failSteps[0].Output != "" {
		t.Errorf("failed occurrence readback = (%d, %t, %q), want no output",
			failSteps[0].OutputAttemptSequence, failSteps[0].HasOutput,
			failSteps[0].Output)
	}

	// Given: an attempt presented for successful settlement without a result.
	// Then: the API rejects it before writing, because Runtime always captures
	// a handler result (an absent return is the text "null").
	emptyExec, emptySeq := drive("presence-empty")
	_, _, err := st.CompleteWorkflowTaskAttempt(ctx, state.WorkflowTaskAttemptSuccess{
		Fence:           workflowFenceOf(emptyExec),
		AttemptSequence: emptySeq,
		Result:          "",
	})
	if err == nil || !strings.Contains(err.Error(), "required") {
		t.Fatalf("empty successful result error = %v, want a required-result rejection", err)
	}
	if hasResult, result := attemptPresence(t, emptyExec.ID); hasResult || result.Valid {
		t.Errorf("rejected attempt presence = (%t, %v), want (false, SQL NULL)",
			hasResult, result)
	}
	if attempts := mustListAttempts(t, st, emptyExec.ID); len(attempts) != 1 ||
		attempts[0].Status != state.WorkflowTaskAttemptRunning || attempts[0].HasResult {
		t.Errorf("attempt after empty-result rejection = %+v, want the running attempt",
			attempts)
	}
	if steps := mustListSteps(t, st, emptyExec.ID); len(steps) != 1 ||
		steps[0].Status != state.WorkflowStepRunning {
		t.Errorf("occurrence after empty-result rejection = %+v, want the running step",
			steps)
	}

	// Then: the schema rejects a duplicate successful attempt, a result on a
	// non-succeeded attempt, and a successful attempt without a result written
	// directly.
	stamp := time.Now().UTC()
	nullRow := getWorkflowExecution(t, st, nullExec.ID)
	nullOccurrence := nullRow.CurrentStepSequence
	emptyRow := getWorkflowExecution(t, st, emptyExec.ID)
	emptyOccurrence := emptyRow.CurrentStepSequence
	rejected := []struct {
		name    string
		query   string
		args    []any
		wantErr string
	}{
		{
			"second successful attempt for one occurrence",
			`INSERT INTO workflow_task_attempts
				(execution_id, sequence, step_sequence, attempt, status, started_at,
				 finished_at, error, result, metadata)
			 VALUES ($1, $2, $3, 99, 'succeeded', $4, $4, '', '{}', '{}'::jsonb)`,
			[]any{nullExec.ID, nullOccurrence + 100, nullOccurrence, stamp},
			"unique constraint",
		},
		{
			"failed attempt carries a result",
			`INSERT INTO workflow_task_attempts
				(execution_id, sequence, step_sequence, attempt, status, started_at,
				 finished_at, error, result, metadata)
			 VALUES ($1, $2, $3, 99, 'failed', $4, $4, 'boom', '{}', '{}'::jsonb)`,
			[]any{nullExec.ID, nullOccurrence + 102, nullOccurrence, stamp},
			"check constraint",
		},
		{
			"running attempt carries a result",
			`INSERT INTO workflow_task_attempts
				(execution_id, sequence, step_sequence, attempt, status, started_at,
				 finished_at, error, result, metadata)
			 VALUES ($1, $2, $3, 98, 'running', $4, NULL, '', '{}', '{}'::jsonb)`,
			[]any{nullExec.ID, nullOccurrence + 103, nullOccurrence, stamp},
			"check constraint",
		},
		{
			"successful attempt without a result",
			`INSERT INTO workflow_task_attempts
				(execution_id, sequence, step_sequence, attempt, status, started_at,
				 finished_at, error, result, metadata)
			 VALUES ($1, $2, $3, 99, 'succeeded', $4, $4, '', NULL, '{}'::jsonb)`,
			[]any{emptyExec.ID, emptyOccurrence + 104, emptyOccurrence, stamp},
			"check constraint",
		},
	}
	for _, tc := range rejected {
		_, err := raw.ExecContext(ctx, tc.query, tc.args...)
		if err == nil {
			t.Errorf("%s: violating insert accepted, want a %s rejection",
				tc.name, tc.wantErr)
			continue
		}
		if !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: insert error = %v, want a %s rejection",
				tc.name, err, tc.wantErr)
		}
	}

	// No violating row survived any rejected insert.
	if steps := mustListSteps(t, st, nullExec.ID); len(steps) != 1 {
		t.Errorf("null occurrence rows after rejected inserts = %d, want 1", len(steps))
	}
	if attempts := mustListAttempts(t, st, nullExec.ID); len(attempts) != 1 {
		t.Errorf("null attempt rows after rejected inserts = %d, want 1", len(attempts))
	}
	if steps := mustListSteps(t, st, emptyExec.ID); len(steps) != 1 {
		t.Errorf("empty occurrence rows after rejected inserts = %d, want 1", len(steps))
	}
	if attempts := mustListAttempts(t, st, emptyExec.ID); len(attempts) != 1 {
		t.Errorf("empty attempt rows after rejected inserts = %d, want 1", len(attempts))
	}

	// The untouched null row still has exactly its committed attempt.
	if untouched := mustListAttempts(t, st, nullExec.ID); len(untouched) != 1 ||
		untouched[0].Sequence != nullSeq {
		t.Errorf("null row attempts after rejected inserts = %+v, want untouched", untouched)
	}
}
