//go:build integration

// Final-schema initialization guarantees for the workflow tables: a fresh init
// creates only the current columns, repeated init is idempotent (no duplicated
// constraints, same column set), and reinitializing an existing Relay schema
// preserves unrelated tables and rows. Concurrent initialization is covered by
// TestIntegrationConcurrentSchemaInit (internal/state). No intermediate
// schema shape is migrated.

package state_test

import (
	"context"
	"database/sql"
	"testing"
)

// workflowSchemaColumns lists the columns one final schema init must provide
// (and the removed intermediate columns it must not expose).
var workflowSchemaColumns = []struct {
	table  string
	column string
	want   bool
}{
	{"workflow_executions", "terminal_reason", true},
	{"workflow_executions", "payload", false},
	{"workflow_executions", "publication_state", false},
	{"workflow_executions", "publication_generation", false},
	{"workflow_executions", "status", false},
	{"workflow_executions", "definition_hash", false},
	{"workflow_step_occurrences", "failure_count", true},
	{"workflow_step_occurrences", "output_attempt_sequence", false},
	{"workflow_step_occurrences", "selected_branch", false},
	{"workflow_step_occurrences", "has_output", false},
	{"workflow_task_attempts", "has_result", false},
}

func workflowColumnExists(t *testing.T, db *sql.DB, table, column string) bool {
	t.Helper()
	var exists bool
	if err := db.QueryRowContext(context.Background(),
		`SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = current_schema()
			  AND table_name = $1 AND column_name = $2)`,
		table, column).Scan(&exists); err != nil {
		t.Fatalf("probe column %s.%s: %v", table, column, err)
	}
	return exists
}

func workflowIndexExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var exists bool
	if err := db.QueryRowContext(context.Background(),
		`SELECT EXISTS (
			SELECT 1 FROM pg_indexes
			WHERE schemaname = current_schema() AND indexname = $1)`,
		name).Scan(&exists); err != nil {
		t.Fatalf("probe index %s: %v", name, err)
	}
	return exists
}

func workflowCheckConstraintCount(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM pg_constraint
		 WHERE conrelid = to_regclass($1) AND contype = 'c'`,
		table).Scan(&count); err != nil {
		t.Fatalf("count constraints of %s: %v", table, err)
	}
	return count
}

func assertWorkflowSchemaShape(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, column := range workflowSchemaColumns {
		if got := workflowColumnExists(t, db, column.table, column.column); got != column.want {
			t.Errorf("column %s.%s exists = %t, want %t",
				column.table, column.column, got, column.want)
		}
	}
	if !workflowIndexExists(t, db, "workflow_task_attempts_success") {
		t.Error("workflow_task_attempts_success partial unique index is missing")
	}
	if !workflowIndexExists(t, db, "workflow_executions_claimable") {
		t.Error("workflow_executions_claimable due-discovery index is missing")
	}
	for _, removed := range []string{
		"workflow_executions_publication",
		"workflow_executions_publication_due",
	} {
		if workflowIndexExists(t, db, removed) {
			t.Errorf("removed index %s still exists", removed)
		}
	}
}

// TestWorkflowSchemaRepeatedInitIsIdempotent proves a second init on an
// already-initialized schema succeeds without changing the workflow tables:
// the column set stays the same, no constraint is duplicated, and the normal
// API still writes afterwards.
func TestWorkflowSchemaRepeatedInitIsIdempotent(t *testing.T) {
	dsn := newTestDSN(t)
	testOpenOrFail(t, dsn)
	db := openRawDB(t, dsn)
	assertWorkflowSchemaShape(t, db)

	tables := []string{
		"workflow_executions",
		"workflow_step_occurrences",
		"workflow_task_attempts",
		"workflow_history",
	}
	before := make(map[string]int, len(tables))
	for _, table := range tables {
		before[table] = workflowCheckConstraintCount(t, db, table)
		if before[table] == 0 {
			t.Fatalf("table %s has no check constraints after the first init", table)
		}
	}

	// Open runs the idempotent schema initialization, so a second handle on
	// the same schema is exactly a repeated initSchema.
	st := testOpenOrFail(t, dsn)
	assertWorkflowSchemaShape(t, db)
	for _, table := range tables {
		if after := workflowCheckConstraintCount(t, db, table); after != before[table] {
			t.Errorf("%s check constraints after repeated init = %d, want %d (no duplicates)",
				table, after, before[table])
		}
	}

	// The re-initialized schema still accepts normal workflow writes.
	createWorkflowTestExecution(t, st,
		newWorkflowCreate("store", "orders", "after-reinit",
			workflowTestDefinition("orders", 1)))
}

// TestWorkflowSchemaInitPreservesExistingRelayRows proves direct final-schema
// initialization keeps unrelated Relay tables and their data intact. The schema
// is created first, rows are written, and a repeated init must neither drop nor
// reset them.
func TestWorkflowSchemaInitPreservesExistingRelayRows(t *testing.T) {
	dsn := newTestDSN(t)
	testOpenOrFail(t, dsn)
	db := openRawDB(t, dsn)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `
		INSERT INTO apps (name, data, updated_at, fencing_token)
		VALUES ('keep', '{"status":"ready"}'::jsonb, CURRENT_TIMESTAMP, 0)`); err != nil {
		t.Fatalf("seed apps row: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO schedule_pending (id, data, attempts, expires_at_ms)
		VALUES ('keep-occurrence', '{"app":"keep"}'::jsonb, 3, 1)`); err != nil {
		t.Fatalf("seed schedule_pending row: %v", err)
	}

	testOpenOrFail(t, dsn)

	var apps int
	if err := db.QueryRowContext(ctx,
		`SELECT count(*) FROM apps WHERE name = 'keep'`).Scan(&apps); err != nil {
		t.Fatalf("read apps row: %v", err)
	}
	if apps != 1 {
		t.Errorf("apps rows after init = %d, want the seeded row preserved", apps)
	}

	var attempts int
	if err := db.QueryRowContext(ctx,
		`SELECT attempts FROM schedule_pending WHERE id = 'keep-occurrence'`,
	).Scan(&attempts); err != nil {
		t.Fatalf("read schedule_pending row: %v", err)
	}
	if attempts != 3 {
		t.Errorf("schedule_pending attempts after init = %d, want 3 preserved", attempts)
	}
}
