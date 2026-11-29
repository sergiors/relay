//go:build integration

// Shared fixtures for the black-box state integration suite: schema-isolated
// handle openers (through testutil's per-test schemas), desired-generation
// fencing helpers, and the app-template builders. Everything here drives
// exported production API only; the private transaction, lock, and ownership
// seams stay with the package-local tests in internal/state.
package state_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"relay/internal/app"
	"relay/internal/state"
	"relay/internal/testutil"
)

// newTestDSN creates a fresh isolated schema and returns a DSN pinned to it.
// It fails (never skips) when PostgreSQL is unreachable, exactly like the
// package-local suite: these tests are meaningless without a real database.
func newTestDSN(t *testing.T) string {
	t.Helper()
	return testutil.NewStateDSN(t)
}

// testOpen opens a state handle on dsn and registers its close. It mirrors the
// production Open signature shape (*State, error) so call sites that already
// handle the error read unchanged.
func testOpen(t *testing.T, dsn string) (*state.State, error) {
	t.Helper()
	st, err := state.Open(context.Background(), state.Options{DSN: dsn})
	if err == nil {
		t.Cleanup(func() { _ = st.Close() })
	}
	return st, err
}

func testOpenOrFail(t *testing.T, dsn string) *state.State {
	t.Helper()
	st, err := testOpen(t, dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return st
}

// openTestStateOn opens a state handle on an existing schema-pinned dsn with
// the suite's debug logger installed.
func openTestStateOn(t *testing.T, dsn string) *state.State {
	t.Helper()
	st := testOpenOrFail(t, dsn)
	st.SetLogger(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	return st
}

// openTestState is the shared helper most tests use: a fresh isolated schema
// with a debug logger installed.
func openTestState(t *testing.T) *state.State {
	t.Helper()
	return openTestStateOn(t, newTestDSN(t))
}

// openRawDB opens an independent database/sql connection on the schema-pinned
// dsn for the suite's direct-SQL assertions (native column types, row
// corruption). The production handle's pool is private to relay/internal/state;
// an independent connection on the same search_path reaches exactly the same
// per-test schema, so the SQL under test is unchanged. It fails (never skips)
// when the schema cannot be reached.
func openRawDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open raw connection: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// openWithIdentity opens a state handle on dsn scoped to a node identity
// (NodeID + Instance) and registers its close. It is the identity-aware
// companion of testOpenOrFail for the ownership/fencing tests.
func openWithIdentity(t *testing.T, dsn, nodeID, instance string) *state.State {
	t.Helper()
	st, err := state.Open(context.Background(), state.Options{DSN: dsn, NodeID: nodeID, Instance: instance})
	if err != nil {
		t.Fatalf("open with identity (%s/%s): %v", nodeID, instance, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func randHex(t *testing.T) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return hex.EncodeToString(b[:])
}

// uniqueNodeID returns a node identity unique to this test.
// PostgreSQL session advisory locks are database-wide: the per-test schemas do
// not namespace them, so a fixed owner shared with another test running
// concurrently in ANY package would make the second Open fail as "already in
// use".
func uniqueNodeID(t *testing.T, prefix string) string {
	t.Helper()
	return prefix + "-" + randHex(t)
}

// seedFencingToken persists fn's desired generation and returns the exact
// fencing token that write stored. Guarded writes (success, failure, status,
// removal) must carry this fencing token: zero is a failed desired write and
// never persists.
func seedFencingToken(t *testing.T, st *state.State, fn app.App) state.FencingToken {
	t.Helper()
	fencingToken, err := st.RecordDiscovered(context.Background(), fn)
	return requireFencingTokenResult(t, fn.Name, fencingToken, err)
}

// seedFencingTokenWithFingerprint is seedFencingToken with a caller-supplied
// desired fingerprint.
func seedFencingTokenWithFingerprint(t *testing.T, st *state.State, fn app.App, fingerprint string) state.FencingToken {
	t.Helper()
	fencingToken, err := st.RecordDiscoveredWithFingerprint(context.Background(), fn, fingerprint)
	return requireFencingTokenResult(t, fn.Name, fencingToken, err)
}

func requireDesired(t *testing.T, name string, write func() (state.FencingToken, error)) state.FencingToken {
	t.Helper()
	fencingToken, err := write()
	return requireFencingTokenResult(t, name, fencingToken, err)
}

func requireFencingTokenResult(t *testing.T, name string, fencingToken state.FencingToken, err error) state.FencingToken {
	t.Helper()
	if err != nil {
		t.Fatalf("desired-generation write for %q: %v", name, err)
	}
	return requireFencingToken(t, name, fencingToken)
}

func requireWrite(t *testing.T, name string, write func() (bool, error)) bool {
	t.Helper()
	landed, err := write()
	if err != nil {
		t.Fatalf("state write for %q: %v", name, err)
	}
	return landed
}

func requireFencingToken(t *testing.T, name string, fencingToken state.FencingToken) state.FencingToken {
	t.Helper()
	if fencingToken <= 0 {
		t.Fatalf("desired-generation write for %q returned fencing token %d, want positive",
			name, fencingToken)
	}
	return fencingToken
}

func mustTemplate(t *testing.T, s string) *app.Template {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(s))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return tmpl
}

func fnFor(t *testing.T, name string, tmpl *app.Template) app.App {
	t.Helper()
	return app.App{Name: name, Dir: filepath.Join(t.TempDir(), name), Template: tmpl}
}

const twoHandlerTmpl = `runtime: python3.14
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
    timeout: 6s
  - handler: events.updated.handler
    pattern:
      event_name: [MODIFY]
    timeout: 20s
`

// tableExists reports whether table is present in the schema db is pinned to.
func tableExists(t *testing.T, db *sql.DB, table string) bool {
	t.Helper()
	var n int
	err := db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1`, table).Scan(&n)
	if err != nil {
		t.Fatalf("check table %s: %v", table, err)
	}
	return n > 0
}

// tableColumnSet returns the set of column names of table using a zero-row
// SELECT through an independent connection, so tests can pin the current
// schema shape without a production schema-introspection helper.
func tableColumnSet(t *testing.T, db *sql.DB, table string) map[string]bool {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), "SELECT * FROM "+table+" LIMIT 0")
	if err != nil {
		t.Fatalf("read %s columns: %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns of %s: %v", table, err)
	}
	set := make(map[string]bool, len(cols))
	for _, col := range cols {
		set[col] = true
	}
	return set
}

// captureStateLogger opens a state handle on a fresh isolated schema whose
// debug log output lands in a testutil.SyncBuffer, for tests that assert no
// lock/serialize error surfaced under concurrency.
func captureStateLogger(t *testing.T) (*state.State, *testutil.SyncBuffer) {
	t.Helper()
	st := openTestStateOn(t, newTestDSN(t))
	buf := &testutil.SyncBuffer{}
	st.SetLogger(slog.New(slog.NewTextHandler(buf, nil)))
	return st, buf
}

// assertNoBusy fails the test if the captured log contains any lock/serialize
// error: PostgreSQL's "deadlock detected" or "could not serialize access due to
// concurrent update" must never surface from Relay's short writes.
func assertNoBusy(t *testing.T, buf *testutil.SyncBuffer) {
	t.Helper()
	s := buf.String()
	for _, bad := range []string{"could not serialize", "deadlock detected"} {
		if strings.Contains(s, bad) {
			t.Fatalf("lock/serialize error %q surfaced under concurrency:\n%s", bad, s)
		}
	}
}

// statusEvent is one observer notification.
type statusEvent struct {
	name   string
	status string
}

// boomErr is the canned failure the failure-path tests record.
type boomErr struct{}

func (*boomErr) Error() string { return "boom" }

// recordingObserver returns an observer that appends every notification and a
// pointer to the collected events.
func recordingObserver() (func(name, status string), *[]statusEvent) {
	var events []statusEvent
	return func(name, status string) {
		events = append(events, statusEvent{name: name, status: status})
	}, &events
}
