//go:build integration

// Runtime image selection state — the startup-only runtime base-image pin
// table. A missing row means UNPINNED: the worker keeps its historical
// configured base-image behavior. These tests pin the read/compare-and-swap
// contract the worker's startup read and a future writer rely on against real
// PostgreSQL, including the schema's own CHECK/PK enforcement and durability
// across State close/reopen, all through the exported API.
//
// The package-local suite injected State's private clock for exact SelectedAt
// assertions; these black-box tests instead bracket the process clock around
// each write — SelectedAt is rendered from State's clock read on the test
// goroutine inside the call, so monotonic reads taken immediately before and
// after bound it exactly — or pin a sentinel timestamp through an independent
// connection (openRawDB) before a swap so a rewrite is observable. The
// database-wide advisory locks are addressed through a mirrored key mapping,
// the same self-pinning pattern the dependency-image suite uses.
package state_test

import (
	"context"
	"errors"
	"hash/fnv"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/state"
)

// openSelectionState is an ownerless handle on a fresh isolated schema.
func openSelectionState(t *testing.T) *state.State {
	t.Helper()
	return openTestState(t)
}

func selectionFixture(runtimeID, digest string) state.RuntimeImageSelection {
	return state.RuntimeImageSelection{
		RuntimeID:   runtimeID,
		SourceImage: "python:3.14-slim",
		Digest:      digest,
	}
}

func validRuntimeDigest(seed byte) string {
	// A valid "sha256:<64 lowercase hex>" index digest derived from seed so the
	// tests can distinguish rows without inventing magic strings.
	const hexChars = "0123456789abcdef"
	d := "sha256:"
	for i := 0; i < 64; i++ {
		d += string(hexChars[int((seed+byte(i))%16)])
	}
	return d
}

// requireSelectedAtWithin fails unless SelectedAt (RFC3339, second precision)
// falls inside the [lo, hi] window the test bracketed around the write call.
// The rendered value is floored to its second, so lo is floored too: the stored
// instant is produced by State's clock on this goroutine inside the call under
// test, and the monotonic reads bracket it exactly.
func requireSelectedAtWithin(t *testing.T, selectedAt string, lo, hi time.Time) {
	t.Helper()
	got, err := time.Parse(time.RFC3339, selectedAt)
	if err != nil {
		t.Fatalf("SelectedAt %q: %v", selectedAt, err)
	}
	floor, ceiling := lo.UTC().Truncate(time.Second), hi.UTC()
	if got.Before(floor) || got.After(ceiling) {
		t.Fatalf("SelectedAt = %v, want within [%v,%v]", got, floor, ceiling)
	}
}

// runtimeSelectionLockNamespace mirrors the production high-order advisory-lock
// key of the per-runtime selection locks: 3 partitions selections from app=1,
// dependency-image=2, and the schema-init single-bigint lock (see the mirrored
// namespace-2 constant the dependency-image suite already carries). The probe
// tests self-pin this mapping: with a wrong namespace or key they observe no
// lock (or the wrong one) and fail closed.
const runtimeSelectionLockNamespace int32 = 3

// runtimeSelectionKeyFor replicates the production per-runtime advisory-key
// mapping (FNV-1a 32 over the runtime ID, the low-order half of the two-int
// form) so the test can address the exact pg_locks row / try-lock target from
// an independent connection. It must match state's selection lock key
// byte-for-byte or the test would probe a non-existent lock — the pg_locks wait
// observation pins that: with a wrong key the CAS waiter never appears and the
// test fails closed at its timeout.
func runtimeSelectionKeyFor(runtimeID string) int32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(runtimeID))
	return int32(h.Sum32())
}

// An unpinned runtime is a MISSING row: the startup read on a fresh database is
// an empty result, never an error.
func TestReadRuntimeImageSelectionsEmptyMeansUnpinned(t *testing.T) {
	st := openSelectionState(t)

	// When: the worker's startup read runs before any selection was written.
	selections, err := st.ReadRuntimeImageSelections(context.Background())

	// Then: no selections and no error — every runtime is unpinned.
	if err != nil {
		t.Fatalf("read on a fresh database: %v", err)
	}
	if len(selections) != 0 {
		t.Fatalf("fresh database returned %d selections, want 0 (every runtime unpinned)", len(selections))
	}
}

// A compare-and-swap against expected generation 0 inserts the FIRST row at
// generation 1 and stamps State's clock instant as SelectedAt (bracketed by
// monotonic reads taken immediately around the call).
func TestCASInsertsGenerationOneIntoUnpinnedRuntime(t *testing.T) {
	st := openSelectionState(t)

	// When: the runtime is unpinned and a writer selects a pin (expected 0 =
	// absent).
	before := time.Now()
	got, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.14", validRuntimeDigest(1)), 0)
	after := time.Now()

	// Then: the write wins at generation 1 with the write-time timestamp.
	if err != nil {
		t.Fatalf("insert at expected generation 0: %v", err)
	}
	if got.Generation != 1 {
		t.Fatalf("returned generation = %d, want 1 (first selection)", got.Generation)
	}
	requireSelectedAtWithin(t, got.SelectedAt, before, after)
	if got.RuntimeID != "python3.14" || got.SourceImage != "python:3.14-slim" {
		t.Fatalf("returned identity = %+v, want the written selection", got)
	}

	// And: the persisted row round-trips every field.
	rows, err := st.ReadRuntimeImageSelections(context.Background())
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("read back %d rows, want exactly the inserted one", len(rows))
	}
	if rows[0] != got {
		t.Fatalf("persisted row = %+v, want %+v (field-for-field)", rows[0], got)
	}
}

// A writer racing against an existing row with expected generation 0 loses its
// swap: the row is already pinned, and the loss is reported as the distinct
// ErrRuntimeImageSelectionConflict, not a database error.
func TestCASAtExpectedZeroConflictsWhenRuntimeAlreadyPinned(t *testing.T) {
	st := openSelectionState(t)
	if _, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.14", validRuntimeDigest(1)), 0); err != nil {
		t.Fatalf("fixture insert: %v", err)
	}

	// When: another writer also treats the runtime as unpinned.
	got, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.14", validRuntimeDigest(2)), 0)

	// Then: the swap conflicts and the original pin is untouched.
	if !errors.Is(err, state.ErrRuntimeImageSelectionConflict) {
		t.Fatalf("second insert at expected 0 = (%+v, %v), want ErrRuntimeImageSelectionConflict", got, err)
	}
	rows, err := st.ReadRuntimeImageSelections(context.Background())
	if err != nil || len(rows) != 1 {
		t.Fatalf("read back after conflict: (%d rows, %v), want the unmodified row", len(rows), err)
	}
	if rows[0].Generation != 1 || rows[0].Digest != validRuntimeDigest(1) {
		t.Fatalf("conflicting writer mutated the pinned row: %+v", rows[0])
	}
}

// A positive expected generation updates the row only when it still matches,
// advancing generation by one and replacing source/digest/selected_at in place
// — the sentinel selection timestamp staged through the independent connection
// must be rewritten to the swap's own write instant.
func TestCASUpdatesExpectedGenerationAndAdvancesByOne(t *testing.T) {
	dsn := newTestDSN(t)
	st := openTestStateOn(t, dsn)
	raw := openRawDB(t, dsn)
	if _, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.14", validRuntimeDigest(1)), 0); err != nil {
		t.Fatalf("fixture insert: %v", err)
	}
	const sentinel = "2000-01-01T00:00:00Z"
	if _, err := raw.ExecContext(context.Background(),
		`UPDATE runtime_image_selections SET selected_at = $1 WHERE runtime_id = 'python3.14'`,
		sentinel); err != nil {
		t.Fatalf("stage sentinel timestamp: %v", err)
	}

	// When: the writer swaps the current generation 1 to a new pin.
	before := time.Now()
	got, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		state.RuntimeImageSelection{RuntimeID: "python3.14", SourceImage: "python:3.15-slim", Digest: validRuntimeDigest(9)}, 1)
	after := time.Now()

	// Then: the row advances to generation 2 and carries the new values.
	if err != nil {
		t.Fatalf("update at expected generation 1: %v", err)
	}
	if got.Generation != 2 {
		t.Fatalf("returned generation = %d, want 2", got.Generation)
	}
	rows, err := st.ReadRuntimeImageSelections(context.Background())
	if err != nil || len(rows) != 1 {
		t.Fatalf("read back: (%d rows, %v)", len(rows), err)
	}
	if rows[0] != got {
		t.Fatalf("persisted row = %+v, want %+v", rows[0], got)
	}
	// The sentinel proves selected_at was rewritten by THIS swap, to an
	// instant bracketed by the monotonic reads around the call.
	requireSelectedAtWithin(t, rows[0].SelectedAt, before, after)
}

// A stale writer whose expected generation no longer matches loses the swap
// without touching the newer pin.
func TestCASWithStaleGenerationConflictsWithoutMutatingRow(t *testing.T) {
	st := openSelectionState(t)
	if _, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.14", validRuntimeDigest(1)), 0); err != nil {
		t.Fatalf("fixture insert: %v", err)
	}
	// Advance the row to generation 2 behind the stale writer's back.
	if _, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.14", validRuntimeDigest(2)), 1); err != nil {
		t.Fatalf("fixture advance: %v", err)
	}

	// When: a writer still expecting generation 1 arrives.
	got, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.14", validRuntimeDigest(3)), 1)

	// Then: the swap conflicts and the generation-2 row is unchanged.
	if !errors.Is(err, state.ErrRuntimeImageSelectionConflict) {
		t.Fatalf("stale swap = (%+v, %v), want ErrRuntimeImageSelectionConflict", got, err)
	}
	rows, err := st.ReadRuntimeImageSelections(context.Background())
	if err != nil || len(rows) != 1 {
		t.Fatalf("read back: (%d rows, %v)", len(rows), err)
	}
	if rows[0].Generation != 2 || rows[0].Digest != validRuntimeDigest(2) {
		t.Fatalf("stale writer mutated the row: %+v", rows[0])
	}
}

// The persisted shape is validated BEFORE any database work: only non-empty
// identifiers and a "sha256:<64 lowercase hex>" digest are accepted, and a
// rejected selection leaves no row behind.
func TestCASRejectsInvalidSelectionShapeWithoutPersisting(t *testing.T) {
	st := openSelectionState(t)
	valid := validRuntimeDigest(4)

	cases := []struct {
		name      string
		selection state.RuntimeImageSelection
		expected  int64
	}{
		{"empty runtime ID", state.RuntimeImageSelection{SourceImage: "python:3.14-slim", Digest: valid}, 0},
		{"empty source image", state.RuntimeImageSelection{RuntimeID: "python3.14", Digest: valid}, 0},
		{"digest without sha256: prefix", state.RuntimeImageSelection{RuntimeID: "python3.14", SourceImage: "python:3.14-slim", Digest: valid[len("sha256:"):]}, 0},
		{"short digest", state.RuntimeImageSelection{RuntimeID: "python3.14", SourceImage: "python:3.14-slim", Digest: "sha256:abcd"}, 0},
		{"uppercase digest", state.RuntimeImageSelection{RuntimeID: "python3.14", SourceImage: "python:3.14-slim", Digest: "sha256:" + strings.ToUpper(valid[len("sha256:"):])}, 0},
		{"non-hex digest", state.RuntimeImageSelection{RuntimeID: "python3.14", SourceImage: "python:3.14-slim", Digest: valid[:len(valid)-1] + "g"}, 0},
		{"empty digest", state.RuntimeImageSelection{RuntimeID: "python3.14", SourceImage: "python:3.14-slim"}, 0},
		{"negative expected generation", state.RuntimeImageSelection{RuntimeID: "python3.14", SourceImage: "python:3.14-slim", Digest: valid}, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := st.CompareAndSwapRuntimeImageSelection(context.Background(), tc.selection, tc.expected)
			if err == nil {
				t.Fatalf("accepted invalid selection: %+v", got)
			}
			if errors.Is(err, state.ErrRuntimeImageSelectionConflict) {
				t.Fatalf("a shape rejection must not be reported as a swap conflict: %v", err)
			}
		})
	}

	// Then: no row was ever inserted by the rejected calls.
	rows, err := st.ReadRuntimeImageSelections(context.Background())
	if err != nil || len(rows) != 0 {
		t.Fatalf("rejected selections persisted %d rows (%v), want 0", len(rows), err)
	}
}

// The table itself is the last line of defense: its CHECK constraints reject a
// digest outside the persisted index-digest shape and a non-positive
// generation, and the runtime_id primary key rejects a second row for one
// runtime. The violating DML runs through the independent connection.
func TestRuntimeImageSelectionsTableEnforcesShape(t *testing.T) {
	dsn := newTestDSN(t)
	st := openTestStateOn(t, dsn)
	raw := openRawDB(t, dsn)
	if _, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.14", validRuntimeDigest(5)), 0); err != nil {
		t.Fatalf("fixture insert: %v", err)
	}

	cases := []struct {
		name string
		dml  string
	}{
		{"uppercase digest", `INSERT INTO runtime_image_selections
			(runtime_id, source_image, digest, generation, selected_at)
			VALUES ('nodejs24.x', 'node:24-alpine', '` + "sha256:" + strings.ToUpper(validRuntimeDigest(6)[len("sha256"):]) + `', 1, 'now')`},
		{"zero generation", `INSERT INTO runtime_image_selections
			(runtime_id, source_image, digest, generation, selected_at)
			VALUES ('nodejs24.x', 'node:24-alpine', '` + validRuntimeDigest(6) + `', 0, 'now')`},
		{"duplicate runtime ID", `INSERT INTO runtime_image_selections
			(runtime_id, source_image, digest, generation, selected_at)
			VALUES ('python3.14', 'python:3.14-slim', '` + validRuntimeDigest(7) + `', 1, 'now')`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := raw.Exec(tc.dml); err == nil {
				t.Fatal("the table accepted a row violating its constraints")
			}
		})
	}
}

// The startup read survives the handle lifecycle: selections persisted by one
// State are still there, field-for-field and ordered by runtime ID, after the
// handle closes and a new State opens on the same database.
func TestRuntimeImageSelectionsReadSurvivesCloseAndReopen(t *testing.T) {
	dsn := newTestDSN(t)
	st := testOpenOrFail(t, dsn)
	// Insert deliberately out of runtime-ID order: the read must sort.
	for _, sel := range []state.RuntimeImageSelection{
		{RuntimeID: "python3.14", SourceImage: "python:3.14-slim", Digest: validRuntimeDigest(1)},
		{RuntimeID: "nodejs24.x", SourceImage: "node:24-alpine", Digest: validRuntimeDigest(2)},
	} {
		if _, err := st.CompareAndSwapRuntimeImageSelection(context.Background(), sel, 0); err != nil {
			t.Fatalf("insert %s: %v", sel.RuntimeID, err)
		}
	}
	st.Close()

	// When: a fresh State (a worker restart) reads the selections.
	reopened, err := testOpen(t, dsn)
	if err != nil {
		t.Fatalf("reopen state: %v", err)
	}
	rows, err := reopened.ReadRuntimeImageSelections(context.Background())

	// Then: both pins survive with their values, in runtime-ID order.
	if err != nil {
		t.Fatalf("read after reopen: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("read after reopen returned %d rows, want 2", len(rows))
	}
	if rows[0].RuntimeID != "nodejs24.x" || rows[1].RuntimeID != "python3.14" {
		t.Fatalf("selections = %q..%q, want runtime-ID order", rows[0].RuntimeID, rows[1].RuntimeID)
	}
	if rows[0].SourceImage != "node:24-alpine" || rows[0].Digest != validRuntimeDigest(2) || rows[0].Generation != 1 {
		t.Fatalf("node selection did not round-trip: %+v", rows[0])
	}
	if rows[1].SourceImage != "python:3.14-slim" || rows[1].Digest != validRuntimeDigest(1) || rows[1].Generation != 1 {
		t.Fatalf("python selection did not round-trip: %+v", rows[1])
	}
}

// Concurrent writers can never both win the same expected generation: out of N
// writers treating the runtime as unpinned exactly one inserts generation 1,
// and out of N concurrent swaps of that generation exactly one advances it.
func TestConcurrentCASAllowsExactlyOneWinnerPerGeneration(t *testing.T) {
	st := openSelectionState(t)
	ctx := context.Background()

	const writers = 8
	raceInsert := func(expected int64) (wins int, conflicts int, generation int64) {
		var wg sync.WaitGroup
		var mu sync.Mutex
		for i := 0; i < writers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				sel := selectionFixture("python3.14", validRuntimeDigest(byte(i+1)))
				got, err := st.CompareAndSwapRuntimeImageSelection(ctx, sel, expected)
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					wins++
					generation = got.Generation
				case errors.Is(err, state.ErrRuntimeImageSelectionConflict):
					conflicts++
				default:
					t.Errorf("unexpected database failure: %v", err)
				}
			}(i)
		}
		wg.Wait()
		return wins, conflicts, generation
	}

	// When: 8 writers race the absent-row insert (expected 0).
	wins, conflicts, generation := raceInsert(0)
	// Then: exactly one inserts, the others conflict, and the row is at
	// generation 1.
	if wins != 1 || conflicts != writers-1 {
		t.Fatalf("insert race: %d wins / %d conflicts, want 1 / %d", wins, conflicts, writers-1)
	}
	if generation != 1 {
		t.Fatalf("race winner generation = %d, want 1", generation)
	}

	// When: 8 writers race the swap of generation 1.
	wins, conflicts, generation = raceInsert(1)
	if wins != 1 || conflicts != writers-1 {
		t.Fatalf("swap race: %d wins / %d conflicts, want 1 / %d", wins, conflicts, writers-1)
	}
	if generation != 2 {
		t.Fatalf("race winner generation = %d, want 2", generation)
	}

	// Then: the final row is at generation 2.
	rows, err := st.ReadRuntimeImageSelections(ctx)
	if err != nil || len(rows) != 1 || rows[0].Generation != 2 {
		t.Fatalf("final row = (%d rows, %v), want one row at generation 2", len(rows), err)
	}
}

// A selection read must not mutate persisted rows (no implicit write, generation
// bump, or timestamp change).
func TestReadRuntimeImageSelectionsNeverWrites(t *testing.T) {
	st := openSelectionState(t)
	ctx := context.Background()
	inserted, err := st.CompareAndSwapRuntimeImageSelection(ctx,
		selectionFixture("python3.14", validRuntimeDigest(3)), 0)
	if err != nil {
		t.Fatalf("fixture insert: %v", err)
	}

	// When: the startup read runs repeatedly (a worker may restart several times).
	for range 3 {
		if _, err := st.ReadRuntimeImageSelections(ctx); err != nil {
			t.Fatalf("read: %v", err)
		}
	}

	// Then: the row is byte-for-byte the one the CAS wrote.
	rows, err := st.ReadRuntimeImageSelections(ctx)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if len(rows) != 1 || rows[0] != inserted {
		t.Fatalf("readings mutated the selection: want %+v, got %+v", inserted, rows)
	}
}

// Publication checks use the same lock as CAS for both a missing row (the
// unpinned identity) and a present row. The callback receives the authoritative
// value while that lock is held; absence is not confused with a read failure.
func TestWithRuntimeImageSelectionLockReportsAbsentAndCurrentSelection(t *testing.T) {
	st := openSelectionState(t)
	ctx := context.Background()
	called := false
	if err := st.WithRuntimeImageSelectionLock(ctx, "python3.14", func(_ context.Context, current *state.RuntimeImageSelection) error {
		called = true
		if current != nil {
			t.Fatalf("absent runtime selection = %+v, want nil", current)
		}
		return nil
	}); err != nil {
		t.Fatalf("lock absent selection: %v", err)
	}
	if !called {
		t.Fatal("absent selection callback was not invoked")
	}

	written, err := st.CompareAndSwapRuntimeImageSelection(ctx,
		selectionFixture("python3.14", validRuntimeDigest(11)), 0)
	if err != nil {
		t.Fatalf("insert selection: %v", err)
	}
	called = false
	if err := st.WithRuntimeImageSelectionLock(ctx, "python3.14", func(_ context.Context, current *state.RuntimeImageSelection) error {
		called = true
		if current == nil || *current != written {
			t.Fatalf("locked selection = %+v, want persisted row %+v", current, written)
		}
		return nil
	}); err != nil {
		t.Fatalf("lock current selection: %v", err)
	}
	if !called {
		t.Fatal("current selection callback was not invoked")
	}
}

// The publication lock also fences a first pin write when no row exists. This
// test observes PostgreSQL's ungranted advisory lock rather than relying on a
// sleep: after the CAS is demonstrably waiting on the same key, releasing the
// publication callback lets it insert generation 1.
//
// The runtime ID is unique per test-binary run. PostgreSQL advisory locks are
// database-wide: the per-test schemas do NOT namespace them — so a fixed ID
// like "python3.14" makes concurrent test binaries contend on one shared key:
// their waiters would pollute this test's pg_locks observation and foreign
// holders (including another copy of this test) could delay it. With a
// run-unique ID, the only possible waiter on the observed key is this test's
// own CAS.
func TestRuntimeImageSelectionLockFencesCASForAbsentRow(t *testing.T) {
	dsn := newTestDSN(t)
	st := openTestStateOn(t, dsn)
	raw := openRawDB(t, dsn)
	ctx := context.Background()
	runtimeID := "fence-absent-python3.14-" + randHex(t)
	callbackEntered := make(chan struct{})
	releaseCallback := make(chan struct{})
	var releaseOnce sync.Once
	releasePublication := func() {
		releaseOnce.Do(func() { close(releaseCallback) })
	}
	publicationDone := make(chan error, 1)
	go func() {
		publicationDone <- st.WithRuntimeImageSelectionLock(ctx, runtimeID,
			func(_ context.Context, current *state.RuntimeImageSelection) error {
				if current != nil {
					return errors.New("expected absent selection")
				}
				close(callbackEntered)
				<-releaseCallback
				return nil
			})
	}()
	<-callbackEntered

	casStarted := make(chan struct{})
	casDone := make(chan error, 1)
	go func() {
		close(casStarted)
		_, err := st.CompareAndSwapRuntimeImageSelection(ctx,
			selectionFixture(runtimeID, validRuntimeDigest(12)), 0)
		casDone <- err
	}()
	<-casStarted

	// The CAS must sit ungranted on the publication's transaction advisory
	// lock. Poll pg_locks on a fixed cadence instead of a Gosched hot loop:
	// the hot loop hammered the shared database and kept pool connections
	// churning, which could starve the CAS of its connection before it ever
	// reached the advisory lock — the waiter then never appeared at all.
	key := uint32(runtimeSelectionKeyFor(runtimeID))
	pollCtx, cancelPoll := context.WithTimeout(ctx, 5*time.Second)
	defer cancelPoll()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for waiting := false; !waiting; {
		select {
		case <-pollCtx.Done():
			releasePublication()
			<-publicationDone
			<-casDone
			t.Fatal("CAS never waited on the publication's advisory lock")
		case <-ticker.C:
			// classid 3 is runtimeSelectionLockNamespace (the same literal the
			// package-local suite pinned); objid is the mirrored key.
			err := raw.QueryRowContext(pollCtx, `
				SELECT EXISTS (
					SELECT 1 FROM pg_locks
					WHERE locktype = 'advisory' AND NOT granted
					  AND classid = 3 AND objid = $1 AND objsubid = 2
				)`, key).Scan(&waiting)
			if err != nil {
				releasePublication()
				<-publicationDone
				<-casDone
				t.Fatalf("inspect advisory lock wait: %v", err)
			}
		}
	}
	select {
	case err := <-casDone:
		releasePublication()
		<-publicationDone
		t.Fatalf("CAS completed while publication held the selection lock: %v", err)
	default:
	}

	releasePublication()
	if err := <-publicationDone; err != nil {
		t.Fatalf("publication lock callback: %v", err)
	}
	if err := <-casDone; err != nil {
		t.Fatalf("CAS after publication released lock: %v", err)
	}
	rows, err := st.ReadRuntimeImageSelections(ctx)
	if err != nil || len(rows) != 1 || rows[0].Generation != 1 {
		t.Fatalf("CAS result = (%+v, %v), want one generation-1 row", rows, err)
	}
}

// newTestDSN gives every test its own schema, but PostgreSQL advisory locks are
// DATABASE-wide: independent handles — the same seam every concurrent test
// binary exercises — contend on one key. A publication lock on one handle must
// therefore block another handle's CAS for the same runtime ID (which is also
// why concurrent tests must use run-unique IDs), rows stay schema-local, and
// the lock must free the moment the publication callback returns. The held
// check uses pg_try_advisory_xact_lock on an independent connection —
// acquire-or-fail instantly, no waiter, no polling, no sleep.
func TestRuntimeImageSelectionLockIsGlobalAcrossHandles(t *testing.T) {
	dsn := newTestDSN(t)
	st := openTestStateOn(t, dsn)
	raw := openRawDB(t, dsn)
	other := openSelectionState(t) // a second schema on the SAME database
	ctx := context.Background()
	runtimeID := "global-python3.14-" + randHex(t)
	key := runtimeSelectionKeyFor(runtimeID)

	callbackEntered := make(chan struct{})
	releaseCallback := make(chan struct{})
	var releaseOnce sync.Once
	releasePublication := func() { releaseOnce.Do(func() { close(releaseCallback) }) }
	defer releasePublication()
	publicationDone := make(chan error, 1)
	go func() {
		publicationDone <- st.WithRuntimeImageSelectionLock(ctx, runtimeID,
			func(_ context.Context, current *state.RuntimeImageSelection) error {
				if current != nil {
					return errors.New("expected absent selection")
				}
				close(callbackEntered)
				<-releaseCallback
				return nil
			})
	}()
	<-callbackEntered

	// While the publication callback is open, the transaction advisory lock is
	// held database-wide: an independent connection's instant try-acquire fails.
	var acquired bool
	if err := raw.QueryRowContext(ctx,
		`SELECT pg_try_advisory_xact_lock($1, $2)`,
		runtimeSelectionLockNamespace, key).Scan(&acquired); err != nil {
		t.Fatalf("try-acquire while publication holds the lock: %v", err)
	}
	if acquired {
		t.Fatal("try-acquire succeeded while the publication held the selection lock")
	}

	releasePublication()
	if err := <-publicationDone; err != nil {
		t.Fatalf("publication lock callback: %v", err)
	}

	// And: the free lock is acquirable — the other handle's CAS for the same
	// runtime ID inserts generation 1 in ITS schema while the original
	// handle still sees no row (locks are shared, rows are schema-local).
	if _, err := other.CompareAndSwapRuntimeImageSelection(ctx,
		selectionFixture(runtimeID, validRuntimeDigest(13)), 0); err != nil {
		t.Fatalf("CAS from the second handle: %v", err)
	}
	rows, err := other.ReadRuntimeImageSelections(ctx)
	if err != nil || len(rows) != 1 || rows[0].Generation != 1 {
		t.Fatalf("second handle's rows = (%+v, %v), want one generation-1 row", rows, err)
	}
	if rows2, err := st.ReadRuntimeImageSelections(ctx); err != nil || len(rows2) != 0 {
		t.Fatalf("first handle's rows = (%+v, %v), want none (rows are schema-local)", rows2, err)
	}
}

// The database schema init is idempotent: running it again on an existing
// database does not disturb the runtime_image_selections table (no error, rows
// kept). Black-box, the re-init goes through the public production path: a
// second Open on the same database re-runs the idempotent initialization with
// the rows present.
func TestRuntimeImageSelectionsSchemaInitIsIdempotentWithRows(t *testing.T) {
	dsn := newTestDSN(t)
	st := testOpenOrFail(t, dsn)
	if _, err := st.CompareAndSwapRuntimeImageSelection(context.Background(),
		selectionFixture("python3.15", validRuntimeDigest(8)), 0); err != nil {
		t.Fatalf("fixture insert: %v", err)
	}

	// When: a second handle opens the same database (schema init re-runs).
	if _, err := testOpen(t, dsn); err != nil {
		t.Fatalf("idempotent re-open: %v", err)
	}

	// Then: the row survived the re-initialization.
	rows, err := st.ReadRuntimeImageSelections(context.Background())
	if err != nil {
		t.Fatalf("read after re-init: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("re-init disturbed the table: %d rows, want 1", len(rows))
	}
}
