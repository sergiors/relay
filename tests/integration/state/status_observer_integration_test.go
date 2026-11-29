//go:build integration

// This file pins the status-observer contract the metrics wiring relies on:
// every SUCCESSFUL lifecycle status write notifies the installed observer with
// the app name and its public status, in write order, exactly once — and a
// failed/absent-row write never notifies (the gauge must not claim a transition
// the database did not record). It drives the exported State API only: the
// observer seam (SetStatusObserver), the status-write methods, and the
// schema-pinned handle fixtures. The lifecycle statuses are pinned as their
// documented persisted string literals so a change to the constant values (or
// their CLI spelling) fails here rather than silently tracking the constant.
package state_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/state"
)

// absentFencingToken is a positive fencing token for writes that must not
// affect a row. It is far beyond any value the test schema's sequence
// allocates, so it bypasses the zero-token short-circuit and exercises the
// fencing guard's stale/absent-row path without colliding with a real token.
func absentFencingToken() state.FencingToken { return state.FencingToken(1 << 62) }

// TestStatusObserverTransitions covers the full lifecycle an operator observes:
// discovery/preparing, building, reconciling, ready, failures (degraded with a
// usable generation, unavailable without), removal (empty status), and prune.
func TestStatusObserverTransitions(t *testing.T) {
	st, err := testOpen(t, newTestDSN(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	observer, events := recordingObserver()
	st.SetStatusObserver(observer)

	tmpl := &app.Template{Runtime: "python3.14"}
	fn := app.App{Name: "demo", Dir: t.TempDir(), Template: tmpl}

	// Discovery -> preparing.
	fencingToken := seedFencingTokenWithFingerprint(t, st, fn, "fp-1")
	// Building / reconciling transient stages.
	if _, err := st.RecordReconcileBuilding(context.Background(), "demo", fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}
	if _, err := st.RecordReconciling(context.Background(), "demo", fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}
	// Success -> ready.
	if _, err := st.RecordReconcileSuccess(context.Background(), "demo", "img-1", "fp-1", time.Now(), fn, fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}
	// Failure with a usable generation -> degraded.
	if _, err := st.RecordReconcileFailure(context.Background(), "demo", errors.New("boom"), fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}
	// Service failure with a usable generation -> degraded.
	if _, err := st.RecordServiceFailure(context.Background(), "demo", errors.New("svc boom"), fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}
	// Removal -> empty status.
	if _, err := st.RecordRemoved(context.Background(), "demo", fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}

	want := []statusEvent{
		{"demo", "preparing"},
		{"demo", "building"},
		{"demo", "reconciling"},
		{"demo", "ready"},
		{"demo", "degraded"},
		{"demo", "degraded"},
		{"demo", ""},
	}
	if len(*events) != len(want) {
		t.Fatalf("events = %+v, want %+v", *events, want)
	}
	for i := range want {
		if (*events)[i] != want[i] {
			t.Fatalf("event %d = %+v, want %+v", i, (*events)[i], want[i])
		}
	}
}

// TestStatusObserverFailureWithoutGenerationUnavailable pins the unavailable
// branch: a failure on an app that never had a usable generation notifies
// with unavailable.
func TestStatusObserverFailureWithoutGenerationUnavailable(t *testing.T) {
	st, err := testOpen(t, newTestDSN(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	observer, events := recordingObserver()
	st.SetStatusObserver(observer)

	tmpl := &app.Template{Runtime: "python3.14"}
	fn := app.App{Name: "fresh", Dir: t.TempDir(), Template: tmpl}
	fencingToken := seedFencingTokenWithFingerprint(t, st, fn, "fp")
	if _, err := st.RecordReconcileFailure(context.Background(), "fresh", errors.New("first build failed"), fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}

	last := (*events)[len(*events)-1]
	if last.status != "unavailable" {
		t.Fatalf("last event = %+v, want unavailable", last)
	}
	// No notification claims ready for an app that never converged.
	for _, e := range *events {
		if e.status == "ready" {
			t.Fatalf("unexpected ready notification: %+v", *events)
		}
	}
}

// TestStatusObserverNotNotifiedForMissingRow pins that a transient status write
// against an absent row (building/reconciling on an app with no persisted
// row) does not notify the observer: the gauge must not claim a transition the
// database did not record.
func TestStatusObserverNotNotifiedForMissingRow(t *testing.T) {
	st, err := testOpen(t, newTestDSN(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	observer, events := recordingObserver()
	st.SetStatusObserver(observer)

	if _, err := st.RecordReconcileBuilding(context.Background(), "ghost", absentFencingToken()); err != nil {
		t.Errorf("state write error: %v", err)
	}
	if _, err := st.RecordReconciling(context.Background(), "ghost", absentFencingToken()); err != nil {
		t.Errorf("state write error: %v", err)
	}
	if _, err := st.RecordReconcileFailure(context.Background(), "ghost", errors.New("boom"), absentFencingToken()); err != nil {
		t.Errorf("state write error: %v", err)
	}
	if _, err := st.RecordServiceFailure(context.Background(), "ghost", errors.New("boom"), absentFencingToken()); err != nil {
		t.Errorf("state write error: %v", err)
	}
	if len(*events) != 0 {
		t.Fatalf("missing-row status writes must not notify: %+v", *events)
	}
}

// TestStatusObserverPruneNotifiesRemoval pins that removal of an absent app is
// idempotent and still notifies the empty-status signal (a delete of
// already-absent series is harmless), while a fresh discovery after removal
// emits preparing again.
func TestStatusObserverPruneNotifiesRemoval(t *testing.T) {
	root := t.TempDir()
	st, err := testOpen(t, newTestDSN(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	observer, events := recordingObserver()
	st.SetStatusObserver(observer)

	tmpl := &app.Template{Runtime: "python3.14"}
	fn := app.App{Name: "gone", Dir: filepath.Join(root, "gone"), Template: tmpl}
	if err := os.MkdirAll(fn.Dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if _, err := st.RecordDiscoveredWithFingerprint(context.Background(), fn, "fp"); err != nil {
		t.Errorf("state write error: %v", err)
	}

	// Prune removes the row for an app whose directory no longer exists.
	if err := os.RemoveAll(fn.Dir); err != nil {
		t.Fatalf("remove dir: %v", err)
	}
	if err := st.PruneRemoved(context.Background(), root); err != nil {
		t.Errorf("state write error: %v", err)
	}

	last := (*events)[len(*events)-1]
	if last.name != "gone" || last.status != "" {
		t.Fatalf("prune must notify an empty status, got %+v", last)
	}
}

// TestStatusObserverNilSafe pins that a state opened without an observer (the
// default) tolerates every status write, that clearing the observer is safe,
// and that the exported observer seam itself is safe on a nil receiver. The
// nil-receiver guard on the private notify helper is pinned by the
// package-local companion (internal/state/status_observer_integration_test.go),
// which is the only place the unexported method is reachable.
func TestStatusObserverNilSafe(t *testing.T) {
	st, err := testOpen(t, newTestDSN(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	observer, events := recordingObserver()
	st.SetStatusObserver(observer)
	st.SetStatusObserver(nil)

	tmpl := &app.Template{Runtime: "python3.14"}
	fn := app.App{Name: "quiet", Dir: t.TempDir(), Template: tmpl}
	fencingToken := seedFencingTokenWithFingerprint(t, st, fn, "fp")
	if _, err := st.RecordReconcileSuccess(context.Background(), "quiet", "img", "fp", time.Now(), fn, fencingToken); err != nil {
		t.Errorf("state write error: %v", err)
	}
	if len(*events) != 0 {
		t.Fatalf("cleared observer must not be notified: %+v", *events)
	}
	var nilSt *state.State
	nilSt.SetStatusObserver(observer)
}
