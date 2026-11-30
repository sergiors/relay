//go:build !integration && !e2e

package state

import "testing"

// TestStatusObserverNilReceiverNotifySafe pins the nil-receiver guard on the
// private observer helpers: both SetStatusObserver and notifyStatus tolerate a
// nil *State without panicking and without notifying, so a status write that
// races handle teardown cannot crash the worker. It is the only
// status-observer guarantee not reachable through the exported API; the
// exported contract (transition order, missing-row/prune notification) lives in
// tests/integration/state.
func TestStatusObserverNilReceiverNotifySafe(t *testing.T) {
	var notified []string
	observer := func(name, status string) {
		notified = append(notified, name+"="+status)
	}
	var nilSt *State

	nilSt.SetStatusObserver(observer)
	nilSt.notifyStatus("x", "ready")

	if len(notified) != 0 {
		t.Fatalf("nil receiver notified the observer with %v, want no notification", notified)
	}
}
