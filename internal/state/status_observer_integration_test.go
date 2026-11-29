//go:build integration

// Package-local remainder of the status-observer suite. The exported observer
// contract (transition order, missing-row/prune notification, cleared-observer
// nil-safety) lives in the black-box suite at
// tests/integration/state/status_observer_integration_test.go, which drives it
// through the exported API. What stays here is the ONE assertion that needs the
// unexported notifyStatus method: its nil-receiver guard. No exported method
// reaches notifyStatus on a nil *State without first dereferencing the private
// connection handle, so that guarantee is only observable from inside the
// package. The statusEvent/recordingObserver fixtures also stay because the
// package-local app-write suite shares them.
package state

import "testing"

// statusEvent is one observer notification.
type statusEvent struct {
	name   string
	status string
}

// recordingObserver returns an observer that appends every notification and a
// pointer to the collected events.
func recordingObserver() (func(name, status string), *[]statusEvent) {
	var events []statusEvent
	return func(name, status string) {
		events = append(events, statusEvent{name: name, status: status})
	}, &events
}

// TestStatusObserverNilReceiverNotifySafe pins the nil-receiver guard on the
// private notify helper: a nil *State must tolerate the observer notification
// call (no panic), so a status write that races handle teardown cannot crash
// the worker. It is the only status-observer guarantee not reachable through
// the exported API.
func TestStatusObserverNilReceiverNotifySafe(t *testing.T) {
	observer, _ := recordingObserver()
	var nilSt *State
	nilSt.SetStatusObserver(observer)
	nilSt.notifyStatus("x", "ready")
}
