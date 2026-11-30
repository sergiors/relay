//go:build integration

// Package-local remainder of the status-observer suite. The exported observer
// contract (transition order, missing-row/prune notification) lives in the
// black-box suite at
// tests/integration/state/status_observer_integration_test.go, which drives it
// through the exported API. What stays here are the statusEvent/recordingObserver
// fixtures the package-local app-write suite shares; the ONE assertion that
// needs the unexported notifyStatus method — its nil-receiver guard — runs in
// the ordinary unit scope (status_observer_test.go), since it needs no
// database.
package state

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
