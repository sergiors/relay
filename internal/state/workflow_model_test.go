package state

import "testing"

// workflowExecutionActivities is every persisted internal activity value the
// schema allows, so projection tests can prove full coverage.
var workflowExecutionActivities = []WorkflowExecutionActivity{
	WorkflowActivityPending,
	WorkflowActivityReady,
	WorkflowActivityRunning,
	WorkflowActivityWaiting,
	WorkflowActivityRetrying,
	WorkflowActivitySucceeded,
	WorkflowActivityFailed,
	WorkflowActivityCancelled,
	WorkflowActivityTimedOut,
}

// Given every persisted activity, when it is projected to the public lifecycle
// status, then only approved public statuses appear and readiness/claim/retry
// internals all collapse to RUNNING.
func TestWorkflowExecutionActivityPublicStatus(t *testing.T) {
	cases := []struct {
		activity WorkflowExecutionActivity
		want     WorkflowExecutionStatus
	}{
		{WorkflowActivityPending, WorkflowExecutionRunning},
		{WorkflowActivityReady, WorkflowExecutionRunning},
		{WorkflowActivityRunning, WorkflowExecutionRunning},
		{WorkflowActivityWaiting, WorkflowExecutionWaiting},
		{WorkflowActivityRetrying, WorkflowExecutionRunning},
		{WorkflowActivitySucceeded, WorkflowExecutionSucceeded},
		{WorkflowActivityFailed, WorkflowExecutionFailed},
		{WorkflowActivityCancelled, WorkflowExecutionCancelled},
		{WorkflowActivityTimedOut, WorkflowExecutionTimedOut},
	}

	covered := make(map[WorkflowExecutionActivity]bool, len(cases))
	for _, tc := range cases {
		covered[tc.activity] = true

		// when
		got := tc.activity.publicStatus()

		// then
		if got != tc.want {
			t.Errorf("publicStatus(%q) = %q, want %q",
				tc.activity, got, tc.want)
		}
		if !got.valid() {
			t.Errorf("publicStatus(%q) = %q, not an approved public status",
				tc.activity, got)
		}
	}

	for _, activity := range workflowExecutionActivities {
		if !covered[activity] {
			t.Errorf("activity %q has no publicStatus expectation", activity)
		}
	}
}

// Given each activity, then terminal activities project only onto terminal
// public statuses.
func TestWorkflowExecutionActivityTerminalProjection(t *testing.T) {
	wantTerminal := map[WorkflowExecutionActivity]bool{
		WorkflowActivitySucceeded: true,
		WorkflowActivityFailed:    true,
		WorkflowActivityCancelled: true,
		WorkflowActivityTimedOut:  true,
	}
	terminalStatuses := map[WorkflowExecutionStatus]bool{
		WorkflowExecutionSucceeded: true,
		WorkflowExecutionFailed:    true,
		WorkflowExecutionCancelled: true,
		WorkflowExecutionTimedOut:  true,
	}

	for _, activity := range workflowExecutionActivities {
		if got := activity.terminal(); got != wantTerminal[activity] {
			t.Errorf("terminal(%q) = %t, want %t",
				activity, got, wantTerminal[activity])
		}
		if got := activity.publicStatus(); terminalStatuses[got] != wantTerminal[activity] {
			t.Errorf("publicStatus(%q) = %q terminal = %t, want %t",
				activity, got, terminalStatuses[got], wantTerminal[activity])
		}
	}
}
