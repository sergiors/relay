package state

import (
	"encoding/json"
	"testing"
	"time"
)

// TestWorkflowModelJSONOmitsZeroOptionalTimesAndEmitsSetOnes pins the
// optional-time serialization contract of the workflow model: the
// omitzero-tagged fields (claim/publication leases, start/finish stamps,
// occurrence completion/wait/retry stamps) disappear while zero and appear
// with their exact instant once set, while required time fields stay present
// even when zero. A regression to plain omitempty cannot express this for
// time.Time (a struct is never "empty"), and a regression to a bare tag emits
// "0001-01-01T00:00:00Z" noise for absent leases and finishes.
func TestWorkflowModelJSONOmitsZeroOptionalTimesAndEmitsSetOnes(t *testing.T) {
	instant := time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)
	encoded := instant.Format(time.RFC3339Nano)

	cases := []struct {
		name     string
		zero     any
		set      any
		optional []string
	}{
		{
			name:     "publication lease and publish stamps",
			zero:     WorkflowPublication{},
			set:      WorkflowPublication{LeaseUntil: instant, PublishedAt: instant},
			optional: []string{"lease_until", "published_at"},
		},
		{
			name:     "claim lease stamp",
			zero:     WorkflowClaim{},
			set:      WorkflowClaim{LeaseUntil: instant},
			optional: []string{"lease_until"},
		},
		{
			name:     "execution start and finish stamps",
			zero:     WorkflowExecution{},
			set:      WorkflowExecution{StartedAt: instant, FinishedAt: instant},
			optional: []string{"started_at", "finished_at"},
		},
		{
			name:     "summary start and finish stamps",
			zero:     WorkflowExecutionSummary{},
			set:      WorkflowExecutionSummary{StartedAt: instant, FinishedAt: instant},
			optional: []string{"started_at", "finished_at"},
		},
		{
			name: "occurrence completion wait and retry stamps",
			zero: WorkflowStepOccurrence{},
			set: WorkflowStepOccurrence{
				CompletedAt: instant, WaitUntil: instant, NextAttemptAt: instant,
			},
			optional: []string{"completed_at", "wait_until", "next_attempt_at"},
		},
		{
			name:     "attempt finish stamp",
			zero:     WorkflowTaskAttempt{},
			set:      WorkflowTaskAttempt{FinishedAt: instant},
			optional: []string{"finished_at"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			zeroFields := marshalWorkflowModelJSON(t, tc.zero)
			for _, key := range tc.optional {
				if value, ok := zeroFields[key]; ok {
					t.Errorf("zero %s = %v, want the key omitted", key, value)
				}
			}
			setFields := marshalWorkflowModelJSON(t, tc.set)
			for _, key := range tc.optional {
				value, ok := setFields[key]
				if !ok {
					t.Errorf("set %s: key omitted, want the instant %q", key, encoded)
					continue
				}
				if value != encoded {
					t.Errorf("set %s = %v, want %q", key, value, encoded)
				}
			}
		})
	}

	// Required stamps are not optional: they stay present even when zero.
	execution := marshalWorkflowModelJSON(t, WorkflowExecution{})
	for _, key := range []string{"eligible_at", "deadline", "created_at", "updated_at"} {
		if _, ok := execution[key]; !ok {
			t.Errorf("required %s omitted from a zero execution, want it present", key)
		}
	}
	occurrence := marshalWorkflowModelJSON(t, WorkflowStepOccurrence{})
	for _, key := range []string{"entered_at", "updated_at"} {
		if _, ok := occurrence[key]; !ok {
			t.Errorf("required %s omitted from a zero occurrence, want it present", key)
		}
	}
	attempt := marshalWorkflowModelJSON(t, WorkflowTaskAttempt{})
	if _, ok := attempt["started_at"]; !ok {
		t.Error("required started_at omitted from a zero attempt, want it present")
	}
}

// marshalWorkflowModelJSON marshals one workflow model value and decodes it
// into a field view so tests can assert key presence and rendered values.
func marshalWorkflowModelJSON(t *testing.T, value any) map[string]any {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %T: %v", value, err)
	}
	var fields map[string]any
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatalf("decode %T JSON: %v", value, err)
	}
	return fields
}
