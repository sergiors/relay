package state

import (
	"strings"
	"testing"

	"relay/internal/app"
)

// TestWorkflowCreationInputValidationNormalizesNullAndRejectsInvalidJSON
// pins the pure initial-input boundary of one creation: an empty value falls
// back to the exact text "null", a non-empty value is validated but never
// re-encoded (bytes in, same bytes out), and invalid JSON is rejected before
// any transaction opens. The API-path rejections are covered by the
// integration suites.
func TestWorkflowCreationInputValidationNormalizesNullAndRejectsInvalidJSON(t *testing.T) {
	newCreate := func() WorkflowExecutionCreate {
		return WorkflowExecutionCreate{
			App:      "store",
			Workflow: "orders",
			Definition: app.Workflow{
				Name:  "orders",
				Start: "load",
				Steps: []app.WorkflowStep{
					{Name: "load", Kind: app.WorkflowStepSucceed},
				},
			},
			Trigger: WorkflowTrigger{
				Kind:     WorkflowTriggerManual,
				Identity: "manual-1",
			},
		}
	}

	preserved := "{\n\t\"b\": 1,\n  \"a\": 2, \"b\": 1}"
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{name: "empty input becomes JSON null", input: "", want: "null"},
		{name: "exact non-canonical bytes preserved", input: preserved, want: preserved},
		{name: "scalar JSON preserved", input: `42`, want: `42`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := newCreate()
			in.Input = tc.input
			_, input, _, err := validateWorkflowCreate(in)
			if err != nil {
				t.Fatalf("validateWorkflowCreate(%q): %v", tc.input, err)
			}
			if input != tc.want {
				t.Errorf("normalized input = %q, want %q", input, tc.want)
			}
		})
	}

	in := newCreate()
	in.Input = `{"broken":`
	if _, input, _, err := validateWorkflowCreate(in); err == nil {
		t.Fatal("validateWorkflowCreate with invalid input JSON = nil error, want rejection")
	} else if input != "" {
		t.Errorf("rejected input normalized to %q, want no value", input)
	} else if !strings.Contains(err.Error(), "workflow execution input") {
		t.Errorf("invalid input error = %v, want the input-boundary context", err)
	}
}

// TestWorkflowTaskResultValidationRequiresExactJSONText pins the pure result
// boundary of a successful settlement: empty is a distinct "required"
// rejection, any invalid JSON is refused, and valid text — including the
// explicit JSON null a runtime captures for an absent return — is returned
// verbatim for byte-exact persistence. The settlement-path rejections are
// covered by the integration suites.
func TestWorkflowTaskResultValidationRequiresExactJSONText(t *testing.T) {
	valid := []struct {
		name   string
		result string
	}{
		{name: "object preserved", result: `{"ok":true}`},
		{name: "explicit JSON null accepted", result: "null"},
		{name: "whitespace around valid JSON preserved", result: " [1, 2] "},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			got, err := validateWorkflowJSONResult(tc.result)
			if err != nil {
				t.Fatalf("validateWorkflowJSONResult(%q): %v", tc.result, err)
			}
			if got != tc.result {
				t.Errorf("validated result = %q, want the exact input %q", got, tc.result)
			}
		})
	}

	invalid := []struct {
		name   string
		result string
		want   string
	}{
		{name: "empty requires a result", result: "", want: "required"},
		{name: "truncated object", result: `{"broken":`, want: "not valid JSON"},
		{name: "truncated array", result: `[1,2`, want: "not valid JSON"},
		{name: "whitespace only", result: `   `, want: "not valid JSON"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			got, err := validateWorkflowJSONResult(tc.result)
			if err == nil {
				t.Fatalf("validateWorkflowJSONResult(%q) = %q, want rejection", tc.result, got)
			}
			if got != "" {
				t.Errorf("rejected result normalized to %q, want no value", got)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want a %q rejection", err, tc.want)
			}
		})
	}
}
