package app

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestWorkflowJSONRoundTrip(t *testing.T) {
	tmpl := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: flow
    start: route
    steps:
      - name: route
        switch:
          - when:
              amount: [{gte: 10}, {gte: 20}]
              metadata:
                status: [ready]
            next: delay
        default: done
      - name: delay
        wait: 1m
        next: done
      - name: done
        succeed: true
`)
	original := tmpl.Workflows[0]
	encoded, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Workflow
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if original.Name != decoded.Name || original.Start != decoded.Start ||
		original.Timeout != decoded.Timeout ||
		len(original.Steps) != len(decoded.Steps) {
		t.Fatalf("definition changed: %#v != %#v", original, decoded)
	}
	route := workflowStepByName(t, decoded, "route")
	condition := route.Cases[0].When
	if !condition["amount"].Alternatives[0].Operator.Match(float64(15)) {
		t.Fatal("numeric operator did not survive round trip")
	}
	if condition["metadata"].Children["status"].Alternatives[0].Literal.Value != "ready" {
		t.Fatal("nested literal did not survive round trip")
	}
	if workflowStepByName(t, decoded, "delay").Wait != time.Minute || route.Default != "done" {
		t.Fatalf("step fields changed: %#v", decoded.Steps)
	}
}

func TestWorkflowJSONFloatLiteralRoundTrip(t *testing.T) {
	tmpl := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: flow
    start: route
    steps:
      - name: route
        switch:
          - when: {amount: [0.1, 12345678.9, 0.00005]}
            next: done
        default: done
      - name: done
        succeed: true
`)
	encoded, err := json.Marshal(tmpl.Workflows[0])
	if err != nil {
		t.Fatal(err)
	}
	var decoded Workflow
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	alternatives := workflowStepByName(t, decoded, "route").Cases[0].When["amount"].Alternatives
	for i, want := range []float64{0.1, 12345678.9, 0.00005} {
		if got := alternatives[i].Literal.Value; got != want {
			t.Errorf("literal %d = %#v, want %v", i, got, want)
		}
	}

	if _, err := normalizeWorkflowJSONNumber(json.Number("0.10000000000000001")); err == nil {
		t.Fatal("accepted a number that does not round-trip to its original representation")
	}
}

func TestWorkflowJSONPreservesCaseOrder(t *testing.T) {
	wf := Workflow{Steps: []WorkflowStep{{Cases: []WorkflowCase{{Next: "first"}, {Next: "second"}}}}}
	data, err := json.Marshal(wf)
	if err != nil {
		t.Fatal(err)
	}
	var got Workflow
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual([]string{got.Steps[0].Cases[0].Next, got.Steps[0].Cases[1].Next}, []string{"first", "second"}) {
		t.Fatalf("case order changed: %#v", got.Steps[0].Cases)
	}
}

func TestWorkflowJSONDeterministicStepOrder(t *testing.T) {
	first := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: flow
    start: route
    steps:
      - name: route
        switch:
          - when: {value: [first]}
            next: done
          - when: {value: [second]}
            next: done
        default: done
      - name: done
        succeed: true
`)
	second := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: flow
    start: route
    steps:
      - name: done
        succeed: true
      - name: route
        switch:
          - when: {value: [first]}
            next: done
          - when: {value: [second]}
            next: done
        default: done
`)
	a, err := json.Marshal(first.Workflows[0])
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(second.Workflows[0])
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("step declaration order changed JSON:\n%s\n%s", a, b)
	}
}

func TestWorkflowJSONRoundTripResolvedDefinition(t *testing.T) {
	tmpl := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: complete
    start: run
    timeout: 2h
    steps:
      - name: run
        task: module.worker
        timeout: 12s
        retries: 0
        catch: failed
        next: route
      - name: route
        switch:
          - when:
              amount: [{gt: 1}, {gte: 2}, {lt: 50}, {lte: 49}]
              label: [{prefix: pre}, {suffix: post}]
              active: [{exists: true}]
              nested:
                status: [ready]
                score: [{gte: 10}]
              object:
                kind: [invoice]
            next: first
          - when:
              amount: [25]
            next: second
        default: first
      - name: first
        wait: 1500ms
        next: done
      - name: second
        fail: rejected
      - name: failed
        fail: task failed
      - name: done
        succeed: true
`)
	original := tmpl.Workflows[0]
	encoded, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Workflow
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	run := workflowStepByName(t, decoded, "run")
	first := workflowStepByName(t, decoded, "first")
	if decoded.Timeout != 2*time.Hour || run.Timeout != 12*time.Second ||
		run.Retries != 0 || first.Wait != 1500*time.Millisecond {
		t.Fatalf("resolved durations/retries changed: %#v", decoded)
	}
	if got := []WorkflowStepKind{run.Kind, workflowStepByName(t, decoded, "route").Kind, first.Kind, workflowStepByName(t, decoded, "second").Kind, workflowStepByName(t, decoded, "failed").Kind, workflowStepByName(t, decoded, "done").Kind}; !reflect.DeepEqual(got, []WorkflowStepKind{WorkflowStepTask, WorkflowStepSwitch, WorkflowStepWait, WorkflowStepFail, WorkflowStepFail, WorkflowStepSucceed}) {
		t.Fatalf("step kinds changed: %v", got)
	}
	if len(workflowStepByName(t, decoded, "route").Cases) != 2 || run.Catch != "failed" {
		t.Fatalf("cases/catch changed: %#v", decoded.Steps)
	}
}

func TestWorkflowJSONDefaultsAndSnapshotIndependence(t *testing.T) {
	tmpl := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: defaults
    start: run
    steps:
      - name: run
        task: module.worker
        next: done
      - name: done
        succeed: true
`)
	source := tmpl.Workflows[0]
	snapshot, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Workflow
	if err := json.Unmarshal(snapshot, &decoded); err != nil {
		t.Fatal(err)
	}
	run := workflowStepByName(t, decoded, "run")
	if decoded.Timeout != DefaultWorkflowTimeout || run.Timeout != DefaultTimeout || run.Retries != 4 {
		t.Fatalf("defaults were not resolved before serialization: %#v", decoded)
	}
	source.Steps[0].Name = "replaced"
	source.Steps[0].Task = "module.changed"
	source.Steps = append(source.Steps, WorkflowStep{Name: "extra"})
	tmpl.Workflows[0] = Workflow{Name: "replacement"}
	if _, err := json.Marshal(source); err != nil {
		t.Fatal(err)
	}
	if decoded.Name != "defaults" || workflowStepByName(t, decoded, "run").Task != "module.worker" || len(decoded.Steps) != 2 {
		t.Fatalf("decoded snapshot aliased source workflow: %#v", decoded)
	}
}

func workflowStepByName(t *testing.T, workflow Workflow, name string) WorkflowStep {
	t.Helper()
	for _, step := range workflow.Steps {
		if step.Name == name {
			return step
		}
	}
	t.Fatalf("workflow step %q not found", name)
	return WorkflowStep{}
}

func mustMarshalWorkflow(t *testing.T, wf Workflow) []byte {
	t.Helper()
	data, err := json.Marshal(wf)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
