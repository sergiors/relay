package app

import (
	"strings"
	"testing"
	"time"

	"relay/internal/retry"
)

const workflowTemplatePrefix = `
runtime: nodejs24.x
events:
  - handler: handler.main
    pattern:
      status: [COMPLETED]
`

func TestWorkflowAllowsConditionalInfiniteLoop(t *testing.T) {
	tmpl := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: wf
    start: choose
    steps:
      - name: choose
        switch:
          - when:
              status: [retry]
            next: loop-a
        default: done
      - name: loop-a
        wait: 5s
        next: loop-b
      - name: loop-b
        wait: 5s
        next: loop-a
      - name: done
        succeed: true
`)
	if len(tmpl.Workflows) != 1 {
		t.Fatalf("workflows = %d, want 1", len(tmpl.Workflows))
	}
}

func TestParseWorkflowFullGraph(t *testing.T) {
	tmpl := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: order-flow
    start: load
    timeout: 2h
    steps:
      - name: load
        task: handlers.load
        timeout: 20s
        retries: 2
        next: decide
        catch: failed
      - name: decide
        switch:
          - when:
              status: [ok]
            next: sleep
          - when:
              status: [retry]
            next: load
        default: done
      - name: sleep
        wait: 1m
        next: done
      - name: done
        succeed: true
      - name: failed
        fail: order rejected
`)
	if len(tmpl.Workflows) != 1 {
		t.Fatalf("workflows = %d, want 1", len(tmpl.Workflows))
	}
	wf := tmpl.Workflows[0]
	if wf.Name != "order-flow" || wf.Start != "load" {
		t.Fatalf("workflow identity = %q/%q", wf.Name, wf.Start)
	}
	if wf.Timeout != 2*time.Hour {
		t.Fatalf("timeout = %s, want 2h", wf.Timeout)
	}
	if len(wf.Steps) != 5 {
		t.Fatalf("steps = %d, want 5", len(wf.Steps))
	}
	load := wf.Steps[0]
	if load.Kind != WorkflowStepTask || load.Task != "handlers.load" ||
		load.Timeout != 20*time.Second || load.Retries != 2 ||
		load.Next != "decide" || load.Catch != "failed" {
		t.Fatalf("load step = %+v", load)
	}
	decide := wf.Steps[1]
	if decide.Kind != WorkflowStepSwitch || decide.Default != "done" || len(decide.Cases) != 2 {
		t.Fatalf("decide step = %+v", decide)
	}
	if decide.Cases[1].Next != "load" {
		t.Fatalf("second case next = %q, want load", decide.Cases[1].Next)
	}
	sleep := wf.Steps[2]
	if sleep.Kind != WorkflowStepWait || sleep.Wait != time.Minute || sleep.Next != "done" {
		t.Fatalf("sleep step = %+v", sleep)
	}
	if wf.Steps[3].Kind != WorkflowStepSucceed {
		t.Fatalf("done kind = %q", wf.Steps[3].Kind)
	}
	if wf.Steps[4].Kind != WorkflowStepFail || wf.Steps[4].FailMessage != "order rejected" {
		t.Fatalf("failed step = %+v", wf.Steps[4])
	}
}

func TestParseWorkflowDefaults(t *testing.T) {
	tmpl := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: quick
    start: work
    steps:
      - name: work
        task: handler.work
        next: done
      - name: done
        succeed: true
`)
	wf := tmpl.Workflows[0]
	if wf.Timeout != DefaultWorkflowTimeout {
		t.Fatalf("timeout = %s, want %s", wf.Timeout, DefaultWorkflowTimeout)
	}
	task := wf.Steps[0]
	if task.Timeout != DefaultTimeout {
		t.Fatalf("task timeout = %s, want %s", task.Timeout, DefaultTimeout)
	}
	if task.Retries != retry.DefaultRetries {
		t.Fatalf("task retries = %d, want %d", task.Retries, retry.DefaultRetries)
	}
}

// A switch may put its default inside the switch mapping instead of beside it.
func TestParseWorkflowSwitchMappingForm(t *testing.T) {
	tmpl := mustParse(t, workflowTemplatePrefix+`
workflows:
  - name: route
    start: choose
    steps:
      - name: choose
        switch:
          cases:
            - when:
                status: [ok]
              next: done
          default: failed
      - name: done
        succeed: true
      - name: failed
        fail: no match
`)
	if len(tmpl.Workflows[0].Steps[0].Cases) != 1 {
		t.Fatalf("cases = %d, want 1", len(tmpl.Workflows[0].Steps[0].Cases))
	}
}

// Event and schedule destinations may name a workflow instead of a handler.
func TestParseWorkflowDestinations(t *testing.T) {
	tmpl := mustParse(t, `
runtime: nodejs24.x
events:
  - workflow: order
    pattern:
      type: [order.created]
schedules:
  - name: nightly
    workflow: order
    cron: "0 3 * * *"
workflows:
  - name: order
    start: done
    steps:
      - name: done
        succeed: true
`)
	if len(tmpl.Events) != 1 || tmpl.Events[0].Workflow != "order" || tmpl.Events[0].Handler != "" {
		t.Fatalf("event = %+v", tmpl.Events)
	}
	if !tmpl.Events[0].IsWorkflow() || tmpl.Events[0].Destination() != "workflow:order" {
		t.Fatalf("event destination = %q", tmpl.Events[0].Destination())
	}
	if len(tmpl.Schedules) != 1 || tmpl.Schedules[0].Workflow != "order" ||
		tmpl.Schedules[0].Handler != "" {
		t.Fatalf("schedule = %+v", tmpl.Schedules)
	}
	if !tmpl.Schedules[0].IsWorkflow() || tmpl.Schedules[0].Destination() != "workflow:order" {
		t.Fatalf("schedule destination = %q", tmpl.Schedules[0].Destination())
	}
	if !tmpl.NeedsRuntime() {
		t.Fatal("a workflow template must require a runtime")
	}
	if tmpl.Events[0].Timeout != DefaultTimeout {
		t.Fatalf("event timeout = %s, want %s", tmpl.Events[0].Timeout, DefaultTimeout)
	}
}

func TestWorkflowPrefixHandlerCoexistsWithWorkflowDestination(t *testing.T) {
	tmpl := mustParse(t, `
runtime: nodejs24.x
workflows:
  - name: orders
    start: done
    steps:
      - name: done
        succeed: true
events:
  - name: invoke-handler
    handler: workflow:orders.load
    pattern: {type: [handler]}
  - name: invoke-workflow
    workflow: orders
    pattern: {type: [workflow]}
schedules:
  - name: nightly-handler
    handler: workflow:orders.load
    cron: "0 3 * * *"
`)
	handlerRule, workflowRule := tmpl.Events[0], tmpl.Events[1]
	if handlerRule.InvocationIdentity() == workflowRule.InvocationIdentity() {
		t.Fatalf("handler and workflow invocation identities collide: %q",
			handlerRule.InvocationIdentity())
	}
	if handlerRule.Destination() != "workflow:orders.load" ||
		workflowRule.Destination() != "workflow:orders" {
		t.Fatalf("destinations = %q and %q", handlerRule.Destination(), workflowRule.Destination())
	}
	if got := tmpl.Schedules[0].Handler; got != "workflow:orders.load" {
		t.Fatalf("schedule handler = %q", got)
	}
}

func TestParseWorkflowRejections(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name: "duplicate workflow",
			yaml: `
workflows:
  - name: dup
    start: done
    steps:
      - name: done
        succeed: true
  - name: dup
    start: done
    steps:
      - name: done
        succeed: true
`,
			wantErr: `duplicate workflow name "dup"`,
		},
		{
			name: "invalid workflow name",
			yaml: `
workflows:
  - name: Bad
    start: done
    steps:
      - name: done
        succeed: true
`,
			wantErr: "invalid workflow name",
		},
		{
			name: "missing start",
			yaml: `
workflows:
  - name: wf
    steps:
      - name: done
        succeed: true
`,
			wantErr: "start is required",
		},
		{
			name: "unknown start",
			yaml: `
workflows:
  - name: wf
    start: missing
    steps:
      - name: done
        succeed: true
`,
			wantErr: `start step "missing" does not exist`,
		},
		{
			name: "duplicate step",
			yaml: `
workflows:
  - name: wf
    start: done
    steps:
      - name: done
        succeed: true
      - name: done
        fail: again
`,
			wantErr: `duplicate step name "done"`,
		},
		{
			name: "unknown workflow key",
			yaml: `
workflows:
  - name: wf
    start: done
    extra: true
    steps:
      - name: done
        succeed: true
`,
			wantErr: "unknown key(s) \"extra\"",
		},
		{
			name: "unknown step key",
			yaml: `
workflows:
  - name: wf
    start: done
    steps:
      - name: done
        succeed: true
        extra: true
`,
			wantErr: "unknown key(s) \"extra\"",
		},
		{
			name: "multiple kinds",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        task: handler.a
        wait: 5s
        next: done
      - name: done
        succeed: true
`,
			wantErr: "exactly one of task, switch, wait, succeed, or fail is allowed",
		},
		{
			name: "missing kind",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        next: done
      - name: done
        succeed: true
`,
			wantErr: "exactly one of task, switch, wait, succeed, or fail is required",
		},
		{
			name: "task missing task",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        next: done
      - name: done
        succeed: true
`,
			wantErr: "exactly one of task, switch, wait, succeed, or fail is required",
		},
		{
			name: "task missing next",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        task: handler.a
      - name: done
        succeed: true
`,
			wantErr: "next is required",
		},
		{
			name: "invalid task handler",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        task: not-a-handler
        next: done
      - name: done
        succeed: true
`,
			wantErr: "must be of the form module.function",
		},
		{
			name: "task timeout too large",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        task: handler.a
        timeout: 16m
        next: done
      - name: done
        succeed: true
`,
			wantErr: "exceeds max",
		},
		{
			name: "task retries below minimum",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        task: handler.a
        retries: -1
        next: done
      - name: done
        succeed: true
`,
			wantErr: "retries",
		},
		{
			name: "wait too short",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        wait: 500ms
        next: done
      - name: done
        succeed: true
`,
			wantErr: "must be at least",
		},
		{
			name: "wait too long",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        wait: 2161h
        next: done
      - name: done
        succeed: true
`,
			wantErr: "must not exceed",
		},
		{
			name: "fail empty",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        fail: ""
`,
			wantErr: "fail is required",
		},
		{
			name: "succeed false",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        succeed: false
`,
			wantErr: "succeed must be true",
		},
		{
			name: "switch no cases",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        switch: []
        default: done
      - name: done
        succeed: true
`,
			wantErr: "at least one case",
		},
		{
			name: "switch no default",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        switch:
          - when:
              status: [ok]
            next: done
      - name: done
        succeed: true
`,
			wantErr: "default is required",
		},
		{
			name: "switch unknown case key",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        switch:
          - when:
              status: [ok]
            next: done
            extra: true
        default: done
      - name: done
        succeed: true
`,
			wantErr: "unknown key(s) \"extra\"",
		},
		{
			name: "switch empty when",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        switch:
          - when: {}
            next: done
        default: done
      - name: done
        succeed: true
`,
			wantErr: "when must contain at least one condition",
		},
		{
			name: "unknown next",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        task: handler.a
        next: missing
      - name: done
        succeed: true
`,
			wantErr: `transitions to unknown step "missing"`,
		},
		{
			name: "unknown catch",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        task: handler.a
        next: done
        catch: missing
      - name: done
        succeed: true
`,
			wantErr: `transitions to unknown step "missing"`,
		},
		{
			name: "unreachable step",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        succeed: true
      - name: orphan
        succeed: true
`,
			wantErr: "unreachable step(s) \"orphan\"",
		},
		{
			name: "no terminal",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        wait: 5s
        next: a
`,
			wantErr: "at least one succeed or fail step is required",
		},
		{
			name: "workflow timeout too short",
			yaml: `
workflows:
  - name: wf
    start: done
    timeout: 500ms
    steps:
      - name: done
        succeed: true
`,
			wantErr: "must be at least",
		},
		{
			name: "workflow timeout too long",
			yaml: `
workflows:
  - name: wf
    start: done
    timeout: 2161h
    steps:
      - name: done
        succeed: true
`,
			wantErr: "must not exceed",
		},
		{
			name: "event unknown workflow",
			yaml: `
events:
  - workflow: missing
    pattern:
      status: [COMPLETED]
`,
			wantErr: "references an unknown workflow",
		},
		{
			name: "event multiple destinations",
			yaml: `
events:
  - handler: handler.main
    workflow: wf
    pattern:
      status: [COMPLETED]
workflows:
  - name: wf
    start: done
    steps:
      - name: done
        succeed: true
`,
			wantErr: "multiple destinations",
		},
		{
			name: "schedule unknown workflow",
			yaml: `
schedules:
  - name: nightly
    workflow: missing
    cron: "0 3 * * *"
`,
			wantErr: "references an unknown workflow",
		},
		{
			name: "duplicate event workflow destination",
			yaml: `
events:
  - workflow: wf
    pattern:
      status: [COMPLETED]
  - workflow: wf
    pattern:
      status: [FAILED]
workflows:
  - name: wf
    start: done
    steps:
      - name: done
        succeed: true
`,
			wantErr: `duplicate event workflow "wf"`,
		},
		{
			name: "schedule multiple destinations",
			yaml: `
schedules:
  - name: nightly
    handler: handler.main
    workflow: wf
    cron: "0 3 * * *"
workflows:
  - name: wf
    start: done
    steps:
      - name: done
        succeed: true
`,
			wantErr: "multiple destinations",
		},
		{
			name: "next on terminal step",
			yaml: `
workflows:
  - name: wf
    start: a
    steps:
      - name: a
        succeed: true
        next: b
      - name: b
        fail: nope
`,
			wantErr: "next is only valid on a task or wait step",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			src := tc.yaml
			if !strings.Contains(src, "runtime:") {
				src = "runtime: nodejs24.x\n" + src
			}
			if !strings.Contains(src, "events:") {
				src += `
events:
  - handler: handler.main
    pattern:
      status: [COMPLETED]
`
			}
			_, err := ParseTemplate([]byte(src))
			if err == nil {
				t.Fatalf("ParseTemplate succeeded, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}
