package app

import (
	"strings"
	"testing"
)

// Event rule names resolve at parse time: an omitted name takes the rule's
// destination reference (the handler for a handler rule, the workflow for a
// workflow rule), while an explicit name becomes a distinct invocation
// identity that never collides with the historical "<app>/<handler>" key an
// unnamed rule on the same handler keeps.
func TestEventRuleEffectiveNameDefaultsToDestination(t *testing.T) {
	tmpl := mustParse(t, `
runtime: nodejs24.x
events:
  - handler: index.track
    pattern:
      status: [INSERT]
  - name: audit
    handler: index.track
    pattern:
      status: [DELETE]
  - workflow: flow
    pattern:
      status: [UPDATE]
workflows:
  - name: flow
    start: done
    steps:
      - name: done
        succeed: true
`)
	if len(tmpl.Events) != 3 {
		t.Fatalf("events = %d, want 3", len(tmpl.Events))
	}
	unnamed, named, wf := tmpl.Events[0], tmpl.Events[1], tmpl.Events[2]

	if unnamed.Identity() != "index.track" || unnamed.InvocationIdentity() != "index.track" {
		t.Fatalf("unnamed rule identity = %q/%q, want the handler reference",
			unnamed.Identity(), unnamed.InvocationIdentity())
	}
	if named.Identity() != "audit" || named.InvocationIdentity() == "index.track" {
		t.Fatalf("named rule identity = %q/%q, want the explicit name on its own key",
			named.Identity(), named.InvocationIdentity())
	}
	if wf.Identity() != "flow" || !wf.IsWorkflow() {
		t.Fatalf("unnamed workflow rule identity = %q, want the workflow reference", wf.Identity())
	}
	seen := map[string]bool{}
	for i, rule := range tmpl.Events {
		key := rule.InvocationIdentity()
		if seen[key] {
			t.Fatalf("rule %d reuses invocation identity %q", i, key)
		}
		seen[key] = true
	}
}

func TestExplicitEventNameStaysStableWhenHandlerChanges(t *testing.T) {
	first := mustParse(t, `
runtime: nodejs24.x
events:
  - name: index.track
    handler: index.track
    pattern:
      status: [INSERT]
`)
	second := mustParse(t, `
runtime: nodejs24.x
events:
  - name: index.track
    handler: index.audit
    pattern:
      status: [INSERT]
`)
	if first.Events[0].InvocationIdentity() == "index.track" {
		t.Fatal("explicit name must use a distinct typed identity")
	}
	if first.Events[0].InvocationIdentity() != second.Events[0].InvocationIdentity() {
		t.Fatal("explicit rule identity changed with its handler destination")
	}
}

// An explicit event name colliding with another rule's EFFECTIVE (omitted)
// name is rejected: names — explicit or resolved — are unique within the app.
func TestEventRuleExplicitNameRejectsEffectiveNameCollision(t *testing.T) {
	_, err := ParseTemplate([]byte(`
runtime: nodejs24.x
events:
  - handler: index.track
    pattern:
      status: [INSERT]
  - name: index.track
    handler: other.notify
    pattern:
      status: [DELETE]
`))
	if err == nil {
		t.Fatal("expected a duplicate-name error")
	}
	if !strings.Contains(err.Error(), `duplicate event name "index.track"`) {
		t.Fatalf("err = %v, want the duplicate event name error", err)
	}
}
