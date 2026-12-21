//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"testing"
	"time"

	"relay/internal/testutil"
)

// TestReplayDLQWithInvocationKeyResolvesExactNamedRuleTimeout pins the exact
// rule identity contract of a persisted named-rule replay: two DISTINCT NAMED
// rules share one handler but carry different timeouts, and replaying the
// second rule's InvocationKey must bound the handler by THAT rule's timeout.
// A handler-based resolution would pick the first rule's much shorter timeout,
// so the two configured values are deliberately far apart and distinguishable
// from the app default.
func TestReplayDLQWithInvocationKeyResolvesExactNamedRuleTimeout(t *testing.T) {
	const (
		firstTimeout  = 7 * time.Second
		secondTimeout = 45 * time.Second
	)
	exec := &deadlineExecutor{}
	pf := parsedFn(t, "named-app", `runtime: nodejs24.x
events:
  - name: first
    handler: index.track
    timeout: 7s
    pattern:
      type: [user]
  - name: second
    handler: index.track
    timeout: 45s
    pattern:
      type: [user]
`, exec)
	events := pf.fn.Template.Events
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if events[0].Handler != events[1].Handler {
		t.Fatalf("fixture must share one handler across both rules, got %q and %q",
			events[0].Handler, events[1].Handler)
	}
	invocationKey := "named-app/" + events[1].InvocationIdentity()
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)

	before := time.Now()
	if err := r.ReplayDLQWithInvocationKey(
		context.Background(), "named-app", "index.track", invocationKey,
		[]byte(`{"type":"user"}`), "", "",
	); err != nil {
		t.Fatalf("ReplayDLQWithInvocationKey: %v", err)
	}
	deadline, ok := exec.got()
	if !ok {
		t.Fatal("replayed handler ran without a timeout deadline")
	}
	got := deadline.Sub(before)
	if got < secondTimeout-time.Second || got > secondTimeout+time.Second {
		t.Fatalf("handler timeout = %s, want the keyed rule's %s "+
			"(handler-based or first-rule resolution would report %s or the default)",
			got, secondTimeout, firstTimeout)
	}
}

// TestReplayDLQWithInvocationKeyRejectsRemovedNamedRule pins that a persisted
// named-rule key addresses that EXACT rule: when the named rule is gone but its
// recorded handler still exists under a sibling rule, the keyed replay is
// refused with ErrHandlerNotFound and no handler executes — a shared handler
// can never stand in for a removed rule.
func TestReplayDLQWithInvocationKeyRejectsRemovedNamedRule(t *testing.T) {
	exec := &deadlineExecutor{}
	pf := parsedFn(t, "named-app", `runtime: nodejs24.x
events:
  - name: kept
    handler: index.track
    timeout: 7s
    pattern:
      type: [user]
  - handler: index.track
    pattern:
      type: [other]
`, exec)
	// The named rule "removed" (7 characters) is not in the template, while its
	// recorded handler index.track is still configured — under the "kept" named
	// rule and the unnamed sibling.
	removedKey := "named-app/event:handler:7:removed"
	r := NewWithMetrics([]*PreparedApp{pf}, testutil.DiscardLogger(), nil)

	err := r.ReplayDLQWithInvocationKey(
		context.Background(), "named-app", "index.track", removedKey,
		[]byte(`{"type":"user"}`), "", "",
	)
	if !errors.Is(err, ErrHandlerNotFound) {
		t.Fatalf("replay of a removed named rule = %v, want ErrHandlerNotFound", err)
	}
	if _, executed := exec.got(); executed {
		t.Fatal("a removed named rule must not execute, even when a sibling shares its handler")
	}
}
