package state

import "testing"

func TestWorkflowEventTriggerIdentityDistinguishesDeliveryAndRule(t *testing.T) {
	const (
		streamA = "relay:events:orders"
		streamB = "relay:events:payments"
		group   = "relay-worker"
		msgA    = "1700000000000-0"
		msgB    = "1700000000001-0"
		ruleA   = "event:workflow:6:orders"
		ruleB   = "event:workflow:7:payment"
	)
	base := WorkflowEventTriggerIdentity(streamA, group, msgA, ruleA)

	t.Run("redelivery preserves identity", func(t *testing.T) {
		if again := WorkflowEventTriggerIdentity(streamA, group, msgA, ruleA); again != base {
			t.Fatalf("redelivery identity = %q, want %q", again, base)
		}
	})

	t.Run("distinct logical events stay distinct", func(t *testing.T) {
		for name, got := range map[string]string{
			"source stream": WorkflowEventTriggerIdentity(streamB, group, msgA, ruleA),
			"group":         WorkflowEventTriggerIdentity(streamA, "other-group", msgA, ruleA),
			"message id":    WorkflowEventTriggerIdentity(streamA, group, msgB, ruleA),
		} {
			if got == base {
				t.Errorf("%s collision: both identities are %q", name, base)
			}
		}
	})

	t.Run("distinct rules for one event stay distinct", func(t *testing.T) {
		if got := WorkflowEventTriggerIdentity(streamA, group, msgA, ruleB); got == base {
			t.Fatalf("rule collision: both identities are %q", base)
		}
	})

	t.Run("rule identity alone is not the trigger identity", func(t *testing.T) {
		if base == ruleA {
			t.Fatal("trigger identity equals the rule identity; the delivery tuple is missing")
		}
	})

	t.Run("separator-bearing components cannot alias", func(t *testing.T) {
		left := WorkflowEventTriggerIdentity("a:b", "c", msgA, ruleA)
		right := WorkflowEventTriggerIdentity("a", "b:c", msgA, ruleA)
		if left == right {
			t.Fatalf("length framing collided: %q", left)
		}
		left = WorkflowEventTriggerIdentity("ab", "c", msgA, ruleA)
		right = WorkflowEventTriggerIdentity("a", "bc", msgA, ruleA)
		if left == right {
			t.Fatalf("length framing collided across boundary: %q", left)
		}
	})
}
