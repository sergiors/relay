//go:build integration && nats

package nats_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	brokernats "relay/internal/broker/nats"
	"relay/internal/invocation"
)

// TestBackendInvocationStateSerializesSiblingMutationsPerDelivery proves that
// repeated Backend.InvocationState handles for one delivery share the
// backend's per-delivery mutation coordinator: racing sibling claims and
// completions against the shared record all persist, every sibling keeps
// attempt 1 with its own distinct token, and a separately published delivery
// claims and completes concurrently under its own independent key.
func TestBackendInvocationStateSerializesSiblingMutationsPerDelivery(t *testing.T) {
	s := newStateScope(t)
	const siblings = 4
	const distinctInv = "distinct/run"

	// Given: several production handles for one delivery, built through the
	// same Backend path every consumer uses, plus one handle for a distinct
	// delivery published through the harness.
	handleFor := func(identity brokernats.MessageIdentity) invocation.State {
		t.Helper()
		state, err := s.harness.backend.InvocationState(
			t.Context(),
			brokernats.TransportMessage{Identity: identity}, s.log)
		if err != nil {
			t.Fatalf("InvocationState: %v", err)
		}
		return state
	}
	views := make([]invocation.State, siblings)
	for i := range views {
		views[i] = handleFor(s.identity)
	}
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	ack, err := s.adm.js.Publish(ctx, s.harness.subject,
		[]byte(`{"state":"sibling-distinct"}`))
	if err != nil {
		t.Fatalf("publish distinct delivery: %v", err)
	}
	distinctIdentity := s.harness.identity(ack.Sequence)
	distinct := handleFor(distinctIdentity)

	invocationFor := func(i int) string {
		return fmt.Sprintf("sibling/%d.run", i)
	}

	type outcome struct {
		started   bool
		claim     invocation.Claim
		wait      time.Duration
		tryErr    error
		completed bool
	}

	// When: every handle races its claim and completion against the real
	// key-value bucket at the same moment (channel synchronization only).
	outcomes := make([]outcome, siblings+1)
	attempts := make([]func(), siblings+1)
	for i := range attempts {
		state, inv := distinct, distinctInv
		if i < siblings {
			state, inv = views[i], invocationFor(i)
		}
		attempts[i] = func() {
			o := &outcomes[i]
			o.started, o.claim, o.wait, o.tryErr =
				state.TryStart(inv, resilienceHorizon)
			if o.tryErr == nil && o.started {
				o.completed = state.MarkComplete(inv, o.claim)
			}
		}
	}
	raceAll(attempts)

	// Then: each sibling and the distinct delivery observe a determinate,
	// fresh attempt-1 claim that its own completion confirmed.
	tokens := make(map[string]int, len(outcomes))
	for i, o := range outcomes {
		label := fmt.Sprintf("sibling %d", i)
		if i == siblings {
			label = "distinct delivery"
		}
		if o.tryErr != nil {
			t.Fatalf("%s: TryStart must be determinate: %v", label, o.tryErr)
		}
		if !o.started || o.claim.Attempt != 1 ||
			o.claim.Token == "" || o.wait != 0 {
			t.Errorf("%s: TryStart = (started %v, attempt %d, token %q, "+
				"wait %s), want a fresh attempt-1 claim",
				label, o.started, o.claim.Attempt, o.claim.Token, o.wait)
		}
		if !o.completed {
			t.Errorf("%s: MarkComplete refused the confirmed claim", label)
		}
		if first, dup := tokens[o.claim.Token]; dup {
			t.Errorf("%s: token %q duplicates handle %d: each claim must "+
				"mint its own fencing token", label, o.claim.Token, first)
		}
		tokens[o.claim.Token] = i
	}

	// And: fresh backend handles read every persisted sibling completion from
	// the shared record, while each delivery's record stays independent.
	freshShared := handleFor(s.identity)
	for i := 0; i < siblings; i++ {
		if !freshShared.IsComplete(invocationFor(i)) {
			t.Errorf("fresh handle does not observe completion of %q",
				invocationFor(i))
		}
	}
	if freshShared.IsComplete(distinctInv) {
		t.Error("shared-delivery record contains the distinct delivery's " +
			"invocation")
	}
	freshDistinct := handleFor(distinctIdentity)
	if !freshDistinct.IsComplete(distinctInv) {
		t.Error("fresh handle does not observe the distinct delivery's " +
			"completion")
	}
	if freshDistinct.IsComplete(invocationFor(0)) {
		t.Error("distinct-delivery record contains a sibling invocation")
	}
}
