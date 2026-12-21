//go:build integration && nats

package nats_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"testing"
	"time"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/testutil"
)

// This file pins concurrent Relay workers sharing one transport scope against
// real JetStream and schema-isolated PostgreSQL: two independent backend
// connections run the real Consume loop over the SAME stream, durable
// consumer, invocation-state bucket, and dead-letter store, and the shared
// claim discipline must admit exactly one attempt per invocation while every
// delivery settles exactly once. Work distribution between the two loops is
// deliberately not asserted: the server may hand every delivery to one puller,
// so the deterministic contract is aggregate exactly-once settlement plus a
// cross-worker claim-fencing observation through the second connection.

// TestConsumeConcurrentWorkersSettleSharedDurableExactlyOnce drives two
// workers through the full delivery lifecycle at the same time and then
// proves one worker's claim is enforced by the other worker's connection.
func TestConsumeConcurrentWorkersSettleSharedDurableExactlyOnce(t *testing.T) {
	const eventCount = 6

	scope := newConsumeScope(t, func(cfg *brokernats.Config) {
		// Handlers settle quickly; a generous ack window keeps CI stalls
		// from producing a redelivery that would break exactly-once
		// dispatch without being the behavior under test.
		cfg.AckWait = 5 * time.Second
	})

	second := scope.harness.restart()
	ensureCtx, ensureCancel := context.WithTimeout(t.Context(), operationTimeout)
	defer ensureCancel()
	if err := second.EnsureGroup(ensureCtx); err != nil {
		t.Fatalf("EnsureGroup (second worker): %v", err)
	}
	secondConsumer := newTransportConsumer(t, second, brokerConfig(scope))

	script := &handlerScript{}
	handler := func(
		ctx context.Context, msgID string, event map[string]any,
	) error {
		script.noteDispatch(msgID)
		state, err := deliveryState(ctx, script)
		if err != nil {
			return err
		}
		invocationID, ok := event["invocation"].(string)
		if !ok || invocationID == "" {
			err := fmt.Errorf("event for delivery %s carries no invocation id", msgID)
			script.noteDefect(err)
			return err
		}
		claim, started, wait, err := claimInvocation(state, script, invocationID)
		if err != nil {
			return err
		}
		if !started {
			// Each invocation is published exactly once and no other
			// claimant exists, so a first dispatch must always claim;
			// anything else means the shared durable double-dispatched.
			err := fmt.Errorf(
				"invocation %s was not claimable on its first dispatch "+
					"(wait %s)", invocationID, wait)
			script.noteDefect(err)
			return protectedSkip(invocationID)
		}
		if !state.MarkComplete(invocationID, claim) {
			err := fmt.Errorf("MarkComplete refused attempt %d", claim.Attempt)
			script.noteDefect(err)
			return err
		}
		return nil
	}

	startLoop := func(consumer transportConsumer) *consumeRun {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		run := &consumeRun{cancel: cancel, done: make(chan struct{})}
		go func() {
			run.err = consumer.Consume(ctx, handler)
			close(run.done)
		}()
		t.Cleanup(func() {
			run.cancel()
			select {
			case <-run.done:
				if run.err != nil {
					t.Errorf("Consume returned %v after cancellation, want nil", run.err)
				}
			case <-time.After(operationTimeout):
				t.Error("Consume did not stop after cancellation")
			}
		})
		return run
	}

	// Both workers run concurrently over the shared durable.
	firstLoop := startLoop(scope.consumer)
	secondLoop := startLoop(secondConsumer)

	identities := make([]brokernats.MessageIdentity, 0, eventCount)
	for i := 0; i < eventCount; i++ {
		identities = append(identities, scope.publishEvent(t, fmt.Sprintf(
			`{"invocation":"jobs/concurrent%d.run"}`, i)))
	}

	testutil.WaitFor(t, operationTimeout,
		"both workers to settle every shared delivery", func() bool {
			return scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})

	firstLoop.stop(t)
	secondLoop.stop(t)

	script.requireClean(t)

	claims := script.admittedClaims()
	if len(claims) != eventCount {
		t.Fatalf("admitted claims = %d, want exactly one per published "+
			"invocation (%d)", len(claims), eventCount)
	}
	claimedIDs := make(map[string]int, eventCount)
	for _, claim := range claims {
		if claim.attempt != 1 {
			t.Fatalf("invocation %s claimed at attempt %d, want a single "+
				"attempt-1 claim", claim.id, claim.attempt)
		}
		claimedIDs[claim.id]++
	}
	for i := 0; i < eventCount; i++ {
		id := fmt.Sprintf("jobs/concurrent%d.run", i)
		if claimedIDs[id] != 1 {
			t.Fatalf("invocation %s claimed %d times, want exactly once",
				id, claimedIDs[id])
		}
	}

	gotIDs := script.messageIDs()
	wantIDs := make([]string, 0, eventCount)
	for _, identity := range identities {
		wantIDs = append(wantIDs, identity.String())
	}
	sort.Strings(gotIDs)
	sort.Strings(wantIDs)
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("dispatches = %d, want %d (one per delivery)",
			len(gotIDs), len(wantIDs))
	}
	for i := range wantIDs {
		if gotIDs[i] != wantIDs[i] {
			t.Fatalf("dispatched message IDs = %v, want exactly the published "+
				"identities %v", gotIDs, wantIDs)
		}
	}

	records := scope.records(t)
	if len(records) != eventCount {
		t.Fatalf("delivery records = %d, want one per published delivery (%d)",
			len(records), eventCount)
	}
	for key, raw := range records {
		var record observedStateRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			t.Fatalf("decode record %s: %v", key, err)
		}
		if !record.SettlementAuthorized || record.AckEvidence == nil {
			t.Fatalf("record %s = %+v, want durable settlement authorization "+
				"and evidence", key, record)
		}
		if len(record.Invocations) != 1 {
			t.Fatalf("record %s invocations = %d, want exactly one",
				key, len(record.Invocations))
		}
		for id, entry := range record.Invocations {
			if entry.Phase != "complete" {
				t.Fatalf("record %s invocation %s phase = %q, want complete",
					key, id, entry.Phase)
			}
		}
	}

	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %d, want none for successful deliveries",
			len(rows))
	}
	for _, identity := range identities {
		scope.requireDisposition(t, identity, delivery.Settled)
	}

	// Cross-worker fencing: a fresh claim made through the first worker's
	// connection is visible as protection through the second worker's own
	// connection over the shared invocation-state bucket, which also proves
	// both workers bound one resource generation (a mismatched generation
	// would refuse the delivery identity above instead). The pending
	// delivery dies with the harness's per-test stream and bucket cleanup.
	fenceIdentity := scope.publishEvent(t, `{"invocation":"jobs/fence.run"}`)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	fenceMessage, err := scope.consumer.Acquire(ctx, 1)
	if err != nil || len(fenceMessage) != 1 {
		t.Fatalf("Acquire (fence) = (%d messages, %v), want one delivery",
			len(fenceMessage), err)
	}
	firstState, err := scope.harness.backend.InvocationState(
		ctx, fenceMessage[0], scope.harness.log)
	if err != nil {
		t.Fatalf("InvocationState (first worker): %v", err)
	}
	started, claim, wait, err := firstState.TryStart(
		"jobs/fence.run", resilienceHorizon)
	if err != nil || !started || claim.Attempt != 1 || wait != 0 {
		t.Fatalf("TryStart (first worker) = (started %v, claim %+v, wait %s, "+
			"err %v), want a fresh attempt-1 claim", started, claim, wait, err)
	}
	secondState, err := second.InvocationState(
		ctx, fenceMessage[0], scope.harness.log)
	if err != nil {
		t.Fatalf("InvocationState (second worker): %v", err)
	}
	started, _, wait, err = secondState.TryStart(
		"jobs/fence.run", resilienceHorizon)
	if err != nil || started || wait <= 0 {
		t.Fatalf("TryStart (second worker) = (started %v, wait %s, err %v), "+
			"want the first worker's claim to protect the invocation",
			started, wait, err)
	}
	if fenceIdentity.String() != fenceMessage[0].Identity.String() {
		t.Fatalf("fence delivery identity = %s, want %s",
			fenceMessage[0].Identity, fenceIdentity)
	}
}

// brokerConfig returns the consumer settings the worker supplies so both
// workers share one dead-letter store and event bound.
func brokerConfig(scope *consumeScope) broker.ConsumerConfig {
	return broker.ConsumerConfig{
		Log:           scope.harness.log,
		MaxEventBytes: 1 << 20,
		DLQStore:      scope.store,
	}
}
