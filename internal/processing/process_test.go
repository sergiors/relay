//go:build !integration && !e2e

package processing

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"relay/internal/delivery"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
)

// TestDeliverEventSettlesAfterSuccessfulDispatch verifies the ordinary event
// path: state is prepared before dispatch, the handler runs with the prepared
// context and the decoded event, and only a confirmed settlement is reported
// as acked.
func TestDeliverEventSettlesAfterSuccessfulDispatch(t *testing.T) {
	coord := &fakeCoordinator{
		ackSettlement: Settlement{Settled: true, Disposition: delivery.Settled},
	}
	proc, _ := newTestProcessor(t, 256)

	var (
		called bool
		gotCtx context.Context
		gotID  string
		gotEvt map[string]any
	)
	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		called, gotCtx, gotID, gotEvt = true, ctx, msgID, event
		return nil
	}

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"kind":"order.created"}`),
		3, handler, nil, coord,
	)

	if outcome != "acked" || err != nil {
		t.Fatalf("Deliver = (%q, %v), want (acked, nil)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatch, opAcknowledge)
	if !called {
		t.Fatal("handler was not invoked")
	}
	if gotCtx != coord.preparedCtx {
		t.Fatal("handler did not receive the context returned by PrepareState")
	}
	if gotID != testMsgID {
		t.Fatalf("handler msgID = %q, want %q", gotID, testMsgID)
	}
	if gotEvt["kind"] != "order.created" {
		t.Fatalf("handler event = %v, want the decoded raw event", gotEvt)
	}
	if coord.prepareMsgID != testMsgID || coord.prepareDeliveries != 3 {
		t.Fatalf("PrepareState = (%q, %d), want (%q, 3)",
			coord.prepareMsgID, coord.prepareDeliveries, testMsgID)
	}
	if coord.ackMsgID != testMsgID {
		t.Fatalf("Acknowledge msgID = %q, want %q", coord.ackMsgID, testMsgID)
	}
}

// TestDeliverPrepareFailureLeavesPendingWithoutDispatch: state that cannot be
// made recoverable must never reach the handler or the source settlement.
func TestDeliverPrepareFailureLeavesPendingWithoutDispatch(t *testing.T) {
	coord := &fakeCoordinator{prepareErr: errors.New("state store unavailable")}
	proc, _ := newTestProcessor(t, 256)

	handler := func(context.Context, string, map[string]any) error {
		t.Fatal("handler must not run when state preparation fails")
		return nil
	}

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`), 3, handler, nil, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("Deliver = (%q, %v), want (pending, nil)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare)
}

// TestDeliverRetryableHandlerFailureLeavesPending: an ordinary handler error
// is retryable, so the delivery is neither settled nor dead-lettered.
func TestDeliverRetryableHandlerFailureLeavesPending(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)

	handler := func(context.Context, string, map[string]any) error {
		return errors.New("handler boom")
	}

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`), 3, handler, nil, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("Deliver = (%q, %v), want (pending, nil)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatch)
}

// TestDeliverProtectedInvocationLeavesPending: a delivery skipped because an
// invocation is protected (running or in retry backoff on another replica)
// must stay pending without spending an ACK or a dead letter.
func TestDeliverProtectedInvocationLeavesPending(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)

	handler := func(context.Context, string, map[string]any) error {
		return fmt.Errorf("claim skipped: %w", invocation.ErrInvocationNotEligible)
	}

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`), 3, handler, nil, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("Deliver = (%q, %v), want (pending, nil)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatch)
}

// TestDeliverShutdownCancellationLeavesPending: a handler failure caused by
// shutdown cancellation is never settled or dead-lettered; a later reclaim
// retries it.
func TestDeliverShutdownCancellationLeavesPending(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	handler := func(context.Context, string, map[string]any) error {
		return fmt.Errorf("handler canceled: %w", context.Canceled)
	}

	outcome, err := proc.Deliver(
		ctx, eventMessage(`{"a":1}`), 3, handler, nil, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("Deliver = (%q, %v), want (pending, nil)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatch)
}

// TestDeliverExhaustedHandlerDeadLettersBeforeAnySettlement pins the DLQ
// ordering contract: the processor delegates rows-then-ack to the single
// dead-letter operation and never issues a separate settlement for the
// delivery.
func TestDeliverExhaustedHandlerDeadLettersBeforeAnySettlement(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)
	exhausted := &invocation.HandlerExhaustedError{
		Invocations: []invocation.ExhaustedInvocation{{
			App: "fn", Handler: "mod.run", Attempts: 5,
			Err: errors.New("boom"),
		}},
	}

	handler := func(context.Context, string, map[string]any) error {
		return exhausted
	}

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"kind":"order.created"}`),
		3, handler, nil, coord,
	)

	if outcome != "dlq" || !errors.Is(err, invocation.ErrInvocationExhausted) {
		t.Fatalf("Deliver = (%q, %v), want (dlq, exhausted)", outcome, err)
	}
	assertOps(t, coord.ops,
		opPrepare, opDispatch, opDLQPersist, opDLQAck)
	if !errors.Is(coord.dlqReason, invocation.ErrInvocationExhausted) {
		t.Fatalf("dead-letter reason = %v, want the exhaustion signal",
			coord.dlqReason)
	}
	if coord.dlqMsg.ID != testMsgID || coord.dlqDeliveries != 3 {
		t.Fatalf("dead-letter = (%q, %d), want (%q, 3)",
			coord.dlqMsg.ID, coord.dlqDeliveries, testMsgID)
	}
	if want := []byte(`{"kind":"order.created"}`); !bytes.Equal(coord.dlqReplay, want) {
		t.Fatalf("replay payload = %s, want %s", coord.dlqReplay, want)
	}
}

// TestDeliverDeadLetterWriteFailureIssuesNoSettlement: when the dead-letter
// operation cannot persist its rows its typed settlement reports no confirmed
// settlement, so the processor leaves the delivery pending — the exhaustion
// reason is surfaced for the span, and no separate Acknowledge is ever issued
// around that operation.
func TestDeliverDeadLetterWriteFailureIssuesNoSettlement(t *testing.T) {
	coord := &fakeCoordinator{dlqWriteErr: errors.New("dlq store down")}
	proc, _ := newTestProcessor(t, 256)
	exhausted := &invocation.HandlerExhaustedError{
		Invocations: []invocation.ExhaustedInvocation{
			{App: "fn", Handler: "mod.run", Attempts: 5},
		},
	}

	handler := func(context.Context, string, map[string]any) error {
		return exhausted
	}

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`), 3, handler, nil, coord,
	)

	if outcome != "pending" || !errors.Is(err, invocation.ErrInvocationExhausted) {
		t.Fatalf("Deliver = (%q, %v), want (pending, exhausted) — unconfirmed dead-letter settlement must stay pending",
			outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatch, opDLQPersist)
}

// TestDeliverUnsettledAcknowledgementStaysPending: Settled is the only
// control signal; a pending, unknown, or unread disposition — even a
// diagnostic "settled" label — never yields the acked outcome.
func TestDeliverUnsettledAcknowledgementStaysPending(t *testing.T) {
	cases := []struct {
		name       string
		settlement Settlement
	}{
		{"pending disposition", Settlement{Disposition: delivery.Pending}},
		{"unknown disposition", Settlement{Disposition: delivery.Unknown}},
		{"unread disposition", Settlement{Disposition: delivery.Unread}},
		{"settled label without settlement",
			Settlement{Disposition: delivery.Settled}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coord := &fakeCoordinator{ackSettlement: tc.settlement}
			proc, _ := newTestProcessor(t, 256)

			outcome, err := proc.Deliver(
				context.Background(), eventMessage(`{"a":1}`),
				3, func(context.Context, string, map[string]any) error {
					return nil
				}, nil, coord,
			)

			if outcome != "pending" || err != nil {
				t.Fatalf("Deliver = (%q, %v), want (pending, nil)",
					outcome, err)
			}
			assertOps(t, coord.ops, opPrepare, opDispatch, opAcknowledge)
		})
	}
}

// TestDeliverAcknowledgementErrorStaysPending: an unconfirmed ACK is never
// reported as acked, and it never routes the delivery to the DLQ. The
// adapter records the ACK failure on its own settlement telemetry, so the
// message outcome stays an ordinary pending result.
func TestDeliverAcknowledgementErrorStaysPending(t *testing.T) {
	coord := &fakeCoordinator{ackErr: errAckNotConfirmed}
	proc, _ := newTestProcessor(t, 256)

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`),
		3, func(context.Context, string, map[string]any) error {
			return nil
		}, nil, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("Deliver = (%q, %v), want (pending, nil)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatch, opAcknowledge)
}

// TestDeliverMissingBodyClearsReferenceWithoutHandlerWork: data loss is
// reported distinctly and only the dangling reference is cleared — no
// handler attempt, no dead letter, no settlement.
func TestDeliverMissingBodyClearsReferenceWithoutHandlerWork(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)
	msg := delivery.Message{ID: testMsgID, Body: delivery.BodyMissing}

	outcome, err := proc.Deliver(
		context.Background(), msg,
		3, func(context.Context, string, map[string]any) error {
			t.Fatal("handler must not run for a missing body")
			return nil
		}, nil, coord,
	)

	if outcome != "missing" || err == nil ||
		!strings.Contains(err.Error(), "body no longer exists") {
		t.Fatalf("Deliver = (%q, %v), want (missing, body-lost error)",
			outcome, err)
	}
	assertOps(t, coord.ops, opClearMissing)
	if coord.clearMissingMsg.ID != testMsgID {
		t.Fatalf("ClearMissing msgID = %q, want %q",
			coord.clearMissingMsg.ID, testMsgID)
	}
}

// TestDeliverMalformedPayloadDeadLettersBeforeDispatch: a payload that cannot
// decode is non-retryable — it is dead-lettered with its field-level
// diagnostic and never dispatched.
func TestDeliverMalformedPayloadDeadLettersBeforeDispatch(t *testing.T) {
	malformed := eventMessage(`{"a":1}`)
	malformed.Value = delivery.Field{State: delivery.FieldMalformed}
	cases := []struct {
		name       string
		msg        delivery.Message
		wantReason string
	}{
		{"missing value field",
			delivery.Message{ID: testMsgID, Body: delivery.BodyPresent},
			"missing 'value' field"},
		{"non-string value field", malformed,
			"'value' field is not a string"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coord := &fakeCoordinator{}
			proc, _ := newTestProcessor(t, 256)

			outcome, err := proc.Deliver(
				context.Background(), tc.msg,
				3, func(context.Context, string, map[string]any) error {
					t.Fatal("handler must not run for a malformed payload")
					return nil
				}, nil, coord,
			)

			if outcome != "dlq" || err == nil ||
				!strings.Contains(err.Error(), tc.wantReason) {
				t.Fatalf("Deliver = (%q, %v), want (dlq, %q)",
					outcome, err, tc.wantReason)
			}
			assertOps(t, coord.ops, opDLQPersist, opDLQAck)
			if coord.dlqReplay != nil {
				t.Fatalf("replay payload = %s, want none for an undecodable payload",
					coord.dlqReplay)
			}
		})
	}
}

// TestDeliverOversizedEventDeadLettersBeforeDecode: a raw value over the cap
// is rejected without decoding or dispatch, counted once, and dead-lettered
// with the measured size — never with the payload.
func TestDeliverOversizedEventDeadLettersBeforeDecode(t *testing.T) {
	const maxEventBytes = 16
	coord := &fakeCoordinator{}
	proc, meters := newTestProcessor(t, maxEventBytes)
	value := `{"kind":"oversized.payload"}`

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(value),
		3, func(context.Context, string, map[string]any) error {
			t.Fatal("handler must not run for an oversized event")
			return nil
		}, nil, coord,
	)

	if outcome != "dlq" || !errors.Is(err, ErrEventOversized) {
		t.Fatalf("Deliver = (%q, %v), want (dlq, oversized)", outcome, err)
	}
	var oversize *EventOversizedError
	if !errors.As(err, &oversize) ||
		oversize.Bytes != len(value) || oversize.MaxBytes != maxEventBytes {
		t.Fatalf("oversize = %+v, want Bytes %d MaxBytes %d",
			oversize, len(value), maxEventBytes)
	}
	if got := meters.Counter(metrics.MetricEventsOversized); got != 1 {
		t.Fatalf("oversized counter = %d, want 1", got)
	}
	assertOps(t, coord.ops, opDLQPersist, opDLQAck)
	if !errors.Is(coord.dlqReason, ErrEventOversized) {
		t.Fatalf("dead-letter reason = %v, want the oversized sentinel",
			coord.dlqReason)
	}
	if strings.Contains(string(coord.dlqReplay), "oversized.payload") {
		t.Fatal("replay payload must not carry the oversized raw value")
	}
}

// TestDeliverTombstoneAcknowledgesWithoutDispatch: a confirmed tombstone is
// settled directly — no state preparation, no handler attempt. Only a
// confirmed settlement yields acked; an unconfirmed or superseded attempt
// stays pending.
func TestDeliverTombstoneAcknowledgesWithoutDispatch(t *testing.T) {
	cases := []struct {
		name        string
		settlement  Settlement
		ackErr      error
		wantOutcome string
		wantErr     error
	}{
		{"settled",
			Settlement{Settled: true, Disposition: delivery.Settled}, nil,
			"acked", nil},
		{"unsettled pending disposition",
			Settlement{Disposition: delivery.Pending}, nil, "pending", nil},
		{"unsettled unknown disposition",
			Settlement{Disposition: delivery.Unknown}, nil, "pending", nil},
		{"ack error",
			Settlement{}, errAckNotConfirmed, "pending",
			errAckNotConfirmed},
		{"superseded ack",
			Settlement{}, delivery.ErrSuperseded, "pending", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coord := &fakeCoordinator{
				ackSettlement: tc.settlement, ackErr: tc.ackErr,
			}
			proc, _ := newTestProcessor(t, 256)

			outcome, err := proc.Deliver(
				context.Background(), eventMessage("default"),
				3, func(context.Context, string, map[string]any) error {
					t.Fatal("handler must not run for a tombstone")
					return nil
				}, nil, coord,
			)

			if outcome != tc.wantOutcome {
				t.Fatalf("outcome = %q, want %q", outcome, tc.wantOutcome)
			}
			switch {
			case tc.wantErr == nil && err != nil:
				t.Fatalf("err = %v, want nil", err)
			case tc.wantErr != nil && !errors.Is(err, tc.wantErr):
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			assertOps(t, coord.ops, opAcknowledge)
		})
	}
}

// TestDeliverHandlerPanicLeavesPending: a panic in the handler handoff is
// converted into the failure path — reported, but never settled.
func TestDeliverHandlerPanicLeavesPending(t *testing.T) {
	coord := &fakeCoordinator{
		ackSettlement: Settlement{Settled: true, Disposition: delivery.Settled},
	}
	proc, _ := newTestProcessor(t, 256)

	handler := func(context.Context, string, map[string]any) error {
		panic("handler exploded")
	}

	outcome, err := proc.Deliver(
		context.Background(), eventMessage(`{"a":1}`), 3, handler, nil, coord,
	)

	if outcome != "panic" || err == nil ||
		!strings.Contains(err.Error(), "panic") {
		t.Fatalf("Deliver = (%q, %v), want (panic, error)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatch)
}
