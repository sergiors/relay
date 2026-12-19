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
	"relay/internal/schedule"
)

// TestDeliverScheduleMessageWithoutHandlerStaysPending: a schedule occurrence
// arriving when schedule dispatch is not configured must stay pending with a
// surfaced configuration error and never fall through to event matching.
func TestDeliverScheduleMessageWithoutHandlerStaysPending(t *testing.T) {
	coord := &fakeCoordinator{
		ackSettlement: Settlement{Settled: true, Disposition: delivery.Settled},
	}
	proc, _ := newTestProcessor(t, 256)
	occ := testOccurrence()

	outcome, err := proc.Deliver(
		context.Background(), scheduleMessage(t, occ),
		3, func(context.Context, string, map[string]any) error {
			t.Fatal("event handler must not run for a schedule message")
			return nil
		}, nil, coord,
	)

	if outcome != "pending" || err == nil ||
		!strings.Contains(err.Error(), "not configured") {
		t.Fatalf("Deliver = (%q, %v), want (pending, not-configured error)",
			outcome, err)
	}
	assertOps(t, coord.ops)
}

// TestDeliverScheduleMessageRoutesToScheduleHandler: a valid schedule
// occurrence is prepared and dispatched through the schedule handler with the
// decoded occurrence and its handler payload, never through event matching,
// and settles only on a confirmed acknowledgement.
func TestDeliverScheduleMessageRoutesToScheduleHandler(t *testing.T) {
	coord := &fakeCoordinator{
		ackSettlement: Settlement{Settled: true, Disposition: delivery.Settled},
	}
	proc, _ := newTestProcessor(t, 256)
	occ := testOccurrence()

	var (
		called     bool
		gotMsgID   string
		gotOcc     = schedule.Occurrence{}
		gotPayload []byte
	)
	scheduleHandler := func(
		_ context.Context, msgID string,
		o schedule.Occurrence, payload []byte,
	) error {
		called, gotMsgID, gotOcc, gotPayload = true, msgID, o, payload
		return nil
	}
	eventCalled := false

	outcome, err := proc.Deliver(
		context.Background(), scheduleMessage(t, occ),
		3, func(context.Context, string, map[string]any) error {
			eventCalled = true
			return nil
		}, scheduleHandler, coord,
	)

	if outcome != "acked" || err != nil {
		t.Fatalf("Deliver = (%q, %v), want (acked, nil)", outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatchSchedule, opAcknowledge)
	if eventCalled {
		t.Fatal("event handler must not run for a schedule message")
	}
	if !called || gotMsgID != testMsgID {
		t.Fatalf("schedule handler = (called %v, %q), want (true, %q)",
			called, gotMsgID, testMsgID)
	}
	assertOccurrence(t, gotOcc, occ)
	if !bytes.Equal(gotPayload, occ.Payload()) {
		t.Fatalf("payload = %s, want %s", gotPayload, occ.Payload())
	}
}

// TestDeliverSchedulePrepareFailureReturnsPendingError: schedule state that
// cannot be made recoverable is surfaced and never dispatched or settled.
func TestDeliverSchedulePrepareFailureReturnsPendingError(t *testing.T) {
	prepareErr := errors.New("state store unavailable")
	coord := &fakeCoordinator{prepareErr: prepareErr}
	proc, _ := newTestProcessor(t, 256)

	outcome, err := proc.DeliverSchedule(
		context.Background(), testMsgID, 3, testOccurrence(),
		`{}`, func(context.Context, string, schedule.Occurrence, []byte) error {
			t.Fatal("schedule handler must not run when preparation fails")
			return nil
		}, coord,
	)

	if outcome != "pending" || !errors.Is(err, prepareErr) {
		t.Fatalf("DeliverSchedule = (%q, %v), want (pending, prepare error)",
			outcome, err)
	}
	assertOps(t, coord.ops, opPrepare)
}

// TestDeliverScheduleRetryableFailureStaysPending: an ordinary schedule
// handler failure is retried later — no settlement, no dead letter.
func TestDeliverScheduleRetryableFailureStaysPending(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)

	outcome, err := proc.DeliverSchedule(
		context.Background(), testMsgID, 3, testOccurrence(), `{}`,
		func(context.Context, string, schedule.Occurrence, []byte) error {
			return errors.New("handler boom")
		}, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("DeliverSchedule = (%q, %v), want (pending, nil)",
			outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatchSchedule)
}

// TestDeliverScheduleProtectedInvocationStaysPending: a protected skip is
// never settled or dead-lettered.
func TestDeliverScheduleProtectedInvocationStaysPending(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)

	outcome, err := proc.DeliverSchedule(
		context.Background(), testMsgID, 3, testOccurrence(), `{}`,
		func(context.Context, string, schedule.Occurrence, []byte) error {
			return fmt.Errorf("claim skipped: %w",
				invocation.ErrInvocationNotEligible)
		}, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("DeliverSchedule = (%q, %v), want (pending, nil)",
			outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatchSchedule)
}

// TestDeliverScheduleShutdownCancellationStaysPending: cancellation during
// shutdown leaves the occurrence pending for a later reclaim.
func TestDeliverScheduleShutdownCancellationStaysPending(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	outcome, err := proc.DeliverSchedule(
		ctx, testMsgID, 3, testOccurrence(), `{}`,
		func(context.Context, string, schedule.Occurrence, []byte) error {
			return fmt.Errorf("handler canceled: %w", context.Canceled)
		}, coord,
	)

	if outcome != "pending" || err != nil {
		t.Fatalf("DeliverSchedule = (%q, %v), want (pending, nil)",
			outcome, err)
	}
	assertOps(t, coord.ops, opPrepare, opDispatchSchedule)
}

// TestDeliverScheduleObsoleteAcknowledges: removed configuration is an
// intentional change — the occurrence is acknowledged, never retried or
// dead-lettered, and only a confirmed settlement yields acked. A superseded
// acknowledgement stays pending without surfacing an error.
func TestDeliverScheduleObsoleteAcknowledges(t *testing.T) {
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
		{"unsettled",
			Settlement{Disposition: delivery.Unknown}, nil, "pending", nil},
		{"superseded ack",
			Settlement{}, delivery.ErrSuperseded, "pending", nil},
		{"ack error",
			Settlement{}, errAckNotConfirmed, "pending",
			errAckNotConfirmed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coord := &fakeCoordinator{
				ackSettlement: tc.settlement, ackErr: tc.ackErr,
			}
			proc, _ := newTestProcessor(t, 256)

			outcome, err := proc.DeliverSchedule(
				context.Background(), testMsgID, 3, testOccurrence(), `{}`,
				func(context.Context, string, schedule.Occurrence,
					[]byte,
				) error {
					return fmt.Errorf("schedule removed: %w",
						invocation.ErrInvocationObsolete)
				}, coord,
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
			assertOps(t, coord.ops,
				opPrepare, opDispatchSchedule, opAcknowledge)
		})
	}
}

// TestDeliverScheduleInvalidDeadLettersWithoutSettlement: a semantically
// invalid occurrence is non-retryable — dead-lettered through the schedule
// operation with the raw transport value preserved, never separately settled.
func TestDeliverScheduleInvalidDeadLettersWithoutSettlement(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)
	occ := testOccurrence()
	raw := string(scheduleMessage(t, occ).Value.Text)

	outcome, err := proc.DeliverSchedule(
		context.Background(), testMsgID, 3, occ, raw,
		func(context.Context, string, schedule.Occurrence, []byte) error {
			return fmt.Errorf("bad firing: %w", invocation.ErrScheduleInvalid)
		}, coord,
	)

	if outcome != "dlq" || !errors.Is(err, invocation.ErrScheduleInvalid) {
		t.Fatalf("DeliverSchedule = (%q, %v), want (dlq, invalid)",
			outcome, err)
	}
	assertOps(t, coord.ops,
		opPrepare, opDispatchSchedule, opSchedDLQPersist, opSchedDLQAck)
	if coord.schedDlqMsgID != testMsgID || coord.schedDlqRaw != raw ||
		coord.schedDlqDeliveries != 3 {
		t.Fatalf("schedule dead-letter = (%q, raw %q, %d), want (%q, raw, 3)",
			coord.schedDlqMsgID, coord.schedDlqRaw, coord.schedDlqDeliveries,
			testMsgID)
	}
	if coord.schedDlqReplay != nil {
		t.Fatalf("replay payload = %s, want none for an invalid occurrence",
			coord.schedDlqReplay)
	}
	assertOccurrence(t, coord.schedDlqOcc, occ)
}

// TestDeliverScheduleExhaustedDeadLettersWithOccurrencePayload: exhaustion
// dead-letters through the schedule operation with the exact handler payload
// as the replay body, and never settles separately.
func TestDeliverScheduleExhaustedDeadLettersWithOccurrencePayload(t *testing.T) {
	coord := &fakeCoordinator{}
	proc, _ := newTestProcessor(t, 256)
	occ := testOccurrence()

	outcome, err := proc.DeliverSchedule(
		context.Background(), testMsgID, 3, occ, `{}`,
		func(context.Context, string, schedule.Occurrence, []byte) error {
			return fmt.Errorf("attempts spent: %w",
				invocation.ErrInvocationExhausted)
		}, coord,
	)

	if outcome != "dlq" ||
		!errors.Is(err, invocation.ErrInvocationExhausted) {
		t.Fatalf("DeliverSchedule = (%q, %v), want (dlq, exhausted)",
			outcome, err)
	}
	assertOps(t, coord.ops,
		opPrepare, opDispatchSchedule, opSchedDLQPersist, opSchedDLQAck)
	if !bytes.Equal(coord.schedDlqReplay, occ.Payload()) {
		t.Fatalf("replay payload = %s, want %s",
			coord.schedDlqReplay, occ.Payload())
	}
	if !errors.Is(coord.schedDlqReason, invocation.ErrInvocationExhausted) {
		t.Fatalf("dead-letter reason = %v, want the exhaustion signal",
			coord.schedDlqReason)
	}
}

// TestDeliverScheduleAcknowledgementSettlementVariants: after a successful
// dispatch only a confirmed settlement yields acked; unsettled results stay
// pending, a superseded acknowledgement stays pending without an error, and
// any other acknowledgement error is surfaced with the pending outcome.
func TestDeliverScheduleAcknowledgementSettlementVariants(t *testing.T) {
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
		{"unsettled unknown disposition",
			Settlement{Disposition: delivery.Unknown}, nil, "pending", nil},
		{"superseded ack",
			Settlement{}, delivery.ErrSuperseded, "pending", nil},
		{"ack error",
			Settlement{}, errAckNotConfirmed, "pending",
			errAckNotConfirmed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coord := &fakeCoordinator{
				ackSettlement: tc.settlement, ackErr: tc.ackErr,
			}
			proc, _ := newTestProcessor(t, 256)

			outcome, err := proc.DeliverSchedule(
				context.Background(), testMsgID, 3, testOccurrence(), `{}`,
				func(context.Context, string, schedule.Occurrence,
					[]byte,
				) error {
					return nil
				}, coord,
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
			assertOps(t, coord.ops,
				opPrepare, opDispatchSchedule, opAcknowledge)
		})
	}
}
