//go:build !integration && !e2e

package processing

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"relay/internal/delivery"
	"relay/internal/invocation"
	"relay/internal/observability/metrics"
	"relay/internal/schedule"
)

// The recorded Coordinator operations, in the order the processor issues them.
// The two dead-letter operations record their adapter contract as two visible
// steps: dead-letter rows are persisted first, and the source is acknowledged
// only inside the same operation after the write succeeded.
const (
	opPrepare          = "prepare"
	opDispatch         = "dispatch"
	opDispatchSchedule = "dispatch_schedule"
	opAcknowledge      = "acknowledge"
	opDLQPersist       = "dead_letter.persist"
	opDLQAck           = "dead_letter.ack"
	opSchedDLQPersist  = "dead_letter_schedule.persist"
	opSchedDLQAck      = "dead_letter_schedule.ack"
	opClearMissing     = "clear_missing"
)

type preparedStateKey struct{}

// fakeCoordinator is a lightweight fake of the Coordinator operation contract.
// Each scenario supplies its handler; Dispatch and DispatchSchedule invoke it
// and return its error unchanged. dlqWriteErr simulates an adapter whose
// dead-letter persistence fails: per the contract the operation then leaves
// the source pending and performs no settlement. dlqResults scripts the typed
// Settlement each DeadLetter call returns, in call order — including an atomic
// refusal that surfaces bounded UncoveredExhaustions for the shared recovery
// pass.
type fakeCoordinator struct {
	ops []string

	prepareErr    error
	ackSettlement Settlement
	ackErr        error
	dlqWriteErr   error
	dlqResults    []Settlement

	preparedCtx        context.Context
	prepareMsgID       string
	prepareDeliveries  int64
	dispatchCtx        context.Context
	dispatchMsgID      string
	dispatchEvent      map[string]any
	scheduleMsgID      string
	scheduleOcc        schedule.Occurrence
	schedulePayload    []byte
	ackMsgID           string
	ackEligibility     invocation.MatchingEligibility
	ackHasEligibility  bool
	dlqEligibility     invocation.MatchingEligibility
	dlqHasEligibility  bool
	dlqMsg             delivery.Message
	dlqReason          error
	dlqDeliveries      int64
	dlqReplay          []byte
	schedDlqMsgID      string
	schedDlqOcc        schedule.Occurrence
	schedDlqRaw        string
	schedDlqReason     error
	schedDlqDeliveries int64
	schedDlqReplay     []byte
	clearMissingMsg    delivery.Message
}

func (f *fakeCoordinator) PrepareState(
	ctx context.Context, msgID string, deliveryNum int64,
) (context.Context, error) {
	f.ops = append(f.ops, opPrepare)
	f.prepareMsgID = msgID
	f.prepareDeliveries = deliveryNum
	if f.prepareErr != nil {
		return nil, f.prepareErr
	}
	prepared := context.WithValue(ctx, preparedStateKey{}, msgID)
	f.preparedCtx = prepared
	return prepared, nil
}

func (f *fakeCoordinator) Dispatch(
	ctx context.Context, handler Handler, msgID string, event map[string]any,
) error {
	f.ops = append(f.ops, opDispatch)
	f.dispatchCtx = ctx
	f.dispatchMsgID = msgID
	f.dispatchEvent = event
	return handler(ctx, msgID, event)
}

func (f *fakeCoordinator) DispatchSchedule(
	ctx context.Context, handler ScheduleHandler, msgID string,
	occ schedule.Occurrence, payload []byte,
) error {
	f.ops = append(f.ops, opDispatchSchedule)
	f.scheduleMsgID = msgID
	f.scheduleOcc = occ
	f.schedulePayload = payload
	return handler(ctx, msgID, occ, payload)
}

func (f *fakeCoordinator) Acknowledge(
	ctx context.Context, msgID string,
) (Settlement, error) {
	f.ops = append(f.ops, opAcknowledge)
	f.ackMsgID = msgID
	f.ackEligibility, f.ackHasEligibility = invocation.MatchingEligibilityFrom(ctx)
	return f.ackSettlement, f.ackErr
}

func (f *fakeCoordinator) DeadLetter(
	ctx context.Context, msg delivery.Message, reason error,
	deliveries int64, replayPayload []byte,
) Settlement {
	f.dlqMsg = msg
	f.dlqReason = reason
	f.dlqDeliveries = deliveries
	f.dlqReplay = replayPayload
	f.dlqEligibility, f.dlqHasEligibility = invocation.MatchingEligibilityFrom(ctx)
	// Scripted settlement results are consumed per DeadLetter call in order.
	// With no script left the fake reports a confirmed dead-letter settlement
	// (rows persisted and the source acknowledged — the ordinary success the
	// outcome classification derives from); dlqWriteErr reports the zero
	// Settlement (nothing persisted, nothing acknowledged) so the processor
	// leaves the delivery pending.
	var scripted Settlement
	if len(f.dlqResults) > 0 {
		scripted = f.dlqResults[0]
		f.dlqResults = f.dlqResults[1:]
	} else {
		scripted = Settlement{Settled: true, Disposition: delivery.Settled}
	}
	f.ops = append(f.ops, opDLQPersist)
	if f.dlqWriteErr != nil {
		return Settlement{}
	}
	f.ops = append(f.ops, opDLQAck)
	return scripted
}

func (f *fakeCoordinator) DeadLetterSchedule(
	ctx context.Context, msgID string, occ schedule.Occurrence,
	rawValue string, reason error, deliveries int64, replayPayload []byte,
) {
	f.schedDlqMsgID = msgID
	f.schedDlqOcc = occ
	f.schedDlqRaw = rawValue
	f.schedDlqReason = reason
	f.schedDlqDeliveries = deliveries
	f.schedDlqReplay = replayPayload
	f.ops = append(f.ops, opSchedDLQPersist)
	if f.dlqWriteErr != nil {
		return
	}
	f.ops = append(f.ops, opSchedDLQAck)
}

func (f *fakeCoordinator) ClearMissing(ctx context.Context, msg delivery.Message) {
	f.ops = append(f.ops, opClearMissing)
	f.clearMissingMsg = msg
}

const testMsgID = "1760000000000-0"

// errAckNotConfirmed is the shared ACK-failure sentinel: the same instance
// feeds the fake's failure and the scenario's expected error so errors.Is
// identity holds across the table-driven cases.
var errAckNotConfirmed = errors.New("ack not confirmed")

func newTestProcessor(
	t *testing.T, maxEventBytes int,
) (*Processor, *metrics.Registry) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	meters := metrics.New()
	return New(log, meters, maxEventBytes), meters
}

func eventMessage(value string) delivery.Message {
	return delivery.Message{
		ID:    testMsgID,
		Body:  delivery.BodyPresent,
		Value: delivery.Field{State: delivery.FieldString, Text: value},
	}
}

func testOccurrence() schedule.Occurrence {
	return schedule.Occurrence{
		App:         "fn",
		Schedule:    "nightly",
		Handler:     "mod.run",
		ScheduledAt: time.Date(2026, 10, 26, 8, 30, 0, 0, time.UTC),
	}
}

func scheduleMessage(t *testing.T, occ schedule.Occurrence) delivery.Message {
	t.Helper()
	envelope, err := occ.Envelope()
	if err != nil {
		t.Fatalf("occurrence envelope: %v", err)
	}
	return eventMessage(string(envelope))
}

func assertOps(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("coordinator operations = %v, want %v", got, want)
	}
}

func assertOccurrence(t *testing.T, got, want schedule.Occurrence) {
	t.Helper()
	if got.App != want.App || got.Schedule != want.Schedule ||
		got.Handler != want.Handler ||
		!got.ScheduledAt.Equal(want.ScheduledAt) {
		t.Fatalf("occurrence = %+v, want %+v", got, want)
	}
}
