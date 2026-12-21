package nats

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/processing"
	"relay/internal/schedule"
	"relay/internal/testutil"
)

func testConsumerForTiming(ackWait time.Duration) *Consumer {
	backend := &Backend{config: Config{AckWait: ackWait}}
	return &Consumer{backend: backend, log: testutil.DiscardLogger()}
}

func TestAckKeepAliveExtendsWindowUntilDispatchStops(t *testing.T) {
	handle := newTestAckHandle(cleanupIdentity(1), 1)
	consumer := testConsumerForTiming(200 * time.Millisecond)
	message := TransportMessage{Identity: cleanupIdentity(1), ack: handle}

	stop := consumer.startAckKeepAlive(context.Background(), message)
	deadline := time.Now().Add(2 * time.Second)
	for handle.inProgressCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := handle.inProgressCount(); got < 2 {
		t.Fatal("the ack window was not extended immediately and periodically")
	}

	stop()
	settled := handle.inProgressCount()
	time.Sleep(300 * time.Millisecond)
	if got := handle.inProgressCount(); got != settled {
		t.Fatalf("keepalive continued after stop: %d -> %d", settled, got)
	}
	stop()
}

// TestAckKeepAliveUsesBoundConsumerWindow proves the interval comes from the
// bound consumer's operator-set configuration, not the configured minimum: a 30s
// configured minimum with a 10s AckWait lowered by a 200ms BackOff must heartbeat
// within a few hundred milliseconds.
func TestAckKeepAliveUsesBoundConsumerWindow(t *testing.T) {
	handle := newTestAckHandle(cleanupIdentity(11), 1)
	consumer := testConsumerForTiming(30 * time.Second)
	consumer.ackWindow = effectiveRedeliveryWindow(jetstream.ConsumerConfig{
		AckWait: 10 * time.Second,
		BackOff: []time.Duration{200 * time.Millisecond, time.Second},
	}, consumer.backend.config.AckWait)
	message := TransportMessage{Identity: cleanupIdentity(11), ack: handle}

	stop := consumer.startAckKeepAlive(context.Background(), message)
	defer stop()
	deadline := time.Now().Add(time.Second)
	for handle.inProgressCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := handle.inProgressCount(); got < 2 {
		t.Fatal("keepalive used the configured minimum instead of the bound operator window")
	}
}

func TestAckKeepAliveUsesOperatorAckWait(t *testing.T) {
	handle := newTestAckHandle(cleanupIdentity(13), 1)
	consumer := testConsumerForTiming(30 * time.Second)
	consumer.ackWindow = effectiveRedeliveryWindow(jetstream.ConsumerConfig{
		AckWait: 200 * time.Millisecond,
	}, consumer.backend.config.AckWait)
	message := TransportMessage{Identity: cleanupIdentity(13), ack: handle}

	stop := consumer.startAckKeepAlive(context.Background(), message)
	defer stop()
	deadline := time.Now().Add(time.Second)
	for handle.inProgressCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := handle.inProgressCount(); got < 2 {
		t.Fatal("keepalive ignored the operator AckWait")
	}
}

// TestAckKeepAliveStopsAtDispatchBound proves a stuck worker does not extend the
// ack window forever: after DispatchTimeout the keepalive stops even though the
// dispatch context is still live.
func TestAckKeepAliveStopsAtDispatchBound(t *testing.T) {
	handle := newTestAckHandle(cleanupIdentity(12), 1)
	consumer := testConsumerForTiming(200 * time.Millisecond)
	consumer.ackWindow = 200 * time.Millisecond
	consumer.dispatchTimeout = 150 * time.Millisecond
	message := TransportMessage{Identity: cleanupIdentity(12), ack: handle}

	stop := consumer.startAckKeepAlive(context.Background(), message)
	defer stop()
	time.Sleep(300 * time.Millisecond)
	atBound := handle.inProgressCount()
	time.Sleep(300 * time.Millisecond)
	if got := handle.inProgressCount(); got != atBound {
		t.Fatalf("keepalive continued past its dispatch bound: %d -> %d",
			atBound, got)
	}
	if atBound == 0 {
		t.Fatal("keepalive never ran before its dispatch bound")
	}
}

func TestDispatchTimeoutResolution(t *testing.T) {
	if DefaultDispatchTimeout != 15*time.Minute {
		t.Fatalf("DefaultDispatchTimeout = %s, want the 15m handler cap",
			DefaultDispatchTimeout)
	}
	if got := resolveDispatchTimeout(0); got != DefaultDispatchTimeout {
		t.Fatalf("zero dispatch timeout = %s, want %s", got, DefaultDispatchTimeout)
	}
	if got := resolveDispatchTimeout(time.Hour); got != MaxDispatchTimeout {
		t.Fatalf("oversized dispatch timeout = %s, want the %s ceiling",
			got, MaxDispatchTimeout)
	}
	if got := resolveDispatchTimeout(5 * time.Minute); got != 5*time.Minute {
		t.Fatalf("configured dispatch timeout = %s, want 5m", got)
	}
	consumer := newConsumer(&Backend{config: Config{}}, ConsumerConfig{
		Log: testutil.DiscardLogger(),
	})
	if consumer.dispatchTimeout != DefaultDispatchTimeout {
		t.Fatalf("consumer dispatch timeout = %s, want %s",
			consumer.dispatchTimeout, DefaultDispatchTimeout)
	}
}

func TestEffectiveRedeliveryWindowPrefersShortestBoundSetting(t *testing.T) {
	cases := []struct {
		name       string
		cfg        jetstream.ConsumerConfig
		configured time.Duration
		want       time.Duration
	}{
		{
			name: "ack wait",
			cfg:  jetstream.ConsumerConfig{AckWait: 45 * time.Second},
			want: 45 * time.Second,
		},
		{
			name: "shorter backoff overrides ack wait",
			cfg: jetstream.ConsumerConfig{
				AckWait: 45 * time.Second,
				BackOff: []time.Duration{30 * time.Second, 90 * time.Second},
			},
			want: 30 * time.Second,
		},
		{
			name:       "fallback to configured minimum",
			cfg:        jetstream.ConsumerConfig{},
			configured: 30 * time.Second,
			want:       30 * time.Second,
		},
		{
			name: "ignores non-positive backoff",
			cfg: jetstream.ConsumerConfig{
				AckWait: 45 * time.Second,
				BackOff: []time.Duration{0, -time.Second},
			},
			want: 45 * time.Second,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := effectiveRedeliveryWindow(tc.cfg, tc.configured); got != tc.want {
				t.Fatalf("effectiveRedeliveryWindow = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestAckKeepAliveStopsWithContext(t *testing.T) {
	handle := newTestAckHandle(cleanupIdentity(2), 1)
	consumer := testConsumerForTiming(200 * time.Millisecond)
	message := TransportMessage{Identity: cleanupIdentity(2), ack: handle}

	ctx, cancel := context.WithCancel(context.Background())
	stop := consumer.startAckKeepAlive(ctx, message)
	cancel()
	// The stop function must join the goroutine even after cancellation; the
	// test reaching this assertion without blocking is the shutdown contract.
	stop()
}

// TestAckKeepAliveSendsImmediateInProgress pins M1: the server timer started at
// Fetch, so the first extension is sent before the first ticker interval. A
// one-hour window means the ticker cannot be responsible for the observed call.
func TestAckKeepAliveSendsImmediateInProgress(t *testing.T) {
	handle := newTestAckHandle(cleanupIdentity(2), 1)
	consumer := testConsumerForTiming(time.Hour)
	message := TransportMessage{Identity: cleanupIdentity(2), ack: handle}

	stop := consumer.startAckKeepAlive(context.Background(), message)
	defer stop()
	deadline := time.Now().Add(time.Second)
	for handle.inProgressCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := handle.inProgressCount(); got != 1 {
		t.Fatalf("immediate InProgress calls = %d, want exactly 1", got)
	}
	time.Sleep(50 * time.Millisecond)
	if got := handle.inProgressCount(); got != 1 {
		t.Fatalf("ticker ran before its interval: %d calls", got)
	}
}

func TestAckKeepAliveStopsOnServerError(t *testing.T) {
	handle := newTestAckHandle(cleanupIdentity(3), 1)
	handle.inProgressErr = errors.New("message is no longer ours")
	// A short window would tick aggressively; the immediate failure must stop
	// the keepalive before any ticker runs.
	consumer := testConsumerForTiming(20 * time.Millisecond)
	message := TransportMessage{Identity: cleanupIdentity(3), ack: handle}

	stop := consumer.startAckKeepAlive(context.Background(), message)
	defer stop()
	deadline := time.Now().Add(2 * time.Second)
	for handle.inProgressCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := handle.inProgressCount(); got != 1 {
		t.Fatalf("keepalive calls after a server error = %d, want 1", got)
	}
	time.Sleep(300 * time.Millisecond)
	if got := handle.inProgressCount(); got != 1 {
		t.Fatalf("keepalive retried after its handle failed: %d calls", got)
	}
}

func TestAckKeepAliveNoHandleIsNoop(t *testing.T) {
	consumer := testConsumerForTiming(200 * time.Millisecond)
	stop := consumer.startAckKeepAlive(
		context.Background(), TransportMessage{Identity: cleanupIdentity(4)})
	stop()
}

func TestConsumeRequiresConfiguration(t *testing.T) {
	consumer := testConsumerForTiming(time.Second)
	if err := consumer.Consume(context.Background(), nil); err == nil {
		t.Fatal("Consume accepted a nil handler")
	}
	consumer.maxEventBytes = 1
	if err := consumer.Consume(context.Background(),
		func(context.Context, string, map[string]any) error { return nil },
	); err == nil {
		t.Fatal("Consume accepted a nil dead-letter store")
	}
	consumer.dlqStore = newTestDLQStore()
	consumer.maxEventBytes = 0
	if err := consumer.Consume(context.Background(),
		func(context.Context, string, map[string]any) error { return nil },
	); err == nil {
		t.Fatal("Consume accepted a non-positive MaxEventBytes")
	}
}

func TestDeadLetterSpecsExpandsExhaustedInvocations(t *testing.T) {
	reason := &invocation.HandlerExhaustedError{Invocations: []invocation.ExhaustedInvocation{
		{App: "payments", Handler: "run", Attempts: 3},
		{App: "audit", Handler: "write", Attempts: 2},
		{App: "payments", Handler: "run", Attempts: 3},
		{App: "ignored", Handler: "zero", Attempts: 0},
	}}
	specs := deadLetterSpecs(reason)
	if len(specs) != 2 {
		t.Fatalf("specs = %d, want one per distinct exhausted invocation", len(specs))
	}
	if specs[0].invocation != "payments/run" || specs[0].attempts != 3 ||
		specs[0].app != "payments" || specs[0].handler != "run" {
		t.Fatalf("first spec = %+v, want payments/run attempt 3", specs[0])
	}
	if specs[1].invocation != "audit/write" || specs[1].attempts != 2 {
		t.Fatalf("second spec = %+v, want audit/write attempt 2", specs[1])
	}
}

func TestDeadLetterSpecsPlaceholderNeverFabricatesAttempts(t *testing.T) {
	specs := deadLetterSpecs(errors.New("malformed envelope"))
	if len(specs) != 1 {
		t.Fatalf("specs = %d, want one placeholder", len(specs))
	}
	if specs[0].app != dlq.NoHandler || specs[0].handler != dlq.NoHandler ||
		specs[0].attempts != 0 || specs[0].invocation != "" {
		t.Fatalf("placeholder = %+v, want no-handler with zero attempts", specs[0])
	}
}

// TestDeadLetterEntriesKeepDistinctNamedRuleIdentities pins the NATS adapter's
// settlement attribution for DISTINCT NAMED event rules sharing one handler:
// each exhausted invocation's InvocationKey survives the spec expansion into
// the durable row identity, so one delivery dead-letters one row per rule with
// distinct stable IDs — never a single collapsed entry keyed by the shared
// handler.
func TestDeadLetterEntriesKeepDistinctNamedRuleIdentities(t *testing.T) {
	const (
		first  = "fn/event:handler:5:first"
		second = "fn/event:handler:6:second"
	)
	coordinator, backend, _ := newDeadLetterFixture()
	reason := &invocation.HandlerExhaustedError{Invocations: []invocation.ExhaustedInvocation{
		{App: "fn", Handler: "index.track", InvocationKey: first, Attempts: 1},
		{App: "fn", Handler: "index.track", InvocationKey: second, Attempts: 1},
	}}
	coordinator.DeadLetter(context.Background(), delivery.Message{
		ID:    coordinator.message.Identity.String(),
		Body:  delivery.BodyPresent,
		Value: delivery.Field{State: delivery.FieldString, Text: `{"type":"user"}`},
	}, reason, 1, []byte(`{"type":"user"}`))

	if len(backend.entries) != 2 {
		t.Fatalf("dead-letter entries = %d, want one per distinct named rule", len(backend.entries))
	}
	rowA, rowB := backend.entries[0], backend.entries[1]
	if rowA.InvocationKey != first || rowB.InvocationKey != second {
		t.Fatalf("persisted invocation_key = %q, %q, want %q, %q",
			rowA.InvocationKey, rowB.InvocationKey, first, second)
	}
	if rowA.ID == rowB.ID {
		t.Fatalf("named-rule rows share the ID %q; distinct InvocationKeys must yield distinct rows",
			rowA.ID)
	}
	for _, row := range backend.entries {
		if row.App != "fn" || row.Handler != "index.track" || row.HandlerAttempts != 1 {
			t.Fatalf("row attribution = %+v, want fn/index.track at attempt 1", row)
		}
	}
}

// fakeDeliveryState records the one-time classification claim. Every other
// State method is unused on the dead-letter path, so embedding the interface is
// enough for the test double.
type fakeDeliveryState struct {
	State
	ops        *[]string
	claimErr   error
	authorized bool
	traces     map[string]string
}

func (f *fakeDeliveryState) ClaimClassification() (bool, error) {
	*f.ops = append(*f.ops, "claim")
	if f.claimErr != nil {
		return false, f.claimErr
	}
	return true, nil
}

func (f *fakeDeliveryState) SettlementAuthorized() bool { return f.authorized }

func (f *fakeDeliveryState) TraceReference(invocation string) string {
	return f.traces[invocation]
}

type fakeDeliveryBackend struct {
	state         *fakeDeliveryState
	ops           *[]string
	authorizeErr  error
	authorizeCall int
	settleCall    int
	entries       []dlq.Entry
}

func (f *fakeDeliveryBackend) InvocationState(
	context.Context, TransportMessage, *slog.Logger,
) (State, error) {
	return f.state, nil
}

func (f *fakeDeliveryBackend) AuthorizeSettlement(
	_ context.Context, _ TransportMessage, _ *slog.Logger,
	_ dlq.Store, entries []dlq.Entry,
) (bool, error) {
	*f.ops = append(*f.ops, "authorize")
	f.authorizeCall++
	f.entries = entries
	if f.authorizeErr != nil {
		return false, f.authorizeErr
	}
	return true, nil
}

func (f *fakeDeliveryBackend) SettleDelivery(
	context.Context, TransportMessage, dlq.Store,
) (Settlement, error) {
	*f.ops = append(*f.ops, "settle")
	f.settleCall++
	return Settlement{
		Acknowledged: true,
		Proof:        SettlementProofDoubleAck,
		Evidence:     SettlementEvidenceRecord,
	}, nil
}

func newDeadLetterFixture() (deliveryCoordinator, *fakeDeliveryBackend, *[]string) {
	ops := make([]string, 0, 3)
	state := &fakeDeliveryState{ops: &ops, traces: map[string]string{}}
	backend := &fakeDeliveryBackend{state: state, ops: &ops}
	return deliveryCoordinator{
		consumer: &Consumer{log: testutil.DiscardLogger(), dlqStore: newTestDLQStore()},
		backend:  backend,
		message:  TransportMessage{Identity: cleanupIdentity(20)},
	}, backend, &ops
}

func TestDeadLetterClaimsClassificationForMalformedPlaceholder(t *testing.T) {
	coordinator, backend, ops := newDeadLetterFixture()
	reason := errors.New("malformed envelope")
	coordinator.DeadLetter(context.Background(), delivery.Message{
		ID:    coordinator.message.Identity.String(),
		Body:  delivery.BodyPresent,
		Value: delivery.Field{State: delivery.FieldString, Text: "not an envelope"},
	}, reason, 1, nil)

	want := []string{"claim", "authorize", "settle"}
	if len(*ops) != len(want) {
		t.Fatalf("operations = %v, want %v", *ops, want)
	}
	for i := range want {
		if (*ops)[i] != want[i] {
			t.Fatalf("operations = %v, want %v", *ops, want)
		}
	}
	if len(backend.entries) != 1 {
		t.Fatalf("dead-letter entries = %d, want one placeholder", len(backend.entries))
	}
	entry := backend.entries[0]
	if entry.App != dlq.NoHandler || entry.Handler != dlq.NoHandler ||
		entry.HandlerAttempts != 0 {
		t.Fatalf("placeholder = %+v, want no-handler with zero attempts", entry)
	}
}

func TestDeadLetterOversizedPlaceholderUsesBoundedSummary(t *testing.T) {
	coordinator, backend, _ := newDeadLetterFixture()
	reason := &processing.EventOversizedError{Bytes: 2048, MaxBytes: 1024}
	coordinator.DeadLetter(context.Background(), delivery.Message{
		ID:    coordinator.message.Identity.String(),
		Body:  delivery.BodyPresent,
		Value: delivery.Field{State: delivery.FieldString, Text: "oversized"},
	}, reason, 1, nil)

	if len(backend.entries) != 1 {
		t.Fatalf("dead-letter entries = %d, want one placeholder", len(backend.entries))
	}
	entry := backend.entries[0]
	if entry.App != dlq.NoHandler || entry.HandlerAttempts != 0 {
		t.Fatalf("placeholder = %+v, want no-handler with zero attempts", entry)
	}
	if !strings.Contains(entry.Event, "event_oversized") ||
		entry.Event == "oversized" {
		t.Fatalf("event = %q, want the bounded oversized summary", entry.Event)
	}
}

func TestDeadLetterRetriesAfterPersistenceFailureWithoutDoubleCounting(t *testing.T) {
	coordinator, backend, ops := newDeadLetterFixture()
	backend.authorizeErr = errors.New("dead-letter store unavailable")
	reason := errors.New("malformed envelope")
	msg := delivery.Message{
		ID:    coordinator.message.Identity.String(),
		Body:  delivery.BodyPresent,
		Value: delivery.Field{State: delivery.FieldString, Text: "not an envelope"},
	}
	coordinator.DeadLetter(context.Background(), msg, reason, 1, nil)
	if backend.settleCall != 0 {
		t.Fatal("settlement ran after a failed dead-letter write")
	}
	if got := []string{"claim", "authorize"}; !slices.Equal(*ops, got) {
		t.Fatalf("first attempt operations = %v, want %v", *ops, got)
	}

	backend.authorizeErr = nil
	coordinator.DeadLetter(context.Background(), msg, reason, 2, nil)
	if backend.settleCall != 1 {
		t.Fatalf("settlement calls = %d, want 1 after retry", backend.settleCall)
	}
	if got := []string{"claim", "authorize", "claim", "authorize", "settle"}; !slices.Equal(*ops, got) {
		t.Fatalf("retry operations = %v, want %v", *ops, got)
	}
}

func TestDeadLetterClassificationFailureLeavesDeliveryPending(t *testing.T) {
	coordinator, backend, _ := newDeadLetterFixture()
	backend.state.claimErr = errors.New("state store unavailable")
	coordinator.DeadLetter(context.Background(), delivery.Message{
		ID:    coordinator.message.Identity.String(),
		Body:  delivery.BodyPresent,
		Value: delivery.Field{State: delivery.FieldString, Text: "not an envelope"},
	}, errors.New("malformed envelope"), 1, nil)
	if backend.authorizeCall != 0 || backend.settleCall != 0 {
		t.Fatalf("authorize/settle calls = %d/%d, want none without classification",
			backend.authorizeCall, backend.settleCall)
	}
}

func TestDeadLetterExhaustionPathStillWritesRealInvocationRows(t *testing.T) {
	coordinator, backend, _ := newDeadLetterFixture()
	backend.state.traces["payments/run"] = "00-trace"
	reason := &invocation.HandlerExhaustedError{Invocations: []invocation.ExhaustedInvocation{
		{App: "payments", Handler: "run", Attempts: 3},
	}}
	coordinator.DeadLetter(context.Background(), delivery.Message{
		ID:    coordinator.message.Identity.String(),
		Body:  delivery.BodyPresent,
		Value: delivery.Field{State: delivery.FieldString, Text: `{"event_name":"INSERT"}`},
	}, reason, 4, []byte(`{"event_name":"INSERT"}`))

	if len(backend.entries) != 1 {
		t.Fatalf("dead-letter entries = %d, want one real invocation row", len(backend.entries))
	}
	entry := backend.entries[0]
	if entry.App != "payments" || entry.Handler != "run" ||
		entry.HandlerAttempts != 3 || entry.Trace != "00-trace" {
		t.Fatalf("entry = %+v, want the exhausted invocation row", entry)
	}
	if backend.settleCall != 1 {
		t.Fatalf("settlement calls = %d, want 1", backend.settleCall)
	}
}

func TestSettlementResultRequiresConfirmedEvidence(t *testing.T) {
	if _, err := settlementResult(Settlement{}, ErrSettlementUnknown); !errors.Is(
		err, ErrSettlementUnknown) {
		t.Fatalf("unproven settlement error = %v, want ErrSettlementUnknown", err)
	}
	for _, result := range []Settlement{
		{},
		{Acknowledged: true, Evidence: SettlementEvidenceNone},
		{Acknowledged: false, Evidence: SettlementEvidenceRecord},
	} {
		got, err := settlementResult(result, nil)
		if err != nil || got.Settled || got.Disposition != delivery.Unknown {
			t.Fatalf("settlementResult(%+v) = (%+v, %v), want unknown and pending",
				result, got, err)
		}
	}
	got, err := settlementResult(Settlement{
		Acknowledged: true,
		Evidence:     SettlementEvidenceRecord,
	}, nil)
	if err != nil || !got.Settled || got.Disposition != delivery.Settled {
		t.Fatalf("confirmed settlement = (%+v, %v), want settled", got, err)
	}
}

func TestDeliveryCoordinatorRejectsForeignMessageID(t *testing.T) {
	coordinator := deliveryCoordinator{
		consumer: &Consumer{log: testutil.DiscardLogger()},
		message:  TransportMessage{Identity: cleanupIdentity(9)},
	}
	_, err := coordinator.PrepareState(
		context.Background(), "events:relay:10", 1)
	if err == nil {
		t.Fatal("PrepareState accepted a foreign message ID")
	}
	if _, err := coordinator.Acknowledge(
		context.Background(), "events:relay:10"); err == nil {
		t.Fatal("Acknowledge accepted a foreign message ID")
	}
}

func TestAuthorizedRedeliverySkipsHandlerAndRetriesSettlement(t *testing.T) {
	coordinator, backend, ops := newDeadLetterFixture()
	backend.state.authorized = true
	msgID := coordinator.message.Identity.String()
	handlerCalls := 0
	handler := func(context.Context, string, map[string]any) error {
		handlerCalls++
		return nil
	}

	handlerCtx, err := coordinator.PrepareState(context.Background(), msgID, 2)
	if err != nil {
		t.Fatalf("PrepareState: %v", err)
	}
	if err := coordinator.Dispatch(
		handlerCtx, handler, msgID, map[string]any{"event_name": "INSERT"},
	); err != nil {
		t.Fatalf("Dispatch = %v, want the settlement-only path", err)
	}
	if handlerCalls != 0 {
		t.Fatalf("handler ran %d times on an authorized redelivery", handlerCalls)
	}

	result, err := coordinator.Acknowledge(context.Background(), msgID)
	if err != nil || !result.Settled {
		t.Fatalf("Acknowledge = (%+v, %v), want settlement retried", result, err)
	}
	if backend.settleCall != 1 {
		t.Fatalf("settlement calls = %d, want 1", backend.settleCall)
	}
	if got := []string{"claim", "authorize", "settle"}; !slices.Equal(*ops, got) {
		t.Fatalf("operations = %v, want %v", *ops, got)
	}
}

func TestAuthorizedScheduleRedeliverySkipsScheduleHandler(t *testing.T) {
	coordinator, backend, _ := newDeadLetterFixture()
	backend.state.authorized = true
	msgID := coordinator.message.Identity.String()
	scheduled := false
	handler := func(context.Context, string, schedule.Occurrence, []byte) error {
		scheduled = true
		return nil
	}

	handlerCtx, err := coordinator.PrepareState(context.Background(), msgID, 2)
	if err != nil {
		t.Fatalf("PrepareState: %v", err)
	}
	if err := coordinator.DispatchSchedule(
		handlerCtx, handler, msgID,
		schedule.Occurrence{App: "fn", Schedule: "nightly", Handler: "run"},
		nil,
	); err != nil {
		t.Fatalf("DispatchSchedule = %v, want the settlement-only path", err)
	}
	if scheduled {
		t.Fatal("schedule handler ran on an authorized redelivery")
	}
}

func TestTerminalUnauthorizedRedeliveryReachesHandler(t *testing.T) {
	coordinator, backend, _ := newDeadLetterFixture()
	backend.state.authorized = false
	msgID := coordinator.message.Identity.String()
	handlerCalls := 0
	handler := func(context.Context, string, map[string]any) error {
		handlerCalls++
		return nil
	}

	handlerCtx, err := coordinator.PrepareState(context.Background(), msgID, 2)
	if err != nil {
		t.Fatalf("PrepareState: %v", err)
	}
	if err := coordinator.Dispatch(handlerCtx, handler, msgID, nil); err != nil {
		t.Fatalf("Dispatch = %v", err)
	}
	if handlerCalls != 1 {
		t.Fatalf("handler calls = %d, want 1 so the runner applies skip semantics",
			handlerCalls)
	}
}

func TestAttemptNumberClamps(t *testing.T) {
	if got := attemptNumber(0); got != 0 {
		t.Fatalf("attemptNumber(0) = %d", got)
	}
	if got := attemptNumber(7); got != 7 {
		t.Fatalf("attemptNumber(7) = %d", got)
	}
}
