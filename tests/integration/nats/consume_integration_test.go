//go:build integration && nats

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/processing"
	pgstate "relay/internal/state"
	"relay/internal/testutil"
)

// This file drives the REAL Consumer.Consume lifecycle against real JetStream
// and schema-isolated PostgreSQL through the public consumer API only: a
// stand-in runner mirrors the production claim discipline (TryStart, retry
// backoff, terminal markers, the runner's sentinel errors) against the durable
// invocation state PrepareState injects, while the broker-neutral processor,
// coordinator, settlement, and dead-letter paths under test are production code.

// consumeScope is one isolated Consume fixture: a unique stream, durable
// consumer, key-value bucket, and schema-isolated PostgreSQL dead-letter store,
// plus a Consumer configured with the processing settings the worker supplies.
type consumeScope struct {
	harness  *harness
	store    *pgstate.State
	bucket   string
	kv       jetstream.KeyValue
	consumer *brokernats.Consumer
}

func newConsumeScope(t *testing.T, tweak func(*brokernats.Config)) *consumeScope {
	t.Helper()
	adm := requireAdmin(t)
	bucket, kv := newStateBucket(t, adm)
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = bucket
		if tweak != nil {
			tweak(cfg)
		}
	})
	h.ensureGroup()
	store := testutil.OpenState(t, testutil.NewStateDSN(t))
	return &consumeScope{
		harness: h,
		store:   store,
		bucket:  bucket,
		kv:      kv,
		consumer: h.backend.NewConsumer(brokernats.ConsumerConfig{
			Log:           h.log,
			MaxEventBytes: 1 << 20,
			DLQStore:      store,
		}),
	}
}

// publishEvent publishes one raw event envelope and returns the durable
// identity its JetStream sequence grants the delivery.
func (s *consumeScope) publishEvent(t *testing.T, payload string) brokernats.MessageIdentity {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	ack, err := s.harness.admin.js.Publish(ctx, s.harness.subject, []byte(payload))
	if err != nil {
		t.Fatalf("publish event: %v", err)
	}
	return brokernats.MessageIdentity{
		Stream:   s.harness.stream,
		Consumer: s.harness.group,
		Sequence: ack.Sequence,
	}
}

// acquireDelivery pulls the single pending delivery so settlement scenarios
// hold the acquired handle settlement requires.
func (s *consumeScope) acquireDelivery(
	t *testing.T, ctx context.Context,
) brokernats.TransportMessage {
	t.Helper()
	messages, err := s.consumer.Acquire(ctx, 1)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("Acquire = %d messages, want 1", len(messages))
	}
	return messages[0]
}

// consumeRun is one live Consume loop. stop cancels it and asserts the
// shutdown contract: Consume returns nil after joining in-flight dispatches.
type consumeRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func (s *consumeScope) run(t *testing.T, handler processing.Handler) *consumeRun {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	run := &consumeRun{cancel: cancel, done: make(chan struct{})}
	go func() {
		run.err = s.consumer.Consume(ctx, handler)
		close(run.done)
	}()
	t.Cleanup(func() {
		run.cancel()
		select {
		case <-run.done:
		case <-time.After(operationTimeout):
			t.Error("Consume did not stop after cancellation")
		}
	})
	return run
}

func (r *consumeRun) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case <-r.done:
	case <-time.After(operationTimeout):
		t.Fatal("Consume did not return after cancellation")
	}
	if r.err != nil {
		t.Fatalf("Consume returned %v after cancellation, want nil", r.err)
	}
}

// observedInvocationRecord is one invocation marker as the durable record
// persists it. The lifecycle pins attempt counts and phases, not timing.
type observedInvocationRecord struct {
	Attempt        int    `json:"attempt"`
	Token          string `json:"token"`
	Phase          string `json:"phase"`
	DeadlineMillis int64  `json:"deadline_ms"`
}

// observedStateRecord is the durable delivery record decoded from the actual
// key-value bucket bytes.
type observedStateRecord struct {
	Schema               int                                 `json:"schema"`
	SettlementAuthorized bool                                `json:"settlement_authorized"`
	SettledReceipt       bool                                `json:"settled_receipt"`
	Traces               map[string]string                   `json:"traces"`
	AckIntent            *json.RawMessage                    `json:"ack_intent"`
	AckEvidence          *json.RawMessage                    `json:"ack_evidence"`
	Invocations          map[string]observedInvocationRecord `json:"invocations"`
}

// records reads every delivery record in the bucket keyed by its actual
// key-value key.
func (s *consumeScope) records(t *testing.T) map[string][]byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	keys, err := s.kv.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return map[string][]byte{}
		}
		t.Fatalf("list record keys: %v", err)
	}
	records := make(map[string][]byte, len(keys))
	for _, key := range keys {
		entry, err := s.kv.Get(ctx, key)
		if err != nil {
			t.Fatalf("read record %s: %v", key, err)
		}
		records[key] = append([]byte(nil), entry.Value()...)
	}
	return records
}

// observedRecord is the non-fatal single-record read used inside WaitFor
// predicates, where t.Fatalf is only reached by the timeout itself.
func (s *consumeScope) observedRecord() (observedStateRecord, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	keys, err := s.kv.Keys(ctx)
	if err != nil || len(keys) != 1 {
		return observedStateRecord{}, false
	}
	entry, err := s.kv.Get(ctx, keys[0])
	if err != nil {
		return observedStateRecord{}, false
	}
	var record observedStateRecord
	if err := json.Unmarshal(entry.Value(), &record); err != nil {
		return observedStateRecord{}, false
	}
	return record, true
}

func (s *consumeScope) recordJSON(t *testing.T) observedStateRecord {
	t.Helper()
	records := s.records(t)
	if len(records) != 1 {
		t.Fatalf("record keys = %v, want exactly one delivery record", recordKeysOf(records))
	}
	var record observedStateRecord
	for _, raw := range records {
		if err := json.Unmarshal(raw, &record); err != nil {
			t.Fatalf("decode record: %v", err)
		}
	}
	return record
}

func recordKeysOf(records map[string][]byte) []string {
	keys := make([]string, 0, len(records))
	for key := range records {
		keys = append(keys, key)
	}
	return keys
}

func (s *consumeScope) rows(t *testing.T) []dlq.Entry {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	entries, err := s.store.ListDLQEntries(ctx)
	if err != nil {
		t.Fatalf("ListDLQEntries: %v", err)
	}
	return entries
}

func (s *consumeScope) requireDisposition(
	t *testing.T, identity brokernats.MessageIdentity, want delivery.Disposition,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	got, err := s.harness.backend.NewDeliveryInspector().Inspect(
		ctx, identity.Stream, identity.Consumer, identity.String())
	if err != nil || got != want {
		t.Fatalf("Inspect = (%v, %v), want %v", got, err, want)
	}
}

// claimRecord is one invocation claim the stand-in runner admitted.
type claimRecord struct {
	id      string
	attempt int
}

// handlerScript records what the stand-in runner observed across every
// delivery of one test, so assertions pin claim spending, message identity,
// and stand-in defects instead of log output. It is safe for concurrent use.
type handlerScript struct {
	mu          sync.Mutex
	dispatches  int
	claims      []claimRecord
	defects     []error
	interrupted bool
	msgIDs      []string
}

func (s *handlerScript) noteDispatch(msgID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dispatches++
	s.msgIDs = append(s.msgIDs, msgID)
	return s.dispatches
}

func (s *handlerScript) noteClaim(id string, claim invocation.Claim) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims = append(s.claims, claimRecord{id: id, attempt: claim.Attempt})
}

func (s *handlerScript) noteDefect(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.defects = append(s.defects, err)
}

func (s *handlerScript) noteInterrupt() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.interrupted = true
}

func (s *handlerScript) dispatchCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dispatches
}

func (s *handlerScript) admittedClaims() []claimRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]claimRecord(nil), s.claims...)
}

func (s *handlerScript) messageIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.msgIDs...)
}

func (s *handlerScript) sawInterrupt() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.interrupted
}

func (s *handlerScript) requireClean(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.defects) > 0 {
		t.Fatalf("stand-in runner defects: %v", s.defects)
	}
}

// deliveryState reads the durable invocation state the production coordinator
// injected before dispatch; its absence is a stand-in defect.
func deliveryState(
	ctx context.Context, script *handlerScript,
) (invocation.State, error) {
	state, ok := invocation.StateFrom(ctx)
	if !ok || state == nil {
		err := errors.New("delivery context carries no invocation state")
		script.noteDefect(err)
		return nil, err
	}
	return state, nil
}

// claimInvocation mirrors the runner's claim boundary for one invocation and
// reports the confirmed claim, whether execution is admitted, and the wait
// until the marker becomes eligible again when it is not.
func claimInvocation(
	state invocation.State, script *handlerScript, invocationID string,
) (invocation.Claim, bool, time.Duration, error) {
	started, claim, wait, err := state.TryStart(invocationID, resilienceHorizon)
	if err != nil {
		err = fmt.Errorf("TryStart %q: %w", invocationID, err)
		script.noteDefect(err)
		return invocation.Claim{}, false, 0, err
	}
	if started {
		script.noteClaim(invocationID, claim)
	}
	return claim, started, wait, nil
}

// protectedSkip is the runner's protected-invocation signal: the delivery stays
// pending without spending an attempt or routing anything to the dead letter.
func protectedSkip(invocationID string) error {
	return fmt.Errorf(
		"%w: invocation %s is protected by an active claim or retry backoff",
		invocation.ErrInvocationNotEligible, invocationID)
}

func requireClaimSequence(
	t *testing.T, got []claimRecord, want []claimRecord,
) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("admitted claims = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("admitted claim %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func requireMessageIDs(t *testing.T, got []string, want string) {
	t.Helper()
	for i, msgID := range got {
		if msgID != want {
			t.Fatalf("dispatch %d message ID = %q, want the delivery identity %q",
				i+1, msgID, want)
		}
	}
}

// TestConsumeProtectedClaimRedeliverySpendsNoNewAttempt pins the cross-replica
// protection through the real consume path: the first delivery claims the
// invocation and parks it in a long retry backoff, then JetStream redelivers
// the unacknowledged delivery repeatedly. Every redelivery must observe the
// protected marker, return the runner's not-eligible signal, and leave the
// delivery pending — exactly one admitted claim, attempt 1, no settlement
// authorization, no dead-letter rows, and an Unknown inspector answer.
func TestConsumeProtectedClaimRedeliverySpendsNoNewAttempt(t *testing.T) {
	const protectedInvocation = "orders/pack.run"
	scope := newConsumeScope(t, func(cfg *brokernats.Config) {
		cfg.AckWait = 400 * time.Millisecond
	})
	identity := scope.publishEvent(t, `{"invocation":"orders/pack.run"}`)
	script := &handlerScript{}

	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		script.noteDispatch(msgID)
		inv, _ := event["invocation"].(string)
		if inv != protectedInvocation {
			err := fmt.Errorf("decoded event invocation = %q, want %q",
				inv, protectedInvocation)
			script.noteDefect(err)
			return err
		}
		state, err := deliveryState(ctx, script)
		if err != nil {
			return err
		}
		claim, started, wait, err := claimInvocation(state, script, protectedInvocation)
		if err != nil {
			return err
		}
		if !started {
			if wait == 0 {
				err := fmt.Errorf(
					"invocation %s became terminal without an admitted attempt",
					protectedInvocation)
				script.noteDefect(err)
				return err
			}
			return protectedSkip(protectedInvocation)
		}
		if !state.RecordFailure(protectedInvocation, claim, time.Hour) {
			script.noteDefect(fmt.Errorf(
				"RecordFailure refused confirmed attempt %d", claim.Attempt))
		}
		return errors.New("simulated handler failure")
	}

	run := scope.run(t, handler)
	testutil.WaitFor(t, operationTimeout,
		"a JetStream redelivery to re-enter the protected invocation", func() bool {
			return script.dispatchCount() >= 2
		})

	script.requireClean(t)
	requireClaimSequence(t, script.admittedClaims(), []claimRecord{
		{id: protectedInvocation, attempt: 1},
	})
	requireMessageIDs(t, script.messageIDs(), identity.String())

	record := scope.recordJSON(t)
	entry, ok := record.Invocations[protectedInvocation]
	if !ok || entry.Attempt != 1 || entry.Phase != "failed" {
		t.Fatalf("invocation record = %+v, want attempt 1 parked in the retry backoff",
			entry)
	}
	if record.SettlementAuthorized || record.SettledReceipt ||
		record.AckIntent != nil || record.AckEvidence != nil {
		t.Fatalf("record = %+v, want no settlement authorization or evidence",
			record)
	}
	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %d, want none while the claim is protected",
			len(rows))
	}
	if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d, want the delivery preserved",
			pending)
	}
	if msgs := scope.harness.streamInfo().State.Msgs; msgs != 1 {
		t.Fatalf("stream messages = %d, want the unacknowledged body retained",
			msgs)
	}
	scope.requireDisposition(t, identity, delivery.Unknown)
	run.stop(t)
}

// TestConsumeReclaimsAfterRetryDeadlineAndSettles pins the retry-deadline
// recovery end to end: the first delivery fails into a short backoff, the
// redelivery after the deadline reclaims attempt 2, completes the invocation,
// and settles with durable evidence — two admitted claims total, the stream
// drained, no dead-letter rows, and a Settled inspector answer.
func TestConsumeReclaimsAfterRetryDeadlineAndSettles(t *testing.T) {
	const (
		retriedInvocation = "billing/invoice.run"
		retryBackoff      = 100 * time.Millisecond
	)
	scope := newConsumeScope(t, func(cfg *brokernats.Config) {
		cfg.AckWait = 500 * time.Millisecond
	})
	identity := scope.publishEvent(t, `{"invocation":"billing/invoice.run"}`)
	script := &handlerScript{}

	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		script.noteDispatch(msgID)
		state, err := deliveryState(ctx, script)
		if err != nil {
			return err
		}
		claim, started, wait, err := claimInvocation(state, script, retriedInvocation)
		if err != nil {
			return err
		}
		if !started {
			if wait > 0 {
				return protectedSkip(retriedInvocation)
			}
			if state.IsComplete(retriedInvocation) {
				// A redelivery racing the acknowledgment takes the ordinary
				// success tail; settlement below is idempotent.
				return nil
			}
			err := fmt.Errorf(
				"invocation %s is terminal but not complete", retriedInvocation)
			script.noteDefect(err)
			return err
		}
		if claim.Attempt == 1 {
			if !state.RecordFailure(retriedInvocation, claim, retryBackoff) {
				script.noteDefect(fmt.Errorf(
					"RecordFailure refused confirmed attempt %d", claim.Attempt))
			}
			return errors.New("simulated transient failure")
		}
		if !state.MarkComplete(retriedInvocation, claim) {
			script.noteDefect(fmt.Errorf(
				"MarkComplete refused attempt %d", claim.Attempt))
		}
		return nil
	}

	run := scope.run(t, handler)
	testutil.WaitFor(t, operationTimeout,
		"the retry deadline to pass and the delivery to settle", func() bool {
			return scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})

	script.requireClean(t)
	requireClaimSequence(t, script.admittedClaims(), []claimRecord{
		{id: retriedInvocation, attempt: 1},
		{id: retriedInvocation, attempt: 2},
	})
	requireMessageIDs(t, script.messageIDs(), identity.String())

	record := scope.recordJSON(t)
	entry, ok := record.Invocations[retriedInvocation]
	// Production deliberately persists complete markers with Attempt=0; the
	// reclaimed attempt count is asserted through the admitted claims above.
	if !ok || entry.Phase != "complete" {
		t.Fatalf("invocation record = %+v, want a complete terminal marker",
			entry)
	}
	if !record.SettlementAuthorized || record.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and evidence", record)
	}
	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %d, want none for a completed invocation",
			len(rows))
	}
	scope.requireDisposition(t, identity, delivery.Settled)
	run.stop(t)
}

// TestConsumePartialProcessingThenTerminalDeadLetterSettles pins the
// partial-then-terminal fan-out over both real boundaries. The first delivery
// completes one invocation and parks the other in its retry backoff: the
// delivery must stay pending with no rows and no authorization. The redelivery
// after the deadline exhausts the failing invocation, and only then does the
// production coordinator persist exactly one PostgreSQL dead-letter row —
// attributed from the invocation's handler attempt, not the delivery count —
// before acknowledging and settling it.
func TestConsumePartialProcessingThenTerminalDeadLetterSettles(t *testing.T) {
	const (
		completedInvocation = "billing/charge.run"
		exhaustedInvocation = "billing/notify.run"
		retryBackoff        = 100 * time.Millisecond
	)
	scope := newConsumeScope(t, func(cfg *brokernats.Config) {
		cfg.AckWait = time.Second
	})
	identity := scope.publishEvent(t,
		`{"invocations":["billing/charge.run","billing/notify.run"]}`)
	script := &handlerScript{}

	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		dispatch := script.noteDispatch(msgID)
		state, err := deliveryState(ctx, script)
		if err != nil {
			return err
		}

		chargeClaim, chargeStarted, chargeWait, err :=
			claimInvocation(state, script, completedInvocation)
		if err != nil {
			return err
		}
		if chargeStarted {
			if !state.MarkComplete(completedInvocation, chargeClaim) {
				err := fmt.Errorf("MarkComplete refused attempt %d",
					chargeClaim.Attempt)
				script.noteDefect(err)
				return err
			}
		} else if dispatch == 1 || chargeWait != 0 {
			err := fmt.Errorf(
				"invocation %s was not claimable as complete (started %v, wait %s)",
				completedInvocation, chargeStarted, chargeWait)
			script.noteDefect(err)
			return err
		}

		notifyClaim, notifyStarted, notifyWait, err :=
			claimInvocation(state, script, exhaustedInvocation)
		if err != nil {
			return err
		}
		if !notifyStarted {
			if notifyWait == 0 {
				err := fmt.Errorf(
					"invocation %s became terminal without an admitted exhaustion",
					exhaustedInvocation)
				script.noteDefect(err)
				return err
			}
			return protectedSkip(exhaustedInvocation)
		}
		if dispatch == 1 {
			if !state.RecordFailure(exhaustedInvocation, notifyClaim, retryBackoff) {
				script.noteDefect(fmt.Errorf(
					"RecordFailure refused attempt %d", notifyClaim.Attempt))
			}
			return errors.New("simulated handler failure")
		}
		if !state.MarkExhausted(exhaustedInvocation, notifyClaim) {
			err := fmt.Errorf("MarkExhausted refused attempt %d",
				notifyClaim.Attempt)
			script.noteDefect(err)
			return err
		}
		return &invocation.HandlerExhaustedError{
			Invocations: []invocation.ExhaustedInvocation{{
				App:      "billing",
				Handler:  "notify.run",
				Attempts: notifyClaim.Attempt,
				Err:      errors.New("simulated handler failure"),
			}},
		}
	}

	run := scope.run(t, handler)
	testutil.WaitFor(t, operationTimeout,
		"the partial pass to park the failing invocation", func() bool {
			record, ok := scope.observedRecord()
			if !ok {
				return false
			}
			charge := record.Invocations[completedInvocation]
			notify := record.Invocations[exhaustedInvocation]
			return charge.Phase == "complete" && notify.Phase == "failed"
		})

	// Partial processing: one invocation terminal, one recoverable — nothing
	// may be acknowledged, authorized, or dead-lettered yet.
	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %d before the terminal pass, want none",
			len(rows))
	}
	if record, ok := scope.observedRecord(); !ok || record.SettlementAuthorized {
		t.Fatalf("record = (%+v, %v), want no settlement authorization yet",
			record, ok)
	}
	if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d, want the delivery preserved",
			pending)
	}
	requireClaimSequence(t, script.admittedClaims(), []claimRecord{
		{id: completedInvocation, attempt: 1},
		{id: exhaustedInvocation, attempt: 1},
	})

	testutil.WaitFor(t, operationTimeout,
		"the terminal exhaustion to dead-letter and settle", func() bool {
			return scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})

	script.requireClean(t)
	requireClaimSequence(t, script.admittedClaims(), []claimRecord{
		{id: completedInvocation, attempt: 1},
		{id: exhaustedInvocation, attempt: 1},
		{id: exhaustedInvocation, attempt: 2},
	})
	requireMessageIDs(t, script.messageIDs(), identity.String())

	record := scope.recordJSON(t)
	// Complete markers persist Attempt=0 by design; the attempt-1 charge claim
	// is asserted through the admitted claims above.
	if entry := record.Invocations[completedInvocation]; entry.Phase != "complete" {
		t.Fatalf("completed invocation record = %+v, want a complete terminal "+
			"marker", entry)
	}
	if entry := record.Invocations[exhaustedInvocation]; entry.Phase != "exhausted" ||
		entry.Attempt != 2 {
		t.Fatalf("exhausted invocation record = %+v, want attempt 2 exhausted",
			entry)
	}

	rows := scope.rows(t)
	if len(rows) != 1 {
		t.Fatalf("dead-letter rows = %d, want exactly one for the exhausted "+
			"invocation", len(rows))
	}
	wantDeliveryID := dlq.NewDeliveryID(
		identity.Stream, identity.Consumer, identity.String())
	row := rows[0]
	if row.Source != identity.Stream || row.SourceGroup != identity.Consumer ||
		row.SourceMessageID != identity.String() ||
		row.DeliveryID != wantDeliveryID || row.Consumer != identity.Consumer {
		t.Fatalf("row provenance = (source %q, group %q, message %q, delivery "+
			"%q, consumer %q), want the delivery's own identity",
			row.Source, row.SourceGroup, row.SourceMessageID, row.DeliveryID,
			row.Consumer)
	}
	if row.App != "billing" || row.Handler != "notify.run" ||
		row.HandlerAttempts != 2 {
		t.Fatalf("row attribution = (%s/%s, attempts %d), want (billing/"+
			"notify.run, attempts 2) from the invocation state, never the "+
			"delivery count", row.App, row.Handler, row.HandlerAttempts)
	}
	if row.SettledAt == "" {
		t.Fatal("the dead-letter row was not marked settled after the " +
			"confirmed acknowledgment")
	}
	scope.requireDisposition(t, identity, delivery.Settled)
	run.stop(t)
}

// TestConsumeInterruptionLeavesDeliveryPendingAndRestartRecovers pins the
// interruption contract against the real server: cancellation must make Consume
// return nil only after joining the blocked dispatch, with the claimed delivery
// left pending and its running marker intact. A second Consume loop then
// recovers the redelivery — protected while the running deadline holds, then
// reclaimed as attempt 2 and settled.
func TestConsumeInterruptionLeavesDeliveryPendingAndRestartRecovers(t *testing.T) {
	const (
		interruptedInvocation = "jobs/report.run"
		interruptionHorizon   = 1500 * time.Millisecond
	)
	scope := newConsumeScope(t, func(cfg *brokernats.Config) {
		cfg.AckWait = 400 * time.Millisecond
	})
	identity := scope.publishEvent(t, `{"invocation":"jobs/report.run"}`)
	script := &handlerScript{}
	dispatching := make(chan struct{})

	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		dispatch := script.noteDispatch(msgID)
		state, err := deliveryState(ctx, script)
		if err != nil {
			return err
		}
		started, claim, wait, err := state.TryStart(
			interruptedInvocation, interruptionHorizon)
		if err != nil {
			script.noteDefect(fmt.Errorf("TryStart: %w", err))
			return err
		}
		if !started {
			if wait == 0 {
				if state.IsComplete(interruptedInvocation) {
					return nil
				}
				err := fmt.Errorf(
					"invocation %s became terminal without completing",
					interruptedInvocation)
				script.noteDefect(err)
				return err
			}
			return protectedSkip(interruptedInvocation)
		}
		script.noteClaim(interruptedInvocation, claim)
		if dispatch == 1 {
			close(dispatching)
			<-ctx.Done()
			script.noteInterrupt()
			return ctx.Err()
		}
		if !state.MarkComplete(interruptedInvocation, claim) {
			err := fmt.Errorf("MarkComplete refused attempt %d", claim.Attempt)
			script.noteDefect(err)
			return err
		}
		return nil
	}

	first := scope.run(t, handler)
	select {
	case <-dispatching:
	case <-time.After(operationTimeout):
		t.Fatal("the first dispatch never started")
	}
	first.stop(t)

	if !script.sawInterrupt() {
		t.Fatal("the blocked dispatch never observed the cancellation")
	}
	script.requireClean(t)
	requireClaimSequence(t, script.admittedClaims(), []claimRecord{
		{id: interruptedInvocation, attempt: 1},
	})

	record := scope.recordJSON(t)
	entry, ok := record.Invocations[interruptedInvocation]
	if !ok || entry.Attempt != 1 || entry.Phase != "running" {
		t.Fatalf("invocation record = %+v, want the intact attempt-1 running "+
			"marker", entry)
	}
	if rows := scope.rows(t); len(rows) != 0 {
		t.Fatalf("dead-letter rows = %d after interruption, want none",
			len(rows))
	}
	if pending := scope.harness.consumerInfo().NumAckPending; pending != 1 {
		t.Fatalf("pending acknowledgments = %d after interruption, want the "+
			"delivery preserved", pending)
	}
	if msgs := scope.harness.streamInfo().State.Msgs; msgs != 1 {
		t.Fatalf("stream messages = %d after interruption, want the "+
			"unacknowledged body retained", msgs)
	}
	scope.requireDisposition(t, identity, delivery.Unknown)

	second := scope.run(t, handler)
	testutil.WaitFor(t, operationTimeout,
		"the restarted consume loop to reclaim and settle the delivery",
		func() bool {
			return scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})

	script.requireClean(t)
	requireClaimSequence(t, script.admittedClaims(), []claimRecord{
		{id: interruptedInvocation, attempt: 1},
		{id: interruptedInvocation, attempt: 2},
	})
	requireMessageIDs(t, script.messageIDs(), identity.String())

	record = scope.recordJSON(t)
	entry, ok = record.Invocations[interruptedInvocation]
	// Complete markers persist Attempt=0 by design; attempt 2 is asserted
	// through the admitted claims above.
	if !ok || entry.Phase != "complete" {
		t.Fatalf("invocation record = %+v, want a complete terminal marker",
			entry)
	}
	if !record.SettlementAuthorized || record.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and evidence", record)
	}
	scope.requireDisposition(t, identity, delivery.Settled)
	second.stop(t)
}

// TestConsumeAckKeepAliveHoldsDeliveryWhileHandlerOutlivesAckWait pins the
// InProgress ack keepalive against the real server and a real operator AckWait:
// the handler blocks for more than twice the configured AckWait while Consume
// runs, and every bounded poll through that window must observe the delivery
// held — one pending acknowledgment, a frozen consumer delivery sequence, no
// redelivery, the body retained, and exactly one admitted claim. The window is
// a timestamp latch inside WaitFor (no fixed sleeps); releasing the handler
// must then settle without a second dispatch or claim.
func TestConsumeAckKeepAliveHoldsDeliveryWhileHandlerOutlivesAckWait(t *testing.T) {
	const (
		longInvocation = "jobs/long.run"
		ackWait        = 350 * time.Millisecond
		// latchBeyond is the observed window: the blocked dispatch must
		// outlive twice the operator AckWait before the test releases it.
		latchBeyond = 2*ackWait + 250*time.Millisecond
	)
	scope := newConsumeScope(t, func(cfg *brokernats.Config) {
		cfg.AckWait = ackWait
	})
	identity := scope.publishEvent(t, `{"invocation":"jobs/long.run"}`)
	script := &handlerScript{}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	handler := func(ctx context.Context, msgID string, event map[string]any) error {
		dispatch := script.noteDispatch(msgID)
		if dispatch > 1 {
			err := errors.New(
				"delivery redelivered while the first dispatch was still in flight")
			script.noteDefect(err)
			return err
		}
		state, err := deliveryState(ctx, script)
		if err != nil {
			return err
		}
		claim, started, wait, err := claimInvocation(state, script, longInvocation)
		if err != nil {
			return err
		}
		if !started {
			err := fmt.Errorf(
				"invocation %s was not claimable on the first dispatch (wait %s)",
				longInvocation, wait)
			script.noteDefect(err)
			return err
		}
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		if !state.MarkComplete(longInvocation, claim) {
			err := fmt.Errorf("MarkComplete refused attempt %d", claim.Attempt)
			script.noteDefect(err)
			return err
		}
		return nil
	}

	run := scope.run(t, handler)

	var blockedAt time.Time
	select {
	case <-entered:
		blockedAt = time.Now()
	case <-time.After(operationTimeout):
		t.Fatal("the first dispatch never started")
	}
	firstDelivery := scope.harness.consumerInfo().Delivered.Consumer

	// The latch: every poll while the handler is blocked asserts the keepalive
	// invariants, and the window completes only after the blocked dispatch has
	// outlived twice the operator AckWait.
	testutil.WaitFor(t, 15*ackWait,
		"the blocked dispatch to outlive twice the operator AckWait without "+
			"redelivery", func() bool {
			info := scope.harness.consumerInfo()
			if info.NumAckPending != 1 ||
				info.Delivered.Consumer != firstDelivery ||
				info.NumRedelivered != 0 {
				t.Fatalf(
					"in-flight keepalive broke: pending=%d delivered=%+v "+
						"redelivered=%d, want pending 1, delivery sequence "+
						"frozen at consumer sequence %d, no redelivery",
					info.NumAckPending, info.Delivered, info.NumRedelivered,
					firstDelivery)
			}
			if msgs := scope.harness.streamInfo().State.Msgs; msgs != 1 {
				t.Fatalf("stream messages = %d while the dispatch is in "+
					"flight, want the body retained", msgs)
			}
			return time.Since(blockedAt) >= latchBeyond
		})

	requireClaimSequence(t, script.admittedClaims(), []claimRecord{
		{id: longInvocation, attempt: 1},
	})
	if count := script.dispatchCount(); count != 1 {
		t.Fatalf("dispatches while blocked = %d, want 1", count)
	}
	if entry := scope.recordJSON(t).Invocations[longInvocation]; entry.Phase !=
		"running" || entry.Attempt != 1 {
		t.Fatalf("invocation record = %+v, want the attempt-1 running marker "+
			"still held", entry)
	}

	close(release)
	testutil.WaitFor(t, operationTimeout,
		"the released dispatch to settle the delivery", func() bool {
			return scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})

	script.requireClean(t)
	requireClaimSequence(t, script.admittedClaims(), []claimRecord{
		{id: longInvocation, attempt: 1},
	})
	requireMessageIDs(t, script.messageIDs(), identity.String())
	record := scope.recordJSON(t)
	if entry := record.Invocations[longInvocation]; entry.Phase != "complete" {
		t.Fatalf("invocation record = %+v, want a complete terminal marker",
			entry)
	}
	if !record.SettlementAuthorized || record.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and evidence", record)
	}
	scope.requireDisposition(t, identity, delivery.Settled)
	run.stop(t)
}
