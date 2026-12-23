package brokertest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	broker "relay/internal/broker"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
)

const (
	settlementTimeout    = 10 * time.Second
	settlementPoll       = 10 * time.Millisecond
	settlementHorizon    = 30 * time.Second
	settlementRetryDelay = time.Hour
	settlementInvocation = "billing/decline.run"
)

// SettlementFixture adapts one broker backend's production composition to the
// shared delivery-settlement conformance suite. The suite drives the
// broker-neutral broker.Consumer and broker.Inspector surfaces and supplies its
// own fail-closed DLQ store, so no production interface is introduced.
type SettlementFixture struct {
	// NewScope returns one isolated backend namespace (its own stream, group,
	// and backend state) for a subtest. The fixture owns cleanup.
	NewScope func(t *testing.T) SettlementScope
}

// SettlementScope is one isolated backend namespace the settlement suite can
// publish to and settle through the production consumer path.
type SettlementScope struct {
	// Publish stores one raw event payload and returns the logical source
	// message ID the backend assigns to that delivery.
	Publish func(t *testing.T, ctx context.Context, payload string) string
	// Inspect asks the backend's production broker.Inspector for one message ID
	// in this scope's configured source and group.
	Inspect func(
		t *testing.T, ctx context.Context, messageID string,
	) (delivery.Disposition, error)
	// NewConsumer constructs a production broker.Consumer over this scope.
	// The suite supplies the processing settings, handler, and DLQ store.
	NewConsumer func(t *testing.T, cfg broker.ConsumerConfig) broker.Consumer
}

// RunDeliverySettlementConformance runs the shared delivery-settlement
// scenarios against fx's backend through the broker-neutral consumer and
// inspector contracts. Each scenario uses an isolated scope and a fail-closed
// in-memory DLQ store; provider-specific failure injection stays in the
// provider suites.
func RunDeliverySettlementConformance(t *testing.T, fx SettlementFixture) {
	t.Helper()
	if fx.NewScope == nil {
		t.Fatal("SettlementFixture.NewScope is required")
	}

	t.Run("successful_delivery_settles_and_inspects_settled",
		func(t *testing.T) {
			scope := fx.NewScope(t)
			store := newSettlementStore()
			ctx, cancel := context.WithTimeout(t.Context(), settlementTimeout)
			defer cancel()

			const payload = `{"settlement":"success"}`
			msgID := scope.Publish(t, ctx, payload)
			outcomes := make(chan handlerOutcome, 1)
			var calls mu64
			handler := recordHandler(outcomes, calls.inc, func(
				ctx context.Context, msgID string, event map[string]any,
			) error {
				if got, _ := event["settlement"].(string); got != "success" {
					return fmt.Errorf(
						"handler event settlement = %q, want success", got)
				}
				state, ok := invocation.StateFrom(ctx)
				if !ok {
					return errors.New("delivery context carries no invocation state")
				}
				started, claim, wait, err := state.TryStart(
					settlementInvocation, settlementHorizon)
				if err != nil {
					return fmt.Errorf("TryStart: %w", err)
				}
				if !started {
					if wait > 0 {
						return protectedSettlementSkip()
					}
					if state.IsComplete(settlementInvocation) {
						return nil
					}
					return errors.New(
						"invocation is terminal but not complete")
				}
				if !state.MarkComplete(settlementInvocation, claim) {
					return errors.New("MarkComplete refused the confirmed claim")
				}
				return nil
			})

			consumer := scope.NewConsumer(t, broker.ConsumerConfig{
				Consumer:          "settlement-conformance",
				Log:               discardLogger(),
				MaxBufferedEvents: 4,
				MaxEventBytes:     1 << 20,
				DLQStore:          store,
			})
			stop := startSettlementConsumer(t, consumer, handler)
			outcome := awaitHandlerOutcome(t, outcomes, msgID)
			if outcome.err != nil {
				t.Fatalf("handler returned %v", outcome.err)
			}
			waitForInspectSettled(t, scope, msgID)
			stop()

			if calls.load() == 0 {
				t.Fatal("handler was never invoked")
			}
			if rows := store.rows(); len(rows) != 0 {
				t.Fatalf("dead-letter rows = %d, want none", len(rows))
			}
			for i, mark := range store.marks() {
				if mark.hadRow {
					t.Fatalf("settlement mark %d matched a dead-letter row on a "+
						"successful delivery", i)
				}
			}
		})

	t.Run("retryable_failure_leaves_delivery_unsettled",
		func(t *testing.T) {
			scope := fx.NewScope(t)
			store := newSettlementStore()
			ctx, cancel := context.WithTimeout(t.Context(), settlementTimeout)
			defer cancel()

			const payload = `{"settlement":"retry"}`
			msgID := scope.Publish(t, ctx, payload)
			outcomes := make(chan handlerOutcome, 1)
			var calls mu64
			handler := recordHandler(outcomes, calls.inc, func(
				ctx context.Context, msgID string, event map[string]any,
			) error {
				state, ok := invocation.StateFrom(ctx)
				if !ok {
					return errors.New("delivery context carries no invocation state")
				}
				started, claim, wait, err := state.TryStart(
					settlementInvocation, settlementHorizon)
				if err != nil {
					return fmt.Errorf("TryStart: %w", err)
				}
				if !started {
					if wait > 0 {
						return protectedSettlementSkip()
					}
					return errors.New(
						"invocation resolved while the delivery was retryable")
				}
				if !state.RecordFailure(
					settlementInvocation, claim, settlementRetryDelay,
				) {
					return errors.New("RecordFailure refused the confirmed claim")
				}
				return errSimulatedHandlerFailure
			})

			consumer := scope.NewConsumer(t, broker.ConsumerConfig{
				Consumer:          "settlement-conformance",
				Log:               discardLogger(),
				MaxBufferedEvents: 4,
				MaxEventBytes:     1 << 20,
				DLQStore:          store,
			})
			stop := startSettlementConsumer(t, consumer, handler)
			outcome := awaitHandlerOutcome(t, outcomes, msgID)
			if outcome.err == nil {
				t.Fatal("retryable handler returned nil")
			}
			if errors.Is(outcome.err, invocation.ErrInvocationNotEligible) {
				t.Fatalf("first delivery was unexpectedly protected: %v", outcome.err)
			}
			// Stopping joins every in-flight delivery so the final disposition is
			// observed after the processing tail has left the source pending.
			stop()

			disposition, err := scope.Inspect(t, ctx, msgID)
			if err != nil {
				t.Fatalf("Inspect: %v", err)
			}
			if disposition == delivery.Settled {
				t.Fatal("a retryable failure was reported settled")
			}
			if rows := store.rows(); len(rows) != 0 {
				t.Fatalf("dead-letter rows = %d, want none", len(rows))
			}
			for i, mark := range store.marks() {
				if mark.hadRow {
					t.Fatalf("settlement mark %d matched a dead-letter row on a "+
						"retryable failure", i)
				}
			}
		})

	t.Run("exhausted_delivery_dead_letters_before_settlement",
		func(t *testing.T) {
			scope := fx.NewScope(t)
			store := newSettlementStore()
			ctx, cancel := context.WithTimeout(t.Context(), settlementTimeout)
			defer cancel()

			const payload = `{"settlement":"exhausted"}`
			msgID := scope.Publish(t, ctx, payload)
			store.probe = func(ctx context.Context, _ string) error {
				got, err := scope.Inspect(t, ctx, msgID)
				if err != nil {
					return fmt.Errorf("inspect at settlement mark: %w", err)
				}
				if got != delivery.Settled {
					return fmt.Errorf(
						"settlement mark observed disposition %s, want settled", got)
				}
				return nil
			}
			outcomes := make(chan handlerOutcome, 1)
			var calls mu64
			handler := recordHandler(outcomes, calls.inc, func(
				ctx context.Context, _ string, _ map[string]any,
			) error {
				state, ok := invocation.StateFrom(ctx)
				if !ok {
					return errors.New("delivery context carries no invocation state")
				}
				started, claim, wait, err := state.TryStart(
					settlementInvocation, settlementHorizon)
				if err != nil {
					return fmt.Errorf("TryStart: %w", err)
				}
				if !started {
					if wait > 0 {
						return protectedSettlementSkip()
					}
					if state.IsTerminal(settlementInvocation) && claim.Attempt > 0 {
						return exhaustedSettlementError(claim.Attempt)
					}
					return errors.New("exhausted marker has no attempt")
				}
				if !state.MarkExhausted(settlementInvocation, claim) {
					return errors.New("MarkExhausted refused the confirmed claim")
				}
				return exhaustedSettlementError(claim.Attempt)
			})

			consumer := scope.NewConsumer(t, broker.ConsumerConfig{
				Consumer:          "settlement-conformance",
				Log:               discardLogger(),
				MaxBufferedEvents: 4,
				MaxEventBytes:     1 << 20,
				DLQStore:          store,
			})
			stop := startSettlementConsumer(t, consumer, handler)
			outcome := awaitHandlerOutcome(t, outcomes, msgID)
			if !errors.Is(outcome.err, invocation.ErrInvocationExhausted) {
				t.Fatalf("exhaustion handler returned %v, want ErrInvocationExhausted",
					outcome.err)
			}
			row := waitForSettledRow(t, store, msgID)
			waitForInspectSettled(t, scope, msgID)
			stop()

			requireSettlementRow(t, row, msgID, settlementInvocation, 1)
			marks := store.marks()
			if len(marks) == 0 {
				t.Fatal("the dead-letter settlement mark never ran")
			}
			for i, mark := range marks {
				if !mark.hadRow {
					t.Fatalf("settlement mark %d ran before its row existed", i)
				}
				if mark.probeErr != nil {
					t.Fatalf("settlement mark %d ordering violation: %v",
						i, mark.probeErr)
				}
			}
		})

	t.Run("malformed_delivery_dead_letters_placeholder",
		func(t *testing.T) {
			scope := fx.NewScope(t)
			store := newSettlementStore()
			ctx, cancel := context.WithTimeout(t.Context(), settlementTimeout)
			defer cancel()

			const payload = `not-json`
			msgID := scope.Publish(t, ctx, payload)
			store.probe = func(ctx context.Context, _ string) error {
				got, err := scope.Inspect(t, ctx, msgID)
				if err != nil {
					return fmt.Errorf("inspect at settlement mark: %w", err)
				}
				if got != delivery.Settled {
					return fmt.Errorf(
						"settlement mark observed disposition %s, want settled", got)
				}
				return nil
			}
			outcomes := make(chan handlerOutcome, 1)
			var calls mu64
			handler := recordHandler(outcomes, calls.inc, func(
				context.Context, string, map[string]any,
			) error {
				return errors.New("malformed delivery reached the handler")
			})

			consumer := scope.NewConsumer(t, broker.ConsumerConfig{
				Consumer:          "settlement-conformance",
				Log:               discardLogger(),
				MaxBufferedEvents: 4,
				MaxEventBytes:     1 << 20,
				DLQStore:          store,
			})
			stop := startSettlementConsumer(t, consumer, handler)
			row := waitForSettledRow(t, store, msgID)
			waitForInspectSettled(t, scope, msgID)
			stop()

			if calls.load() != 0 {
				t.Fatalf("handler calls = %d, want none for a malformed delivery",
					calls.load())
			}
			select {
			case outcome := <-outcomes:
				t.Fatalf("handler ran for a malformed delivery: %v", outcome.err)
			default:
			}
			requireSettlementRow(t, row, msgID, "", 0)
			if row.App != dlq.NoHandler || row.Handler != dlq.NoHandler {
				t.Fatalf("placeholder row attribution = (%s/%s), want (%s/%s)",
					row.App, row.Handler, dlq.NoHandler, dlq.NoHandler)
			}
			marks := store.marks()
			if len(marks) == 0 {
				t.Fatal("the dead-letter settlement mark never ran")
			}
			for i, mark := range marks {
				if !mark.hadRow {
					t.Fatalf("settlement mark %d ran before its row existed", i)
				}
				if mark.probeErr != nil {
					t.Fatalf("settlement mark %d ordering violation: %v",
						i, mark.probeErr)
				}
			}
		})
	// Removed-invocation convergence: the handler leaves an elapsed running
	// marker for an invocation the current matching snapshot no longer
	// includes, so settlement succeeds only by retiring that marker
	// atomically inside the final settlement boundary.
	t.Run("removed_invocation_converges_at_settlement",
		func(t *testing.T) {
			scope := fx.NewScope(t)
			store := newSettlementStore()
			ctx, cancel := context.WithTimeout(t.Context(), settlementTimeout)
			defer cancel()

			const payload = `{"settlement":"removed"}`
			msgID := scope.Publish(t, ctx, payload)
			outcomes := make(chan handlerOutcome, 1)
			var calls mu64
			handler := removedConvergenceHandler(outcomes, calls.inc,
				func(ctx context.Context) {
					invocation.RecordMatchingEligibility(ctx,
						invocation.MatchingEligibility{Complete: true})
				})

			consumer := scope.NewConsumer(t, broker.ConsumerConfig{
				Consumer:          "settlement-conformance",
				Log:               discardLogger(),
				MaxBufferedEvents: 4,
				MaxEventBytes:     1 << 20,
				DLQStore:          store,
			})
			stop := startSettlementConsumer(t, consumer, handler)
			outcome := awaitHandlerOutcome(t, outcomes, msgID)
			if outcome.err != nil {
				t.Fatalf("handler returned %v", outcome.err)
			}
			waitForInspectSettled(t, scope, msgID)
			stop()

			if calls.load() == 0 {
				t.Fatal("handler was never invoked")
			}
			if rows := store.rows(); len(rows) != 0 {
				t.Fatalf("dead-letter rows = %d, want none for a removed "+
					"invocation", len(rows))
			}
			for i, mark := range store.marks() {
				if mark.hadRow {
					t.Fatalf("settlement mark %d matched a dead-letter row for "+
						"a removed invocation", i)
				}
			}
		})

	runRemovedConvergencePending(t, fx,
		"absent_snapshot_keeps_removed_delivery_pending", nil)
	runRemovedConvergencePending(t, fx,
		"incomplete_snapshot_keeps_removed_delivery_pending",
		func(ctx context.Context) {
			invocation.RecordMatchingEligibility(ctx,
				invocation.MatchingEligibility{Complete: false})
		})
}

// removedConvergenceHandler claims the to-be-removed invocation with a zero
// protection horizon — its running marker is already elapsed when settlement
// runs — records the scenario's matching snapshot on the delivery context, and
// succeeds without completing the invocation, so only retirement of the
// unmatched marker can authorize the settlement that follows.
func removedConvergenceHandler(
	outcomes chan<- handlerOutcome, count func(), record func(context.Context),
) broker.Handler {
	return recordHandler(outcomes, count, func(
		ctx context.Context, _ string, _ map[string]any,
	) error {
		if record != nil {
			record(ctx)
		}
		state, ok := invocation.StateFrom(ctx)
		if !ok {
			return errors.New("delivery context carries no invocation state")
		}
		started, _, wait, err := state.TryStart(settlementInvocation, 0)
		if err != nil {
			return fmt.Errorf("TryStart: %w", err)
		}
		if !started {
			return fmt.Errorf(
				"TryStart = (started false, wait %s), want a claim", wait)
		}
		return nil
	})
}

// runRemovedConvergencePending drives one delivery that succeeds with an
// elapsed unmatched running marker under the given snapshot recorder (nil for
// an unrecorded snapshot) and pins that settlement keeps refusing: the
// delivery inspects unsettled with no dead-letter rows.
func runRemovedConvergencePending(
	t *testing.T, fx SettlementFixture, name string,
	record func(context.Context),
) {
	t.Run(name, func(t *testing.T) {
		scope := fx.NewScope(t)
		store := newSettlementStore()
		ctx, cancel := context.WithTimeout(t.Context(), settlementTimeout)
		defer cancel()

		const payload = `{"settlement":"removed-pending"}`
		msgID := scope.Publish(t, ctx, payload)
		outcomes := make(chan handlerOutcome, 1)
		var calls mu64
		handler := removedConvergenceHandler(outcomes, calls.inc, record)

		consumer := scope.NewConsumer(t, broker.ConsumerConfig{
			Consumer:          "settlement-conformance",
			Log:               discardLogger(),
			MaxBufferedEvents: 4,
			MaxEventBytes:     1 << 20,
			DLQStore:          store,
		})
		stop := startSettlementConsumer(t, consumer, handler)
		outcome := awaitHandlerOutcome(t, outcomes, msgID)
		if outcome.err != nil {
			t.Fatalf("handler returned %v; the delivery must stay pending "+
				"because settlement refuses, not because the handler failed",
				outcome.err)
		}
		// Stopping joins every in-flight delivery so the final disposition is
		// observed after the processing tail has left the source pending.
		stop()

		disposition, err := scope.Inspect(t, ctx, msgID)
		if err != nil {
			t.Fatalf("Inspect: %v", err)
		}
		if disposition == delivery.Settled {
			t.Fatal("settlement without a complete matching snapshot was " +
				"reported settled")
		}
		if rows := store.rows(); len(rows) != 0 {
			t.Fatalf("dead-letter rows = %d, want none", len(rows))
		}
		for i, mark := range store.marks() {
			if mark.hadRow {
				t.Fatalf("settlement mark %d matched a dead-letter row", i)
			}
		}
	})
}

var errSimulatedHandlerFailure = errors.New(
	"simulated retryable handler failure")

func protectedSettlementSkip() error {
	return fmt.Errorf(
		"%w: invocation is protected by an active claim or retry backoff",
		invocation.ErrInvocationNotEligible)
}

func exhaustedSettlementError(attempt int) error {
	return &invocation.HandlerExhaustedError{
		Invocations: []invocation.ExhaustedInvocation{{
			App:      "billing",
			Handler:  "decline.run",
			Attempts: attempt,
			Err:      errSimulatedHandlerFailure,
		}},
	}
}

type handlerOutcome struct {
	msgID string
	err   error
}

func recordHandler(
	outcomes chan<- handlerOutcome,
	count func(),
	run func(context.Context, string, map[string]any) error,
) broker.Handler {
	var once sync.Once
	return func(
		ctx context.Context, msgID string, event map[string]any,
	) (err error) {
		count()
		defer func() {
			once.Do(func() { outcomes <- handlerOutcome{msgID: msgID, err: err} })
		}()
		return run(ctx, msgID, event)
	}
}

func awaitHandlerOutcome(
	t *testing.T, outcomes <-chan handlerOutcome, wantMsgID string,
) handlerOutcome {
	t.Helper()
	select {
	case outcome := <-outcomes:
		if outcome.msgID != wantMsgID {
			t.Fatalf("handler msgID = %q, want the published delivery %q",
				outcome.msgID, wantMsgID)
		}
		return outcome
	case <-time.After(settlementTimeout):
		t.Fatalf("timed out waiting for the handler of delivery %s", wantMsgID)
		return handlerOutcome{}
	}
}

func startSettlementConsumer(
	t *testing.T, consumer broker.Consumer, handler broker.Handler,
) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Consume(ctx, handler) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Consume returned %v after cancellation, want nil", err)
				}
			case <-time.After(settlementTimeout):
				t.Error("Consume did not return after cancellation")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitForInspectSettled(
	t *testing.T, scope SettlementScope, msgID string,
) {
	t.Helper()
	deadline := time.Now().Add(settlementTimeout)
	var last delivery.Disposition
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		last, lastErr = scope.Inspect(t, ctx, msgID)
		cancel()
		if lastErr == nil && last == delivery.Settled {
			return
		}
		time.Sleep(settlementPoll)
	}
	t.Fatalf("delivery %s did not inspect settled: last disposition %s, error %v",
		msgID, last, lastErr)
}

func waitForSettledRow(
	t *testing.T, store *settlementStore, msgID string,
) dlq.Entry {
	t.Helper()
	deadline := time.Now().Add(settlementTimeout)
	for time.Now().Before(deadline) {
		for _, row := range store.rows() {
			if row.SourceMessageID == msgID && row.SettledAt != "" {
				return row
			}
		}
		time.Sleep(settlementPoll)
	}
	t.Fatalf("delivery %s did not produce a settled dead-letter row; rows = %+v",
		msgID, store.rows())
	return dlq.Entry{}
}

func requireSettlementRow(
	t *testing.T, row dlq.Entry, msgID, invocationID string, attempts int,
) {
	t.Helper()
	if row.SourceMessageID != msgID {
		t.Fatalf("row source message ID = %q, want %q", row.SourceMessageID, msgID)
	}
	if row.DeliveryID != dlq.NewDeliveryID(
		row.Source, row.SourceGroup, row.SourceMessageID) {
		t.Fatalf("row delivery ID %q does not match its provenance", row.DeliveryID)
	}
	if row.SettledAt == "" {
		t.Fatal("dead-letter row is not settled after confirmed settlement")
	}
	if row.HandlerAttempts != attempts {
		t.Fatalf("row handler attempts = %d, want %d", row.HandlerAttempts, attempts)
	}
	if invocationID != "" {
		app, handler, _ := cutConformanceInvocation(invocationID)
		if row.ID != dlq.NewIDForDelivery(row.DeliveryID, invocationID) ||
			row.App != app || row.Handler != handler {
			t.Fatalf("row attribution/ID = (%s/%s, %s), want stable row for %s",
				row.App, row.Handler, row.ID, invocationID)
		}
	}
}

func cutConformanceInvocation(invocationID string) (string, string, bool) {
	for i := 0; i < len(invocationID); i++ {
		if invocationID[i] == '/' {
			return invocationID[:i], invocationID[i+1:], true
		}
	}
	return "", "", false
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// mu64 is a tiny concurrency-safe counter for handler-call assertions.
type mu64 struct {
	mu sync.Mutex
	n  int64
}

func (c *mu64) inc() {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
}

func (c *mu64) load() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// settlementStore is the suite's in-memory, fail-closed dlq.Store. It records
// the exact rows and settlement marks the production adapter performs and
// probes the inspector while a mark runs, so ordering assertions need no
// provider-specific hook.
type settlementStore struct {
	mu      sync.Mutex
	entries map[string]dlq.Entry
	order   []string
	markLog []settlementMark
	probe   func(context.Context, string) error
}

type settlementMark struct {
	deliveryID string
	hadRow     bool
	probeErr   error
}

var errSettlementStoreUnsupported = errors.New(
	"settlement conformance store does not support replay")

func newSettlementStore() *settlementStore {
	return &settlementStore{entries: make(map[string]dlq.Entry)}
}

func (s *settlementStore) SaveDLQEntry(
	_ context.Context, entry dlq.Entry,
) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.entries[entry.ID]; exists {
		return false, nil
	}
	entry.SettledAt = ""
	s.entries[entry.ID] = entry
	s.order = append(s.order, entry.ID)
	return true, nil
}

func (s *settlementStore) MarkDLQDeliverySettled(
	ctx context.Context, deliveryID string, settledAt time.Time,
) error {
	s.mu.Lock()
	probe := s.probe
	s.mu.Unlock()
	var probeErr error
	if probe != nil {
		probeErr = probe(ctx, deliveryID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	hadRow := false
	for id, entry := range s.entries {
		if entry.DeliveryID != deliveryID {
			continue
		}
		hadRow = true
		if entry.SettledAt == "" {
			entry.SettledAt = settledAt.UTC().Format(time.RFC3339)
			s.entries[id] = entry
		}
	}
	s.markLog = append(s.markLog, settlementMark{
		deliveryID: deliveryID,
		hadRow:     hadRow,
		probeErr:   probeErr,
	})
	return nil
}

func (s *settlementStore) ListUnsettledDLQDeliveries(
	ctx context.Context, afterDeliveryID string, limit int,
) ([]dlq.DeliveryRef, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var refs []dlq.DeliveryRef
	seen := make(map[string]struct{})
	for _, id := range s.order {
		entry := s.entries[id]
		if entry.SettledAt != "" || entry.DeliveryID <= afterDeliveryID {
			continue
		}
		if _, ok := seen[entry.DeliveryID]; ok {
			continue
		}
		seen[entry.DeliveryID] = struct{}{}
		refs = append(refs, dlq.DeliveryRef{
			DeliveryID:      entry.DeliveryID,
			Source:          entry.Source,
			SourceGroup:     entry.SourceGroup,
			SourceMessageID: entry.SourceMessageID,
		})
		if limit > 0 && len(refs) >= limit {
			break
		}
	}
	return refs, nil
}

func (s *settlementStore) ListDLQEntries(context.Context) ([]dlq.Entry, error) {
	return s.rows(), nil
}

func (s *settlementStore) GetDLQEntry(
	_ context.Context, id string,
) (dlq.Entry, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[id]
	return entry, ok, nil
}

func (s *settlementStore) DeleteDLQEntry(
	_ context.Context, id string,
) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[id]
	if !ok {
		return false, nil
	}
	if entry.SettledAt == "" {
		return false, dlq.ErrEntryUnsettled
	}
	delete(s.entries, id)
	return true, nil
}

func (s *settlementStore) ClaimDLQReplay(
	context.Context, string, time.Duration,
) (dlq.ReplayClaim, error) {
	return dlq.ReplayClaim{}, errSettlementStoreUnsupported
}

func (s *settlementStore) ReleaseDLQReplay(
	context.Context, string, int64,
) error {
	return errSettlementStoreUnsupported
}

func (s *settlementStore) DeleteDLQReplay(
	context.Context, string, int64,
) error {
	return errSettlementStoreUnsupported
}

func (s *settlementStore) rows() []dlq.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows := make([]dlq.Entry, 0, len(s.order))
	for _, id := range s.order {
		if entry, ok := s.entries[id]; ok {
			rows = append(rows, entry)
		}
	}
	return rows
}

func (s *settlementStore) marks() []settlementMark {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]settlementMark(nil), s.markLog...)
}
