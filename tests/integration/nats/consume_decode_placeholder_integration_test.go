//go:build integration && nats

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/testutil"
)

// This file pins pre-handler rejections through the REAL Consume component
// against real JetStream and schema-isolated PostgreSQL: a malformed or
// oversized envelope must never reach a handler, must durably claim the
// delivery's one-time classification (the evidence authorization requires for
// an empty record), must persist exactly one zero-attempt NoHandler
// placeholder row BEFORE the acknowledgment, and must settle with confirmed
// evidence. A dead-letter persistence failure must leave the delivery pending
// and retry idempotently on the native redelivery.

// useConsumer replaces the scope's Consume consumer so a scenario can enforce
// its own raw-payload cap or dead-letter store seam.
func (s *consumeScope) useConsumer(
	t *testing.T, maxEventBytes int, store dlq.Store,
) {
	t.Helper()
	s.consumer = newTransportConsumer(
		t, s.harness.backend, broker.ConsumerConfig{
			Log:           s.harness.log,
			MaxEventBytes: maxEventBytes,
			DLQStore:      store,
		})
}

// placeholderRecord is the durable record of a delivery that never reached a
// handler: classification is its settlement evidence.
type placeholderRecord struct {
	Classified           bool                                `json:"classified"`
	SettlementAuthorized bool                                `json:"settlement_authorized"`
	AckEvidence          *json.RawMessage                    `json:"ack_evidence"`
	Invocations          map[string]observedInvocationRecord `json:"invocations"`
}

func decodePlaceholderRecord(t *testing.T, scope *consumeScope) placeholderRecord {
	t.Helper()
	records := scope.records(t)
	if len(records) != 1 {
		t.Fatalf("record keys = %v, want exactly one delivery record",
			recordKeysOf(records))
	}
	var record placeholderRecord
	for _, raw := range records {
		if err := json.Unmarshal(raw, &record); err != nil {
			t.Fatalf("decode record: %v", err)
		}
	}
	return record
}

// neverDispatch fails the test if the handler handoff ever runs for a
// pre-handler rejection.
func neverDispatch(script *handlerScript) func(context.Context, string, map[string]any) error {
	return func(ctx context.Context, msgID string, event map[string]any) error {
		script.noteDispatch(msgID)
		script.noteDefect(errors.New(
			"handler dispatched for a pre-handler rejection"))
		return nil
	}
}

// requirePlaceholderSettled asserts the shared expected outcomes of a
// pre-handler rejection: the confirmed acknowledgment drained the source, the
// handler never ran, the empty record carries classification plus authorization
// and evidence, and the inspector answers Settled.
func requirePlaceholderSettled(
	t *testing.T, scope *consumeScope, identity brokernats.MessageIdentity,
	script *handlerScript,
) {
	t.Helper()
	testutil.WaitFor(t, operationTimeout,
		"the placeholder dead-letter to settle the source delivery", func() bool {
			return scope.harness.consumerInfo().NumAckPending == 0 &&
				scope.harness.streamInfo().State.Msgs == 0
		})
	script.requireClean(t)
	if count := script.dispatchCount(); count != 0 {
		t.Fatalf("handler dispatches = %d, want none for a pre-handler "+
			"rejection", count)
	}
	record := decodePlaceholderRecord(t, scope)
	if !record.Classified {
		t.Fatal("the delivery record carries no classification claim — the " +
			"evidence settlement authorization requires")
	}
	if !record.SettlementAuthorized || record.AckEvidence == nil {
		t.Fatalf("record = %+v, want durable authorization and acknowledgment "+
			"evidence", record)
	}
	if len(record.Invocations) != 0 {
		t.Fatalf("invocations = %v, want an empty record that never reached a "+
			"handler", record.Invocations)
	}
	scope.requireDisposition(t, identity, delivery.Settled)
}

func requirePlaceholderRow(
	t *testing.T, scope *consumeScope, identity brokernats.MessageIdentity,
	eventContains string,
) dlq.Entry {
	t.Helper()
	rows := scope.rows(t)
	if len(rows) != 1 {
		t.Fatalf("dead-letter rows = %d, want exactly one placeholder row",
			len(rows))
	}
	row := rows[0]
	wantDeliveryID := dlq.NewDeliveryID(
		identity.Stream, identity.Consumer, identity.String())
	if row.Source != identity.Stream || row.SourceGroup != identity.Consumer ||
		row.SourceMessageID != identity.String() ||
		row.DeliveryID != wantDeliveryID || row.Consumer != identity.Consumer {
		t.Fatalf("row provenance = (source %q, group %q, message %q, delivery "+
			"%q, consumer %q), want the delivery's own identity",
			row.Source, row.SourceGroup, row.SourceMessageID, row.DeliveryID,
			row.Consumer)
	}
	if row.App != dlq.NoHandler || row.Handler != dlq.NoHandler ||
		row.HandlerAttempts != 0 {
		t.Fatalf("row attribution = (%s/%s, attempts %d), want the zero-attempt "+
			"NoHandler placeholder — the delivery count never fabricates "+
			"attempts", row.App, row.Handler, row.HandlerAttempts)
	}
	if !strings.Contains(row.Event, eventContains) {
		t.Fatalf("row event = %q, want it to contain %q", row.Event,
			eventContains)
	}
	if row.SettledAt == "" {
		t.Fatal("the placeholder row was not marked settled after the confirmed " +
			"acknowledgment")
	}
	return row
}

// errFlakyDLQSave fails one dead-letter persistence attempt.
var errFlakyDLQSave = errors.New("flaky dead-letter save")

// flakySaveStore fails a bounded number of SaveDLQEntry calls, then delegates
// to the real PostgreSQL store. Counts are mutex-guarded because the consume
// goroutine writes them while the test reads.
type flakySaveStore struct {
	dlq.Store
	mu            sync.Mutex
	failRemaining int
	saves         int
}

func (s *flakySaveStore) SaveDLQEntry(
	ctx context.Context, entry dlq.Entry,
) (bool, error) {
	s.mu.Lock()
	fail := s.failRemaining > 0
	if fail {
		s.failRemaining--
	}
	s.saves++
	s.mu.Unlock()
	if fail {
		return false, errFlakyDLQSave
	}
	return s.Store.SaveDLQEntry(ctx, entry)
}

func (s *flakySaveStore) saveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves
}

// TestConsumePreHandlerRejectionsDeadLetterThroughPlaceholder covers malformed
// and oversized envelopes through the full processor → coordinator → JetStream →
// PostgreSQL path, plus the persistence-failure retry on native redelivery.
func TestConsumePreHandlerRejectionsDeadLetterThroughPlaceholder(t *testing.T) {
	t.Run("malformed envelope", func(t *testing.T) {
		scope := newConsumeScope(t, nil)
		payload := `{"broken":`
		identity := scope.publishEvent(t, payload)
		script := &handlerScript{}

		run := scope.run(t, neverDispatch(script))
		requirePlaceholderSettled(t, scope, identity, script)
		row := requirePlaceholderRow(t, scope, identity, payload)
		if !strings.Contains(row.Reason, "decode envelope") {
			t.Fatalf("row reason = %q, want the non-retryable decode failure",
				row.Reason)
		}
		run.stop(t)
	})

	t.Run("oversized event", func(t *testing.T) {
		const maxEventBytes = 64
		scope := newConsumeScope(t, nil)
		scope.useConsumer(t, maxEventBytes, scope.store)
		payload := `{"event_name":"INSERT","padding":"` +
			strings.Repeat("a", 80) + `"}`
		if len(payload) <= maxEventBytes {
			t.Fatalf("payload is %d bytes, want over the %d-byte cap",
				len(payload), maxEventBytes)
		}
		identity := scope.publishEvent(t, payload)
		script := &handlerScript{}

		run := scope.run(t, neverDispatch(script))
		requirePlaceholderSettled(t, scope, identity, script)
		row := requirePlaceholderRow(t, scope, identity, "event_oversized")
		if !strings.Contains(row.Reason, "event oversized") {
			t.Fatalf("row reason = %q, want the oversized rejection", row.Reason)
		}
		run.stop(t)
	})

	t.Run("dead-letter persistence failure retries on redelivery",
		func(t *testing.T) {
			scope := newConsumeScope(t, func(cfg *brokernats.Config) {
				cfg.AckWait = 400 * time.Millisecond
			})
			flaky := &flakySaveStore{Store: scope.store, failRemaining: 1}
			scope.useConsumer(t, 1<<20, flaky)
			payload := `{"truncated":`
			identity := scope.publishEvent(t, payload)
			script := &handlerScript{}

			run := scope.run(t, neverDispatch(script))
			// The failed first write must leave the delivery pending; the native
			// redelivery retries the same stable-ID row without double-counting.
			requirePlaceholderSettled(t, scope, identity, script)
			if saves := flaky.saveCount(); saves < 2 {
				t.Fatalf("SaveDLQEntry attempts = %d, want the failed "+
					"persistence retried on redelivery", saves)
			}
			requirePlaceholderRow(t, scope, identity, payload)
			run.stop(t)
		})
}
