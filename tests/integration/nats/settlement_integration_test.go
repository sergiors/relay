//go:build integration && nats

package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/dlq"
	"relay/internal/invocation"
	pgstate "relay/internal/state"
	"relay/internal/testutil"
)

// settlementScope pairs ONE delivery's durable invocation state with a
// schema-isolated PostgreSQL dead-letter store, so settlement authorization
// is observed against both real boundaries at once.
type settlementScope struct {
	*stateScope
	store *pgstate.State
}

func newSettlementScope(t *testing.T) *settlementScope {
	return newSettlementScopeWithRetention(t, jetstream.WorkQueuePolicy)
}

func newSettlementScopeWithRetention(
	t *testing.T, retention jetstream.RetentionPolicy,
) *settlementScope {
	t.Helper()
	return &settlementScope{
		stateScope: newStateScopeWithRetention(t, retention),
		store:      testutil.OpenState(t, testutil.NewStateDSN(t)),
	}
}

// backendState is the production construction path: the shared backend binds
// the bucket and derives the record from the delivery's transport identity.
func (s *settlementScope) backendState(
	t *testing.T, ctx context.Context,
) brokernats.State {
	t.Helper()
	handle, err := s.harness.backend.InvocationState(
		ctx, brokernats.TransportMessage{Identity: s.identity}, s.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	return handle
}

// clockedState is the same handle over a fixture clock, for scenarios that
// must expire claim deadlines without sleeping.
func (s *settlementScope) clockedState(
	ctx context.Context, clock *fixtureClock,
) brokernats.State {
	return brokernats.NewInvocationState(
		ctx, s.kv, s.identity, s.log, brokernats.WithClock(clock.Now))
}

// fixtureClock is a deterministically advanced clock behind claim deadlines.
type fixtureClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFixtureClock() *fixtureClock {
	return &fixtureClock{now: time.Now()}
}

func (c *fixtureClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fixtureClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// deadLetterEntry builds the row settlement authorization requires for this
// delivery: provenance bound to the NATS stream/consumer/message identity and
// the stable entry ID for invocationID ("" is the pre-handler placeholder).
func (s *settlementScope) deadLetterEntry(
	t *testing.T, invocationID string, attempts int,
) dlq.Entry {
	t.Helper()
	source := s.identity.Stream
	group := s.identity.Consumer
	messageID := s.identity.String()
	deliveryID := dlq.NewDeliveryID(source, group, messageID)
	entry := dlq.Entry{
		ID:              dlq.NewIDForDelivery(deliveryID, invocationID),
		Source:          source,
		SourceGroup:     group,
		SourceMessageID: messageID,
		DeliveryID:      deliveryID,
		Consumer:        group,
		Event:           `{"event_name":"INSERT"}`,
		HandlerAttempts: attempts,
		Reason:          fmt.Sprintf("invocation %q rejected", invocationID),
		Timestamp: time.Date(
			2026, 12, 15, 12, 0, 0, 0, time.UTC,
		).Format(time.RFC3339),
	}
	if invocationID == "" {
		entry.App, entry.Handler = dlq.NoHandler, dlq.NoHandler
		entry.Reason = "message rejected before a handler ran"
		return entry
	}
	app, handler, ok := strings.Cut(invocationID, "/")
	if !ok {
		t.Fatalf("invocation %q must be <app>/<handler>", invocationID)
	}
	entry.App, entry.Handler = app, handler
	return entry
}

// requirePersistedRow proves the row actually landed in PostgreSQL with the
// exact delivery provenance, and that it starts UNSETTLED: only a confirmed
// source acknowledgement may settle it.
func (s *settlementScope) requirePersistedRow(t *testing.T, want dlq.Entry) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	got, ok, err := s.store.GetDLQEntry(ctx, want.ID)
	if err != nil || !ok {
		t.Fatalf("GetDLQEntry(%s) = (ok %v, err %v), want a persisted row",
			want.ID, ok, err)
	}
	if got.Source != want.Source || got.SourceGroup != want.SourceGroup ||
		got.SourceMessageID != want.SourceMessageID ||
		got.DeliveryID != want.DeliveryID {
		t.Fatalf("row provenance = (source %q, group %q, message %q, "+
			"delivery %q), want (source %q, group %q, message %q, delivery %q)",
			got.Source, got.SourceGroup, got.SourceMessageID, got.DeliveryID,
			want.Source, want.SourceGroup, want.SourceMessageID,
			want.DeliveryID)
	}
	if got.App != want.App || got.Handler != want.Handler ||
		got.HandlerAttempts != want.HandlerAttempts {
		t.Fatalf("row attribution = (%s/%s, attempts %d), want (%s/%s, "+
			"attempts %d)", got.App, got.Handler, got.HandlerAttempts,
			want.App, want.Handler, want.HandlerAttempts)
	}
	if got.SettledAt != "" {
		t.Fatalf("row settled at %q before any source acknowledgement",
			got.SettledAt)
	}
}

func (s *settlementScope) requireRowCount(t *testing.T, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	rows, err := s.store.ListDLQEntries(ctx)
	if err != nil {
		t.Fatalf("ListDLQEntries: %v", err)
	}
	if len(rows) != want {
		t.Fatalf("persisted dead-letter rows = %d, want %d", len(rows), want)
	}
}

// recordKeys lists this scope's record keys; an untouched bucket has none.
func (s *settlementScope) recordKeys(t *testing.T) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	keys, err := s.kv.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil
		}
		t.Fatalf("list record keys: %v", err)
	}
	return keys
}

// recordBytes returns the raw durable record, which must exist: every
// scenario here mutates state before inspecting it.
func (s *settlementScope) recordBytes(t *testing.T) []byte {
	t.Helper()
	keys := s.recordKeys(t)
	if len(keys) != 1 {
		t.Fatalf("record keys = %v, want exactly one delivery record", keys)
	}
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	entry, err := s.kv.Get(ctx, keys[0])
	if err != nil {
		t.Fatalf("read record %s: %v", keys[0], err)
	}
	return append([]byte(nil), entry.Value()...)
}

// requireSettlementFlag asserts the persisted authorization marker itself,
// not just what a fresh read reports.
func (s *settlementScope) requireSettlementFlag(t *testing.T, want bool) {
	t.Helper()
	var record struct {
		SettlementAuthorized bool `json:"settlement_authorized"`
	}
	if err := json.Unmarshal(s.recordBytes(t), &record); err != nil {
		t.Fatalf("decode record: %v", err)
	}
	if record.SettlementAuthorized != want {
		t.Fatalf("record settlement_authorized = %v, want %v",
			record.SettlementAuthorized, want)
	}
}

// requireSettlementRefusal asserts a validation refusal rather than an
// infrastructure failure.
func requireSettlementRefusal(t *testing.T, authorized bool, err error) {
	t.Helper()
	if err == nil || authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want a validation refusal",
			authorized, err)
	}
	if !strings.Contains(err.Error(), "settlement authorization refused") {
		t.Fatalf("AuthorizeSettlement error = %v, want a settlement "+
			"authorization refusal", err)
	}
}

func requireClaim(
	t *testing.T, state brokernats.State, inv string,
) invocation.Claim {
	t.Helper()
	started, claim, wait, err := state.TryStart(inv, resilienceHorizon)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" ||
		wait != 0 {
		t.Fatalf("TryStart %q = (started %v, claim %+v, wait %s, err %v), "+
			"want a fresh attempt-1 claim", inv, started, claim, wait, err)
	}
	return claim
}

func exhaustFirstAttempt(
	t *testing.T, state brokernats.State, inv string,
) {
	t.Helper()
	claim := requireClaim(t, state, inv)
	if !state.MarkExhausted(inv, claim) {
		t.Fatalf("MarkExhausted(%q) refused the confirmed claim", inv)
	}
}

// failingDLQStore fails one numbered SaveDLQEntry call and records how many
// calls reached it.
type failingDLQStore struct {
	dlq.Store
	failAt int
	saves  int
}

var errDeadLetterStoreUnavailable = errors.New("dead-letter store unavailable")

func (f *failingDLQStore) SaveDLQEntry(
	ctx context.Context, entry dlq.Entry,
) (bool, error) {
	f.saves++
	if f.saves == f.failAt {
		return false, errDeadLetterStoreUnavailable
	}
	return f.Store.SaveDLQEntry(ctx, entry)
}

// TestSettlementAuthorizationPersistsTerminalStateAndRows pins the
// success path: a delivery whose invocations are all terminal — one completed,
// one exhausted on its first attempt, one exhausted after a retry — is
// authorized; each exhausted invocation's dead-letter row lands in PostgreSQL
// with the delivery's identity before the flag; a repeated authorization is
// idempotent.
func TestSettlementAuthorizationPersistsTerminalStateAndRows(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	clock := newFixtureClock()
	state := s.clockedState(ctx, clock)

	const (
		completed = "billing/invoice.created"
		exhausted = "billing/retry.drain"
		retried   = "billing/webhook.deliver"
	)

	completedClaim := requireClaim(t, state, completed)
	if !state.MarkComplete(completed, completedClaim) {
		t.Fatalf("MarkComplete(%q) refused the confirmed claim", completed)
	}
	exhaustFirstAttempt(t, state, exhausted)

	retryClaim := requireClaim(t, state, retried)
	if !state.RecordFailure(retried, retryClaim, time.Minute) {
		t.Fatalf("RecordFailure(%q) refused the confirmed claim", retried)
	}
	clock.Advance(time.Minute + time.Second)
	started, claim, wait, err := state.TryStart(retried, resilienceHorizon)
	if err != nil || !started || claim.Attempt != 2 || claim.Token == "" ||
		wait != 0 {
		t.Fatalf("reclaim %q = (started %v, claim %+v, wait %s, err %v), "+
			"want attempt 2 after the backoff", retried, started, claim,
			wait, err)
	}
	if !state.MarkExhausted(retried, claim) {
		t.Fatalf("MarkExhausted(%q) refused attempt 2", retried)
	}

	entries := []dlq.Entry{
		s.deadLetterEntry(t, exhausted, 1),
		s.deadLetterEntry(t, retried, 2),
	}
	authorized, err := state.AuthorizeSettlement(s.store, entries)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization",
			authorized, err)
	}

	s.requireSettlementFlag(t, true)
	s.requirePersistedRow(t, entries[0])
	s.requirePersistedRow(t, entries[1])
	s.requireRowCount(t, 2)

	again, err := state.AuthorizeSettlement(s.store, entries)
	if err != nil || !again {
		t.Fatalf("repeated AuthorizeSettlement = (%v, %v), want idempotent "+
			"authorization", again, err)
	}
	s.requireRowCount(t, 2)
	if !state.SettlementAuthorized() {
		t.Fatal("SettlementAuthorized reported false after authorization")
	}
}

// TestSettlementAuthorizationRefusesRecoverableState proves authorization
// waits for recoverable state: an active running claim and a retry-backoff
// marker both refuse it, the refusal rewrites nothing, and completing the
// invocation afterwards lets the same call succeed.
func TestSettlementAuthorizationRefusesRecoverableState(t *testing.T) {
	t.Run("running claim", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		state := s.backendState(t, ctx)

		inv := "orders/fulfil.run"
		claim := requireClaim(t, state, inv)
		before := s.recordBytes(t)

		authorized, err := state.AuthorizeSettlement(s.store, nil)
		requireSettlementRefusal(t, authorized, err)
		s.requireSettlementFlag(t, false)
		if got := string(s.recordBytes(t)); got != string(before) {
			t.Fatal("a refused authorization rewrote the record")
		}

		if !state.MarkComplete(inv, claim) {
			t.Fatalf("MarkComplete(%q) refused the live claim", inv)
		}
		authorized, err = state.AuthorizeSettlement(s.store, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement after completion = (%v, %v), "+
				"want authorization", authorized, err)
		}
		s.requireSettlementFlag(t, true)
	})

	t.Run("retry backoff", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		clock := newFixtureClock()
		state := s.clockedState(ctx, clock)

		inv := "orders/pick.run"
		claim := requireClaim(t, state, inv)
		if !state.RecordFailure(inv, claim, 5*time.Minute) {
			t.Fatalf("RecordFailure(%q) refused the confirmed claim", inv)
		}
		before := s.recordBytes(t)

		authorized, err := state.AuthorizeSettlement(s.store, nil)
		requireSettlementRefusal(t, authorized, err)
		s.requireSettlementFlag(t, false)
		if got := string(s.recordBytes(t)); got != string(before) {
			t.Fatal("a refused authorization rewrote the record")
		}

		// The backoff expiring does not make a failed marker terminal: the
		// invocation must be reclaimed and finished first.
		clock.Advance(5*time.Minute + time.Second)
		started, next, wait, err := state.TryStart(inv, resilienceHorizon)
		if err != nil || !started || next.Attempt != 2 || wait != 0 {
			t.Fatalf("reclaim %q = (started %v, claim %+v, wait %s, err %v), "+
				"want attempt 2", inv, started, next, wait, err)
		}
		if !state.MarkComplete(inv, next) {
			t.Fatalf("MarkComplete(%q) refused attempt 2", inv)
		}
		authorized, err = state.AuthorizeSettlement(s.store, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement after completion = (%v, %v), "+
				"want authorization", authorized, err)
		}
		s.requireSettlementFlag(t, true)
	})
}

// TestSettlementAuthorizationRequiresMatchingDeadLetterRows proves every
// exhausted invocation owes exactly one row: missing rows, wrong attempt
// counts, rows without an exhausted marker, incomplete attribution, and
// placeholders on an invoked delivery all refuse authorization and persist
// nothing; the matching row then completes it.
func TestSettlementAuthorizationRequiresMatchingDeadLetterRows(t *testing.T) {
	const inv = "orders/fulfil.run"

	newExhaustedScope := func(t *testing.T) (
		*settlementScope, brokernats.State,
	) {
		t.Helper()
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		t.Cleanup(cancel)
		state := s.backendState(t, ctx)
		exhaustFirstAttempt(t, state, inv)
		return s, state
	}

	requireMatchingRowSucceeds := func(
		t *testing.T, s *settlementScope, state brokernats.State,
	) {
		t.Helper()
		row := s.deadLetterEntry(t, inv, 1)
		authorized, err := state.AuthorizeSettlement(
			s.store, []dlq.Entry{row})
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement with the matching row = (%v, %v), "+
				"want authorization", authorized, err)
		}
		s.requirePersistedRow(t, row)
		s.requireRowCount(t, 1)
		s.requireSettlementFlag(t, true)
	}

	t.Run("missing row", func(t *testing.T) {
		s, state := newExhaustedScope(t)
		authorized, err := state.AuthorizeSettlement(s.store, nil)
		requireSettlementRefusal(t, authorized, err)
		s.requireRowCount(t, 0)
		s.requireSettlementFlag(t, false)
		requireMatchingRowSucceeds(t, s, state)
	})

	t.Run("attempt mismatch", func(t *testing.T) {
		s, state := newExhaustedScope(t)
		row := s.deadLetterEntry(t, inv, 2)
		authorized, err := state.AuthorizeSettlement(
			s.store, []dlq.Entry{row})
		requireSettlementRefusal(t, authorized, err)
		s.requireRowCount(t, 0)
		s.requireSettlementFlag(t, false)
		requireMatchingRowSucceeds(t, s, state)
	})

	t.Run("row without invocation marker", func(t *testing.T) {
		s, state := newExhaustedScope(t)
		row := s.deadLetterEntry(t, "ghost/invocation", 1)
		authorized, err := state.AuthorizeSettlement(
			s.store, []dlq.Entry{row})
		requireSettlementRefusal(t, authorized, err)
		s.requireRowCount(t, 0)
		s.requireSettlementFlag(t, false)
		requireMatchingRowSucceeds(t, s, state)
	})

	t.Run("incomplete attribution", func(t *testing.T) {
		s, state := newExhaustedScope(t)
		row := s.deadLetterEntry(t, inv, 1)
		row.Handler = ""
		authorized, err := state.AuthorizeSettlement(
			s.store, []dlq.Entry{row})
		requireSettlementRefusal(t, authorized, err)
		s.requireRowCount(t, 0)
		s.requireSettlementFlag(t, false)
		requireMatchingRowSucceeds(t, s, state)
	})

	t.Run("placeholder on an invoked delivery", func(t *testing.T) {
		s, state := newExhaustedScope(t)
		placeholder := s.deadLetterEntry(t, "", 0)
		authorized, err := state.AuthorizeSettlement(
			s.store, []dlq.Entry{placeholder})
		requireSettlementRefusal(t, authorized, err)
		s.requireRowCount(t, 0)
		s.requireSettlementFlag(t, false)
		requireMatchingRowSucceeds(t, s, state)
	})
}

// TestSettlementAuthorizationRejectsForeignDeliveryRows proves rows are bound
// to THIS delivery's NATS identity: a row whose provenance or stable entry ID
// comes from anywhere else is refused and never persisted, while the pristine
// row for the same invocation authorizes.
func TestSettlementAuthorizationRejectsForeignDeliveryRows(t *testing.T) {
	const inv = "orders/fulfil.run"
	mutations := []struct {
		name   string
		mutate func(*dlq.Entry)
	}{
		{"stream", func(e *dlq.Entry) { e.Source = "other_stream" }},
		{"consumer group", func(e *dlq.Entry) { e.SourceGroup = "other" }},
		{"message id", func(e *dlq.Entry) {
			e.SourceMessageID = `"other_stream":"other":1`
		}},
		{"delivery id", func(e *dlq.Entry) {
			e.DeliveryID = dlq.NewDeliveryID(
				"other_stream", "other", e.SourceMessageID)
		}},
		{"entry id", func(e *dlq.Entry) {
			e.ID = dlq.NewIDForDelivery(e.DeliveryID, "ghost/invocation")
		}},
	}
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			s := newSettlementScope(t)
			ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
			defer cancel()
			state := s.backendState(t, ctx)
			exhaustFirstAttempt(t, state, inv)

			foreign := s.deadLetterEntry(t, inv, 1)
			mutation.mutate(&foreign)
			authorized, err := state.AuthorizeSettlement(
				s.store, []dlq.Entry{foreign})
			requireSettlementRefusal(t, authorized, err)
			s.requireRowCount(t, 0)
			s.requireSettlementFlag(t, false)

			pristine := s.deadLetterEntry(t, inv, 1)
			authorized, err = state.AuthorizeSettlement(
				s.store, []dlq.Entry{pristine})
			if err != nil || !authorized {
				t.Fatalf("AuthorizeSettlement with the delivery's own row = "+
					"(%v, %v), want authorization", authorized, err)
			}
			s.requirePersistedRow(t, pristine)
			s.requireRowCount(t, 1)
		})
	}
}

// TestSettlementAuthorizationRetriesAfterStoreFailure proves rows
// are persisted BEFORE the flag: a store failing on the second row leaves the
// first row durable, authorization unrecorded, and terminal handler state
// intact; the retry persists the same stable-ID rows idempotently and then
// authorizes.
func TestSettlementAuthorizationRetriesAfterStoreFailure(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	state := s.backendState(t, ctx)

	const (
		first  = "billing/invoice.failed"
		second = "billing/retry.drain"
	)
	exhaustFirstAttempt(t, state, first)
	exhaustFirstAttempt(t, state, second)
	entries := []dlq.Entry{
		s.deadLetterEntry(t, first, 1),
		s.deadLetterEntry(t, second, 1),
	}

	failing := &failingDLQStore{Store: s.store, failAt: 2}
	authorized, err := state.AuthorizeSettlement(failing, entries)
	if err == nil || authorized {
		t.Fatalf("AuthorizeSettlement with a failing store = (%v, %v), want "+
			"an error", authorized, err)
	}
	if !errors.Is(err, errDeadLetterStoreUnavailable) {
		t.Fatalf("AuthorizeSettlement error = %v, want the store failure "+
			"wrapped", err)
	}
	if failing.saves != 2 {
		t.Fatalf("SaveDLQEntry calls = %d, want 2 (rows before the flag)",
			failing.saves)
	}
	s.requireRowCount(t, 1)
	s.requirePersistedRow(t, entries[0])
	s.requireSettlementFlag(t, false)
	if !state.IsTerminal(first) || !state.IsTerminal(second) {
		t.Fatal("a store failure disturbed terminal handler state")
	}

	authorized, err = state.AuthorizeSettlement(s.store, entries)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement retry = (%v, %v), want authorization",
			authorized, err)
	}
	s.requirePersistedRow(t, entries[0])
	s.requirePersistedRow(t, entries[1])
	s.requireRowCount(t, 2)
	s.requireSettlementFlag(t, true)
}

// TestSettlementAuthorizationConcurrentCallsConverge races several replicas of
// ONE delivery through authorization at once: every replica must report the
// durable outcome, the record authorizes exactly once, and the shared
// PostgreSQL write stays idempotent.
func TestSettlementAuthorizationConcurrentCallsConverge(t *testing.T) {
	const replicas = 5
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	const inv = "billing/invoice.created"
	exhaustFirstAttempt(t, s.backendState(t, ctx), inv)
	row := s.deadLetterEntry(t, inv, 1)

	views := make([]brokernats.State, replicas)
	for i := range views {
		views[i] = s.backendState(t, ctx)
	}
	type outcome struct {
		authorized bool
		err        error
	}
	outcomes := make([]outcome, replicas)
	attempts := make([]func(), replicas)
	for i := range attempts {
		attempts[i] = func() {
			outcomes[i].authorized, outcomes[i].err = views[i].
				AuthorizeSettlement(s.store, []dlq.Entry{row})
		}
	}
	raceAll(attempts)

	for i, result := range outcomes {
		if result.err != nil || !result.authorized {
			t.Fatalf("racing replica %d AuthorizeSettlement = (%v, %v), "+
				"want durable authorization", i, result.authorized,
				result.err)
		}
		if !views[i].SettlementAuthorized() {
			t.Fatalf("racing replica %d does not observe the authorization", i)
		}
	}
	s.requireSettlementFlag(t, true)
	s.requirePersistedRow(t, row)
	s.requireRowCount(t, 1)
}

// TestSettlementAuthorizationRequiresEvidenceOnEmptyState pins the evidence
// boundary for a delivery with no invocations: an untouched record has no
// proof that any handler or rejection path ran and must refuse authorization
// without even creating a record, while the one-time classification claim is
// enough evidence to authorize.
func TestSettlementAuthorizationRequiresEvidenceOnEmptyState(t *testing.T) {
	t.Run("fresh record", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		state := s.backendState(t, ctx)

		authorized, err := state.AuthorizeSettlement(s.store, nil)
		requireSettlementRefusal(t, authorized, err)
		if state.SettlementAuthorized() {
			t.Fatal("an untouched record reported authorization")
		}
		if keys := s.recordKeys(t); len(keys) != 0 {
			t.Fatalf("record keys = %v, want no record created", keys)
		}
	})

	t.Run("classified record", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		state := s.backendState(t, ctx)

		classified, err := state.ClaimClassification()
		if err != nil || !classified {
			t.Fatalf("ClaimClassification = (%v, %v), want the one-time claim",
				classified, err)
		}
		authorized, err := state.AuthorizeSettlement(s.store, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement after classification = (%v, %v), "+
				"want authorization", authorized, err)
		}
		s.requireSettlementFlag(t, true)

		var record struct {
			Classified bool `json:"classified"`
		}
		if err := json.Unmarshal(s.recordBytes(t), &record); err != nil {
			t.Fatalf("decode record: %v", err)
		}
		if !record.Classified {
			t.Fatal("the classification claim was lost during authorization")
		}
	})
}

// TestBackendAuthorizeSettlementEnforcesDeliveryOwnership proves the backend
// API binds authorization to its own stream, consumer, and sequence: a
// foreign or unscoped identity is refused, and the backend authorizes its own
// delivery through the same path.
func TestBackendAuthorizeSettlementEnforcesDeliveryOwnership(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	backend := s.harness.backend

	foreign := []brokernats.MessageIdentity{
		{
			Stream:     "foreign_stream",
			Consumer:   s.identity.Consumer,
			Sequence:   s.identity.Sequence,
			Generation: s.identity.Generation,
		},
		{
			Stream:     s.identity.Stream,
			Consumer:   "foreign_group",
			Sequence:   s.identity.Sequence,
			Generation: s.identity.Generation,
		},
		{
			Stream:     s.identity.Stream,
			Consumer:   s.identity.Consumer,
			Sequence:   0,
			Generation: s.identity.Generation,
		},
	}
	for _, identity := range foreign {
		_, err := backend.AuthorizeSettlement(
			ctx, brokernats.TransportMessage{Identity: identity},
			s.log, s.store, nil)
		if err == nil || !strings.Contains(err.Error(), "does not belong") {
			t.Fatalf("AuthorizeSettlement(%s) error = %v, want an ownership "+
				"refusal", identity, err)
		}
	}

	// The same names and sequence from another resource generation belong to a
	// different delivery, so they can never authorize or settle this one.
	replaced := s.identity
	replaced.Generation.StreamCreatedNanos++
	_, err := backend.AuthorizeSettlement(
		ctx, brokernats.TransportMessage{Identity: replaced}, s.log, s.store, nil)
	if !errors.Is(err, brokernats.ErrResourceReplaced) {
		t.Fatalf("AuthorizeSettlement(%s) error = %v, want ErrResourceReplaced",
			replaced, err)
	}

	unscoped := brokernats.NewInvocationState(
		ctx, s.kv, brokernats.MessageIdentity{}, s.log)
	if _, err := unscoped.AuthorizeSettlement(s.store, nil); err == nil ||
		!strings.Contains(err.Error(), "scoped delivery identity") {
		t.Fatalf("unscoped AuthorizeSettlement error = %v, want an identity "+
			"refusal", err)
	}

	const inv = "orders/confirm.run"
	state := s.backendState(t, ctx)
	claim := requireClaim(t, state, inv)
	if !state.MarkComplete(inv, claim) {
		t.Fatalf("MarkComplete(%q) refused the confirmed claim", inv)
	}
	authorized, err := backend.AuthorizeSettlement(
		ctx, brokernats.TransportMessage{Identity: s.identity},
		s.log, s.store, nil)
	if err != nil || !authorized {
		t.Fatalf("backend AuthorizeSettlement = (%v, %v), want authorization",
			authorized, err)
	}
	s.requireSettlementFlag(t, true)
}
