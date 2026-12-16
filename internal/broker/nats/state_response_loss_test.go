package nats

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"relay/internal/invocation"
	"relay/internal/testutil"
)

// The tests in this file are APPLICATION-LEVEL fault injection: the test store
// commits each write durably and only then returns an error, simulating a lost
// response after a successful stateStore write. They do NOT simulate actual
// network failure or any transport fault — they pin the caller-visible
// ambiguity of a committed write whose response never arrived.

// errSimulatedResponseLoss is the ambiguous error a caller observes when the
// write committed but the response was dropped.
var errSimulatedResponseLoss = errors.New(
	"simulated response loss: write committed but the response was dropped")

// lostResponseStore wraps a stateStore with one-shot response-loss injection:
// the first write forwards to the inner store (committing it), then reports
// errSimulatedResponseLoss instead of the committed revision. Reads and later
// writes pass through unchanged.
type lostResponseStore struct {
	inner *fakeStateStore

	mu       sync.Mutex
	injected bool
}

func (s *lostResponseStore) get(
	ctx context.Context, key string,
) ([]byte, uint64, error) {
	return s.inner.get(ctx, key)
}

func (s *lostResponseStore) create(
	ctx context.Context, key string, value []byte,
) (uint64, error) {
	revision, err := s.inner.create(ctx, key, value)
	if err != nil {
		return 0, err
	}
	if s.dropResponseOnce() {
		return 0, errSimulatedResponseLoss
	}
	return revision, nil
}

func (s *lostResponseStore) update(
	ctx context.Context, key string, value []byte, revision uint64,
) (uint64, error) {
	next, err := s.inner.update(ctx, key, value, revision)
	if err != nil {
		return 0, err
	}
	if s.dropResponseOnce() {
		return 0, errSimulatedResponseLoss
	}
	return next, nil
}

func (s *lostResponseStore) dropResponseOnce() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.injected {
		return false
	}
	s.injected = true
	return true
}

// responseLossClock is a frozen clock: deadline arithmetic stays exact, so the
// protective wait asserted below is deterministic without sleeping.
func responseLossClock() func() time.Time {
	fixed := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	return func() time.Time { return fixed }
}

// TestSimulatedResponseLossTryStartCommitStaysProtective injects a lost
// response on TryStart's create: the claim commits to the store, the response
// is dropped, and the call must report an UNKNOWN outcome — false, a zero
// claim, and an error — so the caller leaves the message pending without
// executing. The committed active claim must keep protecting the invocation:
// a next view observes the wait, is refused at attempt 1, and never allocates
// attempt 2.
func TestSimulatedResponseLossTryStartCommitStaysProtective(t *testing.T) {
	const (
		invocationID = "app/run"
		protection   = 30 * time.Second
	)
	store := &lostResponseStore{inner: newFakeStateStore()}
	key := invocationStateKey(MessageIdentity{
		Stream: "events", Consumer: "relay", Sequence: 1,
	})
	clock := responseLossClock()

	state := newInvocationState(
		t.Context(), store, key, testutil.DiscardLogger(), WithClock(clock))

	started, claim, wait, err := state.TryStart(invocationID, protection)
	if !errors.Is(err, errSimulatedResponseLoss) {
		t.Fatalf("TryStart error = %v, want the simulated response loss", err)
	}
	if started || claim != (invocation.Claim{}) || wait != 0 {
		t.Fatalf(
			"TryStart = (started %v, claim %+v, wait %s), want an unknown "+
				"outcome reported as (false, zero claim, 0s)",
			started, claim, wait)
	}
	if state.IsComplete(invocationID) || state.IsTerminal(invocationID) {
		t.Fatal("the ambiguous claim resolved instead of staying pending")
	}

	next := newInvocationState(
		t.Context(), store, key, testutil.DiscardLogger(), WithClock(clock))
	started, refused, wait, err := next.TryStart(invocationID, protection)
	if err != nil {
		t.Fatalf("next-view TryStart: %v", err)
	}
	if started {
		t.Fatal("the committed claim did not protect the invocation")
	}
	if refused.Attempt != 1 {
		t.Errorf("refused attempt = %d, want the committed attempt 1",
			refused.Attempt)
	}
	if wait != protection {
		t.Errorf("wait = %s, want the committed claim's full horizon %s",
			wait, protection)
	}
	if next.IsComplete(invocationID) || next.IsTerminal(invocationID) {
		t.Error("a refused retry terminalized the invocation")
	}
}

// TestSimulatedResponseLossMarkCompleteCommitBecomesTerminal injects a lost
// response on MarkComplete's update: the terminal write commits, the response
// is dropped, and MarkComplete must report false — the caller leaves the
// message pending instead of ACKing an unconfirmed completion. A later read
// must observe the committed terminal state, and a redelivery must be refused
// as terminal rather than re-claimed.
func TestSimulatedResponseLossMarkCompleteCommitBecomesTerminal(t *testing.T) {
	const (
		invocationID = "app/run"
		protection   = 30 * time.Second
	)
	seed := newFakeStateStore()
	key := invocationStateKey(MessageIdentity{
		Stream: "events", Consumer: "relay", Sequence: 1,
	})
	clock := responseLossClock()

	claimer := newInvocationState(
		t.Context(), seed, key, testutil.DiscardLogger(), WithClock(clock))
	started, claim, wait, err := claimer.TryStart(invocationID, protection)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" ||
		wait != 0 {
		t.Fatalf(
			"seed TryStart = (started %v, attempt %d, token %q, wait %s, err %v)",
			started, claim.Attempt, claim.Token, wait, err)
	}

	faulted := &lostResponseStore{inner: seed}
	completing := newInvocationState(
		t.Context(), faulted, key, testutil.DiscardLogger(), WithClock(clock))
	if completing.MarkComplete(invocationID, claim) {
		t.Fatal("MarkComplete confirmed a completion whose response was lost")
	}

	later := newInvocationState(
		t.Context(), seed, key, testutil.DiscardLogger(), WithClock(clock))
	if !later.IsComplete(invocationID) {
		t.Error("the committed completion was not observed by a later read")
	}
	if !later.IsTerminal(invocationID) {
		t.Error("the committed completion does not read terminal")
	}
	started, refused, wait, err := later.TryStart(invocationID, protection)
	if err != nil {
		t.Fatalf("redelivery TryStart: %v", err)
	}
	if started || refused.Attempt != 0 || wait != 0 {
		t.Fatalf(
			"redelivery TryStart = (started %v, attempt %d, wait %s), want "+
				"(false, 0, 0s): the committed completion is terminal",
			started, refused.Attempt, wait)
	}
}
