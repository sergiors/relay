//go:build integration && nats

// Real-broker regression for removed-invocation convergence at the NATS
// settlement-authorization boundary: a complete matching snapshot recorded on
// the delivery context retires elapsed running markers for invocations no
// longer matched inside the same KV revision CAS that records authorization,
// while still-matched markers survive, protected claims and absent/incomplete
// snapshots refuse without rewriting the record, and racing authorizations
// converge exactly once. Scenario markers are claimed through the production
// state transitions over a fixture clock, so claim deadlines expire without
// sleeping. REQUIRES JetStream at TEST_NATS_URI; failing rather than skipping
// when it is absent.
package nats_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	brokernats "relay/internal/broker/nats"
	"relay/internal/invocation"
)

const removedInvocation = "orders/removed.run"

// removedStateScope pairs one delivery's durable invocation-state record with
// the settlement-scope assertions, with no PostgreSQL dependency: these
// scenarios settle with no dead-letter rows, so the dead-letter store is nil.
func newRemovedStateScope(t *testing.T) *settlementScope {
	t.Helper()
	return &settlementScope{stateScope: newStateScope(t)}
}

// claimRemoved starts the removed invocation's attempt-1 running marker under
// the fixture clock and claims the delivery classification the empty record
// needs before authorization, mirroring the production coordinator.
func claimRemoved(
	t *testing.T, state brokernats.State, clock *fixtureClock,
) {
	t.Helper()
	requireClaim(t, state, removedInvocation)
	if _, err := state.ClaimClassification(); err != nil {
		t.Fatalf("ClaimClassification: %v", err)
	}
	clock.Advance(resilienceHorizon + time.Second)
}

func TestIntegrationRemovedConvergenceRetiresElapsedMarker(t *testing.T) {
	s := newRemovedStateScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	clock := newFixtureClock()
	state := s.clockedState(invocation.WithMatchingEligibility(ctx,
		invocation.MatchingEligibility{Complete: true}), clock)
	claimRemoved(t, state, clock)

	authorized, err := state.AuthorizeSettlement(nil, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization that "+
			"retires the elapsed removed marker", authorized, err)
	}
	s.requireSettlementFlag(t, true)
	if bytes := s.recordBytes(t); strings.Contains(string(bytes), removedInvocation) {
		t.Fatalf("elapsed removed marker still durable: %s", bytes)
	}
}

func TestIntegrationRemovedConvergenceRetiresOnlyUnmatchedMarkers(t *testing.T) {
	const matched = "orders/active.run"
	s := newRemovedStateScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	clock := newFixtureClock()
	state := s.clockedState(invocation.WithMatchingEligibility(ctx,
		invocation.MatchingEligibility{
			Complete: true,
			Matched:  []string{matched},
		}), clock)

	matchedClaim := requireClaim(t, state, matched)
	if !state.MarkComplete(matched, matchedClaim) {
		t.Fatalf("MarkComplete(%q) refused the confirmed claim", matched)
	}
	claimRemoved(t, state, clock)

	authorized, err := state.AuthorizeSettlement(nil, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization",
			authorized, err)
	}
	s.requireSettlementFlag(t, true)
	bytes := s.recordBytes(t)
	if !strings.Contains(string(bytes), matched) {
		t.Fatalf("still-matched marker missing after retirement: %s", bytes)
	}
	if strings.Contains(string(bytes), removedInvocation) {
		t.Fatalf("unmatched elapsed marker still durable: %s", bytes)
	}
}

func TestIntegrationRemovedConvergencePreservesProtectedClaim(t *testing.T) {
	s := newRemovedStateScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	clock := newFixtureClock()
	state := s.clockedState(invocation.WithMatchingEligibility(ctx,
		invocation.MatchingEligibility{Complete: true}), clock)
	requireClaim(t, state, removedInvocation)
	if _, err := state.ClaimClassification(); err != nil {
		t.Fatalf("ClaimClassification: %v", err)
	}
	before := s.recordBytes(t)

	authorized, err := state.AuthorizeSettlement(nil, nil)
	requireSettlementRefusal(t, authorized, err)
	s.requireSettlementFlag(t, false)
	if got := s.recordBytes(t); string(got) != string(before) {
		t.Fatal("a refused authorization rewrote the record")
	}
}

func TestIntegrationRemovedConvergenceSnapshotGatesRetirement(t *testing.T) {
	cases := map[string]*invocation.MatchingEligibility{
		"absent snapshot":     nil,
		"incomplete snapshot": {Complete: false},
	}
	for name, snapshot := range cases {
		t.Run(name, func(t *testing.T) {
			s := newRemovedStateScope(t)
			ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
			defer cancel()
			if snapshot != nil {
				ctx = invocation.WithMatchingEligibility(ctx, *snapshot)
			}
			clock := newFixtureClock()
			state := s.clockedState(ctx, clock)
			claimRemoved(t, state, clock)
			before := s.recordBytes(t)

			authorized, err := state.AuthorizeSettlement(nil, nil)
			requireSettlementRefusal(t, authorized, err)
			s.requireSettlementFlag(t, false)
			if got := s.recordBytes(t); string(got) != string(before) {
				t.Fatal("a refused authorization rewrote the record")
			}
		})
	}
}

// TestIntegrationRemovedConvergenceRacingAuthorizations pins the contention
// contract: two replicas may authorize the same delivery with the retirement
// snapshot concurrently; both observe durable authorization, the CAS revalidation
// retires the marker exactly once, and the record stays consistent.
func TestIntegrationRemovedConvergenceRacingAuthorizations(t *testing.T) {
	s := newRemovedStateScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	clock := newFixtureClock()
	scoped := invocation.WithMatchingEligibility(ctx,
		invocation.MatchingEligibility{Complete: true})
	replicas := []brokernats.State{
		s.clockedState(scoped, clock),
		s.clockedState(scoped, clock),
	}
	claimRemoved(t, replicas[0], clock)

	start := make(chan struct{})
	authorized := make([]bool, len(replicas))
	errs := make([]error, len(replicas))
	var wg sync.WaitGroup
	for i, replica := range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			authorized[i], errs[i] = replica.AuthorizeSettlement(nil, nil)
		}()
	}
	close(start)
	wg.Wait()

	for i := range replicas {
		if errs[i] != nil || !authorized[i] {
			t.Fatalf("racing authorization %d = (%v, %v), want true",
				i, authorized[i], errs[i])
		}
	}
	s.requireSettlementFlag(t, true)
	if bytes := s.recordBytes(t); strings.Contains(string(bytes), removedInvocation) {
		t.Fatalf("elapsed removed marker still durable: %s", bytes)
	}
}
