package nats

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/testutil"
)

func newConvergenceState(
	t *testing.T,
	store *fakeStateStore,
	identity MessageIdentity,
	snapshot invocation.MatchingEligibility,
	recorded bool,
	now time.Time,
) *invocationState {
	t.Helper()
	ctx := context.Background()
	if recorded {
		ctx = invocation.WithMatchingEligibility(ctx, snapshot)
	}
	return newInvocationStateForIdentity(
		ctx, store, identity, testutil.DiscardLogger(),
		WithClock(func() time.Time { return now }))
}

func seedConvergenceRecord(
	t *testing.T,
	store *fakeStateStore,
	identity MessageIdentity,
	invocations map[string]stateInvocation,
) {
	t.Helper()
	seedStateRecord(t, store, identity, stateRecord{
		Classified:  true,
		Invocations: invocations,
	})
}

func TestAuthorizeSettlementRetiresRemovedElapsedMarkers(t *testing.T) {
	now := settlementTestNow
	cases := map[string]stateInvocation{
		"elapsed running": {
			Attempt: 2, Token: "tok", Phase: phaseRunning,
			DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
		},
		"elapsed failed": {
			Attempt: 3, Token: "tok", Phase: phaseFailed,
			DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
		},
		"complete": {Phase: phaseComplete},
	}
	for name, marker := range cases {
		t.Run(name, func(t *testing.T) {
			identity := settlementTestIdentity(101)
			store := newFakeStateStore()
			seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
				"removed/index.run": marker,
			})
			state := newConvergenceState(t, store, identity,
				invocation.MatchingEligibility{Complete: true}, true, now)

			authorized, err := state.AuthorizeSettlement(nil, nil)
			if err != nil || !authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
			}
			record, _, exists, err := state.readRecord(t.Context())
			if err != nil || !exists {
				t.Fatalf("readRecord = (exists %v, err %v)", exists, err)
			}
			if _, ok := record.Invocations["removed/index.run"]; ok {
				t.Fatalf("retired marker still present: %+v", record.Invocations)
			}
			if !record.SettlementAuthorized {
				t.Fatal("SettlementAuthorized = false, want true")
			}
		})
	}
}

func TestAuthorizeSettlementPreservesProtectedRemovedClaim(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(102)
	store := newFakeStateStore()
	seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
		"removed/index.run": {
			Attempt: 1, Token: "tok", Phase: phaseRunning,
			DeadlineMillis: now.Add(time.Minute).UnixMilli(),
		},
	})
	state := newConvergenceState(t, store, identity,
		invocation.MatchingEligibility{Complete: true}, true, now)

	if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want refusal for a protected claim", authorized, err)
	}
	record, _, _, err := state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if _, ok := record.Invocations["removed/index.run"]; !ok {
		t.Fatal("protected removed claim marker was retired")
	}
	if record.SettlementAuthorized {
		t.Fatal("SettlementAuthorized = true, want false")
	}
}

func TestAuthorizeSettlementKeepsMatchingRetrySemantics(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(103)
	store := newFakeStateStore()
	seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
		"active/index.run": {
			Attempt: 2, Token: "tok", Phase: phaseFailed,
			DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
		},
	})
	state := newConvergenceState(t, store, identity,
		invocation.MatchingEligibility{
			Complete: true,
			Matched:  []string{"active/index.run"},
		}, true, now)

	if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want refusal for a currently matching expired marker", authorized, err)
	}
	record, _, _, err := state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if _, ok := record.Invocations["active/index.run"]; !ok {
		t.Fatal("currently matching marker was retired")
	}
}

func TestAuthorizeSettlementIncompleteSnapshotRetiresNothing(t *testing.T) {
	now := settlementTestNow
	cases := map[string]struct {
		snapshot invocation.MatchingEligibility
		recorded bool
	}{
		"unrecorded snapshot": {recorded: false},
		"incomplete snapshot": {
			snapshot: invocation.MatchingEligibility{Complete: false},
			recorded: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			identity := settlementTestIdentity(104)
			store := newFakeStateStore()
			seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
				"removed/index.run": {
					Attempt: 1, Token: "tok", Phase: phaseRunning,
					DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
				},
			})
			state := newConvergenceState(t, store, identity,
				tc.snapshot, tc.recorded, now)
			if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want refusal without a complete snapshot", authorized, err)
			}
			record, _, _, err := state.readRecord(t.Context())
			if err != nil {
				t.Fatalf("readRecord: %v", err)
			}
			if _, ok := record.Invocations["removed/index.run"]; !ok {
				t.Fatal("incomplete/unavailable snapshot retired a marker")
			}
		})
	}
}

func TestAuthorizeSettlementRefusesStaleGenerationRetirement(t *testing.T) {
	now := settlementTestNow
	elapsed := now.Add(-time.Minute).UnixMilli()

	t.Run("newer marker generation refuses older snapshot", func(t *testing.T) {
		identity := settlementTestIdentity(201)
		store := newFakeStateStore()
		seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
			"removed/index.run": {
				Attempt: 2, Token: "tok", Phase: phaseRunning,
				DeadlineMillis: elapsed, DeploymentGeneration: 2,
			},
		})
		state := newConvergenceState(t, store, identity, invocation.MatchingEligibility{
			Complete:             true,
			DeploymentGeneration: 1,
			DeploymentAttested:   true,
		}, true, now)
		if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want stale-generation refusal", authorized, err)
		}
		record, _, _, err := state.readRecord(t.Context())
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		marker, ok := record.Invocations["removed/index.run"]
		if !ok || marker.DeploymentGeneration != 2 {
			t.Fatalf("stale refusal mutated marker: %+v (present %v)", marker, ok)
		}
	})

	t.Run("older marker generation retires under newer snapshot", func(t *testing.T) {
		identity := settlementTestIdentity(203)
		store := newFakeStateStore()
		seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
			"removed/index.run": {
				Attempt: 1, Token: "tok", Phase: phaseRunning,
				DeadlineMillis: elapsed, DeploymentGeneration: 1,
			},
		})
		state := newConvergenceState(t, store, identity, invocation.MatchingEligibility{
			Complete:             true,
			DeploymentGeneration: 2,
			DeploymentAttested:   true,
		}, true, now)
		authorized, err := state.AuthorizeSettlement(nil, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
		}
		record, _, _, err := state.readRecord(t.Context())
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if _, ok := record.Invocations["removed/index.run"]; ok {
			t.Fatal("older-generation marker was not retired")
		}
	})

	t.Run("unattested snapshot retires nothing", func(t *testing.T) {
		identity := settlementTestIdentity(204)
		store := newFakeStateStore()
		seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
			"removed/index.run": {
				Attempt: 1, Token: "tok", Phase: phaseRunning,
				DeadlineMillis: elapsed, DeploymentGeneration: 2,
			},
		})
		state := newConvergenceState(t, store, identity, invocation.MatchingEligibility{
			Complete:             true,
			DeploymentGeneration: 2,
			DeploymentAttested:   false,
		}, true, now)
		if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want refusal without attestation", authorized, err)
		}
		record, _, _, err := state.readRecord(t.Context())
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if _, ok := record.Invocations["removed/index.run"]; !ok {
			t.Fatal("unattested snapshot retired marker")
		}
	})
}

func TestAuthorizeSettlementFencesSharedDesiredGeneration(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(207)
	snapshot := invocation.MatchingEligibility{
		Complete:             true,
		DeploymentEnabled:    true,
		DeploymentGeneration: 2,
		DeploymentAttested:   true,
	}

	t.Run("publication advanced before authorization refuses retirement", func(t *testing.T) {
		store := newFakeStateStore()
		seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
			"removed/index.run": {
				Attempt: 2, Token: "tok", Phase: phaseRunning,
				DeadlineMillis:       now.Add(-time.Minute).UnixMilli(),
				DeploymentGeneration: 1,
			},
		})
		beforeRevision := stateRevision(store, identity)
		var fenceCalls, commits int
		ctx := invocation.WithMatchingEligibility(context.Background(), snapshot)
		ctx = withSettlementFence(ctx, func(
			_ context.Context, generation int64, commit func() error,
		) (bool, error) {
			fenceCalls++
			if generation != 2 {
				t.Fatalf("fence generation = %d, want 2", generation)
			}
			// Shared desired advanced to generation 3 before settlement.
			if generation == 2 {
				return false, nil
			}
			commits++
			return true, commit()
		})
		state := newInvocationStateForIdentity(
			ctx, store, identity, testutil.DiscardLogger(),
			WithClock(func() time.Time { return now }))
		authorized, err := state.AuthorizeSettlement(nil, nil)
		if err != nil || authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want pending refusal", authorized, err)
		}
		if fenceCalls != 1 || commits != 0 {
			t.Fatalf("fence calls/commits = %d/%d, want 1/0", fenceCalls, commits)
		}
		if got := stateRevision(store, identity); got != beforeRevision {
			t.Fatalf("revision = %d, want unchanged %d", got, beforeRevision)
		}
		record, _, _, err := state.readRecord(t.Context())
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if marker, ok := record.Invocations["removed/index.run"]; !ok ||
			marker.DeploymentGeneration != 1 {
			t.Fatalf("marker mutated despite superseded fence: %+v (present %v)", marker, ok)
		}
	})

	t.Run("current shared desired commits authorization", func(t *testing.T) {
		store := newFakeStateStore()
		seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
			"removed/index.run": {
				Attempt: 2, Token: "tok", Phase: phaseRunning,
				DeadlineMillis:       now.Add(-time.Minute).UnixMilli(),
				DeploymentGeneration: 1,
			},
		})
		var commits int
		ctx := invocation.WithMatchingEligibility(context.Background(), snapshot)
		ctx = withSettlementFence(ctx, func(
			_ context.Context, generation int64, commit func() error,
		) (bool, error) {
			if generation != 2 {
				t.Fatalf("fence generation = %d, want 2", generation)
			}
			commits++
			return true, commit()
		})
		state := newInvocationStateForIdentity(
			ctx, store, identity, testutil.DiscardLogger(),
			WithClock(func() time.Time { return now }))
		authorized, err := state.AuthorizeSettlement(nil, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
		}
		if commits != 1 {
			t.Fatalf("fence commits = %d, want 1", commits)
		}
		record, _, _, err := state.readRecord(t.Context())
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if _, ok := record.Invocations["removed/index.run"]; ok {
			t.Fatal("marker was not retired under matching desired generation")
		}
	})

	t.Run("fence error leaves marker pending", func(t *testing.T) {
		store := newFakeStateStore()
		seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
			"removed/index.run": {
				Attempt: 1, Token: "tok", Phase: phaseRunning,
				DeadlineMillis:       now.Add(-time.Minute).UnixMilli(),
				DeploymentGeneration: 1,
			},
		})
		beforeRevision := stateRevision(store, identity)
		fenceErr := errors.New("desired lock unavailable")
		ctx := invocation.WithMatchingEligibility(context.Background(), snapshot)
		ctx = withSettlementFence(ctx, func(
			context.Context, int64, func() error,
		) (bool, error) {
			return false, fenceErr
		})
		state := newInvocationStateForIdentity(
			ctx, store, identity, testutil.DiscardLogger(),
			WithClock(func() time.Time { return now }))
		authorized, err := state.AuthorizeSettlement(nil, nil)
		if authorized || !errors.Is(err, fenceErr) {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want fence error", authorized, err)
		}
		if got := stateRevision(store, identity); got != beforeRevision {
			t.Fatalf("revision = %d, want unchanged %d", got, beforeRevision)
		}
		record, _, _, err := state.readRecord(t.Context())
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if _, ok := record.Invocations["removed/index.run"]; !ok {
			t.Fatal("fence error retired marker")
		}
	})
}

// A standalone-recorded snapshot (no deployment participation, generation 0)
// must authorize directly: the configured fence is never consulted, because
// only deployed or generation-bearing snapshots carry a shared desired
// generation to verify.
func TestAuthorizeSettlementStandaloneSnapshotSkipsFence(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(208)
	store := newFakeStateStore()
	seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
		"removed/index.run": {
			Attempt: 2, Token: "tok", Phase: phaseRunning,
			DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
		},
	})
	var fenceCalls int
	ctx := invocation.WithMatchingEligibility(context.Background(),
		invocation.MatchingEligibility{Complete: true})
	ctx = withSettlementFence(ctx, func(
		context.Context, int64, func() error,
	) (bool, error) {
		fenceCalls++
		return false, errors.New("fence must not run for a standalone snapshot")
	})
	state := newInvocationStateForIdentity(
		ctx, store, identity, testutil.DiscardLogger(),
		WithClock(func() time.Time { return now }))

	authorized, err := state.AuthorizeSettlement(nil, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
	}
	if fenceCalls != 0 {
		t.Fatalf("fence calls = %d, want 0 for a standalone snapshot", fenceCalls)
	}
	record, _, _, err := state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if _, ok := record.Invocations["removed/index.run"]; ok {
		t.Fatal("unmatched elapsed marker was not retired")
	}
	if !record.SettlementAuthorized {
		t.Fatal("SettlementAuthorized = false, want true committed outside the fence")
	}
}

func TestAuthorizeSettlementStaleSnapshotCannotRetireNewerClaim(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(206)
	store := newFakeStateStore()
	claimState := newConvergenceState(t, store, identity, invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 2,
		DeploymentAttested:   true,
	}, true, now)
	started, _, _, err := claimState.TryStart("removed/index.run", 0)
	if err != nil || !started {
		t.Fatalf("TryStart = (%v, %v), want started", started, err)
	}
	before, _, _, err := claimState.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if got := before.Invocations["removed/index.run"].DeploymentGeneration; got != 2 {
		t.Fatalf("claim generation = %d, want 2", got)
	}

	staleState := newConvergenceState(t, store, identity, invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 1,
		DeploymentAttested:   true,
	}, true, now.Add(time.Second))
	if authorized, err := staleState.AuthorizeSettlement(nil, nil); err == nil || authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want stale-generation refusal", authorized, err)
	}
	after, _, _, err := staleState.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord after refusal: %v", err)
	}
	marker, ok := after.Invocations["removed/index.run"]
	if !ok || marker.DeploymentGeneration != 2 || marker.Phase != phaseRunning {
		t.Fatalf("stale refusal mutated newer claim: %+v (present %v)", marker, ok)
	}
}

func TestTryStartRecordsDeploymentGeneration(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(205)
	store := newFakeStateStore()
	state := newConvergenceState(t, store, identity, invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 3,
		DeploymentAttested:   true,
	}, true, now)

	started, claim, _, err := state.TryStart("fn/index.run", time.Minute)
	if err != nil || !started {
		t.Fatalf("TryStart = (%v, %v), want started", started, err)
	}
	record, _, _, err := state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if got := record.Invocations["fn/index.run"].DeploymentGeneration; got != 3 {
		t.Fatalf("running marker generation = %d, want 3", got)
	}
	if !state.MarkComplete("fn/index.run", claim) {
		t.Fatal("MarkComplete = false, want true")
	}
	record, _, _, err = state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if got := record.Invocations["fn/index.run"].DeploymentGeneration; got != 3 {
		t.Fatalf("complete marker generation = %d, want 3", got)
	}
}

func TestCoordinatedZeroGenerationFailsClosedForExistingMarker(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(206)
	store := newFakeStateStore()
	seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
		"fn/index.run": {
			Attempt: 1, Phase: phaseComplete, DeploymentGeneration: 0,
		},
	})
	state := newConvergenceState(t, store, identity, invocation.MatchingEligibility{
		Complete:          true,
		DeploymentEnabled: true,
	}, true, now)

	if state.IsComplete("fn/index.run") {
		t.Fatal("generation-0 marker was readable in coordinated mode")
	}
	if started, _, _, err := state.TryStart("fn/index.run", time.Minute); err == nil || started {
		t.Fatalf("TryStart = (%v, %v), want coordinated-generation refusal", started, err)
	}
	record, _, _, err := state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	marker, ok := record.Invocations["fn/index.run"]
	if !ok || marker.Phase != phaseComplete || marker.DeploymentGeneration != 0 {
		t.Fatalf("invalid marker was changed: %+v (present %v)", marker, ok)
	}
	if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want coordinated-generation refusal", authorized, err)
	}
	record, _, _, err = state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord after settlement refusal: %v", err)
	}
	marker, ok = record.Invocations["fn/index.run"]
	if !ok || marker.Phase != phaseComplete || marker.DeploymentGeneration != 0 {
		t.Fatalf("settlement refusal changed marker: %+v (present %v)", marker, ok)
	}
}

func TestAuthorizeSettlementRefusesUnclassifiedAfterRetirement(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(106)
	store := newFakeStateStore()
	seedStateRecord(t, store, identity, stateRecord{
		Invocations: map[string]stateInvocation{
			"removed/index.run": {Phase: phaseComplete},
		},
	})
	state := newConvergenceState(t, store, identity,
		invocation.MatchingEligibility{Complete: true}, true, now)

	if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want refusal with no classification evidence left", authorized, err)
	}
	record, _, _, err := state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if _, ok := record.Invocations["removed/index.run"]; !ok {
		t.Fatal("refused authorization mutated the removed marker")
	}
}

func TestAuthorizeSettlementKeepsExhaustedObligationThenRetiresSibling(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(105)
	store := newFakeStateStore()
	seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
		"removed-exhausted/index.run": {
			Attempt: 3, Token: "tok", Phase: phaseExhausted,
		},
		"removed-elapsed/index.run": {
			Attempt: 1, Token: "tok", Phase: phaseRunning,
			DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
		},
	})
	state := newConvergenceState(t, store, identity,
		invocation.MatchingEligibility{Complete: true}, true, now)

	authorized, err := state.AuthorizeSettlement(nil, nil)
	uncovered, ok := asUncoveredExhaustions(err)
	if authorized || !ok || len(uncovered) != 1 ||
		uncovered[0].Invocation() != "removed-exhausted/index.run" ||
		uncovered[0].Attempts != 3 {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want uncovered attempt-3 obligation", authorized, err)
	}
	// The atomic refusal must not retire the sibling marker either.
	record, _, _, err := state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if _, ok := record.Invocations["removed-elapsed/index.run"]; !ok {
		t.Fatal("refusal retired an unrelated removed marker")
	}

	entry := settlementEntry(identity, "removed-exhausted/index.run", 3)
	authorized, err = state.AuthorizeSettlement(newTestDLQStore(), []dlq.Entry{entry})
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement with covering row = (%v, %v), want true", authorized, err)
	}
	record, _, _, err = state.readRecord(t.Context())
	if err != nil {
		t.Fatalf("readRecord: %v", err)
	}
	if _, ok := record.Invocations["removed-elapsed/index.run"]; ok {
		t.Fatal("elapsed removed sibling was not retired after authorization")
	}
	if _, ok := record.Invocations["removed-exhausted/index.run"]; !ok {
		t.Fatal("exhausted marker was retired instead of retained as obligation evidence")
	}
}

// TestAuthorizeSettlementRetiresOnlyUnmatchedMarkers proves retirement is
// selective in one authorization: the elapsed removed marker is retired while
// the still-matched invocation's marker is preserved verbatim.
func TestAuthorizeSettlementRetiresOnlyUnmatchedMarkers(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(107)
	store := newFakeStateStore()
	seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
		"active/index.run": {Attempt: 1, Token: "tok", Phase: phaseComplete},
		"removed/index.run": {
			Attempt: 2, Token: "tok", Phase: phaseRunning,
			DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
		},
	})
	state := newConvergenceState(t, store, identity,
		invocation.MatchingEligibility{
			Complete: true,
			Matched:  []string{"active/index.run"},
		}, true, now)

	authorized, err := state.AuthorizeSettlement(nil, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
	}
	record, _, exists, err := state.readRecord(t.Context())
	if err != nil || !exists {
		t.Fatalf("readRecord = (exists %v, err %v)", exists, err)
	}
	if marker, ok := record.Invocations["active/index.run"]; !ok ||
		marker.Phase != phaseComplete {
		t.Fatalf("matched marker = %+v, want the complete marker preserved",
			record.Invocations["active/index.run"])
	}
	if _, ok := record.Invocations["removed/index.run"]; ok {
		t.Fatalf("unmatched elapsed marker still present: %+v", record.Invocations)
	}
	if !record.SettlementAuthorized {
		t.Fatal("SettlementAuthorized = false, want true")
	}
}

// TestAuthorizeSettlementNeverRetiresNonCanonicalMarkers pins that only
// canonical "<app>/<handler>" identities may be converged: a non-canonical
// elapsed marker keeps refusing authorization (it can never be proven
// removable) and a non-canonical complete marker survives authorization.
func TestAuthorizeSettlementNeverRetiresNonCanonicalMarkers(t *testing.T) {
	now := settlementTestNow

	t.Run("elapsed running marker refuses", func(t *testing.T) {
		identity := settlementTestIdentity(108)
		store := newFakeStateStore()
		seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
			"removed": {
				Attempt: 1, Token: "tok", Phase: phaseRunning,
				DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
			},
		})
		state := newConvergenceState(t, store, identity,
			invocation.MatchingEligibility{Complete: true}, true, now)

		if authorized, err := state.AuthorizeSettlement(nil, nil); err == nil || authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want refusal for a "+
				"non-canonical elapsed marker", authorized, err)
		}
		record, _, _, err := state.readRecord(t.Context())
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if _, ok := record.Invocations["removed"]; !ok {
			t.Fatal("non-canonical marker was retired")
		}
		if record.SettlementAuthorized {
			t.Fatal("SettlementAuthorized = true, want false")
		}
	})

	t.Run("complete marker survives authorization", func(t *testing.T) {
		identity := settlementTestIdentity(109)
		store := newFakeStateStore()
		seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
			"__reserved/index.run": {Phase: phaseComplete},
		})
		state := newConvergenceState(t, store, identity,
			invocation.MatchingEligibility{Complete: true}, true, now)

		authorized, err := state.AuthorizeSettlement(nil, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want true", authorized, err)
		}
		record, _, _, err := state.readRecord(t.Context())
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if _, ok := record.Invocations["__reserved/index.run"]; !ok {
			t.Fatal("non-canonical complete marker was retired")
		}
	})
}

// TestAuthorizeSettlementMalformedMarkerRefusesDespiteCompleteSnapshot pins
// that a complete snapshot never excuses corrupt durable state: an unknown
// marker phase refuses authorization and the stored record stays
// byte-identical, so retirement can never launder corruption into success.
func TestAuthorizeSettlementMalformedMarkerRefusesDespiteCompleteSnapshot(t *testing.T) {
	now := settlementTestNow
	identity := settlementTestIdentity(110)
	store := newFakeStateStore()
	seedConvergenceRecord(t, store, identity, map[string]stateInvocation{
		"removed/index.run": {
			Attempt: 1, Token: "tok", Phase: statePhase("bogus"),
			DeadlineMillis: now.Add(-time.Minute).UnixMilli(),
		},
	})
	state := newConvergenceState(t, store, identity,
		invocation.MatchingEligibility{Complete: true}, true, now)

	before, _, err := store.get(t.Context(), state.key)
	if err != nil {
		t.Fatalf("seeded record read: %v", err)
	}
	authorized, err := state.AuthorizeSettlement(nil, nil)
	if err == nil || authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want a corrupt-state refusal",
			authorized, err)
	}
	after, _, err := store.get(t.Context(), state.key)
	if err != nil {
		t.Fatalf("record read after refusal: %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("refused authorization rewrote the corrupt record:\nbefore %s\nafter  %s",
			before, after)
	}
	if !strings.Contains(string(after), "bogus") {
		t.Fatalf("malformed marker missing from record: %s", after)
	}
}
