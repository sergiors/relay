//go:build !integration && !e2e

package redis

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	broker "relay/internal/broker"
	"relay/internal/invocation"
)

func convergenceConsumer(store invocationStateStore) *Consumer {
	return newConsumer(ConsumerConfig{
		Stream: "s", Group: "g", Consumer: "c",
		Log:      slog.New(slog.DiscardHandler),
		DLQStore: &fakeDLQStore{},
	}, store)
}

const (
	convRemoved = "removed/index.run"
	convActive  = "active/index.run"
	convExhaust = "removed-exhausted/index.run"
	convSibling = "removed-elapsed/index.run"
)

func convergenceContext(
	snapshot invocation.MatchingEligibility,
	now time.Time,
) context.Context {
	return withAckEligibility(context.Background(), snapshot, now)
}

func requireConvergenceSettled(t *testing.T, c *Consumer, ctx context.Context, store *fakeInvocationStore) terminalAckResult {
	t.Helper()
	res, err := c.ackDeliveryWithCoverage(
		ctx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if !res.Settled || !res.Removed || !res.Retained {
		t.Fatalf("result = %+v, want settled+removed+retained", res)
	}
	if !store.terminalRetained() {
		t.Fatal("hash was not terminal-retained")
	}
	return res
}

func TestRemovedInvocationConvergenceRetiresElapsedMarkers(t *testing.T) {
	now := time.Now()
	cases := map[string]string{
		"elapsed running": "running:" + formatMillis(now.Add(-time.Minute)) + ":2:feedfacefeedfacefeedfacefeedface",
		"elapsed backoff": "next_attempt_at:" + formatMillis(now.Add(-time.Minute)) + ":3:feedfacefeedfacefeedfacefeedface",
		"complete":        "ok",
	}
	for name, marker := range cases {
		t.Run(name, func(t *testing.T) {
			store := newFakeInvocationStore(map[string]string{convRemoved: marker})
			c := convergenceConsumer(store)
			ctx := convergenceContext(invocation.MatchingEligibility{Complete: true}, now)
			requireConvergenceSettled(t, c, ctx, store)
			if _, ok := store.fields[convRemoved]; ok {
				t.Fatalf("retired marker still present: %q", store.fields[convRemoved])
			}
		})
	}
}

func TestRemovedInvocationConvergencePreservesProtectedClaim(t *testing.T) {
	now := time.Now()
	marker := "running:" + formatMillis(now.Add(time.Minute)) + ":2:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{convRemoved: marker})
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{Complete: true}, now)

	res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUnresolvedState ||
		res.RefusalCode != "unresolved_invocation" || res.RefusalField != convRemoved {
		t.Fatalf("result = %+v, want unresolved_invocation refusal", res)
	}
	if store.fields[convRemoved] != marker {
		t.Fatalf("protected marker = %q, want preserved verbatim", store.fields[convRemoved])
	}
}

func TestRemovedInvocationConvergenceKeepsMatchingRetrySemantics(t *testing.T) {
	now := time.Now()
	marker := "next_attempt_at:" + formatMillis(now.Add(-time.Minute)) + ":3:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{convActive: marker})
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{
		Complete: true,
		Matched:  []string{convActive},
	}, now)

	res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUnresolvedState ||
		res.RefusalCode != "unresolved_invocation" {
		t.Fatalf("result = %+v, want unresolved_invocation refusal for a currently matching marker", res)
	}
	if store.fields[convActive] != marker {
		t.Fatalf("matching marker = %q, want preserved verbatim", store.fields[convActive])
	}
}

func TestRemovedInvocationConvergenceIncompleteSnapshotRetiresNothing(t *testing.T) {
	now := time.Now()
	marker := "running:" + formatMillis(now.Add(-time.Minute)) + ":1:feedfacefeedfacefeedfacefeedface"
	cases := map[string]context.Context{
		"incomplete": convergenceContext(invocation.MatchingEligibility{Complete: false}, now),
		"unrecorded": context.Background(),
	}
	for name, ctx := range cases {
		t.Run(name, func(t *testing.T) {
			store := newFakeInvocationStore(map[string]string{convRemoved: marker})
			c := convergenceConsumer(store)
			res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
			if err != nil {
				t.Fatalf("ackDeliveryWithCoverage: %v", err)
			}
			if res.Settled || res.Disposition != dispositionUnresolvedState {
				t.Fatalf("result = %+v, want unresolved refusal without a complete snapshot", res)
			}
			if store.fields[convRemoved] != marker {
				t.Fatalf("marker = %q, want preserved verbatim", store.fields[convRemoved])
			}
		})
	}
}

func TestRemovedInvocationConvergencePreservesExhaustedObligation(t *testing.T) {
	now := time.Now()
	exhausted := "exhausted:3:feedfacefeedfacefeedfacefeedface"
	elapsed := "running:" + formatMillis(now.Add(-time.Minute)) + ":1:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{
		convExhaust: exhausted,
		convSibling: elapsed,
	})
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{Complete: true}, now)

	res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUncoveredExhaustions ||
		len(res.UncoveredExhaustions) != 1 ||
		res.UncoveredExhaustions[0].Invocation() != convExhaust ||
		res.UncoveredExhaustions[0].Attempts != 3 {
		t.Fatalf("result = %+v, want uncovered attempt-3 obligation only", res)
	}
	if store.fields[convExhaust] != exhausted || store.fields[convSibling] != elapsed {
		t.Fatalf("refusal mutated markers: %+v", store.fields)
	}

	ctx = withAckCoverage(ctx, []ackCoveredInvocation{{invocation: convExhaust, attempt: 3}})
	requireConvergenceSettled(t, c, ctx, store)
	if store.fields[convExhaust] != exhausted {
		t.Fatalf("exhausted marker = %q, want retained as obligation evidence", store.fields[convExhaust])
	}
	if _, ok := store.fields[convSibling]; ok {
		t.Fatal("removed elapsed sibling was not retired after covering the exhausted obligation")
	}
}

// TestRemovedInvocationConvergenceRetiresOnlyUnmatchedMarkers proves
// retirement is selective within one settlement: the still-matched invocation
// keeps its complete marker while the unmatched elapsed sibling converges away.
func TestRemovedInvocationConvergenceRetiresOnlyUnmatchedMarkers(t *testing.T) {
	now := time.Now()
	elapsed := "running:" + formatMillis(now.Add(-time.Minute)) + ":1:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{
		convActive:  "ok",
		convRemoved: elapsed,
	})
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{
		Complete: true,
		Matched:  []string{convActive},
	}, now)

	requireConvergenceSettled(t, c, ctx, store)
	if store.fields[convActive] != "ok" {
		t.Fatalf("matched complete marker = %q, want retained verbatim",
			store.fields[convActive])
	}
	if _, ok := store.fields[convRemoved]; ok {
		t.Fatalf("unmatched elapsed marker still present: %q",
			store.fields[convRemoved])
	}
}

func TestRemovedInvocationConvergenceKeepsMalformedStateRefused(t *testing.T) {
	now := time.Now()
	marker := "not-a-canonical-marker"
	store := newFakeInvocationStore(map[string]string{convRemoved: marker})
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{Complete: true}, now)

	res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUnresolvedState ||
		res.RefusalCode != "malformed_invocation" {
		t.Fatalf("result = %+v, want malformed_invocation refusal", res)
	}
	if store.fields[convRemoved] != marker {
		t.Fatalf("malformed marker = %q, want preserved", store.fields[convRemoved])
	}
	if strings.HasPrefix(res.RefusalField, "feedface") {
		t.Fatalf("refusal leaked a token field %q", res.RefusalField)
	}
}

func TestRemovedInvocationConvergenceRefusesNewerMarkerGeneration(t *testing.T) {
	now := time.Now()
	marker := "running:" + formatMillis(now.Add(-time.Minute)) + ":2:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{convRemoved: marker})
	store.generations[convRemoved] = 2
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 1,
		DeploymentAttested:   true,
	}, now)

	res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUnresolvedState ||
		res.RefusalCode != "newer_invocation_generation" || res.RefusalField != convRemoved {
		t.Fatalf("result = %+v, want newer_invocation_generation refusal", res)
	}
	if store.fields[convRemoved] != marker || store.generations[convRemoved] != 2 {
		t.Fatalf("newer-generation marker was mutated: fields=%v generations=%v",
			store.fields, store.generations)
	}
}

func TestRemovedInvocationConvergenceRefusesUnprovenLegacyGenerationInDeployment(t *testing.T) {
	now := time.Now()
	marker := "running:" + formatMillis(now.Add(-time.Minute)) + ":1:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{convRemoved: marker})
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 2,
		DeploymentAttested:   true,
	}, now)

	res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUnresolvedState ||
		res.RefusalCode != "malformed_invocation_generation" {
		t.Fatalf("result = %+v, want malformed_invocation_generation refusal", res)
	}
	if store.fields[convRemoved] != marker {
		t.Fatalf("legacy marker was mutated: %v", store.fields)
	}
}

func TestRemovedInvocationConvergenceRetiresOlderMarkerGeneration(t *testing.T) {
	now := time.Now()
	marker := "next_attempt_at:" + formatMillis(now.Add(-time.Minute)) + ":2:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{convRemoved: marker})
	store.generations[convRemoved] = 1
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 2,
		DeploymentAttested:   true,
	}, now)

	requireConvergenceSettled(t, c, ctx, store)
	if _, ok := store.fields[convRemoved]; ok {
		t.Fatal("older-generation marker was not retired")
	}
	if _, ok := store.generations[convRemoved]; ok {
		t.Fatal("retired marker generation metadata was not removed")
	}
}

func TestRemovedInvocationConvergenceRequiresAttestationInDeployment(t *testing.T) {
	now := time.Now()
	marker := "running:" + formatMillis(now.Add(-time.Minute)) + ":1:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{convRemoved: marker})
	store.generations[convRemoved] = 2
	c := convergenceConsumer(store)
	ctx := convergenceContext(invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 2,
		DeploymentAttested:   false,
	}, now)

	res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUnresolvedState {
		t.Fatalf("result = %+v, want unresolved refusal without attestation", res)
	}
	if store.fields[convRemoved] != marker {
		t.Fatalf("unattested snapshot mutated marker: %v", store.fields)
	}
}

func convergenceConsumerWithFence(
	store invocationStateStore, fence broker.DeploymentSettlementFence,
) *Consumer {
	return newConsumer(ConsumerConfig{
		Stream: "s", Group: "g", Consumer: "c",
		Log:             slog.New(slog.DiscardHandler),
		DLQStore:        &fakeDLQStore{},
		SettlementFence: fence,
	}, store)
}

func TestRemovedInvocationConvergenceFencesSharedDesiredGeneration(t *testing.T) {
	now := time.Now()
	marker := "running:" + formatMillis(now.Add(-time.Minute)) + ":2:feedfacefeedfacefeedfacefeedface"
	snapshot := invocation.MatchingEligibility{
		Complete:             true,
		DeploymentEnabled:    true,
		DeploymentGeneration: 2,
		DeploymentAttested:   true,
	}

	t.Run("publication advanced before settlement refuses retirement", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{convRemoved: marker})
		store.generations[convRemoved] = 1
		desiredGeneration := int64(3)
		var fenceCalls, commits int
		c := convergenceConsumerWithFence(store, func(
			_ context.Context, generation int64, commit func() error,
		) (bool, error) {
			fenceCalls++
			if generation != 2 {
				t.Fatalf("fence generation = %d, want 2", generation)
			}
			if desiredGeneration != generation {
				return false, nil
			}
			commits++
			return true, commit()
		})
		ctx := convergenceContext(snapshot, now)
		res, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
		if err != nil {
			t.Fatalf("ackDeliveryWithCoverage: %v", err)
		}
		if fenceCalls != 1 || commits != 0 {
			t.Fatalf("fence calls/commits = %d/%d, want 1/0", fenceCalls, commits)
		}
		if res.Settled || res.Disposition != dispositionDeploymentSuperseded {
			t.Fatalf("result = %+v, want deployment-superseded pending result", res)
		}
		if store.ackRetainCalls != 0 {
			t.Fatalf("store ACK calls = %d, want 0 when publication won", store.ackRetainCalls)
		}
		if store.fields[convRemoved] != marker || store.generations[convRemoved] != 1 {
			t.Fatalf("marker mutated despite superseded fence: fields=%v generations=%v",
				store.fields, store.generations)
		}
	})

	t.Run("current shared desired commits settlement", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{convRemoved: marker})
		store.generations[convRemoved] = 1
		var commits int
		c := convergenceConsumerWithFence(store, func(
			_ context.Context, generation int64, commit func() error,
		) (bool, error) {
			if generation != 2 {
				t.Fatalf("fence generation = %d, want 2", generation)
			}
			commits++
			return true, commit()
		})
		ctx := convergenceContext(snapshot, now)
		requireConvergenceSettled(t, c, ctx, store)
		if commits != 1 || store.ackRetainCalls != 1 {
			t.Fatalf("commits/ACK calls = %d/%d, want 1/1", commits, store.ackRetainCalls)
		}
		if _, ok := store.fields[convRemoved]; ok {
			t.Fatal("settled marker was not retired")
		}
	})

	t.Run("fence error leaves marker pending", func(t *testing.T) {
		store := newFakeInvocationStore(map[string]string{convRemoved: marker})
		store.generations[convRemoved] = 1
		fenceErr := errors.New("desired lock unavailable")
		c := convergenceConsumerWithFence(store, func(
			context.Context, int64, func() error,
		) (bool, error) {
			return false, fenceErr
		})
		ctx := convergenceContext(snapshot, now)
		_, err := c.ackDeliveryWithCoverage(ctx, "1-0", c.groupGeneration(), false, nil)
		if !errors.Is(err, fenceErr) {
			t.Fatalf("ackDeliveryWithCoverage error = %v, want fence error", err)
		}
		if store.ackRetainCalls != 0 || store.fields[convRemoved] != marker {
			t.Fatalf("fence error mutated marker or called store: calls=%d fields=%v",
				store.ackRetainCalls, store.fields)
		}
	})
}

// A standalone-recorded snapshot (no deployment participation, generation 0)
// must settle directly: the configured fence is never consulted, because only
// deployed or generation-bearing snapshots carry a shared desired generation
// to verify.
func TestStandaloneSnapshotSettlesWithoutInvokingFence(t *testing.T) {
	now := time.Now()
	elapsed := "running:" + formatMillis(now.Add(-time.Minute)) + ":1:feedfacefeedfacefeedfacefeedface"
	store := newFakeInvocationStore(map[string]string{convRemoved: elapsed})
	var fenceCalls int
	c := convergenceConsumerWithFence(store, func(
		context.Context, int64, func() error,
	) (bool, error) {
		fenceCalls++
		return false, errors.New("fence must not run for a standalone snapshot")
	})
	ctx := convergenceContext(invocation.MatchingEligibility{Complete: true}, now)

	requireConvergenceSettled(t, c, ctx, store)
	if fenceCalls != 0 {
		t.Fatalf("fence calls = %d, want 0 for a standalone snapshot", fenceCalls)
	}
	if store.ackRetainCalls != 1 {
		t.Fatalf("store ACK calls = %d, want 1 committed outside the fence",
			store.ackRetainCalls)
	}
	if _, ok := store.fields[convRemoved]; ok {
		t.Fatal("unmatched elapsed marker was not retired")
	}
}

func TestRemovedInvocationConvergenceStaleSnapshotCannotRetireNewerClaim(t *testing.T) {
	store := newFakeInvocationStore(nil)
	c := convergenceConsumer(store)
	claimCtx := invocation.WithMatchingEligibility(context.Background(), invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 2,
		DeploymentAttested:   true,
	})
	state := NewInvocationState(claimCtx, store, "s", "g", "1-0", c.log)
	started, _, _, err := state.TryStart(convRemoved, 0)
	if err != nil || !started {
		t.Fatalf("TryStart = (%v, %v), want started", started, err)
	}
	if store.generations[convRemoved] != 2 {
		t.Fatalf("claim generation = %d, want 2", store.generations[convRemoved])
	}
	marker := store.fields[convRemoved]

	staleCtx := convergenceContext(invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 1,
		DeploymentAttested:   true,
	}, time.Now().Add(time.Second))
	res, err := c.ackDeliveryWithCoverage(staleCtx, "1-0", c.groupGeneration(), false, nil)
	if err != nil {
		t.Fatalf("ackDeliveryWithCoverage: %v", err)
	}
	if res.Settled || res.Disposition != dispositionUnresolvedState ||
		res.RefusalCode != "newer_invocation_generation" || res.RefusalField != convRemoved {
		t.Fatalf("result = %+v, want newer_invocation_generation refusal", res)
	}
	if store.fields[convRemoved] != marker || store.generations[convRemoved] != 2 {
		t.Fatalf("newer-generation claim was mutated: fields=%v generations=%v",
			store.fields, store.generations)
	}
}

func TestTryStartRecordsDeploymentGeneration(t *testing.T) {
	store := newFakeInvocationStore(nil)
	c := convergenceConsumer(store)
	ctx := invocation.WithMatchingEligibility(context.Background(), invocation.MatchingEligibility{
		Complete:             true,
		DeploymentGeneration: 4,
		DeploymentAttested:   true,
	})
	state := NewInvocationState(ctx, store, "s", "g", "m-1", c.log)
	started, claim, _, err := state.TryStart("alpha/index.run", time.Minute)
	if err != nil || !started {
		t.Fatalf("TryStart = (%v, %v), want started", started, err)
	}
	if store.generations["alpha/index.run"] != 4 {
		t.Fatalf("claim generation = %d, want 4", store.generations["alpha/index.run"])
	}
	if !state.MarkComplete("alpha/index.run", claim) {
		t.Fatal("MarkComplete = false, want true")
	}
	if store.generations["alpha/index.run"] != 4 {
		t.Fatalf("complete marker lost generation = %d, want 4", store.generations["alpha/index.run"])
	}
}

func formatMillis(t time.Time) string {
	return strconv.FormatInt(t.UnixMilli(), 10)
}
