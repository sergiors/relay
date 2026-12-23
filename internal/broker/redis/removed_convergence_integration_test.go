//go:build integration

// Focused regression coverage for removed-invocation convergence at the real
// Redis ACK-retention Lua boundary: a complete matching snapshot retires
// complete and elapsed unprotected markers for invocations no longer matched,
// while preserving protected claims, exhausted obligations, currently matching
// retry/reclaim semantics, malformed state, and incomplete snapshots.
// REQUIRES Redis at TEST_REDIS_URI; failing rather than skipping when absent.
package redis

import (
	"strconv"
	"testing"
	"time"

	"relay/internal/invocation"
)

func (e *coverageEnv) ackConvergence(
	snapshot invocation.MatchingEligibility,
	now time.Time,
	covered ...ackCoveredInvocation,
) (terminalAckResult, error) {
	ctx := withAckEligibility(e.ctx, snapshot, now)
	if covered != nil {
		ctx = withAckCoverage(ctx, covered)
	}
	return e.store.ackAndRetainTerminal(
		ctx, e.stream, e.group, e.msgID, DefaultInvocationRetention, false)
}

func TestIntegrationRemovedConvergenceRetiresElapsedAndCompleteMarkers(t *testing.T) {
	now := time.Now()
	cases := map[string]string{
		"elapsed running": "running:" + strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10) + ":2:" + coverageToken,
		"elapsed backoff": "next_attempt_at:" + strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10) + ":3:" + coverageToken,
		"complete":        "ok",
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			e := newCoverageEnv(t)
			e.seed(map[string]any{coverageAlpha: value})

			res, err := e.ackConvergence(invocation.MatchingEligibility{Complete: true}, now)
			if err != nil {
				t.Fatalf("ackAndRetainTerminal: %v", err)
			}
			if !res.Settled || !res.Removed || !res.Retained {
				t.Fatalf("result = %+v, want settled+removed+retained", res)
			}
			if streamPending(t, e.client, e.stream, e.group, e.msgID) {
				t.Fatal("message still pending after converged settlement")
			}
			if exists, err := e.client.HExists(e.ctx, e.key, coverageAlpha).Result(); err != nil || exists {
				t.Fatalf("retired marker exists=%v err=%v, want removed", exists, err)
			}
			if exists, err := e.client.HExists(e.ctx, e.key, terminalField).Result(); err != nil || !exists {
				t.Fatalf("terminal marker exists=%v err=%v, want retained", exists, err)
			}
		})
	}
}

func TestIntegrationRemovedConvergencePreservesProtectedClaim(t *testing.T) {
	now := time.Now()
	value := "running:" + strconv.FormatInt(now.Add(time.Minute).UnixMilli(), 10) + ":2:" + coverageToken
	e := newCoverageEnv(t)
	e.seed(map[string]any{coverageAlpha: value})

	res, err := e.ackConvergence(invocation.MatchingEligibility{Complete: true}, now)
	e.requireRefused(t, res, err, "unresolved_invocation", coverageAlpha)
	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != value {
		t.Fatalf("protected marker = %q, want preserved verbatim", v)
	}
}

func TestIntegrationRemovedConvergenceKeepsMatchingRetrySemantics(t *testing.T) {
	now := time.Now()
	value := "next_attempt_at:" + strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10) + ":3:" + coverageToken
	e := newCoverageEnv(t)
	e.seed(map[string]any{coverageAlpha: value})

	res, err := e.ackConvergence(invocation.MatchingEligibility{
		Complete: true,
		Matched:  []string{coverageAlpha},
	}, now)
	e.requireRefused(t, res, err, "unresolved_invocation", coverageAlpha)
	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != value {
		t.Fatalf("matching marker = %q, want preserved verbatim", v)
	}
}

func TestIntegrationRemovedConvergenceIncompleteSnapshotRetiresNothing(t *testing.T) {
	now := time.Now()
	value := "running:" + strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10) + ":1:" + coverageToken
	for name, snapshot := range map[string]invocation.MatchingEligibility{
		"incomplete": {Complete: false},
	} {
		t.Run(name, func(t *testing.T) {
			e := newCoverageEnv(t)
			e.seed(map[string]any{coverageAlpha: value})
			res, err := e.ackConvergence(snapshot, now)
			e.requireRefused(t, res, err, "unresolved_invocation", coverageAlpha)
			if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != value {
				t.Fatalf("marker = %q, want preserved verbatim", v)
			}
		})
	}
}

func TestIntegrationRemovedConvergencePreservesExhaustedObligation(t *testing.T) {
	now := time.Now()
	exhausted := "exhausted:3:" + coverageToken
	elapsed := "running:" + strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10) + ":1:" + coverageToken
	e := newCoverageEnv(t)
	e.seed(map[string]any{
		coverageAlpha: exhausted,
		coverageBeta:  elapsed,
	})

	res, err := e.ackConvergence(invocation.MatchingEligibility{Complete: true}, now)
	e.requireUncovered(t, res, err, map[string]int{coverageAlpha: 3})
	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageBeta); v != elapsed {
		t.Fatalf("refusal mutated sibling marker = %q, want %q", v, elapsed)
	}

	res, err = e.ackConvergence(
		invocation.MatchingEligibility{Complete: true}, now,
		ackCoveredInvocation{invocation: coverageAlpha, attempt: 3})
	if err != nil {
		t.Fatalf("revalidated ack: %v", err)
	}
	if !res.Settled || !res.Removed || !res.Retained {
		t.Fatalf("revalidated result = %+v, want settled+removed+retained", res)
	}
	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != exhausted {
		t.Fatalf("exhausted marker = %q, want retained as obligation evidence", v)
	}
	if exists, err := e.client.HExists(e.ctx, e.key, coverageBeta).Result(); err != nil || exists {
		t.Fatalf("elapsed removed sibling exists=%v err=%v, want retired", exists, err)
	}
}

func TestIntegrationRemovedConvergenceRetiresOnlyUnmatchedMarkers(t *testing.T) {
	now := time.Now()
	elapsed := "running:" + strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10) + ":1:" + coverageToken
	e := newCoverageEnv(t)
	e.seed(map[string]any{
		coverageAlpha: "ok",
		coverageBeta:  elapsed,
	})

	res, err := e.ackConvergence(invocation.MatchingEligibility{
		Complete: true,
		Matched:  []string{coverageAlpha},
	}, now)
	if err != nil {
		t.Fatalf("ackAndRetainTerminal: %v", err)
	}
	if !res.Settled || !res.Removed || !res.Retained {
		t.Fatalf("result = %+v, want settled+removed+retained", res)
	}
	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != "ok" {
		t.Fatalf("matched complete marker = %q, want retained verbatim", v)
	}
	if exists, err := e.client.HExists(e.ctx, e.key, coverageBeta).Result(); err != nil || exists {
		t.Fatalf("unmatched elapsed marker exists=%v err=%v, want retired", exists, err)
	}
	if streamPending(t, e.client, e.stream, e.group, e.msgID) {
		t.Fatal("message still pending after converged settlement")
	}
}

// TestIntegrationRemovedConvergenceUnrecordedScopeRetiresNothing pins the
// production absence shape: the processor installed the per-delivery matching
// scope but the runner never recorded a snapshot (decode failure, schedule, or
// an early pending return), so the script must treat it as incomplete and
// preserve the marker byte-for-byte.
func TestIntegrationRemovedConvergenceUnrecordedScopeRetiresNothing(t *testing.T) {
	now := time.Now()
	value := "running:" + strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10) + ":1:" + coverageToken
	e := newCoverageEnv(t)
	e.seed(map[string]any{coverageAlpha: value})

	ctx := invocation.WithMatchingScope(e.ctx)
	res, err := e.store.ackAndRetainTerminal(
		ctx, e.stream, e.group, e.msgID, DefaultInvocationRetention, false)
	e.requireRefused(t, res, err, "unresolved_invocation", coverageAlpha)
	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != value {
		t.Fatalf("marker = %q, want preserved verbatim", v)
	}
}

func TestIntegrationRemovedConvergenceGenerationFence(t *testing.T) {
	now := time.Now()
	elapsed := "running:" + strconv.FormatInt(now.Add(-time.Minute).UnixMilli(), 10) + ":2:" + coverageToken

	t.Run("newer marker generation refuses stale snapshot", func(t *testing.T) {
		e := newCoverageEnv(t)
		e.seed(map[string]any{
			coverageAlpha:                  elapsed,
			generationField(coverageAlpha): "2",
		})
		res, err := e.ackConvergence(invocation.MatchingEligibility{
			Complete:             true,
			DeploymentGeneration: 1,
			DeploymentAttested:   true,
		}, now)
		e.requireRefused(t, res, err, "newer_invocation_generation", coverageAlpha)
		if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != elapsed {
			t.Fatalf("newer marker = %q, want preserved", v)
		}
		if v := marker(t, e.client, e.stream, e.group, e.msgID, generationField(coverageAlpha)); v != "2" {
			t.Fatalf("newer marker generation = %q, want preserved", v)
		}
	})

	t.Run("missing marker generation refuses deployed snapshot", func(t *testing.T) {
		e := newCoverageEnv(t)
		// Deliberate missing generation: raw seed, fail-closed refusal.
		e.seedRaw(map[string]any{coverageAlpha: elapsed})
		res, err := e.ackConvergence(invocation.MatchingEligibility{
			Complete:             true,
			DeploymentGeneration: 2,
			DeploymentAttested:   true,
		}, now)
		e.requireRefused(t, res, err, "malformed_invocation_generation", coverageAlpha)
		if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != elapsed {
			t.Fatalf("legacy marker = %q, want preserved", v)
		}
	})

	t.Run("older marker generation retires under newer snapshot", func(t *testing.T) {
		e := newCoverageEnv(t)
		e.seed(map[string]any{
			coverageAlpha:                  elapsed,
			generationField(coverageAlpha): "1",
		})
		res, err := e.ackConvergence(invocation.MatchingEligibility{
			Complete:             true,
			DeploymentGeneration: 2,
			DeploymentAttested:   true,
		}, now)
		if err != nil {
			t.Fatalf("ackAndRetainTerminal: %v", err)
		}
		if !res.Settled || !res.Removed || !res.Retained {
			t.Fatalf("result = %+v, want settled+removed+retained", res)
		}
		if exists, err := e.client.HExists(e.ctx, e.key, coverageAlpha).Result(); err != nil || exists {
			t.Fatalf("retired marker exists=%v err=%v, want removed", exists, err)
		}
		if exists, err := e.client.HExists(e.ctx, e.key, generationField(coverageAlpha)).Result(); err != nil || exists {
			t.Fatalf("retired marker generation exists=%v err=%v, want removed", exists, err)
		}
	})

	t.Run("unattested snapshot retires nothing", func(t *testing.T) {
		e := newCoverageEnv(t)
		e.seed(map[string]any{
			coverageAlpha:                  elapsed,
			generationField(coverageAlpha): "2",
		})
		res, err := e.ackConvergence(invocation.MatchingEligibility{
			Complete:             true,
			DeploymentGeneration: 2,
			DeploymentAttested:   false,
		}, now)
		e.requireRefused(t, res, err, "unresolved_invocation", coverageAlpha)
		if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != elapsed {
			t.Fatalf("unattested snapshot mutated marker = %q", v)
		}
	})
}

func TestIntegrationTryStartRecordsDeploymentGeneration(t *testing.T) {
	e := newCoverageEnv(t)
	now := time.Now()
	started, _, _, err := e.store.tryStart(
		withClaimGeneration(e.ctx, 2, true),
		e.stream, e.group, e.msgID, coverageAlpha, now, now.Add(time.Minute))
	if err != nil || !started {
		t.Fatalf("tryStart = (%v, %v), want started", started, err)
	}
	if v := marker(t, e.client, e.stream, e.group, e.msgID, generationField(coverageAlpha)); v != "2" {
		t.Fatalf("claim generation = %q, want 2", v)
	}
}

func TestIntegrationRemovedConvergenceKeepsMalformedStateRefused(t *testing.T) {
	now := time.Now()
	value := "not-a-canonical-marker"
	e := newCoverageEnv(t)
	e.seed(map[string]any{coverageAlpha: value})

	res, err := e.ackConvergence(invocation.MatchingEligibility{Complete: true}, now)
	e.requireRefused(t, res, err, "malformed_invocation", coverageAlpha)
	if v := marker(t, e.client, e.stream, e.group, e.msgID, coverageAlpha); v != value {
		t.Fatalf("malformed marker = %q, want preserved", v)
	}
}
