//go:build integration

// This file pins the refusal-driven historical exhaustion recovery cycle at
// the real Redis ACK seam: an atomic refusal returns the bounded uncovered
// canonical exhausted obligations (status 6) with NO write and NO XACK, the
// caller dead-letters them, and re-supplying them as coverage revalidates the
// same atomic settlement to a confirmed settle — exactly once. Generic
// unresolved or malformed state refuses WITHOUT recovery metadata (status 5)
// so shared processing leaves the delivery pending, and both the coverage
// bound and the reply bound fail closed instead of truncating owed dead
// letters. REQUIRES Redis at TEST_REDIS_URI; failing rather than skipping when
// absent.
package redis

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestIntegrationUncoveredExhaustionsRecoverAndRevalidate drives the full
// refuse → recover → revalidate cycle against the production ACK script:
//
//	Given a pending delivery whose invocation-state hash holds two terminal
//	exhausted markers that the caller's attributed set does not cover,
//	When the atomic ACK runs without those obligations,
//	Then it refuses with status 6 — the exact {invocation, attempt} pairs,
//	identity-sorted, no write, no XACK, the message still pending, markers
//	verbatim,
//	When the returned obligations are supplied as coverage (what shared
//	processing does after persisting their dead letters),
//	Then the same atomic settlement revalidates to settled+removed+retained
//	in one operation.
func TestIntegrationUncoveredExhaustionsRecoverAndRevalidate(t *testing.T) {
	e := newCoverageEnv(t)
	e.seed(map[string]any{
		coverageAlpha: "exhausted:3:" + coverageToken,
		coverageBeta:  "exhausted:7:" + coverageToken,
	})

	res, err := e.ack()
	e.requireUncovered(t, res, err, map[string]int{
		coverageAlpha: 3,
		coverageBeta:  7,
	})

	// The refusal reply is identity-sorted, so a caller can persist and
	// revalidate deterministically.
	if got := res.UncoveredExhaustions; len(got) == 2 &&
		got[0].Invocation() != coverageAlpha {
		t.Fatalf("uncovered order = %+v, want identity-sorted (%s first)", got, coverageAlpha)
	}

	// Revalidation: the very same ACK, now carrying the recovered obligations
	// as complete coverage, settles atomically.
	covered := make([]ackCoveredInvocation, 0, len(res.UncoveredExhaustions))
	for _, iv := range res.UncoveredExhaustions {
		covered = append(covered, ackCoveredInvocation{
			invocation: iv.Invocation(), attempt: iv.Attempts,
		})
	}
	res2, err := e.ack(covered...)
	if err != nil {
		t.Fatalf("revalidated ack: %v", err)
	}
	if !res2.Settled || !res2.Removed || !res2.Retained {
		t.Fatalf("revalidated result = %+v, want settled+removed+retained", res2)
	}
	if streamPending(t, e.client, e.stream, e.group, e.msgID) {
		t.Fatal("message still pending after the revalidated settlement")
	}
	for _, field := range []string{coverageAlpha, coverageBeta} {
		if v := marker(t, e.client, e.stream, e.group, e.msgID, field); !strings.HasPrefix(v, "exhausted:") {
			t.Fatalf("%s marker = %q, want the terminal exhausted marker retained", field, v)
		}
	}
}

// TestIntegrationUnresolvedStateRefusesWithoutRecoveryMetadata pins the other
// half of the typed contract: generic unresolved or malformed state is NOT
// convertible recovery work — it refuses with a status-5 fixed reason code and
// no obligation list, leaving the delivery pending with nothing written, so
// shared processing keeps it pending instead of dead-lettering anything.
func TestIntegrationUnresolvedStateRefusesWithoutRecoveryMetadata(t *testing.T) {
	nowMillis := time.Now().UnixMilli()
	cases := []struct {
		name  string
		field string
		value string
		code  string
	}{
		{"active running marker", coverageAlpha,
			"running:" + strconv.FormatInt(nowMillis+60000, 10) + ":2:" + coverageToken,
			"unresolved_invocation"},
		{"noncanonical nonterminal", coverageAlpha,
			"running:" + strconv.FormatInt(nowMillis, 10) + ":0:" + coverageToken,
			"noncanonical_nonterminal"},
		{"unknown marker", coverageAlpha, "not-a-canonical-marker", "malformed_invocation"},
		{"malformed field identity", "alpha", "ok", "malformed_invocation_field"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newCoverageEnv(t)
			e.seed(map[string]any{tc.field: tc.value})

			res, err := e.ack()
			e.requireRefused(t, res, err, tc.code, tc.field)
			if len(res.UncoveredExhaustions) != 0 {
				t.Fatalf("uncovered = %+v, want none (status 5 carries no recovery metadata)", res.UncoveredExhaustions)
			}
			if v := marker(t, e.client, e.stream, e.group, e.msgID, tc.field); v != tc.value {
				t.Fatalf("marker = %q, want %q preserved verbatim", v, tc.value)
			}
		})
	}
}

// TestIntegrationAckCoverageBoundsFailClosed pins both bounds of the typed
// exchange against the real script: a coverage argument list beyond the bound
// is an error reply (not a truncated validation), and uncovered markers beyond
// the reply bound refuse with a status-5 code rather than an unbounded or
// partial obligation list.
func TestIntegrationAckCoverageBoundsFailClosed(t *testing.T) {
	t.Run("oversized coverage argument list errors", func(t *testing.T) {
		e := newCoverageEnv(t)
		e.seed(map[string]any{coverageAlpha: "exhausted:3:" + coverageToken})

		covered := make([]ackCoveredInvocation, 0, maxAckCoverageObligations+1)
		for i := range maxAckCoverageObligations + 1 {
			covered = append(covered, ackCoveredInvocation{
				invocation: boundField(i), attempt: 1,
			})
		}
		if _, err := e.ack(covered...); err == nil {
			t.Fatal("ackAndRetainTerminal with an oversized coverage list = nil error, want a refusal")
		}
		if !streamPending(t, e.client, e.stream, e.group, e.msgID) {
			t.Fatal("message left the PEL despite the oversized coverage list")
		}
	})

	t.Run("oversized uncovered set refuses with a fixed code", func(t *testing.T) {
		e := newCoverageEnv(t)
		fields := map[string]any{}
		for i := range maxAckCoverageObligations + 1 {
			fields[boundField(i)] = "exhausted:1:" + coverageToken
		}
		e.seed(fields)

		res, err := e.ack()
		e.requireRefused(t, res, err, "too_many_uncovered_exhausted", "")
		if len(res.UncoveredExhaustions) != 0 {
			t.Fatalf("uncovered = %d entries, want none (the over-bound reply is refused, never truncated)",
				len(res.UncoveredExhaustions))
		}
	})
}

// boundField renders a distinct canonical "<app>/<handler>" identity for the
// bound-stress cases.
func boundField(i int) string {
	return fmt.Sprintf("app%04d/index.run", i)
}
