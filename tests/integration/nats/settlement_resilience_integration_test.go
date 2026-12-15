//go:build integration && nats

package nats_test

import (
	"context"
	"testing"
	"time"

	brokernats "relay/internal/broker/nats"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/testutil"
)

// TestSettlementAuthorizationBlocksNewClaims proves authorization is monotonic
// and claim-blocking: no new claim, classification, trace, schedule admission,
// or rejection reservation may change the authorized record, which stays
// byte-identical.
func TestSettlementAuthorizationBlocksNewClaims(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	state := s.backendState(t, ctx)

	const (
		completed = "payments/capture.run"
		exhausted = "payments/refund.run"
		unclaimed = "payments/dispute.run"
	)

	completedClaim := requireClaim(t, state, completed)
	if !state.MarkComplete(completed, completedClaim) {
		t.Fatalf("MarkComplete(%q) refused the confirmed claim", completed)
	}
	exhaustFirstAttempt(t, state, exhausted)
	row := s.deadLetterEntry(t, exhausted, 1)
	authorized, err := state.AuthorizeSettlement(
		s.store, []dlq.Entry{row})
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization",
			authorized, err)
	}
	after := s.recordBytes(t)

	for _, inv := range []string{completed, exhausted, unclaimed} {
		started, claim, wait, err := state.TryStart(inv, resilienceHorizon)
		if err != nil || started || wait != 0 {
			t.Fatalf("TryStart %q after authorization = (started %v, "+
				"claim %+v, wait %s, err %v), want no new claim",
				inv, started, claim, wait, err)
		}
		if inv == exhausted {
			if claim.Attempt != 1 {
				t.Fatalf("exhausted claim attempt = %d, want the still-owed "+
					"attempt 1", claim.Attempt)
			}
		} else if claim != (invocation.Claim{}) {
			t.Fatalf("TryStart %q claim = %+v, want no claim", inv, claim)
		}
	}

	classified, err := state.ClaimClassification()
	if err != nil || classified {
		t.Fatalf("ClaimClassification after authorization = (%v, %v), want "+
			"a spent claim", classified, err)
	}

	state.RecordTrace(completed,
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if got := state.TraceReference(completed); got != "" {
		t.Fatalf("TraceReference = %q after authorization, want no trace", got)
	}

	admission, err := state.TryStartScheduled(
		invocation.ScheduleDescriptor{
			Schedule: "payments.settle",
			Handler:  "jobs.settle",
			Timeout:  5 * time.Second,
			Retries:  1,
		},
		0,
		invocation.ScheduleRejectionNone,
		func(invocation.ScheduleDescriptor) string {
			return "payments/settle.run"
		},
	)
	if err != nil || admission.Started {
		t.Fatalf("TryStartScheduled after authorization = (%+v, %v), want "+
			"no claim", admission, err)
	}

	admission, err = state.ReserveScheduleRejection(
		invocation.ScheduleRejectionInvalid)
	if err != nil || admission.Rejected {
		t.Fatalf("ReserveScheduleRejection after authorization = (%+v, %v), "+
			"want no reservation", admission, err)
	}

	if got := string(s.recordBytes(t)); got != string(after) {
		t.Fatal("post-authorization operations rewrote the record")
	}
	if !state.SettlementAuthorized() {
		t.Fatal("authorization was cleared by a blocked operation")
	}
}

// TestSettlementAuthorizationRefusesStaleClaimOwnership proves a superseded
// claim can never drive settlement: while a newer attempt owns the marker the
// stale owner's transitions are refused, authorization waits for the current
// owner, and afterwards the stale owner still cannot rewrite the record.
func TestSettlementAuthorizationRefusesStaleClaimOwnership(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	clock := newFixtureClock()
	state := s.clockedState(ctx, clock)

	const inv = "shipping/label.run"
	stale := requireClaim(t, state, inv)
	clock.Advance(resilienceHorizon + time.Second)

	started, current, wait, err := state.TryStart(inv, resilienceHorizon)
	if err != nil || !started || current.Attempt != 2 ||
		current.Token == "" || current.Token == stale.Token {
		t.Fatalf("reclaim = (started %v, claim %+v, wait %s, err %v), want "+
			"a fresh attempt-2 claim", started, current, wait, err)
	}

	if state.MarkComplete(inv, stale) {
		t.Fatal("a superseded claim completed the live attempt")
	}
	if state.RecordFailure(inv, stale, time.Minute) {
		t.Fatal("a superseded claim recorded a retry backoff")
	}
	if state.MarkExhausted(inv, stale) {
		t.Fatal("a superseded claim exhausted the live attempt")
	}
	if state.IsComplete(inv) || state.IsTerminal(inv) {
		t.Fatal("the live running attempt resolved as terminal")
	}

	authorized, err := state.AuthorizeSettlement(s.store, nil)
	requireSettlementRefusal(t, authorized, err)
	s.requireSettlementFlag(t, false)

	if !state.MarkComplete(inv, current) {
		t.Fatalf("MarkComplete refused the current claim %q", inv)
	}
	authorized, err = state.AuthorizeSettlement(s.store, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement after the owner finished = (%v, %v), "+
			"want authorization", authorized, err)
	}
	after := s.recordBytes(t)

	if state.MarkExhausted(inv, stale) {
		t.Fatal("a superseded claim exhausted an authorized invocation")
	}
	if state.RecordFailure(inv, stale, time.Minute) {
		t.Fatal("a superseded claim reopened an authorized invocation")
	}
	if got := string(s.recordBytes(t)); got != string(after) {
		t.Fatal("a stale owner rewrote the authorized record")
	}
	s.requireSettlementFlag(t, true)
}

// TestSettlementAuthorizationScheduleRejectionEvidence pins the rejection
// evidence rules: an invalid rejection owes a zero-attempt placeholder row,
// an obsolete rejection accepts none, and a pinned descriptor with no
// terminal invocation refuses authorization without being rewritten.
func TestSettlementAuthorizationScheduleRejectionEvidence(t *testing.T) {
	t.Run("invalid without placeholder row", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		state := s.backendState(t, ctx)

		admission, err := state.ReserveScheduleRejection(
			invocation.ScheduleRejectionInvalid)
		if err != nil || !admission.Rejected ||
			admission.Rejection != invocation.ScheduleRejectionInvalid {
			t.Fatalf("ReserveScheduleRejection = (%+v, %v), want the "+
				"reserved invalid rejection", admission, err)
		}
		authorized, err := state.AuthorizeSettlement(s.store, nil)
		requireSettlementRefusal(t, authorized, err)
		s.requireRowCount(t, 0)

		placeholder := s.deadLetterEntry(t, "", 0)
		authorized, err = state.AuthorizeSettlement(
			s.store, []dlq.Entry{placeholder})
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement with the placeholder = (%v, %v), "+
				"want authorization", authorized, err)
		}
		s.requirePersistedRow(t, placeholder)
		s.requireSettlementFlag(t, true)
	})

	t.Run("invalid placeholder must carry zero attempts", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		state := s.backendState(t, ctx)

		if _, err := state.ReserveScheduleRejection(
			invocation.ScheduleRejectionInvalid); err != nil {
			t.Fatalf("ReserveScheduleRejection: %v", err)
		}
		attributed := s.deadLetterEntry(t, "", 3)
		authorized, err := state.AuthorizeSettlement(
			s.store, []dlq.Entry{attributed})
		requireSettlementRefusal(t, authorized, err)
		s.requireRowCount(t, 0)

		placeholder := s.deadLetterEntry(t, "", 0)
		authorized, err = state.AuthorizeSettlement(
			s.store, []dlq.Entry{placeholder})
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement with the placeholder = (%v, %v), "+
				"want authorization", authorized, err)
		}
		s.requirePersistedRow(t, placeholder)
		s.requireSettlementFlag(t, true)
	})

	t.Run("obsolete without rows", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		state := s.backendState(t, ctx)

		admission, err := state.ReserveScheduleRejection(
			invocation.ScheduleRejectionObsolete)
		if err != nil || !admission.Rejected ||
			admission.Rejection != invocation.ScheduleRejectionObsolete {
			t.Fatalf("ReserveScheduleRejection = (%+v, %v), want the "+
				"reserved obsolete rejection", admission, err)
		}
		authorized, err := state.AuthorizeSettlement(s.store, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization "+
				"without rows for an obsolete rejection", authorized, err)
		}
		s.requireRowCount(t, 0)
		s.requireSettlementFlag(t, true)
	})

	t.Run("obsolete refuses any row", func(t *testing.T) {
		s := newSettlementScope(t)
		ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
		defer cancel()
		state := s.backendState(t, ctx)

		if _, err := state.ReserveScheduleRejection(
			invocation.ScheduleRejectionObsolete); err != nil {
			t.Fatalf("ReserveScheduleRejection: %v", err)
		}
		placeholder := s.deadLetterEntry(t, "", 0)
		authorized, err := state.AuthorizeSettlement(
			s.store, []dlq.Entry{placeholder})
		requireSettlementRefusal(t, authorized, err)
		s.requireRowCount(t, 0)
		s.requireSettlementFlag(t, false)

		authorized, err = state.AuthorizeSettlement(s.store, nil)
		if err != nil || !authorized {
			t.Fatalf("AuthorizeSettlement without rows = (%v, %v), want "+
				"authorization", authorized, err)
		}
		s.requireSettlementFlag(t, true)
	})

	t.Run("pinned descriptor without terminal invocation",
		func(t *testing.T) {
			s := newSettlementScope(t)
			ctx, cancel := context.WithTimeout(
				t.Context(), operationTimeout)
			defer cancel()
			probe := s.backendState(t, ctx)
			requireClaim(t, probe, "schedule/probe")
			keys := s.recordKeys(t)
			if len(keys) != 1 {
				t.Fatalf("record keys = %v, want exactly one", keys)
			}
			const planted = `{"schema":1,"descriptor":{` +
				`"schedule":"nightly.report","handler":"jobs.generate",` +
				`"timeout_ms":5000,"retries":2}}`
			if _, err := s.kv.Put(ctx, keys[0], []byte(planted)); err != nil {
				t.Fatalf("plant record: %v", err)
			}

			state := s.backendState(t, ctx)
			authorized, err := state.AuthorizeSettlement(s.store, nil)
			requireSettlementRefusal(t, authorized, err)
			if state.SettlementAuthorized() {
				t.Fatal("an unresolvable record reported authorization")
			}
			if got := string(s.recordBytes(t)); got != planted {
				t.Fatalf("planted record was rewritten:\ngot  %s\nwant %s",
					got, planted)
			}
		})
}

// TestSettlementAuthorizationPersistsAcrossClientRestart closes the backend's
// connection and opens a fresh one over the same configuration: the restarted
// client must observe the durable authorization, answer an idempotent
// authorization call, and keep blocking new claims. The suite controls no
// server, so this proves durability across a client restart only.
func TestSettlementAuthorizationPersistsAcrossClientRestart(t *testing.T) {
	s := newSettlementScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	const inv = "billing/invoice.created"
	state := s.backendState(t, ctx)
	claim := requireClaim(t, state, inv)
	if !state.MarkComplete(inv, claim) {
		t.Fatalf("MarkComplete(%q) refused the confirmed claim", inv)
	}

	message := brokernats.TransportMessage{Identity: s.identity}
	authorized, err := s.harness.backend.AuthorizeSettlement(
		ctx, message, s.log, s.store, nil)
	if err != nil || !authorized {
		t.Fatalf("AuthorizeSettlement = (%v, %v), want authorization",
			authorized, err)
	}

	if err := s.harness.backend.Close(); err != nil {
		t.Fatalf("close backend: %v", err)
	}
	restarted, err := brokernats.Open(
		s.harness.config, testutil.DiscardLogger())
	if err != nil {
		t.Fatalf("reopen backend: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close() })

	reopened, err := restarted.InvocationState(ctx, message, s.log)
	if err != nil {
		t.Fatalf("InvocationState after restart: %v", err)
	}
	if !reopened.SettlementAuthorized() {
		t.Fatal("the restarted client lost the authorization marker")
	}
	again, err := restarted.AuthorizeSettlement(
		ctx, message, s.log, s.store, nil)
	if err != nil || !again {
		t.Fatalf("restarted AuthorizeSettlement = (%v, %v), want idempotent "+
			"authorization", again, err)
	}
	started, refused, wait, err := reopened.TryStart(
		"billing/retry.run", resilienceHorizon)
	if err != nil || started || refused != (invocation.Claim{}) || wait != 0 {
		t.Fatalf("TryStart after restart = (started %v, claim %+v, wait %s, "+
			"err %v), want no new claim", started, refused, wait, err)
	}
	if !reopened.IsComplete(inv) {
		t.Fatal("the terminal invocation did not survive the restart")
	}
}

// TestSettlementAuthorizationFailsClosedOnCorruptRecord plants
// records that claim authorization they cannot prove: every read fails closed,
// authorization and claims report unknown outcomes, and the planted bytes are
// left untouched for the operator instead of being repaired.
func TestSettlementAuthorizationFailsClosedOnCorruptRecord(t *testing.T) {
	cases := []struct {
		name    string
		planted string
	}{
		{
			name: "active marker under authorized flag",
			planted: `{"schema":1,"settlement_authorized":true,` +
				`"invocations":{"orders/run":{"attempt":1,` +
				`"token":"tok","phase":"running",` +
				`"deadline_ms":9999999999999}}}`,
		},
		{
			name: "descriptor without terminal invocation",
			planted: `{"schema":1,"settlement_authorized":true,` +
				`"descriptor":{"schedule":"s","handler":"h",` +
				`"timeout_ms":1000,"retries":0}}`,
		},
		{
			name:    "unsupported schema",
			planted: `{"schema":99,"settlement_authorized":true}`,
		},
		{
			name:    "unknown field",
			planted: `{"schema":1,"settlement_authorized":true,"surprise":1}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSettlementScope(t)
			ctx, cancel := context.WithTimeout(
				t.Context(), operationTimeout)
			defer cancel()
			probe := s.backendState(t, ctx)
			requireClaim(t, probe, "corrupt/probe")
			keys := s.recordKeys(t)
			if len(keys) != 1 {
				t.Fatalf("record keys = %v, want exactly one", keys)
			}
			if _, err := s.kv.Put(ctx, keys[0], []byte(tc.planted)); err != nil {
				t.Fatalf("plant record: %v", err)
			}

			state := s.backendState(t, ctx)
			if state.SettlementAuthorized() {
				t.Fatal("an unreadable record reported authorization")
			}
			authorized, err := state.AuthorizeSettlement(s.store, nil)
			if err == nil || authorized {
				t.Fatalf("AuthorizeSettlement = (%v, %v), want a failure on "+
					"an unreadable record", authorized, err)
			}
			if started, claim, wait, err := state.TryStart(
				"corrupt/run", resilienceHorizon,
			); err == nil || started || claim != (invocation.Claim{}) ||
				wait != 0 {
				t.Errorf("TryStart = (started %v, claim %+v, wait %s, err "+
					"%v), want an unknown outcome", started, claim, wait, err)
			}
			if got := string(s.recordBytes(t)); got != tc.planted {
				t.Fatalf("planted record was rewritten:\ngot  %s\nwant %s",
					got, tc.planted)
			}
		})
	}
}
