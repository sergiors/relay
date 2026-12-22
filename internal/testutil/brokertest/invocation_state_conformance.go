package brokertest

import (
	"testing"
	"time"

	"relay/internal/invocation"
)

// protectionHorizon is the running-marker horizon every scenario claims with.
// The fixture clock is deterministic, so the value only needs to be large
// enough for the exact boundary arithmetic each scenario asserts.
const protectionHorizon = 5 * time.Second

// retryBackoff is the failure backoff scenario 5 records and waits out.
const retryBackoff = 2 * time.Second

// protectionMargin is the schedule-admission allowance (handler timeout plus
// bounded infrastructure preparation) every scheduled claim derives from.
const protectionMargin = time.Second

// conformanceInvocation is the "<app>/<handler>" identity scenarios mutate.
const conformanceInvocation = "conformance/run"

// InvocationStateFixture adapts one broker backend's durable invocation state
// to the conformance suite. See the package documentation for the full
// fixture contract: shared durable state per msgID, isolation per msgID, and
// a deterministic clock that moves only through Advance.
type InvocationStateFixture struct {
	// NewState returns an invocation.State bound to msgID's durable state in
	// the fixture's per-run scope. Repeated calls with the same msgID must
	// observe the SAME state; different msgIDs must be isolated. The returned
	// State reads the fixture clock. Cleanup of backend resources belongs to
	// the fixture (via the provided testing.TB).
	NewState func(t testing.TB, msgID string) invocation.State
	// Advance moves the fixture clock forward by d. Every State observes the
	// advanced time; d must be non-negative. Time never moves otherwise.
	Advance func(d time.Duration)
}

// RunInvocationStateConformance runs the mandatory behavioral scenarios of
// the invocation.State contract against fx's backend. Each subtest drives its
// own msgID (the subtest's full name) in the fixture's scope, so scenarios
// are independent and any backend cleanup can key off the scope plus msgID.
//
// The scenarios assert observable outcomes only — started/refused results,
// confirmed claims, waits, terminal reads, admission dispositions — never a
// backend's storage format or command sequence.
func RunInvocationStateConformance(t *testing.T, fx InvocationStateFixture) {
	t.Helper()
	if fx.NewState == nil {
		t.Fatal("InvocationStateFixture.NewState is required")
	}
	if fx.Advance == nil {
		t.Fatal("InvocationStateFixture.Advance is required")
	}

	t.Run("claim_completes_to_terminal_ok", func(t *testing.T) {
		// Given an eligible invocation, When a replica claims it and reports
		// success under the confirmed claim, Then the invocation reads
		// complete+terminal and is never eligible again (a redelivery is
		// refused with no wait: terminal means wait == 0 forever).
		state := fx.NewState(t, t.Name())

		claim := mustStartClaim(t, state)
		if state.IsComplete(conformanceInvocation) {
			t.Error("running invocation reads complete before MarkComplete")
		}
		if state.IsTerminal(conformanceInvocation) {
			t.Error("running invocation reads terminal before MarkComplete")
		}

		if !state.MarkComplete(conformanceInvocation, claim) {
			t.Fatal("MarkComplete refused the confirmed claim")
		}
		if !state.IsComplete(conformanceInvocation) {
			t.Error("IsComplete false after a confirmed MarkComplete")
		}
		if !state.IsTerminal(conformanceInvocation) {
			t.Error("IsTerminal false after a confirmed MarkComplete")
		}

		started, refused, wait, err := state.TryStart(
			conformanceInvocation, protectionHorizon)
		if err != nil {
			t.Fatalf("TryStart on a completed invocation: %v", err)
		}
		if started {
			t.Error("completed invocation was claimed again")
		}
		if refused.Attempt != 0 || wait != 0 {
			t.Errorf(
				"completed refusal = (attempt %d, wait %s), want (0, 0s)",
				refused.Attempt, wait)
		}
	})

	t.Run("stale_claim_cannot_overwrite_newer_claim", func(t *testing.T) {
		// Given a claim whose protection horizon elapses and is reclaimed as
		// attempt 2, When the stale attempt-1 owner reports outcomes, Then
		// every CAS transition refuses it, and only attempt 2's claim still
		// owns the marker.
		state := fx.NewState(t, t.Name())

		claim1 := mustStartClaim(t, state)
		fx.Advance(protectionHorizon)
		claim2 := mustStartClaim(t, state)
		if claim2.Attempt != 2 {
			t.Fatalf("reclaim attempt = %d, want 2", claim2.Attempt)
		}
		if claim2.Token == claim1.Token {
			t.Fatal("reclaim reused the stale claim's token")
		}

		if state.MarkComplete(conformanceInvocation, claim1) {
			t.Error("stale claim completed a newer claim's marker")
		}
		if state.RecordFailure(conformanceInvocation, claim1, time.Second) {
			t.Error("stale claim recorded a failure over a newer claim's marker")
		}
		if state.MarkExhausted(conformanceInvocation, claim1) {
			t.Error("stale claim exhausted a newer claim's marker")
		}

		if state.IsTerminal(conformanceInvocation) {
			t.Error("stale transitions terminalized the invocation")
		}
		started, refused, wait, err := state.TryStart(
			conformanceInvocation, protectionHorizon)
		if err != nil {
			t.Fatalf("TryStart: %v", err)
		}
		if started || refused.Attempt != 2 || wait <= 0 {
			t.Errorf(
				"after stale writes TryStart = (started %v, attempt %d, wait %s), "+
					"want (false, 2, >0): the live claim still protects the marker",
				started, refused.Attempt, wait)
		}

		if !state.MarkComplete(conformanceInvocation, claim2) {
			t.Fatal("the live claim lost its own marker to the stale writes")
		}
		if !state.IsComplete(conformanceInvocation) {
			t.Error("invocation not complete after the live claim finished")
		}
	})

	t.Run("exhausted_marker_never_downgraded_by_complete", func(t *testing.T) {
		// Given an invocation exhausted under its confirmed claim, When the
		// same claim later reports success, Then the terminal exhaustion is
		// preserved: success must never downgrade it, and redeliveries skip
		// the exhausted attempt with no wait.
		state := fx.NewState(t, t.Name())

		claim := mustStartClaim(t, state)
		if !state.MarkExhausted(conformanceInvocation, claim) {
			t.Fatal("MarkExhausted refused the confirmed claim")
		}
		if !state.IsTerminal(conformanceInvocation) {
			t.Fatal("exhausted invocation does not read terminal")
		}
		if state.IsComplete(conformanceInvocation) {
			t.Error("exhausted invocation reads complete")
		}

		if state.MarkComplete(conformanceInvocation, claim) {
			t.Error("success downgraded a terminal exhaustion")
		}
		if state.IsComplete(conformanceInvocation) ||
			!state.IsTerminal(conformanceInvocation) {
			t.Error("exhaustion state changed after the refused completion")
		}

		started, refused, wait, err := state.TryStart(
			conformanceInvocation, protectionHorizon)
		if err != nil {
			t.Fatalf("TryStart: %v", err)
		}
		if started {
			t.Error("exhausted invocation was claimed again")
		}
		if refused.Attempt != 1 || wait != 0 {
			t.Errorf(
				"exhausted refusal = (attempt %d, wait %s), want (1, 0s)",
				refused.Attempt, wait)
		}
	})

	t.Run("running_marker_protects_until_deadline", func(t *testing.T) {
		// Given a claimed attempt, When one millisecond of its protection
		// horizon remains, Then the invocation is still protected (refused,
		// exact wait reported); When the deadline is reached exactly, Then it
		// is reclaimed as the next attempt with a fresh token.
		state := fx.NewState(t, t.Name())

		claim1 := mustStartClaim(t, state)
		fx.Advance(protectionHorizon - time.Millisecond)

		started, refused, wait, err := state.TryStart(
			conformanceInvocation, protectionHorizon)
		if err != nil {
			t.Fatalf("TryStart before deadline: %v", err)
		}
		if started {
			t.Error("protected invocation was claimed before its deadline")
		}
		if refused.Attempt != 1 || wait != time.Millisecond {
			t.Errorf(
				"pre-deadline refusal = (attempt %d, wait %s), want (1, 1ms)",
				refused.Attempt, wait)
		}

		fx.Advance(time.Millisecond)
		claim2 := mustStartClaim(t, state)
		if claim2.Attempt != 2 {
			t.Errorf("reclaim attempt = %d, want 2", claim2.Attempt)
		}
		if claim2.Token == claim1.Token {
			t.Error("reclaim reused the expired claim's token")
		}
	})

	t.Run("retry_backoff_gates_then_reclaims_with_fresh_token",
		func(t *testing.T) {
			// Given a failed attempt whose backoff was recorded under its
			// claim, When a redelivery arrives during the backoff, Then it is
			// refused with the exact remaining wait (and not terminal);
			// When the backoff elapses, Then the invocation is reclaimed as
			// the next attempt with a fresh token.
			state := fx.NewState(t, t.Name())

			claim1 := mustStartClaim(t, state)
			if !state.RecordFailure(
				conformanceInvocation, claim1, retryBackoff) {
				t.Fatal("RecordFailure refused the confirmed claim")
			}

			started, refused, wait, err := state.TryStart(
				conformanceInvocation, protectionHorizon)
			if err != nil {
				t.Fatalf("TryStart during backoff: %v", err)
			}
			if started {
				t.Error("invocation claimed while its retry backoff gates it")
			}
			if refused.Attempt != 1 || wait != retryBackoff {
				t.Errorf(
					"backoff refusal = (attempt %d, wait %s), want (1, %s)",
					refused.Attempt, wait, retryBackoff)
			}
			if state.IsTerminal(conformanceInvocation) {
				t.Error("a recorded failure is terminal")
			}

			fx.Advance(retryBackoff)
			claim2 := mustStartClaim(t, state)
			if claim2.Attempt != 2 {
				t.Errorf("post-backoff attempt = %d, want 2", claim2.Attempt)
			}
			if claim2.Token == claim1.Token {
				t.Error("post-backoff claim reused the failed claim's token")
			}
			if !state.MarkComplete(conformanceInvocation, claim2) {
				t.Error("reclaimed attempt could not complete")
			}
		})

	t.Run("crash_mid_attempt_reclaims_as_next_attempt", func(t *testing.T) {
		// Given a claimed attempt whose owner crashes (nothing is reported),
		// When the protection horizon elapses, Then a later delivery reclaims
		// the invocation as the next attempt with a fresh token, and the
		// crash alone never terminalized anything.
		state := fx.NewState(t, t.Name())

		claim1 := mustStartClaim(t, state)
		fx.Advance(protectionHorizon)

		if state.IsTerminal(conformanceInvocation) ||
			state.IsComplete(conformanceInvocation) {
			t.Fatal("a crashed attempt terminalized the invocation")
		}
		claim2 := mustStartClaim(t, state)
		if claim2.Attempt != 2 {
			t.Errorf("post-crash attempt = %d, want 2", claim2.Attempt)
		}
		if claim2.Token == claim1.Token {
			t.Error("post-crash reclaim reused the crashed claim's token")
		}
	})

	t.Run("try_start_never_writes_terminal_marker", func(t *testing.T) {
		// Given a fresh claim, Then neither the claim nor a refused
		// (protected) TryStart reads terminal; only an explicit transition on
		// the confirmed claim can terminalize, and the exhausted result is
		// never re-opened.
		state := fx.NewState(t, t.Name())

		claim := mustStartClaim(t, state)
		if state.IsTerminal(conformanceInvocation) ||
			state.IsComplete(conformanceInvocation) {
			t.Fatal("a fresh claim reads terminal")
		}

		started, _, _, err := state.TryStart(
			conformanceInvocation, protectionHorizon)
		if err != nil {
			t.Fatalf("TryStart: %v", err)
		}
		if started {
			t.Fatal("second claim started while the first is protected")
		}
		if state.IsTerminal(conformanceInvocation) ||
			state.IsComplete(conformanceInvocation) {
			t.Fatal("a refused TryStart terminalized the invocation")
		}

		if !state.MarkExhausted(conformanceInvocation, claim) {
			t.Fatal("MarkExhausted refused the confirmed claim")
		}
		if !state.IsTerminal(conformanceInvocation) ||
			state.IsComplete(conformanceInvocation) {
			t.Error("explicit exhaustion did not terminalize as exhausted")
		}

		started, refused, wait, err := state.TryStart(
			conformanceInvocation, protectionHorizon)
		if err != nil {
			t.Fatalf("TryStart after exhaustion: %v", err)
		}
		if started || refused.Attempt != 1 || wait != 0 {
			t.Errorf(
				"post-exhaustion TryStart = (started %v, attempt %d, wait %s), "+
					"want (false, 1, 0s): terminal is never re-opened",
				started, refused.Attempt, wait)
		}
	})

	t.Run("invalid_claim_rejected_by_every_cas_transition",
		func(t *testing.T) {
			// Given a live claim, When transitions present a zero claim, a
			// wrong attempt with the right token, or the right attempt with a
			// forged token, Then every CAS refuses them and the marker stays
			// owned by the confirmed claim — attempt AND token are both part
			// of the identity.
			state := fx.NewState(t, t.Name())

			claim := mustStartClaim(t, state)
			invalid := []struct {
				name  string
				claim invocation.Claim
			}{
				{"zero", invocation.Claim{}},
				{"wrong-attempt", invocation.Claim{
					Attempt: claim.Attempt + 1,
					Token:   claim.Token,
				}},
				{"forged-token", invocation.Claim{
					Attempt: claim.Attempt,
					Token:   "deadbeef",
				}},
			}

			for _, bad := range invalid {
				if state.MarkComplete(conformanceInvocation, bad.claim) {
					t.Errorf("%s claim completed the marker", bad.name)
				}
				if state.RecordFailure(
					conformanceInvocation, bad.claim, time.Second) {
					t.Errorf("%s claim recorded a failure", bad.name)
				}
				if state.MarkExhausted(conformanceInvocation, bad.claim) {
					t.Errorf("%s claim exhausted the marker", bad.name)
				}
			}

			if state.IsTerminal(conformanceInvocation) {
				t.Error("invalid transitions terminalized the invocation")
			}
			started, refused, wait, err := state.TryStart(
				conformanceInvocation, protectionHorizon)
			if err != nil {
				t.Fatalf("TryStart: %v", err)
			}
			if started || refused.Attempt != 1 || wait <= 0 {
				t.Errorf(
					"after invalid writes TryStart = (started %v, attempt %d, "+
						"wait %s), want (false, 1, >0): the confirmed claim "+
						"still owns the marker",
					started, refused.Attempt, wait)
			}
			if !state.MarkComplete(conformanceInvocation, claim) {
				t.Error("the confirmed claim lost its marker to invalid writes")
			}
		})

	t.Run("concurrent_claims_exclude_each_other", func(t *testing.T) {
		// Given two replicas holding views of ONE message, When both claim
		// the same invocation simultaneously behind a barrier, Then exactly
		// one claim starts; the refused replica observes the winner's live
		// attempt with a positive wait (leave pending), and only the
		// winner's claim owns the marker.
		stateA := fx.NewState(t, t.Name())
		stateB := fx.NewState(t, t.Name())

		var outcomes [2]claimOutcome
		raceBehindBarrier(
			func() {
				started, claim, wait, err := stateA.TryStart(
					conformanceInvocation, protectionHorizon)
				outcomes[0] = claimOutcome{
					started: started, claim: claim, wait: wait, err: err}
			},
			func() {
				started, claim, wait, err := stateB.TryStart(
					conformanceInvocation, protectionHorizon)
				outcomes[1] = claimOutcome{
					started: started, claim: claim, wait: wait, err: err}
			},
		)

		var winner invocation.Claim
		startedCount := 0
		for i, o := range outcomes {
			if o.err != nil {
				t.Fatalf(
					"racing TryStart %d: claim outcome must be determinate: %v",
					i, o.err)
			}
			if o.claim.Attempt != 1 {
				t.Errorf("racing TryStart %d attempt = %d, want 1",
					i, o.claim.Attempt)
			}
			if o.started {
				startedCount++
				if o.claim.Token == "" {
					t.Errorf("winning claim %d carries no token", i)
				}
				if o.wait != 0 {
					t.Errorf("winning claim %d wait = %s, want 0", i, o.wait)
				}
				winner = o.claim
			} else if o.wait <= 0 {
				t.Errorf(
					"refused claim %d wait = %s, want > 0: the winner's live "+
						"claim protects the invocation",
					i, o.wait)
			}
		}
		if startedCount != 1 {
			t.Fatalf(
				"concurrent TryStart started %d claims, want exactly 1",
				startedCount)
		}

		if !stateA.MarkComplete(conformanceInvocation, winner) {
			t.Fatal("the single winning claim does not own the marker")
		}
		if !stateB.IsComplete(conformanceInvocation) {
			t.Error(
				"the refused replica cannot observe the winner's completion")
		}
	})

	t.Run("classification_claimed_exactly_once", func(t *testing.T) {
		// Given two views of the same message (first delivery and a
		// redelivery), When each claims the one-time classification, Then
		// exactly the first caller wins and every later caller counts
		// nothing.
		first := fx.NewState(t, t.Name())
		redelivery := fx.NewState(t, t.Name())

		claimed, err := first.ClaimClassification()
		if err != nil {
			t.Fatalf("ClaimClassification: %v", err)
		}
		if !claimed {
			t.Fatal("first delivery did not win the classification claim")
		}

		claimed, err = redelivery.ClaimClassification()
		if err != nil {
			t.Fatalf("ClaimClassification (redelivery): %v", err)
		}
		if claimed {
			t.Error("redelivery won a second classification claim")
		}

		claimed, err = first.ClaimClassification()
		if err != nil {
			t.Fatalf("ClaimClassification (repeat): %v", err)
		}
		if claimed {
			t.Error("repeated claim on the first view succeeded")
		}
	})

	t.Run("schedule_descriptor_pins_on_first_admission", func(t *testing.T) {
		// Given a schedule occurrence admitted under the current template,
		// When a later delivery proposes a CHANGED template for the same
		// schedule name, Then the pinned descriptor owns the message: the
		// caller adopts it (never re-pins), and completion under the pinned
		// contract is terminal for any other proposal.
		desc1 := invocation.ScheduleDescriptor{
			Schedule: "nightly",
			Handler:  "mod.run",
			Timeout:  30 * time.Second,
			Retries:  2,
		}
		desc2 := invocation.ScheduleDescriptor{
			Schedule: "nightly",
			Handler:  "mod.other",
			Timeout:  10 * time.Second,
			Retries:  0,
		}
		invocationFor := func(d invocation.ScheduleDescriptor) string {
			return "conformance/" + d.Handler
		}

		state := fx.NewState(t, t.Name())
		adm, err := state.TryStartScheduled(
			desc1, protectionMargin,
			invocation.ScheduleRejectionNone, invocationFor)
		if err != nil {
			t.Fatalf("TryStartScheduled (first admission): %v", err)
		}
		if !adm.Started || adm.Claim.Attempt != 1 ||
			adm.Descriptor != desc1 {
			t.Fatalf(
				"first admission = (started %v, attempt %d, desc %+v), "+
					"want (true, 1, desc1)",
				adm.Started, adm.Claim.Attempt, adm.Descriptor)
		}
		if d, ok := state.ScheduleDescriptor(); !ok || d != desc1 {
			t.Fatalf("ScheduleDescriptor = (%+v, %v), want (desc1, true)", d, ok)
		}

		redelivery := fx.NewState(t, t.Name())
		adm2, err := redelivery.TryStartScheduled(
			desc2, protectionMargin,
			invocation.ScheduleRejectionNone, invocationFor)
		if err != nil {
			t.Fatalf("TryStartScheduled (changed template): %v", err)
		}
		if adm2.Started {
			t.Error("changed template started while the first claim is live")
		}
		if adm2.Descriptor != desc1 {
			t.Errorf(
				"admission descriptor = %+v, want the pinned desc1", adm2.Descriptor)
		}
		if adm2.Wait <= 0 {
			t.Error("adopted admission does not report the live claim's wait")
		}
		if d, ok := redelivery.ScheduleDescriptor(); !ok || d != desc1 {
			t.Errorf(
				"ScheduleDescriptor after changed proposal = (%+v, %v), want desc1",
				d, ok)
		}

		if !state.MarkComplete(invocationFor(desc1), adm.Claim) {
			t.Fatal("the admitted claim could not complete")
		}
		adm3, err := redelivery.TryStartScheduled(
			desc2, protectionMargin,
			invocation.ScheduleRejectionNone, invocationFor)
		if err != nil {
			t.Fatalf("TryStartScheduled (after completion): %v", err)
		}
		if adm3.Started || adm3.Claim.Attempt != 0 ||
			adm3.Descriptor != desc1 {
			t.Errorf(
				"post-completion admission = (started %v, attempt %d, desc %+v), "+
					"want (false, 0, desc1): a completed pinned occurrence is "+
					"terminal for other proposals",
				adm3.Started, adm3.Claim.Attempt, adm3.Descriptor)
		}
		if d, ok := redelivery.ScheduleDescriptor(); !ok || d != desc1 {
			t.Errorf(
				"ScheduleDescriptor after completion = (%+v, %v), want desc1",
				d, ok)
		}
	})

	t.Run("schedule_rejection_reserved_exactly_once", func(t *testing.T) {
		// Given a reserve-only rejection of a never-admitted occurrence,
		// When a later delivery reserves a DIFFERENT kind, Then the first
		// reservation is authoritative; no descriptor is ever pinned, and
		// every admission attempt reports the reserved kind — even when the
		// caller itself proposes a rejection.
		state := fx.NewState(t, t.Name())
		adm, err := state.ReserveScheduleRejection(
			invocation.ScheduleRejectionObsolete)
		if err != nil {
			t.Fatalf("ReserveScheduleRejection: %v", err)
		}
		if !adm.Rejected ||
			adm.Rejection != invocation.ScheduleRejectionObsolete ||
			adm.Started || adm.InFlight {
			t.Fatalf(
				"first reservation = %+v, want Rejected with the obsolete kind",
				adm)
		}

		redelivery := fx.NewState(t, t.Name())
		adm2, err := redelivery.ReserveScheduleRejection(
			invocation.ScheduleRejectionInvalid)
		if err != nil {
			t.Fatalf("ReserveScheduleRejection (redelivery): %v", err)
		}
		if !adm2.Rejected ||
			adm2.Rejection != invocation.ScheduleRejectionObsolete {
			t.Errorf(
				"second reservation = %+v, want the first (obsolete) kind",
				adm2)
		}
		if _, ok := redelivery.ScheduleDescriptor(); ok {
			t.Error("a reserved occurrence pinned a descriptor")
		}

		desc := invocation.ScheduleDescriptor{
			Schedule: "nightly",
			Handler:  "mod.run",
			Timeout:  30 * time.Second,
			Retries:  2,
		}
		invocationFor := func(d invocation.ScheduleDescriptor) string {
			return "conformance/" + d.Handler
		}
		adm3, err := redelivery.TryStartScheduled(
			desc, protectionMargin,
			invocation.ScheduleRejectionNone, invocationFor)
		if err != nil {
			t.Fatalf("TryStartScheduled (proposal after reservation): %v", err)
		}
		if !adm3.Rejected ||
			adm3.Rejection != invocation.ScheduleRejectionObsolete {
			t.Errorf(
				"admission after reservation = %+v, want Rejected (obsolete)",
				adm3)
		}
		if adm3.Started || adm3.Claim.Attempt != 0 {
			t.Errorf(
				"rejected admission = (started %v, attempt %d), want "+
					"(false, 0): a reserved occurrence never claims",
				adm3.Started, adm3.Claim.Attempt)
		}

		adm4, err := redelivery.TryStartScheduled(
			desc, protectionMargin,
			invocation.ScheduleRejectionInvalid, invocationFor)
		if err != nil {
			t.Fatalf("TryStartScheduled (caller rejection after reservation): %v",
				err)
		}
		if !adm4.Rejected ||
			adm4.Rejection != invocation.ScheduleRejectionObsolete {
			t.Errorf(
				"caller-proposed rejection = %+v, want the stored (obsolete) kind",
				adm4)
		}
		if adm4.Started || adm4.Claim.Attempt != 0 {
			t.Errorf(
				"caller-proposed rejection = (started %v, attempt %d), want "+
					"(false, 0): a reserved occurrence never claims",
				adm4.Started, adm4.Claim.Attempt)
		}
		if _, ok := redelivery.ScheduleDescriptor(); ok {
			t.Error("a reserved occurrence ever pinned a descriptor")
		}
	})

	t.Run("active_admission_beats_rejection", func(t *testing.T) {
		// Given a live admitted occurrence (descriptor pinned, claim running),
		// When a replica that can propose nothing reserves a rejection, Then
		// the rejection is refused: nothing is written, the message reports
		// in-flight (pending, never ACK/DLQ), and the pinned descriptor
		// survives — including when the rejection arrives as an admission
		// proposal.
		desc := invocation.ScheduleDescriptor{
			Schedule: "nightly",
			Handler:  "mod.run",
			Timeout:  30 * time.Second,
			Retries:  2,
		}
		invocationFor := func(d invocation.ScheduleDescriptor) string {
			return "conformance/" + d.Handler
		}

		state := fx.NewState(t, t.Name())
		adm, err := state.TryStartScheduled(
			desc, protectionMargin,
			invocation.ScheduleRejectionNone, invocationFor)
		if err != nil {
			t.Fatalf("TryStartScheduled: %v", err)
		}
		if !adm.Started || adm.Descriptor != desc {
			t.Fatalf("admission = %+v, want Started with desc", adm)
		}

		other := fx.NewState(t, t.Name())
		reserved, err := other.ReserveScheduleRejection(
			invocation.ScheduleRejectionInvalid)
		if err != nil {
			t.Fatalf("ReserveScheduleRejection against a live admission: %v", err)
		}
		if reserved.Rejected {
			t.Fatal("a rejection was accepted against a live admission")
		}
		if !reserved.InFlight || reserved.Started {
			t.Errorf(
				"reserve-only disposition = %+v, want InFlight pending", reserved)
		}
		if d, ok := other.ScheduleDescriptor(); !ok || d != desc {
			t.Errorf(
				"ScheduleDescriptor after refused rejection = (%+v, %v), want desc",
				d, ok)
		}

		adm2, err := other.TryStartScheduled(
			desc, protectionMargin,
			invocation.ScheduleRejectionInvalid, invocationFor)
		if err != nil {
			t.Fatalf("TryStartScheduled (rejection proposal): %v", err)
		}
		if adm2.Rejected {
			t.Errorf("rejection proposal rejected a live admission: %+v", adm2)
		}
		if adm2.Descriptor != desc {
			t.Errorf(
				"rejection proposal descriptor = %+v, want the pinned desc",
				adm2.Descriptor)
		}
		if adm2.Started || adm2.Wait <= 0 {
			t.Errorf(
				"rejection proposal disposition = %+v, want pending on the live "+
					"claim's protection",
				adm2)
		}

		adm3, err := other.TryStartScheduled(
			desc, protectionMargin,
			invocation.ScheduleRejectionNone, invocationFor)
		if err != nil {
			t.Fatalf("TryStartScheduled (plain proposal after refusal): %v", err)
		}
		if adm3.Rejected || adm3.Descriptor != desc {
			t.Errorf(
				"plain proposal after refused rejection = %+v, want the pinned "+
					"descriptor still owning the message",
				adm3)
		}
		if adm3.Started || adm3.Wait <= 0 {
			t.Errorf(
				"plain proposal disposition = (started %v, wait %s), want "+
					"(false, >0): the pinned active claim still protects the "+
					"message",
				adm3.Started, adm3.Wait)
		}
	})

	t.Run("concurrent_schedule_admissions_single_winner",
		func(t *testing.T) {
			// Given two replicas proposing DIFFERENT descriptors for one
			// schedule occurrence, When both admit simultaneously behind a
			// barrier, Then exactly one proposal wins and pins its OWN
			// descriptor; the loser adopts the winner's descriptor, reports
			// the winner's live attempt with a positive wait (pending, never
			// rejected, never started under its own proposal), and a fresh
			// view reads the single pinned winner.
			descA := invocation.ScheduleDescriptor{
				Schedule: "nightly",
				Handler:  "mod.run",
				Timeout:  30 * time.Second,
				Retries:  2,
			}
			descB := invocation.ScheduleDescriptor{
				Schedule: "nightly",
				Handler:  "mod.other",
				Timeout:  10 * time.Second,
				Retries:  0,
			}
			invocationFor := func(d invocation.ScheduleDescriptor) string {
				return "conformance/" + d.Handler
			}
			stateA := fx.NewState(t, t.Name())
			stateB := fx.NewState(t, t.Name())

			var outcomes [2]admissionOutcome
			admit := func(idx int, state invocation.State,
				proposal invocation.ScheduleDescriptor,
			) {
				adm, err := state.TryStartScheduled(
					proposal, protectionMargin,
					invocation.ScheduleRejectionNone, invocationFor)
				outcomes[idx] = admissionOutcome{
					proposal:   proposal,
					descriptor: adm.Descriptor,
					started:    adm.Started,
					claim:      adm.Claim,
					wait:       adm.Wait,
					rejected:   adm.Rejected,
					inFlight:   adm.InFlight,
					err:        err,
				}
			}
			raceBehindBarrier(
				func() { admit(0, stateA, descA) },
				func() { admit(1, stateB, descB) },
			)

			var winner, loser *admissionOutcome
			startedCount := 0
			for i := range outcomes {
				o := &outcomes[i]
				if o.err != nil {
					t.Fatalf(
						"racing TryStartScheduled %d: outcome must be "+
							"determinate: %v",
						i, o.err)
				}
				if o.rejected {
					t.Errorf(
						"racing admission %d reported Rejected against a "+
							"never-reserved occurrence",
						i)
				}
				if o.started {
					startedCount++
					winner = o
				} else {
					loser = o
				}
			}
			if startedCount != 1 {
				t.Fatalf(
					"concurrent TryStartScheduled started %d admissions, "+
						"want exactly 1",
					startedCount)
			}

			if winner.claim.Attempt != 1 || winner.wait != 0 {
				t.Errorf(
					"winner claim = (attempt %d, wait %s), want (1, 0s)",
					winner.claim.Attempt, winner.wait)
			}
			if winner.descriptor != winner.proposal {
				t.Errorf(
					"winner pinned %+v, want its own proposal %+v",
					winner.descriptor, winner.proposal)
			}

			if loser.descriptor != winner.descriptor {
				t.Errorf(
					"loser adopted descriptor %+v, want the winner's %+v",
					loser.descriptor, winner.descriptor)
			}
			if loser.descriptor == loser.proposal {
				t.Errorf(
					"loser kept its own proposal %+v instead of adopting the "+
						"winner",
					loser.proposal)
			}
			if loser.claim.Attempt != 1 {
				t.Errorf(
					"loser reports attempt %d, want the winner's attempt 1",
					loser.claim.Attempt)
			}
			if loser.wait <= 0 {
				t.Errorf(
					"loser wait = %s, want > 0: pending on the winner's live "+
						"claim",
					loser.wait)
			}
			if loser.inFlight {
				t.Error(
					"loser reported InFlight; a protected adoption must report " +
						"its wait instead")
			}

			pinned, ok := fx.NewState(t, t.Name()).ScheduleDescriptor()
			if !ok || pinned != winner.descriptor {
				t.Errorf(
					"ScheduleDescriptor = (%+v, %v), want the single winner's "+
						"%+v",
					pinned, ok, winner.descriptor)
			}
		})

	t.Run("protected_skip_reports_wait_not_terminal", func(t *testing.T) {
		// Given a live claim (this or another replica), When a second replica
		// attempts the invocation, Then the claim is refused without error
		// with a bounded positive wait and the existing attempt — and the
		// protected skip never reads terminal, so the caller leaves the
		// message pending instead of ACKing or DLQing it.
		state := fx.NewState(t, t.Name())
		mustStartClaim(t, state)

		started, refused, wait, err := state.TryStart(
			conformanceInvocation, protectionHorizon)
		if err != nil {
			t.Fatalf("TryStart while protected: %v", err)
		}
		if started {
			t.Fatal("protected invocation was claimed by a second replica")
		}
		if refused.Attempt != 1 {
			t.Errorf("protected refusal attempt = %d, want 1", refused.Attempt)
		}
		if wait <= 0 || wait > protectionHorizon {
			t.Errorf(
				"protected wait = %s, want in (0, %s]", wait, protectionHorizon)
		}
		if state.IsTerminal(conformanceInvocation) ||
			state.IsComplete(conformanceInvocation) {
			t.Error("a protected skip reads terminal")
		}
	})

	t.Run("trace_lineage_recorded_and_read_back", func(t *testing.T) {
		// Given an invocation with no recorded lineage, When attempts record
		// compact trace lineage, Then later reads (including from a
		// redelivery's view) return the most recent value, an empty lineage
		// is a no-op, and trace writes never disturb lifecycle eligibility.
		const (
			firstLineage  = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
			latestLineage = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01"
		)
		state := fx.NewState(t, t.Name())

		if got := state.TraceReference(conformanceInvocation); got != "" {
			t.Fatalf("fresh invocation lineage = %q, want empty", got)
		}
		state.RecordTrace(conformanceInvocation, firstLineage)
		if got := state.TraceReference(conformanceInvocation); got != firstLineage {
			t.Errorf("lineage after first record = %q, want %q", got, firstLineage)
		}

		state.RecordTrace(conformanceInvocation, latestLineage)
		if got := state.TraceReference(conformanceInvocation); got != latestLineage {
			t.Errorf("lineage after retry record = %q, want %q", got, latestLineage)
		}

		state.RecordTrace(conformanceInvocation, "")
		if got := state.TraceReference(conformanceInvocation); got != latestLineage {
			t.Errorf(
				"lineage after empty record = %q, want %q (empty is a no-op)",
				got, latestLineage)
		}

		redelivery := fx.NewState(t, t.Name())
		got := redelivery.TraceReference(conformanceInvocation)
		if got != latestLineage {
			t.Errorf("redelivery lineage = %q, want %q (durable)", got, latestLineage)
		}

		claim := mustStartClaim(t, state)
		if claim.Attempt != 1 {
			t.Errorf(
				"trace writes disturbed eligibility: attempt = %d, want 1",
				claim.Attempt)
		}
	})

	t.Run("distinct_invocations_on_one_delivery_progress_independently",
		func(t *testing.T) {
			// Given ONE delivery holding two distinct "<app>/<handler>"
			// invocation IDs, When both are claimed simultaneously behind a
			// barrier, Then each distinct ID wins ITS OWN attempt-1 claim
			// (attempts are per-invocation; distinct IDs never contend).
			// When the outcomes are then applied concurrently — MarkComplete
			// on one, RecordFailure on the other — Then each transition lands
			// only on its own invocation: the completed ID reads
			// terminal-complete, the failed ID reads backoff-gated
			// (non-terminal, its own attempt, the exact recorded wait) from a
			// fresh view of the same delivery. After the backoff elapses the
			// failed ID reclaims as ITS next attempt with a fresh token and
			// exhausts independently, while the completed ID stays complete.
			// Concurrent trace lineage records on both IDs are each read back
			// without disturbing that terminal split.
			const (
				invComplete = "conformance/alpha"
				invFailure  = "conformance/beta"
			)
			stateA := fx.NewState(t, t.Name())
			stateB := fx.NewState(t, t.Name())

			// Phase 1: barrier-concurrent TryStart on the two distinct IDs.
			var starts [2]claimOutcome
			raceBehindBarrier(
				func() {
					started, claim, wait, err := stateA.TryStart(
						invComplete, protectionHorizon)
					starts[0] = claimOutcome{
						started: started, claim: claim, wait: wait, err: err}
				},
				func() {
					started, claim, wait, err := stateB.TryStart(
						invFailure, protectionHorizon)
					starts[1] = claimOutcome{
						started: started, claim: claim, wait: wait, err: err}
				},
			)
			var claims [2]invocation.Claim
			for i, o := range starts {
				if o.err != nil {
					t.Fatalf(
						"racing TryStart %d on a distinct ID: claim outcome "+
							"must be determinate: %v", i, o.err)
				}
				if !o.started {
					t.Fatalf(
						"racing TryStart %d on a distinct invocation ID was "+
							"refused; distinct IDs on one delivery must not "+
							"contend", i)
				}
				if o.claim.Attempt != 1 {
					t.Errorf(
						"distinct ID %d attempt = %d, want 1 (attempts are "+
							"per-invocation)", i, o.claim.Attempt)
				}
				if o.claim.Token == "" {
					t.Errorf("distinct ID %d claim carries no token", i)
				}
				if o.wait != 0 {
					t.Errorf("distinct ID %d wait = %s, want 0", i, o.wait)
				}
				claims[i] = o.claim
			}

			// Phase 2: barrier-concurrent outcomes — completion on one ID,
			// a recorded retry failure on the other.
			var completed, failed bool
			raceBehindBarrier(
				func() {
					completed = stateA.MarkComplete(invComplete, claims[0])
				},
				func() {
					failed = stateB.RecordFailure(
						invFailure, claims[1], retryBackoff)
				},
			)
			if !completed {
				t.Fatal(
					"MarkComplete refused the confirmed claim on the " +
						"completing ID")
			}
			if !failed {
				t.Fatal(
					"RecordFailure refused the confirmed claim on the " +
						"failing ID")
			}

			// Each outcome landed only on its own invocation: the completed
			// ID is terminal-complete, the failed ID is backoff-gated with
			// its own attempt, and a fresh view of the same delivery observes
			// the same split.
			if !stateA.IsComplete(invComplete) || !stateA.IsTerminal(invComplete) {
				t.Error(
					"completing ID does not read complete+terminal after " +
						"its concurrent transition")
			}
			if stateA.IsComplete(invFailure) || stateA.IsTerminal(invFailure) {
				t.Error(
					"the concurrent completion leaked onto the failing ID")
			}
			started, refused, wait, err := stateA.TryStart(
				invComplete, protectionHorizon)
			if err != nil {
				t.Fatalf("TryStart (completed ID): %v", err)
			}
			if started || refused.Attempt != 0 || wait != 0 {
				t.Errorf(
					"completed ID TryStart = (started %v, attempt %d, wait "+
						"%s), want (false, 0, 0s): terminal complete",
					started, refused.Attempt, wait)
			}
			started, refused, wait, err = stateA.TryStart(
				invFailure, protectionHorizon)
			if err != nil {
				t.Fatalf("TryStart (failing ID): %v", err)
			}
			if started {
				t.Error(
					"failing ID was claimed while its recorded backoff gates " +
						"it")
			}
			if refused.Attempt != 1 || wait != retryBackoff {
				t.Errorf(
					"failing ID refusal = (attempt %d, wait %s), want "+
						"(1, %s): its own attempt and backoff",
					refused.Attempt, wait, retryBackoff)
			}
			redelivery := fx.NewState(t, t.Name())
			if !redelivery.IsComplete(invComplete) ||
				redelivery.IsTerminal(invFailure) {
				t.Error(
					"a fresh view of the delivery does not observe the " +
						"independent terminal split")
			}

			// Phase 3: the backoff elapses; the failed ID reclaims as ITS
			// next attempt with a fresh token and exhausts independently.
			fx.Advance(retryBackoff)
			started, claim2, wait, err := stateB.TryStart(
				invFailure, protectionHorizon)
			if err != nil {
				t.Fatalf("post-backoff TryStart (failing ID): %v", err)
			}
			if !started || claim2.Attempt != 2 || wait != 0 {
				t.Errorf(
					"post-backoff reclaim = (started %v, attempt %d, wait "+
						"%s), want (true, 2, 0s)",
					started, claim2.Attempt, wait)
			}
			if claim2.Token == claims[1].Token {
				t.Error("post-backoff reclaim reused the failed claim's token")
			}
			if !stateB.MarkExhausted(invFailure, claim2) {
				t.Fatal(
					"MarkExhausted refused the reclaimed claim on the " +
						"failing ID")
			}
			if !stateB.IsTerminal(invFailure) || stateB.IsComplete(invFailure) {
				t.Error(
					"failing ID does not read terminal-exhausted after " +
						"MarkExhausted")
			}
			if !stateA.IsComplete(invComplete) || !stateA.IsTerminal(invComplete) {
				t.Error(
					"the sibling's exhaustion disturbed the completed ID")
			}
			started, refused, wait, err = stateB.TryStart(
				invFailure, protectionHorizon)
			if err != nil {
				t.Fatalf("TryStart (exhausted ID): %v", err)
			}
			if started || refused.Attempt != 2 || wait != 0 {
				t.Errorf(
					"exhausted ID TryStart = (started %v, attempt %d, wait "+
						"%s), want (false, 2, 0s): terminal exhausted",
					started, refused.Attempt, wait)
			}

			// Phase 4: barrier-concurrent trace lineage records on both IDs,
			// each read back from a fresh view, with the terminal split
			// undisturbed.
			const (
				lineageA = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
				lineageB = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01"
			)
			raceBehindBarrier(
				func() { stateA.RecordTrace(invComplete, lineageA) },
				func() { stateB.RecordTrace(invFailure, lineageB) },
			)
			finalView := fx.NewState(t, t.Name())
			if got := finalView.TraceReference(invComplete); got != lineageA {
				t.Errorf(
					"completed ID lineage = %q, want %q (concurrent "+
						"per-ID record)", got, lineageA)
			}
			if got := finalView.TraceReference(invFailure); got != lineageB {
				t.Errorf(
					"failing ID lineage = %q, want %q (concurrent per-ID "+
						"record)", got, lineageB)
			}
			if !finalView.IsComplete(invComplete) ||
				!finalView.IsTerminal(invFailure) ||
				finalView.IsComplete(invFailure) {
				t.Error(
					"concurrent trace records disturbed the terminal split")
			}
		})
}

// mustStartClaim claims the conformance invocation for a fresh attempt and
// asserts the full confirmed-claim shape: started, a valid attempt/token
// claim, and no wait. It returns the confirmed claim.
func mustStartClaim(t *testing.T, state invocation.State) invocation.Claim {
	t.Helper()
	started, claim, wait, err := state.TryStart(
		conformanceInvocation, protectionHorizon)
	if err != nil {
		t.Fatalf("TryStart: claim outcome must be determinate: %v", err)
	}
	if !started {
		t.Fatalf(
			"TryStart = (started false, attempt %d, wait %s), want a fresh "+
				"confirmed claim on an eligible invocation",
			claim.Attempt, wait)
	}
	if claim.Attempt < 1 {
		t.Fatalf("confirmed claim attempt = %d, want >= 1", claim.Attempt)
	}
	if claim.Token == "" {
		t.Fatal("confirmed claim carries no token")
	}
	if wait != 0 {
		t.Fatalf("confirmed claim wait = %s, want 0", wait)
	}
	return claim
}

// raceBehindBarrier releases two prepared attempts at the same moment: each
// goroutine signals ready, both block until the shared release channel
// closes, and the helper returns only after both attempts finished (so the
// caller may read results they wrote without further synchronization).
// Channel synchronization only — no timers, no sleeps.
func raceBehindBarrier(attemptA, attemptB func()) {
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	finished := make(chan struct{}, 2)
	attempt := func(run func()) {
		ready <- struct{}{}
		<-release
		run()
		finished <- struct{}{}
	}
	go attempt(attemptA)
	go attempt(attemptB)
	<-ready
	<-ready
	close(release)
	<-finished
	<-finished
}

// claimOutcome is one racing replica's TryStart result.
type claimOutcome struct {
	started bool
	claim   invocation.Claim
	wait    time.Duration
	err     error
}

// admissionOutcome is one racing replica's TryStartScheduled result;
// proposal records what that replica offered, to tell a winner pinning its
// own descriptor from a loser adopting the winner's.
type admissionOutcome struct {
	proposal   invocation.ScheduleDescriptor
	descriptor invocation.ScheduleDescriptor
	started    bool
	claim      invocation.Claim
	wait       time.Duration
	rejected   bool
	inFlight   bool
	err        error
}
