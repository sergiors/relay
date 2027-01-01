//go:build integration && nats

package nats_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	broker "relay/internal/broker"
	brokernats "relay/internal/broker/nats"
	"relay/internal/delivery"
	"relay/internal/dlq"
	"relay/internal/invocation"
	"relay/internal/runner"
	"relay/internal/runtime"
	"relay/internal/schedule"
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
			const planted = `{"schema":2,"descriptor":{` +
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
			planted: `{"schema":2,"settlement_authorized":true,` +
				`"invocations":{"orders/run":{"attempt":1,` +
				`"token":"tok","phase":"running",` +
				`"deadline_ms":9999999999999}}}`,
		},
		{
			name: "descriptor without terminal invocation",
			planted: `{"schema":2,"settlement_authorized":true,` +
				`"descriptor":{"schedule":"s","handler":"h",` +
				`"timeout_ms":1000,"retries":0}}`,
		},
		{
			name:    "unsupported schema",
			planted: `{"schema":99,"settlement_authorized":true}`,
		},
		{
			name:    "unknown field",
			planted: `{"schema":2,"settlement_authorized":true,"surprise":1}`,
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

// --- Persisted schedule-rejection preflight disposition ---

// schedulePreflightGateMode selects the controlled image-preflight outcome
// a schedulePreflightGateExecutor reports.
type schedulePreflightGateMode int

const (
	schedulePreflightMissing schedulePreflightGateMode = iota
	schedulePreflightTimeout
)

// schedulePreflightGateExecutor models the runner's optional image checker.
type schedulePreflightGateExecutor struct {
	mu     sync.Mutex
	mode   schedulePreflightGateMode
	checks int
	calls  int
}

func (e *schedulePreflightGateExecutor) CheckExecutionImage(
	_ context.Context, prepared *runtime.Prepared,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.checks++
	switch e.mode {
	case schedulePreflightMissing:
		return fmt.Errorf("inspect image %q: %w",
			prepared.Image, runtime.ErrImageNotFound)
	case schedulePreflightTimeout:
		return fmt.Errorf("inspect image %q: %w",
			prepared.Image, context.DeadlineExceeded)
	default:
		return nil
	}
}

func (e *schedulePreflightGateExecutor) Execute(
	context.Context, *runtime.Prepared, string, []byte, []string,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	return nil
}

func (e *schedulePreflightGateExecutor) counts() (checks, calls int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.checks, e.calls
}

// scheduleNoticeRecorder counts image-not-found hints.
type scheduleNoticeRecorder struct {
	mu    sync.Mutex
	names []string
}

func (r *scheduleNoticeRecorder) record(name string, _ *runtime.Prepared) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.names = append(r.names, name)
}

func (r *scheduleNoticeRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.names)
}

// schedulePreflightRunner builds a runner whose single app carries a
// currently valid schedule template (every-minute cron) for courses.
func schedulePreflightRunner(
	t *testing.T, exec runner.Executor,
) *runner.Runner {
	t.Helper()
	pf := runner.NewPrepared(app.App{
		Name: "courses",
		Template: &app.Template{
			Runtime: "nodejs24.x",
			Schedules: []app.Schedule{{
				Name:     "jobs.cleanup.handler",
				Handler:  "jobs.cleanup.handler",
				Cron:     "* * * * *",
				Location: time.UTC,
				Timeout:  time.Second,
				Retries:  0,
			}},
		},
	}, &runtime.Prepared{Name: "courses", Image: "x"}, exec)
	return runner.NewWithMetrics(
		[]*runner.PreparedApp{pf}, testutil.DiscardLogger(), nil)
}

// newScheduleConsumeScope mirrors newConsumeScope but wires the runner as
// the consumer's ScheduleRunner, the production schedule dispatch.
func newScheduleConsumeScope(t *testing.T, r *runner.Runner) *consumeScope {
	t.Helper()
	adm := requireAdmin(t)
	bucket, kv := newStateBucket(t, adm)
	h := newHarness(t, func(cfg *brokernats.Config) {
		cfg.KVBucket = bucket
		cfg.AckWait = 400 * time.Millisecond
	})
	h.ensureGroup()
	store := testutil.OpenState(t, testutil.NewStateDSN(t))
	return &consumeScope{
		harness: h,
		store:   store,
		bucket:  bucket,
		kv:      kv,
		consumer: newTransportConsumer(t, h.backend, broker.ConsumerConfig{
			Log:            h.log,
			MaxEventBytes:  1 << 20,
			DLQStore:       store,
			ScheduleRunner: r.InvokeOccurrence,
		}),
	}
}

// freshDeliveryState recreates a broker-backed delivery handle over the
// same durable record.
func freshDeliveryState(
	t *testing.T, ctx context.Context, scope *consumeScope,
	message brokernats.TransportMessage,
) brokernats.State {
	t.Helper()
	state, err := scope.harness.backend.InvocationState(
		ctx, message, scope.harness.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	return state
}

// requireDeliveryRejection asserts a fresh handle observes want as the
// persisted rejection, with no descriptor pinned.
func requireDeliveryRejection(
	t *testing.T, ctx context.Context, scope *consumeScope,
	message brokernats.TransportMessage, want invocation.ScheduleRejection,
) {
	t.Helper()
	state := freshDeliveryState(t, ctx, scope, message)
	kind, err := state.ScheduleRejection()
	if err != nil || kind != want {
		t.Fatalf("ScheduleRejection = (%v, %v), want %v", kind, err, want)
	}
	if _, ok := state.ScheduleDescriptor(); ok {
		t.Fatal("descriptor pinned, want none (no admission)")
	}
}

// TestConsumeSchedulePersistedRejectionPreflight pins the persisted
// rejection contract against real JetStream through the real Consume loop
// and runner: a rejection persisted by an earlier delivery stays
// authoritative when the occurrence is redelivered under a currently valid
// template while image preflight reports the image missing or times out.
// The seeded obsolete occurrence is ACK-settled and never dead-lettered;
// the seeded invalid occurrence takes the existing placeholder DLQ path
// exactly once; an occurrence with no persisted rejection stays pending
// across JetStream redeliveries. No delivery runs the handler, claims an
// attempt, pins a descriptor, or mutates the persisted rejection, and a
// recreated-handle delivery retains the same disposition.
func TestConsumeSchedulePersistedRejectionPreflight(t *testing.T) {
	occ := schedule.Occurrence{
		App:         "courses",
		Schedule:    "jobs.cleanup.handler",
		Handler:     "jobs.cleanup.handler",
		ScheduledAt: time.Date(2026, 9, 1, 8, 0, 0, 0, time.UTC),
	}
	for _, tc := range []struct {
		name      string
		rejection invocation.ScheduleRejection
		mode      schedulePreflightGateMode
		wantErr   error
	}{
		{
			name:      "obsolete/missing image",
			rejection: invocation.ScheduleRejectionObsolete,
			mode:      schedulePreflightMissing,
			wantErr:   invocation.ErrInvocationObsolete,
		},
		{
			name:      "obsolete/preflight timeout",
			rejection: invocation.ScheduleRejectionObsolete,
			mode:      schedulePreflightTimeout,
			wantErr:   invocation.ErrInvocationObsolete,
		},
		{
			name:      "invalid/missing image",
			rejection: invocation.ScheduleRejectionInvalid,
			mode:      schedulePreflightMissing,
			wantErr:   invocation.ErrScheduleInvalid,
		},
		{
			name:      "invalid/preflight timeout",
			rejection: invocation.ScheduleRejectionInvalid,
			mode:      schedulePreflightTimeout,
			wantErr:   invocation.ErrScheduleInvalid,
		},
		{
			name:      "absent/missing image",
			rejection: invocation.ScheduleRejectionNone,
			mode:      schedulePreflightMissing,
			wantErr:   invocation.ErrInvocationNotEligible,
		},
		{
			name:      "absent/preflight timeout",
			rejection: invocation.ScheduleRejectionNone,
			mode:      schedulePreflightTimeout,
			wantErr:   invocation.ErrInvocationNotEligible,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &schedulePreflightGateExecutor{mode: tc.mode}
			r := schedulePreflightRunner(t, exec)
			notices := &scheduleNoticeRecorder{}
			r.SetImageNotFoundNotifier(notices.record)
			scope := newScheduleConsumeScope(t, r)
			ctx, cancel := context.WithTimeout(
				t.Context(), operationTimeout)
			defer cancel()

			envelope, err := occ.Envelope()
			if err != nil {
				t.Fatalf("schedule envelope: %v", err)
			}
			identity := scope.publishEvent(t, string(envelope))
			message := scope.acquireDelivery(t, ctx)
			if message.Identity != identity {
				t.Fatalf("acquired identity = %s, want %s",
					message.Identity, identity)
			}

			// Given: the persisted rejection (when seeded) is reserved
			// through the broker-backed state before the consume loop
			// creates its own delivery handle.
			if tc.rejection != invocation.ScheduleRejectionNone {
				seed := freshDeliveryState(t, ctx, scope, message)
				admission, err := seed.ReserveScheduleRejection(
					tc.rejection)
				if err != nil || !admission.Rejected ||
					admission.Rejection != tc.rejection {
					t.Fatalf("ReserveScheduleRejection = (%+v, %v), "+
						"want the reserved rejection", admission, err)
				}
			}
			requireDeliveryRejection(t, ctx, scope, message, tc.rejection)

			var eventDispatches atomic.Int64
			run := scope.run(t, func(
				context.Context, string, map[string]any,
			) error {
				eventDispatches.Add(1)
				return errors.New("event handler must not run for " +
					"a schedule occurrence")
			})

			if tc.rejection == invocation.ScheduleRejectionNone {
				// Then: with no persisted rejection the delivery
				// stays pending across genuine JetStream
				// redeliveries and writes no invocation state.
				testutil.WaitFor(t, operationTimeout,
					"absent rejection redelivered and pending",
					func() bool {
						checks, _ := exec.counts()
						return checks >= 2 &&
							scope.harness.consumerInfo().
								NumAckPending == 1
					})
				if got := eventDispatches.Load(); got != 0 {
					t.Fatalf("event dispatches = %d, want 0", got)
				}
				if checks, calls := exec.counts(); checks < 2 ||
					calls != 0 {
					t.Fatalf("checks=%d calls=%d, want >=2/0",
						checks, calls)
				}
				if tc.mode == schedulePreflightMissing &&
					notices.count() == 0 {
					t.Fatal("missing image on the pending path " +
						"must signal image loss at least once")
				}
				if tc.mode == schedulePreflightTimeout &&
					notices.count() != 0 {
					t.Fatalf("notices = %d, want 0 for a "+
						"preflight timeout", notices.count())
				}
				if records := scope.records(t); len(records) != 0 {
					t.Fatalf("pending delivery wrote %d invocation "+
						"records, want none", len(records))
				}
				if rows := scope.rows(t); len(rows) != 0 {
					t.Fatalf("DLQ rows = %d, want 0", len(rows))
				}
				run.stop(t)

				// When: redelivered on a recreated handle.
				checksBefore, _ := exec.counts()
				handle := freshDeliveryState(t, ctx, scope, message)
				err := r.InvokeOccurrence(
					invocation.WithState(ctx, handle),
					identity.String(), occ, occ.Payload())
				if !errors.Is(err, tc.wantErr) ||
					errors.Is(err, invocation.ErrInvocationObsolete) ||
					errors.Is(err, invocation.ErrScheduleInvalid) {
					t.Fatalf("redelivery error = %v, want pending "+
						"only", err)
				}
				if checks, calls := exec.counts(); checks !=
					checksBefore+1 || calls != 0 {
					t.Fatalf("after redelivery checks=%d calls=%d, "+
						"want %d/0", checks, calls, checksBefore+1)
				}
				if records := scope.records(t); len(records) != 0 {
					t.Fatalf("redelivery wrote %d invocation "+
						"records, want none", len(records))
				}
				if rows := scope.rows(t); len(rows) != 0 {
					t.Fatalf("DLQ rows after redelivery = %d, "+
						"want 0", len(rows))
				}
				return
			}

			// Then: the persisted rejection wins over preflight; the
			// delivery settles terminally via the existing
			// authorization + ACK/DLQ settlement path.
			testutil.WaitFor(t, operationTimeout,
				"persisted rejection disposition settled",
				func() bool {
					if scope.harness.consumerInfo().
						NumAckPending != 0 ||
						scope.harness.streamInfo().
							State.Msgs != 0 {
						return false
					}
					record, ok := scope.observedRecord()
					if !ok || !record.SettlementAuthorized ||
						record.AckEvidence == nil ||
						len(*record.AckEvidence) == 0 ||
						string(*record.AckEvidence) == "null" {
						return false
					}
					if tc.rejection ==
						invocation.ScheduleRejectionInvalid {
						rows := scope.rows(t)
						return len(rows) == 1 &&
							rows[0].SettledAt != ""
					}
					return true
				})
			if got := eventDispatches.Load(); got != 0 {
				t.Fatalf("event dispatches = %d, want 0", got)
			}
			if checks, calls := exec.counts(); checks < 1 || calls != 0 {
				t.Fatalf("checks=%d calls=%d, want >=1/0", checks, calls)
			}
			if got := notices.count(); got != 0 {
				t.Fatalf("notices = %d, want 0 for a terminal "+
					"persisted rejection", got)
			}
			record := scope.recordJSON(t)
			if !record.SettlementAuthorized || record.AckEvidence == nil ||
				len(record.Invocations) != 0 {
				t.Fatalf("record = %+v, want durable authorization "+
					"and ACK evidence with no invocations", record)
			}
			scope.requireDisposition(t, identity, delivery.Settled)
			requireDeliveryRejection(t, ctx, scope, message, tc.rejection)
			rows := scope.rows(t)
			if tc.rejection == invocation.ScheduleRejectionInvalid {
				if len(rows) != 1 {
					t.Fatalf("DLQ rows = %d, want exactly 1",
						len(rows))
				}
				row := rows[0]
				if row.App != dlq.NoHandler ||
					row.Handler != dlq.NoHandler ||
					row.HandlerAttempts != 0 ||
					row.ReplayPayload != nil || row.Replayable() ||
					row.SettledAt == "" ||
					row.SourceMessageID != identity.String() {
					t.Fatalf("invalid DLQ row = %+v, want a "+
						"settled zero-attempt non-replayable "+
						"placeholder for this delivery", row)
				}
			} else if len(rows) != 0 {
				t.Fatalf("DLQ rows = %d, want 0 (obsolete is ACKed, "+
					"never dead-lettered)", len(rows))
			}
			run.stop(t)

			// When: redelivered on a recreated handle (a settled
			// delivery cannot be redelivered by JetStream, so the
			// retained disposition is proven by re-invoking the
			// runner over a fresh handle).
			checksBefore, _ := exec.counts()
			handle := freshDeliveryState(t, ctx, scope, message)
			err = r.InvokeOccurrence(
				invocation.WithState(ctx, handle),
				identity.String(), occ, occ.Payload())
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("redelivery error = %v, want %v "+
					"(disposition retained)", err, tc.wantErr)
			}
			if checks, calls := exec.counts(); checks != checksBefore+1 ||
				calls != 0 {
				t.Fatalf("after redelivery checks=%d calls=%d, "+
					"want %d/0", checks, calls, checksBefore+1)
			}
			if got := notices.count(); got != 0 {
				t.Fatalf("notices after redelivery = %d, want 0", got)
			}
			requireDeliveryRejection(t, ctx, scope, message, tc.rejection)
			if record := scope.recordJSON(t); len(record.Invocations) != 0 {
				t.Fatalf("invocations after redelivery = %+v, "+
					"want none", record.Invocations)
			}
			wantRows := 0
			if tc.rejection == invocation.ScheduleRejectionInvalid {
				wantRows = 1
			}
			if rows := scope.rows(t); len(rows) != wantRows {
				t.Fatalf("DLQ rows after redelivery = %d, want %d "+
					"(exactly once)", len(rows), wantRows)
			}
		})
	}
}
