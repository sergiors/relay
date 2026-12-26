//go:build !integration && !e2e

package runner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	brokerredis "relay/internal/broker/redis"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// TestHandleTwoExhaustedInvocationsCarryBothForDLQ characterizes the
// two-exhausted-invocation aggregate: a delivery matching two invocations where
// BOTH fail their last attempt (retries:0) in the SAME delivery must return one
// *HandlerExhaustedError carrying exactly both invocations with their own
// attempt counts. The stream layer derives one dead-letter row per listed
// invocation from that metadata (rows persisted before the source ACK), so the
// aggregate's membership is the row-count contract: exactly two entries here,
// never one and never three.
func TestHandleTwoExhaustedInvocationsCarryBothForDLQ(t *testing.T) {
	alpha := &countingExecutor{fail: true}
	beta := &countingExecutor{fail: true}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)
	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})

	var exhausted *brokerredis.HandlerExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("Handle = %v (%T), want *brokerredis.HandlerExhaustedError (all matched terminal, both exhausted)", err, err)
	}
	if !errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle = %v, want it to wrap ErrInvocationExhausted (stream routes to DLQ)", err)
	}
	want := map[string]int{
		"alpha/index.run": 1,
		"beta/index.run":  1,
	}
	got := map[string]int{}
	for _, iv := range exhausted.Invocations {
		got[iv.App+"/"+iv.Handler] = iv.Attempts
	}
	if len(got) != len(want) {
		t.Fatalf("exhausted invocations = %+v, want exactly %+v (one DLQ row each)", got, want)
	}
	for inv, attempts := range want {
		if got[inv] != attempts {
			t.Errorf("exhausted %s attempts = %d, want %d", inv, got[inv], attempts)
		}
	}
	if !prog.IsTerminal("alpha/index.run") || !prog.IsTerminal("beta/index.run") {
		t.Fatalf("terminal markers: alpha=%v beta=%v, want both terminal (exhausted)",
			prog.IsTerminal("alpha/index.run"), prog.IsTerminal("beta/index.run"))
	}
	if alpha.count() != 1 || beta.count() != 1 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 1/1", alpha.count(), beta.count())
	}
}

// TestHandleExhaustedWithSiblingPreTryStartCapacityRejectionStaysPending
// characterizes the mixed aggregate: the first matched invocation exhausts its
// last attempt while the second is rejected for capacity BEFORE TryStart (its
// per-app concurrency slots never free within the slot wait). The
// capacity-rejected invocation claims no attempt and has no marker, so the
// message is not all-terminal: Handle must return ErrInvocationNotEligible —
// NOT the typed exhaustion — which leaves the delivery pending at the stream
// layer (no dead-letter rows, no ACK). The exhausted sibling's terminal marker
// is already persisted and is not rolled back. Once capacity frees, the next
// delivery completes the sibling, making the message all-terminal, and the
// aggregate re-reports the earlier exhaustion so the deferred row is written
// and only then is the source acknowledged.
func TestHandleExhaustedWithSiblingPreTryStartCapacityRejectionStaysPending(t *testing.T) {
	alpha := &countingExecutor{fail: true} // sorts first: exhausts this delivery
	beta := &countingExecutor{}            // sorts second: capacity-rejected pre-claim
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)
	// Short slot wait so beta's blocked per-app acquisition times out quickly
	// (same test override the existing slot-timeout tests use).
	r.slotWait = 50 * time.Millisecond

	// Hold every per-app slot of beta for the duration of the first delivery,
	// so beta's reserveSlots (which runs after alpha's rule completed) times out
	// before TryStart. The semaphore is created here at its resolved capacity
	// and is not resized by a later reserveSlots call (same registry entry).
	_, betaSem := r.concurrencySems("beta", 0)
	for i := 0; i < cap(betaSem.slots); i++ {
		betaSem.slots <- struct{}{}
	}

	prog := newFakeInvocationState()
	ctx := brokerredis.WithInvocationState(context.Background(), prog)

	// Delivery 1: alpha exhausts; beta is rejected pre-claim for capacity.
	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Fatalf("Handle = %v, want ErrInvocationNotEligible (beta unresolved; no DLQ, no ACK)", err)
	}
	var he *brokerredis.HandlerExhaustedError
	if errors.As(err, &he) {
		t.Fatalf("Handle = %v, must NOT be *HandlerExhaustedError (beta is not terminal)", err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Fatalf("Handle = %v, must NOT be ErrInvocationExhausted (beta is not terminal)", err)
	}
	// The exhausted sibling's terminal marker is committed regardless of the
	// aggregate outcome; the deferred row is driven from it on a later delivery.
	if !prog.IsTerminal("alpha/index.run") {
		t.Fatalf("alpha should be terminal (exhausted) despite the pending aggregate")
	}
	if got := prog.exhausted["alpha/index.run"]; got != 1 {
		t.Fatalf("alpha exhausted attempt = %d, want 1 (persisted attribution)", got)
	}
	// The capacity rejection is pre-TryStart: beta claims no attempt, no marker,
	// no failure, and its handler never runs.
	if got := prog.attempts["beta/index.run"]; got != 0 {
		t.Fatalf("beta persisted attempt = %d, want 0 (pre-claim rejection spends no attempt)", got)
	}
	if prog.IsTerminal("beta/index.run") {
		t.Fatal("beta must not be terminal (it was never claimed)")
	}
	if alpha.count() != 1 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 1/0", alpha.count(), beta.count())
	}
	if len(prog.failures) != 0 {
		t.Fatalf("failures = %v, want none (a pre-claim capacity rejection charges nothing)", prog.failures)
	}

	// Capacity frees: drain the held beta slots.
	for i := 0; i < cap(betaSem.slots); i++ {
		<-betaSem.slots
	}

	// Delivery 2: beta is admitted, executes, and completes; alpha is a
	// terminal-skip that re-reports its persisted exhaustion. Every matched
	// invocation is now terminal with at least one exhausted → the aggregate
	// carries alpha's metadata so the stream layer persists the deferred DLQ
	// row before acknowledging.
	err = r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})
	he = nil
	if !errors.As(err, &he) {
		t.Fatalf("Handle after capacity freed = %v (%T), want *brokerredis.HandlerExhaustedError", err, err)
	}
	if len(he.Invocations) != 1 {
		t.Fatalf("exhausted invocations = %+v, want exactly one (alpha's deferred row)", he.Invocations)
	}
	got := he.Invocations[0]
	if got.App != "alpha" || got.Handler != "index.run" || got.Attempts != 1 {
		t.Fatalf("exhausted invocation = %+v, want alpha/index.run attempt 1", got)
	}
	if !prog.IsComplete("beta/index.run") {
		t.Fatal("beta should be complete after its admitted execution")
	}
	if beta.count() != 1 {
		t.Fatalf("beta executor calls = %d, want 1 (executed once capacity freed)", beta.count())
	}
	if alpha.count() != 1 {
		t.Fatalf("alpha executor calls = %d, want 1 (terminal skip must not re-run)", alpha.count())
	}
}

// TestHandleBothExhaustedWithCapacityRejectedSiblingKeepsPending pins the
// partial-aggregate safety contract: a capacity-rejected exhausted sibling
// must keep the message PENDING instead of routing a partial aggregate to the
// DLQ. REGRESSION for the aggregation fix (the pending guard now runs ahead of
// the all-terminal DLQ branch).
//
// Both matched invocations are ALREADY exhausted before this redelivery (the
// re-route window where the message stayed pending because the DLQ write or the
// post-DLQ ACK failed; both markers retain attempt 3). On this delivery alpha
// is admitted and TryStart reports its terminal exhausted marker (collecting
// alpha's metadata), while beta is rejected for capacity at reserveSlots —
// BEFORE TryStart — so the rule loop never reads beta's marker.
// allMatchedTerminal would nevertheless report true (it consults the persisted
// state, where beta IS terminal), so without the guard the aggregation returned
// the typed HandlerExhaustedError carrying ONLY alpha: the stream layer would
// persist one row and ACK, permanently losing beta's dead letter. The safe
// outcome while beta's metadata is uncollected is ErrInvocationNotEligible
// (pending): a later delivery with capacity free collects both markers and
// routes the complete DLQ (pinned by the settlement integration test).
func TestHandleBothExhaustedWithCapacityRejectedSiblingKeepsPending(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)
	// Short slot wait so beta's blocked per-app acquisition is rejected quickly
	// (same test override the existing slot-timeout tests use).
	r.slotWait = 50 * time.Millisecond

	prog := newFakeInvocationState()
	// Both invocations exhausted on earlier deliveries; the message is still
	// pending (failed DLQ write / failed post-DLQ ACK), so both terminal markers
	// remain present with their exhausted attempt counts.
	prog.exhausted["alpha/index.run"] = 3
	prog.exhausted["beta/index.run"] = 3

	// Hold every per-app slot of beta so its rule is rejected at reserveSlots —
	// strictly before TryStart — leaving its persisted exhausted marker unread
	// by the rule loop. The semaphore is created here at its resolved capacity
	// and is not resized by reserveSlots (same registry entry).
	_, betaSem := r.concurrencySems("beta", 0)
	for i := 0; i < cap(betaSem.slots); i++ {
		betaSem.slots <- struct{}{}
	}

	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})

	for i := 0; i < cap(betaSem.slots); i++ {
		<-betaSem.slots
	}

	t.Logf("actual Handle outcome: err = %v (%T)", err, err)

	// Safety contract: beta was rejected for capacity BEFORE TryStart, so its
	// exhausted metadata was never collected. Routing to the DLQ now would
	// write only alpha's row and then ACK, permanently losing beta's dead
	// letter — the message must stay PENDING until a later delivery can
	// collect both markers.
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Errorf("Handle = %v (%T), want ErrInvocationNotEligible (keep pending; a partial aggregate must not reach the DLQ branch)", err, err)
	}
	var he *brokerredis.HandlerExhaustedError
	if errors.As(err, &he) {
		t.Errorf("Handle must not be *HandlerExhaustedError while the capacity-skipped exhausted sibling's metadata is uncollected; partial metadata = %+v (beta's dead-letter row would be missing before the ACK)", he.Invocations)
	}
	// Both markers survive untouched: neither executor re-runs on the redelivery.
	if prog.exhausted["alpha/index.run"] != 3 || prog.exhausted["beta/index.run"] != 3 {
		t.Fatalf("exhausted markers: alpha=%d beta=%d, want 3/3 (terminal, immutable)",
			prog.exhausted["alpha/index.run"], prog.exhausted["beta/index.run"])
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; beta rejected pre-claim)", alpha.count(), beta.count())
	}
}

// readErrorInvocationState wraps the fake invocation state to model the
// adapter's documented fail-closed IsTerminal read error for ONE invocation:
// the persisted exhausted marker is still present and TryStart still reports it
// (so the runner can collect the exhausted metadata), but IsTerminal returns
// false because its backing read failed — exactly the conservative direction
// allMatchedTerminal documents ("a read error fails open to false").
type readErrorInvocationState struct {
	*fakeInvocationState
	failClosed string
}

func (s *readErrorInvocationState) IsTerminal(invocation string) bool {
	if invocation == s.failClosed {
		return false
	}
	return s.fakeInvocationState.IsTerminal(invocation)
}

// TestHandleExhaustedMarkerWithFailedIsTerminalReadMustNotAck pins the
// documented conservative contract — a failed terminal read must leave the
// message PENDING (never ACKed). REGRESSION for the aggregation fix (an
// exhausted aggregate whose terminal verification or metadata is unresolved
// now stays pending instead of falling through to nil).
//
// Setup: alpha carries a persisted exhausted marker and is reached by TryStart
// (collecting its metadata → anyExhausted=true); beta is already complete and
// is skipped on the IsComplete fast path (so skippedPending stays false). The
// wrapper makes IsTerminal(alpha) report false — the documented fail-closed
// result of a read error — so allMatchedTerminal returns false while
// anyExhausted is true. Without the guard the aggregate fell through to
// `return nil`, which the stream layer treats as full success and ACKs — with
// alpha's dead-letter row never written, despite allMatchedTerminal's
// contract that a read error keeps the message pending. The safe outcome is
// ErrInvocationNotEligible: pending, no ACK, no DLQ row, until a later
// delivery's terminal read succeeds.
func TestHandleExhaustedMarkerWithFailedIsTerminalReadMustNotAck(t *testing.T) {
	alpha := &countingExecutor{}
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	prog := newFakeInvocationState()
	// alpha is exhausted (persisted marker present); beta already completed on
	// a previous delivery.
	prog.exhausted["alpha/index.run"] = 1
	prog.done["beta/index.run"] = true
	state := &readErrorInvocationState{
		fakeInvocationState: prog,
		failClosed:          "alpha/index.run",
	}
	ctx := brokerredis.WithInvocationState(context.Background(), state)

	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})
	t.Logf("actual Handle outcome: err = %v (%T)", err, err)

	// Surrounding state must hold regardless of the aggregate's verdict: both
	// invocations were skipped (alpha terminal, beta complete), so no handler
	// ran and the markers are untouched.
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (alpha terminal skip, beta IsComplete skip)", alpha.count(), beta.count())
	}
	if prog.exhausted["alpha/index.run"] != 1 || !prog.IsComplete("beta/index.run") {
		t.Fatalf("markers: alpha exhausted=%d beta complete=%v, want 1/true (immutable)",
			prog.exhausted["alpha/index.run"], prog.IsComplete("beta/index.run"))
	}
	// Safety contract: with anyExhausted=true and a fail-closed terminal read,
	// Handle must keep the message PENDING. Returning nil is an unconditional
	// ACK with no DLQ row for alpha's persisted exhaustion; routing to the DLQ
	// would also be wrong while the terminal read is unresolved.
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Errorf("Handle = %v (%T), want ErrInvocationNotEligible (keep pending on a failed IsTerminal read; nil would ACK with no DLQ row for alpha's exhausted marker)", err, err)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Errorf("Handle = %v, must not route to the DLQ while IsTerminal(alpha) fails closed", err)
	}
}

// TestHandleBothExhaustedWithCapacityRejectedLeadingSiblingKeepsPending is
// the reversed-traversal twin of
// TestHandleBothExhaustedWithCapacityRejectedSiblingKeepsPending: the
// capacity-rejected exhausted sibling now SORTS FIRST, so the rule loop hits
// the pre-TryStart reservation timeout before it ever reaches the sibling that
// would collect metadata. The registry snapshot is name-sorted, which is what
// pins the opposite traversal order from the existing case (where the rejected
// sibling sorts second).
//
// Setup mirrors the re-route window: both invocations already carry persisted
// exhausted markers (attempt 3) while the message is still pending. Alpha's
// per-app slots are held for the whole delivery, so alpha is rejected at
// reserveSlots — before TryStart — and its marker is never read by the rule
// loop; beta is admitted and TryStart reports its terminal exhausted marker
// (collecting beta's metadata). The aggregate must still stay PENDING
// (ErrInvocationNotEligible): routing now would persist only beta's row and
// ACK, permanently losing alpha's dead letter. A later delivery with alpha's
// capacity free collects both markers and routes the complete DLQ.
func TestHandleBothExhaustedWithCapacityRejectedLeadingSiblingKeepsPending(t *testing.T) {
	alpha := &countingExecutor{} // sorts first: capacity-rejected pre-claim
	beta := &countingExecutor{}  // sorts second: admitted, marker collected
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, alpha),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)
	// Short slot wait so alpha's blocked per-app acquisition is rejected
	// quickly (same test override the existing slot-timeout tests use).
	r.slotWait = 50 * time.Millisecond

	prog := newFakeInvocationState()
	// Both invocations exhausted on earlier deliveries; the message is still
	// pending (failed DLQ write / failed post-DLQ ACK), so both terminal
	// markers remain present with their exhausted attempt counts.
	prog.exhausted["alpha/index.run"] = 3
	prog.exhausted["beta/index.run"] = 3

	// Hold every per-app slot of alpha — the FIRST traversal entry — so its
	// rule is rejected at reserveSlots, strictly before TryStart, leaving its
	// persisted exhausted marker unread by the rule loop. The semaphore is
	// created here at its resolved capacity and is not resized later.
	_, alphaSem := r.concurrencySems("alpha", 0)
	for i := 0; i < cap(alphaSem.slots); i++ {
		alphaSem.slots <- struct{}{}
	}

	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})

	for i := 0; i < cap(alphaSem.slots); i++ {
		<-alphaSem.slots
	}

	t.Logf("actual Handle outcome: err = %v (%T)", err, err)

	// Safety contract (reversed order): alpha's exhausted metadata was never
	// collected, so the message must stay PENDING even though beta's metadata
	// was collected this delivery.
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Errorf("Handle = %v (%T), want ErrInvocationNotEligible (keep pending; a partial aggregate must not reach the DLQ branch)", err, err)
	}
	var he *brokerredis.HandlerExhaustedError
	if errors.As(err, &he) {
		t.Errorf("Handle must not be *HandlerExhaustedError while the leading capacity-skipped sibling's metadata is uncollected; partial metadata = %+v (alpha's dead-letter row would be missing before the ACK)", he.Invocations)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Errorf("Handle = %v, must not route to the DLQ while alpha's marker is unread", err)
	}
	// Both markers survive untouched: neither executor re-runs.
	if prog.exhausted["alpha/index.run"] != 3 || prog.exhausted["beta/index.run"] != 3 {
		t.Fatalf("exhausted markers: alpha=%d beta=%d, want 3/3 (terminal, immutable)",
			prog.exhausted["alpha/index.run"], prog.exhausted["beta/index.run"])
	}
	if alpha.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; alpha rejected pre-claim)", alpha.count(), beta.count())
	}
	if got := prog.attempts["alpha/index.run"]; got != 0 {
		t.Fatalf("alpha persisted attempt = %d, want 0 (pre-claim rejection spends no attempt)", got)
	}
}

// warmGateExecutor lets alpha's warm-budget admission pass and rejects beta's,
// modelling a saturated warm budget for one matched app. The request-aware
// admitter makes the decision deterministic even though the concurrent
// dispatcher may call admission for both apps at the same time.
type warmGateExecutor struct {
	countingExecutor
	mu     sync.Mutex
	admits int
}

func (e *warmGateExecutor) AcquireWarmPermit(ctx context.Context) (*runtime.WarmPermit, error) {
	return e.acquire(ctx, runtime.WarmRequest{})
}

func (e *warmGateExecutor) AcquireWarmPermitFor(
	ctx context.Context, req runtime.WarmRequest,
) (*runtime.WarmPermit, error) {
	return e.acquire(ctx, req)
}

func (e *warmGateExecutor) acquire(
	_ context.Context, req runtime.WarmRequest,
) (*runtime.WarmPermit, error) {
	e.mu.Lock()
	e.admits++
	e.mu.Unlock()
	if req.App != "alpha" {
		return nil, errors.New("warm budget saturated")
	}
	return nil, nil
}

func (e *warmGateExecutor) admitCalls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.admits
}

// TestHandleBothExhaustedWithWarmAdmissionRejectedSiblingKeepsPending pins
// the same partial-aggregate safety contract through the OTHER pre-TryStart
// admission gate: the warm-container budget (admitWarm) instead of the
// concurrency-slot reservation (reserveSlots). A saturated warm admission is
// backpressure that claims nothing, exactly like a slot timeout, so the
// rejected invocation's persisted exhausted marker is never read by the rule
// loop while the sibling's marker IS collected — and the aggregate must stay
// PENDING (ErrInvocationNotEligible) rather than dead-letter the collected
// half and ACK away the uncollected sibling's dead letter.
//
// Setup mirrors the re-route window: both invocations already carry persisted
// exhausted markers (attempt 3) while the message is still pending. Alpha
// passes warm admission and reaches TryStart, collecting its terminal marker;
// beta's request-aware admission is rejected — beta is skipped pre-claim,
// executor never runs.
func TestHandleBothExhaustedWithWarmAdmissionRejectedSiblingKeepsPending(t *testing.T) {
	gate := &warmGateExecutor{} // resolves the admitter; admits alpha only
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		fnWithRetries(t, "alpha", 0, gate),
		fnWithRetries(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	prog := newFakeInvocationState()
	// Both invocations exhausted on earlier deliveries; the message is still
	// pending (failed DLQ write / failed post-DLQ ACK), so both terminal
	// markers remain present with their exhausted attempt counts.
	prog.exhausted["alpha/index.run"] = 3
	prog.exhausted["beta/index.run"] = 3

	ctx := brokerredis.WithInvocationState(context.Background(), prog)
	err := r.Handle(ctx, "1757-0", map[string]any{"status": "ok"})

	t.Logf("actual Handle outcome: err = %v (%T)", err, err)

	// Both invocations reached warm admission: alpha admitted, beta rejected —
	// proving the skip came from the warm gate, not matching.
	if got := gate.admitCalls(); got != 2 {
		t.Fatalf("warm admission calls = %d, want 2 (alpha admitted, beta rejected at the warm gate)", got)
	}
	// Safety contract: beta was rejected at warm admission BEFORE TryStart, so
	// its exhausted metadata was never collected. Routing now would write only
	// alpha's row and then ACK, permanently losing beta's dead letter.
	if !errors.Is(err, brokerredis.ErrInvocationNotEligible) {
		t.Errorf("Handle = %v (%T), want ErrInvocationNotEligible (keep pending; a partial aggregate must not reach the DLQ branch)", err, err)
	}
	var he *brokerredis.HandlerExhaustedError
	if errors.As(err, &he) {
		t.Errorf("Handle must not be *HandlerExhaustedError while the warm-admission-skipped sibling's metadata is uncollected; partial metadata = %+v (beta's dead-letter row would be missing before the ACK)", he.Invocations)
	}
	if errors.Is(err, brokerredis.ErrInvocationExhausted) {
		t.Errorf("Handle = %v, must not route to the DLQ while beta's marker is unread", err)
	}
	// Both markers survive untouched; no handler ran for either invocation.
	if prog.exhausted["alpha/index.run"] != 3 || prog.exhausted["beta/index.run"] != 3 {
		t.Fatalf("exhausted markers: alpha=%d beta=%d, want 3/3 (terminal, immutable)",
			prog.exhausted["alpha/index.run"], prog.exhausted["beta/index.run"])
	}
	if gate.count() != 0 || beta.count() != 0 {
		t.Fatalf("executor calls: alpha=%d beta=%d, want 0/0 (both terminal; beta rejected at warm admission)", gate.count(), beta.count())
	}
	if got := prog.attempts["beta/index.run"]; got != 0 {
		t.Fatalf("beta persisted attempt = %d, want 0 (pre-claim warm rejection spends no attempt)", got)
	}
}
