//go:build integration && nats

package nats_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	brokernats "relay/internal/broker/nats"
	"relay/internal/invocation"
	"relay/internal/testutil"
)

// resilienceHorizon is the claim-protection horizon these scenarios claim with.
// Nothing waits it out; it only has to outlive the test so refused waits on the
// real clock stay strictly positive.
const resilienceHorizon = 30 * time.Second

// stateScope is one isolated invocation-state fixture: a unique bucket bound to
// a unique backend, and one published message whose transport identity derives
// the durable record key, so every state view here targets a genuine delivery.
type stateScope struct {
	harness  *harness
	adm      *admin
	bucket   string
	kv       jetstream.KeyValue
	identity brokernats.MessageIdentity
	log      *slog.Logger
}

func newStateScope(t *testing.T) *stateScope {
	return newStateScopeWithRetention(t, jetstream.WorkQueuePolicy)
}

func newStateScopeWithRetention(
	t *testing.T, retention jetstream.RetentionPolicy,
) *stateScope {
	t.Helper()
	adm := requireAdmin(t)
	bucket, kv := newStateBucket(t, adm)
	h := newHarnessWithRetention(t, retention, func(cfg *brokernats.Config) {
		cfg.KVBucket = bucket
	})
	h.ensureGroup()
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	ack, err := h.admin.js.Publish(ctx, h.subject, []byte(`{"state":"resilience"}`))
	if err != nil {
		t.Fatalf("publish state message: %v", err)
	}
	return &stateScope{
		harness:  h,
		adm:      adm,
		bucket:   bucket,
		kv:       kv,
		identity: h.identity(ack.Sequence),
		log:      testutil.DiscardLogger(),
	}
}

func (s *stateScope) newState(ctx context.Context) invocation.State {
	return brokernats.NewInvocationState(ctx, s.kv, s.identity, s.log)
}

// TestInvocationStateDurableAcrossClientRestart closes the backend's
// connection and opens a fresh one over the same configuration: the restarted
// client must re-bind the bucket through its own connection and observe the
// terminal record. The suite controls no server, so this proves durability
// across a client restart, never a server restart.
func TestInvocationStateDurableAcrossClientRestart(t *testing.T) {
	s := newStateScope(t)
	const inv = "restart/run"

	state := s.newState(t.Context())
	started, claim, wait, err := state.TryStart(inv, resilienceHorizon)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" || wait != 0 {
		t.Fatalf("TryStart = (started %v, attempt %d, token %q, wait %s, err %v)",
			started, claim.Attempt, claim.Token, wait, err)
	}
	if !state.MarkComplete(inv, claim) {
		t.Fatal("MarkComplete refused the confirmed claim")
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

	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	reopened, err := restarted.InvocationState(
		ctx, brokernats.TransportMessage{Identity: s.identity}, s.log)
	if err != nil {
		t.Fatalf("InvocationState after restart: %v", err)
	}
	if !reopened.IsComplete(inv) || !reopened.IsTerminal(inv) {
		t.Fatalf("restarted client observes (complete %v, terminal %v), want both",
			reopened.IsComplete(inv), reopened.IsTerminal(inv))
	}
	started, refused, wait, err := reopened.TryStart(inv, resilienceHorizon)
	if err != nil {
		t.Fatalf("TryStart after restart: %v", err)
	}
	if started || refused.Attempt != 0 || wait != 0 {
		t.Fatalf(
			"post-restart TryStart = (started %v, attempt %d, wait %s), want "+
				"(false, 0, 0s): the terminal record survived the restart",
			started, refused.Attempt, wait)
	}
}

// TestInvocationStateConcurrentMutationsConverge races several replicas of ONE
// delivery through claims, classification, and trace writes against the real
// key-value bucket at once. The revision compare-and-set must admit exactly one
// claim and exactly one classification, lose no concurrent trace write, and
// converge to one terminal record every replica observes.
func TestInvocationStateConcurrentMutationsConverge(t *testing.T) {
	s := newStateScope(t)
	const (
		replicas = 5
		inv      = "concurrent/run"
	)
	views := make([]invocation.State, replicas)
	for i := range views {
		views[i] = s.newState(t.Context())
	}

	type outcome struct {
		started    bool
		claim      invocation.Claim
		wait       time.Duration
		tryErr     error
		classified bool
		classErr   error
		traceInv   string
		lineage    string
	}
	outcomes := make([]outcome, replicas)
	attempts := make([]func(), replicas)
	for i := range attempts {
		attempts[i] = func() {
			o := &outcomes[i]
			// Claims and classification race on ONE shared invocation; trace
			// lineages target distinct invocation fields of the same record, so
			// every concurrent read-modify-write must preserve its siblings.
			o.traceInv = fmt.Sprintf("concurrent/trace-%d", i)
			o.lineage = fmt.Sprintf(
				"00-0af7651916cd43dd8448eb211c80319c-%016x-01", i)
			o.started, o.claim, o.wait, o.tryErr =
				views[i].TryStart(inv, resilienceHorizon)
			o.classified, o.classErr = views[i].ClaimClassification()
			views[i].RecordTrace(o.traceInv, o.lineage)
		}
	}
	raceAll(attempts)

	startedCount, classifiedCount := 0, 0
	var winner invocation.Claim
	for i, o := range outcomes {
		if o.tryErr != nil {
			t.Fatalf("racing replica %d: TryStart outcome must be determinate: %v",
				i, o.tryErr)
		}
		if o.classErr != nil {
			t.Fatalf("racing replica %d: classification outcome must be determinate: %v",
				i, o.classErr)
		}
		if o.claim.Attempt != 1 {
			t.Errorf("racing replica %d attempt = %d, want 1", i, o.claim.Attempt)
		}
		if o.started {
			startedCount++
			winner = o.claim
			if o.claim.Token == "" || o.wait != 0 {
				t.Errorf(
					"winning claim %d = (token %q, wait %s), want a fresh token "+
						"and no wait", i, o.claim.Token, o.wait)
			}
		} else if o.wait <= 0 {
			t.Errorf(
				"refused replica %d wait = %s, want > 0: the winner's live claim "+
					"protects the invocation", i, o.wait)
		}
		if o.classified {
			classifiedCount++
		}
	}
	if startedCount != 1 {
		t.Fatalf("concurrent TryStart started %d claims, want exactly 1", startedCount)
	}
	if classifiedCount != 1 {
		t.Fatalf("concurrent classification claimed %d times, want exactly 1",
			classifiedCount)
	}
	for i, view := range views {
		if got := view.TraceReference(outcomes[i].traceInv); got != outcomes[i].lineage {
			t.Errorf(
				"replica %d lineage = %q, want %q: a concurrent mutation was lost",
				i, got, outcomes[i].lineage)
		}
	}

	if !views[0].MarkComplete(inv, winner) {
		t.Fatal("the single winning claim does not own the marker")
	}
	for i, view := range views {
		if !view.IsComplete(inv) {
			t.Errorf("replica %d does not observe the completion", i)
		}
	}
}

// raceAll releases every prepared attempt at the same moment and returns only
// after all of them finished. Channel synchronization only — no timers.
func raceAll(attempts []func()) {
	ready := make(chan struct{}, len(attempts))
	release := make(chan struct{})
	finished := make(chan struct{}, len(attempts))
	for _, run := range attempts {
		go func(run func()) {
			ready <- struct{}{}
			<-release
			run()
			finished <- struct{}{}
		}(run)
	}
	for range attempts {
		<-ready
	}
	close(release)
	for range attempts {
		<-finished
	}
}

// TestInvocationStateCancellationFailsClosed proves a canceled caller context
// yields an UNKNOWN claim outcome: TryStart reports the cancellation instead of
// confirming a claim, reads stay conservative (never terminal), and nothing is
// persisted — a later live view starts the invocation from scratch.
func TestInvocationStateCancellationFailsClosed(t *testing.T) {
	s := newStateScope(t)
	const inv = "canceled/run"

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	canceled := s.newState(canceledCtx)

	started, claim, wait, err := canceled.TryStart(inv, resilienceHorizon)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("TryStart error = %v, want context.Canceled", err)
	}
	if started || claim != (invocation.Claim{}) || wait != 0 {
		t.Fatalf(
			"canceled TryStart = (started %v, claim %+v, wait %s), want an "+
				"unknown outcome reported as (false, zero claim, 0s)",
			started, claim, wait)
	}
	if canceled.IsComplete(inv) || canceled.IsTerminal(inv) {
		t.Error("canceled reads resolved the invocation instead of leaving it pending")
	}
	if canceled.MarkComplete(inv, invocation.Claim{Attempt: 1, Token: "token"}) {
		t.Error("canceled MarkComplete confirmed a completion")
	}
	if _, err := canceled.ClaimClassification(); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ClaimClassification error = %v, want context.Canceled", err)
	}

	live := s.newState(t.Context())
	started, claim, wait, err = live.TryStart(inv, resilienceHorizon)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" || wait != 0 {
		t.Fatalf(
			"live TryStart = (started %v, attempt %d, token %q, wait %s, err %v), "+
				"want a fresh attempt 1: the canceled calls persisted nothing",
			started, claim.Attempt, claim.Token, wait, err)
	}
}

// TestInvocationStateInvalidPersistedRecordFailsClosed plants an unreadable
// record under a real delivery's key. Every read must resolve conservatively
// (never complete or terminal), every claim must report an unknown outcome, and
// no operation may repair or overwrite state it cannot decode.
func TestInvocationStateInvalidPersistedRecordFailsClosed(t *testing.T) {
	s := newStateScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()

	const invalid = `{"schema":99,"invocations":{"invalid/run":{"attempt":1,"phase":"complete"}}}`
	probe := s.newState(ctx)
	if _, _, _, err := probe.TryStart("invalid/probe", resilienceHorizon); err != nil {
		t.Fatalf("probe TryStart: %v", err)
	}
	keys, err := s.kv.Keys(ctx)
	if err != nil || len(keys) != 1 {
		t.Fatalf("record keys = %v, %v; want exactly one delivery record", keys, err)
	}
	if _, err := s.kv.Put(ctx, keys[0], []byte(invalid)); err != nil {
		t.Fatalf("plant invalid record: %v", err)
	}

	const inv = "invalid/run"
	state := s.newState(ctx)
	if state.IsComplete(inv) || state.IsTerminal(inv) {
		t.Error("an unreadable record resolved instead of failing closed")
	}
	if started, claim, wait, err := state.TryStart(inv, resilienceHorizon); err == nil ||
		started || claim != (invocation.Claim{}) || wait != 0 {
		t.Errorf(
			"TryStart = (started %v, claim %+v, wait %s, err %v), want an "+
				"unknown outcome on an unreadable record",
			started, claim, wait, err)
	}
	if _, err := state.ClaimClassification(); err == nil {
		t.Error("classification claim succeeded on an unreadable record")
	}

	entry, err := s.kv.Get(ctx, keys[0])
	if err != nil {
		t.Fatalf("read back planted record: %v", err)
	}
	if string(entry.Value()) != invalid {
		t.Error("the unreadable record was silently rewritten instead of left for the operator")
	}
}

// TestInvocationStateReclaimsAfterRecordLoss injects out-of-band record loss.
// A missing record is indistinguishable from an untouched delivery, so it must
// not read terminal; the at-least-once recovery policy starts again at attempt
// one, and handlers must remain idempotent.
func TestInvocationStateReclaimsAfterRecordLoss(t *testing.T) {
	s := newStateScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	const inv = "lost/run"

	first := s.newState(ctx)
	if started, _, _, err := first.TryStart(inv, resilienceHorizon); err != nil || !started {
		t.Fatalf("initial TryStart = (started %v, err %v)", started, err)
	}

	keys, err := s.kv.Keys(ctx)
	if err != nil || len(keys) != 1 {
		t.Fatalf("record keys = %v, %v; want exactly one delivery record", keys, err)
	}
	if err := s.kv.Delete(ctx, keys[0]); err != nil {
		t.Fatalf("delete record: %v", err)
	}

	after := s.newState(ctx)
	if after.IsComplete(inv) || after.IsTerminal(inv) {
		t.Fatal("a lost record read terminal instead of leaving the delivery pending")
	}
	started, claim, wait, err := after.TryStart(inv, resilienceHorizon)
	if err != nil || !started || claim.Attempt != 1 || claim.Token == "" || wait != 0 {
		t.Fatalf(
			"TryStart after record loss = (started %v, attempt %d, token %q, "+
				"wait %s, err %v), want a fresh attempt 1",
			started, claim.Attempt, claim.Token, wait, err)
	}
	if !after.MarkComplete(inv, claim) {
		t.Fatal("the re-claimed attempt could not complete")
	}
	if !after.IsComplete(inv) {
		t.Error("completion after record loss did not persist")
	}
}

// TestInvocationStateBucketLossFailsClosed deletes the bucket after the
// backend bound it. Later transitions must report unknown outcomes instead
// of confirming claims or resolving deliveries: a bound backend serves from
// its cached handle and fails closed rather than recreating the bucket under
// a live process. A fresh backend beside the still-existing stream likewise
// fails closed on the missing bucket; Relay creates a bucket only when it
// also created the stream in the same EnsureGroup (fresh deployment,
// covered by the provisioning tests).
func TestInvocationStateBucketLossFailsClosed(t *testing.T) {
	s := newStateScope(t)
	ctx, cancel := context.WithTimeout(t.Context(), operationTimeout)
	defer cancel()
	const inv = "bucketloss/run"

	if err := s.harness.backend.BindInvocationState(ctx); err != nil {
		t.Fatalf("BindInvocationState: %v", err)
	}
	state, err := s.harness.backend.InvocationState(
		ctx, brokernats.TransportMessage{Identity: s.identity}, s.log)
	if err != nil {
		t.Fatalf("InvocationState: %v", err)
	}
	if started, claim, _, err := state.TryStart(inv, resilienceHorizon); err != nil ||
		!started || claim.Attempt != 1 {
		t.Fatalf("TryStart before bucket loss = (started %v, attempt %d, err %v)",
			started, claim.Attempt, err)
	}

	if err := s.adm.js.DeleteKeyValue(ctx, s.bucket); err != nil {
		t.Fatalf("delete bucket: %v", err)
	}

	after, err := s.harness.backend.InvocationState(
		ctx, brokernats.TransportMessage{Identity: s.identity}, s.log)
	if err != nil {
		t.Fatalf("InvocationState after bucket loss: %v", err)
	}
	started, claim, wait, err := after.TryStart(inv, resilienceHorizon)
	if err == nil {
		t.Fatal("TryStart confirmed a claim with the bucket gone")
	}
	if started || claim != (invocation.Claim{}) || wait != 0 {
		t.Fatalf(
			"post-loss TryStart = (started %v, claim %+v, wait %s), want an "+
				"unknown outcome reported as (false, zero claim, 0s)",
			started, claim, wait)
	}
	if after.IsComplete(inv) || after.IsTerminal(inv) {
		t.Error("reads resolved the invocation after the bucket disappeared")
	}
	if _, err := s.adm.js.KeyValue(ctx, s.bucket); err == nil {
		t.Fatal("the bound backend recreated the bucket instead of failing closed")
	}
}
