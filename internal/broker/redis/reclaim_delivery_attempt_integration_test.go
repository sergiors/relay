//go:build integration

// Integration regression for Redis delivery-attempt accounting proves which
// XPENDING result feeds a reclaimed delivery:
//
//   - the initial Count-truncated "-"/"+" snapshot reclaimTick builds byID from;
//   - the targeted single-ID XPENDING fallback taken when XAUTOCLAIM claims a
//     message beyond that snapshot window (Count=1 here).
//
// A go-redis command hook records every xpending/xautoclaim/xreadgroup command
// and its parsed result, so the branch that executed is proven from the client
// side without modifying any production code. It also covers normal
// XREADGROUP delivery, repeated reclaim, self-reclaim, and foreign-ownership
// transfer, recording XPENDING count/owner/idle, DeliveryAttemptFrom handler
// ctx, and the invocation attempt separately. Most cases use fakeDLQStore;
// the persisted-attempt case uses PostgreSQL.
//
// Every handler ENTRY additionally re-queries the real group PEL and records
// its count/owner/idle beside the ctx attempt. Fresh delivery starts at 1,
// and reclaimed delivery attempts equal the contemporaneous PEL count on both
// snapshot and targeted-fallback paths.
package redis

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/testutil"
)

// reclaimAttemptRecord is one observed Redis command relevant to reclaim routing.
type reclaimAttemptRecord struct {
	at      time.Time
	kind    string // xpending-snapshot | xpending-targeted | xpending-sample | xautoclaim | xreadgroup
	args    []string
	entries []redis.XPendingExt // xpending extended-form result
	claimed []string            // xautoclaim claimed message ids
	readIDs []string            // xreadgroup delivered message ids
}

// reclaimAttemptHook is a go-redis command hook that records reclaim-relevant commands
// and their parsed results. It is mutex-guarded: the read loop, the reclaim
// loop, and the test goroutine all issue commands concurrently.
type reclaimAttemptHook struct {
	mu   sync.Mutex
	recs []reclaimAttemptRecord
}

func (h *reclaimAttemptHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *reclaimAttemptHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		h.capture(cmd)
		return err
	}
}

func (h *reclaimAttemptHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := next(ctx, cmds)
		for _, cmd := range cmds {
			h.capture(cmd)
		}
		return err
	}
}

func (h *reclaimAttemptHook) capture(cmd redis.Cmder) {
	switch c := cmd.(type) {
	case *redis.XPendingExtCmd:
		entries, _ := c.Result()
		h.add(reclaimAttemptRecord{
			kind:    reclaimAttemptClassifyXPending(reclaimAttemptArgStrings(cmd)),
			args:    reclaimAttemptArgStrings(cmd),
			entries: entries,
		})
	case *redis.XAutoClaimWithDeletedCmd:
		msgs, _, _, _ := c.Result()
		ids := make([]string, 0, len(msgs))
		for _, m := range msgs {
			ids = append(ids, m.ID)
		}
		h.add(reclaimAttemptRecord{
			kind:    "xautoclaim",
			args:    reclaimAttemptArgStrings(cmd),
			claimed: ids,
		})
	case *redis.XStreamSliceCmd:
		streams, _ := c.Result()
		ids := make([]string, 0)
		for _, s := range streams {
			for _, m := range s.Messages {
				ids = append(ids, m.ID)
			}
		}
		h.add(reclaimAttemptRecord{
			kind:    "xreadgroup",
			args:    reclaimAttemptArgStrings(cmd),
			readIDs: ids,
		})
	}
}

func (h *reclaimAttemptHook) add(r reclaimAttemptRecord) {
	r.at = time.Now()
	h.mu.Lock()
	h.recs = append(h.recs, r)
	h.mu.Unlock()
}

func (h *reclaimAttemptHook) ofKind(kind string) []reclaimAttemptRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []reclaimAttemptRecord
	for _, r := range h.recs {
		if r.kind == kind {
			out = append(out, r)
		}
	}
	return out
}

func (h *reclaimAttemptHook) targetedFor(id string) []reclaimAttemptRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []reclaimAttemptRecord
	for _, r := range h.recs {
		if r.kind == "xpending-targeted" && len(r.args) > 3 && r.args[3] == id {
			out = append(out, r)
		}
	}
	return out
}

func (h *reclaimAttemptHook) autoclaiming(id string) []reclaimAttemptRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []reclaimAttemptRecord
	for _, r := range h.recs {
		if r.kind != "xautoclaim" {
			continue
		}
		for _, got := range r.claimed {
			if got == id {
				out = append(out, r)
				break
			}
		}
	}
	return out
}

func (h *reclaimAttemptHook) reading(id string) []reclaimAttemptRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []reclaimAttemptRecord
	for _, r := range h.recs {
		if r.kind != "xreadgroup" {
			continue
		}
		for _, got := range r.readIDs {
			if got == id {
				out = append(out, r)
				break
			}
		}
	}
	return out
}

func reclaimAttemptArgStrings(cmd redis.Cmder) []string {
	args := cmd.Args()
	out := make([]string, 0, len(args))
	for _, a := range args {
		out = append(out, fmt.Sprint(a))
	}
	return out
}

// reclaimAttemptClassifyXPending labels the reclaim's two production XPENDING forms
// (reclaim.go snapshot with IDLE and "-"/"+", and the targeted single-ID
// fallback) apart from test-side full-range samples and the summary form.
func reclaimAttemptClassifyXPending(args []string) string {
	i := 3
	if len(args) > 4 && args[3] == "idle" {
		i = 5
	}
	if len(args) < i+3 {
		return "xpending-summary"
	}
	start, end, count := args[i], args[i+1], args[i+2]
	switch {
	case start == "-" && end == "+" && i == 5:
		return "xpending-snapshot"
	case start == end && count == "1" && strings.Contains(start, "-"):
		return "xpending-targeted"
	default:
		return "xpending-sample"
	}
}

// reclaimAttemptCall is one handler invocation's separately recorded evidence: the
// handler-ctx delivery attempt, the invocation claim attempt, and the REAL
// PEL state (count/owner/idle) sampled inside the handler at entry.
type reclaimAttemptCall struct {
	msgID      string
	no         int
	ctxAttempt int64         // DeliveryAttemptFrom handler ctx
	invAttempt int           // invocation claim attempt
	pelOK      bool          // PEL entry found at handler entry
	pelCount   int64         // Redis PEL delivery count at handler entry
	pelOwner   string        // PEL owner at handler entry
	pelIdle    time.Duration // PEL idle at handler entry
	started    bool
	at         time.Time
}

type reclaimAttemptRecorder struct {
	mu    sync.Mutex
	calls []reclaimAttemptCall
}

func (r *reclaimAttemptRecorder) add(c reclaimAttemptCall) {
	c.at = time.Now()
	r.mu.Lock()
	c.no = 1
	for _, prev := range r.calls {
		if prev.msgID == c.msgID {
			c.no++
		}
	}
	r.calls = append(r.calls, c)
	r.mu.Unlock()
}

func (r *reclaimAttemptRecorder) forMsg(id string) []reclaimAttemptCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []reclaimAttemptCall
	for _, c := range r.calls {
		if c.msgID == id {
			out = append(out, c)
		}
	}
	return out
}

func (r *reclaimAttemptRecorder) total() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

// reclaimAttemptPEL samples the group PEL through the full-range extended XPENDING
// (no IDLE, "-"/"+"), which the hook classifies as a test sample and which
// records owner, idle, and the Redis delivery count per message.
func reclaimAttemptPEL(t *testing.T, cli *redis.Client, stream, group string) []redis.XPendingExt {
	t.Helper()
	entries, err := cli.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: stream, Group: group, Start: "-", End: "+", Count: 100,
	}).Result()
	if err != nil {
		t.Fatalf("xpending sample: %v", err)
	}
	return entries
}

func reclaimAttemptEntry(entries []redis.XPendingExt, id string) (redis.XPendingExt, bool) {
	for _, e := range entries {
		if e.ID == id {
			return e, true
		}
	}
	return redis.XPendingExt{}, false
}

func reclaimAttemptAssertIncreasingAttempts(t *testing.T, label string, calls []reclaimAttemptCall) {
	t.Helper()
	for i := 1; i < len(calls); i++ {
		if calls[i].ctxAttempt <= calls[i-1].ctxAttempt {
			t.Errorf("%s handler ctx attempts = %v, want strictly increasing per redelivery",
				label, reclaimAttemptAttempts(calls))
			return
		}
	}
}

func reclaimAttemptAssertAttemptCount(
	t *testing.T,
	label string,
	calls []reclaimAttemptCall,
	freshFirst bool,
) {
	t.Helper()
	for _, call := range calls {
		if !call.pelOK {
			t.Errorf("%s call %d has no PEL sample at handler entry", label, call.no)
			continue
		}
		want := call.pelCount
		if call.no == 1 && freshFirst {
			want = 1
		}
		if call.ctxAttempt != want {
			t.Errorf("%s call %d: ctx attempt=%d PEL deliveries=%d, want %d",
				label, call.no, call.ctxAttempt, call.pelCount, want)
		}
	}
}

func reclaimAttemptAttempts(calls []reclaimAttemptCall) []int64 {
	out := make([]int64, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.ctxAttempt)
	}
	return out
}

func reclaimAttemptKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// reclaimAttemptCallEvidence renders per-handler-entry records: call index, ctx
// attempt, invocation attempt, and PEL count/owner/idle sampled at entry.
func reclaimAttemptCallEvidence(calls []reclaimAttemptCall) string {
	var b strings.Builder
	for _, c := range calls {
		fmt.Fprintf(&b, "[%d ctx=%d inv=%d pel=%d owner=%s idle=%s] ",
			c.no, c.ctxAttempt, c.invAttempt, c.pelCount, c.pelOwner,
			c.pelIdle.Round(time.Millisecond))
	}
	return b.String()
}

// reclaimAttemptInvocationHandler mirrors the runner's protected-aggregate decision:
// claim the seeded (still protected) invocation, never execute, keep the
// delivery pending. At every handler ENTRY it samples the REAL group PEL
// through the full-range extended XPENDING (classified by the hook as a test
// sample, never as a reclaim form) and records, separately: handler-ctx
// delivery attempt, invocation claim attempt, and PEL count/owner/idle.
func reclaimAttemptInvocationHandler(rec *reclaimAttemptRecorder, cli *redis.Client, stream, group string) Handler {
	return func(ctx context.Context, msgID string, _ map[string]any) error {
		call := reclaimAttemptCall{msgID: msgID, ctxAttempt: DeliveryAttemptFrom(ctx)}
		entries, err := cli.XPendingExt(context.Background(), &redis.XPendingExtArgs{
			Stream: stream, Group: group, Start: "-", End: "+", Count: 100,
		}).Result()
		if err == nil {
			if pe, ok := reclaimAttemptEntry(entries, msgID); ok {
				call.pelOK = true
				call.pelCount = pe.RetryCount
				call.pelOwner = pe.Consumer
				call.pelIdle = pe.Idle
			}
		}
		p, ok := InvocationStateFrom(ctx)
		if !ok {
			rec.add(call)
			return ErrInvocationNotEligible
		}
		started, claim, _, terr := p.TryStart(reclaimAttemptInvocation, time.Hour)
		if terr != nil {
			rec.add(call)
			return terr
		}
		call.invAttempt = claim.Attempt
		call.started = started
		rec.add(call)
		return ErrInvocationNotEligible
	}
}

const reclaimAttemptInvocation = "reclaimAttempt/fn"

func reclaimAttemptDebugLog(buf *testutil.SyncBuffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
}

func reclaimAttemptSeedProtected(t *testing.T, e *testEnv, id string) {
	t.Helper()
	seedMarker(t, e.client, e.stream, e.group, id, reclaimAttemptInvocation,
		runningValue(time.Now().Add(time.Hour),
			InvocationClaim{Attempt: 1, Token: "aa11bb22cc33dd44"}))
}

func reclaimAttemptAssertNoCapacitySkip(t *testing.T, buf *testutil.SyncBuffer) {
	t.Helper()
	if logs := buf.String(); strings.Contains(logs, "buffer full") {
		t.Errorf("execution capacity was consumed: consumer logged a buffer-full deferral:\n%s", logs)
	}
}

// TestIntegrationReclaimDeliveryAttemptFallbackMatchesPEL proves, through a
// go-redis command hook on the unmodified production client, that with
// Count=1 the reclaim's initial "-"/"+" IDLE snapshot can never contain the
// second pending message, and that every redelivery of that message is
// therefore fed by the targeted single-ID XPENDING fallback. It also pins
// normal XREADGROUP delivery (ctx attempt 1), repeated self-reclaim (PEL
// delivery count rises across ticks), separately recorded handler-ctx and
// invocation attempts, a permanently free execution buffer, and an empty
// fakeDLQStore (no PostgreSQL).
func TestIntegrationReclaimDeliveryAttemptFallbackMatchesPEL(t *testing.T) {
	testutil.RequireRedis(t)

	// Given: Count=1 truncates the reclaim snapshot to the first entry, and
	// MinPendingIdle < ReclaimInterval keeps every PEL entry idle-eligible at
	// every tick, so the snapshot is deterministic: [msg1] or empty, never msg2.
	var logBuf testutil.SyncBuffer
	e := newEnv(t, ConsumerConfig{
		Count:             1,
		Block:             150 * time.Millisecond,
		MinPendingIdle:    150 * time.Millisecond,
		ReclaimInterval:   300 * time.Millisecond,
		MaxBufferedEvents: 32,
		DLQStore:          &fakeDLQStore{},
		Log:               reclaimAttemptDebugLog(&logBuf),
	})
	hook := &reclaimAttemptHook{}
	e.client.AddHook(hook)
	idA := e.xadd(t, `{"n":"a"}`)
	idB := e.xadd(t, `{"n":"b"}`)
	reclaimAttemptSeedProtected(t, e, idA)
	reclaimAttemptSeedProtected(t, e, idB)
	rec := &reclaimAttemptRecorder{}

	// When: the production consumer runs the normal XREADGROUP path and the
	// accelerated production reclaim path.
	e.start(reclaimAttemptInvocationHandler(rec, e.client, e.stream, e.group))

	// Then: both messages arrive through normal XREADGROUP on first delivery
	// with handler-ctx attempt 1.
	testutil.WaitFor(t, 10*time.Second, "both messages delivered by XREADGROUP", func() bool {
		return len(rec.forMsg(idA)) >= 1 && len(rec.forMsg(idB)) >= 1
	})
	firstA := rec.forMsg(idA)[0]
	firstB := rec.forMsg(idB)[0]
	if firstA.ctxAttempt != 1 || firstB.ctxAttempt != 1 {
		t.Errorf("first-delivery ctx attempts = (A %d, B %d), want 1 1 (fresh XREADGROUP delivery)",
			firstA.ctxAttempt, firstB.ctxAttempt)
	}
	if len(hook.reading(idA)) == 0 || len(hook.reading(idB)) == 0 {
		t.Errorf("xreadgroup records containing the message ids = (A %d, B %d), want both > 0",
			len(hook.reading(idA)), len(hook.reading(idB)))
	}

	// Then: the reclaim issues the initial IDLE "-"/"+" snapshot, and no
	// snapshot ever contains msg2 (it is always beyond the Count=1 window).
	testutil.WaitFor(t, 10*time.Second, "reclaim snapshot XPENDING observed", func() bool {
		return len(hook.ofKind("xpending-snapshot")) >= 1
	})
	for _, s := range hook.ofKind("xpending-snapshot") {
		if len(s.entries) > 1 {
			t.Errorf("snapshot XPENDING returned %d entries, want <= Count 1", len(s.entries))
		}
		for _, entry := range s.entries {
			if entry.ID == idB {
				t.Fatalf("snapshot XPENDING contained msg2 %s, want it always beyond the Count=1 window", idB)
			}
		}
	}
	snap := hook.ofKind("xpending-snapshot")[0]
	if len(snap.entries) == 1 {
		t.Logf("observation: snapshot XPENDING args=%v entries=[id=%s owner=%s idle=%s deliveries=%d]",
			snap.args, snap.entries[0].ID, snap.entries[0].Consumer,
			snap.entries[0].Idle.Round(time.Millisecond), snap.entries[0].RetryCount)
	}

	// Then: msg2's redelivery is fed by the targeted single-ID XPENDING
	// fallback — its result names msg2, its owner is this consumer, and its
	// count/owner/idle are recorded; every msg2 delivery beyond the initial
	// XREADGROUP read maps one-to-one onto a fallback query.
	testutil.WaitFor(t, 10*time.Second, "targeted single-ID XPENDING fallback observed", func() bool {
		return len(hook.targetedFor(idB)) >= 1
	})
	testutil.WaitFor(t, 10*time.Second, "msg2 redelivered by reclaim", func() bool {
		return len(rec.forMsg(idB)) >= 2
	})
	targeted := hook.targetedFor(idB)
	fb := targeted[0]
	if len(fb.entries) != 1 || fb.entries[0].ID != idB {
		t.Fatalf("fallback XPENDING result = %+v, want exactly msg2 %s", fb.entries, idB)
	}
	if owner := fb.entries[0].Consumer; owner != e.consumer.consumer {
		t.Errorf("fallback XPENDING owner = %q, want this consumer %q", owner, e.consumer.consumer)
	}
	t.Logf("observation: fallback XPENDING args=%v entries=[id=%s owner=%s idle=%s deliveries=%d]",
		fb.args, fb.entries[0].ID, fb.entries[0].Consumer,
		fb.entries[0].Idle.Round(time.Millisecond), fb.entries[0].RetryCount)
	callsB := rec.forMsg(idB)
	if n := len(targeted); n < len(callsB)-1 {
		t.Errorf("targeted fallback queries = %d, want >= %d (one per msg2 delivery beyond the fresh read)",
			n, len(callsB)-1)
	}
	if len(hook.autoclaiming(idB)) == 0 {
		t.Errorf("no production XAUTOCLAIM record claims msg2 %s", idB)
	}

	// Then: repeated self-reclaim keeps raising msg1's Redis delivery count
	// while ownership stays this consumer.
	testutil.WaitFor(t, 10*time.Second, "repeated self-reclaim raises the PEL delivery count", func() bool {
		entries := reclaimAttemptPEL(t, e.client, e.stream, e.group)
		pe, ok := reclaimAttemptEntry(entries, idA)
		return ok && pe.RetryCount >= 3
	})
	entries := reclaimAttemptPEL(t, e.client, e.stream, e.group)
	peA, _ := reclaimAttemptEntry(entries, idA)
	if peA.Consumer != e.consumer.consumer {
		t.Errorf("msg1 PEL owner = %q, want self-reclaim owner %q", peA.Consumer, e.consumer.consumer)
	}
	peB, okB := reclaimAttemptEntry(entries, idB)
	if !okB || peB.RetryCount < 2 {
		t.Errorf("msg2 PEL entry = %+v present=%v, want deliveries >= 2 after reclaim", peB, okB)
	}

	// And: handler-ctx delivery attempts increase per redelivery while the
	// protected invocation attempt stays separately pinned at 1, and no DLQ
	// row exists.
	callsA := rec.forMsg(idA)
	callsB = rec.forMsg(idB)
	reclaimAttemptAssertIncreasingAttempts(t, "msg1", callsA)
	reclaimAttemptAssertIncreasingAttempts(t, "msg2", callsB)
	reclaimAttemptAssertAttemptCount(t, "msg1 snapshot path", callsA, true)
	reclaimAttemptAssertAttemptCount(t, "msg2 targeted fallback", callsB, true)
	for _, call := range callsB {
		if call.no == 1 {
			continue
		}
		foundFallback := false
		for _, query := range hook.targetedFor(idB) {
			if query.at.Before(call.at) {
				foundFallback = true
				break
			}
		}
		if !foundFallback {
			t.Errorf("msg2 call %d has no preceding targeted XPENDING record",
				call.no)
		}
	}
	for _, c := range append(append([]reclaimAttemptCall{}, callsA...), callsB...) {
		if c.invAttempt != 1 {
			t.Errorf("msg %s call %d invocation attempt = %d, want 1 (protected marker never re-claimed)",
				c.msgID, c.no, c.invAttempt)
		}
		if c.started {
			t.Errorf("msg %s call %d started a protected invocation", c.msgID, c.no)
		}
	}
	t.Logf("handler-entry evidence: msg1=%s msg2=%s",
		reclaimAttemptCallEvidence(callsA), reclaimAttemptCallEvidence(callsB))

	e.stop(t)
	reclaimAttemptAssertNoCapacitySkip(t, &logBuf)
	for _, id := range []string{idA, idB} {
		if _, ok := e.dlqEntry(id); ok {
			t.Errorf("protected skips must not dead-letter: found a DLQ row for %s", id)
		}
	}
	if n, _ := e.dlqStore.ListDLQEntries(context.Background()); len(n) != 0 {
		t.Errorf("fakeDLQStore rows = %d, want 0 (no PostgreSQL in this test)", len(n))
	}

	t.Logf("observations: snapshots=%d first=[id=%s owner=%s idle=%s deliveries=%d]; targeted(msg2)=%d; msg1 ctx-attempts=%v peDeliveries=%d idle=%s; msg2 ctx-attempts=%v peDeliveries=%d; xreadgroup(A)=%d xreadgroup(B)=%d xautoclaim(B)=%d; handler calls=%d; invAttempts pinned=1",
		len(hook.ofKind("xpending-snapshot")), snap.entries[0].ID, snap.entries[0].Consumer,
		snap.entries[0].Idle.Round(time.Millisecond), snap.entries[0].RetryCount,
		len(targeted),
		reclaimAttemptAttempts(callsA), peA.RetryCount, peA.Idle.Round(time.Millisecond),
		reclaimAttemptAttempts(callsB), peB.RetryCount,
		len(hook.reading(idA)), len(hook.reading(idB)), len(hook.autoclaiming(idB)),
		rec.total())
}

// TestIntegrationReclaimDeliveryAttemptForeignOwnership proves the production
// reclaim transfers a pending message owned by a FOREIGN consumer to this
// consumer (self-reclaim thereafter), redelivers it through the reclaim path
// only (no XREADGROUP record ever names the id), repeatedly raises the Redis
// delivery count, and records XPENDING count/owner/idle, handler-ctx attempt,
// and invocation attempt separately — all with an empty fakeDLQStore.
func TestIntegrationReclaimDeliveryAttemptForeignOwnership(t *testing.T) {
	testutil.RequireRedis(t)

	const ghost = "reclaimAttempt-ghost"
	var logBuf testutil.SyncBuffer
	e := newEnv(t, ConsumerConfig{
		Count:             10,
		Block:             150 * time.Millisecond,
		MinPendingIdle:    150 * time.Millisecond,
		ReclaimInterval:   300 * time.Millisecond,
		MaxBufferedEvents: 32,
		DLQStore:          &fakeDLQStore{},
		Log:               reclaimAttemptDebugLog(&logBuf),
	})
	hook := &reclaimAttemptHook{}
	e.client.AddHook(hook)
	id := e.xadd(t, `{"n":"foreign"}`)
	reclaimAttemptSeedProtected(t, e, id)

	// Given: a foreign consumer owns the pending entry (deliveries=1).
	aux := auxRedisClient(t, e.client)
	if _, err := aux.XReadGroup(context.Background(), &redis.XReadGroupArgs{
		Group: e.group, Consumer: ghost,
		Streams: []string{e.stream, ">"},
		Count:   1, Block: time.Second,
	}).Result(); err != nil {
		t.Fatalf("ghost xreadgroup: %v", err)
	}
	entries := reclaimAttemptPEL(t, e.client, e.stream, e.group)
	pe, ok := reclaimAttemptEntry(entries, id)
	if !ok || pe.Consumer != ghost || pe.RetryCount != 1 {
		t.Fatalf("foreign PEL entry = %+v present=%v, want owner %q deliveries 1", pe, ok, ghost)
	}
	t.Logf("observation: before reclaim PEL=[id=%s owner=%s deliveries=%d idle=%s]",
		pe.ID, pe.Consumer, pe.RetryCount, pe.Idle.Round(time.Millisecond))

	// When: the production consumer reclaims the foreign-owned entry.
	rec := &reclaimAttemptRecorder{}
	e.start(reclaimAttemptInvocationHandler(rec, e.client, e.stream, e.group))

	// Then: the first handler delivery is a reclaim (not a fresh read): ctx
	// attempt >= 2, ownership transferred to this consumer, PEL deliveries
	// raised, and no XREADGROUP record ever names the id.
	testutil.WaitFor(t, 10*time.Second, "foreign entry reclaimed into this consumer", func() bool {
		if len(rec.forMsg(id)) < 1 {
			return false
		}
		entries := reclaimAttemptPEL(t, e.client, e.stream, e.group)
		pe, ok := reclaimAttemptEntry(entries, id)
		return ok && pe.Consumer == e.consumer.consumer && pe.RetryCount >= 2
	})
	if first := rec.forMsg(id)[0]; first.ctxAttempt < 2 {
		t.Errorf("first delivery ctx attempt = %d, want >= 2 (a reclaim, never a fresh read)", first.ctxAttempt)
	}
	if n := len(hook.reading(id)); n != 0 {
		t.Errorf("xreadgroup records naming the foreign-owned id = %d, want 0", n)
	}
	if len(hook.autoclaiming(id)) == 0 {
		t.Errorf("no production XAUTOCLAIM record claims the foreign entry")
	}

	// Then: repeated reclaim keeps raising the delivery count while the owner
	// stays this consumer, and the handler is redelivered.
	testutil.WaitFor(t, 10*time.Second, "repeated reclaim after the transfer", func() bool {
		if len(rec.forMsg(id)) < 2 {
			return false
		}
		entries := reclaimAttemptPEL(t, e.client, e.stream, e.group)
		pe, ok := reclaimAttemptEntry(entries, id)
		return ok && pe.RetryCount >= 3 && pe.Consumer == e.consumer.consumer
	})
	entries = reclaimAttemptPEL(t, e.client, e.stream, e.group)
	pe, _ = reclaimAttemptEntry(entries, id)
	if pe.Consumer != e.consumer.consumer {
		t.Errorf("PEL owner after repeated reclaim = %q, want self %q", pe.Consumer, e.consumer.consumer)
	}
	calls := rec.forMsg(id)
	reclaimAttemptAssertIncreasingAttempts(t, "foreign-then-self", calls)
	reclaimAttemptAssertAttemptCount(t, "foreign ownership snapshot path", calls, false)
	for _, c := range calls {
		if c.invAttempt != 1 {
			t.Errorf("call %d invocation attempt = %d, want 1 (protected marker never re-claimed)",
				c.no, c.invAttempt)
		}
	}
	t.Logf("handler-entry evidence: %s", reclaimAttemptCallEvidence(calls))

	e.stop(t)
	reclaimAttemptAssertNoCapacitySkip(t, &logBuf)
	if _, ok := e.dlqEntry(id); ok {
		t.Errorf("protected skips must not dead-letter: found a DLQ row for %s", id)
	}
	if rows, _ := e.dlqStore.ListDLQEntries(context.Background()); len(rows) != 0 {
		t.Errorf("fakeDLQStore rows = %d, want 0 (no PostgreSQL in this test)", len(rows))
	}
	snapshots := hook.ofKind("xpending-snapshot")
	t.Logf("observations: owner %s->%s; PEL deliveries=%d idle=%s; ctx-attempts=%v; snapshots=%d xautoclaim=%d xreadgroup-by-id=%d; handler calls=%d; invAttempts pinned=1",
		ghost, pe.Consumer, pe.RetryCount, pe.Idle.Round(time.Millisecond),
		reclaimAttemptAttempts(calls), len(snapshots), len(hook.autoclaiming(id)),
		len(hook.reading(id)), rec.total())
}

func TestIntegrationReclaimFallbackPersistsDeliveryAndHandlerAttempts(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{
		Count:             1,
		Block:             150 * time.Millisecond,
		MinPendingIdle:    150 * time.Millisecond,
		ReclaimInterval:   300 * time.Millisecond,
		MaxBufferedEvents: 32,
	})
	hook := &reclaimAttemptHook{}
	e.client.AddHook(hook)
	idA := e.xadd(t, `{"n":"protected"}`)
	idB := e.xadd(t, `{"n":"dead-letter"}`)
	reclaimAttemptSeedProtected(t, e, idA)
	seedMarker(t, e.client, e.stream, e.group, idB, "fn/h",
		nextAttemptValue(time.Now().Add(time.Hour),
			InvocationClaim{Attempt: 1, Token: "bb22cc33dd44ee55"}))

	type terminalObservation struct {
		deliveryAttempt int64
		pelDeliveries   int64
		handlerAttempts int
		handlerEntered  time.Time
		previousEntry   time.Time
	}
	var (
		mu               sync.Mutex
		terminal         terminalObservation
		lastHandlerEntry time.Time
	)
	e.start(func(ctx context.Context, msgID string, _ map[string]any) error {
		if msgID != idB {
			return ErrInvocationNotEligible
		}
		handlerEntered := time.Now()
		mu.Lock()
		previousEntry := lastHandlerEntry
		lastHandlerEntry = handlerEntered
		mu.Unlock()
		entries, err := e.client.XPendingExt(context.Background(),
			&redis.XPendingExtArgs{
				Stream: e.stream, Group: e.group,
				Start: msgID, End: msgID, Count: 1,
			}).Result()
		if err != nil || len(entries) != 1 {
			return fmt.Errorf("sample pending entry: entries=%d err=%v",
				len(entries), err)
		}
		state, ok := InvocationStateFrom(ctx)
		if !ok {
			return fmt.Errorf("invocation state missing from handler context")
		}
		started, claim, _, err := state.TryStart("fn/h", time.Hour)
		if err != nil {
			return ErrInvocationNotEligible
		}
		if !started {
			return ErrInvocationNotEligible
		}
		state.MarkExhausted("fn/h", claim)
		mu.Lock()
		terminal = terminalObservation{
			deliveryAttempt: DeliveryAttemptFrom(ctx),
			pelDeliveries:   entries[0].RetryCount,
			handlerAttempts: claim.Attempt,
			handlerEntered:  handlerEntered,
			previousEntry:   previousEntry,
		}
		mu.Unlock()
		return &HandlerExhaustedError{Invocations: []ExhaustedInvocation{
			{
				App: "fn", Handler: "h", Attempts: claim.Attempt,
				Err: ErrInvocationExhausted,
			},
		}}
	})

	testutil.WaitFor(t, 10*time.Second, "targeted fallback repeatedly reclaims B", func() bool {
		return len(hook.targetedFor(idB)) >= 1 && e.pending()[idB] >= 3
	})
	if got := e.pending()[idA]; got == 0 {
		t.Fatal("protected leading message is not pending")
	}
	if err := e.client.HSet(context.Background(),
		InvocationStateKey(e.stream, e.group, idB),
		"fn/h", nextAttemptValue(time.Now().Add(-time.Hour),
			InvocationClaim{Attempt: 1, Token: "cc33dd44ee55ff66"}),
		generationField("fn/h"), "0").Err(); err != nil {
		t.Fatalf("expire handler retry marker: %v", err)
	}

	testutil.WaitFor(t, 10*time.Second, "fallback delivery persisted and ACKed", func() bool {
		entry, ok := e.dlqEntry(idB)
		return ok && entry.SettledAt != ""
	})
	e.stop(t)

	entry, ok := e.dlqEntry(idB)
	if !ok {
		t.Fatalf("expected persisted DLQ entry for %s", idB)
	}
	mu.Lock()
	got := terminal
	mu.Unlock()
	if got.deliveryAttempt == 0 {
		t.Fatal("handler did not record terminal delivery attempt")
	}
	if got.deliveryAttempt != got.pelDeliveries {
		t.Errorf("terminal handler attempt=%d, PEL deliveries=%d",
			got.deliveryAttempt, got.pelDeliveries)
	}
	if entry.Deliveries != got.deliveryAttempt {
		t.Errorf("persisted Deliveries=%d, terminal delivery attempt=%d",
			entry.Deliveries, got.deliveryAttempt)
	}
	if entry.HandlerAttempts != 2 || got.handlerAttempts != 2 {
		t.Errorf("persisted/claimed HandlerAttempts=(%d, %d), want 2",
			entry.HandlerAttempts, got.handlerAttempts)
	}
	if entry.Deliveries <= int64(entry.HandlerAttempts) {
		t.Errorf("Deliveries=%d, want greater than HandlerAttempts=%d",
			entry.Deliveries, entry.HandlerAttempts)
	}
	fallbackBeforeTerminal := false
	for _, query := range hook.targetedFor(idB) {
		if query.at.After(got.previousEntry) &&
			query.at.Before(got.handlerEntered) {
			fallbackBeforeTerminal = true
			break
		}
	}
	if !fallbackBeforeTerminal {
		t.Error("terminal handler call was not preceded by targeted XPENDING fallback")
	}
	if entry.SettledAt == "" {
		t.Error("DLQ entry is unsettled after successful source ACK")
	}
	if _, pending := e.pending()[idB]; pending {
		t.Error("source message remains pending after successful settlement")
	}
	if len(hook.targetedFor(idB)) == 0 {
		t.Error("message B did not use targeted XPENDING fallback")
	}
	if _, pending := e.pending()[idA]; !pending {
		t.Error("protected leading message was unexpectedly ACKed")
	}
}
