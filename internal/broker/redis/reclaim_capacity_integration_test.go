//go:build integration

package redis

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/observability/metrics"
	"relay/internal/testutil"
)

type reclaimCapacityCommandHook struct {
	mu       sync.Mutex
	pending  int
	targeted int
	gets     int
	auto     int
	xack     int
	evalsha  int
	before   func(int)
	after    func(int)
}

func (h *reclaimCapacityCommandHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *reclaimCapacityCommandHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		return next(ctx, cmds)
	}
}

func (h *reclaimCapacityCommandHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		_, isAuto := cmd.(*redis.XAutoClaimWithDeletedCmd)
		if isAuto {
			h.mu.Lock()
			h.auto++
			call := h.auto
			before, after := h.before, h.after
			h.mu.Unlock()
			if before != nil {
				before(call)
			}
			err := next(ctx, cmd)
			if after != nil {
				after(call)
			}
			return err
		}

		err := next(ctx, cmd)
		h.mu.Lock()
		switch cmd.Name() {
		case "xpending":
			h.pending++
			if reclaimAttemptClassifyXPending(reclaimAttemptArgStrings(cmd)) ==
				"xpending-targeted" {
				h.targeted++
			}
		case "get":
			h.gets++
		case "xack":
			h.xack++
		case "evalsha":
			h.evalsha++
		}
		h.mu.Unlock()
		return err
	}
}

type reclaimCapacityCommandCounts struct {
	pending  int
	targeted int
	gets     int
	auto     int
	xack     int
	evalsha  int
}

func (h *reclaimCapacityCommandHook) counts() reclaimCapacityCommandCounts {
	h.mu.Lock()
	defer h.mu.Unlock()
	return reclaimCapacityCommandCounts{
		pending:  h.pending,
		targeted: h.targeted,
		gets:     h.gets,
		auto:     h.auto,
		xack:     h.xack,
		evalsha:  h.evalsha,
	}
}

func TestIntegrationReclaimFullBufferPreservesEligibleDelivery(t *testing.T) {
	testutil.RequireRedis(t)
	m := metrics.New()
	e := newEnv(t, ConsumerConfig{
		Count:             2,
		MinPendingIdle:    10 * time.Millisecond,
		MaxBufferedEvents: 1,
		DLQStore:          &fakeDLQStore{},
		Metrics:           m,
	})
	ids := seedReclaimCursorPEL(t, e, 1)
	id := ids[0]
	setReclaimIdle(t, e, []string{id}, time.Hour)
	before := reclaimCapacityPending(t, e, id)
	time.Sleep(15 * time.Millisecond)
	if !e.consumer.buffer.tryAcquire() {
		t.Fatal("could not fill execution buffer")
	}
	bufferHeld := true
	defer func() {
		if bufferHeld {
			e.consumer.buffer.release()
		}
	}()

	hook := &reclaimCapacityCommandHook{}
	e.client.AddHook(hook)
	var handlerCalls atomic.Int64
	e.consumer.reclaimTick(context.Background(), func(context.Context, string, map[string]any) error {
		handlerCalls.Add(1)
		return nil
	})
	counts := hook.counts()
	after := reclaimCapacityPending(t, e, id)
	if counts.pending != 1 || counts.gets != 1 || counts.auto != 0 ||
		counts.xack != 0 {
		t.Fatalf("commands with full buffer = %+v, want XPENDING + generation GET only", counts)
	}
	if after.Consumer != before.Consumer || after.RetryCount != before.RetryCount {
		t.Fatalf("full-buffer reclaim changed PEL ownership/count: before=%+v after=%+v", before, after)
	}
	if after.Idle < before.Idle+10*time.Millisecond {
		t.Fatalf("PEL idle did not continue increasing: before=%s after=%s", before.Idle, after.Idle)
	}
	if handlerCalls.Load() != 0 || m.Counter(metrics.MetricRetries) != 0 {
		t.Fatalf("full-buffer tick dispatched work: handlers=%d retries=%d",
			handlerCalls.Load(), m.Counter(metrics.MetricRetries))
	}
	if !e.consumer.Healthy() {
		t.Fatal("capacity skip marked consumer unhealthy")
	}
	key := InvocationStateKey(e.stream, e.group, id)
	exists, err := e.client.Exists(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("check invocation state: %v", err)
	}
	if exists != 0 {
		t.Fatalf("invocation state exists after skipped reclaim: exists=%d", exists)
	}

	e.consumer.buffer.release()
	bufferHeld = false
	e.consumer.reclaimTick(context.Background(), func(ctx context.Context, msgID string, _ map[string]any) error {
		handlerCalls.Add(1)
		state, ok := InvocationStateFrom(ctx)
		if !ok {
			return errors.New("invocation state missing")
		}
		started, claim, _, err := state.TryStart("capacity/handler", time.Hour)
		if err != nil {
			return err
		}
		if !started {
			return ErrInvocationNotEligible
		}
		if !state.MarkComplete("capacity/handler", claim) {
			return errors.New("mark complete refused")
		}
		return nil
	})
	if handlerCalls.Load() != 1 {
		t.Fatalf("handler calls after capacity release = %d, want 1", handlerCalls.Load())
	}
	if _, ok := e.pending()[id]; ok {
		t.Fatal("recovered delivery remains pending after successful settlement")
	}
	if got := m.Counter(metrics.MetricRetries); got != 1 {
		t.Fatalf("reclaim metric = %d, want 1 successful reclaimed delivery", got)
	}
}

func TestIntegrationReclaimPartialCapacityReusesPermitSynchronously(t *testing.T) {
	testutil.RequireRedis(t)
	m := metrics.New()
	e := newEnv(t, ConsumerConfig{
		Count:             4,
		MinPendingIdle:    10 * time.Millisecond,
		MaxBufferedEvents: 2,
		DLQStore:          &fakeDLQStore{},
		Metrics:           m,
	})
	ids := seedReclaimCursorPEL(t, e, 3)
	setReclaimIdle(t, e, ids, time.Hour)
	if !e.consumer.buffer.tryAcquire() {
		t.Fatal("could not occupy one execution slot")
	}
	defer e.consumer.buffer.release()

	hook := &reclaimCapacityCommandHook{}
	e.client.AddHook(hook)
	var calls atomic.Int64
	var peak atomic.Int64
	e.consumer.reclaimTick(context.Background(), func(ctx context.Context, _ string, _ map[string]any) error {
		calls.Add(1)
		inflight := int64(e.consumer.buffer.inflight())
		for current := peak.Load(); inflight > current; current = peak.Load() {
			if peak.CompareAndSwap(current, inflight) {
				break
			}
		}
		state, ok := InvocationStateFrom(ctx)
		if !ok {
			return errors.New("invocation state missing")
		}
		started, claim, _, err := state.TryStart("capacity/partial", time.Hour)
		if err != nil {
			return err
		}
		if !started || !state.MarkComplete("capacity/partial", claim) {
			return ErrInvocationNotEligible
		}
		return nil
	})
	if calls.Load() != 3 {
		t.Fatalf("handlers processed = %d, want 3 messages with one free slot reused synchronously", calls.Load())
	}
	if peak.Load() != 2 || e.consumer.buffer.inflight() != 1 {
		t.Fatalf("buffer occupancy peak=%d final=%d, want peak 2 and held slot 1",
			peak.Load(), e.consumer.buffer.inflight())
	}
	if len(reclaimCursorPending(t, e)) != 0 {
		t.Fatal("available-capacity messages did not settle")
	}
	if counts := hook.counts(); counts.auto == 0 || counts.pending == 0 || counts.gets == 0 {
		t.Fatalf("ordinary reclaim command path = %+v, want XPENDING, generation GET, XAUTOCLAIM", counts)
	}
}

func TestIntegrationReclaimStopsAfterBufferFillsMidTraversal(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{
		Count:             1,
		MinPendingIdle:    time.Millisecond,
		MaxBufferedEvents: 1,
		DLQStore:          &fakeDLQStore{},
	})
	ids := seedReclaimCursorPEL(t, e, 3)
	setReclaimIdle(t, e, ids, time.Hour)
	hook := &reclaimCapacityCommandHook{
		after: func(call int) {
			if call == 1 && !e.consumer.buffer.tryAcquire() {
				t.Error("could not fill buffer between reclaim pages")
			}
		},
	}
	e.client.AddHook(hook)
	var calls atomic.Int64
	e.consumer.reclaimTick(context.Background(), func(context.Context, string, map[string]any) error {
		calls.Add(1)
		return nil
	})
	counts := hook.counts()
	if counts.auto != 1 || counts.gets != 2 {
		t.Fatalf("first tick commands = %+v, want one XAUTOCLAIM then second-page generation probe only", counts)
	}
	if calls.Load() != 0 {
		t.Fatalf("handlers called before permit release = %d, want 0", calls.Load())
	}
	first := reclaimCapacityPending(t, e, ids[0])
	second := reclaimCapacityPending(t, e, ids[1])
	if first.Consumer != e.consumer.consumer || first.RetryCount != 2 {
		t.Fatalf("first page was not the only claimed message: %+v", first)
	}
	if second.Consumer != "reclaim-cursor-seed" || second.RetryCount != 1 {
		t.Fatalf("next cursor page was claimed despite full buffer: %+v", second)
	}
	e.consumer.buffer.release()
	for _, id := range ids {
		setReclaimIdle(t, e, []string{id}, time.Hour)
	}
	recoveryHook := &reclaimCapacityCommandHook{}
	e.client.AddHook(recoveryHook)
	e.consumer.reclaimTick(context.Background(), func(context.Context, string, map[string]any) error {
		calls.Add(1)
		return nil
	})
	if calls.Load() != 3 {
		t.Fatalf("handler calls after capacity restore = %d, want 3", calls.Load())
	}
	if pages := recoveryHook.counts(); pages.auto < 3 {
		t.Fatalf("later tick did not restart from beginning and reclaim all entries: %+v", pages)
	}
	if len(reclaimCursorPending(t, e)) != 0 {
		t.Fatal("pending entries remain after capacity restored")
	}
}

func TestIntegrationReclaimPostClaimAdmissionProtectsConcurrentCapacity(t *testing.T) {
	testutil.RequireRedis(t)
	m := metrics.New()
	e := newEnv(t, ConsumerConfig{
		Count:             1,
		MinPendingIdle:    time.Millisecond,
		MaxBufferedEvents: 1,
		DLQStore:          &fakeDLQStore{},
		Metrics:           m,
	})
	ids := seedReclaimCursorPEL(t, e, 1)
	id := ids[0]
	setReclaimIdle(t, e, ids, time.Hour)
	hook := &reclaimCapacityCommandHook{
		before: func(call int) {
			if call == 1 && !e.consumer.buffer.tryAcquire() {
				t.Error("could not acquire final permit after advisory check")
			}
		},
	}
	e.client.AddHook(hook)
	var calls atomic.Int64
	e.consumer.reclaimTick(context.Background(), func(context.Context, string, map[string]any) error {
		calls.Add(1)
		return nil
	})
	if calls.Load() != 0 {
		t.Fatalf("post-claim admission dispatched work: handlers=%d", calls.Load())
	}
	if got := m.Counter(metrics.MetricRetries); got != 1 {
		t.Fatalf("post-claim reclaimed-delivery metric = %d, want 1 claimed delivery", got)
	}
	if got := hook.counts().auto; got != 1 {
		t.Fatalf("XAUTOCLAIM calls = %d, want 1 after advisory check", got)
	}
	pending := reclaimCapacityPending(t, e, id)
	if pending.Consumer != e.consumer.consumer || pending.RetryCount != 2 {
		t.Fatalf("claimed delivery not left pending after admission race: %+v", pending)
	}
	if exists, err := e.client.Exists(
		context.Background(), InvocationStateKey(e.stream, e.group, id),
	).Result(); err != nil || exists != 0 {
		t.Fatalf("invocation state after failed admission: exists=%d err=%v", exists, err)
	}
	if got := e.consumer.buffer.inflight(); got != 1 {
		t.Fatalf("race permit occupancy = %d, want 1", got)
	}
	e.consumer.buffer.release()
	setReclaimIdle(t, e, []string{id}, time.Hour)

	e.consumer.reclaimTick(context.Background(), func(context.Context, string, map[string]any) error {
		calls.Add(1)
		return nil
	})
	if calls.Load() != 1 {
		t.Fatalf("handler calls after permit release = %d, want 1", calls.Load())
	}
	if _, ok := e.pending()[id]; ok {
		t.Fatal("delivery did not settle after the next reclaim tick")
	}
}

func TestIntegrationReclaimWorkersPreserveAndRecoverPendingDelivery(t *testing.T) {
	testutil.RequireRedis(t)
	stream := "capacity-shared-stream"
	group := "capacity-shared-group"
	cfgA := ConsumerConfig{
		Stream: stream, Group: group, Consumer: "capacity-worker-a",
		Count: 1, MinPendingIdle: 5 * time.Millisecond,
		MaxBufferedEvents: 1, DLQStore: &fakeDLQStore{},
	}
	cfgB := ConsumerConfig{
		Stream: stream, Group: group, Consumer: "capacity-worker-b",
		Count: 1, MinPendingIdle: 5 * time.Millisecond,
		MaxBufferedEvents: 1, DLQStore: &fakeDLQStore{},
	}
	a := newEnv(t, cfgA)
	b := newEnv(t, cfgB)
	ids := seedReclaimCursorPEL(t, a, 1)
	id := ids[0]
	setReclaimIdle(t, a, ids, time.Hour)
	if !a.consumer.buffer.tryAcquire() {
		t.Fatal("could not saturate worker A buffer")
	}
	defer a.consumer.buffer.release()
	before := reclaimCapacityPending(t, a, id)
	time.Sleep(15 * time.Millisecond)

	hookA := &reclaimCapacityCommandHook{}
	hookB := &reclaimCapacityCommandHook{}
	a.client.AddHook(hookA)
	b.client.AddHook(hookB)
	var invocations atomic.Int64
	handler := func(ctx context.Context, _ string, _ map[string]any) error {
		invocations.Add(1)
		state, ok := InvocationStateFrom(ctx)
		if !ok {
			return errors.New("invocation state missing")
		}
		started, claim, _, err := state.TryStart("capacity/shared", time.Hour)
		if err != nil {
			return err
		}
		if !started {
			return ErrInvocationNotEligible
		}
		state.MarkComplete("capacity/shared", claim)
		return nil
	}
	a.consumer.reclaimTick(context.Background(), handler)
	if counts := hookA.counts(); counts.auto != 0 {
		t.Fatalf("full worker A issued XAUTOCLAIM: %+v", counts)
	}
	after := reclaimCapacityPending(t, a, id)
	if after.Consumer != before.Consumer || after.RetryCount != before.RetryCount {
		t.Fatalf("saturated workers changed PEL entry: before=%+v after=%+v", before, after)
	}
	if after.Idle < before.Idle+10*time.Millisecond {
		t.Fatalf("full worker A reset PEL idle: before=%s after=%s", before.Idle, after.Idle)
	}
	if invocations.Load() != 0 {
		t.Fatalf("saturated workers invoked handler %d times", invocations.Load())
	}

	recoveryStart := time.Now()
	b.consumer.reclaimTick(context.Background(), handler)
	if counts := hookB.counts(); counts.auto == 0 {
		t.Fatalf("available worker B did not execute XAUTOCLAIM: %+v", counts)
	}
	if invocations.Load() != 1 {
		t.Fatalf("available peer handler calls = %d, want exactly 1", invocations.Load())
	}
	if _, ok := a.pending()[id]; ok {
		t.Fatal("available peer did not settle the delivery")
	}
	if elapsed := time.Since(recoveryStart); elapsed > time.Second {
		t.Fatalf("manual peer reclaim took %s, expected immediate tick execution", elapsed)
	}
}

func TestIntegrationReclaimSaturatedWorkersDeferDeletedPayloadCleanup(t *testing.T) {
	testutil.RequireRedis(t)
	mA, mB := metrics.New(), metrics.New()
	stream := "capacity-deleted-stream"
	group := "capacity-deleted-group"
	a := newEnv(t, ConsumerConfig{
		Stream: stream, Group: group, Consumer: "capacity-deleted-a",
		Count: 1, MinPendingIdle: 5 * time.Millisecond,
		MaxBufferedEvents: 1, DLQStore: &fakeDLQStore{}, Metrics: mA,
	})
	b := newEnv(t, ConsumerConfig{
		Stream: stream, Group: group, Consumer: "capacity-deleted-b",
		Count: 1, MinPendingIdle: 5 * time.Millisecond,
		MaxBufferedEvents: 1, DLQStore: &fakeDLQStore{}, Metrics: mB,
	})
	ids := seedReclaimCursorPEL(t, a, 1)
	id := ids[0]
	setReclaimIdle(t, a, ids, time.Hour)
	stateKey := InvocationStateKey(stream, group, id)
	seedMarker(t, a.client, stream, group, id, "capacity/deleted",
		runningValue(time.Now().Add(time.Hour), InvocationClaim{Attempt: 1, Token: "aabbccdd"}))
	if _, err := a.client.XDel(context.Background(), stream, id).Result(); err != nil {
		t.Fatalf("XDEL payload: %v", err)
	}
	if !a.consumer.buffer.tryAcquire() || !b.consumer.buffer.tryAcquire() {
		t.Fatal("could not saturate both buffers")
	}
	defer a.consumer.buffer.release()
	hookA := &reclaimCapacityCommandHook{}
	hookB := &reclaimCapacityCommandHook{}
	a.client.AddHook(hookA)
	b.client.AddHook(hookB)
	handlerCalls := atomic.Int64{}
	handler := func(context.Context, string, map[string]any) error {
		handlerCalls.Add(1)
		return nil
	}
	a.consumer.reclaimTick(context.Background(), handler)
	b.consumer.reclaimTick(context.Background(), handler)
	if hookA.counts().auto != 0 || hookB.counts().auto != 0 {
		t.Fatalf("saturated workers issued XAUTOCLAIM: A=%+v B=%+v", hookA.counts(), hookB.counts())
	}
	first := reclaimCapacityPending(t, a, id)
	time.Sleep(15 * time.Millisecond)
	a.consumer.reclaimTick(context.Background(), handler)
	b.consumer.reclaimTick(context.Background(), handler)
	if hookA.counts().auto != 0 || hookB.counts().auto != 0 {
		t.Fatalf("repeated saturated ticks issued XAUTOCLAIM: A=%+v B=%+v",
			hookA.counts(), hookB.counts())
	}
	second := reclaimCapacityPending(t, a, id)
	if second.Consumer != first.Consumer || second.RetryCount != first.RetryCount ||
		second.Idle < first.Idle+10*time.Millisecond {
		t.Fatalf("repeated saturated ticks changed PEL unexpectedly: first=%+v second=%+v",
			first, second)
	}
	if mA.Counter(metrics.MetricMissingPayload) != 0 || mB.Counter(metrics.MetricMissingPayload) != 0 {
		t.Fatal("missing-payload cleanup ran while all worker buffers were full")
	}
	if _, ok := a.pending()[id]; !ok {
		t.Fatal("deleted PEL entry was unexpectedly cleaned while all buffers were full")
	}
	b.consumer.buffer.release()
	b.consumer.reclaimTick(context.Background(), handler)
	if got := mB.Counter(metrics.MetricMissingPayload); got != 1 {
		t.Fatalf("missing_payload_total = %d, want 1 after capacity returns", got)
	}
	if handlerCalls.Load() != 0 || hookB.counts().xack != 0 {
		t.Fatalf("deleted payload reached handler or XACK path: handlers=%d XACK=%d",
			handlerCalls.Load(), hookB.counts().xack)
	}
	if _, ok := a.pending()[id]; ok {
		t.Fatal("deleted PEL entry remains after available worker cleanup")
	}
	b.waitRetained(t, stateKey)
}

func reclaimCapacityPending(t *testing.T, e *testEnv, id string) redis.XPendingExt {
	t.Helper()
	entries, err := e.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: e.stream, Group: e.group, Start: id, End: id, Count: 1,
	}).Result()
	if err != nil {
		t.Fatalf("XPENDING %s: %v", id, err)
	}
	if len(entries) != 1 {
		t.Fatalf("XPENDING %s returned %d entries, want 1", id, len(entries))
	}
	return entries[0]
}
