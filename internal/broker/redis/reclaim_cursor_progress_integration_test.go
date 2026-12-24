//go:build integration

package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/testutil"
)

type reclaimCursorHook struct {
	mu      sync.Mutex
	auto    int
	pending int
	gets    int
	xack    int
	pages   []reclaimCursorPage
	mutate  func(call int, cmd *redis.XAutoClaimWithDeletedCmd)
	after   func(call int)
}

type reclaimCursorPage struct {
	start      string
	next       string
	messages   int
	deletedIDs []string
}

func (h *reclaimCursorHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *reclaimCursorHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		return next(ctx, cmds)
	}
}

func (h *reclaimCursorHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		auto, ok := cmd.(*redis.XAutoClaimWithDeletedCmd)
		if !ok {
			h.mu.Lock()
			switch strings.ToUpper(cmd.Name()) {
			case "XPENDING":
				h.pending++
			case "GET":
				h.gets++
			case "XACK":
				h.xack++
			}
			h.mu.Unlock()
			return err
		}
		h.mu.Lock()
		h.auto++
		call := h.auto
		mutate, after := h.mutate, h.after
		messages, next, deletedIDs, _ := auto.Result()
		h.pages = append(h.pages, reclaimCursorPage{
			start:      reclaimCursorStart(cmd),
			next:       next,
			messages:   len(messages),
			deletedIDs: append([]string(nil), deletedIDs...),
		})
		h.mu.Unlock()
		if mutate != nil {
			mutate(call, auto)
		}
		if after != nil {
			after(call)
		}
		return err
	}
}

func (h *reclaimCursorHook) calls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.auto
}

func (h *reclaimCursorHook) snapshot() []reclaimCursorPage {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]reclaimCursorPage(nil), h.pages...)
}

func TestIntegrationReclaimContinuesAcrossEmptyCursorPages(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{
		Count:          10,
		MinPendingIdle: time.Hour,
		DLQStore:       &fakeDLQStore{},
	})
	ids := seedReclaimCursorPEL(t, e, 220)
	setReclaimIdle(t, e, ids[:200], 0)
	setReclaimIdle(t, e, ids[200:], 2*time.Hour)

	hook := &reclaimCursorHook{}
	e.client.AddHook(hook)
	calls := make(map[string]int)
	e.consumer.reclaimTick(context.Background(), func(_ context.Context, id string, _ map[string]any) error {
		calls[id]++
		return nil
	})

	if got := len(calls); got != 20 {
		t.Fatalf("handler calls = %d, want all 20 eligible tail entries", got)
	}
	pages := hook.snapshot()
	if len(pages) < 3 {
		t.Fatalf("XAUTOCLAIM pages = %d, want multiple empty pages then eligible page", len(pages))
	}
	for i := 0; i < 2; i++ {
		if pages[i].messages != 0 || pages[i].next == "0-0" {
			t.Fatalf("page %d = %+v, want empty nonterminal page", i+1, pages[i])
		}
	}
	if pages[2].messages != 10 {
		t.Fatalf("third page = %+v, want eligible messages", pages[2])
	}
	pending := reclaimCursorPending(t, e)
	if len(pending) != 200 {
		t.Fatalf("pending entries after reclaim = %d, want 200 ineligible leading entries", len(pending))
	}
	for _, id := range ids[200:] {
		if _, ok := pending[id]; ok {
			t.Errorf("eligible tail message %s remains pending", id)
		}
	}
}

func TestIntegrationReclaimRepeatedTicksReachEligibleTail(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{
		Count:          10,
		MinPendingIdle: time.Hour,
		DLQStore:       &fakeDLQStore{},
	})
	ids := seedReclaimCursorPEL(t, e, 200)
	var delivered int
	for tick := 0; tick < 3; tick++ {
		setReclaimIdle(t, e, ids[:100], 0)
		setReclaimIdle(t, e, ids[100:], 2*time.Hour)
		e.consumer.reclaimTick(context.Background(), func(_ context.Context, _ string, _ map[string]any) error {
			delivered++
			return errors.New("keep delivery pending for next tick")
		})
	}
	if delivered != 300 {
		t.Fatalf("handler calls across ticks = %d, want 300", delivered)
	}
	if got := len(reclaimCursorPending(t, e)); got != 200 {
		t.Fatalf("pending entries = %d, want all entries retained after handler failures", got)
	}
}

func TestIntegrationReclaimCursorControls(t *testing.T) {
	testutil.RequireRedis(t)
	t.Run("empty PEL", func(t *testing.T) {
		e := newEnv(t, ConsumerConfig{DLQStore: &fakeDLQStore{}})
		if !e.consumer.Healthy() {
			t.Fatal("consumer unhealthy before empty preflight")
		}
		hook := &reclaimCursorHook{}
		e.client.AddHook(hook)
		e.consumer.reclaimTick(context.Background(), func(context.Context, string, map[string]any) error {
			t.Fatal("handler called for empty PEL")
			return nil
		})
		if got := hook.calls(); got != 0 {
			t.Fatalf("XAUTOCLAIM calls = %d, want preflight early return", got)
		}
		if hook.pending != 1 || hook.gets != 0 {
			t.Fatalf("preflight commands: XPENDING=%d GET=%d, want 1 and 0", hook.pending, hook.gets)
		}
		if !e.consumer.Healthy() {
			t.Fatal("empty preflight marked consumer unhealthy")
		}
	})

	t.Run("all ineligible", func(t *testing.T) {
		e := newEnv(t, ConsumerConfig{
			Count:          10,
			MinPendingIdle: time.Hour,
			DLQStore:       &fakeDLQStore{},
		})
		seedReclaimCursorPEL(t, e, 25)
		hook := &reclaimCursorHook{}
		e.client.AddHook(hook)
		e.consumer.reclaimTick(context.Background(), func(context.Context, string, map[string]any) error {
			t.Fatal("handler called for ineligible entries")
			return nil
		})
		if got := hook.calls(); got != 0 {
			t.Fatalf("XAUTOCLAIM calls = %d, want preflight early return", got)
		}
		if hook.pending != 1 || hook.gets != 0 {
			t.Fatalf("preflight commands: XPENDING=%d GET=%d, want 1 and 0", hook.pending, hook.gets)
		}
		if !e.consumer.Healthy() {
			t.Fatal("ineligible preflight marked consumer unhealthy")
		}
	})

	t.Run("mixed eligibility and terminal messages", func(t *testing.T) {
		e := newEnv(t, ConsumerConfig{
			Count:          10,
			MinPendingIdle: time.Hour,
			DLQStore:       &fakeDLQStore{},
		})
		ids := seedReclaimCursorPEL(t, e, 25)
		setReclaimIdle(t, e, ids[:5], 0)
		setReclaimIdle(t, e, ids[5:], 2*time.Hour)
		hook := &reclaimCursorHook{}
		e.client.AddHook(hook)
		calls := 0
		e.consumer.reclaimTick(context.Background(), func(_ context.Context, _ string, _ map[string]any) error {
			calls++
			return nil
		})
		if calls != 20 {
			t.Fatalf("handler calls = %d, want 20 eligible messages", calls)
		}
		pages := hook.snapshot()
		if len(pages) == 0 || pages[len(pages)-1].next != "0-0" {
			t.Fatalf("final XAUTOCLAIM page = %+v, want terminal cursor", pages)
		}
		if got := len(e.pending()); got != 5 {
			t.Fatalf("pending entries = %d, want 5 ineligible entries", got)
		}
	})
}

func TestIntegrationReclaimDeletedEntriesDoNotStopCursor(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{
		Count:          10,
		MinPendingIdle: time.Hour,
		DLQStore:       &fakeDLQStore{},
	})
	ids := seedReclaimCursorPEL(t, e, 220)
	setReclaimIdle(t, e, ids[:200], 0)
	setReclaimIdle(t, e, ids[200:], 2*time.Hour)
	if _, err := e.client.XDel(context.Background(), e.stream, ids[200], ids[201]).Result(); err != nil {
		t.Fatalf("delete payloads: %v", err)
	}
	hook := &reclaimCursorHook{}
	e.client.AddHook(hook)
	calls := 0
	e.consumer.reclaimTick(context.Background(), func(_ context.Context, _ string, _ map[string]any) error {
		calls++
		return nil
	})

	if calls != 18 {
		t.Fatalf("live handler calls = %d, want 18", calls)
	}
	if got := hook.calls(); got < 3 {
		t.Fatalf("XAUTOCLAIM pages = %d, want cursor traversal through empty pages", got)
	}
	pending := reclaimCursorPending(t, e)
	if len(pending) != 200 {
		t.Fatalf("pending entries = %d, want only ineligible leading entries", len(pending))
	}
}

func TestIntegrationReclaimDeletedOnlyPageContinuesToLiveEntries(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{
		Count:          10,
		MinPendingIdle: time.Hour,
		DLQStore:       &fakeDLQStore{},
	})
	ids := seedReclaimCursorPEL(t, e, 220)
	setReclaimIdle(t, e, ids[:100], 0)
	setReclaimIdle(t, e, ids[100:110], 2*time.Hour)
	setReclaimIdle(t, e, ids[110:210], 0)
	setReclaimIdle(t, e, ids[210:], 2*time.Hour)
	if _, err := e.client.XDel(context.Background(), e.stream, ids[100:110]...).Result(); err != nil {
		t.Fatalf("delete payloads: %v", err)
	}

	hook := &reclaimCursorHook{}
	e.client.AddHook(hook)
	calls := 0
	e.consumer.reclaimTick(context.Background(), func(_ context.Context, _ string, _ map[string]any) error {
		calls++
		return nil
	})
	pages := hook.snapshot()
	if len(pages) < 3 {
		t.Fatalf("XAUTOCLAIM pages = %d, want at least 3", len(pages))
	}
	deletedOnly := false
	for _, page := range pages {
		if len(page.deletedIDs) == 10 && page.messages == 0 {
			deletedOnly = true
		}
	}
	if !deletedOnly {
		t.Fatalf("XAUTOCLAIM pages = %+v, want a deleted-only page before live entries", pages)
	}
	if hook.xack != 0 {
		t.Fatalf("XACK calls = %d, want no ACK for server-purged deleted IDs", hook.xack)
	}
	if calls != 10 {
		t.Fatalf("live handler calls = %d, want 10", calls)
	}
	if got := len(reclaimCursorPending(t, e)); got != 200 {
		t.Fatalf("pending entries = %d, want 200 ineligible entries", got)
	}
}

func TestIntegrationReclaimCancellationStopsCursorTraversal(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{
		Count:          10,
		MinPendingIdle: time.Hour,
		DLQStore:       &fakeDLQStore{},
	})
	ids := seedReclaimCursorPEL(t, e, 200)
	setReclaimIdle(t, e, ids[:100], 0)
	setReclaimIdle(t, e, ids[100:], 2*time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	hook := &reclaimCursorHook{
		after: func(call int) {
			if call == 1 {
				cancel()
			}
		},
	}
	e.client.AddHook(hook)
	e.consumer.reclaimTick(ctx, func(context.Context, string, map[string]any) error {
		t.Fatal("handler called after cancellation on an empty page")
		return nil
	})
	if got := hook.calls(); got != 1 {
		t.Fatalf("XAUTOCLAIM calls after cancel = %d, want 1", got)
	}
	if got := len(reclaimCursorPending(t, e)); got != 200 {
		t.Fatalf("pending entries after canceled scan = %d, want 200", got)
	}
}

func TestIntegrationReclaimNonAdvancingCursorStops(t *testing.T) {
	testutil.RequireRedis(t)
	e := newEnv(t, ConsumerConfig{
		Count:          1,
		MinPendingIdle: time.Hour,
		DLQStore:       &fakeDLQStore{},
	})
	ids := seedReclaimCursorPEL(t, e, 2)
	setReclaimIdle(t, e, ids[:1], 0)
	setReclaimIdle(t, e, ids[1:], 2*time.Hour)
	hook := &reclaimCursorHook{
		mutate: func(call int, cmd *redis.XAutoClaimWithDeletedCmd) {
			cmd.SetVal(nil, "1-0", nil)
		},
	}
	e.client.AddHook(hook)
	e.consumer.reclaimTick(context.Background(), func(context.Context, string, map[string]any) error {
		t.Fatal("handler called for ineligible entries")
		return nil
	})
	if got := hook.calls(); got != 2 {
		t.Fatalf("XAUTOCLAIM calls = %d, want stop on repeated cursor", got)
	}
	if pages := hook.snapshot(); len(pages) != 2 || pages[1].start != "1-0" {
		t.Fatalf("XAUTOCLAIM pages = %+v, want second page at repeated cursor 1-0", pages)
	}
}

func reclaimCursorStart(cmd redis.Cmder) string {
	args := cmd.Args()
	if len(args) < 6 {
		return ""
	}
	return fmt.Sprint(args[5])
}

func seedReclaimCursorPEL(t *testing.T, e *testEnv, count int) []string {
	t.Helper()
	ids := make([]string, count)
	for i := range ids {
		ids[i] = e.xadd(t, fmt.Sprintf(`{"cursor":%d}`, i))
	}
	streams, err := e.client.XReadGroup(context.Background(), &redis.XReadGroupArgs{
		Group:    e.group,
		Consumer: "reclaim-cursor-seed",
		Streams:  []string{e.stream, ">"},
		Count:    int64(count),
	}).Result()
	if err != nil {
		t.Fatalf("seed XREADGROUP: %v", err)
	}
	var read int
	for _, stream := range streams {
		read += len(stream.Messages)
	}
	if read != count {
		t.Fatalf("seeded PEL messages = %d, want %d", read, count)
	}
	return ids
}

func setReclaimIdle(t *testing.T, e *testEnv, ids []string, idle time.Duration) {
	t.Helper()
	if len(ids) == 0 {
		return
	}
	args := []any{
		"XCLAIM", e.stream, e.group, "reclaim-cursor-seed", "0",
	}
	for _, id := range ids {
		args = append(args, id)
	}
	args = append(args, "IDLE", idle.Milliseconds(), "JUSTID")
	if _, err := e.client.Do(context.Background(), args...).Result(); err != nil {
		t.Fatalf("set PEL idle to %s: %v", idle, err)
	}
}

func reclaimCursorPending(t *testing.T, e *testEnv) map[string]redis.XPendingExt {
	t.Helper()
	entries, err := e.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: e.stream,
		Group:  e.group,
		Start:  "-",
		End:    "+",
		Count:  1000,
	}).Result()
	if err != nil {
		t.Fatalf("inspect PEL: %v", err)
	}
	pending := make(map[string]redis.XPendingExt, len(entries))
	for _, entry := range entries {
		pending[entry.ID] = entry
	}
	return pending
}
