//go:build integration

// Real-Redis sibling coverage for the bounded per-event parallel dispatcher:
// a production consumer with the real runner's Handle on a unique
// stream/group, real invocation-state markers, and the production PostgreSQL
// DLQ store. The gated sibling is held mid-flight by channel while its
// parallel sibling completes, pinning no-premature-settlement (the message
// neither ACKs nor dead-letters until every matched invocation has joined)
// and the mixed retry outcome (a retryable sibling stays pending on its
// backoff while the completed sibling is never re-executed).
package runner

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// parallelGateExecutor holds its single invocation on a release channel
// (ignoring ctx, like a slow handler) and then returns err.
type parallelGateExecutor struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	open    sync.Once
	err     error

	mu    sync.Mutex
	calls int
}

func newParallelGateExecutor(err error) *parallelGateExecutor {
	return &parallelGateExecutor{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		err:     err,
	}
}

func (e *parallelGateExecutor) Execute(
	_ context.Context, _ *runtime.Prepared, _ string, _ []byte, _ []string,
) error {
	e.mu.Lock()
	e.calls++
	e.mu.Unlock()
	e.once.Do(func() { close(e.entered) })
	<-e.release
	return e.err
}

func (e *parallelGateExecutor) openGate() {
	e.open.Do(func() { close(e.release) })
}

func (e *parallelGateExecutor) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func parallelSiblingApp(
	t *testing.T, name string, retries int, exec Executor,
) *PreparedApp {
	t.Helper()
	return buildFn(fnSpec{
		name:  name,
		image: "img-" + name,
		rules: []app.EventRule{{
			Handler: "index.run",
			Pattern: app.Pattern{},
			Timeout: 30 * time.Second,
			Retries: retries,
		}},
	}, exec)
}

// TestIntegrationParallelSiblingsNoPrematureSettlement holds one sibling
// mid-flight through the real Redis path while its parallel sibling
// completes, then releases it: the message must stay in the PEL with no DLQ
// row and no returned dispatch until the gated sibling joins, then ACK.
func TestIntegrationParallelSiblingsNoPrematureSettlement(t *testing.T) {
	alpha := newParallelGateExecutor(nil)
	// Registered after the env below so LIFO releases the handler before
	// the consumer cleanup cancels it.
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		parallelSiblingApp(t, "alpha", 0, alpha),
		parallelSiblingApp(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	// Long idle pacing: no reclaim redelivery may interleave with the
	// held sibling, so a returned dispatch would prove premature
	// settlement of the still-running Handle.
	e := newEventEnvWithPacing(t, 0, nil, nil, time.Hour, time.Hour)
	t.Cleanup(alpha.openGate)
	id := e.xadd(`{"parallel":"success"}`)

	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		deliveries.Add(1)
		return err
	})

	// Both siblings are dispatched in parallel: alpha is mid-flight
	// (gated channel) while beta has already completed and persisted.
	waitFor(t, func() bool {
		select {
		case <-alpha.entered:
			return beta.count() == 1
		default:
			return false
		}
	})
	if got := deliveries.Load(); got != 0 {
		t.Fatalf("dispatches returned = %d, want 0 while alpha is "+
			"still running (Handle must join before settling)", got)
	}
	if _, ok := e.pending(id); !ok {
		t.Fatal("message left the PEL while alpha was still running; " +
			"premature ACK would lose alpha's share")
	}
	if rows := e.dlqEntries(id); len(rows) != 0 {
		t.Fatalf("DLQ rows = %+v, want none (both siblings succeed)", rows)
	}
	if v, err := e.stateField(id, "beta/index.run"); err != nil || v != "ok" {
		t.Fatalf("beta marker = %q, err = %v, want ok (completed in "+
			"parallel while alpha runs)", v, err)
	}
	if v, err := e.stateField(id, "alpha/index.run"); err != nil ||
		!strings.HasPrefix(v, "running:") {
		t.Fatalf("alpha marker = %q, err = %v, want running:<deadline>:<attempt>:<token>", v, err)
	}

	alpha.openGate()

	e.eventually("message acknowledged after both siblings joined", func() bool {
		_, ok := e.pending(id)
		return !ok
	})
	e.eventually("invocation-state key terminal-retained after ACK", func() bool {
		return e.isRetained(id)
	})
	if rows := e.dlqEntries(id); len(rows) != 0 {
		t.Fatalf("DLQ rows = %+v, want none on the all-success path", rows)
	}
	if alpha.callCount() != 1 || beta.count() != 1 {
		t.Fatalf("calls alpha=%d beta=%d, want 1/1",
			alpha.callCount(), beta.count())
	}
}

// TestIntegrationParallelSiblingsMixedRetryStaysPending releases a gated
// retryable sibling (its parallel brother already complete) through the
// real Redis path: the collapsed aggregate must stay pending on alpha's
// backoff across a genuine reclaim redelivery, and beta must never
// re-execute.
func TestIntegrationParallelSiblingsMixedRetryStaysPending(t *testing.T) {
	alpha := newParallelGateExecutor(errors.New("alpha boom"))
	beta := &countingExecutor{}
	r := NewWithMetrics([]*PreparedApp{
		parallelSiblingApp(t, "alpha", 2, alpha),
		parallelSiblingApp(t, "beta", 0, beta),
	}, testutil.DiscardLogger(), nil)

	e := newEventEnv(t) // accelerated reclaim pacing
	t.Cleanup(alpha.openGate)
	id := e.xadd(`{"parallel":"mixed-retry"}`)

	var deliveries atomic.Int64
	e.start(func(ctx context.Context, msgID string, event map[string]any) error {
		err := r.Handle(ctx, msgID, event)
		deliveries.Add(1)
		return err
	})

	// Alpha held mid-flight; beta completes in parallel.
	waitFor(t, func() bool {
		select {
		case <-alpha.entered:
			return beta.count() == 1
		default:
			return false
		}
	})
	if _, ok := e.pending(id); !ok {
		t.Fatal("message left the PEL while alpha was running")
	}

	alpha.openGate()

	// First dispatch joins alpha's retryable failure (pending), then a
	// genuine reclaim redelivery repeats the pending outcome: beta is
	// complete-skipped, alpha is backoff-protected.
	e.eventually("a reclaim redelivery after the retryable failure", func() bool {
		return deliveries.Load() >= 2
	})
	if _, ok := e.pending(id); !ok {
		t.Fatal("message left the PEL after alpha's retryable failure; " +
			"a retryable sibling must keep the delivery pending")
	}
	if rows := e.dlqEntries(id); len(rows) != 0 {
		t.Fatalf("DLQ rows = %+v, want none (alpha retries, beta complete)", rows)
	}
	if alpha.callCount() != 1 || beta.count() != 1 {
		t.Fatalf("calls alpha=%d beta=%d, want 1/1 (completed beta must "+
			"never re-execute across the redelivery)",
			alpha.callCount(), beta.count())
	}
	if v, err := e.stateField(id, "beta/index.run"); err != nil || v != "ok" {
		t.Fatalf("beta marker = %q, err = %v, want ok", v, err)
	}
	if v, err := e.stateField(id, "alpha/index.run"); err != nil ||
		!strings.HasPrefix(v, "next_attempt_at:") {
		t.Fatalf("alpha marker = %q, err = %v, want next_attempt_at:<deadline>:<attempt>:<token>", v, err)
	}
}
