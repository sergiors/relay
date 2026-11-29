//go:build integration

// End-to-end F-004 coverage with a REAL runner and a REAL Redis consumer: the
// runner's own MAX_CONCURRENT_INVOCATIONS execution slot is saturated and the
// stream layer keeps reading while local buffer space remains, so the extra
// events are delivered into the PEL and drain once capacity frees. Everything
// runs through the exported Runner/registry/executor seams (NewWithMetrics,
// SetMaxConcurrentInvocations, Handle, the blocking executor) — the
// package-private slot-wait override has no exported setter, so the black-box
// test asserts the pre-claim invariant directly (a delivery that does not hold
// the slot NEVER claims, whether it is still waiting for the slot or has been
// rejected by it) and leaves the instant-rejection timing and the
// cumulative-PEL-past-the-local-buffer mechanism to the package-local suite.
// Requires Redis at REDIS_TEST_ADDR (default localhost:6379).
package runner_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"relay/internal/app"
	"relay/internal/observability/metrics"
	"relay/internal/runner"
	"relay/internal/testutil"
)

// runnerSlotSaturationFn builds a prepared app whose single rule matches any
// event, carries a long timeout (so a held execution stays held until the test
// releases it), and runs one invocation at a time (template concurrency 1).
func runnerSlotSaturationFn(t *testing.T, name string, exec runner.Executor) *runner.PreparedApp {
	t.Helper()
	rule := alwaysMatchRule(time.Minute)
	rule.Retries = 0
	return buildFn(fnSpec{name: name, concurrency: 1, rules: []app.EventRule{rule}}, exec)
}

// pendingCount reports how many of the given message IDs are currently in the
// group PEL.
func (e *eventEnv) pendingCount(ids []string) int {
	count := 0
	for _, id := range ids {
		if _, ok := e.pending(id); ok {
			count++
		}
	}
	return count
}

// TestIntegrationRunnerSlotSaturationDeliversToPELThenDrains pins F-004's
// end-to-end disposition through the REAL runner and a REAL consumer: with the
// runner's global execution slot saturated (MAX_CONCURRENT_INVOCATIONS = 1) and
// buffer space remaining, stream reads do NOT stop, so the additional events are
// DELIVERED into the PEL. While the slot is held, every non-holding delivery is
// strictly PRE-CLAIM: no invocation-state claim exists, nothing is ACKed, and
// nothing is DLQ'd — whether the delivery is still waiting for the slot or was
// already rejected by its wait. Releasing the holding execution frees the slot;
// the pending events then execute (each exactly once, fenced by the per-app
// semaphore and the invocation-state claim) and ACK. The zero slot-wait override
// that made the rejection instantaneous, and the metric barrier proving each
// wait had already returned, are package-private: the timeout-rejection timing
// is pinned by the package-local concurrency tests, which own that override.
// This complements the stream-only handler-semaphore test
// (TestIntegrationExecutionSaturationDeliversToPELThenDrains) by driving the
// runner's own semaphore rather than a test handler's.
func TestIntegrationRunnerSlotSaturationDeliversToPELThenDrains(t *testing.T) {
	e := newEventEnv(t)

	const n = 4
	ids := make([]string, n)
	for i := range ids {
		ids[i] = e.xadd(fmt.Sprintf(`{"i":%d}`, i))
	}

	release := make(chan struct{})
	exec := newBlockingExecutor(release)
	m := metrics.New()
	r := runner.NewWithMetrics([]*runner.PreparedApp{runnerSlotSaturationFn(t, "fn", exec)},
		testutil.DiscardLogger(), m)
	r.SetMaxConcurrentInvocations(1) // MAX_CONCURRENT_INVOCATIONS = 1

	e.start(r.Handle)
	exec.waitEntered() // the sole global+per-app slot is now held by one event

	// Execution-slot saturation does not stop reads: every event is delivered
	// into the PEL while buffer space remains.
	e.eventually("all events delivered into the PEL while saturated", func() bool {
		return e.pendingCount(ids) == n
	})

	// While saturated: exactly one invocation is claimed and executing, the rest
	// are pending with NO claimed attempt (pre-claim), nothing ACKed, and
	// nothing DLQ'd. A delivery that does not hold the slot must never have
	// persisted a claim — that is the reject/wait-before-claim invariant.
	if got := exec.callCount(); got != 1 {
		t.Fatalf("executor calls while saturated = %d, want 1 (the holding invocation)", got)
	}
	var claimed int
	for _, id := range ids {
		if _, ok := e.pending(id); !ok {
			t.Fatalf("event %s not pending while saturated; want pending (no ACK)", id)
		}
		if entries := e.dlqEntries(id); len(entries) != 0 {
			t.Fatalf("event %s dead-lettered while saturated; want pending", id)
		}
		v, err := e.stateField(id, "fn/index.run")
		if err == nil && strings.HasPrefix(v, "running:") {
			claimed++
			continue
		}
		if err != nil && !errors.Is(err, redis.Nil) {
			t.Fatalf("event %s fn/index.run = (%q, %v); want redis.Nil or a running marker", id, v, err)
		}
	}
	if claimed != 1 {
		t.Fatalf("claimed (running) invocations while saturated = %d, want exactly 1", claimed)
	}

	// Release capacity: the holding invocation completes and ACKs, freeing the
	// slot. The pending events then execute and ACK — whichever path delivers
	// them (a still-waiting delivery waking on the freed slot, or the reclaim
	// loop re-delivering a rejected one), each executes exactly once.
	close(release)
	e.eventually("all events executed and ACKed after capacity frees", func() bool {
		return e.pendingCount(ids) == 0
	})
	if got := exec.callCount(); got != n {
		t.Fatalf("total executor calls = %d, want %d (each event executed exactly once)", got, n)
	}
	for _, id := range ids {
		if entries := e.dlqEntries(id); len(entries) != 0 {
			t.Fatalf("event %s was dead-lettered; want completed", id)
		}
	}
}
